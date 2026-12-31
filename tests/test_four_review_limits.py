"""Read-only pre-signing limits for an existing KRX account."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest
import test_core_quantity_portfolio_risk
from app.broker.base import (
    BrokerAccountHolding,
    BrokerAccountOpenOrder,
    BrokerAccountSnapshot,
)
from app.services.four_review_limits import review_limits
from test_core_quantity_portfolio_risk import family, order, position
from test_four_execution import NOW, book, entry
from test_four_routes import account

runtime_db = test_core_quantity_portfolio_risk.runtime_db


@pytest.fixture
def inputs(runtime_db, tmp_path):
    settings, db = runtime_db
    return dict(  # noqa: C408
        settings=settings, db=db, adapter=SimpleNamespace(provider="kis", settings=settings),
        ledger=account(tmp_path, "stock").ledger,
        snapshot=BrokerAccountSnapshot(
            observed_at=NOW, available_cash=Decimal(5_000_000), buying_power=Decimal(4_000_000),
            total_asset_value=Decimal(8_000_000), source="kis:account_snapshot",
        ),
        symbol="005930", strategy="signal", quote=book(9990), now=NOW,
    )


def test_legacy_stop_risk_is_charged_without_borrowing_its_inventory(inputs):
    settings, db = inputs["settings"], inputs["db"]
    buy, _ = family(settings, "old")
    db.add_all([buy.plan, position(settings, 10), order(settings, buy, "old-buy", 10)])
    db.commit()
    inputs["snapshot"].holdings.append(BrokerAccountHolding(
        symbol="005930", quantity=10, payload={"prpr": "10000"},
    ))

    with pytest.raises(ValueError, match="existing_external_exposure"):
        review_limits(**inputs)
    inputs.update(symbol="000660", quote={**book(9990), "symbol": "000660"})
    assert review_limits(**inputs) == {
        "lane_cash_krw": 4_000_000, "risk_left_krw": 20_900,
        "account_equity_krw": 8_000_000, "symbol_room_krw": 2_400_000,
    }
    assert not db.dirty and not db.new and not inputs["ledger"].orders()


def test_third_party_pending_buys_use_cash_and_risk_but_only_their_own_symbol_room(inputs):
    inputs["snapshot"].open_orders.extend([
        BrokerAccountOpenOrder("005930", "buy", 10, remaining_quantity=5, limit_price=Decimal(10000)),
        BrokerAccountOpenOrder("000660", "buy", 2, limit_price=Decimal(11000)),
    ])
    with pytest.raises(ValueError, match="existing_external_exposure"):
        review_limits(**inputs)
    inputs.update(symbol="035720", quote={**book(9990), "symbol": "035720"})
    assert review_limits(**inputs) == {
        "lane_cash_krw": 3_928_000, "risk_left_krw": 48_000,
        "account_equity_krw": 8_000_000, "symbol_room_krw": 2_400_000,
    }


@pytest.mark.parametrize("state", ["reserved", "partial", "filled"])
def test_same_native_order_is_not_charged_again_as_an_unprotected_legacy_order(inputs, state):
    ledger = inputs["ledger"]
    key = entry(ledger)["key"]
    filled = {"reserved": 0, "partial": 4, "filled": 10}[state]
    if filled:
        number = "20270104:KRX:123"
        ledger.bind(key, number)
        ledger.apply(key, number, filled_qty=filled, filled_value=10000 * filled, fees=2 * filled)
        inputs["snapshot"].holdings.append(BrokerAccountHolding(
            "005930", filled, payload={"prpr": "10000"},
        ))
        if state == "partial":
            buy, _ = family(inputs["settings"], "new-trade")
            submitted = order(inputs["settings"], buy, "123", 10, status="submitted")
            submitted.idempotency_key = key
            submitted.limit_price = Decimal(10000)
            inputs["db"].add(submitted)
            inputs["db"].commit()
            inputs["snapshot"].open_orders.append(BrokerAccountOpenOrder(
                "005930", "buy", 10, remaining_quantity=6, limit_price=Decimal(10000), broker_order_id="123",
            ))

    limits = review_limits(**inputs)
    assert limits["risk_left_krw"] == 117_500
    assert limits["symbol_room_krw"] == 2_300_000
    assert limits["lane_cash_krw"] == {"reserved": 3_899_500, "partial": 3_939_508, "filled": 4_000_000}[state]


def test_synced_native_position_does_not_obscure_a_different_legacy_stop(inputs):
    settings, db, ledger = inputs["settings"], inputs["db"], inputs["ledger"]
    buy, stop = family(settings, "other")
    old = position(settings, 3)
    old.symbol = buy.symbol = stop.symbol = "000660"
    db.add_all([buy.plan, old, order(settings, buy, "other-buy", 3), position(settings, 10)])
    db.commit()
    key = entry(ledger)["key"]
    ledger.bind(key, "20270104:KRX:123")
    ledger.apply(key, "20270104:KRX:123", filled_qty=10, filled_value=100000, fees=20)
    inputs["snapshot"].holdings.extend([
        BrokerAccountHolding("005930", 10, payload={"prpr": "10000"}),
        BrokerAccountHolding("000660", 3, payload={"prpr": "100"}),
    ])
    assert review_limits(**inputs)["risk_left_krw"] == 117_470


@pytest.mark.parametrize("reported", [0, 2])
def test_account_mismatch_cannot_free_risk(inputs, reported):
    settings, db = inputs["settings"], inputs["db"]
    buy, _ = family(settings, "unreconciled")
    db.add_all([buy.plan, position(settings, 1), order(settings, buy, "old-buy", 1)])
    db.commit()
    if reported:
        inputs["snapshot"].holdings.append(BrokerAccountHolding("005930", reported, payload={"prpr": "100"}))
    with pytest.raises(ValueError, match="unverified_legacy_position"):
        review_limits(**inputs)


def test_another_accounts_holdings_and_orders_cannot_consume_this_budget(inputs):
    foreign = inputs["settings"].model_copy(update={"kis_account_number": "87654321"})
    db = inputs["db"]
    buy, _ = family(foreign, "other-account")
    db.add_all([buy.plan, position(foreign, 7), order(foreign, buy, "elsewhere", 7, status="submitted")])
    db.commit()
    inputs["settings"] = inputs["settings"].model_copy(update={"exec_agent_max_symbol_budget": Decimal(650_000)})
    assert review_limits(**inputs) == {
        "lane_cash_krw": 4_000_000, "risk_left_krw": 120_000,
        "account_equity_krw": 8_000_000, "symbol_room_krw": 650_000,
    }


def test_quarantined_legacy_position_gets_no_discount_for_protective_stop(inputs, monkeypatch):
    import test_two_track_broker_boundary as fixture
    from app.models.runtime import ExecutionPlanItemAudit

    db = inputs["db"]
    # The original fixture normally creates its fill one day before wall-clock time.
    stamp = min(datetime.now(UTC), NOW.astimezone(UTC))
    monkeypatch.setattr(fixture, "datetime", SimpleNamespace(now=lambda zone: stamp.astimezone(zone)))
    _, old, _ = fixture._bounded_krx_position(db, inputs["settings"], "stop_sell")
    buy = old.plan_item
    buy.status = buy.plan.status = "manual_review_required"
    db.add(ExecutionPlanItemAudit(
        execution_plan_item_id=buy.id, occurred_at=stamp - timedelta(seconds=2),
        event_type="legacy_core_authority_quarantined", source="kai-trading-exec",
        summary={"prior_status": "filled", "protective_exits_preserved": True},
        payload={"reason_code": "persisted_v4_contract_not_proven", "manual_review_required": True},
    ))
    db.commit()
    inputs["snapshot"].holdings.append(BrokerAccountHolding("005930", 5, payload={"prpr": "100"}))
    with pytest.raises(ValueError, match="existing_external_exposure"):
        review_limits(**inputs)
    inputs.update(symbol="000660", quote={**book(9990), "symbol": "000660"})
    assert review_limits(**inputs)["risk_left_krw"] == 119_500


@pytest.mark.parametrize("fault", ["unconfirmed", "ambiguous_legacy", "missing_price", "unknown_book", "mixed"])
def test_uncertain_exposure_is_never_treated_as_free_capacity(inputs, fault):
    ledger = inputs["ledger"]
    if fault == "unconfirmed":
        inputs["snapshot"].open_orders.append(BrokerAccountOpenOrder("005930", "buy", 5))
    elif fault == "ambiguous_legacy":
        inputs["snapshot"].holdings.append(BrokerAccountHolding("005930", 1, payload={"prpr": "100"}))
    elif fault == "missing_price":
        inputs["snapshot"].holdings.append(BrokerAccountHolding("005930", 1))
    elif fault == "unknown_book":
        ledger.mark_unknown(entry(ledger)["key"])
    else:
        key = entry(ledger)["key"]
        ledger.bind(key, "20270104:KRX:123")
        ledger.apply(key, "20270104:KRX:123", filled_qty=10, filled_value=100000, fees=20)
        inputs["snapshot"].holdings.append(BrokerAccountHolding("005930", 11, payload={"prpr": "10000"}))
    with pytest.raises(ValueError):
        review_limits(**inputs)


def test_lane_available_cash_counts_own_reservations_once(inputs):
    ledger = inputs["ledger"]
    entry(ledger)
    inputs.update(symbol="000660", quote={**book(9990), "symbol": "000660"}, strategy="short")
    inputs["snapshot"] = replace(inputs["snapshot"], buying_power=Decimal(5_000_000))
    assert review_limits(**inputs) == {
        "lane_cash_krw": 4_378_886, "risk_left_krw": 117_500,
        "account_equity_krw": 8_000_000, "symbol_room_krw": 2_400_000,
    }


def test_native_skip_never_hides_a_conflicting_position(inputs):
    ledger, db = inputs["ledger"], inputs["db"]
    key = entry(ledger)["key"]
    ledger.bind(key, "20270104:KRX:123")
    ledger.apply(key, "20270104:KRX:123", filled_qty=10, filled_value=100000, fees=20)
    holding = position(inputs["settings"], 10)
    holding.base_quantity = Decimal(11)
    db.add(holding)
    db.commit()
    inputs["snapshot"].holdings.append(BrokerAccountHolding("005930", 10, payload={"prpr": "10000"}))
    with pytest.raises(ValueError, match="position_quantity_conflict"):
        review_limits(**inputs)


@pytest.mark.parametrize("configured, remaining", [("0.01", 77_500), ("0.02", 117_500)])
def test_both_lanes_can_trade_one_native_symbol_under_the_lower_risk_cap(inputs, configured, remaining):
    inputs["settings"] = inputs["settings"].model_copy(update={"exec_agent_max_trade_risk_pct": Decimal(configured)})
    entry(inputs["ledger"])
    assert review_limits(**inputs)["risk_left_krw"] == remaining


def test_unmatched_local_order_excludes_only_its_symbol_even_with_native_reservation(inputs):
    settings, db = inputs["settings"], inputs["db"]
    buy, _ = family(settings, "other-buy")
    submitted = order(settings, buy, "456", 2, status="submitted")
    submitted.limit_price = Decimal(10000)
    db.add(submitted)
    db.commit()
    entry(inputs["ledger"])
    with pytest.raises(ValueError, match="existing_external_exposure"):
        review_limits(**inputs)
    inputs.update(symbol="000660", quote={**book(9990), "symbol": "000660"})
    assert review_limits(**inputs)["risk_left_krw"] == 97_500


def _pending(inputs, key):
    db, settings = inputs["db"], inputs["settings"]
    buy, _ = family(settings, "submission")
    pending = order(settings, buy, "native", 10, status="submission_pending")
    pending.idempotency_key = key
    pending.broker_order_id = None
    pending.limit_price = Decimal(10000)
    db.add(pending)
    db.commit()
    inputs["ledger"].claim_submission(key, now=NOW)
    return pending


def test_final_locks_exclude_only_the_same_unsubmitted_intent(inputs):
    inputs.update(strategy="short", snapshot=replace(inputs["snapshot"], buying_power=Decimal(5_000_000)))
    before = review_limits(**inputs)
    key = entry(inputs["ledger"])["key"]
    assert review_limits(**inputs, exclude_key=key) == before
    _pending(inputs, key)
    assert review_limits(**inputs, exclude_key=key) == before
    inputs["snapshot"].open_orders.append(BrokerAccountOpenOrder("000660", "buy", 1, limit_price=Decimal(10000)))
    assert review_limits(**inputs, exclude_key=key)["risk_left_krw"] == 110_000
    inputs["snapshot"].open_orders.append(BrokerAccountOpenOrder("005930", "buy", 1, limit_price=Decimal(10000)))
    with pytest.raises(ValueError, match="existing_external_exposure"):
        review_limits(**inputs, exclude_key=key)


@pytest.mark.parametrize("fault", ["strategy", "wrong_key", "already_sent", "price", "missing_journal"])
def test_exclusion_cannot_remove_another_or_unknown_order(inputs, fault):
    inputs.update(strategy="short")
    key = entry(inputs["ledger"])["key"]
    if fault == "missing_journal":
        inputs["ledger"].claim_submission(key, now=NOW)
    else:
        pending = _pending(inputs, key)
        if fault == "strategy":
            inputs["strategy"] = "signal"
        elif fault == "wrong_key":
            key = key.replace("005930", "000660")
        elif fault == "already_sent":
            pending.broker_order_id = "999"
        elif fault == "price":
            pending.limit_price = Decimal(11000)
        inputs["db"].commit()
    with pytest.raises(ValueError, match="unverified_review_exclusion"):
        review_limits(**inputs, exclude_key=key)
