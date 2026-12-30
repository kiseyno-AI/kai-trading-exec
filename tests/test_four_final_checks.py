"""Last-moment checks on a committed proposal, using only local evidence."""

from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest
from app.broker.base import (
    BrokerAccountHolding,
    BrokerAccountOpenOrder,
    BrokerAccountSnapshot,
)
from app.models.runtime import BrokerOrder, ExecutionPlanItem, RuntimeControlState
from app.services.four_final_checks import check_final_risk
from sqlalchemy.orm import Session
from test_four_execution import NOW, book, entry
from test_four_staged import MockBook


@pytest.fixture
def proposal(tmp_path):
    ledger = MockBook(tmp_path / "stock")
    ledger.initialize(2_000_000, family="stock")
    row = entry(ledger)
    command = ledger.command(row, NOW)
    with Session(ledger.engine) as db:
        item = db.get(ExecutionPlanItem, command.execution_plan_item_id)
        db.add(BrokerOrder(
            execution_plan_item_id=item.id, mode="mock", broker_name="kis", status="submission_pending",
            symbol=row["symbol"], side=row["side"], quantity=10, idempotency_key=row["key"],
            venue="KRX", asset_class="stock", limit_price=10_000,
        ))
        db.commit()
        snapshot = BrokerAccountSnapshot(
            observed_at=NOW, available_cash=Decimal(2_000_000), total_asset_value=Decimal(2_000_000),
            previous_total_asset_value=Decimal(2_000_000), unrealized_pnl=Decimal(0),
        )
        yield {"db": db, "adapter": SimpleNamespace(provider="kis"), "settings": ledger.settings, "item": item, "row": row, "command": command,
                   "now": NOW, "snapshot": snapshot, "quote": book(9990)}


def test_committed_pending_order_cannot_outlive_a_runtime_hold(proposal):
    db = proposal["db"]
    state = db.get(RuntimeControlState, "global")
    state.paused = True
    db.commit()
    with pytest.raises(ValueError, match="paused"):
        check_final_risk(**proposal)
    state.paused = False
    db.commit()
    assert check_final_risk(**proposal) is None


@pytest.mark.parametrize("change", [
    {"symbol": "123456"}, {"halted": True}, {"bid": 10_001}, {"ask": 10_010},
    {"ask_size": 9}, {"ask_size": True}, {"observed_at": NOW.replace(tzinfo=None).isoformat()},
    {"observed_at": (NOW - timedelta(seconds=3)).isoformat()},
    {"observed_at": (NOW + timedelta(seconds=1)).isoformat()},
])
def test_only_the_exact_fresh_executable_book_is_accepted(proposal, change):
    proposal["quote"].update(change)
    with pytest.raises(ValueError):
        check_final_risk(**proposal)


def test_special_krx_open_and_the_order_expiry_still_apply(proposal):
    for stamp in (NOW.replace(hour=9), NOW + timedelta(seconds=3)):
        with pytest.raises(ValueError):
            check_final_risk(**{**proposal, "quote": book(9990, stamp), "now": stamp})


@pytest.mark.parametrize("change", [
    {"observed_at": NOW - timedelta(hours=1)}, {"observed_at": NOW + timedelta(minutes=3)},
    {"holdings_complete": False}, {"open_orders_complete": False},
    {"payload": {"open_orders_error": {"degraded": True}}},
    {"payload": {"exchange": "US"}}, {"payload": {"account_number_masked": "****9999"}},
    {"previous_total_asset_value": Decimal(2_500_000)}, {"unrealized_pnl": Decimal(-120_000)},
    {"available_cash": None}, {"available_cash": Decimal(100_499)}, {"buying_power": Decimal(0)},
    {"open_orders": [BrokerAccountOpenOrder("005930", "sell", 1, limit_price=Decimal(9_990))]},
    {"open_orders": [BrokerAccountOpenOrder("123456", "buy", 1000, limit_price=Decimal(2_000))]},
    {"holdings": [BrokerAccountHolding("005930", 100, unrealized_pnl_pct=Decimal(0),
                                       payload={"market_value": "1000000"})]},
])
def test_account_evidence_and_cash_reservations_are_rechecked(proposal, change):
    proposal["snapshot"] = replace(proposal["snapshot"], **change)
    with pytest.raises(ValueError):
        check_final_risk(**proposal)


def test_daily_limit_still_applies_to_native_orders(proposal):
    proposal["settings"] = proposal["settings"].model_copy(update={"exec_agent_max_daily_new_buy_notional": Decimal(99_999)})
    with pytest.raises(ValueError, match="daily_new_buy"):
        check_final_risk(**proposal)


@pytest.fixture
def protective_exit(tmp_path):
    from app.services.four_execution import apply_receipt, reserve_exit
    from test_four_execution import fill

    ledger = MockBook(tmp_path / "owned")
    ledger.initialize(2_000_000, family="stock")
    key, receipt = fill(ledger)
    apply_receipt(ledger, key, receipt, fees=0)
    quote = book(9800)
    row = reserve_exit(ledger, key, quote, now=NOW)
    command = ledger.command(row, NOW)
    with Session(ledger.engine) as db:
        state = db.get(RuntimeControlState, "global")
        state.paused = state.hourly_risk_off_active = True
        db.commit()
        item = db.get(ExecutionPlanItem, command.execution_plan_item_id)
        snapshot = BrokerAccountSnapshot(
            observed_at=NOW, available_cash=Decimal(0), holdings=[BrokerAccountHolding("005930", 10)],
        )
        yield {"db": db, "adapter": SimpleNamespace(provider="kis"), "settings": ledger.settings,
                   "item": item, "row": row, "command": command, "now": NOW, "snapshot": snapshot, "quote": quote}


def test_protection_survives_buy_holds_but_not_kill_switch(protective_exit):
    assert check_final_risk(**protective_exit) is None
    db = protective_exit["db"]
    db.get(RuntimeControlState, "global").kill_switch_enabled = True
    db.commit()
    with pytest.raises(ValueError, match="kill_switch"):
        check_final_risk(**protective_exit)


@pytest.mark.parametrize("change", [
    {"holdings": [], "positions": []},
    {"holdings": [BrokerAccountHolding("005930", 10, sellable_quantity=9)]},
    {"open_orders": [BrokerAccountOpenOrder("005930", "sell", 1)]},
    {"open_orders": [BrokerAccountOpenOrder("005930", "buy", 1, limit_price=Decimal(9800))]},
    {"open_orders": [BrokerAccountOpenOrder("005930", "buy", 1)]},
])
def test_sell_cannot_cross_or_borrow_already_reserved_inventory(protective_exit, change):
    protective_exit["snapshot"] = replace(protective_exit["snapshot"], **change)
    with pytest.raises(ValueError):
        check_final_risk(**protective_exit)


def test_distinct_etf_session_allows_five_second_book_not_an_expired_quote(tmp_path):
    from test_four_origin import OPEN, etf

    ledger = MockBook(tmp_path / "etf")
    ledger.initialize(0, family="etf")
    row = etf(ledger, "plain")
    command = ledger.command(row, OPEN)
    with Session(ledger.engine) as db:
        item = db.get(ExecutionPlanItem, command.execution_plan_item_id)
        snapshot = BrokerAccountSnapshot(
            observed_at=OPEN, available_cash=Decimal(10_000_000), total_asset_value=Decimal(10_000_000),
            previous_total_asset_value=Decimal(10_000_000), unrealized_pnl=Decimal(0),
        )
        quote = {**book(49_990, OPEN), "symbol": row["symbol"], "bid": 50_000}
        args = {"db": db, "adapter": SimpleNamespace(provider="kis"), "settings": ledger.settings,
                    "item": item, "row": row, "command": command, "snapshot": snapshot, "quote": quote}
        assert check_final_risk(**args, now=OPEN + timedelta(seconds=4)) is None
        with pytest.raises(ValueError):
            check_final_risk(**args, now=OPEN + timedelta(seconds=5))


def test_open_broker_sale_is_not_charged_against_net_sellable_quantity(protective_exit):
    protective_exit["snapshot"] = replace(
        protective_exit["snapshot"], holdings=[BrokerAccountHolding("005930", 12, sellable_quantity=10)],
        positions=[], open_orders=[BrokerAccountOpenOrder("005930", "sell", 2)],
    )
    assert check_final_risk(**protective_exit) is None


@pytest.mark.parametrize("side", ["buy", "sell"])
def test_active_unsent_local_order_in_our_scope_blocks_an_overlapping_exit(protective_exit, side):
    from app.services.position_identity import (
        build_position_identity,
        execution_scope_payload,
    )

    db = protective_exit["db"]
    scope = execution_scope_payload(
        identity=build_position_identity(settings=protective_exit["settings"], provider="kis", exchange="KRX"),
        venue="KRX", asset_class="stock",
    )
    db.add(BrokerOrder(
        mode="mock", broker_name="kis", status="submission_pending", symbol="005930", side=side,
        quantity=1, idempotency_key="another-pending-order", venue="KRX", asset_class="stock",
        limit_price=10_000, request_metadata={"execution_scope": scope},
    ))
    db.commit()
    with pytest.raises(ValueError):
        check_final_risk(**protective_exit)


def test_conflicting_order_and_snapshot_provenance_is_rejected(proposal):
    for command in (
        proposal["command"].model_copy(update={"quantity": 1}),
        proposal["command"].model_copy(update={"metadata": {}}),
    ):
        with pytest.raises(ValueError):
            check_final_risk(**{**proposal, "command": command})
    for change in ({"available_cash": Decimal("NaN")}, {"unrealized_pnl": Decimal("NaN")},
                   {"source": "other:account_snapshot"}, {"diagnostics": None}):
        with pytest.raises(ValueError):
            check_final_risk(**{**proposal, "snapshot": replace(proposal["snapshot"], **change)})


def test_transport_for_another_account_with_the_same_mask_cannot_authorize_a_buy(proposal):
    proposal["adapter"].settings = proposal["settings"].model_copy(update={"kis_account_number": "99995678"})
    proposal["snapshot"] = replace(proposal["snapshot"], payload={"account_number_masked": "****5678"})
    with pytest.raises(ValueError, match="account_snapshot_mismatch"):
        check_final_risk(**proposal)


@pytest.fixture
def guarded_buy(proposal, monkeypatch):
    from app.services import live_market_context as context
    from test_live_market_context import (
        _live_sector_projection,
        _ready_market,
        _snapshot_with_market,
    )

    settings = proposal["settings"].model_copy(update={
        "runtime_mode": "live", "market_context_enabled": True, "market_regime_guard_enabled": True,
        "market_context_base_url": "http://core.test",
    })
    proposal["settings"] = settings
    proposal["adapter"].settings = settings
    prior = NOW.date() - timedelta(days=5)
    calls = []

    def calendar(token, *, market_date):
        calls.append(("calendar", market_date))
        return market_date == prior

    def projection(*, symbol, source_market_date, identity_only=False, **kw):
        calls.append(("sector", symbol, source_market_date, identity_only))
        data = _live_sector_projection(symbol=symbol, observed_at=NOW.isoformat())
        data.update(market_date=str(NOW.date()), source_market_date=str(prior))
        data["sector_identity"].update(mapping_date=str(prior))
        return data

    def breadth(**kw):
        calls.append(("breadth",))
        return _snapshot_with_market(_ready_market("KOSPI", NOW.isoformat(), advancers=700, decliners=100))

    proposal["adapter"].is_krx_trading_day = calendar
    monkeypatch.setattr(context, "_CACHE", {})
    monkeypatch.setattr(context, "_SECTOR_CACHE", {})
    monkeypatch.setattr(context, "_fetch_market_snapshot", breadth)
    monkeypatch.setattr(context, "_fetch_live_sector_projection", projection)
    monkeypatch.setattr(context, "urlopen", lambda *a, **kw: pytest.fail("unexpected network call"))
    return proposal, calls


def test_warmed_native_market_uses_verified_prior_session_without_changing_order(guarded_buy):
    order, calls = guarded_buy
    item = order["item"]
    risk = dict(item.risk_context)
    assert _warm(order) is True
    assert ("sector", item.symbol, NOW.date() - timedelta(days=5), False) in calls
    calls.clear()
    _final_buy(order)
    assert not calls
    assert item.risk_context == risk and item.source_market_date == NOW.date()


def _warm(order):
    from app.services.four_final_checks import warm_four_risk

    return warm_four_risk(order["settings"], order["command"].symbol, NOW, order["snapshot"],
                          adapter=order["adapter"], token="synthetic")


def _final_buy(order):
    from app.services.four_final_checks import _check_buy

    values = {k: v for k, v in order.items() if k != "quote"}
    _check_buy(**values, scope=None, exclude=order["item"].broker_orders[0].id)


@pytest.mark.parametrize("failure", ["stale", "wrong_market", "wrong_symbol", "identity", "pending", "unmapped_holding"])
def test_missing_sector_or_matching_breadth_never_authorizes_a_buy(guarded_buy, monkeypatch, failure):
    from app.services import live_market_context as context

    order, calls = guarded_buy
    original = context._fetch_live_sector_projection

    def corrupt(**kw):
        data = original(**kw)
        if failure == "stale":
            data["observed_at"] = (NOW - timedelta(minutes=10)).isoformat()
        elif failure == "wrong_market":
            data["market"] = data["sector_identity"]["market"] = "KOSDAQ"
        elif failure == "wrong_symbol":
            data["symbol"] = "000660"
        elif failure == "identity" or kw.get("identity_only"):
            data.pop("sector_identity")
        elif failure == "pending":
            data["status"] = "pending_current_session"
        return data

    monkeypatch.setattr(context, "_fetch_live_sector_projection", corrupt)
    if failure == "unmapped_holding":
        holding = BrokerAccountHolding(
            symbol="000660", quantity=2, average_price=Decimal(10000),
            unrealized_pnl=Decimal(0), unrealized_pnl_pct=Decimal(0),
        )
        order["snapshot"] = replace(order["snapshot"], holdings=[holding])
    assert _warm(order) is False
    if failure == "unmapped_holding":
        assert ("sector", "000660", NOW.date() - timedelta(days=5), True) in calls
    calls.clear()
    with pytest.raises(ValueError, match="market_regime_final_evidence_unavailable"):
        _final_buy(order)
    assert not calls


def test_fresh_projection_does_not_disable_market_or_volatility_vetoes(guarded_buy, monkeypatch):
    from app.services import live_market_context as context
    from test_live_market_context import _ready_market, _snapshot_with_market

    order, _ = guarded_buy
    monkeypatch.setattr(context, "_fetch_market_snapshot", lambda **kw: _snapshot_with_market(
        _ready_market("KOSPI", NOW.isoformat(), advancers=50, decliners=700),
    ))
    assert _warm(order) is True
    with pytest.raises(ValueError, match="market_regime_final_boundary_changed"):
        _final_buy(order)
    order["settings"] = order["settings"].model_copy(update={"vol_corr_sizing_enabled": True})
    with pytest.raises(ValueError, match="vol_corr_quantity_cap_changed"):
        _final_buy(order)


def test_no_broker_calendar_guess_or_reuse_for_another_snapshot(guarded_buy, monkeypatch):
    order, calls = guarded_buy
    assert _warm(order) is True
    order["snapshot"] = replace(order["snapshot"])
    with pytest.raises(ValueError, match="market_regime_final_evidence_unavailable"):
        _final_buy(order)
    monkeypatch.setattr(order["adapter"], "is_krx_trading_day", lambda *a, **kw: None)
    calls.clear()
    assert _warm(order) is False
    assert not calls


def test_calendar_lookup_is_bounded_once_per_snapshot(guarded_buy, monkeypatch):
    order, calls = guarded_buy

    def closed(token, *, market_date):
        calls.append(market_date)
        return False

    monkeypatch.setattr(order["adapter"], "is_krx_trading_day", closed)
    for symbol in ("069500", "114260", "122630"):
        order["command"] = order["command"].model_copy(update={"symbol": symbol})
        assert _warm(order) is False
    assert len(calls) == 5


def test_dual_market_snapshot_never_substitutes_favorable_breadth_for_target(guarded_buy, monkeypatch):
    from app.services import live_market_context as context
    from test_live_market_context import _ready_market

    order, calls = guarded_buy
    original_projection = context._fetch_live_sector_projection
    original_breadth = context._fetch_market_snapshot

    def projection(**kw):
        result = original_projection(**kw)
        result["market"] = result["sector_identity"]["market"] = "KOSDAQ"
        return result

    def breadth(**kw):
        result = original_breadth(**kw)
        result["markets"]["kosdaq"] = _ready_market("KOSDAQ", NOW.isoformat(), advancers=50, decliners=700)
        return result

    monkeypatch.setattr(context, "_fetch_live_sector_projection", projection)
    monkeypatch.setattr(context, "_fetch_market_snapshot", breadth)
    assert _warm(order) is True
    calls.clear()
    with pytest.raises(ValueError, match="market_regime_final_boundary_changed"):
        _final_buy(order)
    assert not calls


def test_cache_expiry_after_warming_requires_another_unlocked_read(guarded_buy):
    order, calls = guarded_buy
    assert _warm(order) is True
    calls.clear()
    order["now"] = NOW + timedelta(minutes=10)
    order["settings"] = order["settings"].model_copy(update={"exec_agent_max_account_snapshot_age_seconds": 720})
    with pytest.raises(ValueError, match="market_regime_final_evidence_unavailable"):
        _final_buy(order)
    assert not calls
