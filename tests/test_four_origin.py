from datetime import datetime, timedelta
from decimal import Decimal
from unittest.mock import Mock

import pytest
from app.api.schemas.execution import parse_core_execution_plan_v4
from app.core.config import Settings
from app.services.account_drawdown_recovery import recovery_account_fingerprint
from app.services.broker_orders import _plan_item_state_error, _validate_plan_item
from app.services.execution_account_route import validate_kis_account_route
from app.services.execution_jobs import materialize_execution_jobs
from app.services.execution_semantics import is_watch_buy_intent
from app.services.four_execution import apply_receipt, reserve_etf, reserve_exit
from app.services.four_ledger import FourLedger
from app.services.four_origin import (
    FourApproval,
    build_four_origin,
    four_reservation_digest,
    verify_four_origin,
)
from app.services.monitoring import materialize_monitoring_plan_items
from pydantic import ValidationError
from sqlalchemy import inspect
from test_four_execution import NOW, book, entry, fill


@pytest.fixture
def account(tmp_path):
    settings = Settings(
        database_url="sqlite:///:memory:", runtime_mode="mock", runtime_broker_provider="kis",
        kis_account_number="12345678", kis_account_product_code="01",
        account_drawdown_recovery_scope_secret="private-example-key-for-offline-tests",
    )
    path = tmp_path / "ledger.db"
    scope = recovery_account_fingerprint(settings)
    ledger = FourLedger(path, mode="mock", account_scope=scope)
    ledger.initialize(2_000_000)
    return settings, ledger, path


def approved(account, row, now=NOW, **extra):
    settings, ledger, path = account
    fields = {
        "key": row["key"], "mode": "mock", "account_scope": recovery_account_fingerprint(settings),
        "reservation_digest": four_reservation_digest(ledger.order(row["key"])),
        "evidence_digest": "c" * 64, "approved_at": now,
        "expires_at": datetime.fromisoformat(row["metadata"]["expires_at"]),
        **extra,
    }
    return {
        "settings": settings, "ledger_path": path, "key": row["key"], "now": now,
        "read_approval": Mock(return_value=FourApproval(**fields)),
    }


def test_native_plan_is_quarantined_and_cannot_be_replayed_through_v4_or_old_monitor(account):
    settings, ledger, _ = account
    request = approved(account, entry(ledger))
    origin = build_four_origin(**request)
    plan, command = origin.plan, origin.command
    (item,) = plan.items
    assert inspect(plan).transient and inspect(item).transient
    assert plan.source == "kai-four-model" and plan.status == "four_pending"
    assert not item.decision_agent_name and not plan.strategy_run_id
    assert "rule_origin" not in item.risk_context
    assert item.risk_context["four_origin"]["horizon_sessions"] == 3
    assert command.execution_plan_item_id == item.id and command.idempotency_key == request["key"]
    assert command.quantity == 10 and command.limit_price == Decimal(10000)
    assert command.symbol == "005930" and command.exchange == "KRX"
    assert is_watch_buy_intent(item.intent)
    assert _validate_plan_item(plan_item=item, command=command) is None
    assert validate_kis_account_route(
        settings=settings, provider="kis", risk_context=item.risk_context,
        quantity_policy=item.quantity_policy, require_binding=True,
    ) is None
    materialize_execution_jobs(plan)
    materialize_monitoring_plan_items(plan, effective_at=NOW)
    assert item.status == "contract_quarantined" and not item.jobs
    assert _plan_item_state_error(plan_item=item, command=command).status_code == 409
    assert verify_four_origin(**request, item=item) == command
    with pytest.raises(ValidationError):
        parse_core_execution_plan_v4(plan.raw_payload)
    assert "12345678" not in str(plan.raw_payload) + str(item.risk_context) + str(command)


OPEN = NOW.replace(minute=0, second=5)


def etf(ledger, strategy, symbol="069500", lot=0, side="buy", window="open", now=OPEN):
    price = 20000 if symbol == "122630" else 50000
    return reserve_etf(
        ledger, {"strategy": strategy, "lot": lot, "symbol": symbol, "side": side,
                 "limit_price": price, "quantity": 2},
        session="2027-01-04", window=window, now=now, fee_buffer=100,
        quotes={sym: {"ask": p, "bid": p, "as_of": now.isoformat()}
                for sym, p in [("069500", 50000), (symbol, price)]},
    )


def settle(ledger, row):
    order_id = "20270104:KRX:011"
    ledger.bind(row["key"], order_id)
    ledger.apply(row["key"], order_id, filled_qty=2, filled_value=100000, fees=1)


def test_funds_bind_distinct_lots_and_require_approved_backing(account):
    from app.services.four_origin import four_inventory_digest

    _, ledger, _ = account
    rows = [etf(ledger, "plain"), etf(ledger, "plain", lot=1), etf(ledger, "leveraged")]
    with pytest.raises(ValueError, match="etf_capital"):
        build_four_origin(**approved(account, rows[0], OPEN))
    requests = [approved(account, row, OPEN, capital_digest="d" * 64) for row in rows]
    one, two = [build_four_origin(**req) for req in requests[:2]]
    assert one.command.symbol == two.command.symbol == "069500"
    assert one.plan.id != two.plan.id
    with pytest.raises(ValueError, match="leverage_permission"):
        build_four_origin(**requests[2])
    third = build_four_origin(**approved(account, rows[2], OPEN, capital_digest="d" * 64,
                                         leverage_digest="e" * 64))
    assert third.plan.id not in (one.plan.id, two.plan.id)
    settle(ledger, rows[2])
    lever = etf(ledger, "leveraged", "122630")
    terms = {"capital_digest": "d" * 64, "leverage_digest": "e" * 64}
    with pytest.raises(ValueError, match="inventory"):
        build_four_origin(**approved(account, lever, OPEN, **terms))
    intent = build_four_origin(**approved(account, lever, OPEN, **terms,
                                          inventory_digest=four_inventory_digest(lever, ledger.orders())))
    assert intent.command.symbol == "122630" and intent.command.quantity == 2


def test_stock_exit_binds_confirmed_parent_and_never_becomes_legacy_sell(account):
    from app.services.four_origin import four_inventory_digest

    _, ledger, _ = account
    key, proof = fill(ledger)
    apply_receipt(ledger, key, proof, fees=12)
    row = reserve_exit(ledger, key, book(9700), now=NOW)
    with pytest.raises(ValueError, match="inventory"):
        build_four_origin(**approved(account, row))
    request = approved(account, row, inventory_digest=four_inventory_digest(row, ledger.orders()))
    origin = build_four_origin(**request)
    (item,) = origin.plan.items
    assert item.risk_context["four_origin"]["parent"] == key
    assert origin.command.side == "sell" and item.intent == "four_sell"
    assert _validate_plan_item(plan_item=item, command=origin.command) is None
    materialize_monitoring_plan_items(origin.plan, effective_at=NOW)
    assert item.status == "contract_quarantined" and not item.jobs
    assert verify_four_origin(**request, item=item) == origin.command


def test_another_lanes_parent_cannot_spend_same_symbol_inventory(account):
    from app.services.four_origin import four_inventory_digest

    _, ledger, _ = account
    key, receipt = fill(ledger)
    apply_receipt(ledger, key, receipt, fees=12)
    fake = key.replace("short", "signal")
    row = ledger.reserve(f"{fake}:exit:0", "short", "005930", "sell", 1, 9700, metadata={
        "parent": fake, "session": "2027-01-04", "reason": "stop",
        "expires_at": (NOW + timedelta(seconds=3)).isoformat(),
    })
    with pytest.raises(ValueError, match="parent"):
        four_inventory_digest(row, ledger.orders())


@pytest.mark.parametrize("changes", [
    {"key": "2027-01-04:signal:005930:entry"}, {"mode": "live"}, {"account_scope": "b" * 24},
    {"reservation_digest": "a" * 64}, {"approved_at": NOW + timedelta(seconds=1)},
    {"expires_at": NOW + timedelta(seconds=2)}, {"approved_at": NOW - timedelta(seconds=2)},
])
def test_approval_binds_mode_account_terms_and_deadline(account, changes):
    request = approved(account, entry(account[1]), **changes)
    with pytest.raises(ValueError):
        build_four_origin(**request)


def test_absent_untrusted_revoked_or_reused_approval_cannot_enable_orders(account):
    _, ledger, _ = account
    row = entry(ledger)
    request = approved(account, row)
    origin = build_four_origin(**request)
    reader = request["read_approval"]
    approval = reader.return_value
    for source in (None, lambda **kw: None, lambda **kw: approval.model_dump()):
        with pytest.raises(ValueError, match="four_model_approval_missing"):
            verify_four_origin(**{**request, "read_approval": source}, item=origin.plan.items[0])
    with pytest.raises(ValueError, match="expired"):
        build_four_origin(**{**request, "now": NOW + timedelta(seconds=3)})
    ledger.claim_submission(row["key"], now=NOW)
    with pytest.raises(ValueError, match="reservation_unavailable"):
        verify_four_origin(**request, item=origin.plan.items[0])


@pytest.mark.parametrize("field", ["status", "quantity", "account", "evidence", "decision", "limit", "raw"])
def test_plan_substitution_cannot_change_trusted_command(account, field):
    request = approved(account, entry(account[1]))
    origin = build_four_origin(**request)
    (item,) = origin.plan.items
    if field == "status":
        item.status = "watch_monitoring_active"
    elif field == "quantity":
        item.quantity_policy["quantity"] = 11
    elif field == "account":
        del item.risk_context["execution_account_route"]
    elif field == "evidence":
        item.risk_context["four_origin"]["evidence_digest"] = "d" * 64
    elif field == "decision":
        item.decision_agent_name = "signal-decider"
    elif field == "limit":
        item.limit_price = Decimal(9900)
    elif field == "raw":
        origin.plan.raw_payload = {}
    with pytest.raises(ValueError, match="plan_binding"):
        verify_four_origin(**request, item=item)


def test_prepared_contract_survives_storage_and_public_v4_cannot_grant_it(account):
    from app.models.runtime import BrokerOrder, ExecutionPlan, ExecutionPlanItem
    from fastapi.testclient import TestClient
    from sqlalchemy import select
    from test_core_handoff_v4 import _build_test_app

    settings, ledger, _ = account
    request = approved(account, entry(ledger))
    origin = build_four_origin(**request)
    app, engine = _build_test_app(settings=settings)
    with TestClient(app) as client:
        forged = {"origin_type": "four", **origin.plan.raw_payload}
        response = client.post("/v4/execution-plans", json=forged)
        assert response.status_code == 422
        with app.state.db_session_factory() as db:
            assert db.scalar(select(ExecutionPlan)) is None
            db.add(origin.plan)  # Test-only persistence. The builder itself never writes.
            db.commit()
        with app.state.db_session_factory() as db:
            item = db.get(ExecutionPlanItem, origin.command.execution_plan_item_id)
            assert verify_four_origin(**request, item=item) == origin.command
            assert item.jobs == [] and db.scalar(select(BrokerOrder)) is None
            assert item.status == "contract_quarantined" and ledger.order(request["key"])["state"] == "reserved"
    engine.dispose()


def test_fixed_signal_exit_deadline_is_retained_separately_from_short_and_legacy_five_sessions(account):
    _, ledger, _ = account
    first = entry(ledger)
    later = entry(ledger, strategy="signal", horizon_sessions=20,
                  last_session="2027-01-29", close_exit_at="2027-01-29T15:19:00+09:00")
    short = build_four_origin(**approved(account, first))
    signal = build_four_origin(**approved(account, later))
    assert short.plan.id != signal.plan.id
    assert short.command.symbol == signal.command.symbol
    assert signal.plan.items[0].risk_context["four_origin"]["horizon_sessions"] == 20
    assert signal.plan.items[0].risk_context["four_origin"]["close_exit_at"] == "2027-01-29T15:19:00+09:00"


@pytest.mark.parametrize("bad", ["capital", "mode", "identity", "product", "missing_secret"])
def test_incomplete_or_foreign_account_never_returns_a_command(account, bad):
    request = approved(account, entry(account[1]))
    changes = {
        "capital": {"runtime_broker_provider": "upbit"},
        "mode": {"runtime_mode": "paper"},
        "identity": {"kis_account_number": "11111111"},
        "product": {"kis_account_product_code": "11"},
        "missing_secret": {"account_drawdown_recovery_scope_secret": ""},
    }
    request["settings"] = request["settings"].model_copy(update=changes[bad])
    with pytest.raises(ValueError):
        build_four_origin(**request)


def test_etf_sale_needs_same_lot_receipt_and_never_credits_other_books(account):
    from app.services.four_origin import four_inventory_digest

    _, ledger, _ = account
    seed = etf(ledger, "plain", lot=2)
    settle(ledger, seed)
    when = OPEN.replace(hour=15, minute=21)
    sale = etf(ledger, "plain", lot=2, side="sell", window="close", now=when)
    inventory = four_inventory_digest(sale, ledger.orders())
    origin = build_four_origin(**approved(account, sale, when, inventory_digest=inventory))
    assert origin.command.side == "sell" and origin.command.symbol == "069500"
    assert origin.plan.items[0].risk_context["four_origin"]["lot"] == 2
    with pytest.raises(ValueError, match="inventory"):
        four_inventory_digest({**sale, "lot": 1}, ledger.orders())


def test_a_trusted_digest_does_not_let_raw_ledger_payload_impersonate_a_plan(account):
    _, ledger, _ = account
    row = ledger.reserve(
        "2027-01-04:short:005930:entry", "short", "005930", "buy", 1, 10000,
        metadata={"session": "2027-01-04", "expires_at": (NOW + timedelta(seconds=3)).isoformat(),
                  "decision_agent_name": "signal-decider", "approved": True},
    )
    with pytest.raises(ValueError, match="unexpected_stock_metadata"):
        build_four_origin(**approved(account, row))


def test_prior_approval_cannot_survive_a_new_claim_while_reading(account):
    request = approved(account, entry(account[1]))
    token = request["read_approval"].return_value

    def read_once(**kwargs):
        account[1].claim_submission(request["key"], now=NOW)
        return token

    with pytest.raises(ValueError, match="reservation_unavailable"):
        build_four_origin(**{**request, "read_approval": read_once})


@pytest.mark.parametrize(("reason", "price"), [("stop", 10300), ("target", 9700), ("expiry", 10300)])
def test_approval_cannot_substitute_stock_exit_trigger(account, reason, price):
    from app.services.four_origin import four_inventory_digest

    _, ledger, _ = account
    parent, receipt = fill(ledger)
    apply_receipt(ledger, parent, receipt, fees=12)
    row = ledger.reserve(f"{parent}:exit:0", "short", "005930", "sell", 1, price, metadata={
        "parent": parent, "session": "2027-01-04", "reason": reason,
        "expires_at": (NOW + timedelta(seconds=3)).isoformat(),
    })
    request = approved(account, row, inventory_digest=four_inventory_digest(row, ledger.orders()))
    with pytest.raises(ValueError, match="exit_trigger"):
        build_four_origin(**request)


def test_naive_reservation_expiry_cannot_match_even_with_a_fresh_approval(account):
    _, ledger, _ = account
    row = ledger.reserve("2027-01-04:open:plain:0:069500:buy", "plain", "069500", "buy", 1, 50000, metadata={
        "session": "2027-01-04", "window": "open", "expires_at": "2027-01-04T10:00:10",
    })
    request = approved(account, row, OPEN, expires_at=OPEN + timedelta(seconds=5), capital_digest="a" * 64)
    with pytest.raises(ValueError, match="expiry"):
        build_four_origin(**request)


def test_concurrent_reads_produce_one_identity_without_claiming_anything(account):
    from concurrent.futures import ThreadPoolExecutor

    request = approved(account, entry(account[1]))
    with ThreadPoolExecutor(max_workers=2) as workers:
        first, second = workers.map(lambda _: build_four_origin(**request), range(2))
    assert first.plan.id == second.plan.id and first.command == second.command
    assert account[1].order(request["key"])["state"] == "reserved"
