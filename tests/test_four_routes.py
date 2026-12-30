from pathlib import Path

import pytest
from app.core.config import Settings
from app.services.four_account import four_account_scope
from app.services.four_ledger import FourLedger
from app.services.four_routes import AccountBook, SplitAccounts
from test_four_execution import NOW, entry


def account(root: Path, family: str) -> AccountBook:
    stock = family == "stock"
    settings = Settings(
        runtime_mode="mock", runtime_broker_provider="kis", automation_enabled=True,
        kis_account_number="12345678" if stock else "23456789",
        kis_account_product_code="01", kis_app_key=f"{family}-lab-app-key",
        kis_app_secret=f"{family}-lab-secret",
        account_drawdown_recovery_scope_secret=f"{family}-private-example-key-for-testing-only",
    )
    path = root / f"{family}.db"
    ledger = FourLedger(path, mode="mock", account_scope=four_account_scope(settings))
    ledger.initialize(8_958_772 if stock else 0, family=family)
    return AccountBook(settings, path)


def test_etf_unavailable_never_borrows_or_holds_stock_funds(tmp_path):
    stock = account(tmp_path, "stock")
    routes = SplitAccounts(stock)
    with pytest.raises(ValueError, match="etf_account_missing"):
        routes.resolve("plain", now=NOW)
    with pytest.raises(ValueError, match="unknown"):
        routes.resolve("legacy", now=NOW)
    for lane in ("short", "signal"):
        route = routes.resolve(lane, now=NOW)
        assert route.ledger.snapshot(lane)["available"] == 4_479_386
    assert not stock.ledger.orders()


def test_split_routes_and_restart_bind_each_ledger_to_its_account(tmp_path):
    stock, etf = account(tmp_path, "stock"), account(tmp_path, "etf")
    routes = SplitAccounts(stock, etf)
    for lane in ("plain", "leveraged"):
        assert routes.resolve(lane, now=NOW) is etf
        assert sum(etf.ledger.snapshot(lane, i)["available"] for i in range(5)) == 5_000_000
    with pytest.raises(ValueError, match="same_account"):
        SplitAccounts(stock, stock).resolve("plain", now=NOW)
    with pytest.raises(ValueError, match="shared_ledger"):
        SplitAccounts(stock, AccountBook(etf.settings, stock.path)).resolve("leveraged", now=NOW)
    with pytest.raises(ValueError):
        SplitAccounts(AccountBook(stock.settings, etf.path), etf).resolve("short", now=NOW)
    with pytest.raises(ValueError):
        SplitAccounts(etf, stock).resolve("plain", now=NOW)
    entry(stock.ledger)
    assert not etf.ledger.orders()
    assert len(account(tmp_path, "stock").ledger.active()) == 1


def test_wrong_lane_even_with_same_account_and_valid_proof(tmp_path):
    stock = account(tmp_path, "stock")
    row = entry(stock.ledger)
    with pytest.raises(ValueError, match="strategy_mismatch"):
        SplitAccounts(stock).prepare(
            strategy="signal", key=row["key"], now=NOW, db=None, authority=None,
        )


@pytest.mark.parametrize("side", ["buy", "sell"])
def test_generic_dispatch_and_retry_do_not_revive_a_changed_native_plan(side):
    from app.api.schemas.execution import PlaceOrderRequest
    from app.models.runtime import BrokerOrder, ExecutionPlanItem
    from app.services.broker_orders import (
        _plan_item_state_error,
        _plan_item_submission_identity,
    )
    from app.services.rejected_order_retries import _plan_item_allows_retry

    item = ExecutionPlanItem(
        status="broker_order_rejected", side=side, risk_context={"four_origin": {"key": "first"}},
    )
    order = BrokerOrder(side=side)
    assert not _plan_item_allows_retry(plan_item=item, order=order, at=NOW)
    command = PlaceOrderRequest(
        symbol="005930", side=side, quantity=1, order_type="limit", limit_price=10000,
        idempotency_key="test-guard-kis-four-order", exchange="KRX",
    )
    item.status = "watch_buy_triggered_pending_dispatch"
    assert _plan_item_state_error(plan_item=item, command=command).status_code == 409
    identity = _plan_item_submission_identity(item)
    item.risk_context = {"four_origin": {"key": "second"}}
    assert _plan_item_submission_identity(item) != identity


def sign(root, route, row, now):
    import os
    from datetime import datetime

    from app.services.four_authority import FourAuthority
    from app.services.four_origin import (
        FourApproval,
        four_inventory_digest,
        four_reservation_digest,
    )

    records, key = root / "records", root / "test-only.key"
    records.mkdir(exist_ok=True, mode=0o700)
    if not key.exists():
        key.write_bytes(os.urandom(32))
        key.chmod(0o600)
    publisher = FourAuthority(route.settings, records, key, clock=lambda: now)
    publisher.publish(FourApproval(
        mode="mock", account_scope=four_account_scope(route.settings), key=row["key"],
        approved_at=now, expires_at=datetime.fromisoformat(row["metadata"]["expires_at"]),
        reservation_digest=four_reservation_digest(row), evidence_digest="d" * 64,
        capital_digest="e" * 64, leverage_digest="f" * 64,
        inventory_digest=four_inventory_digest(row, route.ledger.orders()),
    ))
    return FourAuthority(route.settings, records, key, clock=lambda: now)


def database(root):
    from app.db.base import Base
    from app.models.runtime import RuntimeControlState
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine(f"sqlite:///{root}/plans.db")
    Base.metadata.create_all(engine)
    with Session(engine) as db, db.begin():
        db.add(RuntimeControlState(id="global", mode="mock", paused=False))
    return engine


@pytest.mark.parametrize("reason", ["wrong_account", "revoked", "expired", "paused", "duplicate"])
def test_dispatch_rechecks_after_staging_and_restart(tmp_path, reason):
    from datetime import timedelta

    from app.models.runtime import RuntimeControlState
    from sqlalchemy.orm import Session

    routes = SplitAccounts(account(tmp_path, "stock"), account(tmp_path, "etf"))
    row = entry(routes.stock.ledger)
    approval = sign(tmp_path, routes.stock, row, NOW)
    engine = database(tmp_path)
    args = {"strategy": "short", "key": row["key"], "now": NOW, "authority": approval}
    with Session(engine) as db, db.begin():
        args["item_id"] = routes.prepare(db=db, **args)
    engine.dispose()
    with Session(engine) as db:
        if reason == "revoked":
            approval.revoke(row["key"])
        elif reason == "wrong_account":
            args["authority"] = type(approval)(routes.etf.settings, approval.directory, approval.key_path)
        elif reason == "expired":
            args["now"] += timedelta(seconds=3)
        elif reason == "paused":
            with db.begin():
                db.get(RuntimeControlState, "global").paused = True
        else:
            routes.claim_rehearsal(db=db, **args)
        with pytest.raises(ValueError):
            routes.claim_rehearsal(db=db, **args)
    assert routes.stock.ledger.order(row["key"])["state"] == ("unknown" if reason == "duplicate" else "reserved")
    assert not routes.etf.ledger.orders()


@pytest.mark.parametrize("location", ["metadata", "original_command", "final_broker_command"])
def test_retry_refuses_native_order_even_if_item_lost_origin(location):
    from app.models.runtime import BrokerOrder, ExecutionPlanItem
    from app.services.rejected_order_retries import _plan_item_allows_retry

    meta = {"four_origin": {"key": "retained"}}
    saved = {location: meta if location == "metadata" else {"metadata": meta}}
    item = ExecutionPlanItem(status="broker_order_rejected", side="sell", risk_context={})
    order = BrokerOrder(side="sell", request_metadata=saved)
    assert not _plan_item_allows_retry(plan_item=item, order=order, at=NOW)


def test_missing_etf_file_is_local_to_etf(tmp_path):
    stock, etf = account(tmp_path, "stock"), account(tmp_path, "etf")
    routes = SplitAccounts(stock, AccountBook(etf.settings, tmp_path / "unavailable"))
    with pytest.raises(ValueError, match="ledger_unavailable"):
        routes.resolve("plain", now=NOW)
    assert routes.resolve("short", now=NOW) == stock


@pytest.mark.parametrize("marker", ["plan", "source", "trusted_order_origin", "other"])
def test_surviving_source_still_blocks_legacy_routes_after_nested_tags_are_lost(marker):
    from app.api.schemas.execution import PlaceOrderRequest
    from app.models.runtime import BrokerOrder, ExecutionPlan, ExecutionPlanItem
    from app.services.broker_orders import _plan_item_state_error
    from app.services.rejected_order_retries import _plan_item_allows_retry

    item = ExecutionPlanItem(
        status="broker_order_rejected", side="sell", risk_context={},
        plan=ExecutionPlan(source="kai-four-model" if marker == "plan" else "kai-trading-core"),
    )
    saved = {marker: "kai-four-model:stock" if marker == "source" else "kai-four-model"}
    order = BrokerOrder(side="sell", request_metadata=saved)
    assert _plan_item_allows_retry(plan_item=item, order=order, at=NOW) is (marker == "other")
    item.status = "stop_sell_triggered_pending_dispatch"
    command = PlaceOrderRequest(
        symbol="005930", side="sell", quantity=1, order_type="limit", limit_price=10000,
        idempotency_key="test-fallback-source-kis-four-order", exchange="KRX",
    )
    blocked = _plan_item_state_error(plan_item=item, command=command)
    assert (blocked is not None) is (marker == "plan")
