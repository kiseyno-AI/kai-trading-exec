"""Offline native admission must not roll back an account-loss recovery latch."""

from dataclasses import replace
from decimal import Decimal
from types import SimpleNamespace

import pytest
from app.broker.base import BrokerAccountSnapshot
from app.models.runtime import BrokerOrder, ExecutionPlanItemAudit
from app.services import broker_orders, four_gateway
from app.services.account_drawdown_gate import BLOCK_EVENT_TYPE
from app.services.account_drawdown_recovery import recovery_account_fingerprint
from app.services.four_gateway import NativeDispatch
from sqlalchemy import select
from sqlalchemy.orm import Session
from test_four_execution import NOW, book, entry
from test_four_staged import MockBook


@pytest.fixture
def account(tmp_path, monkeypatch):
    ledger = MockBook(tmp_path / "stock")
    ledger.initialize(2_000_000, family="stock")
    healthy = BrokerAccountSnapshot(
        observed_at=NOW, source="kis:account_snapshot", payload={"account_number_masked": "****5678"},
        available_cash=Decimal(2_000_000), total_asset_value=Decimal(2_000_000),
        previous_total_asset_value=Decimal(2_000_000), unrealized_pnl=Decimal(0),
    )
    loss = replace(healthy, total_asset_value=Decimal(1_940_000), asset_change_amount=Decimal(-60_000))
    monkeypatch.setattr(four_gateway, "_capacity", lambda *a: NOW)
    monkeypatch.setattr(four_gateway, "_quote", lambda *a: book(9990))
    monkeypatch.setattr(broker_orders, "_place_at_broker", lambda **kw: pytest.fail("unexpected broker call"))
    return ledger, healthy, loss


def _submit(ledger, row, snapshot):
    command = ledger.command(row, NOW)
    adapter = SimpleNamespace(provider="kis", settings=ledger.settings, get_account_snapshot=lambda token: snapshot)
    route = SimpleNamespace(settings=ledger.settings, ledger=ledger, path=ledger.path)
    authority = SimpleNamespace(read_approval=ledger.context(row, NOW)["read_approval"])
    def manual_policy(family):
        assert family == "stock"
        return {}, "manual"

    issuer = SimpleNamespace(authority=authority, _read_policy=manual_policy)
    gateway = SimpleNamespace(_now=lambda: NOW, _route=lambda strategy: route, issuer=issuer)
    dispatch = NativeDispatch(gateway, route, adapter, "synthetic", row["strategy"], row["key"], {})
    with Session(ledger.engine) as db:
        dispatch.submit(settings=ledger.settings, db=db, adapter=adapter, command=command)


@pytest.mark.parametrize("after_claim", [False, True])
def test_native_loss_persists_once_and_a_single_healthy_snapshot_cannot_release_it(account, monkeypatch, after_claim):
    ledger, healthy, loss = account
    first = entry(ledger)
    if after_claim:
        evaluate = broker_orders._evaluate_final_account_drawdown_boundary
        snapshots = iter([healthy, loss])

        def changing_account(**kw):
            return evaluate(**{**kw, "snapshot": next(snapshots)})

        monkeypatch.setattr(broker_orders, "_evaluate_final_account_drawdown_boundary", changing_account)
    with pytest.raises(ValueError, match="daily_total_asset_drawdown_pct"):
        _submit(ledger, first, loss)
    assert ledger.order(first["key"])["state"] == "rejected"
    second = entry(ledger, strategy="signal", horizon_sessions=20)
    with pytest.raises(ValueError, match="account_drawdown_recovery_required"):
        _submit(ledger, second, healthy)
    with Session(ledger.engine) as db:
        order, = db.scalars(select(BrokerOrder))
        assert order.status == "rejected" and order.idempotency_key == first["key"]
        assert order.last_error_code == "daily_total_asset_drawdown_pct" and not order.last_error_retryable
        assert not order.broker_order_id and not order.submitted_at
        policy = order.request_metadata["account_drawdown_recovery_policy"]
        assert policy["recovery_scope"] == f"kis:{recovery_account_fingerprint(ledger.settings)}:krw"
        assert policy["required_healthy_observations"] == ledger.settings.account_drawdown_recovery_required_healthy_observations
        assert [e.event_type for e in order.events].count("submit_requested") == int(after_claim)
        event, = [e for e in order.events if e.event_type == "submission_blocked"]
        assert event.payload["broker_call_started"] is False
        audit, = db.scalars(select(ExecutionPlanItemAudit).where(ExecutionPlanItemAudit.event_type == BLOCK_EVENT_TYPE))
        assert audit.execution_plan_item_id == order.execution_plan_item_id
        assert audit.summary["gate_name"] == order.last_error_code
