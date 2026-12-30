from datetime import UTC, datetime, timedelta

import pytest
from app.broker.kis import KIS_HASHKEY_PATH
from app.models.runtime import (
    BrokerOrderEvent,
    ExecutionFill,
    ExecutionJob,
    ExecutionPlanItemAudit,
)
from app.services import monitoring
from app.services.unsent_protective_stop import retire_unsent_protective_stop
from sqlalchemy import select
from test_broker_auth import build_test_app
from test_two_track_broker_boundary import (
    _family_item,
    _preserved_krx_position,
    _seed_monitoring_retry_source,
    _settings,
)


@pytest.fixture
def incident(tmp_path, request):
    settings = _settings(tmp_path, "offline-stop.db")
    if getattr(request, "param", None) == "live":
        settings = settings.model_copy(update={"runtime_mode": "live"})
    app, engine = build_test_app(settings=settings)
    with app.state.db_session_factory() as db:
        position, _, previous = _preserved_krx_position(db, settings, "stop_sell")
        previous.status = "broker_order_retry_pending"
        previous.limit_price = None
        previous.quantity_policy = {
            **previous.quantity_policy, "type": "position_exit_from_entry",
        }
        plan = previous.plan
        raw = plan.raw_payload["items"][0]
        plan.raw_payload = {"items": [{**raw, "limit_price": None}]}
        replacement = _family_item(
            settings=settings, item_id="replacement", index=2, side="sell", intent="stop_sell",
            lane="signal-decider", family="entry", trigger_price=previous.trigger_price,
        )
        replacement.plan = plan
        replacement.status = "stop_sell_monitoring"
        replacement.source_plan_item_id = "entry-post-entry-stop"
        replacement.limit_price = None
        replacement.risk_context = previous.risk_context.copy()
        replacement.decision_snapshot_id = previous.decision_snapshot_id
        replacement.decision_run_id = previous.decision_run_id
        db.add(replacement)
        order = _seed_monitoring_retry_source(
            settings=settings, session=db, item=previous, order_id="unsent", error_code="EGW00318",
        )
        order.mode = settings.runtime_mode
        order.last_error_classification = "transient"
        order.idempotency_key = f"monitoring:stop_sell:{previous.id}"
        order.request_metadata = {
            **order.request_metadata, "method": "POST", "endpoint": KIS_HASHKEY_PATH,
        }
        order.response_metadata = {"status_code": 500}
        order.raw_broker_payload = {"rt_cd": "1", "msg_cd": "EGW00318", "msg1": "error"}
        failed_at = datetime.now(UTC) - timedelta(seconds=1)
        order.last_broker_sync_at = failed_at
        for i, kind in enumerate(("submit_requested", "submission_sell_quote_revalidated")):
            db.add(BrokerOrderEvent(
                broker_order_pk=order.id, event_type=kind, event_source="submission",
                normalized_status="submission_pending", observed_at=failed_at - timedelta(seconds=2-i),
                request_payload={"symbol": order.symbol, "side": "sell", "execution_plan_item_id": previous.id,
                                 "quantity": 5, "idempotency_key": order.idempotency_key},
            ))
        failed = BrokerOrderEvent(
            broker_order_pk=order.id, event_type="submit_failed_before_broker_call",
            event_source="submission", observed_at=failed_at, normalized_status="retry_pending",
            error_classification="transient", retryable=True, broker_status="EGW00318",
            response_payload=order.raw_broker_payload,
            payload={"broker_call_started": False, "broker_rejection_acknowledged": False,
                     "manual_reconciliation_required": False},
        )
        db.add(failed)
        db.commit()
        args = {"db": db, "settings": settings, "order_id": order.id, "symbol": order.symbol}
        yield args, order, replacement, failed, position
    engine.dispose()


def test_preview_writes_nothing_and_apply_is_caller_owned_and_audited(incident):
    args, order, replacement, failed, position = incident
    db = args["db"]
    preview = retire_unsent_protective_stop(**args)
    assert preview["eligible"] and not preview["applied"]
    assert not (db.new or db.dirty or db.deleted)
    assert order.status == "retry_pending"
    db.rollback()
    assert retire_unsent_protective_stop(**args, apply=True)["applied"]
    db.flush()
    assert order.status == "failed" and order.plan_item.status == "superseded"
    assert replacement.status == "stop_sell_monitoring" and position.quantity == 5
    assert failed.normalized_status == "retry_pending"
    audit = db.scalars(select(ExecutionPlanItemAudit).where(
        ExecutionPlanItemAudit.execution_plan_item_id == order.execution_plan_item_id,
    )).one()
    assert audit.source == "operator" and audit.payload["replacement_item_id"] == replacement.id
    assert not monitoring._reactivate_retryable_protective_stops(
        settings=args["settings"], db=db, items=[order.plan_item, replacement], triggered_at=datetime.now(UTC),
    )
    assert order.plan_item.status == "superseded" and replacement.status == "stop_sell_monitoring"
    assert len(db.scalars(select(BrokerOrderEvent).where(BrokerOrderEvent.broker_order_pk == order.id)).all()) == 4
    with pytest.raises(ValueError):
        retire_unsent_protective_stop(**args, apply=True)
    db.rollback()
    assert order.status == "retry_pending" and order.plan_item.status == "broker_order_retry_pending"


@pytest.mark.parametrize("fault", [
    "wrong_id", "wrong_symbol", "broker_id", "submitted", "duplicate_attempt", "accepted",
    "not_hashkey", "code", "response", "unexpected_body", "scope", "sell_job", "other_sell",
    "price", "entry", "quantity", "inactive", "missing_lot", "unsure", "timestamp", "fill", "old_lot",
    "exact", "not_quarantined", "predates_fill", "future_failure",
])
def test_rechecks_current_evidence_and_never_releases_ambiguous_reservations(incident, fault):
    args, order, replacement, failed, position = incident
    db = args["db"]
    if fault == "exact":
        fill = db.scalar(select(ExecutionFill))
        fill.payload = {**fill.payload, "fill_time_precision": "exact"}
    elif fault == "not_quarantined":
        db.scalar(select(ExecutionFill)).broker_order.plan_item.status = "filled"
    elif fault == "predates_fill":
        for event in order.events:
            event.observed_at -= timedelta(days=2)
        order.last_broker_sync_at = failed.observed_at
    elif fault == "future_failure":
        failed.observed_at += timedelta(days=1)
        order.last_broker_sync_at = failed.observed_at
    elif fault == "wrong_id":
        args["order_id"] = "unknown"
    elif fault == "wrong_symbol":
        args["symbol"] = "000660"
    elif fault == "broker_id":
        order.broker_order_id = "sent"
    elif fault == "submitted":
        order.submitted_at = failed.observed_at
    elif fault == "duplicate_attempt":
        db.add(BrokerOrderEvent(broker_order_pk=order.id, event_type="submit_requested"))
    elif fault == "accepted":
        failed.payload = {**failed.payload, "broker_call_started": True}
    elif fault == "not_hashkey":
        order.request_metadata = {**order.request_metadata, "endpoint": "/order-cash"}
    elif fault == "code":
        order.last_error_code = "UNKNOWN"
    elif fault == "response":
        failed.response_payload = {"rt_cd": "0"}
    elif fault == "unexpected_body":
        order.raw_broker_payload = failed.response_payload = {**order.raw_broker_payload, "output": {}}
    elif fault == "scope":
        order.request_metadata = {**order.request_metadata, "execution_scope": {}}
    elif fault == "sell_job":
        db.add(ExecutionJob(execution_plan_item_id=order.execution_plan_item_id, job_type="broker_order_retry"))
    elif fault == "other_sell":
        _seed_monitoring_retry_source(
            settings=args["settings"], session=db, item=replacement, order_id="active", status="open",
        )
    elif fault == "price":
        replacement.trigger_price += 1
    elif fault == "entry":
        replacement.risk_context = {**replacement.risk_context, "entry_context": {}}
    elif fault == "quantity":
        replacement.quantity_policy = {"kind": "shares", "quantity": 1}
    elif fault == "inactive":
        replacement.status = "superseded"
    elif fault == "missing_lot":
        position.quantity = 0
    elif fault == "unsure":
        failed.payload = {**failed.payload, "manual_reconciliation_required": True}
    elif fault == "timestamp":
        order.last_broker_sync_at -= timedelta(seconds=1)
    elif fault == "fill":
        db.add(ExecutionFill(broker_order_pk=order.id, symbol=order.symbol, side="sell", quantity=1,
                             price=90, filled_at=failed.observed_at))
    elif fault == "old_lot":
        old = order.plan_item
        old.risk_context = {**old.risk_context, "entry_context": {**old.risk_context["entry_context"], "entry_price": "1"}}
    db.commit()
    with pytest.raises(ValueError):
        retire_unsent_protective_stop(**args, apply=True)
    assert not (db.new or db.dirty or db.deleted)
    assert order.status == "retry_pending" and order.plan_item.status == "broker_order_retry_pending"


@pytest.fixture
def stale_stop(incident):
    args, order, stop, _, position = incident
    db = args["db"]
    retire_unsent_protective_stop(**args, apply=True)
    now = datetime.now(UTC)
    stop.status = "manual_review_required"
    scope = {
        "account_scope": position.account_scope, "provider": "kis", "exchange": "KRX", "venue": "kis",
    }
    reason = "protective_stop_position_observation_stale"
    event = {
        "event": "protective_stop_reauthorization_manual_review",
        "authorization_id": "expired-stop", "reason": reason,
        "position_quantity": 5, "requested_quantity": 5,
        "strategy_decision_lineage_status": "complete", "recorded_at": now.isoformat(),
    }
    stop.risk_context = {
        **stop.risk_context,
        "last_monitoring_event": event,
        "protective_stop_reauthorization": {
            "schema_version": "protective_stop_reauthorization_v1", "authorization_id": "expired-stop",
            "authorization_kind": "deterministic_emergency_stop", "status": "manual_review_required",
            "reason": reason, "execution_plan_item_id": stop.id, "execution_scope": scope,
            "strategy_decision_lineage_status": "complete", "evaluated_at": now.isoformat(),
            "decision_snapshot_id": stop.decision_snapshot_id, "decision_run_id": stop.decision_run_id,
            "position": {"position_id": position.id, "quantity": 5, "updated_from": "reconciliation",
                         "last_reconciled_at": (now - timedelta(seconds=300, milliseconds=41)).isoformat()},
            "request": {"quantity": 5, "fresh_broker_quote_revalidation_required": True},
        },
    }
    position.last_reconciled_at = datetime.now(UTC)
    position.raw_payload = {
        **position.raw_payload, "exchange": "KRX", "holdings_coverage": "complete",
        "open_orders_coverage": "complete", "open_orders": {"rt_cd": "0", "output1": []},
        "balance": {"rt_cd": "0", "output1": [
            {"pdno": position.symbol, "hldg_qty": "5", "ord_psbl_qty": "5"},
        ]},
    }
    db.commit()
    return {**args, "item_id": stop.id, "authorization_id": "expired-stop"}, order, stop, position


@pytest.mark.parametrize("incident", ["live"], indirect=True)
def test_restore_only_stale_replacement_to_waiting_with_audit_and_no_dispatch(stale_stop):
    from app.models.runtime import BrokerOrder
    from app.services.unsent_protective_stop import restore_stale_protective_stop

    args, order, stop, position = stale_stop
    db = args["db"]
    assert restore_stale_protective_stop(**args) == {"eligible": True, "applied": False}
    assert not (db.new or db.dirty or db.deleted)
    assert stop.status == "manual_review_required"
    assert restore_stale_protective_stop(**args, apply=True)["applied"]
    assert stop.status == "stop_sell_monitoring"
    assert stop.risk_context["last_monitoring_event"]["event"] == "protective_stop_monitoring_restored"
    assert stop.risk_context["protective_stop_reauthorization"]["status"] == "manual_review_required"
    assert position.quantity == 5 and order.status == "failed" and order.plan_item.status == "superseded"
    assert db.scalar(select(ExecutionFill)).broker_order.plan_item.status == "manual_review_required"
    assert stop.plan.status == "manual_review_required"
    assert len(db.scalars(select(BrokerOrder)).all()) == 2 and not db.scalar(select(ExecutionJob))
    audit = db.scalars(select(ExecutionPlanItemAudit).where(
        ExecutionPlanItemAudit.execution_plan_item_id == stop.id,
    )).one()
    assert audit.source == "operator" and audit.payload["authorization_id"] == "expired-stop"
    with pytest.raises(ValueError):
        restore_stale_protective_stop(**args, apply=True)
    db.rollback()
    assert stop.status == "manual_review_required"


@pytest.mark.parametrize("incident", ["live"], indirect=True)
@pytest.mark.parametrize("fault", [
    "wrong_item", "wrong_authorization", "wrong_order", "wrong_symbol", "unrelated_manual_review",
    "changed_scope", "future_old", "not_stale", "newer_review", "stale", "future", "reserved",
    "missing_snapshot", "open_order", "unproven_retirement", "sell_job", "other_order", "wrong_price",
    "changed_quantity", "changed_entry", "retired_order_submitted", "other_stop", "missing_fill",
])
def test_refuse_unproven_stop_restoration_without_changing_state(stale_stop, fault):
    from app.services.unsent_protective_stop import restore_stale_protective_stop

    args, order, stop, position = stale_stop
    db = args["db"]
    auth = stop.risk_context["protective_stop_reauthorization"]
    if fault.startswith("wrong_") and fault != "wrong_price":
        key = fault.removeprefix("wrong_")
        args[key if key == "symbol" else key + "_id"] = "incorrect"
    elif fault == "unrelated_manual_review":
        stop.risk_context = {**stop.risk_context, "last_monitoring_event": {"event": "manual_review"}}
    elif fault == "changed_scope":
        stop.risk_context = {**stop.risk_context, "protective_stop_reauthorization": {**auth, "execution_scope": {}}}
    elif fault in {"future_old", "not_stale"}:
        at = datetime.fromisoformat(auth["evaluated_at"]) + timedelta(seconds=1 if fault == "future_old" else -1)
        stop.risk_context = {**stop.risk_context, "protective_stop_reauthorization": {
            **auth, "position": {**auth["position"], "last_reconciled_at": at.isoformat()},
        }}
    elif fault == "newer_review":
        db.add(ExecutionPlanItemAudit(
            execution_plan_item_id=stop.id, event_type="manual_review", source="operator", occurred_at=datetime.now(UTC),
        ))
    elif fault in {"stale", "future"}:
        position.last_reconciled_at = datetime.now(UTC) + timedelta(seconds=-301 if fault == "stale" else 20)
    elif fault == "reserved":
        position.raw_payload = {**position.raw_payload, "balance": {"rt_cd": "0", "output1": [
            {"pdno": position.symbol, "hldg_qty": "5", "ord_psbl_qty": "4"},
        ]}}
    elif fault == "missing_snapshot":
        position.raw_payload = {**position.raw_payload, "holdings_coverage": "incomplete"}
    elif fault == "open_order":
        position.raw_payload = {**position.raw_payload, "open_orders": {"rt_cd": "0", "output1": [{"pdno": position.symbol}]}}
    elif fault == "unproven_retirement":
        event = db.scalar(select(BrokerOrderEvent).where(BrokerOrderEvent.event_type == "unsent_protective_stop_retired"))
        event.payload = {**event.payload, "broker_call_started": True}
    elif fault == "sell_job":
        db.add(ExecutionJob(execution_plan_item_id=stop.id, job_type="broker_order_retry"))
    elif fault == "other_order":
        other = _seed_monitoring_retry_source(
            settings=args["settings"], session=db, item=stop, order_id="new", status="open",
        )
        other.mode = "live"
    elif fault == "wrong_price":
        stop.trigger_price += 1
    elif fault == "changed_quantity":
        position.quantity -= 1
    elif fault == "changed_entry":
        db.scalar(select(ExecutionFill)).broker_order.plan_item.status = "filled"
    elif fault == "retired_order_submitted":
        order.broker_order_id = "contradiction"
    elif fault == "other_stop":
        order.plan_item.status = "stop_sell_monitoring"
    elif fault == "missing_fill":
        db.delete(db.scalar(select(ExecutionFill)))
    db.commit()
    with pytest.raises(ValueError):
        restore_stale_protective_stop(**args, apply=True)
    assert not (db.new or db.dirty or db.deleted)
    assert stop.status == "manual_review_required" and order.status == "failed"


@pytest.mark.parametrize("flags", [
    ["--restore-item-id", "stop"], ["--authorization-id", "expired"],
    ["--restore-item-id", "stop", "--authorization-id", "expired", "--apply"],
])
def test_restore_cli_refuses_partial_ids_or_running_dispatch_before_opening_db(monkeypatch, flags):
    import sys

    from scripts import retire_unsent_protective_stop as cli

    monkeypatch.setattr(cli, "load_settings", lambda: pytest.fail("must stop before DB access"))
    monkeypatch.setattr(sys, "argv", ["review", "--symbol", "005930", "--order-id", "unsent", *flags])
    with pytest.raises(SystemExit) as exc:
        cli.main()
    assert exc.value.code == 2


@pytest.mark.parametrize("incident", ["live"], indirect=True)
@pytest.mark.parametrize("fault", [None, "late", "submitted", "different_buy", "unknown_event", "no_final_block"])
def test_pre_fill_local_buy_blocks_are_terminal_and_never_reactivated(stale_stop, fault):
    from app.models.runtime import BrokerOrder
    from app.services.unsent_protective_stop import restore_stale_protective_stop

    args, _, stop, position = stale_stop
    db = args["db"]
    buy = db.scalar(select(ExecutionFill)).broker_order
    observed = buy.submitted_at + timedelta(seconds=1 if fault == "late" else -1)
    blocked = BrokerOrder(
        execution_plan_item_id=stop.id if fault == "different_buy" else buy.execution_plan_item_id,
        broker_name="kis", mode="live", idempotency_key="local-rejection", symbol=position.symbol,
        side="buy", status="rejected", quantity=buy.quantity, venue="kis", asset_class="stock",
        submitted_at=observed if fault == "submitted" else None, created_at=observed,
    )
    db.add(blocked)
    db.flush()
    for n, kind in enumerate(("submit_requested", "submission_blocked")):
        if fault == "no_final_block" and n:
            continue
        db.add(BrokerOrderEvent(
            broker_order_pk=blocked.id, event_type="unknown" if fault == "unknown_event" and not n else kind,
            event_source="system" if n else "submission", normalized_status="rejected" if n else "submission_pending",
            observed_at=observed + timedelta(milliseconds=n),
        ))
    db.commit()
    if fault:
        with pytest.raises(ValueError):
            restore_stale_protective_stop(**args, apply=True)
    else:
        assert restore_stale_protective_stop(**args, apply=True)["applied"]
    assert blocked.status == "rejected"
    assert (blocked.submitted_at is not None) == (fault == "submitted")
