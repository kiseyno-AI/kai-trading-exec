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
def incident(tmp_path):
    settings = _settings(tmp_path, "offline-stop.db")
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
