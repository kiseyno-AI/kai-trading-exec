"""Offline, single-order correction. The caller owns the transaction and its rollback."""

from datetime import UTC, datetime

from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from app.broker.kis import KIS_HASHKEY_PATH
from app.core.config import Settings
from app.models.runtime import (
    BrokerOrder,
    BrokerOrderEvent,
    ExecutionFailure,
    ExecutionFill,
    ExecutionJob,
    ExecutionPlan,
    ExecutionPlanItem,
    ExecutionPosition,
)
from app.services import broker_orders as b
from app.services import monitoring as m
from app.services.runtime_transitions import (
    apply_broker_order_status,
    set_plan_item_status,
)


class StopEvidenceError(ValueError):
    """Fixed, non-sensitive reason for refusing a correction."""


def _require(condition: object, reason: str) -> None:
    if not condition:
        raise StopEvidenceError(reason)


def _verify_hashkey_failure(order: BrokerOrder, events: list[BrokerOrderEvent]) -> None:
    metadata = order.request_metadata or {}
    response = order.response_metadata or {}
    body = order.raw_broker_payload
    _require(
        order.status == "retry_pending" and order.last_error_retryable is True
        and order.broker_order_id is None and order.submitted_at is None
        and isinstance(metadata, dict) and metadata.get("source") == b.AUTOMATED_MONITORING_SOURCE
        and metadata.get("endpoint") == KIS_HASHKEY_PATH and metadata.get("method") == "POST"
        and isinstance(response, dict) and response.get("status_code") == 500
        and isinstance(body, dict) and set(body) == {"rt_cd", "msg_cd", "msg1"}
        and body["rt_cd"] in ("1", "2") and body["msg_cd"] == "EGW00318"
        and isinstance(body["msg1"], str) and body["msg1"].strip(),
        "hashkey_failure_unproven",
    )
    _require(
        [e.event_type for e in events] == [
            "submit_requested", "submission_sell_quote_revalidated", "submit_failed_before_broker_call",
        ] and all(e.event_source == "submission" for e in events)
        and events[0].observed_at < events[1].observed_at < events[2].observed_at,
        "unexpected_submission_history",
    )
    for event in events[:2]:
        request = event.request_payload
        _require(
            event.normalized_status == "submission_pending" and event.response_payload is None
            and isinstance(request, dict) and request.get("idempotency_key") == order.idempotency_key
            and request.get("execution_plan_item_id") == order.execution_plan_item_id
            and request.get("symbol") == order.symbol and request.get("side") == "sell"
            and request.get("quantity") == order.quantity,
            "submission_identity_mismatch",
        )
    failure = events[-1]
    flags = failure.payload
    _require(
        isinstance(body, dict) and failure.normalized_status == order.status and failure.retryable is True
        and order.last_error_classification == failure.error_classification == "transient"
        and order.last_error_code == failure.broker_status == body["msg_cd"]
        and order.last_broker_sync_at == failure.observed_at and failure.response_payload == body
        and isinstance(flags, dict) and flags.get("broker_call_started") is False
        and flags.get("manual_reconciliation_required") is False
        and flags.get("broker_rejection_acknowledged") is False,
        "submission_outcome_not_proven",
    )


def retire_unsent_protective_stop(
    *, settings: Settings, db: Session, order_id: str, symbol: str, apply: bool = False,
) -> dict[str, object]:
    """Preview by default. Use a clean, dedicated session with dispatch stopped for apply."""
    _require(type(apply) is bool and order_id and symbol, "explicit_order_and_symbol_required")
    _require(not (db.new or db.dirty or db.deleted), "clean_session_required")
    db.expire_all()
    # The offline CLI requires PostgreSQL. Isolated SQLite tests use a writer lock.
    if apply and db.get_bind().dialect.name == "sqlite":
        connection = db.connection()
        driver = connection.connection.driver_connection
        if driver is None:
            raise ValueError("sqlite_session_not_connected")
        if not driver.in_transaction:
            connection.exec_driver_sql("BEGIN IMMEDIATE")

    def rows(statement):
        if apply:
            statement = statement.with_for_update(nowait=True)
        return db.scalars(statement.execution_options(populate_existing=True)).all()

    now = datetime.now(UTC)
    positions = rows(select(ExecutionPosition).where(
        *m._active_kis_position_filters(settings=settings),  # type: ignore[arg-type]  # SQL predicates typed as object
        ExecutionPosition.symbol == symbol,
        ExecutionPosition.quantity > 0,
    ))
    _require(len(positions) == 1 and positions[0].updated_from == "reconciliation", "position_unproven")
    position = positions[0]
    items = rows(select(ExecutionPlanItem).join(ExecutionPlanItem.plan).where(
        ExecutionPlan.mode == settings.runtime_mode, ExecutionPlanItem.symbol == symbol,
        m._kis_plan_item_provider_filter(),
    ).order_by(ExecutionPlanItem.id))
    orders = rows(select(BrokerOrder).where(
        BrokerOrder.mode == settings.runtime_mode, BrokerOrder.broker_name == "kis",
        BrokerOrder.symbol == symbol,
    ).order_by(BrokerOrder.id))
    sells = [o for o in orders if o.side == "sell"]
    _require(len(sells) == 1 and sells[0].id == order_id, "unexpected_sell_or_order_id")
    order = sells[0]
    events = rows(select(BrokerOrderEvent).where(
        BrokerOrderEvent.broker_order_pk == order_id,
    ).order_by(BrokerOrderEvent.observed_at))
    _verify_hashkey_failure(order, events)
    fills = rows(select(ExecutionFill).where(ExecutionFill.broker_order_pk.in_([o.id for o in orders])))
    _require(len(fills) == 1 and fills[0].side == "buy" and fills[0].broker_order_pk != order.id,
             "unexpected_fills")
    buy = fills[0].broker_order
    old, entry = order.plan_item, buy.plan_item
    _require(
        old in items and entry in items and buy.side == "buy" and buy.status == "filled"
        and old.status == "broker_order_retry_pending" and old.side == "sell" and old.intent == "stop_sell"
        and order.idempotency_key == f"monitoring:stop_sell:{old.id}"
        and order.quantity == fills[0].quantity == position.quantity
        and m._active_kis_order_exchange(settings=settings, order=order) == "KRX"
        and isinstance(buy.request_metadata, dict)
        and order.request_metadata.get("execution_scope") == buy.request_metadata.get("execution_scope"),
        "order_or_position_mismatch",
    )
    # This correction was reviewed for an intact, timestamp-bounded lot.
    # Exact fills and unfenced entries have other inventory paths.
    observed = m._normalize_utc(fills[0].filled_at)
    _require(
        observed <= m._normalize_utc(events[0].observed_at)
        and m._normalize_utc(events[-1].observed_at) <= now
        and isinstance(fills[0].payload, dict)
        and fills[0].payload.get("fill_time_precision") == "observed_upper_bound"
        and b._quarantined_fill_for_risk(entry, observed, now, for_exit=True),
        "quarantined_lot_changed",
    )
    _require(
        not rows(select(ExecutionJob.id).join(ExecutionJob.plan_item).where(
            ExecutionPlanItem.symbol == symbol, ExecutionPlanItem.side == "sell",
        )) and not rows(select(ExecutionFailure.id).where(or_(
            (ExecutionFailure.symbol == symbol) & (ExecutionFailure.side == "sell"),
            ExecutionFailure.broker_order_pk == order_id, ExecutionFailure.execution_plan_item_id == old.id,
        ))), "sell_job_or_failure_exists",
    )
    replacements = [
        item for item in items if item.side == "sell" and item.intent == "stop_sell"
        and item.status in m.ACTIVE_SELL_MONITORING_STATUSES
    ]
    _require(len(replacements) == 1, "replacement_ambiguous")
    replacement = replacements[0]
    identity, error = b._validated_order_strategy_family_identity(order)
    _require(
        not error and identity and identity == b._strategy_entry_family_identity(replacement)
        and old.execution_plan_id == replacement.execution_plan_id == entry.execution_plan_id
        and old.trigger_price == replacement.trigger_price and old.limit_price == replacement.limit_price
        and m._sell_monitor_route_key(old) is not None
        and m._sell_monitor_route_key(old) == m._sell_monitor_route_key(replacement)
        and m._monitoring_item_is_effective_at(item=replacement, effective_at=now)
        and all(b._preserved_krx_price_exit(entry, item, fills[0]) for item in (old, replacement)),
        "replacement_not_proven",
    )
    remaining = {symbol: position.quantity}
    m._reserve_existing_exit_orders(
        settings=settings, db=db, positions_by_symbol={symbol: position},
        rearmed_plan_item_ids={old.id}, remaining_quantities_by_symbol=remaining,
    )
    families, _ = m._remaining_quantities_by_entry_family(
        settings=settings, db=db, positions_by_symbol={symbol: position},
        rearmed_plan_item_ids={old.id}, through=now, protective_exit=replacement,
    )
    quantity = m._sell_remaining_quantity(
        item=replacement, remaining_quantities_by_symbol=remaining, remaining_quantities_by_family=families,
    )
    _require(m._resolve_sell_quantity(item=replacement, remaining_quantity=quantity) == order.quantity,
             "replacement_quantity_unproven")
    evidence = {"order_id": order.id, "old_item_id": old.id, "replacement_item_id": replacement.id}
    if apply:
        apply_broker_order_status(order=order, status="failed")
        order.last_error_retryable = False
        set_plan_item_status(
            db=db, plan_item=old, status="superseded", source="operator",
            reason="unsent_hashkey_failure_replaced", payload=evidence, occurred_at=now,
        )
        db.add(BrokerOrderEvent(
            broker_order_pk=order.id, event_type="unsent_protective_stop_retired", event_source="operator",
            normalized_status="failed", retryable=False, observed_at=now,
            payload={**evidence, "prior_status": "retry_pending", "failure_event_id": events[-1].id,
                     "broker_call_started": False, "prior_retryable": True},
        ))
        db.flush()
    return {"eligible": True, "applied": apply, **evidence}
