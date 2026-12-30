"""Offline, single-order correction. The caller owns the transaction and its rollback."""

from datetime import UTC, datetime, timedelta

from sqlalchemy import or_, select
from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import set_committed_value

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
    ExecutionPlanItemAudit,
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


def _verify_hashkey_failure(
    order: BrokerOrder, events: list[BrokerOrderEvent], *, retired: bool = False,
) -> None:
    metadata = order.request_metadata or {}
    response = order.response_metadata or {}
    body = order.raw_broker_payload
    expected_retryable = not retired
    _require(
        order.status == ("failed" if retired else "retry_pending")
        and order.last_error_retryable is expected_retryable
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
        isinstance(body, dict) and failure.normalized_status == "retry_pending" and failure.retryable is True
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
    return _review_stop(
        settings=settings, db=db, order_id=order_id, symbol=symbol, apply=apply, restore=None,
    )


def restore_stale_protective_stop(
    *, settings: Settings, db: Session, order_id: str, symbol: str,
    item_id: str, authorization_id: str, apply: bool = False,
) -> dict[str, object]:
    """Restore monitoring only for a previously retired, proven-unsent replacement."""
    _require(settings.runtime_mode == "live" and item_id and authorization_id, "explicit_live_stop_required")
    return _review_stop(
        settings=settings, db=db, order_id=order_id, symbol=symbol, apply=apply,
        restore=(item_id, authorization_id),
    )


def _review_stop(
    *, settings: Settings, db: Session, order_id: str, symbol: str,
    apply: bool, restore: tuple[str, str] | None,
) -> dict[str, object]:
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
    if restore:
        # The original three submission events plus exactly one retirement.
        _require(len(events) == 4, "expected_three_submission_events_and_one_retirement")
        _verify_hashkey_failure(order, events[:3], retired=True)
    else:
        _verify_hashkey_failure(order, events)
    fills = rows(select(ExecutionFill).where(ExecutionFill.broker_order_pk.in_([o.id for o in orders])))
    _require(len(fills) == 1 and fills[0].side == "buy" and fills[0].broker_order_pk != order.id,
             "unexpected_fills")
    buy = fills[0].broker_order
    old, entry = order.plan_item, buy.plan_item
    _require(
        old in items and entry in items and buy.side == "buy" and buy.status == "filled"
        and old.status == ("superseded" if restore else "broker_order_retry_pending")
        and old.side == "sell" and old.intent == "stop_sell"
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
        and (item.status not in {"revoked", "superseded"} if restore
             else item.status in m.ACTIVE_SELL_MONITORING_STATUSES)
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
    evidence = {"order_id": order.id, "old_item_id": old.id, "replacement_item_id": replacement.id}
    candidate = replacement
    if restore:
        for prior in orders:
            if prior not in (buy, order):
                history = rows(select(BrokerOrderEvent).where(
                    BrokerOrderEvent.broker_order_pk == prior.id,
                ).order_by(BrokerOrderEvent.observed_at))
                _verify_local_pre_fill_block(prior, history, buy)
        item_id, authorization_id = restore
        _require(
            replacement.id == item_id and replacement.status == "manual_review_required"
            and not rows(select(ExecutionPlanItemAudit.id).where(
                ExecutionPlanItemAudit.execution_plan_item_id == replacement.id,
            )), "unrelated_or_reviewed_stop",
        )
        _verify_snapshot_review(
            settings=settings, position=position, stop=replacement, events=events,
            evidence=evidence, authorization_id=authorization_id, now=now,
        )
        # Check the proposed state through the normal family ledger. A transient
        # copy keeps preview read-only, even if validation raises.
        candidate = ExecutionPlanItem(**{
            column.key: getattr(replacement, column.key)
            for column in ExecutionPlanItem.__table__.columns
        })
        set_committed_value(candidate, "plan", replacement.plan)
        candidate.status = "stop_sell_monitoring"
    remaining = {symbol: position.quantity}
    m._reserve_existing_exit_orders(
        settings=settings, db=db, positions_by_symbol={symbol: position},
        rearmed_plan_item_ids={old.id}, remaining_quantities_by_symbol=remaining,
    )
    families, _ = m._remaining_quantities_by_entry_family(
        settings=settings, db=db, positions_by_symbol={symbol: position},
        rearmed_plan_item_ids={old.id}, through=now, protective_exit=candidate,
    )
    quantity = m._sell_remaining_quantity(
        item=replacement, remaining_quantities_by_symbol=remaining, remaining_quantities_by_family=families,
    )
    _require(m._resolve_sell_quantity(item=replacement, remaining_quantity=quantity) == order.quantity,
             "replacement_quantity_unproven")
    if restore:
        _require(candidate not in db and not (db.new or db.dirty or db.deleted), "preview_mutated_session")
        if apply:
            restored_at = datetime.now(UTC)
            _require_fresh_position(settings, position, restored_at)
            set_plan_item_status(
                db=db, plan_item=replacement, status="stop_sell_monitoring", source="operator",
                reason="protective_stop_fresh_reconciliation", occurred_at=restored_at,
                payload={**evidence, "authorization_id": restore[1], "position_id": position.id,
                         "reconciled_at": position.last_reconciled_at.isoformat()},
            )
            m._record_monitoring_event(item=replacement, event={
                "event": "protective_stop_monitoring_restored", "authorization_id": restore[1],
                "recorded_at": restored_at.isoformat(), "fresh_trigger_required": True,
            })
            db.flush()
        return {"eligible": True, "applied": apply}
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


def _verify_local_pre_fill_block(
    prior: BrokerOrder, history: list[BrokerOrderEvent], buy: BrokerOrder,
) -> None:
    # Only local vetoes of the same fenced BUY from before its actual fill
    # can coexist with the single unsent protective order.
    _require(
        prior.side == "buy" and prior.status == "rejected"
        and prior.execution_plan_item_id == buy.execution_plan_item_id
        and prior.broker_order_id is None and prior.submitted_at is None
        and buy.submitted_at and prior.created_at < buy.submitted_at
        and history and history[0].event_type == "submit_requested"
        and history[-1].event_type == "submission_blocked"
        and history[-1].observed_at < buy.submitted_at
        and all((event.event_type, event.event_source, event.normalized_status) in {
            ("submit_requested", "submission", "submission_pending"),
            ("submission_price_cap_bound", "submission", "submission_pending"),
            ("submission_blocked", "system", "rejected"),
        } for event in history),
        "unexpected_buy_history",
    )


def _require_fresh_position(settings: Settings, position: ExecutionPosition, now: datetime) -> None:
    _require(
        position.last_reconciled_at is not None
        and timedelta(0) <= now - m._normalize_utc(position.last_reconciled_at)
        <= timedelta(seconds=settings.exec_agent_max_account_snapshot_age_seconds),
        "fresh_reconciliation_required",
    )


def _verify_snapshot_review(
    *, settings: Settings, position: ExecutionPosition, stop: ExecutionPlanItem,
    events: list[BrokerOrderEvent], evidence: dict[str, str], authorization_id: str, now: datetime,
) -> None:
    retired = events[-1]
    _require(
        events[-2].observed_at < retired.observed_at
        and retired.event_type == "unsent_protective_stop_retired" and retired.event_source == "operator"
        and retired.normalized_status == "failed" and retired.retryable is False
        and retired.payload == {
            **evidence, "prior_status": "retry_pending", "failure_event_id": events[-2].id,
            "broker_call_started": False, "prior_retryable": True,
        },
        "retired_stop_not_proven",
    )
    _fresh_unreserved_holding(settings=settings, position=position, stop=stop, now=now)
    auth = stop.risk_context.get("protective_stop_reauthorization")
    reason = "protective_stop_position_observation_stale"
    _require(
        isinstance(auth, dict) and auth.get("schema_version") == "protective_stop_reauthorization_v1"
        and auth.get("authorization_kind") == "deterministic_emergency_stop"
        and auth.get("status") == "manual_review_required" and auth.get("reason") == reason
        and auth.get("authorization_id") == authorization_id and auth.get("execution_plan_item_id") == stop.id
        and auth.get("strategy_decision_lineage_status") == "complete"
        and auth.get("decision_snapshot_id") == stop.decision_snapshot_id
        and auth.get("decision_run_id") == stop.decision_run_id
        and auth.get("execution_scope") == {
            "provider": "kis", "venue": "kis", "exchange": "KRX", "account_scope": position.account_scope,
        }
        and isinstance(auth.get("position"), dict) and auth["position"].get("position_id") == position.id
        and auth["position"].get("updated_from") == "reconciliation"
        and type(auth["position"].get("quantity")) is int and auth["position"]["quantity"] == position.quantity
        and isinstance(auth.get("request"), dict) and type(auth["request"].get("quantity")) is int
        and auth["request"]["quantity"] == position.quantity
        and auth["request"].get("fresh_broker_quote_revalidation_required") is True
        and stop.risk_context.get("last_monitoring_event") == {
            "event": "protective_stop_reauthorization_manual_review", "reason": reason,
            "authorization_id": authorization_id, "recorded_at": auth.get("evaluated_at"),
            "strategy_decision_lineage_status": "complete",
            "requested_quantity": position.quantity, "position_quantity": position.quantity,
        }, "stale_authorization_not_proven",
    )
    evaluated = m._parse_event_datetime(auth.get("evaluated_at"))
    observed = m._parse_event_datetime(auth["position"].get("last_reconciled_at"))
    _require(
        evaluated and observed and m._normalize_utc(retired.observed_at) < evaluated
        < m._normalize_utc(position.last_reconciled_at)
        and evaluated - observed > timedelta(seconds=settings.exec_agent_max_account_snapshot_age_seconds),
        "stale_observation_not_replaced",
    )


def _fresh_unreserved_holding(
    *, settings: Settings, position: ExecutionPosition, stop: ExecutionPlanItem, now: datetime,
) -> dict:
    _require_fresh_position(settings, position, now)
    raw = position.raw_payload
    _require(
        isinstance(raw, dict) and raw.get("exchange") == "KRX"
        and m.position_identity_from_payload(raw) == m.position_identity_from_columns(position)
        and m._position_for_monitoring_item(
            settings=settings, item=stop, positions_by_symbol={position.symbol: position},
        ) is position
        and raw.get("holdings_coverage") == raw.get("open_orders_coverage") == "complete"
        and raw.get("open_orders_error") is None
        and isinstance(raw.get("open_orders"), dict) and raw["open_orders"].get("rt_cd") == "0"
        and raw["open_orders"].get("output1") == []
        and isinstance(raw.get("balance"), dict) and raw["balance"].get("rt_cd") == "0"
        and isinstance(raw["balance"].get("output1"), list)
        and all(isinstance(row, dict) for row in raw["balance"]["output1"]),
        "incomplete_account_snapshot",
    )
    holdings = [row for row in raw["balance"]["output1"] if row.get("pdno") == position.symbol]
    _require(
        len(holdings) == 1 and holdings[0].get("hldg_qty") == holdings[0].get("ord_psbl_qty")
        == str(position.quantity), "holding_reserved_or_changed",
    )
    return holdings[0]
