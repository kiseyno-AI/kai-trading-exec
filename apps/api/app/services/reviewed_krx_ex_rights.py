"""Offline correction for one reviewed KRX ex-rights incident. No broker access."""

from datetime import UTC, date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from sqlalchemy import or_, select
from sqlalchemy.orm import Session, object_session

from app.core.config import Settings
from app.models.runtime import (
    BrokerOrder, BrokerOrderEvent, ExecutionFailure, ExecutionFill, ExecutionJob, ExecutionPlan,
    ExecutionPlanItem as Item, ExecutionPlanItemAudit as Audit, ExecutionPosition, FifoInventoryIsolation, new_id,
)
from app.services import broker_orders as b, monitoring as m
from app.services.runtime_transitions import apply_broker_order_status, set_plan_item_status
from app.services.unsent_protective_stop import (
    _fresh_unreserved_holding, _require, _require_fresh_position, _verify_hashkey_failure,
    _verify_local_pre_fill_block,
)

KST = ZoneInfo("Asia/Seoul")
EX_DAY = date(2026, 12, 30)
MARKER = "reviewed_krx_rights"
ISSUE = {
    "symbol": "448900", "ex_date": EX_DAY.isoformat(), "record_date": "2027-01-04",
    "listing_scheduled": "2027-01-29", "new_per_existing": 2, "ex_reference": 30000,
    "issue_filing": "20261216000206", "ex_filing": "20261229900907",
}


def _now() -> datetime:
    return datetime.now(UTC)


def fresh_after_conversion(item: Item, observed_at: datetime | None) -> bool:
    context = item.risk_context or {}
    if MARKER not in context:
        return True
    marker = context[MARKER]
    at = m._parse_event_datetime(marker.get("at")) if isinstance(marker, dict) else None
    return bool(at and observed_at and observed_at.tzinfo and observed_at > at)


def reviewed_exit_price(entry: Item, item: Item, fill: ExecutionFill, original: Decimal | None) -> bool:
    """Never accept a price exception from a plan payload or a copied marker alone."""
    db = object_session(item)
    marker = (item.risk_context or {}).get(MARKER)
    if not (
        db and isinstance(marker, dict) and original and item.trigger_price
        and item.trigger_price * 3 == original and fill.quantity == 1 and item.limit_price is None
        and item.symbol == ISSUE["symbol"] and entry.plan.mode == "live"
        and entry.plan.market_date < EX_DAY and entry.status == "manual_review_required"
        and item.quantity_policy.get("kind") == "shares" and item.quantity_policy.get("quantity") == 1
    ):
        return False
    audits = list(db.scalars(select(Audit).where(
        Audit.execution_plan_item_id == item.id, Audit.event_type == "krx_ex_rights_exit_authorized",
    )))
    if len(audits) != 1 or audits[0].source != "operator":
        return False
    proof = audits[0].payload
    if not isinstance(proof, dict) or not (
        proof.get("issue") == ISSUE and proof.get("marker") == marker
        and proof.get("entry_id") == entry.id and proof.get("fill_id") == fill.id
        and proof.get("item_id") == item.id and proof.get("intent") == item.intent
        and b._positive_decimal(proof.get("original")) == original
        and b._positive_decimal(proof.get("adjusted")) == item.trigger_price
        and m._normalize_utc(audits[0].occurred_at) == m._parse_event_datetime(marker.get("at"))
        and m._normalize_utc(audits[0].occurred_at).astimezone(KST).date() == EX_DAY
        and isinstance(proof.get("old_id"), str)
    ):
        return False
    old = db.get(Item, proof["old_id"])
    return bool(
        old and old.status == "superseded" and old.intent == item.intent
        and old.symbol == item.symbol and old.execution_plan_id == item.execution_plan_id
        and old.trigger_price == original and old.limit_price is None
        and old.source_plan_item_id == item.source_plan_item_id
    )


def _replacement(
    db: Session, old: Item, entry: Item, fill: ExecutionFill, at: datetime, index: int, failure_id: str,
) -> Item:
    marker = {"at": at.isoformat(), "failure_id": failure_id}
    # Carry only durable route and lot identity. No old trigger, retry,
    # historical quote, profit high-water mark, or submitted command.
    context = {key: old.risk_context[key] for key in (
        "exchange", "execution_account_route", "entry_context", "post_entry_managed",
        "entry_market_date", "entry_market_date_source", "entry_market_date_status",
        "entry_market_date_precision", "deterministic_emergency_stop",
    ) if key in old.risk_context}
    updated = Item(
        id=new_id(), plan=entry.plan, plan_item_index=index, symbol=old.symbol, side="sell",
        intent=old.intent, status=f"{old.intent}_monitoring", trigger_price=old.trigger_price / 3,
        limit_price=None, time_in_force=old.time_in_force, risk_context={**context, MARKER: marker},
        quantity_policy={"kind": "shares", "quantity": 1, "linked_entry_item_key": entry.source_plan_item_id},
        provider=old.provider, venue=old.venue, asset_class=old.asset_class,
        decision_agent_name=old.decision_agent_name, decision_snapshot_id=old.decision_snapshot_id,
        decision_run_id=old.decision_run_id, source_plan_item_id=old.source_plan_item_id,
        source_market_date=old.source_market_date, quantity_precision=old.quantity_precision,
        price_precision=old.price_precision,
    )
    db.add(updated)
    db.flush()
    db.add(Audit(
        execution_plan_item_id=updated.id, source="operator", occurred_at=at,
        event_type="krx_ex_rights_exit_authorized",
        summary={"status": updated.status, "fresh_trigger_required": True},
        payload={"issue": ISSUE, "marker": marker, "entry_id": entry.id, "fill_id": fill.id,
                 "item_id": updated.id, "old_id": old.id, "intent": old.intent,
                 "original": str(old.trigger_price), "adjusted": str(updated.trigger_price)},
    ))
    return updated


def recover_unsent_krx_stop(
    *, settings: Settings, db: Session, symbol: str, order_id: str, item_id: str,
    target_item_id: str, failure_event_id: str, expected_stop: Decimal, expected_target: Decimal,
    convert: bool = False, apply: bool = False,
) -> dict[str, bool]:
    """Preview by default. Caller owns serializable transaction and stopped dispatch."""
    _require(
        settings.runtime_mode == "live" and symbol == ISSUE["symbol"] and type(apply) is type(convert) is bool
        and order_id and item_id and target_item_id and failure_event_id
        and not (db.dirty or db.new or db.deleted), "invalid_review_scope",
    )
    db.expire_all()

    def rows(query):
        return list(db.scalars(query.with_for_update(nowait=True) if apply else query))

    now = _now()
    _require(now.astimezone(KST).date() == EX_DAY, "outside_reviewed_session")
    positions = rows(select(ExecutionPosition).where(
        *m._active_kis_position_filters(settings=settings), ExecutionPosition.symbol == symbol,
    ))
    _require(len(positions) == 1 and positions[0].quantity == 1
             and positions[0].updated_from == "reconciliation", "position_changed")
    pos = positions[0]
    orders = rows(select(BrokerOrder).where(
        BrokerOrder.mode == "live", BrokerOrder.broker_name == "kis", BrokerOrder.symbol == symbol,
    ).order_by(BrokerOrder.created_at))
    sells = [o for o in orders if o.side == "sell"]
    _require(len(sells) == 2 and sells[-1].id == order_id and sells[-1].execution_plan_item_id == item_id,
             "unexpected_sell_history")
    old, current = sells
    items = rows(select(Item).join(Item.plan).where(
        ExecutionPlan.mode == "live", Item.symbol == symbol, m._kis_plan_item_provider_filter(),
    ))
    stop = current.plan_item
    targets = [i for i in items if i.id == target_item_id]
    _require(stop in items and old.plan_item in items and len(targets) == 1, "items_missing")
    target = targets[0]
    _require(
        stop.status == "broker_order_retry_pending" and old.plan_item.status == "superseded"
        and old.plan_item.intent == stop.intent == "stop_sell" and target.intent == "target_sell"
        and target.status == "target_sell_monitoring"
        and {i.id for i in items if i.side == "sell" and i.status not in {"revoked", "superseded"}}
        == {stop.id, target.id}
        and all(i.limit_price is None for i in (target, stop, old.plan_item))
        and old.plan_item.trigger_price == stop.trigger_price == expected_stop
        and target.trigger_price == expected_target and 0 < expected_stop < expected_target
        and expected_stop % 3 == expected_target % 3 == 0, "exit_proof_changed",
    )
    prior, events = [rows(select(BrokerOrderEvent).where(
        BrokerOrderEvent.broker_order_pk == o.id,
    ).order_by(BrokerOrderEvent.observed_at)) for o in sells]
    _require(len(prior) == 4 and len(events) == 3 and events[-1].id == failure_event_id,
             "unexpected_submission_history")
    _verify_hashkey_failure(old, prior[:3], retired=True)
    _verify_hashkey_failure(current, events)
    retired = prior[-1]
    restoration = rows(select(Audit).where(
        Audit.execution_plan_item_id == stop.id, Audit.source == "operator",
    ))
    _require(
        retired.event_type == "unsent_protective_stop_retired" and retired.event_source == "operator"
        and retired.normalized_status == "failed" and retired.retryable is False
        and retired.payload == {"order_id": old.id, "old_item_id": old.plan_item.id,
            "replacement_item_id": item_id, "failure_event_id": prior[-2].id, "prior_status": "retry_pending",
            "broker_call_started": False, "prior_retryable": True}
        and len(restoration) == 1 and restoration[0].summary.get("reason") == "protective_stop_fresh_reconciliation"
        and restoration[0].payload.get("order_id") == old.id
        and restoration[0].payload.get("replacement_item_id") == item_id
        and m._normalize_utc(prior[-2].observed_at) < m._normalize_utc(retired.observed_at)
        < m._normalize_utc(restoration[0].occurred_at) < m._normalize_utc(events[0].observed_at)
        and m._normalize_utc(prior[-2].observed_at).astimezone(KST).date() == date(2026, 12, 21)
        and m._normalize_utc(current.created_at).astimezone(KST).strftime("%Y%m%d%H%M%S") == "20261230131449"
        and m._normalize_utc(events[-1].observed_at) < m._normalize_utc(pos.last_reconciled_at),
        "retired_chain_not_proven",
    )
    fills = rows(select(ExecutionFill).where(ExecutionFill.broker_order_pk.in_([o.id for o in orders])))
    _require(len(fills) == 1 and fills[0].side == "buy" and fills[0].quantity == 1, "unexpected_fills")
    fill = fills[0]
    buy = fill.broker_order
    entry = buy.plan_item
    for o in orders:
        if o not in (old, current, buy):
            _verify_local_pre_fill_block(o, rows(select(BrokerOrderEvent).where(
                BrokerOrderEvent.broker_order_pk == o.id,
            ).order_by(BrokerOrderEvent.observed_at)), buy)
    _require(
        not rows(select(ExecutionJob.id).join(ExecutionJob.plan_item).where(
            Item.symbol == symbol, Item.side == "sell",
        )) and not rows(select(ExecutionFailure.id).where(or_(
            (ExecutionFailure.symbol == symbol) & (ExecutionFailure.side == "sell"),
            ExecutionFailure.broker_order_pk.in_([o.id for o in sells]),
            ExecutionFailure.execution_plan_item_id.in_([stop.id, target.id]),
        ))) and not rows(select(FifoInventoryIsolation.id).where(
            FifoInventoryIsolation.mode == "live", FifoInventoryIsolation.symbol == symbol,
        )), "conflicting_job_failure_or_boundary",
    )
    holding = _fresh_unreserved_holding(settings=settings, position=pos, stop=stop, now=now)
    quote = events[1].payload
    auth = stop.risk_context.get("protective_stop_reauthorization") or {}
    quoted_at = m._parse_event_datetime(quote.get("observed_at")) if isinstance(quote, dict) else None
    _require(
        isinstance(quote, dict) and quote.get("provider") == "kis" and quote.get("exchange") == "KRX"
        and quote.get("symbol") == symbol and quote.get("freshness_source") == "kis_exchange_orderbook_time"
        and b._positive_decimal(quote.get("executable_bid")) and Decimal(quote["executable_bid"]) <= expected_stop
        and quoted_at is not None and quoted_at.astimezone(KST).date() == EX_DAY
        and quoted_at <= m._normalize_utc(events[1].observed_at)
        and auth.get("status") == "approved" and auth.get("execution_plan_item_id") == stop.id
        and auth["position"]["position_id"] == pos.id and auth["position"]["quantity"] == auth["request"]["quantity"] == 1
        and stop.risk_context["monitoring_order_authority"]["command"]["idempotency_key"] == current.idempotency_key
        and b._positive_decimal(holding.get("pchs_amt")) == b._positive_decimal(holding.get("pchs_avg_pric"))
        == fill.price == pos.average_price
        and b._positive_decimal(holding.get("prpr"))
        and Decimal(holding["prpr"]) - Decimal(holding["bfdy_cprs_icdc"]) == ISSUE["ex_reference"]
        and m._normalize_utc(pos.last_reconciled_at).astimezone(KST).date() == EX_DAY,
        "inconsistent_krx_quotation_or_account",
    )
    _require(
        entry in items and entry.plan.market_date < EX_DAY
        and b._quarantined_fill_for_risk(entry, m._normalize_utc(fill.filled_at), now, for_exit=True)
        and all(o.quantity == 1 and o.idempotency_key == f"monitoring:stop_sell:{o.plan_item.id}"
                and o.request_metadata.get("execution_scope") == buy.request_metadata.get("execution_scope")
                and b._validated_order_strategy_family_identity(o) == (b._strategy_entry_family_identity(entry), None)
                for o in sells)
        and all(b._preserved_krx_price_exit(entry, i, fill) and MARKER not in i.risk_context
                for i in (old.plan_item, stop, target))
        and b._single_reconciled_krx_exit_ledger(
            fills=fills, position=pos, through=now, evaluated_at=now,
            latest_flat_boundary=None, protective_exit=target,
        ) is not None, "single_preserved_lot_not_proven",
    )
    _require(not (db.dirty or db.new or db.deleted), "preview_not_clean")
    if apply:
        at = _now()
        _require(at.astimezone(KST).date() == EX_DAY, "outside_reviewed_session")
        _require_fresh_position(settings, pos, at)
        evidence = {"issue": ISSUE, "failure_event_id": failure_event_id, "order_id": order_id,
                    "stop_id": stop.id, "target_id": target.id, "broker_call_started": False}
        apply_broker_order_status(order=current, status="failed")
        current.last_error_retryable = False
        db.add(BrokerOrderEvent(
            broker_order_pk=order_id, event_type="unsent_ex_rights_stop_retired", event_source="operator",
            normalized_status="failed", retryable=False, observed_at=at, payload=evidence,
        ))
        for item in (stop, target):
            set_plan_item_status(db=db, plan_item=item, source="operator", occurred_at=at,
                                 status="superseded" if convert else "manual_review_required",
                                 reason="krx_ex_rights_original_price_retired", payload=evidence)
        db.flush()
        if convert:
            index = max(i.plan_item_index for i in entry.plan.items) + 1
            new = [_replacement(db, item, entry, fill, at, index+n, failure_event_id)
                   for n, item in enumerate((stop, target))]
            db.flush()
            for item in new:
                _require(
                    m._position_for_monitoring_item(
                        settings=settings, item=item, positions_by_symbol={symbol: pos},
                    ) is pos and b._single_reconciled_krx_exit_ledger(
                        fills=fills, position=pos, through=at, evaluated_at=at,
                        latest_flat_boundary=None, protective_exit=item,
                    ) is not None, "replacement_lineage_failed",
                )
        _require_fresh_position(settings, pos, _now())
    return {"eligible": True, "applied": apply, "converted": apply and convert}
