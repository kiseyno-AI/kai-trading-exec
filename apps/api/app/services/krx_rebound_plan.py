"""Session-local, unfilled KRX pullback watches. Only Exec may bind an exit pair."""
from datetime import datetime, time
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.orm import Session, object_session

from app.api.schemas.execution import MonitoringPriceRequest
from app.core.config import Settings
from app.models.runtime import ExecutionPlanItem, ExecutionPlanItemAudit, new_id
from app.services import core_quantity
from app.services.execution_semantics import (
    is_short_term_watch_buy_intent,
    watch_buy_direction_from_payloads,
)
from app.services.krx_rebound import advance_rebound, price_cap

TRACKER = "krx_rebound_v1"
BAND = "krx_rebound_band_v1"
WAIT = "krx_rebound_wait"
INVALID = "krx_rebound_unverified"


def has_rebound(item: ExecutionPlanItem | None) -> bool:
    ctx = getattr(item, "risk_context", None)
    return isinstance(ctx, dict) and (TRACKER in ctx or BAND in ctx)


def entry_band(item: ExecutionPlanItem) -> dict | None:
    """Only an audited, exact binding survives restart, quantity refresh and carry."""
    ctx = item.risk_context or {}
    band = ctx.get(BAND)
    if not isinstance(band, dict) or not isinstance(band.get("audit_id"), str):
        return None
    db = object_session(item)
    if db is None:
        return None
    with db.no_autoflush:
        audit = db.get(ExecutionPlanItemAudit, band["audit_id"])
        if (
            audit is None or audit.execution_plan_item_id != item.id
            or audit.event_type != BAND or audit.source != "autonomous_monitoring"
            or audit.payload != band or band.get("plan_id") != item.execution_plan_id
            or band.get("market_date") != item.plan.market_date.isoformat()
            or band.get("entry_key") != item.source_plan_item_id
            or band.get("digest") != (item.quantity_policy or {}).get("sizing_inputs", {}).get("price_contract_digest")
        ):
            return None
    return band


def _fresh_low_at(price: MonitoringPriceRequest, now: datetime, max_age: int) -> str | None:
    fields = (price.provenance or {}).get("field_sources")
    if not isinstance(fields, dict) or not price.day_low or price.day_low > price.price or not price.turnover:
        return None
    for key in ("turnover", "day_low"):
        source = fields.get(key)
        if not isinstance(source, dict) or source.get("source") != "broker_current_price_payload":
            return None
        try:
            at = datetime.fromisoformat(str(source.get("observed_at")))
        except ValueError:
            return None
        if (at.utcoffset() is None or at.astimezone(core_quantity.KST).date() != now.astimezone(core_quantity.KST).date()
                or not 0 <= (now - at).total_seconds() <= max_age):
            return None
    return str(fields["day_low"]["observed_at"])


def review_rebound(
    *, db: Session, settings: Settings, item: ExecutionPlanItem,
    price: MonitoringPriceRequest, now: datetime,
) -> str | None:
    """Called only by the automatic loop after exchange quote checks.

    Return a wait reason, or None to continue through the existing risk gates.
    Never authorize a trade using a historical low or a stored ready bit alone.
    """
    if not settings.krx_watch_rebound_enabled:
        return "krx_rebound_disabled" if has_rebound(item) else None
    ctx = item.risk_context or {}
    policy = item.quantity_policy
    if (
        item.intent != "intraday_watch_buy" or item.side != "buy"
        or item.provider != "kis" or item.asset_class != "stock" or ctx.get("exchange") != "KRX"
        or not core_quantity.is_core_sized(policy)
        or watch_buy_direction_from_payloads(policy, ctx) != "at_or_below"
        or item.plan.source != "kai-trading-core" or (item.plan.raw_payload or {}).get("origin_type") == "rule"
        or not item.trigger_price or not price.ask
    ):
        return INVALID if has_rebound(item) else None
    stop = core_quantity.core_price_contract_level(item, "stop_sell")
    if not stop or item.trigger_price <= stop or (price.ask > stop and not has_rebound(item)):
        return INVALID if has_rebound(item) else None
    from app.services.core_handoff_v4 import persisted_core_plan_contract_ack

    at = price.observed_at
    local = now.astimezone(core_quantity.KST)
    if (
        at is None or at.utcoffset() is None or price.symbol != item.symbol
        or at.astimezone(core_quantity.KST).date() != local.date() or local.date() != item.plan.market_date
        or not time(9) <= local.time() < time(15, 30)
        or not 0 <= (now - at).total_seconds() <= settings.monitoring_max_quote_age_seconds
        or item.plan.status != "accepted" or persisted_core_plan_contract_ack(item.plan) is None
        or (BAND in ctx and entry_band(item) is None)
    ):
        return INVALID
    previous = ctx.get(TRACKER)
    if TRACKER in ctx and (not isinstance(previous, dict) or not previous):
        return INVALID
    low_at = _fresh_low_at(price, now, settings.monitoring_max_quote_age_seconds)
    try:
        tracking = advance_rebound(
            previous, observed_at=at, ask=price.ask, bid=price.bid,
            turnover=price.turnover if low_at else None, day_low=price.day_low if low_at else None,
            trigger=item.trigger_price, stop=stop,
            low_observed_at=low_at,
        )
    except (TypeError, ValueError, KeyError, ArithmeticError):
        return INVALID
    if not tracking:
        return INVALID
    if previous and previous["observed_at"] == tracking["observed_at"]:
        return WAIT
    # Serialize against a concurrent quantity refresh or submission. Never replace
    # an exit after even a partial fill, an unresolved order or an exit attempt.
    current = db.execute(select(
        ExecutionPlanItem.risk_context, ExecutionPlanItem.quantity_policy, ExecutionPlanItem.status,
    ).where(ExecutionPlanItem.id == item.id).with_for_update(skip_locked=True)).one_or_none()
    if current is None:
        return WAIT
    if (
        (current.risk_context or {}).get(TRACKER) != previous
        or (current.risk_context or {}).get(BAND) != ctx.get(BAND)
        or current.quantity_policy != policy or current.status != item.status
    ):
        return INVALID
    quantity = core_quantity.executable_core_quantity(db=db, item=item, now=now)
    if quantity <= 0 or quantity != policy["target_quantity"]:
        return "krx_rebound_exposure"
    exits = [i for i in item.plan.items if i.side == "sell" and i.symbol == item.symbol
             and i.intent in ("stop_sell", "target_sell")
             and (i.quantity_policy or {}).get("linked_entry_item_key") == item.source_plan_item_id]
    linked = {i.intent: i for i in exits}
    if len(exits) != 2 or len(linked) != 2 or any(
        i.status not in {f"{i.intent}_pending_config", f"{i.intent}_monitoring"} for i in exits
    ):
        return INVALID
    # A lower trigger with an unchanged limit could leave a falling stock unsold.
    if any(i.limit_price is not None for i in exits):
        return "krx_rebound_exit_limit"
    if previous and not previous.get("low_source"):
        legacy_low = previous.get("legacy_low") or previous.get("low")
        if legacy_low and not tracking.get("low"):
            # Keep the old number solely for the eventual correction audit.
            tracking["legacy_low"] = legacy_low
        elif legacy_low:
            db.add(ExecutionPlanItemAudit(
                execution_plan_item_id=item.id, event_type="krx_rebound_low_rebased",
                source="autonomous_monitoring", occurred_at=now,
                summary={"previous_low": legacy_low, "low": tracking["low"]},
                payload={"previous_low": legacy_low, **tracking},
            ))
    ctx = {**(item.risk_context or {}), TRACKER: tracking}
    ceiling = core_quantity.core_entry_price_ceiling(item)
    cap = None
    if tracking.get("confirmed_at") and low_at and price.bid and ceiling:
        new_stop, target = Decimal(tracking["stop"]), Decimal(tracking["target"])
        candidate = price_cap(
            settings=settings, stop=new_stop, target=target, spread=price.ask - price.bid,
            short_term=is_short_term_watch_buy_intent(item.intent),
        )
        if candidate:
            cap = min(candidate, ceiling)
            tracking["cap"] = str(cap)
    if not tracking["ready"] or not cap or not Decimal(tracking["floor"]) <= price.ask <= cap:
        # Only an entirely uncommitted family can retire provisional protection.
        # Retain the breach tracker so restoring the raw exits never reopens the original entry.
        old = ctx.pop(BAND, None)
        if old is not None:
            original_target = core_quantity.core_price_contract_level(item, "target_sell")
            if not original_target:
                return INVALID
            linked["stop_sell"].trigger_price = stop
            linked["target_sell"].trigger_price = original_target
            db.add(ExecutionPlanItemAudit(
                execution_plan_item_id=item.id, event_type="krx_rebound_band_retired",
                source="autonomous_monitoring", occurred_at=now,
                summary={"retired_audit_id": old["audit_id"]}, payload=tracking,
            ))
        item.risk_context = ctx
        return WAIT if not tracking["ready"] else "krx_rebound_outside_band"
    item.risk_context = ctx
    assert ceiling is not None
    # Never exceed the original reservation, even when the protective distance widens.
    distance = ceiling - stop
    if policy["sizing_inputs"].get("risk_distance") is not None:
        try:
            risk_distance = Decimal(str(policy["sizing_inputs"]["risk_distance"]))
        except ArithmeticError:
            return INVALID
        if not risk_distance.is_finite() or risk_distance <= 0:
            return INVALID
        distance = min(distance, risk_distance)
    quantity = min(quantity, int(quantity * distance / (cap - new_stop)))
    if quantity <= 0:
        return "krx_rebound_risk_limit"
    band = {
        **tracking, "cap": str(cap), "quantity": quantity, "audit_id": new_id(),
        "revision": policy["revision"], "digest": policy["sizing_inputs"]["price_contract_digest"],
        "market_date": local.date().isoformat(), "plan_id": item.execution_plan_id,
        "entry_key": item.source_plan_item_id, "stop_id": linked["stop_sell"].id,
        "target_id": linked["target_sell"].id, "ask": str(price.ask), "bid": str(price.bid),
    }
    db.add(ExecutionPlanItemAudit(
        id=band["audit_id"], execution_plan_item_id=item.id, event_type=BAND,
        source="autonomous_monitoring", occurred_at=now,
        summary={"cap": str(cap), "stop": str(new_stop), "target": str(target)}, payload=band,
    ))
    linked["stop_sell"].trigger_price = new_stop
    linked["target_sell"].trigger_price = target
    item.risk_context = {**ctx, BAND: band}
    db.flush()
    return None
