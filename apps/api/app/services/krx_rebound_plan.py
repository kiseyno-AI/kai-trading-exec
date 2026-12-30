"""Session-local, unfilled KRX pullback watches. Only Exec may bind an exit pair."""
from datetime import datetime
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.orm import Session, object_session

from app.api.schemas.execution import MonitoringPriceRequest
from app.core.config import Settings
from app.core.krx_hours import is_regular, valid_signal_exit
from app.models.runtime import ExecutionPlanItem, ExecutionPlanItemAudit, new_id
from app.services import core_quantity
from app.services.execution_semantics import (
    is_short_term_watch_buy_intent,
    watch_buy_direction_from_payloads,
)
from app.services.krx_rebound import advance_rebound, price_cap
from app.services.plan_item_identity import plan_item_decision_agent_name
from app.services.signal_rebound import (
    MODEL,
    advance_signal,
    positive_edge,
    signal_quantity,
)

TRACKER = "krx_rebound_v1"
BAND = "krx_rebound_band_v1"
WAIT = "krx_rebound_wait"
INVALID = "krx_rebound_unverified"


def _inputs(item: ExecutionPlanItem | None) -> dict:
    policy = getattr(item, "quantity_policy", None)
    inputs = policy.get("sizing_inputs") if isinstance(policy, dict) else None
    return inputs if isinstance(inputs, dict) else {}


def has_rebound(item: ExecutionPlanItem | None) -> bool:
    ctx = getattr(item, "risk_context", None)
    return "signal_rebound" in _inputs(item) or (isinstance(ctx, dict) and (TRACKER in ctx or BAND in ctx))


def _advance_signal(item, price, settings, previous, stop, now):
    """Only an exchange-timed book can advance Core's signed signal watch."""
    rule = _inputs(item)["signal_rebound"]
    target = core_quantity.core_price_contract_level(item, "target_sell")
    book = (price.provenance or {}).get("orderbook")
    if (not isinstance(rule, dict) or rule.get("model") != MODEL or not target
            or plan_item_decision_agent_name(item) != "signal-decider"
            or not isinstance(book, dict) or book.get("source") != "broker_live_market_context"
            or book.get("freshness_source") != "kis_exchange_orderbook_time"
            or any(type(book.get(k)) is not int or book[k] <= 0 for k in ("ask_size", "bid_size"))
            or datetime.fromisoformat(book["observed_at"]) != price.observed_at
            or not 0 <= (now - price.observed_at).total_seconds() <= 3):
        return None
    close = (item.risk_context or {}).get("max_holding_close_policy")
    if (not isinstance(close, dict) or close.get("type") != MODEL or close.get("enabled") is not True
            or close.get("max_holding_trading_sessions") != 5 or close.get("intent") != "max_holding_close_sell"):
        return None
    exit_at = datetime.fromisoformat(close["close_exit_at"])
    if (exit_at.utcoffset() is None or exit_at <= now
            or exit_at.utcoffset() != now.astimezone(core_quantity.KST).utcoffset()
            or (exit_at.date() - item.plan.market_date).days < 4
            or not valid_signal_exit(exit_at)):
        return None
    received = datetime.fromisoformat(book["received_at"])
    if received > now or received < price.observed_at:
        return None
    if rule.get("reason") == "positive_net":
        edge = rule.get("edge")
        if (not isinstance(edge, dict) or str(edge["snapshot_id"]) != str(item.decision_snapshot_id)
                or edge["symbol"] != item.symbol or edge["entry_session"] != item.plan.market_date.isoformat()
                or Decimal(str(edge["trigger"])) != item.trigger_price
                or Decimal(str(edge["target"])) != target or Decimal(str(edge["stop"])) != stop
                or not Decimal(0) < Decimal(str(edge["net_pct"])) < Decimal("Infinity")
                or not 50 <= Decimal(str(edge["cost_bps"])) < 10000
                or type(edge["source_dates"]) is not int or edge["source_dates"] < 3):
            return None
    elif rule.get("reason") != "score":
        return None
    revision = item.quantity_policy["revision"]
    if previous and previous.get("revision") != revision and not previous.get("invalidated"):
        previous = None
    track = advance_signal(
        previous, observed_at=price.observed_at, received_at=received, ask=price.ask, bid=price.bid,
        trigger=item.trigger_price, stop=stop, target=target, atr=Decimal(str(rule["atr"])), settings=settings,
    )
    if track["ready"] and rule["reason"] == "positive_net" and not positive_edge(
        edge=rule["edge"], ask=price.ask, bid=price.bid,
        stop=Decimal(track["stop"]), target=target, settings=settings,
    ):
        track.update(ready=False, blocked="signal_net_edge_exhausted")
    return {**track, "revision": revision, "ask_size": book["ask_size"]}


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
    signal = "signal_rebound" in _inputs(item)
    if not stop or item.trigger_price <= stop or (price.ask > stop and not has_rebound(item)):
        return INVALID if has_rebound(item) else None
    from app.services.core_handoff_v4 import persisted_core_plan_contract_ack

    at = price.observed_at
    local = now.astimezone(core_quantity.KST)
    if (
        at is None or at.utcoffset() is None or price.symbol != item.symbol
        or at.astimezone(core_quantity.KST).date() != local.date() or local.date() != item.plan.market_date
        or not is_regular(local) or not is_regular(at.astimezone(core_quantity.KST))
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
        tracking = _advance_signal(item, price, settings, previous, stop, now) if signal else advance_rebound(
            previous, observed_at=at, ask=price.ask, bid=price.bid,
            turnover=price.turnover if low_at else None, day_low=price.day_low if low_at else None,
            trigger=item.trigger_price, stop=stop,
            low_observed_at=low_at,
        )
    except (TypeError, ValueError, KeyError, ArithmeticError):
        return INVALID
    if not tracking:
        return INVALID
    # Two KIS books can carry the same exchange second. Never suppress a new breach.
    breached = signal and tracking.get("invalidated") and not (previous or {}).get("invalidated")
    if previous and previous["observed_at"] == tracking["observed_at"] and not breached:
        return WAIT
    if signal and not previous and "first_ask" not in tracking and not breached:
        return WAIT
    if signal and previous and previous.get("invalidated"):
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
        i.status not in {f"{i.intent}_pending_config", f"{i.intent}_monitoring"}
        and not (signal and i.status == "pending") for i in exits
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
    if signal and tracking["ready"] and price.bid and ceiling:
        new_stop, target = Decimal(tracking["stop"]), Decimal(tracking["target"])
        cap = min(ceiling, price.ask)
    elif not signal and tracking.get("confirmed_at") and low_at and price.bid and ceiling:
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
        return tracking.get("blocked", WAIT) if not tracking["ready"] else "krx_rebound_outside_band"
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
    if signal:
        reduced = signal_quantity(
            settings=settings, quantity=quantity, ask=price.ask, bid=price.bid, stop=stop, new_stop=new_stop,
        )
        quantity = min(quantity, tracking["ask_size"], reduced)
    quantity = min(quantity, int(policy["target_quantity"] * distance / (cap - new_stop)))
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
    # Promote dormant siblings atomically with the first fully approved band.
    for sibling in exits:
        if signal and sibling.status == "pending":
            sibling.status = f"{sibling.intent}_pending_config"
    linked["stop_sell"].trigger_price = new_stop
    linked["target_sell"].trigger_price = target
    item.risk_context = {**ctx, BAND: band}
    db.flush()
    return None
