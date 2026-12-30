"""Read-only diagnostics for a reserved domestic order and a persisted plan.

This module never grants authority, mints a plan, or transitions a reservation.
The final broker boundary must still validate safety, term freshness, and claim
the intent atomically against the server clock. The injected time is for
inspection only. Nothing here is a dispatch token.
"""

import sqlite3
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

from sqlalchemy import or_, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, joinedload

from app.core.config import Settings
from app.models.runtime import BrokerOrder, ExecutionPlanItem, RuntimeControlState
from app.services.account_drawdown_recovery import recovery_account_fingerprint
from app.services.domestic_order_router import KST, domestic_market_session
from app.services.execution_account_route import (
    configured_kis_account_reference,
    validate_kis_account_route,
)
from app.services.execution_semantics import (
    CANONICAL_INTRADAY_WATCH_BUY_INTENT,
    is_watch_buy_intent,
)
from app.services.four_ledger import FourLedger
from app.services.position_identity import stable_account_scope_hmac_key
from app.services.runtime_controls import (
    RUNTIME_CONTROL_ID,
    automated_order_submission_block_reason,
    market_scoped_automated_buy_submission_block_reason,
)
from app.services.runtime_transitions import SELL_TRIGGERED_PENDING_DISPATCH_STATUSES

_STOCK_LANES = {"short": ("short-term-decider", 3), "signal": ("signal-decider", 20)}


def _approval_gaps(row: dict) -> list[str]:
    # Current V4 handoffs only authorize legacy deciders or krx_us_rebound.
    # A future trusted approval store must independently bind this exact intent,
    # account, lot, deadline and plan. Never accept caller flags or risk JSON.
    reasons = ["four_model_approval_missing"]
    if row["side"] == "buy" and row["strategy"] not in _STOCK_LANES:
        reasons.append("etf_capital_evidence_missing")
        if row["strategy"] == "leveraged":
            reasons.append("leverage_permission_evidence_missing")
    return reasons


def _fresh(row: dict, now: datetime) -> bool:
    try:
        expiry = datetime.fromisoformat(row["metadata"]["expires_at"])
        if expiry.utcoffset() is None:
            return False
        local = now.astimezone(KST)
        ttl = 3 if row["strategy"] in _STOCK_LANES else 5
        return (
            local.weekday() < 5
            and domestic_market_session(local) == "krx_regular"
            and local.date().isoformat() == row["metadata"]["session"]
            and local.date() == expiry.astimezone(KST).date()
            and now < expiry <= now + timedelta(seconds=ttl)
        )
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def _plan_gaps(item: ExecutionPlanItem, row: dict, settings: Settings, now: datetime) -> list[str]:
    reasons = []
    if not item.plan:
        return ["authorized_plan_missing"]
    native = item.plan.source == "kai-four-model"
    if (
        item.plan.mode != settings.runtime_mode
        or item.plan.status != ("four_pending" if native else "accepted")
        or item.plan.market_date != now.astimezone(KST).date()
    ):
        reasons.append("plan_session_mismatch")
    risk = item.risk_context if isinstance(item.risk_context, dict) else {}
    policy = item.quantity_policy if isinstance(item.quantity_policy, dict) else {}
    mismatch = validate_kis_account_route(
        settings=settings,
        provider="kis",
        risk_context=risk,
        quantity_policy=policy,
        require_binding=True,
    )
    if mismatch:
        reasons.append(mismatch.reason_code)
    if (
        item.provider != "kis"
        or item.venue != "KRX"
        or item.asset_class != "stock"
        or risk.get("exchange") != "KRX"
        or item.side != row["side"]
        or item.symbol != row["symbol"]
        or type(row["limit_price"]) is not int
        or not isinstance(item.limit_price, Decimal)
        or not item.limit_price.is_finite()
        or item.limit_price != Decimal(row["limit_price"])
        or policy.get("kind") not in ("fixed_quantity", "shares")
        or type(policy.get("quantity")) is not int
        or policy["quantity"] != row["quantity"]
    ):
        reasons.append("plan_terms_mismatch")
    lane = _STOCK_LANES.get(row["strategy"])
    if native:
        # A matching native proposal is intentionally staged in quarantine.
        # Treat this metadata as a consistency check only, never as approval.
        reasons.append("contract_quarantined" if item.status == "contract_quarantined" else "unsafe_plan_state")
        origin = risk.get("four_origin")
        if (
            not isinstance(origin, dict)
            or origin.get("schema_version") != "four_origin.v1"
            or origin.get("mode") != settings.runtime_mode
            or origin.get("session") != row["metadata"].get("session")
            or item.source_market_date != item.plan.market_date
            or item.source_plan_item_id != row["key"]
            or origin.get("key") != row["key"]
            or origin.get("strategy") != row["strategy"]
            or type(origin.get("lot")) is not int
            or origin["lot"] != row["lot"]
            or origin.get("parent") != row["metadata"].get("parent")
            or origin.get("account_scope") != recovery_account_fingerprint(settings)
            or item.decision_agent_name
            or "rule_origin" in risk
        ):
            reasons.append("strategy_mismatch")
        if (
            lane
            and row["side"] == "buy"
            and (not isinstance(origin, dict) or origin.get("horizon_sessions") != lane[1])
        ):
            reasons.append("holding_window_mismatch")
        expected_intent = CANONICAL_INTRADAY_WATCH_BUY_INTENT if row["side"] == "buy" else "four_sell"
        if item.intent != expected_intent or item.time_in_force != "day":
            reasons.append("order_policy_mismatch")
        return reasons
    reasons.append("legacy_plan_not_reusable")
    if lane:
        if item.decision_agent_name != lane[0]:
            reasons.append("strategy_mismatch")
        if row["side"] == "buy":
            horizon = risk.get("max_holding_close_policy")
            if (
                not isinstance(horizon, dict)
                or horizon.get("enabled") is False
                or horizon.get("trading_sessions") != lane[1]
            ):
                reasons.append("holding_window_mismatch")
            if not is_watch_buy_intent(item.intent) or item.status != "watch_buy_triggered_pending_dispatch":
                reasons.append("plan_not_triggered")
        elif item.status != f"{item.intent}_triggered_pending_dispatch" or (
            item.status not in SELL_TRIGGERED_PENDING_DISPATCH_STATUSES
        ):
            reasons.append("plan_not_triggered")
    elif item.decision_agent_name or "rule_origin" in risk:
        reasons.append("strategy_mismatch")
    return reasons


def four_dispatch_blockers(
    *,
    settings: Settings,
    db: Session,
    ledger_path: Path,
    key: str,
    plan_item_id: str | None,
    now: datetime,
) -> tuple[str, ...]:
    """Read by identity only. Never take an order or approval proof from the caller."""
    if settings.runtime_broker_provider != "kis" or not (
        stable_account_scope_hmac_key(settings) and configured_kis_account_reference(settings)
    ):
        return ("account_scope_unavailable",)
    if now.utcoffset() is None:
        return ("clock_unavailable",)
    if db.new or db.dirty or db.deleted:
        return ("uncommitted_session",)
    try:
        ledger = FourLedger(
            ledger_path,
            mode=settings.runtime_mode,
            account_scope=recovery_account_fingerprint(settings),
        )
        orders = ledger.orders()
        if any(not isinstance(order["metadata"], dict) for order in orders):
            return ("ledger_unavailable",)
        row = next((order for order in orders if order["key"] == key), None)
        if not row:
            return ("reservation_missing",)
        reasons = _approval_gaps(row)
        if row["state"] != "reserved" or row["broker_id"] or any(r["state"] == "unknown" for r in orders):
            reasons.append("broker_reconciliation_required")
        if row["side"] == "sell" and row["strategy"] in _STOCK_LANES:
            parent = row["metadata"].get("parent")
            entry = next((order for order in orders if order["key"] == parent), None)
            exited = sum(
                order["filled_qty"]
                for order in orders
                if order["side"] == "sell" and order["metadata"].get("parent") == parent
            )
            if (
                not entry
                or entry["side"] != "buy"
                or any(entry[k] != row[k] for k in ("strategy", "lot", "symbol"))
                or entry["filled_qty"] - exited < row["quantity"] - row["filled_qty"]
            ):
                reasons.append("stock_exit_parent_mismatch")
        if row["side"] == "buy" and ledger.snapshot(row["strategy"], row["lot"])["quarantined"]:
            reasons.append("book_quarantined")
    except (OSError, ValueError, sqlite3.Error):
        return ("ledger_unavailable",)
    if not _fresh(row, now):
        reasons.append("reservation_expired")
    try:
        reasons.extend(four_execution_gaps(settings, db, row, plan_item_id, now))
    except SQLAlchemyError:
        reasons.append("diagnostics_unavailable")
    return tuple(reasons)


def four_execution_gaps(
    settings: Settings,
    db: Session,
    row: dict,
    plan_item_id: str | None,
    now: datetime,
) -> list[str]:
    reasons: list[str] = []
    item = (
        db.get(
            ExecutionPlanItem,
            plan_item_id,
            options=(joinedload(ExecutionPlanItem.plan),),
            populate_existing=True,
        )
        if plan_item_id
        else None
    )
    if not item:
        reasons.append("authorized_plan_missing")
    else:
        reasons.extend(_plan_gaps(item, row, settings, now))
    prior = BrokerOrder.idempotency_key == row["key"]
    if item:
        prior = or_(prior, BrokerOrder.execution_plan_item_id == item.id)
    if db.scalar(select(BrokerOrder.id).where(BrokerOrder.mode == settings.runtime_mode, prior).limit(1)):
        reasons.append("order_already_recorded")
    state = db.get(RuntimeControlState, RUNTIME_CONTROL_ID, populate_existing=True)
    if not state or state.mode != settings.runtime_mode:
        reasons.append("runtime_control_unavailable")
    else:
        # Buy-only market holds must not disable protective sales. The kill switch applies to both.
        hold = (
            market_scoped_automated_buy_submission_block_reason(
                state,
                settings=settings,
                provider="kis",
                asset_class="stock",
                exchange="KRX",
                symbol=row["symbol"],
                plan_item=item,
                db=db,
                now=now,
            )
            if row["side"] == "buy"
            else automated_order_submission_block_reason(state)
        )
        if hold:
            reasons.append(hold)
    return reasons
