"""Order-sized liquidity capacity from verified same-session market evidence.

Callers own evidence provenance/freshness and reservation scope. The recent
denominator is historical traded value, not a forecast or realized POV rate.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal, DecimalException
from typing import TYPE_CHECKING

from app.services.execution_semantics import (
    canonical_execution_asset_class,
    is_short_term_watch_buy_intent,
)

if TYPE_CHECKING:
    from app.core.config import Settings
    from app.models.runtime import ExecutionPlanItem


POLICY_VERSION = "order_relative_liquidity_v1"
RECENT_WINDOW_SECONDS = 600


def uses_order_relative_liquidity(
    *, settings: "Settings", plan_item: "ExecutionPlanItem | None",
) -> bool:
    if (
        settings.runtime_mode != "live"
        or settings.watch_buy_liquidity_policy != "order_relative_v1"
        or plan_item is None
    ):
        return False
    policy = plan_item.quantity_policy
    if (
        not isinstance(policy, dict) or policy.get("type") != "core_sized"
        or plan_item.side != "buy" or not is_short_term_watch_buy_intent(plan_item.intent)
    ):
        return False
    provider = str(plan_item.provider or "kis").strip().lower()
    if provider not in {"kis", "korea_investment", "korea-investment"}:
        return False
    risk = plan_item.risk_context if isinstance(plan_item.risk_context, dict) else {}
    exchange = str(risk.get("exchange") or plan_item.venue or "KRX").strip().upper()
    if exchange not in {"KRX", "KOSPI", "KOSDAQ"}:
        return False
    try:
        return canonical_execution_asset_class(
            plan_item.asset_class or "stock", provider=provider, exchange=exchange,
        ) == "stock"
    except ValueError:
        return False


def liquidity_account_time_failure(
    *, settings: "Settings", observed_at: datetime | None, evaluated_at: datetime,
) -> str | None:
    """Use the final liquidity clock bounds for both cash preparation and submission."""
    if not isinstance(observed_at, datetime) or observed_at.tzinfo is None or observed_at.utcoffset() is None:
        return "liquidity_usage_account_snapshot_timestamp_invalid"
    if observed_at - evaluated_at > timedelta(seconds=settings.monitoring_max_quote_future_skew_seconds):
        return "liquidity_usage_account_snapshot_future_skew"
    if evaluated_at - observed_at > timedelta(seconds=settings.exec_agent_max_account_snapshot_age_seconds):
        return "liquidity_usage_account_snapshot_stale"
    return None


@dataclass(frozen=True)
class LiquidityUsage:
    day_filled_notional: Decimal = Decimal("0")
    recent_filled_notional: Decimal = Decimal("0")
    pending_notional: Decimal = Decimal("0")


@dataclass(frozen=True)
class LiquidityDecision:
    status: str
    reason: str
    remaining_day_capacity: Decimal | None = None
    remaining_recent_capacity: Decimal | None = None
    max_additional_notional: Decimal | None = None

    def payload(self) -> dict[str, object]:
        return {
            "policy_version": POLICY_VERSION,
            "status": self.status,
            "reason": self.reason,
            "remaining_day_capacity": str(self.remaining_day_capacity)
            if self.remaining_day_capacity is not None else None,
            "remaining_recent_capacity": str(self.remaining_recent_capacity)
            if self.remaining_recent_capacity is not None else None,
            "max_additional_notional": str(self.max_additional_notional)
            if self.max_additional_notional is not None else None,
        }


def _nonnegative(value: object) -> bool:
    return isinstance(value, Decimal) and value.is_finite() and value >= 0


def evaluate_order_liquidity(
    *,
    order_notional: Decimal,
    cumulative_turnover: Decimal | None,
    recent_turnover: Decimal | None,
    usage: LiquidityUsage | None,
    day_fraction: Decimal = Decimal("0.01"),
    recent_fraction: Decimal = Decimal("0.05"),
    require_recent: bool = True,
) -> LiquidityDecision:
    for fraction in (day_fraction, recent_fraction):
        if not _nonnegative(fraction) or not 0 < fraction <= 1:
            raise ValueError("liquidity fractions must be finite and in (0, 1]")
    if not _nonnegative(order_notional) or order_notional == 0:
        return LiquidityDecision("unavailable", "liquidity_order_notional_unavailable")
    if not _nonnegative(cumulative_turnover):
        return LiquidityDecision("unavailable", "cumulative_liquidity_unavailable")
    assert cumulative_turnover is not None
    if not require_recent and (recent_turnover is None or usage is None):
        # This is provisional preparation, never permission for a broker call.
        try:
            preliminary_capacity = cumulative_turnover * day_fraction
        except DecimalException:
            return LiquidityDecision("unavailable", "liquidity_numeric_evidence_invalid")
        if order_notional > preliminary_capacity:
            return LiquidityDecision("blocked", "order_liquidity_day_capacity_exceeded")
        return LiquidityDecision("pending_final", "liquidity_requires_final_evidence")
    if recent_turnover is None:
        return LiquidityDecision("unavailable", "recent_liquidity_unavailable")
    if not _nonnegative(recent_turnover) or recent_turnover > cumulative_turnover:
        return LiquidityDecision("unavailable", "recent_liquidity_invalid")
    if usage is None or any(not _nonnegative(value) for value in (
        usage.day_filled_notional, usage.recent_filled_notional, usage.pending_notional,
    )) or usage.recent_filled_notional > usage.day_filled_notional:
        return LiquidityDecision("unavailable", "liquidity_usage_unavailable")
    try:
        day = max(
            Decimal("0"),
            cumulative_turnover * day_fraction
            - usage.day_filled_notional - usage.pending_notional,
        )
        recent = max(
            Decimal("0"),
            recent_turnover * recent_fraction
            - usage.recent_filled_notional - usage.pending_notional,
        )
    except DecimalException:
        return LiquidityDecision("unavailable", "liquidity_numeric_evidence_invalid")
    capacity = min(day, recent)
    return LiquidityDecision(
        status="allowed" if order_notional <= capacity else "blocked",
        reason="order_liquidity_capacity_available" if order_notional <= capacity
        else "order_liquidity_capacity_exceeded",
        remaining_day_capacity=day,
        remaining_recent_capacity=recent,
        max_additional_notional=capacity,
    )
