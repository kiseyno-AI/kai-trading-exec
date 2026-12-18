"""Deterministic KRX ordinary-share pricing after an unfilled stop breach."""

from bisect import bisect_right
from datetime import UTC, datetime, timedelta, timezone
from decimal import ROUND_CEILING, Decimal

from app.core.config import Settings
from app.services.exec_agent_approval import (
    SHORT_TERM_LIVE_MIN_NET_REWARD_RISK,
    assess_buy_economics,
    configured_execution_cost_evidence,
)


def _tick(price: Decimal) -> int:
    # https://regulation.krx.co.kr/contents/RGL/03/03020100/RGL03020100.jsp
    band = bisect_right((2_000, 5_000, 20_000, 50_000, 200_000, 500_000), price)
    return (1, 5, 10, 50, 100, 500, 1_000)[band]


def price_cap(
    *, settings: Settings, stop: Decimal, target: Decimal, spread: Decimal, short_term: bool,
) -> Decimal | None:
    """Largest tradable ask passing the final fixed-stop economics at this spread."""
    if not all(p.is_finite() for p in (stop, target, spread)) or not 0 < stop < target or spread < 0:
        return None
    minimum = settings.exec_agent_min_reward_risk
    if short_term:
        minimum = max(minimum, SHORT_TERM_LIVE_MIN_NET_REWARD_RISK)

    # Search whole won, then round down once, even across a tick-band change.
    left = int(max(stop, spread)) + 1
    right = int(target.to_integral_value(rounding=ROUND_CEILING)) - 1
    while left <= right:
        ask = Decimal((left + right) // 2)
        evidence = configured_execution_cost_evidence(
            settings=settings,
            provider="kis",
            asset_class="stock",
            exchange="KRX",
            live_quote_spread_bps=spread / (ask - spread / 2) * 10_000,
            require_live_quote_spread=True,
        )
        assessment = assess_buy_economics(
            reference_price=ask,
            stop_price=stop,
            target_price=target,
            minimum_reward_risk=minimum,
            evidence=evidence,
            require_cost_evidence=True,
        )
        if assessment.reason is None:
            left = int(ask) + 1
        else:
            right = int(ask) - 1
    cap = Decimal(right - right % _tick(Decimal(right)))
    return cap if cap > max(stop, spread) else None


_KST = timezone(timedelta(hours=9))


def advance_rebound(
    previous: dict | None, *, observed_at: datetime, ask: Decimal, bid: Decimal | None,
    turnover: Decimal | None, day_low: Decimal | None, trigger: Decimal, stop: Decimal,
    low_observed_at: str | None = None,
) -> dict | None:
    """Consume one source-timestamped quote. Never replay a previous approval."""
    if (
        observed_at.utcoffset() is None
        or not all(p.is_finite() and p > 0 for p in (ask, trigger, stop))
        or trigger <= stop
    ):
        return {**previous, "ready": False} if previous else None
    now = observed_at.astimezone(UTC)
    if previous:
        last = datetime.fromisoformat(previous["observed_at"])
        if now <= last:
            return {**previous, "ready": False}
        if (
            last.astimezone(_KST).date() != now.astimezone(_KST).date()
            or Decimal(previous["target"]) != trigger
            or Decimal(previous["original_stop"]) != stop
        ):
            previous = None
    if not previous and ask > stop:
        return None

    # A resting ask can breach the stop without a single trade. Keep the
    # breach latched, but never manufacture an execution low or a stop from it.
    if day_low is None or not day_low.is_finite() or not 0 < day_low <= stop:
        return {
            "observed_at": now.isoformat(), "ready": False,
            "original_stop": str(stop), "target": str(trigger),
        }
    low = day_low
    if previous and (
        previous.get("low_source") != "broker_current_price_payload"
        or Decimal(previous["low"]) != low
    ):
        # The old tracker mixed asks and trades. Never transfer confirmation
        # to a corrected low, even when the correction moves it upwards.
        previous = None

    recovery = low + (trigger - stop) / 3
    tick = _tick(recovery)
    floor = (recovery / tick).to_integral_value(rounding=ROUND_CEILING) * tick
    # Immediately below a band boundary the previous band's tick applies.
    protective = low - _tick(low - 1)
    state = {
        "observed_at": now.isoformat(), "ready": False, "original_stop": str(stop),
        "low": str(low), "floor": str(floor), "stop": str(protective), "target": str(trigger),
        "low_source": "broker_current_price_payload",
        "low_observed_at": previous["low_observed_at"] if previous else low_observed_at or now.isoformat(),
    }
    if (
        ask < floor or protective <= 0
        or bid is None or not bid.is_finite() or not low <= bid <= ask
        or turnover is None or not turnover.is_finite() or turnover <= 0
    ):
        return state

    if previous and previous.get("confirmed_at"):
        age = now - datetime.fromisoformat(previous["confirmed_at"])
        if age <= timedelta(minutes=30) and turnover >= Decimal(previous["turnover"]):
            state.update(
                confirmed_at=previous["confirmed_at"], confirmed_ask=previous["confirmed_ask"],
                turnover=str(turnover), ready=ask < Decimal(previous["confirmed_ask"]),
            )
            return state

    if previous and previous.get("first_at"):
        age = now - datetime.fromisoformat(previous["first_at"])
        if (
            age <= timedelta(seconds=180) and ask >= Decimal(previous["first_ask"])
            and turnover >= Decimal(previous["turnover"])
        ):
            if age >= timedelta(seconds=10) and turnover > Decimal(previous["turnover"]):
                state.update(confirmed_at=now.isoformat(), confirmed_ask=str(ask), turnover=str(turnover))
            else:
                state.update(
                    first_at=previous["first_at"], first_ask=previous["first_ask"],
                    turnover=previous["turnover"],
                )
            return state
    state.update(first_at=now.isoformat(), first_ask=str(ask), turnover=str(turnover))
    return state
