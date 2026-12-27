"""Session-local pullback confirmation for an unfilled Core signal watch."""

from datetime import UTC, datetime
from decimal import ROUND_CEILING, Decimal
from fractions import Fraction

from app.core.config import Settings
from app.services.exec_agent_approval import (
    SHORT_TERM_LIVE_MIN_NET_REWARD_RISK,
    _supplied_round_trip_cost_bps,
    assess_buy_economics,
    configured_execution_cost_evidence,
)
from app.services.krx_rebound import _KST, _tick

MODEL = "signal_rebound_v1"


def _cost(settings: Settings, ask: Decimal, bid: Decimal) -> tuple[dict, Decimal]:
    evidence = configured_execution_cost_evidence(
        settings=settings,
        provider="kis",
        asset_class="stock",
        exchange="KRX",
        live_quote_spread_bps=(ask - bid) / ((ask + bid) / 2) * 10000,
        require_live_quote_spread=True,
    )
    bps, _, invalid = _supplied_round_trip_cost_bps(evidence)
    if invalid or bps is None:
        raise ValueError("signal rebound requires configured execution costs")
    return evidence, ask * bps / 10000


def _bounded_stop(
    settings: Settings,
    ask: Decimal,
    bid: Decimal,
    stop: Decimal,
    target: Decimal,
    atr: Decimal,
) -> Decimal | None:
    minimum = max(settings.exec_agent_min_reward_risk, SHORT_TERM_LIVE_MIN_NET_REWARD_RISK)
    evidence, cost = _cost(settings, ask, bid)
    raw = ask - Decimal("0.75") * atr
    if raw <= 0:
        return None
    # Solve for the lowest permissible stop, then verify with the broker's unrounded test.
    required = ask + cost - (target - ask - cost) / minimum
    tick = _tick(required)
    bound = (required / tick).to_integral_value(rounding=ROUND_CEILING) * tick
    candidate = min(stop, max(raw // _tick(raw) * _tick(raw), bound))
    check = assess_buy_economics(
        reference_price=ask,
        target_price=target,
        stop_price=candidate,
        minimum_reward_risk=minimum,
        evidence=evidence,
        require_cost_evidence=True,
    )
    return candidate if check.reason is None else None


def advance_signal(
    previous: dict | None,
    *,
    observed_at: datetime,
    received_at: datetime,
    ask: Decimal,
    bid: Decimal | None,
    trigger: Decimal,
    stop: Decimal,
    target: Decimal,
    atr: Decimal,
    settings: Settings,
) -> dict:
    """Consume one executable book. A prior ready state is never an authorization."""
    if (
        observed_at.utcoffset() is None
        or received_at.utcoffset() is None
        or not all(p.is_finite() and p > 0 for p in (trigger, stop, target, atr))
        or not stop < trigger < target
    ):
        raise ValueError("invalid signal watch context")
    now = observed_at.astimezone(UTC).isoformat()
    state: dict = {
        "model": MODEL,
        "low_source": "observed_ask",
        "ready": False,
        "invalidated": False,
        "observed_at": now,
        "received_at": received_at.astimezone(UTC).isoformat(),
        "original_stop": str(stop),
        "target": str(target),
        "trigger": str(trigger),
        "atr": str(atr),
    }
    session = received_at.astimezone(_KST).date()
    if previous:
        receipt = datetime.fromisoformat(previous["received_at"])
        if receipt.utcoffset() is None or previous["model"] != MODEL:
            raise ValueError("invalid signal watch tracker")
        if receipt.astimezone(_KST).date() != session:
            previous = None
        elif previous["invalidated"]:
            return {**state, "invalidated": True}
        elif any(Decimal(previous[k]) != Decimal(state[k]) for k in ("original_stop", "target", "trigger", "atr")):
            previous = None
    if observed_at.astimezone(_KST).date() != session or not 0 <= (received_at - observed_at).total_seconds() <= min(
        3, settings.monitoring_max_quote_age_seconds
    ):
        return {**(previous or state), "ready": False}
    valid = (
        bid is not None
        and bid.is_finite()
        and ask.is_finite()
        and 0 < bid < ask
        and bid % _tick(bid) == ask % _tick(ask) == 0
    )
    # A stop breach invalidates even within a batch that cannot establish confirmation.
    if valid and bid is not None and bid <= stop:
        return {**state, "invalidated": True}
    # Require evidence that occurred after the last observation was *available*
    # to us. Distinct exchange ticks buffered before that receipt cannot confirm.
    if previous and observed_at <= receipt:
        return {**previous, "ready": False}
    if previous and "first_ask" in previous:
        state.update({k: previous[k] for k in ("first_ask", "low", "last_ask")})
    if not valid or bid is None or ask > trigger:
        return state
    protective = _bounded_stop(settings, ask, bid, stop, target, atr)
    if protective is None:
        return state
    state.update(last_ask=str(ask))
    if not previous or "first_ask" not in previous:
        return {**state, "first_ask": str(ask), "low": str(ask)}
    first, low = Decimal(previous["first_ask"]), Decimal(previous["low"])
    state.update(first_ask=str(first), low=str(min(low, ask)))
    floor = low + _tick(low)
    if floor <= ask <= first and ask > Decimal(previous["last_ask"]):
        state.update(
            ready=True,
            confirmed_at=now,
            floor=str(floor),
            cap=str(ask),
            stop=str(protective),
        )
    return state


def signal_quantity(
    *,
    quantity: int,
    ask: Decimal,
    bid: Decimal,
    stop: Decimal,
    new_stop: Decimal,
    settings: Settings,
) -> int:
    """Keep total loss at the original stop, including spread and round-trip costs."""
    if (
        type(quantity) is not int
        or quantity <= 0
        or not all(p is not None and p.is_finite() for p in (ask, bid, stop, new_stop))
        or not 0 < new_stop <= stop < bid < ask
    ):
        return 0
    _, cost = _cost(settings, ask, bid)
    # Avoid losing one share when multiplying a long Decimal spread before flooring.
    return quantity * Fraction(ask - stop + cost) // Fraction(ask - new_stop + cost)


def positive_edge(
    *,
    edge: dict,
    ask: Decimal,
    bid: Decimal,
    stop: Decimal,
    target: Decimal,
    settings: Settings,
) -> bool:
    """Require a reproducible positive Core forecast at both the original and executable prices."""
    try:
        values = [
            Decimal(str(edge[key]))
            for key in (
                "trigger",
                "stop",
                "target",
                "net_pct",
                "cost_bps",
                "target_weight",
                "loss_units",
                "gain_pct",
            )
        ]
        if not all(isinstance(p, Decimal) and p.is_finite() for p in (*values, ask, bid, stop, target)):
            return False
        trigger, original_stop, original_target, net_pct, bps, weight, loss, gain_pct = values
        if not (
            0 < stop <= original_stop < bid < ask <= trigger < target == original_target
            and 0 < net_pct
            and 50 <= bps < 10000
            and 0 <= weight <= 1
            and loss >= 0
            and gain_pct >= 0
        ):
            return False

        upside, risk = target / trigger - 1, 1 - original_stop / trigger
        gain = gain_pct / 100
        if gain > (1 - weight) * upside + Decimal("1e-12"):
            return False
        gross = weight * upside + gain - loss * risk
        net = (1 + gross) * (1 - bps / 10000) - 1
        if net <= 0 or abs(net * 100 - net_pct) > Decimal("1e-7"):
            return False

        live_upside, live_risk = target / ask - 1, 1 - stop / ask
        # Carry adverse gaps in full. Credit positive timeouts only at the smaller payoff scale.
        gross = weight * live_upside + gain * min(live_upside / upside, live_risk / risk) - loss * live_risk
        _, cost = _cost(settings, ask, bid)
        return 0 <= cost < ask and (1 + gross) * (1 - max(bps / 10000, cost / ask)) > 1
    except (KeyError, TypeError, ValueError, ArithmeticError):
        return False
