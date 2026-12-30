"""Current KIS ETF tracking and benchmark exposure for the native ETF account only."""

import re
from collections import Counter
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from weakref import ReferenceType, ref

from app.broker.base import BrokerAccountSnapshot
from app.core.krx_hours import KST, is_regular
from app.services.four_account import four_account_scope
from app.services.four_etf_quote import BENCHMARKS, validate_etf_identity
from app.services.four_execution import _positive, _stamp
from app.services.four_ledger import _ACTIVE, _ETF, _ETF_LOTS
from app.services.four_origin import four_reservation_digest
from app.services.live_market_context import (
    live_market_breadth_is_current,
    load_cached_live_market_regime_context,
    load_live_market_regime_context,
    merge_live_market_regime_context,
)
from app.services.market_regime_guardrails import evaluate_market_regime_guardrail


@dataclass(frozen=True)
class _Tracking:
    started_at: datetime
    previous_close: Decimal
    nav_return: Decimal
    gap: Decimal


@dataclass(frozen=True)
class _Evidence:
    snapshot: ReferenceType[BrokerAccountSnapshot]
    scope: str
    prepared_at: datetime
    observations: dict[str, _Tracking]


_evidence: ContextVar[_Evidence | None] = ContextVar("four_etf_risk", default=None)


def _require(condition):
    if not condition:
        raise ValueError("etf_risk_evidence_unavailable")


def _fresh(settings, started_at, now):
    # The ETF endpoint has no exchange clock. Age starts before transport.
    return (started_at.utcoffset() is not None and now.utcoffset() is not None
            and started_at.astimezone(KST).date() == now.astimezone(KST).date()
            and is_regular(started_at.astimezone(KST)) and is_regular(now.astimezone(KST))
            and timedelta(0) <= now - started_at <= timedelta(seconds=settings.monitoring_max_quote_age_seconds))


def _returns(data, current, prior, reported):
    values = [data[k] for k in (current, prior, reported)]
    _require(all(re.fullmatch(r"[+-]?[0-9]{1,12}(?:\.[0-9]{1,8})?", str(v)) for v in values))
    value, previous, rate = map(Decimal, values)
    _require(value > 0 and previous > 0)
    calculated = (value - previous) * 100 / previous
    # KIS publishes percent changes to two decimal places.
    _require(abs(calculated - rate) <= Decimal("0.01"))
    return previous, calculated, rate


def _tracking(settings, symbol, proof, scope, now):
    data = proof["output"]
    validate_etf_identity(symbol, data)
    started, received = proof["started_at"], proof["received_at"]
    _require(proof["provider"] == "kis" and proof["symbol"] == symbol and proof["account_scope"] == scope
             and _fresh(settings, started, now) and started <= received <= now
             and received - started <= timedelta(seconds=settings.kis_request_timeout_seconds))
    previous, change, rate = _returns(data, "stck_prpr", "stck_prdy_clpr", "prdy_ctrt")
    _, nav, nav_rate = _returns(data, "nav", "prdy_last_nav", "nav_prdy_ctrt")
    return _Tracking(started, previous, nav, max(abs(change - nav), abs(rate - nav_rate)))


def _breadth(market, now):
    merged = merge_live_market_regime_context({"market": "KOSPI"}, market)
    breadth = merged.get("market_breadth")
    _require(market.get("market_context_status") in {"ready", "partial"}
             and isinstance(breadth, dict) and breadth.get("market") == "KOSPI"
             and live_market_breadth_is_current(breadth, checked_at=now))
    return merged


def prepare_etf_risk(settings, snapshot, observed_proofs, now) -> bool:
    """The authenticated ETF feed calls this once before obtaining the executable books."""
    _evidence.set(None)
    try:
        _require(settings.runtime_mode == "live" and settings.runtime_broker_provider == "kis"
                 and settings.market_context_enabled and settings.market_regime_guard_enabled
                 and isinstance(snapshot, BrokerAccountSnapshot) and set(observed_proofs) == set(BENCHMARKS))
        scope = four_account_scope(settings)
        observations = {
            symbol: _tracking(settings, symbol, proof, scope, now) for symbol, proof in observed_proofs.items()
        }
        _breadth(load_live_market_regime_context(settings=settings, now=now), now)
        _evidence.set(_Evidence(ref(snapshot), scope, now, observations))
        return True
    except (KeyError, AttributeError, TypeError, ValueError, ArithmeticError):
        return False


def _weight(symbol):
    return 2 if symbol == "122630" else 1


def check_etf_risk(*, settings, snapshot, origin, command, quote, now, local_buys):
    """Re-evaluate authenticated observations and the locked account without provider I/O."""
    evidence = _evidence.get()
    symbol = command.symbol
    if (evidence is None or evidence.snapshot() is not snapshot or origin["account_scope"] != evidence.scope
            or now.utcoffset() is None or now < evidence.prepared_at
            or symbol not in _ETF.get(origin["strategy"], ()) or not isinstance(quote, dict)
            or not settings.market_context_enabled or not settings.market_regime_guard_enabled):
        raise ValueError("etf_risk_evidence_unavailable")
    held = {h.symbol for h in snapshot.holdings if h.quantity > 0}
    exposed = held | {o.symbol for o in (*snapshot.open_orders, *local_buys) if o.side == "buy"}
    for code in exposed | {symbol}:
        _require(code in evidence.observations and _fresh(settings, evidence.observations[code].started_at, now))
    overlap = sum(_weight(code) for code in exposed if BENCHMARKS[code] == BENCHMARKS[symbol])
    observation = evidence.observations[symbol]
    stamp = _stamp(quote["observed_at"])
    _require(quote["symbol"] == symbol and quote["halted"] is False
             and _positive(quote["bid"], quote["ask"], command.quantity)
             and quote["bid"] <= quote["ask"] == command.limit_price
             and stamp.date() == now.astimezone(KST).date() and timedelta(0) <= now - stamp < timedelta(seconds=5))
    # A last trade may have moved. Use the worse of the reported tracking gap
    # and the current executable sides against the same prior close and NAV.
    gap = observation.gap
    for price in (quote["bid"], quote["ask"]):
        change = (price - observation.previous_close) * 100 / observation.previous_close
        gap = max(gap, abs(change - observation.nav_return))
    session = now.astimezone(KST).date()
    context = _breadth(load_cached_live_market_regime_context(settings=settings, now=now), now)
    context["market_relative_context"] = {
        "source": "kis_etf_nav_tracking", "benchmark_code": BENCHMARKS[symbol][0],
        "market_date": session.isoformat(), "observed_at": observation.started_at.isoformat(),
        "relative_return_pct": -gap, "current_exposure_count": overlap,
    }
    effective_price = command.limit_price * _weight(symbol)
    result = evaluate_market_regime_guardrail(
        settings=settings, context=context, market_date=session, now=now,
        original_quantity=command.quantity, reference_price=effective_price,
        original_notional=effective_price * command.quantity,
    )
    adjusted = result.audit.get("adjusted_quantity")
    if (result.rejected or result.audit.get("sector_source") != "market_relative_context"
            or set(result.audit["warnings"]) - {"same_sector_exposure_present"}
            or type(adjusted) is not int or adjusted < command.quantity):
        raise ValueError("market_regime_final_boundary_changed")


def check_etf_backing(*, ledger, snapshot, origin, command, quote, now, free, local_buys) -> None:
    """Reconcile all ten lots, then reprice settled backing at both live locks."""
    day = now.astimezone(KST).date()
    if ledger is None or not quote or not _positive(quote.get("backing_bid")) or not quote.get("backing_observed_at"):
        raise ValueError("etf_backing_unavailable")
    stamp = _stamp(quote["backing_observed_at"])
    funding = ledger.require_family("etf", session=day)
    if (stamp.date() != day or not timedelta(0) <= now - stamp < timedelta(seconds=5)
            or funding["account_scope"] != origin["account_scope"] or not funding["effective_session"]):
        raise ValueError("etf_backing_unverified")
    # The second lock must accept this exact claim in the unknown state.
    # etf_inventory() intentionally rejects any unknown order during planning.
    rows = ledger.orders()
    current = next((r for r in rows if r["key"] == command.idempotency_key), None)
    if (not current or current["state"] not in {"reserved", "unknown"} or current["broker_id"]
            or current["filled_qty"] or current["strategy"] != "leveraged" or current["symbol"] != "122630"
            or current["side"] != "buy" or current["quantity"] != command.quantity
            or current["limit_price"] != command.limit_price or current["lot"] != origin["lot"]
            or four_reservation_digest(current) != origin["reservation_digest"]):
        raise ValueError("etf_backing_claim_mismatch")
    settled: Counter[str] = Counter()
    ordinary: Counter[int] = Counter()
    leveraged: Counter[int] = Counter()
    reserved_sales = 0
    for order in rows:
        symbol, lot, lane = order["symbol"], order["lot"], order["strategy"]
        filled = order["filled_qty"]
        if ((order["state"] == "unknown" and order is not current) or (filled and not order["broker_id"])
                or symbol not in _ETF.get(lane, ()) or lot not in range(_ETF_LOTS)):
            raise ValueError("etf_backing_unverified")
        buy = order["side"] == "buy"
        settled[symbol] += filled if buy else -filled
        pending = order["quantity"] - filled if order["state"] in _ACTIVE else 0
        if symbol == "069500":
            if not buy:
                reserved_sales += pending
            if lane == "leveraged":
                ordinary[lot] += filled if buy else -(filled + pending)
        if symbol == "122630":
            leveraged[lot] += filled + pending if buy else -filled
    held = {h.symbol: h.quantity for h in snapshot.holdings if h.quantity > 0}
    if (any(held.get(code, 0) != settled[code] for code in BENCHMARKS)
            or free < settled["069500"] - reserved_sales
            or any(o.symbol == "122630" and o.side == "buy" for o in (*snapshot.open_orders, *local_buys))):
        raise ValueError("etf_backing_account_mismatch")
    bid, ask, lot = quote["backing_bid"], command.limit_price, current["lot"]
    if (leveraged[lot] * ask > ordinary[lot] * bid
            or sum(leveraged.values()) * ask > sum(ordinary.values()) * bid):
        raise ValueError("etf_backing_insufficient")
