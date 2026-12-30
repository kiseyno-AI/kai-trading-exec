"""Read-only KRX implementation shortfall from submission evidence and KIS totals."""
from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload, undefer

from app.broker.kis import kis_domestic_average_fill_price
from app.core.krx_hours import closed_day, is_regular, opening_hours, regular_open
from app.models.runtime import BrokerOrder, BrokerOrderEvent, ExecutionFill
from app.services.artifact_integrity import attach_artifact_integrity
from app.services.execution_liquidity import POLICY_VERSION, RECENT_WINDOW_SECONDS
from app.services.fill_idempotency import dedupe_execution_fills

KST = ZoneInfo("Asia/Seoul")
MAX_AGE = timedelta(seconds=3)
ORDER_TYPES = {"00": "limit", "11": "limit", "01": "market"}
ACK_EVENTS = {"submit_acknowledged", "submit_acknowledged_degraded"}


@dataclass(frozen=True)
class _Match:
    day: date
    broker_id: str
    latency_ms: float | None
    mid: Decimal
    touch: Decimal
    mid_cost: Decimal
    touch_cost: Decimal


@dataclass(frozen=True)
class _Record:
    side: str
    kind: str
    session: str
    status: str
    filled: bool
    partial: bool
    amended: bool
    fill_clock: str
    bands: dict[str, str]
    reason: str | None
    match: _Match | None


def _object(value: object) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _positive(value: object) -> Decimal | None:
    try:
        number = Decimal(str(value))
        if number.is_finite() and 0 < number < 10**20 and number == number.to_integral_value():
            return number
    except InvalidOperation:
        pass
    return None


def _instant(value: object) -> datetime | None:
    try:
        stamp = datetime.fromisoformat(str(value))
        if stamp.tzinfo is not None:
            return stamp.astimezone(KST)
    except (ValueError, OverflowError):
        pass
    return None


def _broker_time(row: dict[str, Any]) -> datetime | None:
    day, clock = str(row.get("ord_dt")), str(row.get("ord_tmd"))
    if len(day) == 8 and len(clock) == 6 and (day + clock).isdigit():
        try:
            return datetime.strptime(day + clock, "%Y%m%d%H%M%S").replace(tzinfo=KST)
        except ValueError:
            pass
    return None


def _regular(stamp: datetime) -> bool:
    # Exclude the closing auction even when the route tag still says krx_regular.
    return is_regular(stamp) and stamp.time() < time(15, 20)


def _measure(
    order: BrokerOrder, row: dict[str, Any], book: dict[str, Any], kind: str,
    broker_at: datetime | None, amended: bool,
) -> tuple[str | None, _Match | None]:
    if amended or order.status not in ("filled", "canceled", "expired"):
        return "amended_or_unsettled", None
    if not book:
        return "missing_or_ambiguous_book", None
    if broker_at is None:
        return "missing_broker_clock", None
    buy = order.side == "buy"
    if (
        not order.broker_order_id or row.get("odno") != order.broker_order_id
        or row.get("pdno") != order.symbol or row.get("excg_id_dvsn_cd") != "KRX"
        or row.get("sll_buy_dvsn_cd") != ("02" if buy else "01")
        or order.side not in ("buy", "sell") or kind == "unknown"
        or book.get("order_type") != kind or book.get("side") != order.side
        or book.get("symbol") != order.symbol or book.get("exchange") != "KRX"
        or (order.venue or "").lower() not in ("kis", "krx")
        or str(book.get("venue")).lower() != (order.venue or "").lower()
        or type(book.get("version")) is not int or book["version"] != 1
        or book.get("source") != "kis_exchange_orderbook_time"
    ):
        return "identity_or_source", None
    submit = _instant(book.get("submit_at"))
    received = _instant(book.get("received_at"))
    quoted = _instant(book.get("orderbook_at"))
    if (
        not submit or not received or not quoted or not quoted <= received <= submit
        or not submit.replace(microsecond=0) <= broker_at <= quoted + MAX_AGE
        or submit - quoted > MAX_AGE
    ):
        return "invalid_or_stale_clock", None
    if book.get("session") != "krx_regular" or not all(map(_regular, (quoted, submit, broker_at))):
        return "outside_regular", None
    bid, ask = _positive(book.get("bid")), _positive(book.get("ask"))
    if not bid or not ask or bid >= ask:
        return "invalid_book", None
    qty, amount = _positive(row.get("tot_ccld_qty")), _positive(row.get("tot_ccld_amt"))
    if (
        not qty or not amount or not order.quantity or qty > order.quantity
        or _positive(row.get("ord_qty")) != order.quantity
        or kis_domestic_average_fill_price(row, int(qty)) is None
        or (order.status == "filled" and qty != order.quantity)
        or sum(fill.quantity for fill in order.fills) != qty
        or any(not f.price.is_finite() or f.price <= 0 for f in order.fills)
        or abs(sum(f.price * f.quantity for f in order.fills) - amount) > qty * Decimal("0.00005")
        or len(dedupe_execution_fills(order.fills)) != len(order.fills)
        or any(fill.side != order.side or fill.symbol != order.symbol or fill.quantity <= 0
               or fill.settlement_currency not in ("KRW", None) for fill in order.fills)
    ):
        return "unverified_totals", None
    # Cumulative consideration, not limit price or legacy fallback fill price.
    mid = (bid + ask) * qty / 2
    touch = (ask if buy else bid) * qty
    sign = 1 if buy else -1
    decision = _instant(book.get("decision_at"))
    latency = None
    if decision and decision.date() == submit.date() and decision <= submit:
        latency = (submit - decision).total_seconds() * 1000
    return None, _Match(
        broker_at.date(), order.broker_order_id, latency,
        mid, touch, sign * (amount - mid), sign * (amount - touch),
    )


def _turnover_band(order: BrokerOrder, book: dict[str, Any]) -> str:
    policy = _object(book.get("liquidity_policy", _object(order.request_metadata).get("liquidity_policy")))
    if (
        order.side != "buy" or not policy or not order.limit_price or not order.quantity
        or policy.get("validation_stage") != "final_pre_submit"
        or policy.get("policy_version") != POLICY_VERSION
        or policy.get("status") != "allowed" or policy.get("window_status") != "ready"
    ):
        return "unknown"
    notional = _positive(policy.get("order_notional"))
    recent = _positive(policy.get("recent_turnover"))
    cumulative = _positive(policy.get("cumulative_turnover"))
    start, end = _instant(policy.get("window_start_at")), _instant(policy.get("window_end_at"))
    evaluated, submitted = _instant(policy.get("evaluated_at")), _instant(book.get("submit_at"))
    seconds, max_age = policy.get("window_seconds"), policy.get("max_age_seconds")
    if (
        not notional or not order.limit_price.is_finite() or notional != order.limit_price * order.quantity
        or not recent or not cumulative or recent > cumulative
        or not start or not end or not evaluated or not submitted
        or not start < end <= evaluated <= submitted or start.date() != submitted.date()
        or not is_regular(start) or type(seconds) is not int or type(max_age) is not int
        or not 60 <= seconds <= RECENT_WINDOW_SECONDS or (end - start).total_seconds() != seconds
        or (seconds != RECENT_WINDOW_SECONDS and start != regular_open(start.date()))
        or not 0 <= (submitted - end).total_seconds() <= max_age <= 180
    ):
        return "unknown"
    ratio = notional * 100 / recent
    return "at_most_1pct" if ratio <= 1 else "1_to_5pct" if ratio <= 5 else "over_5pct"


def _bands(stamp: datetime, order: BrokerOrder, book: dict[str, Any]) -> dict[str, str]:
    hours = opening_hours(stamp.date())
    if hours.preopen_close <= stamp.time() < hours.regular and not closed_day(stamp.date()):
        period = "opening_auction"
    elif time(15, 20) <= stamp.time() < time(15, 30) and not closed_day(stamp.date()):
        period = "closing_auction"
    elif not _regular(stamp):
        period = "outside_regular"
    elif stamp < regular_open(stamp.date()) + timedelta(minutes=30):
        period = "first_30min"
    elif stamp.time() >= time(14, 50):
        period = "last_30min"
    else:
        period = "midday"
    quantity = order.quantity
    size = depth = spread = notional = "unknown"
    if quantity and quantity > 0:
        size = "under_10" if quantity < 10 else "10_to_99" if quantity < 100 else "100_plus"
        displayed = _positive(book.get("ask_size" if order.side == "buy" else "bid_size"))
        if displayed:
            depth = ("at_most_10pct" if quantity * 10 <= displayed else
                     "over_100pct" if quantity > displayed else "10_to_100pct")
        bid, ask = _positive(book.get("bid")), _positive(book.get("ask"))
        if bid and ask:
            width = (ask - bid) * 20000 / (ask + bid)
            spread = "at_most_10" if width <= 10 else "10_to_30" if width <= 30 else "over_30"
            krw = (ask if order.side == "buy" else bid) * quantity
            notional = "under_1m" if krw < 10**6 else "1m_to_5m" if krw < 5 * 10**6 else "5m_plus"
    return {
        "time": period, "size": size, "depth": depth,
        "spread_bps": spread, "order_krw": notional,
        "order_to_recent_turnover": _turnover_band(order, book),
    }


def _record(order: BrokerOrder, start: date, through: date) -> _Record | None:
    row = {k.lower(): v for k, v in _object(_object(order.raw_broker_payload).get("order")).items()}
    books = [
        _object(_object(event.payload).get("execution_quote_evidence"))
        for event in order.events
        if event.event_type in ACK_EVENTS or (
            event.event_type in ("submit_failed", "submit_outcome_unknown")
            and _object(event.payload).get("broker_call_started") is True
        )
    ]
    book = books[0] if len(books) == 1 else {}
    meta = _object(order.request_metadata)
    exchange = (row.get("excg_id_dvsn_cd") or book.get("exchange") or meta.get("exchange")
                or _object(meta.get("route")).get("exchange") or order.venue)
    if exchange != "KRX":
        return None
    broker = _broker_time(row)
    # Legacy submitted_at can encode a KST wall clock as UTC. Creation time is
    # only a coverage fallback and never substitutes for the two required clocks.
    created = order.created_at
    stamp = broker or _instant(book.get("submit_at")) or (
        created if created.tzinfo else created.replace(tzinfo=UTC)
    ).astimezone(KST)
    if not start <= stamp.date() <= through:
        return None
    session = "regular" if _regular(stamp) else "other"
    kind = ORDER_TYPES.get(str(row.get("ord_dvsn_cd")), "unknown")
    qty = _positive(row.get("tot_ccld_qty")) or sum(fill.quantity for fill in order.fills)
    filled = qty > 0 or order.status in ("filled", "partially_filled")
    amended = bool(str(row.get("orgn_odno") or "").strip("0 ")) or row.get("rvse_cncl_dvsn_cd") == "01"
    reason, match = _measure(order, row, book, kind, broker, amended) if filled else (None, None)
    precision = [str(_object(f.payload).get("fill_time_precision")) for f in order.fills]
    clock = "unknown"
    if precision and all(value in ("exact", "observed_upper_bound") for value in precision):
        clock = "observed_upper_bound" if "observed_upper_bound" in precision else "exact"
    status = order.status if order.status in (
        "filled", "partially_filled", "canceled", "expired", "failed", "rejected", "open",
        "submitted", "submission_pending", "manual_review_required", "cancel_pending",
    ) else "other"
    return _Record(order.side, kind, session, status, filled,
                   bool(order.quantity and 0 < qty < order.quantity), amended, clock,
                   _bands(stamp, order, book if match else {}), reason, match)


def _summary(records: list[_Record], *, estimate: bool = False) -> dict[str, Any]:
    matches = [r.match for r in records if r.match]
    filled = sum(r.filled for r in records)
    latencies = [m.latency_ms for m in matches if m.latency_ms is not None]
    summary: dict[str, Any] = {
        "orders": len(records), "filled": filled, "unfilled": len(records) - filled,
        "partial": sum(r.partial for r in records), "amended": sum(r.amended for r in records),
        "canceled": sum(r.status == "canceled" for r in records),
        "status": dict(Counter(r.status for r in records)),
        "fill_clock": dict(Counter(r.fill_clock for r in records if r.filled)),
        "improved_touch": sum(m.touch_cost < 0 for m in matches),
        "worse_touch": sum(m.touch_cost > 0 for m in matches),
        "matched": len(matches), "days": len({m.day for m in matches}),
        "excluded_filled": dict(Counter(r.reason for r in records if r.reason)),
        "decision_to_submit_ms": round(sum(latencies) / len(latencies), 3) if latencies else None,
        "latency_orders": len(latencies),
        "decision_to_submit_bps": None, "decision_price_status": "unknown",
        "signed_mid_bps": None, "signed_touch_bps": None, "adverse_mid_bps": None,
        "upper_mid_bps": None, "usable": False,
    }
    if matches:
        mid = sum(m.mid for m in matches)
        touch = sum(m.touch for m in matches)
        adverse = sum(max(m.mid_cost, Decimal(0)) for m in matches) * 10000 / mid
        summary.update(
            signed_mid_bps=round(float(sum(m.mid_cost for m in matches) * 10000 / mid), 6),
            signed_touch_bps=round(float(sum(m.touch_cost for m in matches) * 10000 / touch), 6),
            adverse_mid_bps=round(float(adverse), 6),
        )
        days = summary["days"]
        if estimate and days >= 2:
            # Cluster the weighted mean's residuals by trading date. Repeated
            # fills or correlated orders on a single date do not add days.
            residuals: dict[date, Decimal] = defaultdict(Decimal)
            for m in matches:
                residuals[m.day] += max(m.mid_cost, Decimal(0)) * 10000 - adverse * m.mid
            variance = sum(v * v for v in residuals.values()) * days / (days - 1) / mid**2
            upper = round(float(adverse + 2 * variance.sqrt()), 6)
            mean = summary["adverse_mid_bps"]
            summary.update(
                upper_mid_bps=upper,
                usable=(len(matches) >= 30 and days >= 10 and 5 * len(matches) >= 4 * filled
                        and upper - mean <= max(5, mean * 0.5)),
            )
    return summary


def weekly_slippage(db: Session, *, week_start: date) -> dict[str, Any]:
    """A 12-week aggregate over submitted KRX stock orders. Never consult KIS."""
    if week_start.weekday() != 0:
        raise ValueError("week_start must be a Monday")
    start, through = week_start - timedelta(weeks=11), week_start + timedelta(days=4)
    start_at = datetime.combine(start, time.min, KST).astimezone(UTC)
    end_at = datetime.combine(through + timedelta(days=1), time.min, KST).astimezone(UTC)
    query = select(BrokerOrder).where(
        BrokerOrder.mode == "live", BrokerOrder.broker_name == "kis",
        BrokerOrder.asset_class == "stock",
        # A plan can sit for weeks before its broker order is dispatched.
        ((BrokerOrder.created_at >= start_at) & (BrokerOrder.created_at < end_at))
        | ((BrokerOrder.submitted_at >= start_at) & (BrokerOrder.submitted_at < end_at)),
    ).options(
        undefer(BrokerOrder.raw_broker_payload), undefer(BrokerOrder.request_metadata),
        selectinload(BrokerOrder.fills).undefer(ExecutionFill.payload),
        selectinload(BrokerOrder.events.and_(
            BrokerOrderEvent.event_type.in_((*ACK_EVENTS, "submit_failed", "submit_outcome_unknown"))
        )).load_only(
            BrokerOrderEvent.event_type, BrokerOrderEvent.payload,
        ),
    ).order_by(BrokerOrder.id)
    records = [record for order in db.scalars(query) if (record := _record(order, start, through))]
    # KIS order numbers can recur on a different trading day. Reject a
    # duplicate within the same day rather than multiplying statistical support.
    identities = Counter((r.match.day, r.match.broker_id) for r in records if r.match)
    for i, record in enumerate(records):
        match = record.match
        if match and identities[(match.day, match.broker_id)] > 1:
            records[i] = replace(record, match=None, reason="duplicate_order")
    groups: dict[str, dict[str, list[_Record]]] = defaultdict(lambda: defaultdict(list))
    for record in records:
        for name, band in record.bands.items():
            groups[name][band].append(record)
    return attach_artifact_integrity({
        "schema_version": "weekly-slippage-v1", "advisory_only": True,
        "window_start": start.isoformat(), "week_start": week_start.isoformat(),
        "through": through.isoformat(), "coverage": _summary(records),
        "breakdowns": {
            name: {band: _summary(items) for band, items in slices.items()}
            for name, slices in groups.items()
        },
        "estimates": [
            {"side": side, "order_type": kind, "session": "regular",
             **_summary(
                 [r for r in records if (r.side, r.kind, r.session) == (side, kind, "regular")],
                 estimate=True,
             )}
            for side in ("buy", "sell") for kind in ("limit", "market")
        ],
    })
