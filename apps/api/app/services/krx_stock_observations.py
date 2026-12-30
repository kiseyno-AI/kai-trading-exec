"""Bounded shared price facts, never decision or order authority; no external I/O."""
from __future__ import annotations

from collections import OrderedDict
from collections.abc import Iterable
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal, DecimalException, InvalidOperation
import re
from threading import Lock
from zoneinfo import ZoneInfo

from app.core.krx_hours import closed_day, delayed_open, opening_hours

_SEOUL = ZoneInfo('Asia/Seoul')
_SOURCES = ('kis_exchange_orderbook_midpoint', 'kis_exchange_trade_price')
_WINDOW = timedelta(minutes=20)


def _at(value: object) -> datetime | None:
    try:
        result = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        return result.astimezone(UTC) if result.utcoffset() is not None else None
    except (TypeError, ValueError, OverflowError):
        return None


def _key(symbol: object, market_date: object) -> tuple[str, str] | None:
    if not isinstance(symbol, str) or re.fullmatch(r'[0-9]{6}', symbol) is None:
        return None
    try:
        day = market_date.isoformat() if type(market_date) is date else str(market_date)
        parsed = date.fromisoformat(day)
        return (day, symbol) if parsed.isoformat() == day and not closed_day(parsed) else None
    except (TypeError, ValueError):
        return None


class StockObservationCache:
    """Share timestamp-verified trade/book facts across strategies for one symbol/day."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._samples: OrderedDict[tuple[str, str], list[tuple[datetime, str, str]]] = OrderedDict()

    def observe(
        self, *, symbol: object, market_date: object, midpoint: object,
        observed_at: object, received_at: object, source: object,
    ) -> None:
        key, at, received = _key(symbol, market_date), _at(observed_at), _at(received_at)
        if midpoint is None or isinstance(midpoint, bool):
            return
        try:
            price = Decimal(str(midpoint))
        except (InvalidOperation, ValueError):
            return
        if key is None or at is None or received is None:
            return
        local = at.astimezone(_SEOUL)
        # Other sessions can carry Core-certified extended hours.
        latest = time(15, 30) if delayed_open(local.date()) else time(16, 30)
        if (source not in _SOURCES
            or not price.is_finite() or price <= 0
            or not 0 <= (received - at).total_seconds() <= 60
            or local.date().isoformat() != key[0]
            or received.astimezone(_SEOUL).date().isoformat() != key[0]
            or not opening_hours(local.date()).regular <= local.time() <= latest):
            return
        with self._lock:
            samples = self._samples.get(key, [])
            if samples and at <= samples[-1][0]:
                return
            samples = [sample for sample in samples if sample[0] >= received - _WINDOW]
            sample = (at, str(price), source)
            if samples and int(samples[-1][0].timestamp()) // 30 == int(at.timestamp()) // 30:
                samples[-1] = sample
            else:
                samples.append(sample)
            self._samples[key] = samples[-64:]
            self._samples.move_to_end(key)
            while len(self._samples) > 256:
                self._samples.popitem(last=False)

    def read(self, *, symbol: object, market_date: object, as_of: object) -> list[dict[str, str]]:
        key, at = _key(symbol, market_date), _at(as_of)
        if key is None or at is None or at.astimezone(_SEOUL).date().isoformat() != key[0]:
            return []
        with self._lock:
            samples = [sample for sample in self._samples.get(key, []) if sample[0] >= at - _WINDOW]
            if not samples:
                self._samples.pop(key, None)
                return []
            self._samples[key] = samples
            return [
                {'observed_at': observed.isoformat(), 'midpoint': price, 'source': source}
                for observed, price, source in samples if observed <= at
            ]

    def clear(self) -> None:
        with self._lock:
            self._samples.clear()


stock_observation_cache = StockObservationCache()


def record_stock_observation_prices(*, settings: object, prices: Iterable[object], received_at: object) -> None:
    """Collect existing real book arrivals, including prices without a triggered item."""
    if (getattr(settings, 'runtime_mode', None) != 'live'
        or getattr(settings, 'watch_buy_krx_stock_strength_enabled', False) is not True):
        return
    for price in prices:
        at = _at(getattr(price, 'observed_at', None))
        if at is None or getattr(price, 'freshness_source', None) != 'kis_exchange_orderbook_time':
            continue
        provenance = getattr(price, 'provenance', None)
        fields = provenance.get('field_sources') if isinstance(provenance, dict) else None
        if not isinstance(fields, dict) or any(
            not isinstance(fields.get(side), dict)
            or fields[side].get('freshness_source') != 'kis_exchange_orderbook_time'
            or _at(fields[side].get('observed_at')) != at for side in ('bid', 'ask')
        ):
            continue
        try:
            bid, ask = (Decimal(str(getattr(price, side, None))) for side in ('bid', 'ask'))
            if not bid.is_finite() or not ask.is_finite() or not 0 < bid <= ask:
                continue
            midpoint = (bid + ask) / 2
        except (DecimalException, ValueError):
            continue
        stock_observation_cache.observe(
            symbol=getattr(price, 'symbol', None), market_date=at.astimezone(_SEOUL).date(),
            midpoint=midpoint, observed_at=at, received_at=received_at,
            source='kis_exchange_orderbook_midpoint',
        )
