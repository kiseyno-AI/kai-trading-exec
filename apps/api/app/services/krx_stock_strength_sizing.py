"""Pure, optional KRX strength allowances; all windows and thresholds are heuristics."""
from __future__ import annotations

from datetime import date, datetime, time
from decimal import Decimal, DecimalException, InvalidOperation, localcontext
from hashlib import sha256
import json
import re
from zoneinfo import ZoneInfo

from app.core.krx_hours import closed_day, delayed_open, opening_hours


_SEOUL = ZoneInfo('Asia/Seoul')
_ONE = Decimal(1)
_ROLES = ('signal-decider', 'short-term-decider')


def _number(value: object) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        result = Decimal(str(value))
        return result if result.is_finite() else None
    except (ValueError, InvalidOperation):
        return None


def _at(value: object) -> datetime | None:
    try:
        result = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        return result if result.utcoffset() is not None else None
    except (TypeError, ValueError, OverflowError):
        return None


def _date(value: object) -> date | None:
    try:
        return date.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None


def blend_caution_allowance(
    *, base: Decimal, market: Decimal, stock: Decimal, market_weight: Decimal,
) -> Decimal:
    """Blend exposure allowances, rejecting invalid configuration explicitly."""
    values = [_number(value) for value in (base, market, stock, market_weight)]
    if any(value is None or not 0 <= value <= 1 for value in values):
        raise ValueError('Caution allowances and market weight must be finite values in [0, 1]')
    base, market, stock, market_weight = values
    return max(base, min(_ONE, market_weight * market + (_ONE - market_weight) * stock))


def _unavailable(reason: str) -> dict[str, object]:
    return {'status': 'unavailable', 'reason': reason, 'stock_allowance': None}


def validated_krx_session_bounds(
    *, session_open_at: object, session_close_at: object, session_date: date,
) -> tuple[datetime, datetime] | None:
    """Validate Core-certified bounds without guessing an absent calendar session."""
    opens, closes = _at(session_open_at), _at(session_close_at)
    if opens is None or closes is None:
        return None
    opens, closes = opens.astimezone(_SEOUL), closes.astimezone(_SEOUL)
    if delayed_open(session_date) and (opens.time(), closes.time()) != (opening_hours(session_date).regular, time(15, 30)):
        return None
    if (closed_day(session_date) or opens.date() != session_date or closes.date() != session_date
        or (opens.time(), closes.time()) not in (
            (time(9), time(15, 30)), (time(10), time(15, 30)), (time(10), time(16, 30)),
        )):
        return None
    return opens, closes


def _historical_series(
    packet: object, *, symbol: object, market: object, snapshot_id: object,
    role: object, source_date: date | None, session_date: date,
) -> tuple[list[Decimal], list[Decimal], dict[str, object]] | None:
    if (not isinstance(packet, dict)
        or packet.get('schema_version') != 'krx_stock_strength_history_v1'
        or packet.get('source') != 'kis_original_daily_history'
        or packet.get('price_basis') != 'original'
        or packet.get('symbol') != symbol or not isinstance(symbol, str)
        or re.fullmatch(r'[0-9]{6}', symbol) is None
        or market not in ('KOSPI', 'KOSDAQ') or packet.get('market') != market
        or role not in _ROLES or packet.get('decision_agent_name') != role
        or snapshot_id is None or isinstance(snapshot_id, bool) or not str(snapshot_id).strip()
        or packet.get('decision_snapshot_id') != str(snapshot_id)
        or source_date is None or not source_date < session_date
        or packet.get('source_market_date') != source_date.isoformat()
        or packet.get('market_date') != session_date.isoformat()
        or packet.get('corporate_action_ambiguous', False) is not False):
        return None
    bounds = validated_krx_session_bounds(
        session_open_at=packet.get('session_open_at'), session_close_at=packet.get('session_close_at'),
        session_date=session_date,
    )
    capture, source_close = _at(packet.get('collected_at')), _at(packet.get('source_session_close_at'))
    if (bounds is None or capture is None or source_close is None
        or source_close.astimezone(_SEOUL).date() != source_date or closed_day(source_date)
        or source_close.astimezone(_SEOUL).time() not in (time(15, 30), time(16, 30))
        or not source_close <= capture < bounds[0]):
        return None
    series = packet.get('history')
    if not isinstance(series, dict) or set(series) != {'dates', 'stock_closes', 'index_closes'}:
        return None
    dates, stock, index = (series.get(key) for key in ('dates', 'stock_closes', 'index_closes'))
    if any(not isinstance(values, list) or len(values) != 21 for values in (dates, stock, index)):
        return None
    parsed_dates = [_date(value) for value in dates]
    if (any(value is None or closed_day(value) for value in parsed_dates)
        or any(a >= b for a, b in zip(parsed_dates, parsed_dates[1:]))
        or parsed_dates[-1] != source_date
        or any(value != parsed.isoformat() for value, parsed in zip(dates, parsed_dates))):
        return None
    if any(not isinstance(value, str) for value in stock + index):
        return None
    stock, index = ([_number(value) for value in values] for values in (stock, index))
    if any(value is None or value <= 0 for value in stock + index):
        return None
    # An original-price discontinuity outside KRX's daily band is ambiguous evidence.
    if any(not Decimal('0.70') <= b / a <= Decimal('1.30') for a, b in zip(stock, stock[1:])):
        return None
    digest = sha256(json.dumps(series, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    if packet.get('history_sha256') != digest:
        return None
    return stock, index, {
        'source': packet['source'], 'price_basis': packet['price_basis'],
        'history_sha256': digest, 'history_first_date': dates[0],
        'history_last_date': dates[-1], 'observation_count': 21,
        'collected_at': capture.isoformat(), 'decision_snapshot_id': str(snapshot_id),
        'decision_agent_name': role, 'symbol': symbol, 'market': market,
        'market_date': session_date.isoformat(),
        'session_open_at': bounds[0].isoformat(), 'session_close_at': bounds[1].isoformat(),
        'source_session_close_at': source_close.astimezone(_SEOUL).isoformat(),
    }


def _current_market(
    context: object, *, market: object, quote_at: datetime, evaluated_at: datetime,
    session_open_at: datetime, session_close_at: datetime,
) -> tuple[Decimal, datetime] | None:
    if (not isinstance(context, dict)
        or context.get('market_context_status') not in ('ready', 'partial')
        or context.get('market_context_stale_reason')):
        return None
    breadth = context.get('market_breadth')
    if (not isinstance(breadth, dict)
        or breadth.get('source') != 'kai-trading-core:/market/snapshot'
        or breadth.get('market') != market):
        return None
    universe = breadth.get('expected_universe')
    membership = universe.get('membership_sha256') if isinstance(universe, dict) else None
    if not isinstance(membership, str) or re.fullmatch(r'[0-9a-f]{64}', membership) is None:
        return None
    trend = breadth.get('intraday_context')
    observations = trend.get('observations') if isinstance(trend, dict) else None
    if not isinstance(observations, list) or not observations or not isinstance(observations[-1], dict):
        return None
    current = observations[-1]
    index_at, value = _at(breadth.get('observed_at')), _number(current.get('value'))
    if (index_at is None or value is None or value <= 0
        or abs((quote_at - index_at).total_seconds()) > 60
        or quote_at.astimezone(_SEOUL).date() != index_at.astimezone(_SEOUL).date()
        or breadth.get('market_date') != quote_at.astimezone(_SEOUL).date().isoformat()):
        return None
    # Local import avoids a cycle when the existing context module calls this evaluator.
    from app.services.krx_watch_market_context import validated_krx_intraday_context

    if validated_krx_intraday_context(
        trend, breadth=breadth, index_value=value, checked_at=evaluated_at,
        session_open_at=session_open_at, session_close_at=session_close_at,
    ) is None:
        return None
    return value, index_at


def _sample_std(values: list[Decimal]) -> Decimal:
    mean = sum(values) / len(values)
    return (sum((value - mean) ** 2 for value in values) / (len(values) - 1)).sqrt()


def _stock_trend_anchor(
    observations: object, *, quote_at: datetime, midpoint: Decimal,
    session_open_at: datetime, session_close_at: datetime,
) -> dict[str, object] | None:
    if not isinstance(observations, list) or len(observations) > 64:
        return None
    parsed = []
    previous = None
    for sample in observations:
        if not isinstance(sample, dict):
            return None
        at, price = _at(sample.get('observed_at')), _number(sample.get('midpoint'))
        if (at is None or price is None or price <= 0
            or sample.get('source') not in ('kis_exchange_orderbook_midpoint', 'kis_exchange_trade_price')
            or at.astimezone(_SEOUL).date() != quote_at.astimezone(_SEOUL).date()
            or not session_open_at <= at <= session_close_at
            or not 0 <= (quote_at - at).total_seconds() <= 1200
            or previous is not None and at <= previous):
            return None
        parsed.append((at, price, sample['source']))
        previous = at
    current = (quote_at, midpoint, 'kis_exchange_orderbook_midpoint')
    if parsed and parsed[-1][0] == quote_at:
        parsed[-1] = current
    else:
        parsed.append(current)
    anchors = [i for i, (at, _, _) in enumerate(parsed) if 600 <= (quote_at - at).total_seconds() <= 900]
    for position in reversed(anchors):
        tail = parsed[position:]
        if (len(tail) < 3 or (quote_at - tail[-1][0]).total_seconds() > 300
            or any((b[0] - a[0]).total_seconds() > 300 for a, b in zip(tail, tail[1:]))):
            continue
        at, price, source = tail[0]
        return {
            'observed_at': at.isoformat(), 'midpoint': str(price), 'source': source,
            'window_seconds': int((quote_at - at).total_seconds()), 'observation_count': len(tail),
            # The historical field also carries verified trade prices, never execution asks.
            'price_basis': 'verified_trade_price' if source == 'kis_exchange_trade_price' else 'verified_orderbook_midpoint',
        }
    return None


def evaluate_stock_strength(
    *, context: object, history: object, symbol: object, market: object,
    snapshot_id: object, decision_agent_name: object, source_market_date: object,
    bid: object, ask: object, observed_at: object, freshness_source: object,
    field_sources: object, evaluated_at: object, stock_observations: object = None,
    minimum_z: Decimal = Decimal('0.50'), volatility_floor: Decimal = Decimal('0.01'),
) -> dict[str, object]:
    """Describe qualified strength without changing any price or quantity authority."""
    try:
        with localcontext() as decimal_context:
            decimal_context.prec = 40
            return _evaluate(
                context=context, history=history, symbol=symbol, market=market,
                snapshot_id=snapshot_id, role=decision_agent_name,
                source_date=_date(source_market_date), bid=bid, ask=ask,
                quote_at=_at(observed_at), freshness_source=freshness_source,
                field_sources=field_sources, evaluated_at=_at(evaluated_at),
                stock_observations=stock_observations,
                minimum_z=_number(minimum_z), volatility_floor=_number(volatility_floor),
            )
    except (DecimalException, TypeError, ValueError, OverflowError):
        return _unavailable('invalid_stock_strength_evidence')


def _evaluate(
    *, context, history, symbol, market, snapshot_id, role, source_date,
    bid, ask, quote_at, freshness_source, field_sources, evaluated_at,
    stock_observations, minimum_z, volatility_floor,
) -> dict[str, object]:
    if (minimum_z is None or not 0 < minimum_z <= 1
        or volatility_floor is None or not 0 < volatility_floor <= 1):
        return _unavailable('invalid_stock_strength_parameters')
    bid, ask = _number(bid), _number(ask)
    if (quote_at is None or evaluated_at is None
        or freshness_source != 'kis_exchange_orderbook_time'
        or not isinstance(field_sources, dict)
        or any(not isinstance(field_sources.get(side), dict)
               or field_sources[side].get('freshness_source') != 'kis_exchange_orderbook_time'
               or _at(field_sources[side].get('observed_at')) != quote_at for side in ('bid', 'ask'))
        or not 0 <= (evaluated_at - quote_at).total_seconds() <= 60
        or quote_at.astimezone(_SEOUL).date() != evaluated_at.astimezone(_SEOUL).date()
        or closed_day(quote_at.astimezone(_SEOUL).date())
        or bid is None or ask is None or not 0 < bid <= ask):
        return _unavailable('untrusted_stock_quote')
    session_date = quote_at.astimezone(_SEOUL).date()
    historical = _historical_series(
        history, symbol=symbol, market=market, snapshot_id=snapshot_id,
        role=role, source_date=source_date, session_date=session_date,
    )
    if historical is None:
        return _unavailable('invalid_stock_strength_history')
    stock, index, source = historical
    session_open, session_close = _at(source['session_open_at']), _at(source['session_close_at'])
    if not session_open <= quote_at <= evaluated_at <= session_close:
        return _unavailable('stock_quote_outside_certified_session')
    session_minutes = Decimal(str((session_close - session_open).total_seconds())) / 60
    current_market = _current_market(
        context, market=market, quote_at=quote_at, evaluated_at=evaluated_at,
        session_open_at=session_open, session_close_at=session_close,
    )
    if current_market is None:
        return _unavailable('untrusted_stock_strength_market')
    midpoint, (index_value, index_at) = (bid + ask) / 2, current_market
    stock_day, index_day = midpoint / stock[-1] - 1, index_value / index[-1] - 1
    reported_index_change = _number(context['market_breadth'].get('index_change_percent'))
    # KIS reports rounded percentage points; mismatched historical price bases cannot promote.
    if reported_index_change is None or abs(index_day * 100 - reported_index_change) > Decimal('0.02'):
        return _unavailable('inconsistent_stock_strength_index_baseline')
    if not Decimal('-0.30') <= stock_day <= Decimal('0.30'):
        return _unavailable('ambiguous_stock_price_basis')
    daily_stock = [b / a - 1 for a, b in zip(stock, stock[1:])]
    daily_index = [b / a - 1 for a, b in zip(index, index[1:])]
    sigma_stock = max(volatility_floor, _sample_std(daily_stock))
    sigma_active = max(volatility_floor, _sample_std([a - b for a, b in zip(daily_stock, daily_index)]))

    def measures(
        stock_return: Decimal, index_return: Decimal, trend_return: Decimal,
        horizon: Decimal, trend_horizon: Decimal,
    ) -> dict[str, Decimal]:
        return {
            'absolute': stock_return / (sigma_stock * horizon.sqrt()),
            'relative': (stock_return - index_return) / (sigma_active * horizon.sqrt()),
            'trend': trend_return / (sigma_stock * trend_horizon.sqrt()),
        }

    anchor = None
    stock_return, index_return = midpoint / stock[-5] - 1, index_value / index[-5] - 1
    horizon, trend_horizon = Decimal(5), Decimal(20)
    trend_return = midpoint / (sum(stock[-20:]) / 20) - 1
    normalized = measures(stock_return, index_return, trend_return, horizon, trend_horizon)
    # Keep a separate medium horizon even for a short-term qualification.
    medium = max(Decimal(0), min(_ONE, min(normalized.values())))
    if role == 'short-term-decider':
        elapsed = Decimal(str((quote_at - session_open).total_seconds())) / 60
        if elapsed < 30:
            return _unavailable('stock_intraday_session_warming')
        anchor = _stock_trend_anchor(
            stock_observations, quote_at=quote_at, midpoint=midpoint,
            session_open_at=session_open, session_close_at=session_close,
        )
        if anchor is None:
            return _unavailable('stock_intraday_trend_unavailable')
        stock_return, index_return = stock_day, index_day
        horizon, trend_horizon = elapsed / session_minutes, Decimal(10) / session_minutes
        trend_return = midpoint / Decimal(anchor['midpoint']) - 1
        normalized = measures(stock_return, index_return, trend_return, horizon, trend_horizon)
    weakest = min(normalized.values())
    qualified = weakest >= minimum_z
    return {
        'status': 'qualified' if qualified else 'not_qualified',
        'reason': 'qualified_stock_strength' if qualified else 'stock_strength_below_threshold',
        'stock_allowance': str(min(_ONE, weakest)) if qualified else None,
        'medium_allowance': str(medium),
        'normalized_z': {key: str(value) for key, value in normalized.items()},
        'minimum_z': str(minimum_z), 'volatility_floor': str(volatility_floor),
        'stock_daily_volatility': str(sigma_stock), 'active_daily_volatility': str(sigma_active),
        'stock_return': str(stock_return), 'index_return': str(index_return),
        'stock_day_return': str(stock_day), 'index_day_return': str(index_day),
        'trend_return': str(trend_return), 'horizon_sessions': str(horizon),
        'trend_horizon_sessions': str(trend_horizon),
        'session_minutes': str(session_minutes),
        'trend_anchor': anchor,
        'source_audit': {**source, 'quote_source': 'kis_exchange_orderbook_midpoint',
                         'midpoint': str(midpoint), 'quote_observed_at': quote_at.isoformat(),
                         'index_observed_at': index_at.isoformat(), 'index_value': str(index_value)},
        'calibration': 'heuristic_not_profit_calibrated',
    }
