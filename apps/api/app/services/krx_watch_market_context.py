"""Optional KRX recovery evidence from existing Core snapshots and real orderbooks."""
from __future__ import annotations

from datetime import date, datetime, time
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

from app.core.config import Settings
from app.core.krx_hours import closed_day, regular_open
from app.services.krx_stock_strength_sizing import (
    blend_caution_allowance, evaluate_stock_strength, validated_krx_session_bounds,
)


KRX_MARKET_INDEX_CODES = {'KOSPI': '0001', 'KOSDAQ': '1001'}
_SEOUL = ZoneInfo('Asia/Seoul')
_SCHEMA = 'krx_market_intraday_v1'
_SOURCE = 'kis_index_intraday_bar'
_WINDOW_SECONDS = 1200
_MIN_WINDOW_SECONDS = 600
_MAX_OBSERVATIONS = 12


def _at(value: object) -> datetime | None:
    try:
        result = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        return result if result.utcoffset() is not None else None
    except ValueError:
        return None


def _number(value: object) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        result = Decimal(str(value))
        return result if result.is_finite() else None
    except (ValueError, InvalidOperation):
        return None


def validated_krx_intraday_context(
    raw: object, *, breadth: dict[str, object], index_value: object,
    checked_at: datetime,
    session_open_at: object = None, session_close_at: object = None,
) -> dict[str, object] | None:
    """Validate the full same-source observation window independently of Core's summary."""
    if not isinstance(raw, dict) or raw.get('schema_version') != _SCHEMA:
        return None
    market = breadth.get('market')
    observed = _at(breadth.get('observed_at'))
    universe = breadth.get('expected_universe')
    if (raw.get('source') != _SOURCE or raw.get('market') != market
        or raw.get('risk_count_basis') != 'observed_only'
        or market not in ('KOSPI', 'KOSDAQ')
        or raw.get('index_code') != KRX_MARKET_INDEX_CODES.get(market)
        or raw.get('status') not in ('ready', 'warming')
        or observed is None or checked_at.utcoffset() is None
        or _at(raw.get('observed_at')) != observed
        or not 0 <= (checked_at - observed).total_seconds() <= 360
        or observed.astimezone(_SEOUL).date() != checked_at.astimezone(_SEOUL).date()
        or raw.get('session_date') != observed.astimezone(_SEOUL).date().isoformat()
        or not isinstance(universe, dict)
        or raw.get('membership_sha256') != universe.get('membership_sha256')):
        return None
    session_date = observed.astimezone(_SEOUL).date()
    if session_open_at is None and session_close_at is None:
        session_open_at = regular_open(session_date)
        session_close_at = datetime.combine(session_date, time(15, 30), tzinfo=_SEOUL)
    bounds = validated_krx_session_bounds(
        session_open_at=session_open_at, session_close_at=session_close_at, session_date=session_date,
    )
    if bounds is None:
        return None
    samples = raw.get('observations')
    if not isinstance(samples, list) or not 1 <= len(samples) <= _MAX_OBSERVATIONS:
        return None
    previous = None
    for sample in samples:
        if not isinstance(sample, dict):
            return None
        at = _at(sample.get('observed_at'))
        value, change, ratio, upper = (_number(sample.get(key)) for key in (
            'value', 'change_percent', 'up_ratio', 'up_ratio_upper',
        ))
        if (at is None or at.astimezone(_SEOUL).date() != observed.astimezone(_SEOUL).date()
            or closed_day(at.astimezone(_SEOUL).date())
            or not bounds[0] <= at <= bounds[1]
            or not 0 <= (observed - at).total_seconds() <= _WINDOW_SECONDS
            or (previous is not None and at <= previous)
            or value is None or value <= 0 or change is None or change <= -100
            or ratio is None or upper != ratio or not 0 <= ratio <= 1):
            return None
        previous = at
    final = samples[-1]
    final_ratio, actual_ratio = _number(final.get('up_ratio')), _number(breadth.get('up_ratio'))
    if (previous != observed or _number(final.get('value')) != _number(index_value)
        or _number(final.get('change_percent')) != _number(breadth.get('index_change_percent'))
        or final_ratio is None or actual_ratio is None or abs(final_ratio - actual_ratio) > Decimal('0.000000000001')):
        return None
    window = int((observed - _at(samples[0]['observed_at'])).total_seconds())
    ready = raw['status'] == 'ready' and len(samples) >= 3 and window >= _MIN_WINDOW_SECONDS
    return {**raw, 'observations': [dict(sample) for sample in samples],
            'status': 'ready' if ready else 'warming', 'window_seconds': window}


def with_krx_stock_relative_context(
    *, settings: Settings, context: dict[str, object], symbol: str, exchange: str,
    bid: Decimal | None, ask: Decimal | None, observed_at: datetime | None,
    freshness_source: str, now: datetime,
    field_sources: dict[str, object] | None = None,
    baseline: object = None, decision_snapshot_id: object = None,
    source_market_date: date | str | None = None,
    strength_history: object = None, decision_agent_name: object = None,
    stock_observations: list[dict] | None = None,
) -> dict[str, object]:
    """Compare a real midpoint with the accepted Core snapshot's prior-session close."""
    result = {key: value for key, value in context.items()
              if key not in ('krx_stock_relative_context', 'krx_stock_strength_context')}
    if settings.watch_buy_krx_stock_strength_enabled:
        breadth = context.get('market_breadth')
        market = breadth.get('market') if isinstance(breadth, dict) else None
        if str(exchange).upper() not in ('KRX', 'KOSPI', 'KOSDAQ') or (
            str(exchange).upper() != 'KRX' and str(exchange).upper() != market
        ):
            result['krx_stock_strength_context'] = {'status': 'unavailable', 'reason': 'stock_strength_market_mismatch'}
        else:
            if stock_observations is None and decision_agent_name == 'short-term-decider':
                from app.services.krx_stock_observations import stock_observation_cache

                stock_observations = stock_observation_cache.read(
                    symbol=symbol, market_date=now.astimezone(_SEOUL).date().isoformat(), as_of=now,
                )
            result['krx_stock_strength_context'] = evaluate_stock_strength(
                context=context, history=strength_history, symbol=symbol, market=market,
                snapshot_id=decision_snapshot_id, decision_agent_name=decision_agent_name,
                source_market_date=source_market_date, bid=bid, ask=ask,
                observed_at=observed_at, freshness_source=freshness_source,
                field_sources=field_sources, evaluated_at=now, stock_observations=stock_observations,
                minimum_z=settings.watch_buy_krx_stock_strength_minimum_z,
                volatility_floor=settings.watch_buy_krx_stock_strength_volatility_floor,
            )
    if not settings.watch_buy_krx_market_recovery_enabled:
        return result
    unavailable = {'status': 'unavailable', 'reason': 'stock_day_relative_evidence_missing'}
    result['krx_stock_relative_context'] = unavailable
    breadth = context.get('market_breadth')
    trend = breadth.get('intraday_context') if isinstance(breadth, dict) else None
    quote_at = _at(observed_at)
    index_at = _at(breadth.get('observed_at')) if isinstance(breadth, dict) else None
    bid_value, ask_value = _number(bid), _number(ask)
    fields_verified = isinstance(field_sources, dict) and all(
        isinstance(field_sources.get(side), dict)
        and field_sources[side].get('freshness_source') == 'kis_exchange_orderbook_time'
        and _at(field_sources[side].get('observed_at')) == quote_at
        for side in ('bid', 'ask')
    )
    if (context.get('market_context_status') not in ('ready', 'partial') or context.get('market_context_stale_reason')
        or not isinstance(trend, dict) or trend.get('status') not in ('ready', 'warming')
        or str(exchange).upper() not in {'KRX', 'KOSPI', 'KOSDAQ'}
        or (str(exchange).upper() in {'KOSPI', 'KOSDAQ'} and str(exchange).upper() != breadth.get('market'))
        or freshness_source != 'kis_exchange_orderbook_time' or not fields_verified
        or quote_at is None or index_at is None or now.utcoffset() is None
        or not 0 <= (now - quote_at).total_seconds() <= 60
        or not 0 <= (now - index_at).total_seconds() <= 360
        or abs((quote_at - index_at).total_seconds()) > 60
        or quote_at.astimezone(_SEOUL).date() != index_at.astimezone(_SEOUL).date()
        or bid_value is None or ask_value is None or not 0 < bid_value <= ask_value):
        return result
    observations = trend.get('observations')
    if not isinstance(observations, list) or not observations:
        return result
    session_date = index_at.astimezone(_SEOUL).date()
    try:
        previous_date = date.fromisoformat(str(baseline.get('previous_market_date'))) if isinstance(baseline, dict) else None
    except ValueError:
        previous_date = None
    captured_at = _at(baseline.get('captured_at')) if isinstance(baseline, dict) else None
    previous_close = _number(baseline.get('close')) if isinstance(baseline, dict) else None
    if (not isinstance(baseline, dict)
        or baseline.get('schema_version') != 'krx_stock_relative_baseline_v1'
        or baseline.get('source') != 'core_frozen_decision_snapshot'
        or baseline.get('symbol') != str(symbol).strip().upper()
        or baseline.get('market') != breadth.get('market')
        or baseline.get('market_date') != session_date.isoformat()
        or decision_snapshot_id is None or isinstance(decision_snapshot_id, bool)
        or not str(decision_snapshot_id).strip()
        or str(baseline.get('snapshot_id') or '') != str(decision_snapshot_id)
        or previous_date is None or not previous_date < session_date
        or previous_date.isoformat() != str(source_market_date)
        or previous_close is None or previous_close <= 0
        or captured_at is None or captured_at > quote_at
        or captured_at < datetime.combine(previous_date, time(15, 30), tzinfo=_SEOUL)
        or captured_at >= regular_open(session_date)):
        result['krx_stock_relative_context'] = {**unavailable, 'reason': 'certified_previous_session_close_missing'}
        return result
    current_index = observations[-1]
    current = {'midpoint': str((bid_value + ask_value) / 2),
               'quote_observed_at': quote_at.isoformat(), 'index_observed_at': index_at.isoformat(),
               'index_value': current_index.get('value'),
               'index_change_percent': breadth.get('index_change_percent')}
    start_index = observations[0]
    window_seconds = int((index_at - _at(start_index['observed_at'])).total_seconds())
    if trend.get('status') != 'ready' or len(observations) < 3 or not _MIN_WINDOW_SECONDS <= window_seconds <= _WINDOW_SECONDS:
        result['krx_stock_relative_context'] = {**unavailable, 'status': 'warming'}
        return result
    stock_return = (_number(current['midpoint']) / previous_close - 1) * 100
    index_return = _number(breadth.get('index_change_percent'))
    if index_return is None:
        return result
    result['krx_stock_relative_context'] = {
        'status': 'ready', 'source': 'kis_exchange_orderbook_midpoint',
        'symbol': str(symbol).upper(), 'market': breadth['market'],
        'session_date': trend['session_date'], 'baseline': dict(baseline), 'current': current,
        'comparison_window': 'previous_krx_session_close_to_current',
        'market_trend_anchor': dict(start_index), 'observation_count': len(observations),
        'window_seconds': window_seconds,
        'stock_return_percent': str(stock_return), 'index_return_percent': str(index_return),
        'relative_return_percent': str(stock_return - index_return),
        'current_index_change_percent': current_index['change_percent'],
        'breadth_up_ratio_delta': str(_number(current_index['up_ratio']) - _number(start_index['up_ratio'])),
        'index_value_delta': str(_number(current_index['value']) - _number(start_index['value'])),
    }
    return result


def krx_stock_strength_allowance_evidence(
    *, context: dict[str, object], breadth: dict[str, object] | None,
    evaluated_at: datetime, base: Decimal, market_weight: Decimal,
    weighted: bool = False, sector_allowance: Decimal | None = None,
) -> dict[str, object]:
    """Recheck the session and market before blending verified exposure allowances."""
    stock = context.get('krx_stock_strength_context')
    result = dict(stock) if isinstance(stock, dict) else {
        'status': 'unavailable', 'reason': 'stock_strength_context_missing',
    }
    result.setdefault('status', 'unavailable')
    result.setdefault('reason', 'stock_strength_context_missing')
    result.update(base_caution_allowance=str(base), market_weight=str(market_weight),
                  market_allowance=str(base), combined_allowance=str(base))
    if not isinstance(stock, dict) or stock.get('status') != 'qualified' or not isinstance(breadth, dict):
        return result
    source = stock.get('source_audit')
    source = source if isinstance(source, dict) else {}
    quote_at, index_at = _at(source.get('quote_observed_at')), _at(source.get('index_observed_at'))
    allowance = _number(stock.get('stock_allowance'))
    if (quote_at is None or index_at is None or evaluated_at.utcoffset() is None
        or context.get('market_context_status') not in ('ready', 'partial')
        or context.get('market_context_stale_reason')
        or source.get('source') != 'kis_original_daily_history' or source.get('price_basis') != 'original'
        or source.get('quote_source') != 'kis_exchange_orderbook_midpoint'
        or source.get('market') != breadth.get('market')
        or source.get('market_date') != evaluated_at.astimezone(_SEOUL).date().isoformat()
        or breadth.get('source') != 'kai-trading-core:/market/snapshot'
        or index_at != _at(breadth.get('observed_at'))
        or not 0 <= (evaluated_at - quote_at).total_seconds() <= 60
        or not 0 <= (evaluated_at - index_at).total_seconds() <= 360
        or abs((quote_at - index_at).total_seconds()) > 60
        or allowance is None or not 0 <= allowance <= 1):
        return {**result, 'status': 'unavailable', 'reason': 'stock_strength_recheck_unavailable'}
    session_date = evaluated_at.astimezone(_SEOUL).date()
    bounds = validated_krx_session_bounds(
        session_open_at=source.get('session_open_at'), session_close_at=source.get('session_close_at'),
        session_date=session_date,
    )
    source_close, captured = _at(source.get('source_session_close_at')), _at(source.get('collected_at'))
    try:
        source_date = date.fromisoformat(str(source.get('history_last_date')))
    except ValueError:
        source_date = None
    if (bounds is None or source_close is None or captured is None or source_date is None
        or source_close.astimezone(_SEOUL).date() != source_date or not source_date < session_date
        or closed_day(source_date) or source_close.astimezone(_SEOUL).time() not in (time(15, 30), time(16, 30))
        or not source_close <= captured < bounds[0]
        or not bounds[0] <= quote_at <= evaluated_at <= bounds[1]):
        return {**result, 'status': 'unavailable', 'reason': 'stock_strength_session_recheck_unavailable'}
    trend = breadth.get('intraday_context')
    samples = trend.get('observations') if isinstance(trend, dict) else None
    last_value = samples[-1].get('value') if isinstance(samples, list) and samples and isinstance(samples[-1], dict) else None
    validated = validated_krx_intraday_context(
        trend, breadth=breadth, index_value=last_value, checked_at=evaluated_at,
        session_open_at=bounds[0], session_close_at=bounds[1],
    )
    if validated is None or _number(source.get('index_value')) != _number(last_value):
        return {**result, 'status': 'unavailable', 'reason': 'stock_strength_market_recheck_unavailable'}
    samples = validated['observations']
    first, last = samples[0], samples[-1]
    market = base
    if (validated.get('status') == 'ready' and len(samples) >= 3
        and _number(last.get('change_percent')) is not None and _number(last['change_percent']) >= 0
        and _number(last.get('value')) > _number(first.get('value'))
        and _number(last.get('up_ratio')) - _number(first.get('up_ratio')) >= Decimal('0.01')):
        market = Decimal(1)
    if weighted:
        sector = context.get('sector_context')
        if (sector_allowance is None or not 0 < sector_allowance <= 1
            or not isinstance(sector, dict) or context.get('sector_context_status') != 'ready'
            or sector.get('source') != 'kai-trading-core:/market/live-sector-projection'
            or sector.get('symbol') != source.get('symbol') or not source.get('symbol')
            or sector.get('market') != source.get('market')
            or sector.get('market_date') != source.get('market_date')
            or sector.get('source_market_date') != source.get('history_last_date')
            or _number(sector.get('relative_return_pct')) is None):
            return {**result, 'status': 'unavailable', 'reason': 'weighted_sector_unavailable'}
        medium = _number(stock.get('medium_allowance'))
        stock_day = _number(stock.get('stock_day_return'))
        index_day = _number(stock.get('index_day_return'))
        if (medium is None or not 0 <= medium <= 1 or stock_day is None or index_day is None
            or not Decimal('-0.30') <= stock_day <= Decimal('0.30') or index_day <= -1):
            return {**result, 'status': 'unavailable', 'reason': 'weighted_returns_unavailable'}
        day = Decimal(1) if stock_day > 0 and stock_day > index_day else Decimal(0)
        combined = (2 * market + sector_allowance + medium + day) / 5
        return {
            **result, 'policy': 'krx_weighted_strength_v1', 'market_weight': '0.40',
            'sector_weight': '0.20', 'medium_weight': '0.20', 'day_weight': '0.20',
            'market_allowance': str(market), 'sector_allowance': str(sector_allowance),
            'day_allowance': str(day), 'combined_allowance': str(combined),
        }
    combined = blend_caution_allowance(base=base, market=market, stock=allowance, market_weight=market_weight)
    return {**result, 'market_allowance': str(market), 'combined_allowance': str(combined)}


def krx_watch_recovery_evidence(
    *, context: dict[str, object], breadth: dict[str, object] | None,
    evaluated_at: datetime,
) -> dict[str, object]:
    evidence = context.get('krx_stock_relative_context')
    result = {'status': 'retained', 'reason': 'verified_market_and_stock_recovery_missing',
              'stock_relative_context': evidence}
    if not isinstance(evidence, dict) or not isinstance(breadth, dict):
        return result
    current = evidence.get('current')
    quote_at = _at(current.get('quote_observed_at')) if isinstance(current, dict) else None
    index_at = _at(current.get('index_observed_at')) if isinstance(current, dict) else None
    change = _number(evidence.get('current_index_change_percent'))
    index_delta = _number(evidence.get('index_value_delta'))
    breadth_delta = _number(evidence.get('breadth_up_ratio_delta'))
    stock_return = _number(evidence.get('stock_return_percent'))
    relative = _number(evidence.get('relative_return_percent'))
    if (evidence.get('status') == 'ready' and evidence.get('source') == 'kis_exchange_orderbook_midpoint'
        and context.get('market_context_status') in ('ready', 'partial') and not context.get('market_context_stale_reason')
        and breadth.get('source') == 'kai-trading-core:/market/snapshot'
        and evidence.get('market') == breadth.get('market')
        and index_at is not None and index_at == _at(breadth.get('observed_at'))
        and quote_at is not None and 0 <= (evaluated_at - quote_at).total_seconds() <= 60
        and 0 <= (evaluated_at - index_at).total_seconds() <= 360
        and change is not None and change >= 0
        and index_delta is not None and index_delta > 0
        and breadth_delta is not None and breadth_delta >= Decimal('0.01')
        and stock_return is not None and stock_return > 0 and relative is not None and relative > 0):
        return {**result, 'status': 'restored', 'reason': 'verified_krx_day_relative_recovery'}
    return result
