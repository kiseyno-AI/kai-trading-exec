from copy import deepcopy
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
import json
from zoneinfo import ZoneInfo

import pytest

from app.services.krx_stock_strength_sizing import (
    blend_caution_allowance,
    evaluate_stock_strength,
)


NOW = datetime(2026, 12, 10, 1, 0, tzinfo=UTC)
SEOUL = ZoneInfo('Asia/Seoul')
DATES = [
    '2026-11-11', '2026-11-12', '2026-11-13', '2026-11-16', '2026-11-17',
    '2026-11-18', '2026-11-19', '2026-11-20', '2026-11-23', '2026-11-24',
    '2026-11-25', '2026-11-26', '2026-11-27', '2026-11-30', '2026-12-01',
    '2026-12-02', '2026-12-03', '2026-12-04', '2026-12-07', '2026-12-08',
    '2026-12-09',
]


def packet(*, role='signal-decider'):
    series = {
        'dates': list(DATES), 'stock_closes': [str(80 + n) for n in range(21)],
        'index_closes': [str(200 + n) for n in range(21)],
    }
    return {
        'schema_version': 'krx_stock_strength_history_v1',
        'source': 'kis_original_daily_history', 'price_basis': 'original',
        'symbol': '005930', 'market': 'KOSPI', 'market_date': '2026-12-10',
        'source_market_date': '2026-12-09', 'decision_snapshot_id': 'snapshot-1',
        'decision_agent_name': role, 'collected_at': '2026-12-10T08:00:00+09:00',
        'session_open_at': '2026-12-10T09:00:00+09:00',
        'session_close_at': '2026-12-10T15:30:00+09:00',
        'source_session_close_at': '2026-12-09T15:30:00+09:00',
        'history': series,
        'history_sha256': sha256(json.dumps(series, sort_keys=True, separators=(',', ':')).encode()).hexdigest(),
    }


def market_context(*, at=NOW, value='218'):
    session_date = at.astimezone(SEOUL).date().isoformat()
    observations = [
        {'observed_at': (at - timedelta(minutes=10 - offset)).isoformat(),
         'value': str(Decimal(value) + Decimal(offset - 10) / 10),
         'change_percent': str((Decimal(value) / 220 - 1) * 100),
         'up_ratio': '0.4', 'up_ratio_upper': '0.4'}
        for offset in (0, 5, 10)
    ]
    return {
        'market_context_status': 'ready',
        'market_breadth': {
            'source': 'kai-trading-core:/market/snapshot', 'market': 'KOSPI',
            'market_date': session_date, 'observed_at': at.isoformat(),
            'index_change_percent': str((Decimal(value) / 220 - 1) * 100),
            'up_ratio': '0.4', 'expected_symbol_count': 1000, 'unobserved_symbol_count': 0,
            'expected_universe': {'membership_sha256': 'a' * 64},
            'intraday_context': {
                'schema_version': 'krx_market_intraday_v1', 'source': 'kis_index_intraday_bar',
                'risk_count_basis': 'observed_only',
                'market': 'KOSPI', 'index_code': '0001', 'status': 'ready',
                'session_date': session_date, 'observed_at': at.isoformat(),
                'membership_sha256': 'a' * 64, 'observations': observations,
            },
        },
    }


def inputs(*, role='signal-decider', midpoint='105', at=NOW):
    return {
        'context': market_context(at=at), 'history': packet(role=role),
        'symbol': '005930', 'market': 'KOSPI', 'snapshot_id': 'snapshot-1',
        'decision_agent_name': role, 'source_market_date': '2026-12-09',
        'bid': Decimal(midpoint) - Decimal('0.05'),
        'ask': Decimal(midpoint) + Decimal('0.05'),
        'observed_at': at, 'freshness_source': 'kis_exchange_orderbook_time',
        'field_sources': {side: {'freshness_source': 'kis_exchange_orderbook_time',
                                 'observed_at': at.isoformat()} for side in ('bid', 'ask')},
        'evaluated_at': at,
    }


def test_qualified_signal_stock_can_receive_half_weight_in_a_weak_market():
    evidence = evaluate_stock_strength(**inputs())
    assert evidence['status'] == 'qualified'
    assert Decimal(evidence['stock_allowance']) == 1
    assert blend_caution_allowance(
        base=Decimal('0.33'), market=Decimal('0.33'),
        stock=Decimal(evidence['stock_allowance']), market_weight=Decimal('0.50'),
    ) == Decimal('0.665')


def stock_observations(*, at=NOW, source='kis_exchange_orderbook_midpoint'):
    return [
        {'observed_at': (at - timedelta(minutes=10 - offset)).isoformat(),
         'midpoint': price, 'source': source}
        for offset, price in ((0, '103'), (5, '104'), (10, '105'))
    ]


def test_short_term_strength_uses_real_stock_trend_alongside_day_returns():
    evidence = evaluate_stock_strength(
        **inputs(role='short-term-decider'), stock_observations=stock_observations(),
    )
    assert evidence['status'] == 'qualified'
    assert Decimal(evidence['stock_allowance']) == 1
    assert evidence['trend_anchor']['observed_at'] == '2026-12-10T00:50:00+00:00'


def test_final_verified_book_counts_as_the_third_real_stock_observation():
    cached = stock_observations()[:2]
    before = deepcopy(cached)
    evidence = evaluate_stock_strength(**inputs(role='short-term-decider'), stock_observations=cached)
    assert evidence['status'] == 'qualified'
    assert evidence['trend_anchor']['observation_count'] == 3
    assert cached == before


def test_current_quote_does_not_double_count_a_cached_observation_at_the_same_time():
    cached = stock_observations()[::2]
    assert evaluate_stock_strength(
        **inputs(role='short-term-decider'), stock_observations=cached,
    )['status'] == 'unavailable'


def rehash(history):
    history['history_sha256'] = sha256(json.dumps(
        history['history'], sort_keys=True, separators=(',', ':'),
    ).encode()).hexdigest()


def session_inputs(*, day, source_day, at, opens='10:00', closes='15:30',
                   captured_at=None, source_closes='15:30', role='short-term-decider'):
    arguments = inputs(role=role, at=datetime.fromisoformat(f'{day}T{at}:00+09:00'))
    certificate = arguments['history']
    certificate.update(
        market_date=day, source_market_date=source_day,
        session_open_at=f'{day}T{opens}:00+09:00', session_close_at=f'{day}T{closes}:00+09:00',
        source_session_close_at=f'{source_day}T{source_closes}:00+09:00',
        collected_at=captured_at or f'{day}T09:30:00+09:00',
    )
    dates = []
    cursor = date.fromisoformat(source_day)
    while len(dates) < 21:
        if cursor.weekday() < 5 and cursor.isoformat() != '2025-12-25':
            dates.append(cursor.isoformat())
        cursor -= timedelta(days=1)
    certificate['history']['dates'] = list(reversed(dates))
    rehash(certificate)
    arguments['source_market_date'] = source_day
    return arguments


def test_january_delayed_open_accepts_real_preopen_capture_and_uses_330_minutes():
    arguments = session_inputs(day='2026-01-02', source_day='2025-12-30', at='10:30')
    result = evaluate_stock_strength(**arguments, stock_observations=stock_observations(at=arguments['observed_at'])[:2])
    assert result['status'] == 'qualified'
    assert float(result['horizon_sessions']) == pytest.approx(30 / 330)
    assert result['source_audit']['session_open_at'] == '2026-01-02T10:00:00+09:00'
    assert result['source_audit']['session_close_at'] == '2026-01-02T15:30:00+09:00'
    assert result['source_audit']['source_session_close_at'] == '2025-12-30T15:30:00+09:00'


def test_optional_index_session_bounds_preserve_legacy_default_hours():
    from app.services.krx_watch_market_context import validated_krx_intraday_context

    at = NOW + timedelta(hours=6)
    breadth = market_context(at=at)['market_breadth']
    trend = breadth['intraday_context']
    assert validated_krx_intraday_context(trend, breadth=breadth, index_value='218', checked_at=at) is None
    assert validated_krx_intraday_context(
        trend, breadth=breadth, index_value='218', checked_at=at,
        session_open_at='2026-12-10T10:00:00+09:00', session_close_at='2026-12-10T16:30:00+09:00',
    ) is not None


def test_delayed_open_waits_thirty_actual_session_minutes():
    arguments = session_inputs(day='2026-01-02', source_day='2025-12-30', at='10:29')
    result = evaluate_stock_strength(**arguments, stock_observations=stock_observations(at=arguments['observed_at']))
    assert result['reason'] == 'stock_intraday_session_warming'


def test_csat_delayed_close_uses_its_actual_session_for_pure_strength_and_recheck():
    from app.services.krx_watch_market_context import krx_stock_strength_allowance_evidence

    arguments = session_inputs(day='2026-11-19', source_day='2026-11-18', at='16:00', closes='16:30')
    result = evaluate_stock_strength(**arguments, stock_observations=stock_observations(at=arguments['observed_at'])[:2])
    assert result['status'] == 'qualified'
    assert float(result['horizon_sessions']) == pytest.approx(360 / 390)
    context = {**arguments['context'], 'krx_stock_strength_context': result}
    rechecked = krx_stock_strength_allowance_evidence(
        context=context, breadth=context['market_breadth'], evaluated_at=arguments['evaluated_at'],
        base=Decimal('0.33'), market_weight=Decimal('0.5'),
    )
    assert rechecked['status'] == 'qualified'
    assert Decimal(rechecked['combined_allowance']) == Decimal('0.665')


def test_capture_before_actual_previous_delayed_close_is_unavailable():
    arguments = session_inputs(
        day='2026-11-20', source_day='2026-11-19', at='10:00', opens='09:00',
        captured_at='2026-11-19T16:00:00+09:00', source_closes='16:30',
    )
    assert evaluate_stock_strength(**arguments, stock_observations=stock_observations(at=arguments['observed_at']))['status'] == 'unavailable'


def test_capture_at_the_actual_previous_delayed_close_is_valid():
    arguments = session_inputs(
        day='2026-11-20', source_day='2026-11-19', at='10:00', opens='09:00',
        captured_at='2026-11-19T16:30:00+09:00', source_closes='16:30',
    )
    assert evaluate_stock_strength(**arguments, stock_observations=stock_observations(at=arguments['observed_at']))['status'] == 'qualified'


@pytest.mark.parametrize('field', ['session_open_at', 'session_close_at', 'source_session_close_at'])
@pytest.mark.parametrize('value', [None, [], '2026-12-10T09:00:00'])
def test_missing_or_naive_certified_session_bounds_retain_caution(field, value):
    arguments = inputs()
    arguments['history'][field] = value
    assert evaluate_stock_strength(**arguments)['status'] == 'unavailable'


@pytest.mark.parametrize('field,value', [
    ('session_open_at', '2026-12-10T09:30:00+09:00'),
    ('session_open_at', '2026-12-09T09:00:00+09:00'),
    ('session_close_at', '2026-12-10T16:30:00+09:00'),
    ('session_close_at', '2026-12-11T15:30:00+09:00'),
    ('source_session_close_at', '2026-12-09T14:30:00+09:00'),
    ('source_session_close_at', '2026-12-08T15:30:00+09:00'),
])
def test_arbitrary_session_enlargement_or_wrong_dates_are_unavailable(field, value):
    arguments = inputs()
    arguments['history'][field] = value
    assert evaluate_stock_strength(**arguments)['status'] == 'unavailable'


def test_preopen_index_samples_do_not_promote_a_delayed_session():
    arguments = session_inputs(day='2026-01-02', source_day='2025-12-30', at='10:05', role='signal-decider')
    assert evaluate_stock_strength(**arguments)['status'] == 'unavailable'


def test_regular_session_certificate_does_not_promote_raw_afternoon_facts():
    arguments = inputs(at=NOW + timedelta(hours=6))
    assert evaluate_stock_strength(**arguments)['status'] == 'unavailable'


@pytest.mark.parametrize('field', ['session_open_at', 'session_close_at', 'source_session_close_at'])
def test_allowance_recheck_requires_the_three_certified_session_timestamps(field):
    from app.services.krx_watch_market_context import krx_stock_strength_allowance_evidence

    arguments = inputs()
    strength = evaluate_stock_strength(**arguments)
    strength['source_audit'].pop(field)
    context = {**arguments['context'], 'krx_stock_strength_context': strength}
    rechecked = krx_stock_strength_allowance_evidence(
        context=context, breadth=context['market_breadth'], evaluated_at=NOW,
        base=Decimal('0.33'), market_weight=Decimal('0.5'),
    )
    assert rechecked['status'] == 'unavailable'
    assert Decimal(rechecked['combined_allowance']) == Decimal('0.33')


def test_allowance_recheck_does_not_promote_a_fresh_quote_after_the_certified_close():
    from app.services.krx_watch_market_context import krx_stock_strength_allowance_evidence

    at = NOW + timedelta(hours=5, minutes=30)
    arguments = inputs(at=at)
    strength = evaluate_stock_strength(**arguments)
    assert strength['status'] == 'qualified'
    context = {**arguments['context'], 'krx_stock_strength_context': strength}
    result = krx_stock_strength_allowance_evidence(
        context=context, breadth=context['market_breadth'], evaluated_at=at + timedelta(seconds=1),
        base=Decimal('0.33'), market_weight=Decimal('0.5'),
    )
    assert result['status'] == 'unavailable'
    assert Decimal(result['combined_allowance']) == Decimal('0.33')


def test_empty_optional_stock_context_retains_base_caution_through_public_guard():
    from app.core.config import Settings
    from app.services.market_regime_guardrails import evaluate_market_regime_guardrail

    context = {**market_context(), 'krx_stock_strength_context': {}}
    result = evaluate_market_regime_guardrail(
        settings=Settings(runtime_mode='live', automation_enabled=True,
                          watch_buy_live_breadth_caution_downsize_allowed=True,
                          watch_buy_krx_stock_strength_enabled=True),
        context=context, market_date=NOW.date(), original_quantity=2,
        reference_price=Decimal(105), now=NOW, krx_core_watch=True,
    )
    assert result.multiplier == Decimal('0.33')
    assert result.audit['krx_stock_strength']['status'] == 'unavailable'


def test_signal_pullback_can_qualify_on_its_multiday_horizon():
    result = evaluate_stock_strength(**inputs(midpoint='99.5'))
    assert result['status'] == 'qualified'
    assert Decimal(result['stock_day_return']) < 0


def test_stock_allowance_is_continuous_and_zero_volatility_uses_the_floor():
    arguments = inputs(midpoint='103.5')
    arguments['history']['history']['stock_closes'] = ['100'] * 21
    arguments['history']['history']['index_closes'] = ['220'] * 21
    rehash(arguments['history'])
    result = evaluate_stock_strength(**arguments)
    assert result['status'] == 'qualified'
    assert float(result['stock_allowance']) == pytest.approx(0.7826237921249264)
    assert result['stock_daily_volatility'] == '0.01'
    assert result['active_daily_volatility'] == '0.01'


def test_relative_outperformance_does_not_promote_a_falling_stock():
    arguments = inputs(midpoint='95')
    arguments['context'] = market_context(value='206.8')
    result = evaluate_stock_strength(**arguments)
    assert result['status'] == 'not_qualified'
    assert Decimal(result['normalized_z']['relative']) > 0
    assert result['stock_allowance'] is None


def test_stock_day_gain_does_not_hide_a_declining_short_term_trend():
    observations = stock_observations()
    observations[0]['midpoint'], observations[1]['midpoint'] = '107', '106'
    result = evaluate_stock_strength(**inputs(role='short-term-decider'), stock_observations=observations)
    assert result['status'] == 'not_qualified'
    assert Decimal(result['stock_day_return']) > 0
    assert Decimal(result['normalized_z']['trend']) < 0


def test_high_realized_volatility_reduces_strength_despite_a_positive_return():
    arguments = inputs()
    arguments['history']['history']['stock_closes'] = ['100', '120'] * 10 + ['100']
    rehash(arguments['history'])
    result = evaluate_stock_strength(**arguments)
    assert result['status'] == 'not_qualified'
    assert Decimal(result['stock_daily_volatility']) > Decimal('0.18')
    assert Decimal(result['normalized_z']['absolute']) < Decimal('0.5')


@pytest.mark.parametrize('source', ['kis_exchange_orderbook_midpoint', 'kis_exchange_trade_price'])
def test_verified_trade_or_book_history_is_descriptive_stock_trend(source):
    result = evaluate_stock_strength(
        **inputs(role='short-term-decider'), stock_observations=stock_observations(source=source),
    )
    assert result['status'] == 'qualified'
    assert result['trend_anchor']['source'] == source


def test_short_term_uses_the_nearest_eligible_anchor_with_the_current_book():
    observations = stock_observations(at=NOW - timedelta(minutes=5))
    result = evaluate_stock_strength(**inputs(role='short-term-decider'), stock_observations=observations)
    assert result['status'] == 'qualified'
    assert result['trend_anchor']['window_seconds'] == 600


@pytest.mark.parametrize('case', [
    'missing', 'one_point', 'no_ten_minute_anchor', 'anchor_too_old', 'gap',
    'duplicate_time', 'out_of_order', 'future', 'other_session', 'unverified_source',
    'invalid_price', 'stale_tail',
])
def test_incomplete_short_term_history_retains_caution(case):
    observations = stock_observations()
    if case == 'missing':
        observations = None
    elif case == 'one_point':
        observations = observations[:1]
    elif case == 'no_ten_minute_anchor':
        observations[0]['observed_at'] = (NOW - timedelta(minutes=9)).isoformat()
    elif case == 'anchor_too_old':
        observations[0]['observed_at'] = (NOW - timedelta(minutes=16)).isoformat()
    elif case == 'gap':
        observations[1]['observed_at'] = (NOW - timedelta(minutes=4)).isoformat()
    elif case == 'duplicate_time':
        observations[1]['observed_at'] = observations[0]['observed_at']
    elif case == 'out_of_order':
        observations.reverse()
    elif case == 'future':
        observations[-1]['observed_at'] = (NOW + timedelta(seconds=1)).isoformat()
    elif case == 'other_session':
        observations[0]['observed_at'] = (NOW - timedelta(days=1)).isoformat()
    elif case == 'unverified_source':
        observations[0]['source'] = 'receipt_time'
    elif case == 'invalid_price':
        observations[0]['midpoint'] = 'NaN'
    elif case == 'stale_tail':
        observations[-1]['observed_at'] = (NOW - timedelta(minutes=6)).isoformat()
    result = evaluate_stock_strength(**inputs(role='short-term-decider'), stock_observations=observations)
    assert result['status'] == 'unavailable'
    assert result['stock_allowance'] is None


def test_short_term_opening_window_warms_without_changing_signal_horizon():
    at = NOW - timedelta(minutes=40)
    assert evaluate_stock_strength(
        **inputs(role='short-term-decider', at=at), stock_observations=stock_observations(at=at),
    )['reason'] == 'stock_intraday_session_warming'
    assert evaluate_stock_strength(**inputs(at=at))['status'] == 'qualified'


@pytest.mark.parametrize('case', [
    'missing', 'wrong_schema', 'wrong_source', 'adjusted', 'symbol', 'market', 'role',
    'snapshot', 'source_date', 'target_date', 'early_capture', 'late_capture',
    'naive_capture', 'bad_hash', 'missing_close', 'duplicate_date', 'reversed_dates',
    'weekend_date', 'late_history', 'zero', 'negative', 'nonfinite', 'boolean',
    'numeric_close', 'corporate_action', 'original_price_jump',
])
def test_invalid_certificate_cannot_promote_stock_strength(case):
    arguments = inputs()
    history = arguments['history']
    if case == 'missing':
        arguments['history'] = None
    elif case in ('wrong_schema', 'wrong_source', 'adjusted', 'symbol', 'market', 'role', 'snapshot', 'source_date', 'target_date'):
        key, value = {
            'wrong_schema': ('schema_version', 'v2'), 'wrong_source': ('source', 'unknown'),
            'adjusted': ('price_basis', 'adjusted'), 'symbol': ('symbol', '000660'),
            'market': ('market', 'KOSDAQ'), 'role': ('decision_agent_name', 'short-term-decider'),
            'snapshot': ('decision_snapshot_id', 'other'), 'source_date': ('source_market_date', '2026-12-08'),
            'target_date': ('market_date', '2026-12-11'),
        }[case]
        history[key] = value
    elif case in ('early_capture', 'late_capture', 'naive_capture'):
        history['collected_at'] = {
            'early_capture': '2026-12-09T15:29:59+09:00',
            'late_capture': '2026-12-10T09:00:00+09:00', 'naive_capture': '2026-12-10T08:00:00',
        }[case]
    elif case == 'bad_hash':
        history['history_sha256'] = '0' * 64
    elif case == 'missing_close':
        history['history']['stock_closes'].pop()
    elif case == 'duplicate_date':
        history['history']['dates'][1] = history['history']['dates'][0]
    elif case == 'reversed_dates':
        history['history']['dates'].reverse()
    elif case == 'weekend_date':
        history['history']['dates'][3] = '2026-11-15'
    elif case == 'late_history':
        history['history']['dates'][-1] = '2026-12-10'
    elif case in ('zero', 'negative', 'nonfinite', 'boolean', 'numeric_close'):
        history['history']['stock_closes'][0] = {
            'zero': '0', 'negative': '-1', 'nonfinite': 'Infinity', 'boolean': True, 'numeric_close': 80,
        }[case]
    elif case == 'corporate_action':
        history['corporate_action_ambiguous'] = True
    elif case == 'original_price_jump':
        history['history']['stock_closes'][0] = '40'
    if case != 'missing' and case != 'bad_hash':
        rehash(history)
    result = evaluate_stock_strength(**arguments)
    assert result['status'] == 'unavailable'
    assert result['stock_allowance'] is None


@pytest.mark.parametrize('case', [
    'one_sided', 'crossed', 'future_quote', 'stale_quote', 'naive_quote',
    'receipt_time', 'missing_fields', 'untrusted_bid', 'bid_timestamp', 'after_hours',
    'stale_market', 'wrong_market', 'index_skew', 'membership', 'index_source',
    'index_observation', 'other_session', 'context_unavailable',
])
def test_untrusted_current_evidence_never_promotes(case):
    arguments = inputs()
    breadth = arguments['context']['market_breadth']
    trend = breadth['intraday_context']
    if case == 'one_sided':
        arguments['ask'] = None
    elif case == 'crossed':
        arguments['ask'] = Decimal('1')
    elif case == 'future_quote':
        arguments['evaluated_at'] = NOW - timedelta(seconds=1)
    elif case == 'stale_quote':
        arguments['evaluated_at'] = NOW + timedelta(seconds=61)
    elif case == 'naive_quote':
        arguments['observed_at'] = NOW.replace(tzinfo=None)
    elif case == 'receipt_time':
        arguments['freshness_source'] = 'receipt_time'
    elif case == 'missing_fields':
        arguments['field_sources'] = None
    elif case == 'untrusted_bid':
        arguments['field_sources']['bid']['freshness_source'] = 'receipt_time'
    elif case == 'bid_timestamp':
        arguments['field_sources']['bid']['observed_at'] = (NOW - timedelta(seconds=1)).isoformat()
    elif case == 'after_hours':
        arguments = inputs(at=NOW + timedelta(hours=6))
    elif case == 'stale_market':
        arguments['context']['market_context_stale_reason'] = 'expired'
    elif case == 'wrong_market':
        breadth['market'] = 'KOSDAQ'
    elif case == 'index_skew':
        arguments['context'] = market_context(at=NOW - timedelta(seconds=61))
    elif case == 'membership':
        trend['membership_sha256'] = 'b' * 64
    elif case == 'index_source':
        trend['source'] = 'unknown'
    elif case == 'index_observation':
        trend['observations'][-1]['observed_at'] = (NOW - timedelta(seconds=1)).isoformat()
    elif case == 'other_session':
        breadth['market_date'] = '2026-12-09'
    elif case == 'context_unavailable':
        arguments['context']['market_context_status'] = 'unavailable'
    result = evaluate_stock_strength(**arguments)
    assert result['status'] == 'unavailable'
    assert result['stock_allowance'] is None


def test_current_index_day_change_must_agree_with_certified_previous_close():
    arguments = inputs()
    arguments['history']['history']['index_closes'][-1] = '230'
    rehash(arguments['history'])
    assert evaluate_stock_strength(**arguments)['status'] == 'unavailable'


@pytest.mark.parametrize('membership', [None, '', 'not-a-digest'])
def test_market_history_requires_an_actual_matching_membership_digest(membership):
    arguments = inputs()
    breadth = arguments['context']['market_breadth']
    breadth['expected_universe']['membership_sha256'] = membership
    breadth['intraday_context']['membership_sha256'] = membership
    assert evaluate_stock_strength(**arguments)['status'] == 'unavailable'


def test_daily_volatility_uses_twenty_sample_returns_instead_of_population_variance():
    arguments = inputs(midpoint='125')
    arguments['history']['history']['stock_closes'] = [
        str(Decimal('100') * Decimal('1.02') ** ((n + 1) // 2)) for n in range(21)
    ]
    arguments['history']['history']['index_closes'] = ['220'] * 21
    rehash(arguments['history'])
    result = evaluate_stock_strength(**arguments)
    assert result['status'] == 'qualified'
    assert float(result['stock_daily_volatility']) == pytest.approx(0.01025978352085154)
    assert float(result['active_daily_volatility']) == pytest.approx(0.01025978352085154)


@pytest.mark.parametrize('value', [None, [], {}, True, 'NaN', '0', '-0.1', '1.1'])
@pytest.mark.parametrize('parameter', ['minimum_z', 'volatility_floor'])
def test_invalid_optional_parameters_are_unavailable_without_interrupting_the_watch(parameter, value):
    arguments = inputs()
    arguments[parameter] = value
    result = evaluate_stock_strength(**arguments)
    assert result['status'] == 'unavailable'
    assert result['stock_allowance'] is None


@pytest.mark.parametrize('case', ['context_status', 'role', 'market', 'stock_observations', 'index_status'])
def test_malformed_optional_enums_do_not_escape_as_worker_exceptions(case):
    arguments = inputs(role='short-term-decider')
    arguments['stock_observations'] = stock_observations()
    if case == 'context_status':
        arguments['context']['market_context_status'] = {}
    elif case == 'role':
        arguments['decision_agent_name'] = []
    elif case == 'market':
        arguments['market'] = {}
    elif case == 'stock_observations':
        arguments['stock_observations'][0]['source'] = {}
    elif case == 'index_status':
        arguments['context']['market_breadth']['intraday_context']['status'] = []
    assert evaluate_stock_strength(**arguments)['status'] == 'unavailable'


@pytest.mark.parametrize('parameter', ['base', 'market', 'stock', 'market_weight'])
@pytest.mark.parametrize('value', [None, True, 'NaN', 'Infinity', '-0.01', '1.01', []])
def test_blend_rejects_invalid_allowances_and_weights(parameter, value):
    arguments = dict(base=Decimal('0.33'), market=Decimal('0.33'), stock=Decimal('1'), market_weight=Decimal('0.50'))
    arguments[parameter] = value
    with pytest.raises(ValueError):
        blend_caution_allowance(**arguments)


def test_blend_preserves_caution_floor_and_can_restore_only_the_original_allowance():
    assert blend_caution_allowance(base='0.33', market='0.33', stock='0', market_weight='0.5') == Decimal('0.33')
    assert blend_caution_allowance(base='0.33', market='1', stock='1', market_weight='0.5') == Decimal('1')


def test_optional_evaluator_does_not_mutate_its_inputs():
    arguments = inputs()
    before = deepcopy(arguments)
    assert evaluate_stock_strength(**arguments)['status'] == 'qualified'
    assert arguments == before
