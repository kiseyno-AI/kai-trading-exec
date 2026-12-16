from copy import deepcopy
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import pytest

from app.core.config import Settings
from app.services.live_market_context import (
    load_live_market_regime_context,
    market_regime_context_from_market_snapshot,
    merge_live_market_regime_context,
)
from app.services.market_regime_guardrails import evaluate_market_regime_guardrail
from app.services.krx_watch_market_context import with_krx_stock_relative_context
from test_live_market_context import _ready_market


NOW = datetime(2026, 9, 10, 1, 0, tzinfo=UTC)


def stock_baseline(**overrides):
    return {
        'schema_version': 'krx_stock_relative_baseline_v1', 'source': 'core_frozen_decision_snapshot',
        'symbol': '005930', 'market': 'KOSPI', 'market_date': '2026-09-10',
        'previous_market_date': '2026-09-09', 'close': '95', 'snapshot_id': 'test-snapshot',
        'captured_at': '2026-09-09T16:00:00+09:00', **overrides,
    }


def recovery_market_snapshot(*, observed_at=NOW, unobserved=0, optional_fx_missing=False):
    anchor = NOW - timedelta(minutes=10)
    observed_count = 941 - unobserved
    samples = [
        {'observed_at': (anchor + timedelta(minutes=minutes)).isoformat(),
         'value': value, 'change_percent': change, 'up_ratio': advances / observed_count,
         'up_ratio_upper': advances / observed_count}
        for minutes, value, change, advances in (
            (0, 2700.0, 0.0, 400), (5, 2705.0, 0.2, 420), (10, 2710.0, 0.4, 442),
        ) if anchor + timedelta(minutes=minutes) <= observed_at
    ]
    row = _ready_market(
        'KOSPI', observed_at.isoformat(), index_code='0001',
        value=samples[-1]['value'], change_percent=samples[-1]['change_percent'],
        advancers=round(samples[-1]['up_ratio'] * observed_count), unchanged=50,
        decliners=observed_count - round(samples[-1]['up_ratio'] * observed_count) - 50,
    )
    if unobserved:
        row['breadth_completeness'].update({
            'status': 'bounded', 'expected_symbol_count': 941,
            'observed_symbol_count': 941 - unobserved, 'unobserved_symbol_count': unobserved,
            'coverage_ratio': round((941 - unobserved) / 941, 6),
            'risk_count_basis': 'observed_only', 'master_count_relation': 'upper_bound',
            'verification_basis': 'kis_directional_buckets_with_same_date_completed_master_upper_bound',
        })
        row['breadth_completeness']['expected_universe'].update({
            'symbol_count': 941, 'relation_to_observed_count': 'upper_bound',
        })
    row['index_leg']['observation_payload_match'] = True
    row['intraday_context'] = {
        'schema_version': 'krx_market_intraday_v1', 'source': 'kis_index_intraday_bar',
        'risk_count_basis': 'observed_only',
        'market': 'KOSPI', 'index_code': '0001', 'session_date': '2026-09-10',
        'observed_at': observed_at.isoformat(),
        'status': 'ready' if len(samples) >= 3 else 'warming',
        'membership_sha256': '0' * 64, 'observations': samples,
        'window_seconds': int((observed_at - anchor).total_seconds()),
    }
    return {
        'status': 'partial' if optional_fx_missing else 'ready', 'as_of': observed_at.isoformat(),
        'missing_fields': ['usd_krw.rate'] if optional_fx_missing else [],
        'legs': {'index': {'status': 'ready'}}, 'markets': {'kospi': row},
    }


def recovery_market_context(*, observed_at=NOW, unobserved=0, optional_fx_missing=False):
    converted = market_regime_context_from_market_snapshot(recovery_market_snapshot(
        observed_at=observed_at, unobserved=unobserved, optional_fx_missing=optional_fx_missing,
    ), fetched_at=observed_at)
    return merge_live_market_regime_context({'market': 'KOSPI'}, converted)


@pytest.mark.parametrize('status', [None, [], {}, ['ready'], {'value': 'ready'}, 7, True, 'unknown'])
@pytest.mark.parametrize('enabled', [False, True])
def test_malformed_optional_status_preserves_base_breadth_through_public_loader(monkeypatch, status, enabled):
    from app.services import live_market_context

    snapshot = recovery_market_snapshot()
    snapshot['markets']['kospi']['intraday_context']['status'] = status
    monkeypatch.setattr(live_market_context, '_fetch_market_snapshot', lambda **_kwargs: snapshot)
    settings = Settings(
        market_context_enabled=True, market_context_base_url=f'http://core.invalid/{enabled}/{status!r}',
        watch_buy_krx_market_recovery_enabled=enabled,
    )
    context = load_live_market_regime_context(settings=settings, now=NOW)
    breadth = context['market_regime_context']['markets']['KOSPI']
    assert breadth['up_count'] == 442
    assert 'intraday_context' not in breadth


@pytest.mark.parametrize('status', [[], {}])
@pytest.mark.parametrize('field', ['market_context_status', 'intraday_status', 'recheck_status'])
def test_unhashable_optional_enums_retain_caution_without_worker_error(status, field):
    settings = Settings(runtime_mode='live', automation_enabled=True,
                        watch_buy_live_breadth_caution_downsize_allowed=True,
                        watch_buy_krx_market_recovery_enabled=True)
    context = recovery_market_context()
    if field == 'market_context_status':
        context['market_context_status'] = status
    elif field == 'intraday_status':
        context['market_breadth']['intraday_context']['status'] = status
    context = day_relative_context(settings, context, at=NOW, midpoint='100')
    if field == 'recheck_status':
        context['market_context_status'] = status
    decision = evaluate_market_regime_guardrail(
        settings=settings, context=context, market_date=NOW.date(), original_quantity=7,
        original_notional=Decimal('700'), reference_price=Decimal('100'), krx_core_watch=True, now=NOW,
    )
    assert decision.multiplier == Decimal('0.33')


def day_relative_context(settings, context, *, at, midpoint):
    return with_krx_stock_relative_context(
        settings=settings, context=context, symbol='005930', exchange='KRX',
        bid=Decimal(midpoint) - Decimal('0.05'), ask=Decimal(midpoint) + Decimal('0.05'),
        observed_at=at, freshness_source='kis_exchange_orderbook_time', now=at,
        field_sources={side: {'freshness_source': 'kis_exchange_orderbook_time', 'observed_at': at.isoformat()}
                       for side in ('bid', 'ask')},
        baseline=stock_baseline(), decision_snapshot_id='test-snapshot', source_market_date='2026-09-09',
    )


def test_fully_evidenced_recovery_restores_only_existing_core_target(tmp_path):
    settings = Settings(
        database_url=f'sqlite:///{tmp_path / "recovery.db"}',
        runtime_mode='live', automation_enabled=True,
        watch_buy_live_breadth_caution_downsize_allowed=True,
        watch_buy_krx_market_recovery_enabled=True,
    )
    context = day_relative_context(settings, recovery_market_context(), at=NOW, midpoint='100')
    decision = evaluate_market_regime_guardrail(
        settings=settings, context=context, market_date=NOW.date(),
        original_quantity=7, original_notional=Decimal('700'), reference_price=Decimal('100'),
        krx_core_watch=True, now=NOW,
    )
    assert decision.posture == 'caution'
    assert decision.multiplier == Decimal('1')
    assert decision.audit['adjusted_quantity'] == 7
    assert decision.audit['krx_market_recovery']['status'] == 'restored'


@pytest.mark.parametrize('case', [
    'flag_off', 'outside_core_watch', 'warmup', 'negative_index', 'index_declining',
    'breadth_flat', 'stock_declining', 'stock_lags_index', 'untrusted_quote',
    'required_evidence_partial', 'quote_index_skew', 'future_quote', 'wrong_market',
    'stale_at_final_check', 'one_sided_orderbook', 'untrusted_bid', 'baseline_snapshot_mismatch',
    'baseline_missing', 'baseline_other_symbol', 'baseline_other_market', 'baseline_other_session',
    'baseline_wrong_source_date', 'baseline_unknown_source', 'baseline_zero_close',
    'baseline_captured_before_close', 'baseline_captured_after_open',
    'missing_field_sources',
])
def test_incomplete_or_deteriorating_evidence_retains_caution_fraction(tmp_path, case):
    settings = Settings(
        database_url=f'sqlite:///{tmp_path / "negative.db"}',
        runtime_mode='live', automation_enabled=True,
        watch_buy_live_breadth_caution_downsize_allowed=True,
        watch_buy_krx_market_recovery_enabled=True,
    )
    context = recovery_market_context()
    baseline = stock_baseline()
    trend = context['market_breadth']['intraday_context']
    if case == 'flag_off':
        settings = settings.model_copy(update={'watch_buy_krx_market_recovery_enabled': False})
    elif case == 'warmup':
        trend['status'] = 'warming'
    elif case == 'negative_index':
        trend['observations'][-1]['change_percent'] = -0.1
    elif case == 'index_declining':
        trend['observations'][-1]['value'] = 2690.0
    elif case == 'breadth_flat':
        trend['observations'][0]['up_ratio'] = trend['observations'][0]['up_ratio_upper'] = trend['observations'][-1]['up_ratio']
    elif case == 'baseline_snapshot_mismatch':
        baseline['snapshot_id'] = 'other-snapshot'
    elif case == 'baseline_missing':
        baseline = None
    elif case == 'baseline_other_symbol':
        baseline['symbol'] = '000660'
    elif case == 'baseline_other_market':
        baseline['market'] = 'KOSDAQ'
    elif case == 'baseline_other_session':
        baseline['market_date'] = '2026-09-11'
    elif case == 'baseline_wrong_source_date':
        baseline['previous_market_date'] = '2026-09-08'
    elif case == 'baseline_unknown_source':
        baseline['source'] = 'unverified'
    elif case == 'baseline_zero_close':
        baseline['close'] = '0'
    elif case == 'baseline_captured_before_close':
        baseline['captured_at'] = '2026-09-09T15:00:00+09:00'
    elif case == 'baseline_captured_after_open':
        baseline['captured_at'] = '2026-09-10T09:00:01+09:00'
    elif case == 'required_evidence_partial':
        context['market_context_status'] = 'partial'
        context['market_context_stale_reason'] = 'required_index_leg_incomplete'
    midpoint = '94' if case == 'stock_declining' else '95.1' if case == 'stock_lags_index' else '100'
    stock_context = with_krx_stock_relative_context(
        settings=settings, context=context, symbol='005930',
        exchange='KOSDAQ' if case == 'wrong_market' else 'KRX',
        bid=None if case == 'one_sided_orderbook' else Decimal(midpoint) - Decimal('0.05'),
        ask=Decimal(midpoint) + Decimal('0.05'),
        observed_at=NOW + timedelta(seconds=1) if case == 'future_quote'
        else NOW - timedelta(seconds=61) if case == 'quote_index_skew' else NOW,
        freshness_source='transport_received_at_untrusted' if case == 'untrusted_quote'
        else 'kis_exchange_orderbook_time', now=NOW,
        field_sources={} if case == 'untrusted_bid' else None if case == 'missing_field_sources' else {
            side: {'freshness_source': 'kis_exchange_orderbook_time', 'observed_at': NOW.isoformat()}
            for side in ('bid', 'ask')
        },
        baseline=baseline, decision_snapshot_id='test-snapshot', source_market_date='2026-09-09',
    )
    evaluated_at = NOW + timedelta(seconds=61) if case == 'stale_at_final_check' else NOW
    decision = evaluate_market_regime_guardrail(
        settings=settings, context=stock_context, market_date=NOW.date(),
        original_quantity=7, original_notional=Decimal('700'), reference_price=Decimal('100'),
        krx_core_watch=case != 'outside_core_watch', now=evaluated_at,
    )
    assert decision.multiplier == Decimal('0.33')
    assert decision.audit['adjusted_quantity'] == 2


@pytest.mark.parametrize('case', ['duplicate', 'out_of_order', 'prior_session', 'future', 'other_market',
                                 'other_index', 'membership_changed', 'missing_value', 'nonfinite',
                                 'old_basis', 'missing_basis', 'inferred_advancers'])
def test_snapshot_adapter_omits_invalid_recovery_history_without_losing_breadth(case):
    from app.services.krx_watch_market_context import validated_krx_intraday_context

    context = recovery_market_context()
    breadth = context['market_breadth']
    trend = deepcopy(breadth['intraday_context'])
    breadth = {**breadth, 'expected_universe': {'membership_sha256': '0' * 64},
               'up_ratio': str(Decimal(442) / 941)}
    assert validated_krx_intraday_context(trend, breadth=breadth, index_value=2710.0, checked_at=NOW) is not None
    if case == 'duplicate':
        trend['observations'][1]['observed_at'] = trend['observations'][0]['observed_at']
    elif case == 'out_of_order':
        trend['observations'][0], trend['observations'][1] = trend['observations'][1], trend['observations'][0]
    elif case in {'prior_session', 'future'}:
        trend['observations'][0]['observed_at'] = (
            NOW - timedelta(days=1) if case == 'prior_session' else NOW + timedelta(seconds=1)
        ).isoformat()
    elif case == 'other_market':
        trend['market'] = 'KOSDAQ'
    elif case == 'other_index':
        trend['index_code'] = '1001'
    elif case == 'old_basis':
        trend['risk_count_basis'] = 'unobserved_as_decliners'
    elif case == 'missing_basis':
        trend.pop('risk_count_basis')
    elif case == 'inferred_advancers':
        trend['observations'][0]['up_ratio_upper'] += 0.03
    elif case == 'membership_changed':
        trend['membership_sha256'] = 'a' * 64
    elif case == 'missing_value':
        trend['observations'][0].pop('value')
    else:
        trend['observations'][0]['value'] = float('nan')
    assert validated_krx_intraday_context(trend, breadth=breadth, index_value=2710.0, checked_at=NOW) is None
    assert breadth['up_count'] == 442


@pytest.mark.parametrize('guard', ['risk_off', 'sector_reject', 'sector_downsize'])
def test_recovery_does_not_relax_risk_off_or_sector_rejection(tmp_path, guard):
    settings = Settings(
        database_url=f'sqlite:///{tmp_path / "riskoff.db"}',
        runtime_mode='live', automation_enabled=True,
        watch_buy_live_breadth_caution_downsize_allowed=True,
        watch_buy_krx_market_recovery_enabled=True,
    )
    context = day_relative_context(settings, recovery_market_context(), at=NOW, midpoint='100')
    if guard == 'risk_off':
        context['market_breadth']['up_ratio'] = '0.20'
    else:
        settings = settings.model_copy(update={
            'market_regime_sector_weak_behavior': 'reject' if guard == 'sector_reject' else 'downsize',
            'market_regime_sector_weak_multiplier': Decimal('0.5'),
        })
        context['sector_context'] = {
            'symbol': '005930', 'market': 'KOSPI', 'market_date': NOW.date().isoformat(),
            'source': 'kai-trading-core:/market/live-sector-projection',
            'observed_at': NOW.isoformat(), 'sector_name': 'test', 'relative_state': 'weak',
        }
    decision = evaluate_market_regime_guardrail(
        settings=settings, context=context, market_date=NOW.date(), original_quantity=7,
        original_notional=Decimal('700'), reference_price=Decimal('100'), krx_core_watch=True, now=NOW,
    )
    if guard == 'risk_off':
        assert decision.posture == 'risk_off'
        assert decision.multiplier < 1
        assert 'krx_market_recovery' not in decision.audit
    elif guard == 'sector_reject':
        assert decision.rejected
    else:
        assert decision.multiplier == Decimal('0.5')


@pytest.mark.parametrize('unobserved', [25, 35])
def test_bounded_recovery_compares_only_observed_breadth(tmp_path, unobserved):
    settings = Settings(
        database_url=f'sqlite:///{tmp_path / "bounds.db"}',
        runtime_mode='live', automation_enabled=True,
        watch_buy_live_breadth_caution_downsize_allowed=True,
        watch_buy_krx_market_recovery_enabled=True,
    )
    context = day_relative_context(settings, recovery_market_context(unobserved=unobserved, optional_fx_missing=True),
                             at=NOW, midpoint='100')
    decision = evaluate_market_regime_guardrail(
        settings=settings, context=context, market_date=NOW.date(), original_quantity=7,
        original_notional=Decimal('700'), reference_price=Decimal('100'), krx_core_watch=True, now=NOW,
    )
    assert decision.posture == 'caution'
    assert decision.multiplier == Decimal('1')
    assert decision.audit['krx_market_recovery']['status'] == 'restored'


def test_recovery_flag_defaults_off_and_does_not_enable_automation():
    from app.core.config import load_settings

    assert load_settings({}).watch_buy_krx_market_recovery_enabled is False
    enabled = load_settings({'KAI_EXEC_WATCH_BUY_KRX_MARKET_RECOVERY_ENABLED': 'true'})
    assert enabled.watch_buy_krx_market_recovery_enabled is True
    assert enabled.watch_buy_live_breadth_caution_downsize_allowed is False
    assert enabled.automation_enabled is False


def test_scoped_monitoring_api_can_restore_current_core_target(monkeypatch, tmp_path):
    from test_monitoring_order_relative_liquidity import _monitor

    results, orders, readback = _monitor(
        monkeypatch, tmp_path, quantity=7,
        settings_overrides={
            'market_regime_guard_enabled': True, 'market_context_enabled': True,
            'watch_buy_live_breadth_caution_downsize_allowed': True,
            'watch_buy_krx_market_recovery_enabled': True,
        }, market_context=recovery_market_context(), stock_baseline=stock_baseline(),
    )
    assert [order.quantity for order in orders] == [7], results
    item = readback[0]['items'][0]
    assert item['quantity_policy']['target_quantity'] == 7
    audit = next(event['market_regime_guardrail'] for event in item['risk_context']['monitoring_events']
                 if event['event'] == 'watch_buy_core_market_regime_capped')
    assert audit['krx_market_recovery']['status'] == 'restored'


@pytest.mark.parametrize('role', ['signal-decider', 'short-term-decider'])
def test_first_pullback_touch_uses_core_history_without_pretrigger_http(monkeypatch, tmp_path, role):
    from test_monitoring_order_relative_liquidity import _monitor

    fetches = []
    sector_loads = []
    results, orders, readback = _monitor(
        monkeypatch, tmp_path, quantity=7, stock_baseline=stock_baseline(),
        settings_overrides={
            'market_regime_guard_enabled': True, 'market_context_enabled': True,
            'watch_buy_live_breadth_caution_downsize_allowed': True,
            'watch_buy_krx_market_recovery_enabled': True,
            'market_context_base_url': f'http://core.invalid/{tmp_path.name}',
        }, decision_agent_name=role, sector_loads=sector_loads,
        market_snapshot=recovery_market_snapshot(), core_fetches=fetches,
        price_cycles=[
            {'seconds': seconds, 'price': price, 'bid': bid, 'ask': price,
             'market_context': recovery_market_context(observed_at=NOW + timedelta(seconds=min(seconds, 0)))}
            for seconds, price, bid in ((-600, '103', '102.9'), (-300, '102', '101.9'),
                                        (0, '101', '100.9'), (5, '100', '99.9'))
        ],
    )
    assert [order.quantity for order in orders] == [7], results
    assert fetches == [1]
    assert all(result['submitted_order_count'] == 0 for result in results[:3])
    assert sector_loads == [NOW + timedelta(seconds=5)]
    assert readback[0]['items'][0]['quantity_policy']['target_quantity'] == 7


def test_core_outage_causes_no_http_for_many_untouched_watches_or_delays_protective_sell(monkeypatch, tmp_path):
    from test_monitoring_order_relative_liquidity import _monitor

    fetches = []
    results, orders, _readback = _monitor(
        monkeypatch, tmp_path, quantity=7, watch_symbols=[f'{number:06d}' for number in range(1, 13)],
        protective_sell=True, market_snapshot=TimeoutError('Core unavailable'), core_fetches=fetches,
        price_overrides={'price': '101', 'ask': '101', 'bid': '100.9'},
        settings_overrides={
            'market_regime_guard_enabled': True, 'market_context_enabled': True,
            'watch_buy_live_breadth_caution_downsize_allowed': True,
            'watch_buy_krx_market_recovery_enabled': True,
            'market_context_base_url': f'http://core.invalid/{tmp_path.name}',
        },
    )
    assert fetches == []
    assert results[0]['evaluated_item_count'] >= 13
    assert len(orders) == 1 and orders[0].side == 'sell', results


@pytest.mark.parametrize('book', ['caution', 'normalized_rest_book'])
def test_restored_caution_target_reaches_stub_broker(monkeypatch, tmp_path, book):
    from test_market_caution_broker_execution import _evaluate_caution_watch

    result, adapter, item = _evaluate_caution_watch(monkeypatch, tmp_path, recovery=True, final_evidence=book)
    assert [order.quantity for order in adapter.order_calls] == [7], result
    assert item['quantity_policy']['target_quantity'] == 7


@pytest.mark.parametrize('final_evidence', [
    'market_recovery_lost', 'second_market_recovery_lost', 'stock_day_strength_lost', 'risk_off',
    'book_provenance_missing', 'book_bid_mismatch', 'book_wrong_endpoint',
    'book_unknown_bid_field', 'second_book_provenance_lost',
])
def test_final_broker_recomputes_restoration_and_blocks_lost_evidence(monkeypatch, tmp_path, final_evidence):
    from test_market_caution_broker_execution import _evaluate_caution_watch

    result, adapter, item = _evaluate_caution_watch(
        monkeypatch, tmp_path, recovery=True, final_evidence=final_evidence,
    )
    assert adapter.order_calls == [], result
    assert result['items'][0]['block_reason'] == 'market_regime_final_boundary_changed'
    assert item['quantity_policy']['target_quantity'] == 7
