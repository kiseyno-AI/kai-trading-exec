from decimal import Decimal
from datetime import timedelta

import pytest

from app.core.config import Settings
from app.core.config import load_settings
from app.services.krx_watch_market_context import with_krx_stock_relative_context
from app.services.market_regime_guardrails import evaluate_market_regime_guardrail
from test_krx_stock_strength_sizing import NOW, inputs, packet, market_context, rehash


def strength_settings(**updates):
    values = dict(
        runtime_mode='live', automation_enabled=True,
        watch_buy_live_breadth_caution_downsize_allowed=True,
        watch_buy_krx_stock_strength_enabled=True,
    )
    values.update(updates)
    return Settings(**values)


def strength_context(settings, **updates):
    arguments = inputs(**updates)
    return with_krx_stock_relative_context(
        settings=settings, context=arguments['context'], symbol=arguments['symbol'],
        exchange='KRX', bid=arguments['bid'], ask=arguments['ask'],
        observed_at=arguments['observed_at'], freshness_source=arguments['freshness_source'],
        field_sources=arguments['field_sources'], now=arguments['evaluated_at'],
        decision_snapshot_id=arguments['snapshot_id'],
        source_market_date=arguments['source_market_date'],
        strength_history=arguments['history'], decision_agent_name=arguments['decision_agent_name'],
    )


def test_guardrail_allows_a_whole_share_for_strong_stock_in_weak_market():
    settings = strength_settings()
    decision = evaluate_market_regime_guardrail(
        settings=settings, context=strength_context(settings), market_date=NOW.date(),
        original_quantity=2, original_notional=Decimal('210'),
        reference_price=Decimal('105'), now=NOW, krx_core_watch=True,
    )
    assert decision.posture == 'caution'
    assert decision.multiplier == Decimal('0.665')
    assert decision.audit['adjusted_quantity'] == 1
    assert decision.audit['krx_stock_strength']['status'] == 'qualified'


def test_current_core_policy_reaches_monitoring_with_one_share_and_full_audit(monkeypatch, tmp_path):
    import test_monitoring_order_relative_liquidity as fixture

    monkeypatch.setattr(fixture, 'NOW', NOW)
    audits = []
    results, commands, readback = fixture._monitor(
        monkeypatch, tmp_path, quantity=2, stock_history=packet(), cap_audits=audits,
        market_context=market_context(), settings_overrides={
            'market_regime_guard_enabled': True, 'market_context_enabled': True,
            'watch_buy_live_breadth_caution_downsize_allowed': True,
            'watch_buy_krx_stock_strength_enabled': True,
        },
    )
    assert [command.quantity for command in commands] == [1], results
    assert readback[0]['items'][0]['quantity_policy']['target_quantity'] == 2
    strength = audits[-1]['market_regime_guardrail']['krx_stock_strength']
    assert strength['status'] == 'qualified'
    assert Decimal(strength['combined_allowance']) == Decimal('0.665')
    assert strength['source_audit']['history_sha256'] == packet()['history_sha256']


def test_new_missing_evidence_cannot_fall_back_to_old_full_restoration():
    from test_krx_market_recovery import NOW as old_now, day_relative_context, recovery_market_context

    settings = strength_settings(watch_buy_krx_market_recovery_enabled=True)
    context = day_relative_context(settings, recovery_market_context(), at=old_now, midpoint='100')
    assert context['krx_stock_relative_context']['status'] == 'ready'
    decision = evaluate_market_regime_guardrail(
        settings=settings, context=context, market_date=old_now.date(),
        original_quantity=7, reference_price=Decimal(100),
        original_notional=Decimal(700), now=old_now, krx_core_watch=True,
    )
    assert decision.multiplier == Decimal('0.33')
    assert decision.audit['krx_stock_strength']['status'] == 'unavailable'
    assert 'krx_market_recovery' not in decision.audit


def test_direct_monitoring_arrivals_warm_shortterm_without_extra_context_reads(monkeypatch, tmp_path):
    import test_monitoring_order_relative_liquidity as fixture
    from app.services.krx_stock_observations import stock_observation_cache

    monkeypatch.setattr(fixture, 'NOW', NOW)
    stock_observation_cache.clear()
    history = packet(role='short-term-decider')
    history['history']['stock_closes'] = [str(75 + index) for index in range(21)]
    rehash(history)
    sector_loads = []
    results, commands, _ = fixture._monitor(
        monkeypatch, tmp_path, quantity=2, stock_history=history,
        decision_agent_name='short-term-decider', sector_loads=sector_loads,
        settings_overrides={
            'market_regime_guard_enabled': True, 'market_context_enabled': True,
            'watch_buy_live_breadth_caution_downsize_allowed': True,
            'watch_buy_krx_stock_strength_enabled': True,
        }, price_cycles=[
            {'seconds': seconds, 'price': price, 'ask': price,
             'bid': str(Decimal(price) - Decimal('0.1')),
             'market_context': market_context(at=NOW + timedelta(seconds=seconds))}
            for seconds, price in ((-600, '98'), (-300, '99'), (0, '100'))
        ],
    )
    assert [command.quantity for command in commands] == [1], results
    assert all(result['submitted_order_count'] == 0 for result in results[:2])
    assert sector_loads == [NOW]
    stock_observation_cache.clear()


def test_strength_env_defaults_do_not_enable_execution():
    defaults = load_settings({})
    assert defaults.watch_buy_krx_stock_strength_enabled is False
    settings = load_settings({'KAI_EXEC_WATCH_BUY_KRX_STOCK_STRENGTH_ENABLED': 'true'})
    assert settings.watch_buy_krx_stock_strength_enabled is True
    assert settings.watch_buy_krx_stock_strength_market_weight == Decimal('0.50')
    assert settings.watch_buy_krx_stock_strength_minimum_z == Decimal('0.50')
    assert settings.watch_buy_krx_stock_strength_volatility_floor == Decimal('0.01')
    assert settings.automation_enabled is False
    assert settings.watch_buy_live_breadth_caution_downsize_allowed is False


@pytest.mark.parametrize('value', ['NaN', 'Infinity', '-0.1', '1.1'])
@pytest.mark.parametrize('key', ['MARKET_WEIGHT', 'MINIMUM_Z', 'VOLATILITY_FLOOR'])
def test_invalid_strength_configuration_is_rejected_on_load(key, value):
    with pytest.raises(ValueError):
        load_settings({f'KAI_EXEC_WATCH_BUY_KRX_STOCK_STRENGTH_{key}': value})
