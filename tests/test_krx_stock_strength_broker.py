"""Exercise optional strength sizing through monitoring and both broker fences."""
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal

import pytest

from app.services.krx_stock_observations import stock_observation_cache
from app.services import broker_orders
from app.models.runtime import BrokerOrder
from test_krx_stock_strength_sizing import NOW, market_context, packet, rehash
from test_market_caution_broker_execution import _evaluate_caution_watch


def history(*, role='signal-decider'):
    result = packet(role=role)
    result['history']['stock_closes'] = [str(75 + day) for day in range(21)]
    rehash(result)
    return result


def weak_market():
    breadth = market_context()['market_breadth']
    breadth.update(up_count=400, down_count=550, flat_count=50,
                   market_symbol_count=1000, advance_decline_ratio='0.727273')
    return {
        'market_context_status': 'ready', 'market_context_as_of': NOW.isoformat(),
        'market_context_fetched_at': NOW.isoformat(),
        'market_regime_context': {
            'source': 'kai-trading-core:/market/snapshot', 'markets': {'KOSPI': breadth},
        },
    }


def evaluate(monkeypatch, tmp_path, **updates):
    options = dict(
        strength_enabled=True, strength_history=history(), at=NOW,
        market_context=weak_market(),
    )
    options.update(updates)
    return _evaluate_caution_watch(monkeypatch, tmp_path, **options)


@pytest.fixture(autouse=True)
def fresh_observations():
    stock_observation_cache.clear()
    yield
    stock_observation_cache.clear()


def warm_stock_observations(role):
    if role == 'short-term-decider':
        for minutes, midpoint in ((10, '97'), (5, '98'), (0, '99.95')):
            at = NOW - timedelta(minutes=minutes)
            stock_observation_cache.observe(
                symbol='005930', market_date=NOW.date(), midpoint=midpoint,
                observed_at=at, received_at=at, source='kis_exchange_orderbook_midpoint',
            )


@pytest.mark.parametrize('role', ['signal-decider', 'short-term-decider'])
def test_stock_half_weight_reaches_broker_once_without_double_reduction(monkeypatch, tmp_path, role):
    warm_stock_observations(role)
    result, adapter, item = evaluate(
        monkeypatch, tmp_path, strength_history=history(role=role), decision_agent_name=role,
    )
    assert [order.quantity for order in adapter.order_calls] == [4], result['items']
    assert result['submitted_order_count'] == 1
    assert item['quantity_policy']['target_quantity'] == 7
    audit = next(event['market_regime_guardrail'] for event in item['risk_context']['monitoring_events']
                 if event['event'] == 'watch_buy_core_market_regime_capped')
    assert audit['original_quantity'] == 7
    assert audit['adjusted_quantity'] == 4
    assert Decimal(audit['multiplier']) == Decimal('0.665')
    assert audit['krx_stock_strength']['source_audit']['decision_agent_name'] == role


@pytest.mark.parametrize(('updates', 'expected_quantity'), [
    ({'strength_history': None}, 2),
    ({'strength_enabled': False}, 2),
    ({'decision_agent_name': 'short-term-decider'}, 2),
    ({'quantity': 2}, 1),
    ({'quantity': 1}, 0),
    ({'caution_max_notional': 100}, 1),
])
def test_optional_promotion_preserves_role_identity_whole_shares_and_notional_cap(
    monkeypatch, tmp_path, updates, expected_quantity,
):
    result, adapter, _item = evaluate(monkeypatch, tmp_path, **updates)
    assert [order.quantity for order in adapter.order_calls] == ([expected_quantity] if expected_quantity else []), result['items']
    assert result['submitted_order_count'] == bool(expected_quantity)


@pytest.mark.parametrize(('stage', 'lost'), [
    (1, 'index'), (2, 'index'),
    (1, 'book'), (2, 'book'),
])
def test_both_final_broker_fences_recompute_latest_stock_and_market_evidence(
    monkeypatch, tmp_path, stage, lost,
):
    reads = []

    def change(*, app, read_number, books, context):
        reads.append(read_number)
        if read_number < stage:
            return
        if lost == 'index':
            context['market_regime_context']['markets']['KOSPI']['intraday_context']['observations'][-1]['value'] = '219'
        elif lost == 'book':
            books[-1].payload.pop('field_sources', None)

    result, adapter, item = evaluate(monkeypatch, tmp_path, final_market_hook=change)
    assert adapter.order_calls == [], result['items']
    assert result['items'][0]['block_reason'] == 'market_regime_final_boundary_changed'
    assert max(reads) >= stage
    assert item['quantity_policy']['target_quantity'] == 7


def test_new_broker_book_can_revoke_the_monitoring_stock_promotion(monkeypatch, tmp_path):
    result, adapter, item = evaluate(
        monkeypatch, tmp_path, strength_history=packet(), final_evidence='stock_strength_lost',
    )
    assert adapter.order_calls == [], result['items']
    assert result['items'][0]['block_reason'] == 'market_regime_final_boundary_changed'
    assert item['quantity_policy']['target_quantity'] == 7


@pytest.mark.parametrize('stage', [1, 2])
@pytest.mark.parametrize('change', ['history_missing', 'quantity_reduced', 'new_commitment'])
def test_final_caution_capacity_uses_current_policy_and_all_other_commitments(
    monkeypatch, tmp_path, stage, change,
):
    original = broker_orders._evaluate_final_market_regime_boundary
    boundaries = []

    def boundary(**kwargs):
        boundaries.append(1)
        if len(boundaries) == stage:
            item, db = kwargs['plan_item'], kwargs['db']
            if change == 'new_commitment':
                # Another broker-confirmed reservation consumes the same
                # cumulative allowance, but this command never counts itself.
                db.add(BrokerOrder(
                    execution_plan_item_id=item.id, broker_name='kis', mode='live',
                    idempotency_key='other-boundary-reservation', broker_order_id='other-broker-id',
                    symbol=item.symbol, side='buy', status='submitted', quantity=1,
                ))
            else:
                policy = deepcopy(item.quantity_policy)
                if change == 'history_missing':
                    policy['sizing_inputs'].pop('krx_stock_strength')
                else:
                    policy.update(target_quantity=3, revision=2)
                item.quantity_policy = policy
            db.flush()
        return original(**kwargs)

    monkeypatch.setattr(broker_orders, '_evaluate_final_market_regime_boundary', boundary)
    result, adapter, _item = evaluate(monkeypatch, tmp_path)
    assert adapter.order_calls == [], result['items']
    assert result['items'][0]['block_reason'] == 'market_regime_final_boundary_changed'
    assert len(boundaries) == stage


@pytest.mark.parametrize(('up_count', 'down_count', 'expected_quantity'), [
    (650, 300, 7), (200, 750, 0),
])
def test_stock_promotion_preserves_normal_and_risk_off_behavior(
    monkeypatch, tmp_path, up_count, down_count, expected_quantity,
):
    market = weak_market()
    market['market_regime_context']['markets']['KOSPI'].update(
        up_count=up_count, down_count=down_count, up_ratio=str(Decimal(up_count) / 1000),
        advance_decline_ratio=str(Decimal(up_count) / down_count),
    )
    result, adapter, _item = evaluate(monkeypatch, tmp_path, market_context=market)
    assert [order.quantity for order in adapter.order_calls] == ([expected_quantity] if expected_quantity else []), result['items']


def one_share_inputs(**updates):
    # 6 KRW for this watch is already part of the 10 KRW batch reservation.
    return {
        'schema_version': 'core_quantity_sizing_v2', 'account_submission_uncertain': False,
        'portfolio_risk_commitments_known': True, 'portfolio_committed_risk_over_budget': False,
        'reasons': [], 'risk_budget_krw': '10', 'risk_distance': '5.5', 'round_trip_cost_bps': '50',
        'portfolio_risk_budget_krw': '15', 'portfolio_held_risk_krw': '3',
        'portfolio_outside_commitment_risk_krw': '1', 'portfolio_local_commitment_risk_krw': '0',
        'pending_portfolio_risk_krw': '1', 'pending_risk_over_budget_krw': '0',
        'portfolio_risk_headroom_krw': '10', 'allocation_portfolio_risk_headroom_krw': '10',
        'portfolio_risk_per_additional_share_krw': '6', 'additional_portfolio_risk_krw': '6',
        'portfolio_additional_risk_committed_krw': '10', 'portfolio_target_risk_committed_krw': '11',
        'cash_cost_per_additional_share_krw': '100.5', 'additional_cash_committed_krw': '100.5',
        'portfolio_additional_cash_committed_krw': '200', 'allocation_cash_krw': '200',
        **updates,
    }


@pytest.mark.parametrize('role', ['signal-decider', 'short-term-decider'])
def test_one_share_with_qualified_stock_and_reserved_risk_reaches_broker(monkeypatch, tmp_path, role):
    warm_stock_observations(role)
    result, adapter, item = evaluate(
        monkeypatch, tmp_path, quantity=1, core_managed=True, one_share_enabled=True,
        strength_history=history(role=role), decision_agent_name=role,
        one_share_inputs=one_share_inputs(),
    )
    assert [order.quantity for order in adapter.order_calls] == [1], result['items']
    assert item['quantity_policy']['target_quantity'] == 1
    audit = next(event['market_regime_guardrail'] for event in item['risk_context']['monitoring_events']
                 if event['event'] == 'watch_buy_core_market_regime_capped')
    assert audit['adjusted_quantity'] == 1
    assert Decimal(audit['adjusted_notional_krw']) == 100
    assert audit['krx_one_share']['status'] == 'allowed'
    assert Decimal(audit['krx_one_share']['remaining_risk_krw']) == 6


@pytest.mark.parametrize('change', [
    {'allocation_portfolio_risk_headroom_krw': '9.99'},
    {'portfolio_local_commitment_risk_krw': '0.01'},
    {'portfolio_risk_headroom_krw': None},
    {'portfolio_risk_per_additional_share_krw': 'NaN'},
    {'round_trip_cost_bps': '0'},
    {'pending_risk_over_budget_krw': '0.01'},
    {'portfolio_risk_commitments_known': False},
    {'account_submission_uncertain': True},
    {'balance_fallback_increase_blocked': True},
    {'additional_portfolio_risk_krw': '7'},
    {'portfolio_additional_cash_committed_krw': '201'},
    {'risk_budget_krw': '5.9'},
    {'risk_distance': '4', 'portfolio_risk_per_additional_share_krw': '4.5',
     'additional_portfolio_risk_krw': '4.5'},
])
def test_one_share_needs_proven_capacity_and_stop_coverage(monkeypatch, tmp_path, change):
    result, adapter, item = evaluate(
        monkeypatch, tmp_path, quantity=1, core_managed=True, one_share_enabled=True,
        one_share_inputs=one_share_inputs(**change),
    )
    assert not adapter.order_calls
    assert result['items'][0]['block_reason'] == 'market_regime_min_lot_rejected'
    audit = next(event['market_regime_guardrail'] for event in item['risk_context']['monitoring_events']
                 if event['event'] == 'watch_buy_core_market_regime_capped')
    assert audit['krx_one_share']['status'] == 'blocked'


@pytest.mark.parametrize('change', [
    {'one_share_enabled': False}, {'core_managed': False}, {'strength_enabled': False},
    {'caution_max_notional': 99}, {'market_weight': '0.8'}, {'filled': 1}, {'open_quantity': 1},
    {'final_evidence': 'sector_weak'}, {'final_evidence': 'sector_stale'},
    {'final_evidence': 'sector_missing'}, {'final_evidence': 'market_missing'},
    {'final_evidence': 'market_stale'}, {'final_evidence': 'risk_off'},
    {'final_evidence': 'book_provenance_missing'},
    {'final_evidence': 'second_book_provenance_lost'},
])
def test_one_share_preserves_scope_and_final_checks(monkeypatch, tmp_path, change):
    options = dict(quantity=1, core_managed=True, one_share_enabled=True,
                   one_share_inputs=one_share_inputs())
    result, adapter, _ = evaluate(monkeypatch, tmp_path, **{**options, **change})
    assert not adapter.order_calls, result['items']


@pytest.mark.parametrize('stage', [1, 2])
@pytest.mark.parametrize('change', ['capacity', 'stock', 'commitment', 'cash', 'missing_adapter'])
def test_one_share_rechecks_each_broker_boundary(monkeypatch, tmp_path, stage, change):
    original = broker_orders._evaluate_final_market_regime_boundary
    boundaries = []

    def boundary(**kwargs):
        boundaries.append(1)
        if len(boundaries) == stage:
            item, db = kwargs['plan_item'], kwargs['db']
            if change == 'missing_adapter':
                kwargs['adapter'] = None
            elif change == 'cash':
                # Principal exactly fits, but the 50bp reserve would exceed net cash.
                monkeypatch.setattr(broker_orders, '_scoped_open_buy_reservation', lambda **_kw: (
                    broker_orders.OpenBuyReservationResolution(Decimal('0'), Decimal('9999900'), 0, 0), None,
                ))
            elif change == 'commitment':
                db.add(BrokerOrder(
                    execution_plan_item_id=item.id, broker_name='kis', mode='live',
                    idempotency_key='another-reservation', broker_order_id='another-broker-id',
                    symbol=item.symbol, side='buy', status='submitted', quantity=1,
                ))
            else:
                policy = deepcopy(item.quantity_policy)
                if change == 'capacity':
                    policy['sizing_inputs']['portfolio_risk_headroom_krw'] = '9.99'
                else:
                    policy['sizing_inputs'].pop('krx_stock_strength')
                item.quantity_policy = policy
            db.flush()
        return original(**kwargs)

    monkeypatch.setattr(broker_orders, '_evaluate_final_market_regime_boundary', boundary)
    result, adapter, _ = evaluate(
        monkeypatch, tmp_path, quantity=1, core_managed=True, one_share_enabled=True,
        one_share_inputs=one_share_inputs(),
    )
    assert not adapter.order_calls, result['items']
    assert result['items'][0]['block_reason'] == 'market_regime_final_boundary_changed'
    assert len(boundaries) == stage
