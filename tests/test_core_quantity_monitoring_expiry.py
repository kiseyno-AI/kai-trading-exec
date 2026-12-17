from datetime import UTC, datetime, timedelta
from decimal import Decimal

from fastapi.testclient import TestClient
import pytest

from app.api.schemas.execution import MonitoringEvaluationRequest, MonitoringPriceRequest
from app.models.runtime import BrokerOrder, ExecutionPlan, ExecutionPlanItem
from app.services import autonomous_runtime, core_quantity, monitoring, runtime
from app.services.autonomous_runtime import AutonomousRuntimeCoordinator
from app.services.position_identity import build_position_identity, execution_scope_payload
from test_core_handoff_v4 import _refresh_material_fingerprint
from test_core_quantity import core_plan
from test_runtime_monitored_membership import (
    _app, _held_position, _monitored_item, _monitored_sell_item, _settings,
)


NOW = datetime(2026, 12, 10, 1, tzinfo=UTC)


@pytest.fixture
def watches(tmp_path, monkeypatch):
    class FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW.astimezone(tz) if tz else NOW.replace(tzinfo=None)

    monkeypatch.setattr(runtime, 'datetime', FixedDatetime)
    monkeypatch.setattr(autonomous_runtime, 'datetime', FixedDatetime)
    monkeypatch.setattr(core_quantity, 'utc_now', lambda: NOW)
    settings = _settings(database_url=f"sqlite:///{tmp_path / 'watches.db'}")
    app, engine, sessions = _app(settings)
    definitions = {
        '111111': (NOW - timedelta(days=1), 10),
        '222222': (NOW, 10),
        '333333': (NOW + timedelta(hours=1), 10),
        '444444': (NOW + timedelta(hours=2), 10),
        '555555': (NOW + timedelta(hours=1), 0),
        '666666': ('invalid', 10),
        '777777': ('2026-12-09T06:30:00', 10),
        '888888': (None, 10),
        '999999': (NOW - timedelta(days=1), 10),
    }
    with sessions() as db:
        plan = ExecutionPlan(
            external_plan_id='quantity-expiry', source='test', mode='live',
            status='accepted', market_date=NOW.date(),
        )
        for index, (symbol, (expiry, target)) in enumerate(definitions.items()):
            item = _monitored_item(settings, symbol=symbol)
            item.id = f'buy-{symbol}'
            item.plan_item_index = index
            item.trigger_price = Decimal('100')
            item.quantity_policy = {
                **item.quantity_policy, 'type': 'core_sized', 'target_quantity': target,
                'revision': 1,
                'calculated_at': (NOW + timedelta(minutes=30) if symbol == '444444'
                                  else NOW - timedelta(hours=1)).isoformat(),
                'valid_until': expiry.isoformat() if isinstance(expiry, datetime) else expiry,
            }
            if symbol == '999999':
                item.status = 'agent_rejected'
                item.risk_context = {
                    **item.risk_context, 'last_trigger_time_exec_agent_interaction': {},
                }
            plan.items.append(item)
        legacy = _monitored_item(settings, symbol='000001')
        legacy.id = 'legacy-buy'
        legacy.plan_item_index = len(definitions)
        legacy.quantity_policy = {**legacy.quantity_policy, 'valid_until': '2026-12-09T06:30:00Z'}
        plan.items.append(legacy)
        protective = _monitored_sell_item(settings, symbol='111111')
        protective.id = 'protective-sell'
        protective.plan_item_index = len(definitions) + 1
        protective.trigger_price = Decimal('90')
        plan.items.append(protective)
        db.add_all([plan, _held_position(settings, symbol='111111')])
        db.commit()
    coordinator = AutonomousRuntimeCoordinator(
        settings=settings, session_factory=sessions,
        broker_adapter_factory=lambda settings: None,
    )
    yield settings, app, sessions, coordinator
    engine.dispose()


@pytest.mark.parametrize('path', [
    'membership', 'selection', 'durable', 'sqlite_symbols', 'sqlite_snapshot', 'orm_snapshot',
])
def test_expired_and_zero_core_buys_leave_quote_monitoring(watches, path):
    settings, app, sessions, coordinator = watches
    symbols = ['000001', *[f'{n}' * 6 for n in range(1, 10)]]
    expected = {'000001', '111111', '333333', '444444', '666666', '777777', '888888'}
    excluded_ids = {'buy-111111', 'buy-222222', 'buy-555555', 'buy-999999'}
    with sessions() as db:
        if path == 'membership':
            response = TestClient(app).get('/runtime/monitored-symbol-membership')
            assert response.status_code == 200
            assert response.json()['membership_complete'] is True
            assert set(response.json()['symbols']) == expected
            return
        if path == 'selection':
            actual = monitoring.list_autonomous_monitoring_symbols(
                settings=settings, db=db, effective_at=NOW, desired_symbol_priority=[],
            )
            assert set(actual) == expected
            return
        if path == 'sqlite_symbols':
            assert set(coordinator._load_local_desired_monitoring_symbols_from_sqlite()) == expected
            return
        if path == 'durable':
            items = monitoring._load_monitored_items(
                settings=settings, db=db, symbols=symbols, effective_at=NOW,
            )
        elif path == 'sqlite_snapshot':
            snapshot = coordinator._load_monitoring_runtime_snapshot_for_symbols_from_sqlite(
                loaded_at=NOW, symbols=symbols,
            )
            assert snapshot is not None
            items = snapshot.items
        else:
            snapshot = coordinator._load_monitoring_runtime_snapshot_for_symbols_with_session(
                db=db, loaded_at=NOW, symbols=symbols,
            )
            items = snapshot.items
        actual_ids = {item.id for item in items}
        assert not excluded_ids & actual_ids
        assert 'protective-sell' in actual_ids
        assert {'buy-333333', 'buy-444444', 'buy-666666',
                'buy-777777', 'buy-888888', 'legacy-buy'} <= actual_ids


@pytest.mark.parametrize('loader', ['sqlite', 'orm'])
def test_monitoring_expiry_uses_snapshot_clock(watches, loader):
    _, _, sessions, coordinator = watches
    historical_now = NOW - timedelta(seconds=1)
    with sessions() as db:
        if loader == 'sqlite':
            snapshot = coordinator._load_monitoring_runtime_snapshot_for_symbols_from_sqlite(
                loaded_at=historical_now, symbols=['222222'],
            )
        else:
            snapshot = coordinator._load_monitoring_runtime_snapshot_for_symbols_with_session(
                db=db, loaded_at=historical_now, symbols=['222222'],
            )
    assert snapshot is not None
    assert [item.id for item in snapshot.items] == ['buy-222222']


def test_foreign_zero_allocation_cannot_supersede_a_local_watch(watches):
    settings, _, sessions, _ = watches
    other = settings.model_copy(update={'kis_account_number': '87654321'})
    with sessions() as db:
        current = db.get(ExecutionPlanItem, 'buy-333333')
        foreign = _monitored_item(other, symbol=current.symbol)
        foreign.plan_item_index = 1
        foreign.quantity_policy = {**foreign.quantity_policy, 'type': 'core_sized', 'target_quantity': 0}
        current.plan.items.append(foreign)
        db.commit()
        assert '333333' in monitoring.list_autonomous_monitoring_symbols(
            settings=settings, db=db, effective_at=NOW, desired_symbol_priority=[],
        )
        assert current.status == foreign.status == 'watch_monitoring_active'


def test_zero_does_not_reenter_as_a_passive_quote_or_hide_another_lane_or_exit(watches, monkeypatch):
    settings, _, sessions, coordinator = watches
    monkeypatch.setattr(
        autonomous_runtime, '_load_core_monitoring_symbol_handoff',
        lambda **_: monitoring.CoreMonitoringSymbolHandoff(
            desired_symbols=('555555', '000002'), observation_only_symbols=('555555', '000002'),
        ),
    )
    snapshot = coordinator._load_monitoring_runtime_snapshot(NOW)
    assert snapshot.passive_quote_symbols == ['000002']
    assert '555555' not in snapshot.symbols
    with sessions() as db:
        zero = db.get(ExecutionPlanItem, 'buy-555555')
        zero.decision_agent_name = 'signal-decider'
        positive = _monitored_item(settings, symbol='555555')
        positive.id, positive.plan_item_index = 'other-lane', 11
        positive.decision_agent_name = 'short-term-decider'
        positive.quantity_policy = {**zero.quantity_policy, 'target_quantity': 1}
        protective = _monitored_sell_item(settings, symbol='555555')
        protective.id, protective.plan_item_index = 'held-stop', 12
        zero.plan.items.extend([positive, protective])
        db.add(_held_position(settings, symbol='555555'))
        db.commit()
    snapshot = coordinator._load_monitoring_runtime_snapshot(NOW)
    assert snapshot.symbols.count('555555') == 1
    assert {item.id for item in snapshot.items if item.symbol == '555555'} == {'other-lane', 'held-stop'}
    with sessions() as db:
        assert db.get(ExecutionPlanItem, 'buy-555555').status == 'watch_monitoring_active'


@pytest.mark.parametrize('status', ['partially_filled', 'submission_pending', 'manual_review_required'])
@pytest.mark.parametrize('foreign', [False, True])
def test_zero_keeps_only_local_outstanding_work_without_evaluating_entry(watches, status, foreign):
    settings, app, sessions, _ = watches
    owner = settings.model_copy(update={'kis_account_number': '87654321'}) if foreign else settings
    identity = build_position_identity(settings=owner, provider='kis', exchange='KRX')
    with sessions() as db:
        if foreign:
            other = _monitored_item(owner, symbol='555555')
            zero = db.get(ExecutionPlanItem, 'buy-555555')
            zero.risk_context = other.risk_context
            zero.quantity_policy = {**zero.quantity_policy, **other.quantity_policy}
        order = BrokerOrder(
            execution_plan_item_id='buy-555555', broker_name='kis', mode='live',
            idempotency_key='zero-with-reservation', symbol='555555', side='buy',
            status=status, quantity=1, venue='KRX', asset_class='kr_equity',
            request_metadata={'exchange': 'KRX', 'execution_scope': execution_scope_payload(
                identity=identity, venue='KRX', asset_class='kr_equity',
            )},
        )
        db.add(order)
        db.commit()
        selected = monitoring.list_autonomous_monitoring_symbols(
            settings=settings, db=db, effective_at=NOW, desired_symbol_priority=[],
        )
        assert ('555555' in selected) == (not foreign)
        assert monitoring._load_monitored_items(
            settings=settings, db=db, symbols=['555555'], effective_at=NOW,
        ) == []
    membership = TestClient(app).get('/runtime/monitored-symbol-membership').json()['symbols']
    assert ('555555' in membership) == (not foreign)


def test_expired_watch_is_not_evaluated_but_its_open_order_is_reconciled(watches, monkeypatch):
    settings, _, sessions, _ = watches
    reconciled = []
    monkeypatch.setattr(monitoring, '_refresh_position_truth_if_stale', lambda **kwargs: None)
    monkeypatch.setattr(
        monitoring, '_reconcile_before_monitoring',
        lambda **kwargs: reconciled.append(kwargs['symbols']),
    )
    identity = build_position_identity(settings=settings, provider='kis', exchange='KRX')
    with sessions() as db:
        order = BrokerOrder(
            execution_plan_item_id='buy-222222', broker_name='kis', mode='live',
            idempotency_key='expired-open-order', broker_order_id='broker-order',
            symbol='222222', side='buy', status='partially_filled', quantity=10,
            venue='KRX', asset_class='kr_equity',
            request_metadata={'exchange': 'KRX', 'execution_scope': execution_scope_payload(
                identity=identity, venue='KRX', asset_class='kr_equity',
            )},
        )
        db.add(order)
        db.commit()
        result = monitoring.evaluate_monitoring(
            settings=settings, db=db, adapter=object(), now=NOW,
            command=MonitoringEvaluationRequest(prices=[
                MonitoringPriceRequest(symbol='222222', price=Decimal('100')),
            ]),
        )
        assert result.payload['evaluated_item_count'] == 0
        assert reconciled == [{'222222'}]
        assert db.get(ExecutionPlanItem, 'buy-222222').status == 'watch_monitoring_active'
        assert order.status == 'partially_filled'


@pytest.mark.parametrize('case', [
    'unavailable', 'ordinary_zero', 'uncertain', 'unknown_risk', 'other_reason',
    'missing_evidence', 'expired', 'future', 'prior_session', 'foreign', 'invalid_contract',
])
def test_temporary_core_account_failure_is_price_only(watches, monkeypatch, case):
    settings, app, sessions, coordinator = watches
    plan = core_plan()
    day = NOW.date() - timedelta(days=int(case == 'prior_session'))
    plan.update(mode='live', market_date=day.isoformat())
    plan['metadata'].update(account_reference='KIS:12345678-01', target_trade_date=day.isoformat())
    for row in plan['items']:
        row['risk_context']['account_reference'] = plan['metadata']['account_reference']
        if row['side'] == 'buy':
            entry_key = 'core-plan-1:intraday_watch_buy'
            row.update(core_item_key=entry_key, source_plan_item_id=entry_key, intent='intraday_watch_buy')
            row['risk_context'].update(chase_limit_price='70000', trigger_direction='at_or_below')
            policy = row['quantity_policy']
            policy.update(target_quantity=0,
                          calculated_at=(NOW + timedelta(minutes=1 if case == 'future' else -1)).isoformat(),
                          valid_until=(NOW + timedelta(minutes=0 if case == 'expired' else 10)).isoformat())
            inputs = policy['sizing_inputs']
            inputs.update(account_error='TradingAccountInquiryUpstreamError',
                          reasons=['account_snapshot_unavailable'],
                          account_submission_uncertain=case == 'uncertain',
                          portfolio_risk_commitments_known=case != 'unknown_risk')
            if case == 'ordinary_zero':
                inputs.pop('account_error')
            elif case == 'other_reason':
                inputs['reasons'].append('invalid_symbol_exposure')
            elif case == 'missing_evidence':
                inputs.pop('account_submission_uncertain')
        else:
            row['quantity_policy']['linked_entry_item_key'] = 'core-plan-1:intraday_watch_buy'
    _refresh_material_fingerprint(plan)
    client = TestClient(app)
    accepted = client.post('/v4/execution-plans', json=plan)
    assert accepted.status_code == 201, accepted.json()
    symbol = plan['items'][0]['symbol']
    monkeypatch.setattr(
        autonomous_runtime, '_load_core_monitoring_symbol_handoff',
        lambda **_: monitoring.CoreMonitoringSymbolHandoff(desired_symbols=(), observation_only_symbols=()),
    )
    with sessions() as db:
        item = db.query(ExecutionPlanItem).filter_by(symbol=symbol, side='buy').one()
        if case == 'foreign':
            foreign = _monitored_item(settings.model_copy(update={'kis_account_number': '87654321'}), symbol=symbol)
            item.risk_context = foreign.risk_context
        if case == 'invalid_contract':
            item.plan.raw_payload = {}
        db.commit()
        selected = monitoring.list_autonomous_monitoring_symbols(
            settings=settings, db=db, effective_at=NOW, desired_symbol_priority=[],
        )
        assert (symbol in selected) == (case == 'unavailable')
        items = monitoring._load_monitored_items(settings=settings, db=db, symbols=[symbol], effective_at=NOW)
        assert not any(row.side == 'buy' for row in items)
    snapshot = coordinator._load_monitoring_runtime_snapshot(NOW)
    assert (symbol in snapshot.symbols) == (case == 'unavailable')
    assert (symbol in snapshot.passive_quote_symbols) == (case == 'unavailable')
    assert not any(item.symbol == symbol for item in snapshot.items)
    assert symbol not in autonomous_runtime._authoritative_monitoring_symbols(snapshot, symbols=snapshot.symbols)
    membership = client.get('/runtime/monitored-symbol-membership').json()['symbols']
    assert (symbol in membership) == (case == 'unavailable')
