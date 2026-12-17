from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import event

from app.core.config import Settings
from app.db.base import Base
from app.db.session import create_db_engine, create_session_factory
from app.services.core_quantity import runtime_core_quantity_account
from app.models.runtime import BrokerOrder, BrokerOrderEvent, ExecutionFill, ExecutionPlan, ExecutionPlanItem, ExecutionPosition
from app.services.execution_account_route import bind_kis_account_route
from app.services.position_identity import build_position_identity, execution_scope_payload

NOW = datetime(2026, 12, 8, 1, tzinfo=UTC)


@pytest.fixture
def runtime_db(monkeypatch):
    monkeypatch.setattr('app.services.core_quantity.utc_now', lambda: NOW)
    def no_provider(*args, **kwargs):
        raise AssertionError('portfolio risk must not call a provider or authenticate')
    monkeypatch.setattr('httpx.Client.request', no_provider)
    monkeypatch.setattr('httpx.AsyncClient.request', no_provider)
    monkeypatch.setattr('app.services.portfolio_risk.ensure_authenticated_broker_session', no_provider)
    settings = Settings(
        database_url='sqlite:///:memory:', runtime_mode='paper',
        kis_account_number='12345678', kis_account_product_code='01',
        account_drawdown_recovery_scope_secret='portfolio-evidence-test-secret-32-bytes',
    )
    engine = create_db_engine(settings)
    Base.metadata.create_all(engine)
    with create_session_factory(engine)() as db:
        yield settings, db
    engine.dispose()


def family(settings, key, *, role='signal-decider', stop='90', target=10, expires=None):
    policy = {
        'type': 'core_sized', 'target_quantity': target, 'revision': 1,
        'calculated_at': (NOW - timedelta(days=1)).isoformat(),
        'valid_until': (expires or NOW - timedelta(hours=1)).isoformat(),
        'sizing_inputs': {'price_contract_digest': 'a' * 64, 'sizing_price': '100', 'risk_distance': '12'},
    }
    risk, _ = bind_kis_account_route(
        settings=settings, provider='kis', risk_context={'exchange': 'KRX'}, quantity_policy={},
    )
    plan = ExecutionPlan(external_plan_id=key, source='core', mode='paper', status='accepted',
                         market_date=(NOW - timedelta(days=1)).date(), accepted_at=NOW - timedelta(days=1))
    buy = ExecutionPlanItem(id=key, plan=plan, plan_item_index=0, source_plan_item_id=key,
                            symbol='005930', provider='kis', venue='KRX', asset_class='stock',
                            side='buy', intent='intraday_watch_buy', status='watch_monitoring_active',
                            decision_agent_name=role, risk_context=risk, quantity_policy=policy)
    stop_policy = {'kind': 'shares', 'quantity': target, 'linked_entry_item_key': key}
    sell = ExecutionPlanItem(id=key + '-stop', plan=plan, plan_item_index=1,
                             source_plan_item_id=key + ':stop', symbol=buy.symbol,
                             provider='kis', venue='KRX', asset_class='stock', side='sell', intent='stop_sell',
                             status='stop_sell_monitoring', decision_agent_name=role,
                             risk_context=risk, quantity_policy=stop_policy, trigger_price=Decimal(stop))
    plan.raw_payload = {'items': [
        {'core_item_key': key, 'quantity_policy': policy, 'risk_context': risk},
        {'core_item_key': key + ':stop', 'intent': 'stop_sell', 'trigger_price': stop, 'quantity_policy': stop_policy},
    ]}
    return buy, sell


def position(settings, quantity):
    identity = build_position_identity(settings=settings, provider='kis', exchange='KRX')
    return ExecutionPosition(mode='paper', provider='kis', account_scope=identity.account_scope,
                             exchange='KRX', symbol='005930', quantity=quantity, average_price=Decimal('100'),
                             updated_from='broker', last_reconciled_at=NOW)


def order(settings, item, key, quantity, *, side='buy', status='filled', filled=None):
    identity = build_position_identity(settings=settings, provider='kis', exchange='KRX')
    value = BrokerOrder(id=key, plan_item=item, broker_name='kis', mode='paper', venue='KRX',
                        asset_class='stock', symbol=item.symbol, side=side, quantity=quantity,
                        status=status, broker_order_id=key, idempotency_key=key,
                        request_metadata={'exchange': 'KRX', 'execution_scope': execution_scope_payload(
                            identity=identity, venue='KRX', asset_class='stock')})
    if filled is None:
        filled = quantity if status == 'filled' else 0
    if filled:
        value.fills.append(ExecutionFill(
            id=key + '-fill', idempotency_key=key + '-fill', symbol=item.symbol, side=side,
            quantity=filled, price=Decimal('100'),
            filled_at=NOW - timedelta(hours=4 if side == 'buy' else 3),
            payload={'fill_time_precision': 'exact'},
        ))
    return value


def test_runtime_reports_complete_flat_account_without_provider_access(runtime_db):
    settings, db = runtime_db
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    assert risk['schema_version'] == 'core_quantity_portfolio_risk_v1'
    assert risk['status'] == 'complete'
    assert risk['account_reference'] == 'KIS:12345678-01'
    assert datetime.fromisoformat(risk['as_of']).tzinfo == UTC
    assert risk['positions'] == risk['commitments'] == []
    assert risk['reason'] is None


def test_prior_session_inventory_uses_remaining_fills_and_separate_family_stops(runtime_db):
    settings, db = runtime_db
    first, first_stop = family(settings, 'family-a')
    second, second_stop = family(settings, 'family-b', role='short-term-decider', stop='95', target=5)
    db.add_all([first.plan, second.plan, position(settings, 11),
                order(settings, first, 'buy-a', 10), order(settings, first_stop, 'sell-a', 4, side='sell'),
                order(settings, second, 'buy-b', 5)])
    db.commit()
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    assert risk['status'] == 'complete', risk['reason']
    assert risk['positions'] == [{'symbol': '005930', 'quantity': 11, 'families': [
        {'entry_family_key': 'source:family-a', 'held_quantity': 6, 'stop_loss_price': '90'},
        {'entry_family_key': 'source:family-b', 'held_quantity': 5, 'stop_loss_price': '95'},
    ]}]
    assert risk['commitments'] == []
    assert not db.dirty and not db.new


@pytest.mark.parametrize('legacy_symbol,cap,reason', [
    ('027710', 512, None),
    ('027710', 2, None),  # Only the two held symbols consume the stop row limit.
    ('005930', 512, 'stop_scope_unproven'),
    ('1234A0', 512, 'stop_scope_unproven'),
    ('1234A0', 2, 'portfolio_risk_row_limit_exceeded'),
])
def test_legacy_sell_with_missing_route_only_affects_held_symbols(runtime_db, monkeypatch, legacy_symbol, cap, reason):
    settings, db = runtime_db
    first, _ = family(settings, 'first')
    second, stop = family(settings, 'second')
    other = position(settings, 3)
    second.symbol = stop.symbol = other.symbol = '1234A0'
    _, legacy = family(settings, 'legacy')
    legacy.symbol = legacy_symbol
    legacy.risk_context = {}
    legacy.plan.items = [legacy]
    db.add_all([first.plan, second.plan, legacy.plan, position(settings, 4), other,
                order(settings, first, 'buy-a', 4), order(settings, second, 'buy-b', 3)])
    db.commit()
    monkeypatch.setattr('app.services.core_quantity_portfolio_risk.MAX_ROWS', cap)

    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    assert risk['reason'] == reason
    if reason:
        assert risk['status'] == 'unavailable'
    else:
        assert risk['status'] == 'complete'
        assert [(row['symbol'], row['quantity']) for row in risk['positions']] == [('005930', 4), ('1234A0', 3)]


def test_pending_and_conditional_quantities_share_one_commitment(runtime_db):
    settings, db = runtime_db
    buy, stop = family(settings, 'current-entry', expires=NOW + timedelta(hours=2))
    db.add_all([buy.plan, position(settings, 4), order(settings, buy, 'pending-buy', 7,
                                                     status='partially_filled', filled=4)])
    db.commit()
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    assert risk['status'] == 'complete', risk['reason']
    assert risk['commitments'] == [{
        'commitment_key': 'core:current-entry', 'execution_plan_id': buy.execution_plan_id,
        'external_plan_id': 'current-entry', 'core_item_key': 'current-entry',
        'symbol': '005930', 'sizing_price': '100', 'stop_loss_price': '90', 'risk_distance': '12',
        'filled_quantity': 4, 'open_quantity': 3, 'unsubmitted_quantity': 3,
    }]


def test_fully_sold_inventory_is_not_a_lifetime_holding_or_a_new_buy_allowance(runtime_db):
    settings, db = runtime_db
    buy, stop = family(settings, 'sold-entry', expires=NOW + timedelta(hours=2))
    db.add_all([buy.plan, position(settings, 0), order(settings, buy, 'bought', 10),
                order(settings, stop, 'sold', 10, side='sell')])
    db.commit()
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    assert risk['status'] == 'complete', risk['reason']
    assert risk['positions'] == risk['commitments'] == []


@pytest.mark.parametrize('problem', ['manual_holding', 'missing_stop', 'ambiguous_stop', 'inventory_mismatch'])
def test_uncovered_holdings_are_explicitly_unavailable(runtime_db, problem):
    settings, db = runtime_db
    buy, stop = family(settings, 'unproven-entry')
    db.add_all([buy.plan, position(settings, 4 if problem != 'inventory_mismatch' else 5)])
    if problem != 'manual_holding':
        db.add(order(settings, buy, 'four-filled', 4))
    if problem == 'missing_stop':
        stop.status = 'revoked'
    elif problem == 'ambiguous_stop':
        db.add(ExecutionPlanItem(
            plan=buy.plan, plan_item_index=2, source_plan_item_id='duplicate-stop', symbol=buy.symbol,
            provider='kis', venue='KRX', asset_class='stock', side='sell', intent='stop_sell',
            status='stop_sell_monitoring', decision_agent_name='signal-decider',
            risk_context=stop.risk_context, quantity_policy=stop.quantity_policy, trigger_price=Decimal('91'),
        ))
    db.commit()
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    assert risk['status'] == 'unavailable'
    assert risk['reason'] in {'holding_family_inventory_unproven', 'holding_stop_unproven', 'stop_scope_unproven'}


def test_foreign_account_positions_and_buys_cannot_reserve_this_account(runtime_db):
    settings, db = runtime_db
    foreign = settings.model_copy(update={'kis_account_number': '87654321'})
    buy, stop = family(foreign, 'foreign-entry', expires=NOW + timedelta(hours=2))
    db.add_all([buy.plan, position(foreign, 5), order(foreign, buy, 'foreign-pending', 5, status='submitted')])
    db.commit()
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    assert risk['status'] == 'complete', risk['reason']
    assert risk['positions'] == risk['commitments'] == []


@pytest.mark.parametrize('closed', ['expired', 'revoked', 'exit_started', 'disallowed'])
def test_closed_conditional_authority_still_counts_outstanding_buy_liability(runtime_db, closed, monkeypatch):
    settings, db = runtime_db
    buy, stop = family(settings, 'closed-entry', expires=(
        NOW - timedelta(minutes=1) if closed == 'expired' else NOW + timedelta(hours=2)
    ))
    db.add_all([buy.plan, order(settings, buy, 'still-pending', 3, status='submitted')])
    if closed == 'revoked':
        buy.plan.status = 'revoked'
        buy.status = 'revoked'
    elif closed == 'exit_started':
        stop.status = 'stop_sell_triggered_pending_dispatch'
    elif closed == 'disallowed':
        monkeypatch.setattr('app.services.core_buy_authority.core_buy_authority_block_reason',
                            lambda **kwargs: 'core_buy_authority_blocked')
    db.commit()
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    assert risk['status'] == 'complete', risk['reason']
    assert len(risk['commitments']) == 1
    assert risk['commitments'][0]['open_quantity'] == 3
    assert risk['commitments'][0]['unsubmitted_quantity'] == 0


def test_unattributed_manual_pending_buy_does_not_become_zero_risk(runtime_db):
    settings, db = runtime_db
    buy, _ = family(settings, 'unused')
    pending = order(settings, buy, 'manual-pending', 3, status='submitted')
    pending.plan_item = None
    db.add(pending)
    db.commit()
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    assert risk['status'] == 'unavailable'
    assert risk['reason'] == 'pending_buy_risk_unproven'


def test_response_limit_never_claims_partial_risk_is_complete(runtime_db, monkeypatch):
    settings, db = runtime_db
    for key in ('first', 'second'):
        buy, _ = family(settings, key, expires=NOW + timedelta(hours=2))
        db.add(buy.plan)
    db.commit()
    monkeypatch.setattr('app.services.core_quantity_portfolio_risk.MAX_ROWS', 1)
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    assert risk['status'] == 'unavailable'
    assert risk['reason'] == 'portfolio_risk_row_limit_exceeded'


def test_missing_account_scope_cannot_claim_flat_complete(runtime_db):
    settings, db = runtime_db
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=False)['portfolio_risk']
    assert risk['status'] == 'unavailable'
    assert risk['reason'] == 'account_scope_unavailable'


def test_uncertain_pending_submission_never_claims_complete_risk(runtime_db):
    settings, db = runtime_db
    buy, _ = family(settings, 'uncertain-entry', expires=NOW + timedelta(hours=2))
    pending = order(settings, buy, 'uncertain-pending', 3, status='manual_review_required')
    db.add(buy.plan)
    db.add(pending)
    db.commit()
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    assert risk['status'] == 'unavailable'
    assert risk['reason'] == 'buy_submission_uncertain'


def test_changed_price_contract_never_supplies_conditional_risk(runtime_db):
    settings, db = runtime_db
    buy, _ = family(settings, 'changed-entry', expires=NOW + timedelta(hours=2))
    db.add(buy.plan)
    db.commit()
    buy.quantity_policy = {**buy.quantity_policy, 'sizing_inputs': {
        **buy.quantity_policy['sizing_inputs'], 'price_contract_digest': 'b' * 64,
    }}
    db.commit()
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    assert risk['status'] == 'unavailable'
    assert risk['reason'] == 'buy_price_contract_unproven'


def test_malformed_cached_position_returns_unavailable_instead_of_failing_runtime(runtime_db):
    settings, db = runtime_db
    held = position(settings, 4)
    held.raw_payload = {'_position_sync': ['invalid']}
    db.add(held)
    db.commit()
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    assert risk['status'] == 'unavailable'
    assert risk['reason'] == 'position_metadata_unproven'


def test_http_runtime_includes_the_additive_risk_envelope():
    from fastapi.testclient import TestClient
    from test_core_handoff_v4 import _build_test_app

    app, engine = _build_test_app()
    with TestClient(app) as client:
        response = client.get('/runtime/status')
        assert response.status_code == 200, response.json()
        risk = response.json()['core_quantity_account']['portfolio_risk']
        assert risk['schema_version'] == 'core_quantity_portfolio_risk_v1'
        assert risk['status'] in {'complete', 'unavailable'}
        assert isinstance(risk['positions'], list) and isinstance(risk['commitments'], list)
    engine.dispose()


@pytest.mark.parametrize('policy,complete', [
    ({'kind': 'shares', 'quantity': 1}, False),
    ({'kind': 'percent', 'fraction': '0.5'}, False),
    ({'kind': 'shares', 'quantity': 10}, True),
    ({'kind': 'percent', 'fraction': '1'}, True),
    ({'type': 'position_exit_from_entry'}, True),
])
def test_effective_stop_quantity_must_protect_the_entire_remaining_family(runtime_db, policy, complete):
    settings, db = runtime_db
    buy, stop = family(settings, 'protected-entry')
    stop.quantity_policy = {**policy, 'linked_entry_item_key': buy.source_plan_item_id}
    db.add_all([buy.plan, position(settings, 10), order(settings, buy, 'held-ten', 10)])
    db.commit()
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    assert risk['status'] == ('complete' if complete else 'unavailable'), risk['reason']
    if complete:
        assert risk['positions'][0]['families'][0]['held_quantity'] == 10
    else:
        assert risk['reason'] == 'holding_stop_coverage_incomplete'


@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_audit_history_is_bounded_before_loading_order_event_collections(runtime_db, monkeypatch, side):
    settings, db = runtime_db
    buy, stop = family(settings, 'audit-entry', expires=NOW + timedelta(hours=2))
    audited = order(settings, buy if side == 'buy' else stop, 'audited-order', 3,
                    side=side, status='submitted' if side == 'buy' else 'failed')
    db.add_all([buy.plan, audited])
    db.flush()
    db.add_all([BrokerOrderEvent(broker_order_pk=audited.id, event_type='reconciled', payload={})
                for _ in range(3)])
    db.commit()
    monkeypatch.setattr('app.services.core_quantity_portfolio_risk.MAX_FILL_ROWS_PER_SYMBOL', 2)

    def reject_unbounded_collection(state):
        if state.is_relationship_load and 'broker_order_events' in str(state.statement):
            raise AssertionError('event overflow must be detected before eager-loading event history')

    event.listen(db, 'do_orm_execute', reject_unbounded_collection)
    try:
        risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    finally:
        event.remove(db, 'do_orm_execute', reject_unbounded_collection)
    assert risk['status'] == 'unavailable'
    assert risk['reason'] == 'portfolio_risk_row_limit_exceeded'


@pytest.mark.parametrize('status', ['next_open_buy_scheduled', 'next_open_buy_retry_pending',
                                    'broker_order_retry_pending'])
def test_claimable_buy_without_broker_intent_still_reserves_conditional_quantity(runtime_db, status):
    settings, db = runtime_db
    buy, _ = family(settings, 'retry-entry', expires=NOW + timedelta(hours=2))
    buy.status = status
    db.add(buy.plan)
    db.commit()
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    assert risk['status'] == 'complete', risk['reason']
    assert len(risk['commitments']) == 1
    assert risk['commitments'][0]['open_quantity'] == 0
    assert risk['commitments'][0]['unsubmitted_quantity'] == 10


@pytest.mark.parametrize('container', ['risk_context', 'quantity_policy'])
@pytest.mark.parametrize('hint_price', ['99', '90'])
def test_holding_stop_metadata_must_match_the_executable_trigger(runtime_db, container, hint_price):
    settings, db = runtime_db
    buy, stop = family(settings, 'trigger-bound-entry', stop='90')
    setattr(stop, container, {**getattr(stop, container), 'stop_price': hint_price})
    db.add_all([buy.plan, position(settings, 10), order(settings, buy, 'trigger-bound-held', 10)])
    db.commit()
    risk = runtime_core_quantity_account(db=db, settings=settings, scope_available=True)['portfolio_risk']
    if hint_price != '90':
        assert risk['status'] == 'unavailable'
        assert risk['reason'] == 'holding_stop_price_conflict'
    else:
        assert risk['status'] == 'complete', risk['reason']
        assert Decimal(risk['positions'][0]['families'][0]['stop_loss_price']) == Decimal('90')
