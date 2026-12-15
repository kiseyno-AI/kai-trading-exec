from copy import deepcopy
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from fastapi.testclient import TestClient
import pytest
from sqlalchemy import event, func, select, update

from app.models.runtime import BrokerOrder, ExecutionJob, ExecutionPlan, ExecutionPlanItem, ExecutionPlanItemAudit, new_id
from app.services import core_quantity
from app.services.core_handoff_v4 import fence_unproven_legacy_core_buy_authority, persisted_core_plan_contract_ack, reconcile_unproven_legacy_core_buy_authority
from test_core_handoff_v4 import _build_test_app, _refresh_material_fingerprint
from test_core_quantity import core_plan, revision_request


@pytest.fixture
def lost_quantity_binding(monkeypatch):
    now = datetime(2026, 9, 10, 2, tzinfo=UTC)
    monkeypatch.setattr(core_quantity, 'utc_now', lambda: now)
    original = core_plan()
    original['items'][0]['intent'] = 'intraday_watch_buy'
    original['items'][0]['trigger_price'] = '70000'
    _refresh_material_fingerprint(original)
    app, engine = _build_test_app()
    try:
        with TestClient(app) as client:
            accepted_response = client.post('/v4/execution-plans', json=original)
            assert accepted_response.status_code == 201, accepted_response.json()
            accepted = accepted_response.json()
            item_id = accepted['item_acks'][0]['execution_plan_item_id']
            for revision, target in ((2, 6), (3, 0)):
                response = client.post('/v4/execution-plans/quantities', json={
                    'items': [revision_request(accepted, original, target=target, revision=revision)],
                })
                assert response.json()['updated_count'] == 1, response.json()
                if revision == 2:
                    with app.state.db_session_factory() as db:
                        stale_context = deepcopy(db.get(ExecutionPlanItem, item_id).risk_context)
            with app.state.db_session_factory() as db:
                item = db.get(ExecutionPlanItem, item_id)
                latest_binding = deepcopy(item.risk_context[core_quantity.REVISION_BINDING_KEY])
                # Reproduce the durable result of an unrelated stale context write.
                item.risk_context = stale_context
                db.commit()
                assert persisted_core_plan_contract_ack(item.plan) is None
                assert fence_unproven_legacy_core_buy_authority(
                    db=db, execution_plan_item_id=item_id, settings=app.state.settings,
                )
            yield app.state.db_session_factory, accepted['execution_plan_id'], item_id, now, latest_binding
    finally:
        engine.dispose()


def test_repair_restores_only_audited_marker_without_rearming_zero_quantity(lost_quantity_binding):
    factory, plan_id, item_id, now, binding = lost_quantity_binding
    with factory() as db:
        item = db.get(ExecutionPlanItem, item_id)
        before = (item.status, item.plan.status, deepcopy(item.quantity_policy))
        jobs = [(job.id, job.status) for job in db.scalars(select(ExecutionJob)).all()]
        assert core_quantity.repair_core_quantity_revision_bindings(db=db, plan=item.plan, now=now) == {item_id}
        db.commit()
        assert (item.status, item.plan.status, item.quantity_policy) == before
        assert item.risk_context[core_quantity.REVISION_BINDING_KEY] == binding
        assert persisted_core_plan_contract_ack(item.plan) is not None
        assert core_quantity.executable_core_quantity(db=db, item=item, now=now) == 0
        assert [(job.id, job.status) for job in db.scalars(select(ExecutionJob)).all()] == jobs
        assert db.scalar(select(func.count()).select_from(BrokerOrder)) == 0
        assert db.scalar(select(func.count()).select_from(ExecutionPlanItemAudit).where(
            ExecutionPlanItemAudit.event_type == 'core_quantity_revision_binding_repaired',
        )) == 1
    with factory() as db:
        assert core_quantity.repair_core_quantity_revision_bindings(
            db=db, plan=db.get(ExecutionPlan, plan_id), now=now,
        ) == set()
        assert db.scalar(select(func.count()).select_from(ExecutionPlanItemAudit).where(
            ExecutionPlanItemAudit.event_type == 'core_quantity_revision_binding_repaired',
        )) == 1


def test_repair_can_restore_a_completely_lost_marker(lost_quantity_binding):
    factory, _plan_id, item_id, now, binding = lost_quantity_binding
    with factory() as db:
        item = db.get(ExecutionPlanItem, item_id)
        item.risk_context = {k: v for k, v in item.risk_context.items() if k != core_quantity.REVISION_BINDING_KEY}
        db.commit()
        assert core_quantity.repair_core_quantity_revision_bindings(db=db, plan=item.plan, now=now) == {item_id}
        assert item.risk_context[core_quantity.REVISION_BINDING_KEY] == binding


def test_public_reconciliation_repairs_marker_without_releasing_quarantine(lost_quantity_binding):
    factory, _plan_id, item_id, now, binding = lost_quantity_binding
    with factory() as db:
        item = db.get(ExecutionPlanItem, item_id)
        statuses = (item.status, item.plan.status)
        db.rollback()
        assert reconcile_unproven_legacy_core_buy_authority(db=db, runtime_mode='mock') == 0
        db.refresh(item)
        assert item.risk_context[core_quantity.REVISION_BINDING_KEY] == binding
        assert (item.status, item.plan.status) == statuses
        assert core_quantity.executable_core_quantity(db=db, item=item, now=now) == 0
        db.rollback()
        assert reconcile_unproven_legacy_core_buy_authority(db=db, runtime_mode='mock') == 0
        assert db.scalar(select(func.count()).select_from(ExecutionPlanItemAudit).where(
            ExecutionPlanItemAudit.event_type == 'core_quantity_revision_binding_repaired',
        )) == 1
        assert db.scalar(select(func.count()).select_from(BrokerOrder)) == 0


@pytest.mark.parametrize('pending', ['read', 'orm', 'new_row', 'direct_dml'])
def test_public_reconciliation_preserves_existing_caller_transaction(lost_quantity_binding, pending):
    factory, _plan_id, item_id, _now, _binding = lost_quantity_binding
    with factory() as lookup:
        old_binding = deepcopy(lookup.get(ExecutionPlanItem, item_id).risk_context[core_quantity.REVISION_BINDING_KEY])
    with factory() as db:
        row = None
        if pending in {'read', 'orm'}:
            item = db.get(ExecutionPlanItem, item_id)
            if pending == 'orm':
                item.risk_context = {**item.risk_context, 'caller_pending_note': 'preserve'}
        elif pending == 'new_row':
            row = ExecutionPlanItemAudit(
                id=new_id(), execution_plan_item_id=item_id, event_type='caller_pending_event', source='caller',
            )
            db.add(row)
        else:
            db.execute(update(ExecutionPlanItem).where(ExecutionPlanItem.id == item_id).values(
                updated_at=datetime(2026, 9, 10, 2, 5, tzinfo=UTC),
            ))
        transactions = []
        event.listen(db, 'after_commit', lambda _session: transactions.append('commit'))
        event.listen(db, 'after_rollback', lambda _session: transactions.append('rollback'))
        assert db.in_transaction()
        assert reconcile_unproven_legacy_core_buy_authority(db=db, runtime_mode='mock') == 0
        assert transactions == []
        assert db.in_transaction()
        item = db.get(ExecutionPlanItem, item_id)
        assert item.risk_context[core_quantity.REVISION_BINDING_KEY] == old_binding
        if pending == 'orm':
            assert item.risk_context['caller_pending_note'] == 'preserve'
            assert item in db.dirty
        elif pending == 'new_row':
            assert row in db.new
        elif pending == 'direct_dml':
            assert item.updated_at.strftime('%Y-%m-%dT%H:%M') == '2026-09-10T02:05'
        db.rollback()
    with factory() as fresh:
        assert reconcile_unproven_legacy_core_buy_authority(db=fresh, runtime_mode='mock') == 0
        assert fresh.get(ExecutionPlanItem, item_id).risk_context[core_quantity.REVISION_BINDING_KEY] != old_binding


@pytest.mark.parametrize('entrypoint', ['helper', 'reconcile'])
@pytest.mark.parametrize('malformed', ['missing_items', 'bad_item', 'missing_key'])
def test_malformed_intake_cannot_repair_or_raise(lost_quantity_binding, entrypoint, malformed):
    factory, plan_id, item_id, now, _binding = lost_quantity_binding
    with factory() as db:
        item = db.get(ExecutionPlanItem, item_id)
        raw = deepcopy(item.plan.raw_payload)
        if malformed == 'missing_items':
            raw.pop('items')
        elif malformed == 'bad_item':
            raw['items'][0] = None
        else:
            raw['items'][0].pop('core_item_key')
        item.plan.raw_payload = raw
        db.commit()
        old_risk = deepcopy(item.risk_context)
        db.rollback()
        if entrypoint == 'helper':
            assert core_quantity.repair_core_quantity_revision_bindings(
                db=db, plan=db.get(ExecutionPlan, plan_id), now=now,
            ) == set()
        else:
            assert reconcile_unproven_legacy_core_buy_authority(db=db, runtime_mode='mock') == 0
        assert db.get(ExecutionPlanItem, item_id).risk_context == old_risk
        assert db.scalar(select(func.count()).select_from(ExecutionPlanItemAudit).where(
            ExecutionPlanItemAudit.event_type == 'core_quantity_revision_binding_repaired',
        )) == 0


@pytest.mark.parametrize('drift', [
    'missing_audit', 'wrong_item', 'wrong_source', 'wrong_original', 'wrong_policy',
    'newer_audit', 'duplicate_audit', 'entry_price', 'sibling_price', 'expired', 'revoked',
])
def test_repair_rejects_unproven_or_expired_revision_without_partial_changes(lost_quantity_binding, drift):
    factory, _plan_id, item_id, now, binding = lost_quantity_binding
    with factory() as db:
        item = db.get(ExecutionPlanItem, item_id)
        audit = db.get(ExecutionPlanItemAudit, binding['audit_id'])
        if drift == 'missing_audit':
            db.delete(audit)
        elif drift == 'wrong_item':
            audit.execution_plan_item_id = next(sibling.id for sibling in item.plan.items if sibling.id != item.id)
        elif drift == 'wrong_source':
            audit.source = 'untrusted-client'
        elif drift in {'wrong_original', 'wrong_policy'}:
            payload = deepcopy(audit.payload)
            if drift == 'wrong_original':
                payload['original_policy_sha256'] = 'b' * 64
            else:
                payload['quantity_policy']['target_quantity'] = 1
            audit.payload = payload
        elif drift in {'newer_audit', 'duplicate_audit'}:
            payload = deepcopy(audit.payload)
            if drift == 'newer_audit':
                payload['quantity_policy']['revision'] += 1
            db.add(ExecutionPlanItemAudit(
                id=new_id(), execution_plan_item_id=item.id, event_type=core_quantity.REVISION_EVENT,
                source='core_quantity', occurred_at=now, summary=deepcopy(audit.summary), payload=payload,
            ))
        elif drift == 'entry_price':
            item.limit_price = Decimal('1')
        elif drift == 'sibling_price':
            next(sibling for sibling in item.plan.items if sibling.side == 'sell').trigger_price = Decimal('1')
        elif drift == 'expired':
            now += timedelta(hours=5)
        else:
            item.status = 'revoked'
            item.plan.status = 'revoked'
        db.commit()
        before = deepcopy(item.risk_context)
        statuses = (item.status, item.plan.status)
        assert core_quantity.repair_core_quantity_revision_bindings(db=db, plan=item.plan, now=now) == set()
        assert item.risk_context == before
        assert (item.status, item.plan.status) == statuses
        db.commit()
        assert db.scalar(select(func.count()).select_from(ExecutionPlanItemAudit).where(
            ExecutionPlanItemAudit.event_type == 'core_quantity_revision_binding_repaired',
        )) == 0
