"""Keep optional 21-session evidence intact through the real Core v4 intake."""
from copy import deepcopy
from datetime import timedelta
import json

from fastapi.testclient import TestClient
import pytest
from sqlalchemy import select
from sqlalchemy.orm import selectinload

from app.models.runtime import ExecutionPlan, ExecutionPlanItem
from app.services import core_handoff_v4, core_quantity, monitoring
from app.services.json_compaction import compact_json_object
from test_core_handoff_v4 import _build_test_app, _plan_payload, _refresh_material_fingerprint
from test_krx_stock_strength_sizing import NOW, packet


def strength_plan():
    # Keep the existing public-contract fixture, moving all session identities
    # together to the same session as the certified price series.
    payload = json.loads(json.dumps(_plan_payload(plan_id='strength-history-handoff')).replace(
        '2026-09-', '2026-12-',
    ))
    certificate = packet()
    certificate['decision_snapshot_id'] = payload['items'][0]['decision_snapshot_id']
    payload['items'][0]['quantity_policy'] = {
        'type': 'core_sized', 'target_quantity': 7, 'revision': 1,
        'calculated_at': (NOW - timedelta(minutes=1)).isoformat(),
        'valid_until': '2026-12-10T15:30:00+09:00',
        'sizing_inputs': {
            'price_contract_digest': 'a' * 64, 'sizing_price': '100',
            'krx_stock_strength': certificate,
        },
    }
    _refresh_material_fingerprint(payload)
    return payload


def test_repeated_compaction_preserves_certificate_and_bounds_diagnostic_audit():
    certificate = packet()
    payload = {
        'sizing_inputs': {'krx_stock_strength': certificate},
        'market_regime_guardrail': {'krx_stock_strength': {
            'status': 'qualified', 'stock_allowance': '1',
            'source_audit': {'history_sha256': certificate['history_sha256'],
                             'decision_agent_name': 'signal-decider'},
            'history': certificate['history'], 'unbounded_diagnostic': ['x' * 1000] * 100,
        }},
    }
    compacted = compact_json_object(compact_json_object(payload))
    assert compacted['sizing_inputs']['krx_stock_strength'] == certificate
    audit = compacted['market_regime_guardrail']['krx_stock_strength']
    assert audit['source_audit']['history_sha256'] == certificate['history_sha256']
    assert 'history' not in audit
    assert len(json.dumps(audit)) < 2000


@pytest.mark.parametrize('compact_outbound', [False, True])
def test_public_handoff_preserves_history_and_contract_after_event_and_quantity_revision(monkeypatch, compact_outbound):
    monkeypatch.setattr(core_quantity, 'utc_now', lambda: NOW)
    original = strength_plan()
    certificate = original['items'][0]['quantity_policy']['sizing_inputs']['krx_stock_strength']
    app, engine = _build_test_app()
    try:
        with TestClient(app) as client:
            outbound = deepcopy(original)
            if compact_outbound:
                outbound['items'][0]['quantity_policy'] = compact_json_object(
                    compact_json_object(outbound['items'][0]['quantity_policy']),
                )
                _refresh_material_fingerprint(outbound)
            response = client.post('/v4/execution-plans', json=outbound)
            assert response.status_code == 201, response.json()
            accepted = response.json()
            with app.state.db_session_factory() as db:
                plan = db.scalar(select(ExecutionPlan).options(selectinload(ExecutionPlan.items)))
                entry = next(item for item in plan.items if item.side == 'buy')
                assert entry.quantity_policy['sizing_inputs']['krx_stock_strength'] == certificate
                assert core_handoff_v4.persisted_core_plan_contract_ack(plan) is not None
                # These are the same routine compactor/event writers used by
                # monitoring; no submit, broker request, or agent is invoked.
                entry.quantity_policy = compact_json_object(compact_json_object(entry.quantity_policy))
                monitoring._record_monitoring_event(item=entry, event={
                    'event': 'watch_buy_core_market_regime_capped', 'quantity': 4,
                    'market_regime_guardrail': {'krx_stock_strength': {
                        'status': 'qualified', 'stock_allowance': '1',
                        'source_audit': {'history_sha256': certificate['history_sha256']},
                    }},
                })
                db.commit()
                entry_id = entry.id

            revision = deepcopy(original['items'][0]['quantity_policy'])
            revision.update(
                revision=2, target_quantity=6, expected_revision=1,
                calculated_at=NOW.isoformat(), external_plan_id=original['plan_id'],
                execution_plan_id=accepted['execution_plan_id'],
                core_item_key=original['items'][0]['core_item_key'], decision_snapshot_id='101',
            )
            revised = client.post('/v4/execution-plans/quantities', json={'items': [revision]})
            assert revised.status_code == 200, revised.json()
            assert revised.json()['updated_count'] == 1, revised.json()

            readback = client.get('/v4/execution-plans', params={'external_plan_id': original['plan_id']})
            assert readback.status_code == 200, readback.json()
            assert readback.json()[0]['contract_ack'] == accepted['contract_ack']
            with app.state.db_session_factory() as db:
                entry = db.get(ExecutionPlanItem, entry_id)
                plan = entry.plan
                assert entry.quantity_policy['sizing_inputs']['krx_stock_strength'] == certificate
                assert entry.quantity_policy['revision'] == 2
                assert entry.status != 'contract_quarantined'
                assert core_handoff_v4.persisted_core_plan_contract_ack(plan) is not None
                assert all(len(certificate['history'][key]) == 21
                           for key in ('dates', 'stock_closes', 'index_closes'))
    finally:
        engine.dispose()
