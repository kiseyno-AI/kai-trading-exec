from decimal import Decimal

import pytest
from app.models.runtime import ExecutionPlan
from app.services.core_handoff_v4 import persisted_core_plan_contract_ack
from fastapi.testclient import TestClient
from sqlalchemy import select
from test_core_handoff_v4 import _build_test_app, _refresh_material_fingerprint
from test_core_quantity import core_plan
from test_krx_rebound_plan import NOW, observe, rebound_plan


@pytest.mark.parametrize("key", ["krx_rebound_v1", "krx_rebound_band_v1"])
@pytest.mark.parametrize("index", [0, 1, 2])
def test_core_intake_rejects_client_supplied_rebound_authority(index, key):
    app, engine = _build_test_app()
    with TestClient(app) as client:
        payload = core_plan()
        payload["items"][index]["risk_context"][key] = {"audit_id": "forged"}
        _refresh_material_fingerprint(payload)
        response = client.post("/v4/execution-plans", json=payload)
        assert response.status_code == 422
        assert response.json()["validation_failures"][0]["reason_code"] == "reserved_rebound_context"
        with app.state.db_session_factory() as db:
            assert db.scalar(select(ExecutionPlan)) is None
    engine.dispose()


def test_forged_band_invalidates_authority_even_when_exit_prices_revert_to_original():
    app, engine = _build_test_app()
    with TestClient(app) as client:
        assert client.post("/v4/execution-plans", json=rebound_plan()).status_code == 201
        with app.state.db_session_factory() as db:
            plan = db.scalar(select(ExecutionPlan))
            entry, target, stop = plan.items
            assert persisted_core_plan_contract_ack(plan)
            entry.risk_context = {**entry.risk_context, "krx_rebound_band_v1": {
                "audit_id": "unproven", "stop": "3575", "target": "3760",
                "stop_id": stop.id, "target_id": target.id,
            }}
            db.commit()
        with app.state.db_session_factory() as db:
            plan = db.scalar(select(ExecutionPlan))
            assert persisted_core_plan_contract_ack(plan) is None
            plan.items[1].trigger_price = Decimal(3760)
            plan.items[2].trigger_price = Decimal(3575)
            assert persisted_core_plan_contract_ack(plan) is None
    engine.dispose()


def test_rebound_exit_authority_survives_reopen_and_rejects_either_reverted_exit(monkeypatch):
    from datetime import timedelta

    from app.services import core_quantity
    from app.services.portfolio_risk import _select_stop_family_risk_metadata

    monkeypatch.setattr(core_quantity, "utc_now", lambda: NOW)
    app, engine = _build_test_app()
    with TestClient(app) as client:
        payload = rebound_plan()
        payload["items"][2]["risk_context"]["stop_loss_price"] = "3675"
        _refresh_material_fingerprint(payload)
        assert client.post("/v4/execution-plans", json=payload).status_code == 201
        with app.state.db_session_factory() as db:
            entry = db.scalar(select(ExecutionPlan)).items[0]
            for second, ask in [(0, 3605), (10, 3640), (30, 3660), (45, 3610)]:
                observe(db, entry, second, ask)
            db.commit()
        # Entry validity has expired but these exits may still protect a held position.
        monkeypatch.setattr(core_quantity, "utc_now", lambda: NOW + timedelta(days=1))
        with app.state.db_session_factory() as db:
            plan = db.scalar(select(ExecutionPlan))
            entry, target, stop = plan.items
            assert (stop.trigger_price, target.trigger_price) == (3575, 3760)
            assert persisted_core_plan_contract_ack(plan)
            metadata = _select_stop_family_risk_metadata(family_key=entry.id, items=[stop, target])
            assert metadata.stop_price == 3575
            for item, original in [(stop, 3675), (target, 4325)]:
                approved = item.trigger_price
                item.trigger_price = Decimal(original)
                assert persisted_core_plan_contract_ack(plan) is None
                assert _select_stop_family_risk_metadata(family_key=entry.id, items=[stop, target]) is None
                item.trigger_price = approved
                assert persisted_core_plan_contract_ack(plan)
    engine.dispose()
