"""A blocked monitor must preserve a concurrently accepted Core quantity proof."""

from copy import deepcopy
from datetime import UTC, datetime
from decimal import Decimal
import os
from uuid import uuid4

from fastapi.testclient import TestClient
import pytest
from sqlalchemy import event, func, select
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.schema import CreateSchema, DropSchema

from app.api.schemas.execution import MonitoringEvaluationRequest, MonitoringPriceRequest
from app.broker.base import BrokerConfig
from app.core.config import Settings
from app.db.base import Base
from app.db.session import create_db_engine, create_session_factory
from app.models.runtime import BrokerOrder, ExecutionPlan, ExecutionPlanItem, ExecutionPlanItemAudit
from app.services import core_handoff_v4, core_quantity, monitoring
from test_broker_auth import StubBrokerAdapter
from test_core_handoff_v4 import _build_test_app, _plan_payload, _refresh_material_fingerprint, _revocation_payload
from test_core_quantity import core_plan, revision_request


@pytest.fixture
def quantity_context_database():
    url = os.getenv("KAI_EXEC_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("KAI_EXEC_TEST_POSTGRES_URL is required for PostgreSQL quantity concurrency")
    parsed = make_url(url)
    if parsed.get_backend_name() != "postgresql" or not (parsed.database or "").endswith("_test"):
        pytest.fail("isolated PostgreSQL database must end with _test")
    admin = create_db_engine(Settings(database_url=url))
    schema = f"quantity_context_{uuid4().hex[:12]}"
    with admin.begin() as connection:
        connection.execute(CreateSchema(schema))
    scoped_url = parsed.update_query_dict({
        "options": f"-csearch_path={schema} -clock_timeout=1s -cstatement_timeout=5s",
    }).render_as_string(hide_password=False)
    app, engine = _build_test_app(database_url=scoped_url)
    try:
        with TestClient(app) as client:
            yield app, client
    finally:
        engine.dispose()
        with admin.begin() as connection:
            connection.execute(DropSchema(schema, cascade=True))
        admin.dispose()


def test_quantity_revisions_pause_and_restore_the_existing_watch(quantity_context_database, monkeypatch):
    app, client = quantity_context_database
    now = datetime(2026, 9, 10, 2, tzinfo=UTC)
    monkeypatch.setattr(core_quantity, "utc_now", lambda: now)
    original = core_plan()
    original["items"][0].update(intent="intraday_watch_buy", trigger_price="70000")
    _refresh_material_fingerprint(original)
    accepted = client.post("/v4/execution-plans", json=original).json()
    item_id = accepted["item_acks"][0]["execution_plan_item_id"]
    for revision, target in enumerate([0, 4, 0], start=2):
        request = revision_request(accepted, original, target=target, revision=revision)
        result = client.post("/v4/execution-plans/quantities", json={"items": [request]})
        assert result.json()["updated_count"] == 1, result.json()
        # Hold the clock fixed: the updates must invalidate the snapshot before TTL.
        snapshot = app.state.autonomous_runtime._ensure_monitoring_runtime_snapshot(now)
        assert snapshot.symbols == (["005930"] if target else [])
        with app.state.db_session_factory() as db:
            item = db.get(ExecutionPlanItem, item_id)
            assert item.status == ("watch_monitoring_active" if revision == 2 else "watch_monitoring_pending")
            assert item.trigger_price == Decimal("70000")
            assert core_handoff_v4.persisted_core_plan_contract_ack(item.plan) is not None
            assert db.scalar(select(func.count()).select_from(BrokerOrder)) == 0


@pytest.mark.parametrize("concurrent_revocation", [False, True])
@pytest.mark.parametrize("marker_mutation", ["none", "remove", "replace"])
def test_monitoring_event_flush_preserves_newer_zero_quantity_revision(
    quantity_context_database, monkeypatch, concurrent_revocation, marker_mutation,
):
    app, client = quantity_context_database
    now = datetime(2026, 9, 10, 2, tzinfo=UTC)
    monkeypatch.setattr(core_quantity, "utc_now", lambda: now)
    monkeypatch.setattr(
        monitoring, "market_scoped_automated_buy_submission_block_reason",
        lambda *_args, **_kwargs: "core_buy_authority_blocked",
    )
    original = core_plan()
    original["items"][0].update(
        intent="intraday_watch_buy", trigger_price="70000", limit_price="70000",
    )
    original["items"][0]["risk_context"]["trigger_direction"] = "at_or_below"
    original["items"][1]["trigger_price"] = "76000"
    original["items"][2]["trigger_price"] = "69000"
    _refresh_material_fingerprint(original)
    accepted_response = client.post("/v4/execution-plans", json=original)
    assert accepted_response.status_code == 201, accepted_response.text
    accepted = accepted_response.json()
    seed = revision_request(accepted, original, target=8)
    assert client.post("/v4/execution-plans/quantities", json={"items": [seed]}).json()["updated_count"] == 1
    newer = revision_request(accepted, original, target=0, revision=3)
    expected = {}
    record_event = monitoring._record_monitoring_event

    def accept_new_quantity_after_monitor_event(*, item, event):
        record_event(item=item, event=event)
        if event.get("event") != "watch_buy_triggered_blocked" or expected:
            return
        # The real monitor has already staged its JSON replacement, but has
        # not flushed it. Another real request accepts the next revision now.
        assert item.quantity_policy["revision"] == 2
        if marker_mutation != "none":
            staged = dict(item.risk_context)
            if marker_mutation == "remove":
                staged.pop(core_quantity.REVISION_BINDING_KEY)
            else:
                staged[core_quantity.REVISION_BINDING_KEY] = {"audit_id": "runtime-replacement"}
            item.risk_context = staged
        response = client.post("/v4/execution-plans/quantities", json={"items": [newer]})
        assert response.status_code == 200, response.text
        assert response.json()["updated_count"] == 1, response.json()
        if concurrent_revocation:
            revoked = client.post(
                "/v4/execution-plans/revocations",
                json=_revocation_payload(original, accepted["item_acks"]),
            )
            assert revoked.status_code == 200, revoked.text
            assert revoked.json()["contract_ack"]["status"] == "revoked"
        with app.state.db_session_factory() as other:
            current = other.get(ExecutionPlanItem, item.id)
            expected.update(
                policy=deepcopy(current.quantity_policy),
                proof=deepcopy(current.risk_context[core_quantity.REVISION_BINDING_KEY]),
                status=current.status,
            )

    monkeypatch.setattr(monitoring, "_record_monitoring_event", accept_new_quantity_after_monitor_event)
    adapter = StubBrokerAdapter(config=BrokerConfig(
        provider="kis", mode="mock", configured=True, api_base_url="https://example.invalid",
    ))
    with app.state.db_session_factory() as watcher:
        result = monitoring.evaluate_monitoring(
            settings=app.state.settings, db=watcher, adapter=adapter, now=now,
            command=MonitoringEvaluationRequest(prices=[
                MonitoringPriceRequest(symbol="005930", price=Decimal("70000")),
            ]),
        )
        assert result.payload["submitted_order_count"] == 0
    assert expected, "the public monitor must reach its blocked-event persistence path"
    assert adapter.order_calls == []
    assert adapter.account_snapshot_calls == 0

    with app.state.db_session_factory() as verify:
        item = verify.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
        assert item.quantity_policy == expected["policy"]
        assert item.quantity_policy["revision"] == 3
        assert item.quantity_policy["target_quantity"] == 0
        assert item.status == expected["status"]
        if concurrent_revocation:
            assert item.status == "revoked"
        assert item.risk_context[core_quantity.REVISION_BINDING_KEY] == expected["proof"]
        audit = verify.get(ExecutionPlanItemAudit, expected["proof"]["audit_id"])
        assert audit.payload["quantity_policy"] == expected["policy"]
        assert core_quantity.core_quantity_policy_matches(
            raw_policy=original["items"][0]["quantity_policy"], item=item,
        )
        assert core_handoff_v4.persisted_core_plan_contract_ack(item.plan) is not None
        assert item.risk_context["last_monitoring_event"]["event"] == "watch_buy_triggered_blocked"
        assert verify.scalar(select(func.count()).select_from(BrokerOrder)) == 0
    if concurrent_revocation:
        with app.state.db_session_factory() as next_cycle:
            repeated = monitoring.evaluate_monitoring(
                settings=app.state.settings, db=next_cycle, adapter=adapter, now=now,
                command=MonitoringEvaluationRequest(prices=[
                    MonitoringPriceRequest(symbol="005930", price=Decimal("70000")),
                ]),
            )
            assert repeated.payload["evaluated_item_count"] == 0
            assert repeated.payload["submitted_order_count"] == 0
            assert next_cycle.get(ExecutionPlanItem, item.id).status == "revoked"
            assert next_cycle.scalar(select(func.count()).select_from(BrokerOrder)) == 0
        assert adapter.order_calls == []


@pytest.mark.parametrize("failed_flush", [False, True])
def test_sqlite_runtime_delta_preserves_nulls_and_cleans_up_after_multiple_flushes(failed_flush):
    engine = create_db_engine(Settings(database_url="sqlite:///:memory:", runtime_mode="mock"))
    Base.metadata.create_all(engine)
    factory = create_session_factory(engine)
    initial = {"keep": {"value": 7}, "remove": "old", "_core_quantity_revision": {"audit_id": "current-proof"}}
    try:
        with factory() as setup:
            plan = ExecutionPlan(external_plan_id="delta-plan", source="test", mode="mock")
            item = ExecutionPlanItem(
                plan=plan, symbol="005930", side="buy", intent="intraday_watch_buy",
                status="watch_monitoring_active", quantity_policy=core_plan()["items"][0]["quantity_policy"],
                risk_context=deepcopy(initial),
            )
            setup.add(plan)
            setup.commit()
            item_id = item.id

        @monitoring._preserve_monitoring_core_quantity_writes
        def persist_runtime_fields(*, db):
            item = db.get(ExecutionPlanItem, item_id)
            changed = dict(item.risk_context)
            changed.pop("remove")
            changed.update(nullable=None, nested={"empty": [], "flag": False, "number": 0})
            item.risk_context = changed
            db.flush()
            assert "nullable" in item.risk_context and item.risk_context["nullable"] is None
            assert "remove" not in item.risk_context
            item.risk_context = {**item.risk_context, "second": [None, False, 0]}
            db.flush()
            assert item.risk_context["second"] == [None, False, 0]
            if failed_flush:
                item.status = None
                db.flush()

        with factory() as db:
            if failed_flush:
                with pytest.raises(IntegrityError):
                    persist_runtime_fields(db=db)
                db.rollback()
            else:
                persist_runtime_fields(db=db)
                db.commit()
            assert not event.contains(db, "before_flush", monitoring._merge_monitoring_core_quantity_writes)
            assert not event.contains(db, "after_flush_postexec", monitoring._refresh_merged_monitoring_items)
            assert monitoring._MONITORING_MERGED_ITEMS_KEY not in db.info

        with factory() as verify:
            item = verify.get(ExecutionPlanItem, item_id)
            assert item.status == "watch_monitoring_active"
            if failed_flush:
                assert item.risk_context == initial
            else:
                assert item.risk_context == {
                    "keep": {"value": 7}, "_core_quantity_revision": {"audit_id": "current-proof"},
                    "nullable": None, "nested": {"empty": [], "flag": False, "number": 0},
                    "second": [None, False, 0],
                }
    finally:
        engine.dispose()


def test_noop_quantity_proof_repair_releases_parent_and_item_locks(quantity_context_database, monkeypatch):
    app, client = quantity_context_database
    monkeypatch.setattr(core_quantity, "utc_now", lambda: datetime(2026, 9, 10, 2, tzinfo=UTC))
    original = core_plan()
    original["items"][0].update(
        intent="intraday_watch_buy", trigger_price="70000", limit_price="70000",
    )
    original["items"][0]["risk_context"]["trigger_direction"] = "at_or_below"
    original["items"][1]["trigger_price"] = "76000"
    original["items"][2]["trigger_price"] = "69000"
    _refresh_material_fingerprint(original)
    accepted_response = client.post("/v4/execution-plans", json=original)
    assert accepted_response.status_code == 201, accepted_response.text
    accepted = accepted_response.json()
    revision = revision_request(accepted, original, target=0)
    result = client.post("/v4/execution-plans/quantities", json={"items": [revision]})
    assert result.json()["updated_count"] == 1
    with app.state.db_session_factory() as setup:
        item = setup.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
        item_id, plan_id = item.id, item.execution_plan_id
        proof = deepcopy(item.risk_context[core_quantity.REVISION_BINDING_KEY])
        # A manual-review candidate with an already valid proof needs no
        # marker repair and must retain its execution fence.
        item.status = item.plan.status = "manual_review_required"
        setup.commit()

    with app.state.db_session_factory() as locker, app.state.db_session_factory() as caller:
        locker.scalar(select(ExecutionPlan.id).where(
            ExecutionPlan.id == plan_id,
        ).with_for_update())
        locker.scalar(select(ExecutionPlanItem.id).where(
            ExecutionPlanItem.id == item_id,
        ).with_for_update())
        assert not caller.in_transaction()
        assert core_handoff_v4.reconcile_unproven_legacy_core_buy_authority(
            settings=app.state.settings, db=caller, runtime_mode="mock",
        ) == 0
        locker.rollback()
        # Keep the caller session open: no-op maintenance must release both
        # lock levels before dispatch can proceed to unrelated broker I/O.
        with app.state.db_session_factory() as probe:
            assert probe.scalar(select(ExecutionPlan.id).where(
                ExecutionPlan.id == plan_id,
            ).with_for_update(nowait=True)) == plan_id
            assert probe.scalar(select(ExecutionPlanItem.id).where(
                ExecutionPlanItem.id == item_id,
            ).with_for_update(nowait=True)) == item_id
    with app.state.db_session_factory() as verify:
        item = verify.get(ExecutionPlanItem, item_id)
        assert item.status == item.plan.status == "manual_review_required"
        assert item.risk_context[core_quantity.REVISION_BINDING_KEY] == proof
        assert item.quantity_policy["target_quantity"] == 0
        assert verify.scalar(select(func.count()).select_from(BrokerOrder)) == 0


@pytest.mark.parametrize("entrypoint", ["reconcile", "fence"])
@pytest.mark.parametrize("change", ["zero", "revoked", "tampered"])
def test_quantity_revision_during_contract_read(
    quantity_context_database, monkeypatch, entrypoint, change,
):
    app, client = quantity_context_database
    now = datetime(2026, 9, 10, 2, tzinfo=UTC)
    monkeypatch.setattr(core_quantity, "utc_now", lambda: now)
    original = core_plan()
    original["items"][0].update(intent="intraday_watch_buy", trigger_price="70000")
    _refresh_material_fingerprint(original)
    accepted = client.post("/v4/execution-plans", json=original).json()
    item_id = accepted["item_acks"][0]["execution_plan_item_id"]

    def revise(revision, target):
        request = revision_request(accepted, original, target=target, revision=revision)
        result = client.post("/v4/execution-plans/quantities", json={"items": [request]})
        assert result.json()["updated_count"] == 1, result.json()

    revise(2, 6)
    with app.state.db_session_factory() as reader:
        # The sweep has loaded quantity, but its deferred risk proof is still unread.
        item = reader.get(ExecutionPlanItem, item_id)
        assert item.quantity_policy["revision"] == 2
        revise(3, 0)
        if change == "revoked":
            response = client.post(
                "/v4/execution-plans/revocations",
                json=_revocation_payload(original, accepted["item_acks"]),
            )
            assert response.json()["contract_ack"]["status"] == "revoked"
        elif change == "tampered":
            with app.state.db_session_factory() as writer:
                writer.get(ExecutionPlanItem, item_id).limit_price = Decimal("1")
                writer.commit()
        invalid = change == "tampered"
        if entrypoint == "reconcile":
            assert core_handoff_v4.reconcile_unproven_legacy_core_buy_authority(
                db=reader, runtime_mode="mock", settings=app.state.settings,
            ) == int(invalid)
        else:
            assert core_handoff_v4.fence_unproven_legacy_core_buy_authority(
                db=reader, execution_plan_item_id=item_id, settings=app.state.settings,
            ) is invalid
        if change == "revoked" and entrypoint == "reconcile":
            # Already revoked rows are deliberately absent from the sweep.
            reader.refresh(item)
        assert item.quantity_policy["revision"] == 3
        assert (core_handoff_v4.persisted_core_plan_contract_ack(item.plan) is None) is invalid
        expected = {"zero": "watch_monitoring_pending", "revoked": "revoked", "tampered": "contract_quarantined"}
        assert item.status == expected[change]
        assert core_quantity.executable_core_quantity(db=reader, item=item, now=now) == 0

    with app.state.db_session_factory() as verify:
        assert verify.get(ExecutionPlanItem, item_id).status == expected[change]
        assert verify.scalar(select(func.count()).select_from(ExecutionPlanItemAudit).where(
            ExecutionPlanItemAudit.event_type == "legacy_core_authority_quarantined",
        )) == int(invalid)
        assert verify.scalar(select(func.count()).select_from(BrokerOrder)) == 0


def test_proven_watch_sweep_never_holds_up_market_projection(quantity_context_database):
    app, client = quantity_context_database
    original = core_plan()
    original["items"][0].update(intent="intraday_watch_buy", trigger_price="70000")
    _refresh_material_fingerprint(original)
    response = client.post("/v4/execution-plans", json=original)
    assert response.status_code == 201
    item_id = response.json()["item_acks"][0]["execution_plan_item_id"]
    factory = app.state.db_session_factory
    with factory() as sweep, factory() as projection:
        assert core_handoff_v4.reconcile_unproven_legacy_core_buy_authority(
            db=sweep, runtime_mode="mock", settings=app.state.settings,
        ) == 0
        # The dispatch session stays open for independent job and rule checks.
        item = projection.scalar(select(ExecutionPlanItem).where(
            ExecutionPlanItem.id == item_id,
        ).with_for_update(nowait=True))
        assert core_handoff_v4.persisted_core_plan_contract_ack(item.plan) is not None
        # A later read-only sweep also must not wait on the authority writer.
        with factory() as next_sweep:
            assert core_handoff_v4.reconcile_unproven_legacy_core_buy_authority(
                db=next_sweep, runtime_mode="mock", settings=app.state.settings,
            ) == 0
        assert projection.scalar(select(func.count()).select_from(BrokerOrder)) == 0


def test_change_during_proven_sweep_is_quarantined_on_next_pass(quantity_context_database, monkeypatch):
    app, client = quantity_context_database
    response = client.post("/v4/execution-plans", json=core_plan())
    assert response.status_code == 201
    item_id = response.json()["item_acks"][0]["execution_plan_item_id"]
    factory = app.state.db_session_factory
    verify_proof = core_handoff_v4.persisted_core_plan_contract_ack

    def change_after_read(plan):
        proof = verify_proof(plan)
        assert proof is not None
        with factory() as writer:
            writer.get(ExecutionPlanItem, item_id).limit_price = Decimal(1)
            writer.commit()
        return proof

    with factory() as sweep, monkeypatch.context() as patch:
        patch.setattr(core_handoff_v4, "persisted_core_plan_contract_ack", change_after_read)
        assert core_handoff_v4.reconcile_unproven_legacy_core_buy_authority(
            db=sweep, runtime_mode="mock", settings=app.state.settings,
        ) == 0
    with factory() as sweep:
        assert core_handoff_v4.reconcile_unproven_legacy_core_buy_authority(
            db=sweep, runtime_mode="mock", settings=app.state.settings,
        ) == 1
    with factory() as verify:
        assert verify.get(ExecutionPlanItem, item_id).status == "contract_quarantined"
        assert verify.scalar(select(func.count()).select_from(BrokerOrder)) == 0


def test_legacy_inspection_locks_end_at_the_owned_sweep_boundary(quantity_context_database):
    app, client = quantity_context_database
    response = client.post("/v4/execution-plans", json=_plan_payload())
    assert response.status_code == 201
    item_id = response.json()["item_acks"][0]["execution_plan_item_id"]
    factory = app.state.db_session_factory
    with factory() as sweep, factory() as projection:
        assert core_handoff_v4.reconcile_unproven_legacy_core_buy_authority(
            db=sweep, runtime_mode="mock", settings=app.state.settings,
        ) == 0
        assert projection.get(ExecutionPlanItem, item_id, with_for_update={"nowait": True})
        projection.rollback()
        # A caller-owned transaction must keep its own uncommitted edits.
        audit = ExecutionPlanItemAudit(execution_plan_item_id=item_id, event_type="pending", source="test")
        sweep.add(audit)
        sweep.flush()
        audit_id = audit.id
        assert core_handoff_v4.reconcile_unproven_legacy_core_buy_authority(
            db=sweep, runtime_mode="mock", settings=app.state.settings,
        ) == 0
        sweep.refresh(audit)
        assert audit.event_type == "pending"
        assert projection.get(ExecutionPlanItemAudit, audit_id) is None
