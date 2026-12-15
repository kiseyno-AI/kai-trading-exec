"""Legacy entry fencing must not invert the position serializer's lock order."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from decimal import Decimal
import os
from threading import Event
from time import monotonic
from uuid import uuid4

import pytest
from sqlalchemy import event, func, select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.schema import CreateSchema, DropSchema

from app.core.config import Settings
from app.db.base import Base
from app.db.session import create_db_engine, create_session_factory
from app.models.runtime import (
    BrokerOrder, ExecutionJob, ExecutionPlanItem, ExecutionPosition,
)
from app.services import core_handoff_v4, execution_exposure
from app.services.core_revocation_exposure import serialized_revocation_exposure
from app.services.position_identity import build_position_identity
from test_core_buy_authority import _plan_item, _settings


@pytest.fixture
def exposure_lock_database():
    url = os.getenv("KAI_EXEC_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("KAI_EXEC_TEST_POSTGRES_URL is required for PostgreSQL exposure locks")
    parsed = make_url(url)
    if parsed.get_backend_name() != "postgresql" or not (parsed.database or "").endswith("_test"):
        pytest.fail("isolated PostgreSQL database must end with _test")
    admin = create_db_engine(Settings(database_url=url))
    schema = f"exposure_lock_{uuid4().hex[:12]}"
    with admin.begin() as connection:
        connection.execute(CreateSchema(schema))
    scoped_url = parsed.update_query_dict({
        "options": f"-csearch_path={schema} -clock_timeout=250ms -cstatement_timeout=5s",
    }).render_as_string(hide_password=False)
    settings = _settings().model_copy(update={"database_url": scoped_url})
    engine = create_db_engine(settings)
    factory = create_session_factory(engine)
    try:
        Base.metadata.create_all(engine)
        with factory() as setup:
            plan, buy = _plan_item(core_v4=False)
            buy.id = "legacy-buy"
            sell = ExecutionPlanItem(
                id="protective-sell", plan=plan, plan_item_index=1, symbol=buy.symbol,
                side="sell", intent="stop_sell", status="monitoring",
                trigger_price=Decimal("69000"), quantity_policy={"kind": "position"},
                provider="kis", venue="kis", asset_class="stock",
            )
            setup.add(plan)
            setup.flush()
            setup.add_all([
                ExecutionJob(id="entry-job", execution_plan_item_id=buy.id,
                             job_type="next_open_buy", status="running",
                             locked_at=datetime(2026, 9, 11, 0, 1, tzinfo=UTC)),
                ExecutionJob(id="protective-job", execution_plan_item_id=sell.id,
                             job_type="stop_sell", status="queued"),
            ])
            setup.commit()
        yield settings, factory
    finally:
        engine.dispose()
        with admin.begin() as connection:
            connection.execute(DropSchema(schema, cascade=True))
        admin.dispose()


@pytest.mark.parametrize("position_state", ["none", "flat", "held", "uncommitted_change"])
def test_legacy_fence_completes_while_real_position_serializer_is_held(exposure_lock_database, position_state):
    settings, factory = exposure_lock_database
    if position_state != "none":
        identity = build_position_identity(settings=settings, provider="kis", exchange="KRX")
        with factory() as setup:
            setup.add(ExecutionPosition(
                id="position", mode="live", symbol="005930", provider=identity.provider,
                account_scope=identity.account_scope, exchange=identity.exchange,
                quantity=3 if position_state == "held" else 0,
                average_price=Decimal("70000"),
            ))
            setup.commit()

    with factory() as serializer:
        owner_item = serializer.get(ExecutionPlanItem, "legacy-buy")
        with serialized_revocation_exposure(settings=settings, db=serializer, items=[owner_item]):
            assert serializer.scalar(text("""SELECT EXISTS (
                SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid()
                AND relation='execution_positions'::regclass
                AND mode='ExclusiveLock' AND granted)""")) is True
            if position_state == "uncommitted_change":
                serializer.execute(update(ExecutionPosition).where(
                    ExecutionPosition.id == "position",
                ).values(quantity=5))
            with factory() as dispatcher:
                assert core_handoff_v4.fence_unproven_legacy_core_buy_authority(
                    db=dispatcher, execution_plan_item_id="legacy-buy", settings=settings,
                ) is True
            if position_state == "uncommitted_change":
                serializer.commit()
            else:
                serializer.rollback()

    with factory() as verify:
        buy = verify.get(ExecutionPlanItem, "legacy-buy")
        expected = "manual_review_required" if position_state == "held" else "contract_quarantined"
        assert buy.status == buy.plan.status == expected
        entry_job = verify.get(ExecutionJob, "entry-job")
        assert entry_job.status == "revoked" and entry_job.locked_at is None
        sell = verify.get(ExecutionPlanItem, "protective-sell")
        assert sell.status == "monitoring" and sell.trigger_price == Decimal("69000")
        assert sell.quantity_policy == {"kind": "position"}
        assert verify.get(ExecutionJob, "protective-job").status == "queued"
        assert verify.scalar(select(func.count()).select_from(BrokerOrder)) == 0
        if position_state == "uncommitted_change":
            assert verify.get(ExecutionPosition, "position").quantity == 5


def test_default_exposure_check_retains_position_locking(exposure_lock_database):
    settings, factory = exposure_lock_database
    identity = build_position_identity(settings=settings, provider="kis", exchange="KRX")
    with factory() as setup:
        setup.add(ExecutionPosition(
            mode="live", symbol="005930", provider=identity.provider,
            account_scope=identity.account_scope, exchange=identity.exchange, quantity=3,
        ))
        setup.commit()
    with factory() as serializer:
        owner_item = serializer.get(ExecutionPlanItem, "legacy-buy")
        with serialized_revocation_exposure(settings=settings, db=serializer, items=[owner_item]):
            with factory() as checker, pytest.raises(DBAPIError) as error:
                item = checker.get(ExecutionPlanItem, "legacy-buy")
                execution_exposure.item_has_external_possible_exposure(
                    db=checker, plan=item.plan, item=item, settings=settings,
                )
            assert error.value.orig.sqlstate == "55P03"
            serializer.rollback()


def test_legacy_fence_releases_item_to_waiting_position_serializer(exposure_lock_database):
    settings, factory = exposure_lock_database
    positions_owned, request_item, before_position_read, continue_position_read = (
        Event(), Event(), Event(), Event()
    )
    owner_pid = []
    engine = factory.kw["bind"]

    def pause_fence_position_read(_connection, _cursor, statement, _parameters, _context, _many):
        if statement.lstrip().startswith("SELECT") and "FROM execution_positions" in statement:
            before_position_read.set()
            assert continue_position_read.wait(timeout=5)

    def serialize_then_request_item():
        with factory() as owner:
            owner.execute(text("SET LOCAL lock_timeout='4s'"))
            item = owner.get(ExecutionPlanItem, "legacy-buy")
            with serialized_revocation_exposure(settings=settings, db=owner, items=[item]):
                assert owner.scalar(text("""SELECT EXISTS (
                    SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid()
                    AND relation='execution_positions'::regclass
                    AND mode='ExclusiveLock' AND granted)""")) is True
                owner_pid.append(owner.scalar(text("SELECT pg_backend_pid()")))
                positions_owned.set()
                assert request_item.wait(timeout=5)
                owner.refresh(item, with_for_update=True)
                status = item.status
                owner.rollback()
                return status

    def fence():
        assert positions_owned.wait(timeout=5)
        with factory() as dispatcher:
            return core_handoff_v4.fence_unproven_legacy_core_buy_authority(
                db=dispatcher, execution_plan_item_id="legacy-buy", settings=settings,
            )

    event.listen(engine, "before_cursor_execute", pause_fence_position_read)
    try:
        with ThreadPoolExecutor(max_workers=2) as workers:
            serializer = workers.submit(serialize_then_request_item)
            dispatcher = workers.submit(fence)
            try:
                assert before_position_read.wait(timeout=5)
                request_item.set()
                # Observe the real queue, rather than assuming a thread has
                # reached its row lock after an arbitrary delay.
                with factory() as observer:
                    deadline = monotonic() + 2
                    while monotonic() < deadline:
                        if observer.scalar(text("SELECT cardinality(pg_blocking_pids(:pid)) > 0"),
                                           {"pid": owner_pid[0]}):
                            break
                    else:
                        pytest.fail("position serializer did not wait for the fence's item lock")
                continue_position_read.set()
                assert dispatcher.result(timeout=5) is True
                assert serializer.result(timeout=5) == "contract_quarantined"
            finally:
                request_item.set()
                continue_position_read.set()
    finally:
        event.remove(engine, "before_cursor_execute", pause_fence_position_read)
