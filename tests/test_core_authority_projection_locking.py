"""Market authority projection must not invert parent-first recovery locks."""

from datetime import UTC, datetime, timedelta
import os
from uuid import uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.schema import CreateSchema, DropSchema

from app.core.config import Settings
from app.db.base import Base
from app.db.session import create_db_engine, create_session_factory
from app.models.runtime import (
    BrokerOrder,
    CoreBuyAuthorityState,
    ExecutionPlan,
    ExecutionPlanItem,
    ExecutionPlanItemAudit,
)
from app.services.core_buy_authority import apply_core_buy_authority_observation
from test_core_buy_authority import _command, _plan_item, _settings


@pytest.fixture
def authority_lock_database():
    url = os.getenv("KAI_EXEC_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("KAI_EXEC_TEST_POSTGRES_URL is required for PostgreSQL authority locks")
    parsed = make_url(url)
    if parsed.get_backend_name() != "postgresql" or not (parsed.database or "").endswith("_test"):
        pytest.fail("isolated PostgreSQL database must end with _test")
    admin = create_db_engine(Settings(database_url=url))
    schema = f"authority_lock_{uuid4().hex[:12]}"
    with admin.begin() as connection:
        connection.execute(CreateSchema(schema))
    scoped_url = parsed.update_query_dict({
        "options": f"-csearch_path={schema} -clock_timeout=500ms -cstatement_timeout=5s",
    }).render_as_string(hide_password=False)
    settings = _settings().model_copy(update={"database_url": scoped_url})
    engine = create_db_engine(settings)
    try:
        Base.metadata.create_all(engine)
        yield settings, create_session_factory(engine)
    finally:
        engine.dispose()
        with admin.begin() as connection:
            connection.execute(DropSchema(schema, cascade=True))
        admin.dispose()


@pytest.mark.parametrize("action", ["block_new_buy", "allow"])
def test_projection_finishes_while_recovery_owns_parent_plan(authority_lock_database, action):
    settings, factory = authority_lock_database
    observed_at = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item(intent="intraday_watch_buy", status="watch_monitoring_active")
    with factory() as setup:
        setup.add(plan)
        setup.commit()
        plan_id, item_id = plan.id, item.id
        if action == "allow":
            apply_core_buy_authority_observation(
                settings=settings, db=setup,
                command=_command(action="block_new_buy", source_observed_at=observed_at,
                                 evaluated_at=observed_at),
                now=observed_at,
            )
            observed_at += timedelta(seconds=1)
    command = _command(action=action, source_observed_at=observed_at, evaluated_at=observed_at)

    with factory() as recovery, factory() as projection:
        # Recovery/revocation owns the parent before requesting its child. The
        # market worker must not wait for that parent while holding the child table.
        recovery.scalar(select(ExecutionPlan).where(ExecutionPlan.id == plan_id).with_for_update())
        acknowledgement = apply_core_buy_authority_observation(
            settings=settings, db=projection, command=command, now=observed_at,
        )
        assert acknowledgement.status == "applied"
        assert acknowledgement.changed_item_count == 1
        assert acknowledgement.fence_active is (action == "block_new_buy")
        assert acknowledgement.projection_pending is False
        assert recovery.scalar(select(ExecutionPlanItem.id).where(
            ExecutionPlanItem.id == item_id,
        ).with_for_update(nowait=True)) == item_id
        recovery.rollback()

    with factory() as verify:
        state = verify.scalar(select(CoreBuyAuthorityState))
        current = verify.get(ExecutionPlanItem, item_id)
        assert state.last_observation_id == command.observation_id
        assert state.projection_pending is False
        assert state.fence_active is (action == "block_new_buy")
        assert current.status == "watch_monitoring_active"
        assert current.risk_context["core_buy_authority"]["action"] == (
            "block_new_buy" if action == "block_new_buy" else "recovered"
        )
        audit_event = "core_buy_authority_blocked" if action == "block_new_buy" else "core_buy_authority_recovered"
        assert verify.scalar(select(func.count()).select_from(ExecutionPlanItemAudit).where(
            ExecutionPlanItemAudit.event_type == audit_event,
        )) == 1
        assert verify.scalar(select(func.count()).select_from(BrokerOrder)) == 0


def test_busy_child_keeps_durable_fence_until_normal_projection_retry(authority_lock_database):
    settings, factory = authority_lock_database
    observed_at = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item(intent="intraday_watch_buy", status="watch_monitoring_active")
    with factory() as setup:
        setup.add(plan)
        setup.commit()
        item_id = item.id
    command = _command(action="block_new_buy", source_observed_at=observed_at, evaluated_at=observed_at)

    with factory() as child_owner:
        child_owner.scalar(select(ExecutionPlanItem).where(
            ExecutionPlanItem.id == item_id,
        ).with_for_update())
        with factory() as projection, pytest.raises(DBAPIError) as error:
            apply_core_buy_authority_observation(
                settings=settings, db=projection, command=command, now=observed_at,
            )
        assert error.value.orig.sqlstate == "55P03"
        with factory() as verify:
            state = verify.scalar(select(CoreBuyAuthorityState))
            assert state.fence_active is True
            assert state.projection_pending is True
            assert verify.get(ExecutionPlanItem, item_id).risk_context.get("core_buy_authority") is None
        child_owner.rollback()

    with factory() as retry:
        acknowledgement = apply_core_buy_authority_observation(
            settings=settings, db=retry, command=command, now=observed_at,
        )
        assert acknowledgement.status == "duplicate"
        assert acknowledgement.fence_active is True
        assert acknowledgement.projection_pending is False
        assert retry.scalar(select(func.count()).select_from(ExecutionPlanItemAudit)) == 1
        assert retry.scalar(select(func.count()).select_from(BrokerOrder)) == 0


def test_repeated_block_and_recovery_ignore_unrelated_locked_history(authority_lock_database):
    settings, factory = authority_lock_database
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item(status="watch_monitoring_active")
    old_plan, old_item = _plan_item(status="watch_monitoring_pending")
    old_plan.market_date -= timedelta(days=1)
    old_plan.external_plan_id = "prior-session"
    with factory() as db, factory() as owner:
        db.add_all([plan, old_plan])
        db.commit()

        def apply(offset, action):
            at = now + timedelta(seconds=offset)
            return apply_core_buy_authority_observation(
                settings=settings, db=db, now=at,
                command=_command(action=action, source_observed_at=at, evaluated_at=at),
            )

        first = apply(0, "block_new_buy")
        assert first.changed_item_count == 1
        owner.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.id == item.id).with_for_update())
        assert apply(1, "block_new_buy").changed_item_count == 0
        owner.rollback()
        owner.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.id == old_item.id).with_for_update())
        recovered = apply(2, "allow")
        assert recovered.changed_item_count == 1
        assert not recovered.fence_active and not recovered.projection_pending
        assert "core_buy_authority" not in old_item.risk_context


def test_busy_late_item_cannot_erase_the_latest_block_watermark(authority_lock_database):
    settings, factory = authority_lock_database
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item(status="watch_monitoring_pending")
    with factory() as db, factory() as owner:
        apply_core_buy_authority_observation(
            settings=settings, db=db, now=now,
            command=_command(action="block_new_buy", source_observed_at=now, evaluated_at=now),
        )
        db.add(plan)
        db.commit()
        owner.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.id == item.id).with_for_update())
        latest = now + timedelta(seconds=10)
        blocked = _command(action="block_new_buy", source_observed_at=latest, evaluated_at=latest)
        with pytest.raises(DBAPIError) as error:
            apply_core_buy_authority_observation(settings=settings, db=db, command=blocked, now=latest)
        assert error.value.orig.sqlstate == "55P03"
        db.rollback()
        owner.rollback()
        state = db.scalar(select(CoreBuyAuthorityState))
        assert state.fence_active and state.projection_pending
        assert state.last_observation_id == blocked.observation_id
        assert state.last_block_source_observed_at == latest
        stale = _command(action="allow", source_observed_at=now + timedelta(seconds=5),
                         evaluated_at=latest + timedelta(seconds=1))
        ack = apply_core_buy_authority_observation(
            settings=settings, db=db, now=stale.evaluated_at, command=stale,
        )
        assert ack.status == "rejected_stale" and ack.fence_active


def test_market_change_does_not_wait_for_unrelated_account_or_venue(authority_lock_database):
    settings, factory = authority_lock_database
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item()
    us_plan, us = _plan_item(exchange="NASD", currency="USD")
    legacy_plan, legacy = _plan_item(core_v4=False)
    with factory() as db, factory() as owner:
        db.add_all([plan, us_plan, legacy_plan])
        db.commit()
        owner.scalars(select(ExecutionPlanItem).where(
            ExecutionPlanItem.id.in_([us.id, legacy.id]),
        ).with_for_update()).all()
        ack = apply_core_buy_authority_observation(
            settings=settings, db=db, now=now,
            command=_command(action="block_new_buy", source_observed_at=now, evaluated_at=now),
        )
        assert ack.changed_item_count == 1 and ack.fence_active
        assert item.risk_context["core_buy_authority"]["action"] == "block_new_buy"
