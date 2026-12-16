from __future__ import annotations

import copy
from datetime import UTC, date, datetime, timedelta
from functools import partial
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest
from pydantic import ValidationError
from sqlalchemy import event, select

from app.api.schemas.buy_authority import (
    CoreBuyAuthorityObservationV1,
    core_buy_authority_material_fingerprint,
)
from app.core.config import Settings
from app.db.base import Base
from app.db.session import create_db_engine, create_session_factory
from app.models.runtime import (
    CoreBuyAuthorityObservation,
    CoreBuyAuthorityState,
    ExecutionPlan,
    ExecutionPlanItem,
)
from app.services.core_buy_authority import (
    CoreBuyAuthorityConflictError,
    _project_scope,
    apply_core_buy_authority_observation,
    core_buy_authority_block_reason,
    project_plan_item_for_core_buy_authority,
)
from app.services.execution_account_route import bind_kis_account_route
from app.services.monitoring import expire_prior_market_date_unfilled_watch_buys


def _settings(**updates: object) -> Settings:
    return Settings(
        database_url="sqlite:///:memory:",
        runtime_mode="live",
        runtime_broker_provider="kis",
        execution_position_account_scope="primary-kis-live",
        kis_account_number="12345678",
        kis_account_product_code="01",
        hourly_plan_judgment_recovery_required_healthy_observations=2,
        hourly_plan_judgment_recovery_cooldown_seconds=0,
        hourly_plan_judgment_recovery_min_observation_interval_seconds=1,
        **updates,
    )


def _payload(
    *,
    action: str,
    source_observed_at: datetime | None,
    evaluated_at: datetime,
    reason_codes: list[str] | None = None,
    market_date: date = date(2026, 9, 11),
    breadth_fingerprints: dict[str, str] | None = None,
) -> dict[str, object]:
    market_evidence = [
        {
            "market": market,
            "status": "available" if source_observed_at else "unavailable",
            "authoritative": source_observed_at is not None,
            "action": "allow" if action == "allow" else "block_new_buy",
            "observed_at": source_observed_at,
            "reason_code": "normal" if action == "allow" else "risk_off",
            **({"breadth_fingerprint": breadth_fingerprints[market]} if breadth_fingerprints else {}),
        }
        for market in ("KOSPI", "KOSDAQ")
    ]
    body: dict[str, object] = {
        "schema_version": "core_exec_buy_authority_observation_v1",
        "authority_schema_version": "current_live_market_buy_authority_v1",
        "source": "current_market_snapshot_cache",
        "scope": {
            "provider": "kis",
            "market": "KRX",
            "currency": "KRW",
            "runtime_mode": "live",
            "account_reference": "KIS:12345678-01",
        },
        "market_date": market_date,
        "evaluated_at": evaluated_at,
        "source_observed_at": source_observed_at,
        "action": action,
        "authoritative": source_observed_at is not None,
        "source_status": "available" if source_observed_at else "unavailable",
        "reason_codes": reason_codes or (["normal"] if action == "allow" else ["risk_off"]),
        "required_markets": ["KOSPI", "KOSDAQ"],
        "market_evidence": market_evidence,
    }
    fingerprint = core_buy_authority_material_fingerprint(body)
    body["material_fingerprint"] = fingerprint
    body["observation_id"] = f"buy-authority-v1:{fingerprint}"
    return body


def _command(**kwargs: object) -> CoreBuyAuthorityObservationV1:
    return CoreBuyAuthorityObservationV1.model_validate(_payload(**kwargs))


def _market_command(*, observed: dict[str, datetime], evaluated_at: datetime,
                    blocked_market: str | None = None,
                    per_market: bool = False,
                    breadth_fingerprints: dict[str, str] | None = None) -> CoreBuyAuthorityObservationV1:
    payload = _payload(
        action="block_new_buy" if blocked_market else "allow",
        source_observed_at=min(observed.values()), evaluated_at=evaluated_at,
        breadth_fingerprints=breadth_fingerprints,
    )
    if per_market:
        payload["market_policy"] = "observed_only_per_market_v1"
    for evidence in payload["market_evidence"]:
        evidence["observed_at"] = observed[evidence["market"]]
        evidence["action"] = "block_new_buy" if evidence["market"] == blocked_market else "allow"
    fingerprint = core_buy_authority_material_fingerprint(payload)
    payload.update(material_fingerprint=fingerprint, observation_id=f"buy-authority-v1:{fingerprint}")
    return CoreBuyAuthorityObservationV1.model_validate(payload)


def _db(settings: Settings):
    engine = create_db_engine(settings)
    Base.metadata.create_all(engine)
    return engine, create_session_factory(engine)


def _plan_item(
    *,
    mode: str = "live",
    exchange: str = "KRX",
    currency: str = "KRW",
    core_v4: bool = True,
    status: str = "next_open_buy_scheduled",
    intent: str = "next_open_buy",
) -> tuple[ExecutionPlan, ExecutionPlanItem]:
    route_settings = _settings()
    risk_context, quantity_policy = bind_kis_account_route(
        settings=route_settings,
        provider="kis",
        risk_context={
            "exchange": exchange,
            "currency": currency,
            "account_reference": "KIS:12345678-01",
            **(
                {
                    "_core_v4_contract_binding": {
                        "version": "core-v4-persisted-binding-v1",
                    }
                }
                if core_v4
                else {}
            ),
        },
        quantity_policy=None,
    )
    plan = ExecutionPlan(
        external_plan_id=f"plan-{mode}-{exchange}-{currency}-{core_v4}",
        source="kai-trading-core",
        market_date=date(2026, 9, 11),
        mode=mode,
        status="accepted",
    )
    item = ExecutionPlanItem(
        plan=plan,
        symbol="005930" if exchange == "KRX" else "AAPL",
        side="buy",
        intent=intent,
        status=status,
        provider="kis",
        venue="kis",
        asset_class="stock" if exchange == "KRX" else "us_equity",
        risk_context=risk_context,
        quantity_policy=quantity_policy,
    )
    return plan, item


def test_observation_contract_binds_canonical_material() -> None:
    observed_at = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    payload = _payload(
        action="allow",
        source_observed_at=observed_at,
        evaluated_at=observed_at + timedelta(seconds=1),
    )

    command = CoreBuyAuthorityObservationV1.model_validate(payload)

    assert command.material_fingerprint == core_buy_authority_material_fingerprint(payload)
    assert (
        command.material_fingerprint
        == "b26f85f5a98bcdd767a05e8a5b537994f58fd6705f53e09b66f07673841b94e8"
    )
    tampered = {**payload, "reason_codes": ["tampered"]}
    with pytest.raises(ValidationError, match="material fingerprint mismatch"):
        CoreBuyAuthorityObservationV1.model_validate(tampered)

    future_market = copy.deepcopy(payload)
    future_market["market_evidence"][1]["observed_at"] = (  # type: ignore[index]
        observed_at + timedelta(hours=1)
    )
    future_market["source_observed_at"] = observed_at
    future_fingerprint = core_buy_authority_material_fingerprint(future_market)
    future_market["material_fingerprint"] = future_fingerprint
    future_market["observation_id"] = f"buy-authority-v1:{future_fingerprint}"
    with pytest.raises(
        ValidationError,
        match="evaluated_at must not precede market evidence",
    ):
        CoreBuyAuthorityObservationV1.model_validate(future_market)

    offset_equivalent = copy.deepcopy(payload)
    seoul = ZoneInfo("Asia/Seoul")
    offset_equivalent["evaluated_at"] = (observed_at + timedelta(seconds=1)).astimezone(
        seoul
    )
    offset_equivalent["source_observed_at"] = observed_at.astimezone(seoul)
    offset_equivalent["market_evidence"] = [
        {**item, "observed_at": observed_at.astimezone(seoul)}
        for item in payload["market_evidence"]  # type: ignore[union-attr]
    ]
    assert (
        core_buy_authority_material_fingerprint(offset_equivalent)
        == command.material_fingerprint
    )


def test_block_projects_only_exact_core_v4_krx_scope() -> None:
    settings = _settings()
    engine, session_factory = _db(settings)
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    matching_plan, matching = _plan_item()
    us_plan, us_item = _plan_item(exchange="NASD", currency="USD")
    paper_plan, paper_item = _plan_item(mode="paper")
    legacy_plan, legacy_item = _plan_item(core_v4=False)
    watch_plan, watch_item = _plan_item(intent="intraday_watch_buy")
    watch_plan.external_plan_id = "intraday-watch-plan"
    with session_factory() as db:
        db.add_all([matching_plan, us_plan, paper_plan, legacy_plan, watch_plan])
        db.commit()

        ack = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="block_new_buy",
                source_observed_at=now,
                evaluated_at=now,
            ),
            now=now,
        )

        assert ack.status == "applied"
        assert ack.fence_active is True
        db.refresh(matching)
        db.refresh(us_item)
        db.refresh(paper_item)
        db.refresh(legacy_item)
        db.refresh(watch_item)
        assert matching.status == "next_open_buy_scheduled"
        assert matching.risk_context["core_buy_authority"]["action"] == "block_new_buy"
        assert us_item.status == "next_open_buy_scheduled"
        assert paper_item.status == "next_open_buy_scheduled"
        assert legacy_item.status == "next_open_buy_scheduled"
        assert watch_item.status == "next_open_buy_scheduled"
        assert watch_item.risk_context["core_buy_authority"]["action"] == "block_new_buy"
    engine.dispose()


def test_core_buy_authority_blocks_submission_without_expiring_watch_items() -> None:
    settings = _settings()
    engine, session_factory = _db(settings)
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item(
        intent="intraday_watch_buy",
        status="watch_monitoring_active",
    )
    with session_factory() as db:
        db.add(plan)
        db.commit()

        ack = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="block_new_buy",
                source_observed_at=now,
                evaluated_at=now,
            ),
            now=now,
        )

        db.refresh(item)
        assert ack.fence_active is True
        assert item.status == "watch_monitoring_active"
        assert item.risk_context["core_buy_authority"]["action"] == "block_new_buy"
        assert core_buy_authority_block_reason(
            settings=settings,
            db=db,
            plan_item=item,
            now=now,
        ) == "core_buy_authority_blocked"
    engine.dispose()


def test_block_projection_does_not_hydrate_terminal_plan_payloads() -> None:
    settings = _settings()
    engine, session_factory = _db(settings)
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    active_plan, active_item = _plan_item(status="watch_monitoring_active")
    terminal_plan, terminal_item = _plan_item(status="manual_review_required")
    terminal_plan.external_plan_id = "terminal-plan-history"
    terminal_item.symbol = "000660"

    with session_factory() as db:
        db.add_all([active_plan, terminal_plan])
        db.commit()
        active_item_id = active_item.id
        terminal_item_id = terminal_item.id

    loaded_item_ids: set[str] = set()

    def record_loaded_item(item: ExecutionPlanItem, _context: object) -> None:
        loaded_item_ids.add(item.id)

    event.listen(ExecutionPlanItem, "load", record_loaded_item)
    try:
        with session_factory() as db:
            ack = apply_core_buy_authority_observation(
                settings=settings,
                db=db,
                command=_command(
                    action="block_new_buy",
                    source_observed_at=now,
                    evaluated_at=now,
                ),
                now=now,
            )
    finally:
        event.remove(ExecutionPlanItem, "load", record_loaded_item)

    assert ack.changed_item_count == 1
    assert active_item_id in loaded_item_ids
    assert terminal_item_id not in loaded_item_ids

    with session_factory() as db:
        assert db.get(ExecutionPlanItem, active_item_id).status == "watch_monitoring_active"
        assert (
            db.get(ExecutionPlanItem, terminal_item_id).status
            == "manual_review_required"
        )
    engine.dispose()


def test_projection_keeps_authority_metadata_current_on_terminal_history() -> None:
    settings = _settings()
    engine, session_factory = _db(settings)
    blocked_at = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    observed_at = blocked_at + timedelta(seconds=2)
    terminal_plan, terminal_item = _plan_item(status="manual_review_required")
    terminal_item.risk_context = {
        **terminal_item.risk_context,
        "core_buy_authority": {
            "schema_version": "core_buy_authority_projection_v1",
            "source": "core_live_market_buy_authority",
            "action": "recovered",
            "observation_id": "buy-authority-v1:prior-cycle",
            "recovery": {"status": "resumed", "healthy_observation_count": 2},
        },
    }

    with session_factory() as db:
        db.add(terminal_plan)
        db.commit()
        terminal_item_id = terminal_item.id

        blocked = _command(
            action="block_new_buy",
            source_observed_at=blocked_at,
            evaluated_at=blocked_at,
        )
        block_ack = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=blocked,
            now=blocked_at,
        )

        db.refresh(terminal_item)
        projection = terminal_item.risk_context["core_buy_authority"]
        assert block_ack.changed_item_count == 1
        assert terminal_item.status == "manual_review_required"
        assert projection["action"] == "block_new_buy"
        assert projection["observation_id"] == blocked.observation_id
        assert projection["recovery"]["status"] == "blocked"

        apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="allow",
                source_observed_at=observed_at,
                evaluated_at=observed_at,
            ),
            now=observed_at,
        )

        db.expire_all()
        terminal_item = db.get(ExecutionPlanItem, terminal_item_id)
        assert terminal_item is not None
        recovery = terminal_item.risk_context["core_buy_authority"]["recovery"]
        assert recovery["status"] == "resumed"
        assert recovery["healthy_observation_count"] == 1
    engine.dispose()


def test_duplicate_observation_does_not_advance_recovery_streak() -> None:
    settings = _settings()
    engine, session_factory = _db(settings)
    blocked_at = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    healthy_at = blocked_at + timedelta(seconds=2)
    with session_factory() as db:
        apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="block_new_buy",
                source_observed_at=blocked_at,
                evaluated_at=blocked_at,
            ),
            now=blocked_at,
        )
        healthy = _command(
            action="allow",
            source_observed_at=healthy_at,
            evaluated_at=healthy_at,
        )
        first = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=healthy,
            now=healthy_at,
        )
        duplicate = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=healthy,
            now=healthy_at + timedelta(seconds=30),
        )

        assert first.healthy_observation_count == 1
        assert duplicate.status == "duplicate"
        assert duplicate.healthy_observation_count == 1
        assert duplicate.fence_active is False
        assert db.scalar(select(CoreBuyAuthorityObservation).where(
            CoreBuyAuthorityObservation.observation_id == healthy.observation_id
        )) is not None
    engine.dispose()


def test_same_fresh_source_with_new_observation_id_preserves_recovery_streak() -> None:
    settings = _settings()
    engine, session_factory = _db(settings)
    blocked_at = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    healthy_at = blocked_at + timedelta(seconds=2)
    with session_factory() as db:
        apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="block_new_buy",
                source_observed_at=blocked_at,
                evaluated_at=blocked_at,
            ),
            now=blocked_at,
        )
        first = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="allow",
                source_observed_at=healthy_at,
                evaluated_at=healthy_at,
            ),
            now=healthy_at,
        )
        same_source = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="allow",
                source_observed_at=healthy_at,
                evaluated_at=healthy_at + timedelta(seconds=1),
            ),
            now=healthy_at + timedelta(seconds=1),
        )

        assert first.healthy_observation_count == 1
        assert same_source.status == "applied"
        assert same_source.healthy_observation_count == 1
        assert same_source.fence_active is False
    engine.dispose()


def test_duplicate_allow_is_rejected_after_its_source_becomes_stale() -> None:
    settings = _settings(core_buy_authority_max_observation_age_seconds=60)
    engine, session_factory = _db(settings)
    observed_at = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    command = _command(
        action="allow",
        source_observed_at=observed_at,
        evaluated_at=observed_at,
    )
    with session_factory() as db:
        accepted = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=command,
            now=observed_at,
        )
        stale_duplicate = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=command,
            now=observed_at + timedelta(seconds=61),
        )

        assert accepted.fence_active is False
        assert stale_duplicate.status == "rejected_stale"
        assert stale_duplicate.fence_active is True
        state = db.scalar(select(CoreBuyAuthorityState))
        assert state is not None
        assert state.fence_active is True
        assert state.delivery_status == "rejected_stale"
    engine.dispose()


def test_regressed_source_watermark_fails_closed() -> None:
    settings = _settings()
    engine, session_factory = _db(settings)
    observed_at = datetime(2026, 9, 11, 0, 2, tzinfo=UTC)
    with session_factory() as db:
        accepted = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="allow",
                source_observed_at=observed_at,
                evaluated_at=observed_at,
            ),
            now=observed_at,
        )
        regressed = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="allow",
                source_observed_at=observed_at - timedelta(seconds=1),
                evaluated_at=observed_at + timedelta(seconds=1),
            ),
            now=observed_at + timedelta(seconds=1),
        )

        assert accepted.fence_active is False
        assert regressed.status == "rejected_stale"
        assert regressed.fence_active is True
        assert regressed.accepted_source_observed_at == observed_at
        state = db.scalar(select(CoreBuyAuthorityState))
        assert state is not None
        assert state.delivery_status == "rejected_stale"
        assert state.context["freshness_failure"] == "source_observation_regressed"
    engine.dispose()


def test_future_block_never_poison_trusted_recovery_watermark() -> None:
    settings = _settings()
    engine, session_factory = _db(settings)
    received_at = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    future_at = datetime(2099, 9, 11, 0, 1, tzinfo=UTC)
    with session_factory() as db:
        blocked = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="block_new_buy",
                source_observed_at=future_at,
                evaluated_at=future_at,
                market_date=date(2099, 9, 11),
            ),
            now=received_at,
        )
        healthy_at = received_at + timedelta(seconds=2)
        healthy = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="allow",
                source_observed_at=healthy_at,
                evaluated_at=healthy_at,
            ),
            now=healthy_at,
        )

        assert blocked.fence_active is True
        assert healthy.status == "applied"
        assert healthy.healthy_observation_count == 1
        state = db.scalar(select(CoreBuyAuthorityState))
        assert state is not None
        assert state.source_observed_at.replace(tzinfo=UTC) == healthy_at
        assert state.context["freshness_failure"] is None
    engine.dispose()


def test_recovery_rejects_allow_evidence_that_predates_latest_block() -> None:
    settings = _settings()
    engine, session_factory = _db(settings)
    base = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    with session_factory() as db:
        initial = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="allow",
                source_observed_at=base,
                evaluated_at=base,
            ),
            now=base,
        )
        assert initial.fence_active is False

        blocked_at = base + timedelta(seconds=10)
        apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="block_new_buy",
                source_observed_at=blocked_at,
                evaluated_at=blocked_at,
            ),
            now=blocked_at,
        )

        for source_offset, received_offset in ((5, 11), (7, 12)):
            rejected = apply_core_buy_authority_observation(
                settings=settings,
                db=db,
                command=_command(
                    action="allow",
                    source_observed_at=base + timedelta(seconds=source_offset),
                    evaluated_at=base + timedelta(seconds=received_offset),
                ),
                now=base + timedelta(seconds=received_offset),
            )
            assert rejected.status == "rejected_stale"
            assert rejected.fence_active is True
            assert rejected.healthy_observation_count == 0

        for source_offset in (14, 16):
            recovered = apply_core_buy_authority_observation(
                settings=settings,
                db=db,
                command=_command(
                    action="allow",
                    source_observed_at=base + timedelta(seconds=source_offset),
                    evaluated_at=base + timedelta(seconds=source_offset),
                ),
                now=base + timedelta(seconds=source_offset),
            )

        assert recovered.fence_active is False

    engine.dispose()


def test_duplicate_retries_incomplete_two_phase_projection() -> None:
    settings = _settings()
    engine, session_factory = _db(settings)
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item(status="watch_monitoring_active")
    command = _command(
        action="block_new_buy",
        source_observed_at=now,
        evaluated_at=now,
    )
    with session_factory() as db:
        db.add(plan)
        db.commit()
        with patch(
            "app.services.core_buy_authority._project_scope",
            side_effect=RuntimeError("projection interrupted"),
        ):
            with pytest.raises(RuntimeError, match="projection interrupted"):
                apply_core_buy_authority_observation(
                    settings=settings,
                    db=db,
                    command=command,
                    now=now,
                )

        db.expire_all()
        pending = db.scalar(select(CoreBuyAuthorityState))
        assert pending is not None and pending.projection_pending is True
        assert item.status == "watch_monitoring_active"

        retried = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=command,
            now=now + timedelta(seconds=1),
        )

        assert retried.status == "duplicate"
        assert retried.projection_pending is False
        db.refresh(item)
        assert item.status == "watch_monitoring_active"
    engine.dispose()


def test_superseded_observation_cannot_project_over_newer_scope_state() -> None:
    settings = _settings()
    engine, session_factory = _db(settings)
    blocked_at = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item(status="watch_monitoring_active")
    stale_block = _command(
        action="block_new_buy",
        source_observed_at=blocked_at,
        evaluated_at=blocked_at,
    )
    with session_factory() as db:
        db.add(plan)
        db.commit()
        with patch(
            "app.services.core_buy_authority._project_scope",
            side_effect=RuntimeError("pause stale projection"),
        ):
            with pytest.raises(RuntimeError, match="pause stale projection"):
                apply_core_buy_authority_observation(
                    settings=settings,
                    db=db,
                    command=stale_block,
                    now=blocked_at,
                )

        newer_at = blocked_at + timedelta(seconds=2)
        newer = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="allow",
                source_observed_at=newer_at,
                evaluated_at=newer_at,
            ),
            now=newer_at,
        )
        state = db.scalar(select(CoreBuyAuthorityState))
        assert state is not None
        assert state.last_observation_id == newer.observation_id
        assert state.projection_pending is False

        changed = _project_scope(
            settings=settings,
            db=db,
            state_scope_fingerprint=state.scope_fingerprint,
            mode="block",
            command=stale_block,
            now=newer_at + timedelta(seconds=1),
        )

        assert changed == 0
        db.refresh(item)
        db.refresh(state)
        assert item.status == "watch_monitoring_active"
        assert state.last_observation_id == newer.observation_id
        assert state.projection_pending is False
    engine.dispose()


@pytest.mark.parametrize(
    "initial_status",
    ["watch_monitoring_active", "watch_sizing_pending"],
)
def test_one_advancing_core_allow_recovers_before_legacy_hourly_cooldown(
    initial_status: str,
) -> None:
    settings = _settings().model_copy(update={
        "hourly_plan_judgment_recovery_cooldown_seconds": 900,
        "hourly_plan_judgment_recovery_min_observation_interval_seconds": 300,
    })
    engine, session_factory = _db(settings)
    blocked_at = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item(status=initial_status)
    with session_factory() as db:
        db.add(plan)
        db.commit()
        apply_core_buy_authority_observation(
            settings=settings, db=db,
            command=_command(action="block_new_buy", source_observed_at=blocked_at,
                             evaluated_at=blocked_at), now=blocked_at,
        )
        healthy_at = blocked_at + timedelta(seconds=30)
        recovered = apply_core_buy_authority_observation(
            settings=settings, db=db,
            command=_command(action="allow", source_observed_at=healthy_at,
                             evaluated_at=healthy_at), now=healthy_at,
        )
        assert recovered.fence_active is False
        assert recovered.projection_pending is False
        assert recovered.healthy_observation_count == 1
        db.refresh(item)
        assert item.status == initial_status
        assert core_buy_authority_block_reason(
            settings=settings, db=db, plan_item=item, now=healthy_at,
        ) is None
    engine.dispose()


def test_recovery_uses_each_market_clock_instead_of_oldest_source_or_receipt() -> None:
    settings = _settings()
    engine, session_factory = _db(settings)
    base = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    with session_factory() as db:
        block = _market_command(
            observed={"KOSPI": base, "KOSDAQ": base + timedelta(seconds=150)},
            evaluated_at=base + timedelta(seconds=160), blocked_market="KOSDAQ",
        )
        apply_core_buy_authority_observation(
            settings=settings, db=db, command=block, now=base + timedelta(seconds=170),
        )
        recovered = apply_core_buy_authority_observation(
            settings=settings, db=db,
            command=_market_command(
                observed={"KOSPI": base, "KOSDAQ": base + timedelta(seconds=180)},
                evaluated_at=base + timedelta(seconds=185),
            ), now=base + timedelta(seconds=190),
        )
        assert recovered.status == "applied"
        assert recovered.fence_active is False
        assert recovered.accepted_source_observed_at == base
    engine.dispose()


def test_newly_available_market_recovers_with_unchanged_fresh_healthy_peer() -> None:
    settings = _settings()
    engine, session_factory = _db(settings)
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    payload = _payload(action="block_new_buy", source_observed_at=None, evaluated_at=now)
    payload["market_evidence"][0].update(
        status="available", authoritative=True, action="allow", observed_at=now, reason_code="normal",
    )
    fingerprint = core_buy_authority_material_fingerprint(payload)
    payload.update(material_fingerprint=fingerprint, observation_id=f"buy-authority-v1:{fingerprint}")
    with session_factory() as db:
        apply_core_buy_authority_observation(
            settings=settings, db=db, command=CoreBuyAuthorityObservationV1.model_validate(payload), now=now,
        )
        recovered = apply_core_buy_authority_observation(
            settings=settings, db=db,
            command=_market_command(
                observed={"KOSPI": now, "KOSDAQ": now + timedelta(seconds=10)},
                evaluated_at=now + timedelta(seconds=10),
            ), now=now + timedelta(seconds=10),
        )
        assert recovered.status == "applied"
        assert recovered.fence_active is False
    engine.dispose()


@pytest.mark.parametrize("changed", [False, True])
@pytest.mark.parametrize("later_evaluation", [False, True])
def test_same_time_core_recovery_requires_changed_material_and_later_evaluation(changed, later_evaluation):
    settings = _settings()
    engine, session_factory = _db(settings)
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    observed = {"KOSPI": now, "KOSDAQ": now}
    with session_factory() as db:
        apply_core_buy_authority_observation(
            settings=settings, db=db,
            command=_market_command(observed=observed, evaluated_at=now + timedelta(seconds=10),
                                    blocked_market="KOSDAQ", breadth_fingerprints={"KOSPI": "a" * 64, "KOSDAQ": "b" * 64}),
            now=now + timedelta(seconds=10),
        )
        result = apply_core_buy_authority_observation(
            settings=settings, db=db,
            command=_market_command(
                observed=observed, evaluated_at=now + timedelta(seconds=11 if later_evaluation else 9),
                breadth_fingerprints={"KOSPI": "a" * 64, "KOSDAQ": ("c" if changed else "b") * 64},
            ), now=now + timedelta(seconds=11),
        )
        assert result.fence_active is not (changed and later_evaluation)
        assert result.status == ("applied" if changed and later_evaluation else "rejected_stale")
    engine.dispose()


@pytest.mark.parametrize("missing_fingerprint", [False, True])
@pytest.mark.parametrize("legacy_context", [False, True])
def test_same_time_corrected_cached_breadth_supersedes_accepted_core_numbers(monkeypatch, missing_fingerprint, legacy_context):
    from app.services import live_market_context

    settings = _settings()
    engine, session_factory = _db(settings)
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    hashes = {"KOSPI": "a" * 64, "KOSDAQ": "b" * 64}
    monkeypatch.setattr(live_market_context, "load_cached_live_market_regime_context", lambda **kw: {
        "market_context_status": "ready", "market_regime_context": {"markets": {
            market: {"observed_at": now.isoformat(), "breadth_fingerprint": value}
            for market, value in hashes.items()
        }},
    })
    plan, item = _plan_item()
    with session_factory() as db:
        db.add(plan)
        db.commit()
        apply_core_buy_authority_observation(
            settings=settings, db=db,
            command=_command(action="allow", source_observed_at=now, evaluated_at=now,
                             breadth_fingerprints=None if missing_fingerprint else hashes), now=now,
        )
        if legacy_context:
            state = db.scalar(select(CoreBuyAuthorityState))
            state.context = {}
            db.commit()
        hashes["KOSDAQ"] = "c" * 64
        assert core_buy_authority_block_reason(
            settings=settings, db=db, plan_item=item, now=now,
        ) == "core_buy_authority_superseded"
    engine.dispose()


@pytest.mark.parametrize("market", ["KOSPI", "KOSDAQ"])
@pytest.mark.parametrize("cache_offset", [-20, 0, 1])
def test_cached_breadth_material_never_outranks_a_newer_core_market_observation(monkeypatch, market, cache_offset):
    from app.api.schemas.buy_authority import market_breadth_material_fingerprint
    from app.services import live_market_context

    settings = _settings()
    engine, session_factory = _db(settings)
    accepted_at = datetime(2026, 9, 11, 0, 1, 20, tzinfo=UTC)
    counts = {"up_count": 350, "down_count": 550, "flat_count": 100, "market_symbol_count": 1000}
    accepted_hashes = {name: market_breadth_material_fingerprint(
        market=name, observed_at=accepted_at, breadth=counts,
    ) for name in ("KOSPI", "KOSDAQ")}
    cache_at = accepted_at + timedelta(seconds=cache_offset)
    cached_counts = {**counts, "up_count": 349, "down_count": 551} if cache_offset == 0 else counts
    cached = {
        name: {"observed_at": accepted_at.isoformat(), "breadth_fingerprint": value}
        for name, value in accepted_hashes.items()
    }
    cached[market] = {
        "observed_at": cache_at.isoformat(),
        "breadth_fingerprint": market_breadth_material_fingerprint(market=market, observed_at=cache_at, breadth=cached_counts),
    }
    monkeypatch.setattr(live_market_context, "load_cached_live_market_regime_context", lambda **kw: {
        "market_context_status": "ready", "market_regime_context": {"markets": cached},
    })
    plan, item = _plan_item()
    with session_factory() as db:
        db.add(plan)
        db.commit()
        apply_core_buy_authority_observation(
            settings=settings, db=db,
            command=_command(action="allow", source_observed_at=accepted_at, evaluated_at=accepted_at,
                             breadth_fingerprints=accepted_hashes), now=accepted_at,
        )
        assert core_buy_authority_block_reason(
            settings=settings, db=db, plan_item=item, now=accepted_at + timedelta(seconds=1),
        ) == (None if cache_offset < 0 else "core_buy_authority_superseded")
    engine.dispose()


def test_same_time_material_recovery_preserves_replay_and_future_clock_fences():
    settings = _settings()
    engine, session_factory = _db(settings)
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    observed = {"KOSPI": now, "KOSDAQ": now}
    original = _market_command(observed=observed, evaluated_at=now,
                               breadth_fingerprints={"KOSPI": "a" * 64, "KOSDAQ": "a" * 64})
    with session_factory() as db:
        apply_core_buy_authority_observation(settings=settings, db=db, command=original, now=now)
        apply_core_buy_authority_observation(
            settings=settings, db=db,
            command=_market_command(observed=observed, evaluated_at=now + timedelta(seconds=2),
                                    blocked_market="KOSDAQ", breadth_fingerprints={"KOSPI": "a" * 64, "KOSDAQ": "b" * 64}),
            now=now + timedelta(seconds=2),
        )
        replay = apply_core_buy_authority_observation(
            settings=settings, db=db, command=original, now=now + timedelta(seconds=3),
        )
        assert replay.status == "duplicate" and replay.fence_active is True
        future = _market_command(observed=observed, evaluated_at=now + timedelta(days=365),
                                breadth_fingerprints={"KOSPI": "a" * 64, "KOSDAQ": "c" * 64})
        rejected = apply_core_buy_authority_observation(
            settings=settings, db=db, command=future, now=now + timedelta(seconds=3),
        )
        assert rejected.status == "rejected_stale" and rejected.fence_active is True
        state = db.scalar(select(CoreBuyAuthorityState))
        assert state.context["trusted_evaluated_at"] == (now + timedelta(seconds=2)).isoformat()
        recovered = apply_core_buy_authority_observation(
            settings=settings, db=db,
            command=_market_command(observed=observed, evaluated_at=now + timedelta(seconds=4),
                                    breadth_fingerprints={"KOSPI": "a" * 64, "KOSDAQ": "c" * 64}),
            now=now + timedelta(seconds=4),
        )
        assert recovered.fence_active is False
    engine.dispose()


@pytest.mark.parametrize(
    "initial_status",
    ["watch_monitoring_active", "watch_sizing_pending"],
)
def test_distinct_fresh_observations_recover_and_restore_matching_items(
    initial_status: str,
) -> None:
    settings = _settings()
    engine, session_factory = _db(settings)
    blocked_at = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item(status=initial_status)
    with session_factory() as db:
        db.add(plan)
        db.commit()
        apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="block_new_buy",
                source_observed_at=blocked_at,
                evaluated_at=blocked_at,
            ),
            now=blocked_at,
        )
        first_at = blocked_at + timedelta(seconds=2)
        first = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="allow",
                source_observed_at=first_at,
                evaluated_at=first_at,
            ),
            now=first_at,
        )
        second_at = first_at + timedelta(seconds=2)
        second = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="allow",
                source_observed_at=second_at,
                evaluated_at=second_at,
            ),
            now=second_at,
        )

        assert first.fence_active is False
        assert second.fence_active is False
        assert second.healthy_observation_count == 1
        db.refresh(item)
        assert item.status == initial_status
        assert item.risk_context["core_buy_authority"]["recovery"]["status"] == "resumed"

        reblocked_at = second_at + timedelta(seconds=2)
        apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="block_new_buy",
                source_observed_at=reblocked_at,
                evaluated_at=reblocked_at,
            ),
            now=reblocked_at,
        )
        db.refresh(item)
        assert item.status == initial_status
        assert item.risk_context["core_buy_authority"]["action"] == "block_new_buy"
    engine.dispose()


def test_recovery_never_revives_an_item_expired_after_an_earlier_recovery() -> None:
    settings = _settings()
    engine, session_factory = _db(settings)
    blocked_at = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item(status="watch_monitoring_active")
    with session_factory() as db:
        db.add(plan)
        db.commit()
        apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="block_new_buy",
                source_observed_at=blocked_at,
                evaluated_at=blocked_at,
            ),
            now=blocked_at,
        )
        for offset in (2, 4):
            healthy_at = blocked_at + timedelta(seconds=offset)
            apply_core_buy_authority_observation(
                settings=settings,
                db=db,
                command=_command(
                    action="allow",
                    source_observed_at=healthy_at,
                    evaluated_at=healthy_at,
                ),
                now=healthy_at,
            )
        db.refresh(item)
        assert item.status == "watch_monitoring_active"

        # A separate lifecycle decision expired the watch after authority recovery.
        item.status = "watch_expired"
        db.commit()

        second_block_at = blocked_at + timedelta(seconds=6)
        apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="block_new_buy",
                source_observed_at=second_block_at,
                evaluated_at=second_block_at,
            ),
            now=second_block_at,
        )
        for offset in (8, 10):
            healthy_at = blocked_at + timedelta(seconds=offset)
            apply_core_buy_authority_observation(
                settings=settings,
                db=db,
                command=_command(
                    action="allow",
                    source_observed_at=healthy_at,
                    evaluated_at=healthy_at,
                ),
                now=healthy_at,
            )

        db.refresh(item)
        assert item.status == "watch_expired"
        assert (
            item.risk_context["core_buy_authority"]["recovery"]["status"]
            == "not_restored_terminal"
        )
    engine.dispose()


def test_authority_recovery_preserves_watch_that_expired_during_long_fence() -> None:
    settings = _settings(monitoring_watch_buy_max_age_trading_sessions=2)
    engine, session_factory = _db(settings)
    blocked_at = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item(status="watch_monitoring_active")
    with session_factory() as db:
        db.add_all(
            [
                plan,
                ExecutionPlan(
                    external_plan_id="later-session-one",
                    source="test-session-marker",
                    market_date=date(2026, 9, 17),
                    mode="live",
                    status="accepted",
                ),
                ExecutionPlan(
                    external_plan_id="later-session-two",
                    source="test-session-marker",
                    market_date=date(2026, 9, 18),
                    mode="live",
                    status="accepted",
                ),
            ]
        )
        db.commit()
        apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="block_new_buy",
                source_observed_at=blocked_at,
                evaluated_at=blocked_at,
            ),
            now=blocked_at,
        )
        db.refresh(item)
        assert item.status == "watch_monitoring_active"

        assert expire_prior_market_date_unfilled_watch_buys(
            settings=settings,
            db=db,
            current_market_date=date(2026, 9, 18),
            expired_at=datetime(2026, 9, 18, 1, tzinfo=UTC),
            max_age_trading_sessions=2,
        ) == 1

        for second in (2, 4):
            healthy_at = datetime(2026, 9, 18, 1, 0, second, tzinfo=UTC)
            apply_core_buy_authority_observation(
                settings=settings,
                db=db,
                command=_command(
                    action="allow",
                    source_observed_at=healthy_at,
                    evaluated_at=healthy_at,
                    market_date=date(2026, 9, 18),
                ),
                now=healthy_at,
            )

        db.refresh(item)
        assert item.status == "watch_expired"
        adjustment = item.risk_context["core_buy_authority"]
        assert adjustment["previous"]["status"] == "watch_expired"
        assert adjustment["recovery"]["status"] == "not_restored_terminal"
    engine.dispose()


def test_stale_allow_and_conflicting_same_id_fail_closed() -> None:
    settings = _settings(core_buy_authority_max_observation_age_seconds=60)
    engine, session_factory = _db(settings)
    now = datetime(2026, 9, 11, 0, 10, tzinfo=UTC)
    stale = _command(
        action="allow",
        source_observed_at=now - timedelta(seconds=61),
        evaluated_at=now,
    )
    with session_factory() as db:
        ack = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=stale,
            now=now,
        )
        assert ack.status == "rejected_stale"
        assert ack.fence_active is True
        state = db.scalar(select(CoreBuyAuthorityState))
        assert state is not None and state.fence_active is True

        conflicting = stale.model_copy(update={"material_fingerprint": "f" * 64})
        with pytest.raises(CoreBuyAuthorityConflictError):
            apply_core_buy_authority_observation(
                settings=settings,
                db=db,
                command=conflicting,
                now=now + timedelta(seconds=1),
            )
        db.expire_all()
        state = db.scalar(select(CoreBuyAuthorityState))
        assert state is not None and state.fence_active is True
        assert state.delivery_status == "conflict"
    engine.dispose()


def test_core_v4_krx_buy_requires_current_exact_scope_authority() -> None:
    settings = _settings(core_buy_authority_max_observation_age_seconds=60)
    engine, session_factory = _db(settings)
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item()
    with session_factory() as db:
        db.add(plan)
        db.commit()

        assert core_buy_authority_block_reason(
            settings=settings,
            db=db,
            plan_item=item,
            now=now,
        ) == "core_buy_authority_missing"

        _, watch_item = _plan_item(intent="intraday_watch_buy")
        assert core_buy_authority_block_reason(
            settings=settings,
            db=db,
            plan_item=watch_item,
            now=now,
        ) == "core_buy_authority_missing"

        apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=_command(
                action="allow",
                source_observed_at=now,
                evaluated_at=now,
            ),
            now=now,
        )
        assert core_buy_authority_block_reason(
            settings=settings,
            db=db,
            plan_item=item,
            now=now + timedelta(seconds=30),
        ) is None
        assert core_buy_authority_block_reason(
            settings=settings,
            db=db,
            plan_item=item,
            now=now + timedelta(seconds=61),
        ) == "core_buy_authority_stale"

        _, us_item = _plan_item(exchange="NASD", currency="USD")
        assert core_buy_authority_block_reason(
            settings=settings,
            db=db,
            plan_item=us_item,
            now=now + timedelta(days=1),
        ) is None
    engine.dispose()


@pytest.mark.parametrize("newer_market", ["KOSPI", "KOSDAQ"])
@pytest.mark.parametrize("legacy_context", [False, True])
def test_either_newer_cached_market_supersedes_authority_until_core_observes_it(
    monkeypatch, newer_market: str, legacy_context: bool,
) -> None:
    from app.services import live_market_context

    settings = _settings()
    engine, session_factory = _db(settings)
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    accepted = {"KOSPI": now + timedelta(seconds=20), "KOSDAQ": now}
    current = {**accepted, newer_market: accepted[newer_market] + timedelta(seconds=10)}
    monkeypatch.setattr(live_market_context, "load_cached_live_market_regime_context", lambda **kw: {
        "market_context_status": "ready",
        "market_regime_context": {"markets": {
            market: {"observed_at": value.isoformat()} for market, value in current.items()
        }},
    })
    plan, item = _plan_item()
    with session_factory() as db:
        db.add(plan)
        db.commit()
        apply_core_buy_authority_observation(
            settings=settings, db=db,
            command=_market_command(observed=accepted, evaluated_at=now + timedelta(seconds=20)),
            now=now + timedelta(seconds=20),
        )
        assert "core_buy_authority" not in item.risk_context
        if legacy_context:
            state = db.scalar(select(CoreBuyAuthorityState))
            state.context = {}
            db.commit()
        assert core_buy_authority_block_reason(
            settings=settings, db=db, plan_item=item, now=now + timedelta(seconds=30),
        ) == "core_buy_authority_superseded"
        apply_core_buy_authority_observation(
            settings=settings, db=db,
            command=_market_command(observed=current, evaluated_at=now + timedelta(seconds=30)),
            now=now + timedelta(seconds=30),
        )
        assert core_buy_authority_block_reason(
            settings=settings, db=db, plan_item=item, now=now + timedelta(seconds=30),
        ) is None
    engine.dispose()


def test_http_contract_stale_is_200_rejected_stale_and_only_conflicts_are_409() -> None:
    """docs/API.md: a stale observation is not an HTTP error; read `status`."""

    from fastapi.testclient import TestClient

    from app.main import create_app

    settings = _settings(core_buy_authority_max_observation_age_seconds=60)
    engine, session_factory = _db(settings)
    client = TestClient(create_app(settings=settings, engine=engine, session_factory=session_factory))
    now = datetime.now(UTC)
    stale = _command(
        action="allow",
        source_observed_at=now - timedelta(seconds=600),
        evaluated_at=now,
        market_date=now.astimezone(ZoneInfo("Asia/Seoul")).date(),
    )

    response = client.post("/runtime/core-buy-authority/observations", json=stale.model_dump(mode="json"))
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["status"] == "rejected_stale"
    assert body["fence_active"] is True

    tampered = stale.model_dump(mode="json")
    tampered["material_fingerprint"] = "f" * 64
    response = client.post("/runtime/core-buy-authority/observations", json=tampered)
    assert response.status_code == 422
    engine.dispose()

    other_settings = _settings(core_buy_authority_max_observation_age_seconds=60).model_copy(
        update={"kis_account_number": "87654321"}
    )
    other_engine, other_factory = _db(other_settings)
    other = TestClient(create_app(settings=other_settings, engine=other_engine, session_factory=other_factory))
    response = other.post("/runtime/core-buy-authority/observations", json=stale.model_dump(mode="json"))
    assert response.status_code == 409  # scope (account) does not match this runtime
    other_engine.dispose()


def test_same_block_updates_watermarks_without_rewriting_existing_watches():
    from app.models.runtime import ExecutionPlanItemAudit

    settings = _settings()
    engine, factory = _db(settings)
    start = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item(status="watch_monitoring_active")
    with factory() as db:
        db.add(plan)
        db.commit()

        def receive(offset, *, action="block_new_buy", reason="severe_market_breadth"):
            now = start + timedelta(seconds=offset)
            return apply_core_buy_authority_observation(
                settings=settings, db=db, now=now,
                command=_command(
                    action=action, source_observed_at=now, evaluated_at=now,
                    reason_codes=[reason], breadth_fingerprints={
                        market: f"{offset:064x}" for market in ("KOSPI", "KOSDAQ")
                    },
                ),
            )

        first = receive(0)
        marker = item.risk_context["core_buy_authority"].copy()
        second = receive(1)
        assert first.changed_item_count == 1
        assert second.changed_item_count == 0
        assert second.fence_active and not second.projection_pending
        assert first.observation_id != second.observation_id
        db.refresh(item)
        assert not project_plan_item_for_core_buy_authority(
            settings=settings, db=db, plan_item=item, now=start + timedelta(seconds=1),
        )
        assert item.risk_context["core_buy_authority"] == marker
        state = db.scalar(select(CoreBuyAuthorityState))
        assert state.context["status"] == "blocked"
        assert state.last_observation_id == second.observation_id
        assert state.context["blocking_market_breadth_fingerprints"]["KOSPI"] == f"{1:064x}"
        assert db.get(CoreBuyAuthorityObservation, second.observation_id).ack_payload["changed_item_count"] == 0
        assert len(db.scalars(select(ExecutionPlanItemAudit)).all()) == 1

        late, extra = _plan_item(status="watch_monitoring_pending")
        late.external_plan_id = "late"
        db.add(late)
        db.commit()
        assert receive(2).changed_item_count == 1
        assert extra.risk_context["core_buy_authority"]["action"] == "block_new_buy"
        assert receive(3, reason="snapshot_index_leg_not_ready").changed_item_count == 2
        assert receive(4, reason="snapshot_index_leg_not_ready").changed_item_count == 0
        assert receive(4, action="allow", reason="normal").status == "rejected_stale"
        assert receive(5, action="allow", reason="normal").fence_active is False
        assert core_buy_authority_block_reason(
            settings=settings, db=db, plan_item=item, now=start + timedelta(seconds=5),
        ) is None
    engine.dispose()


def test_accepted_market_block_is_visible_during_projection_but_recovery_stays_pending():
    settings = _settings()
    engine, factory = _db(settings)
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item(status="watch_monitoring_active")
    with factory() as db:
        db.add(plan)
        db.commit()
        for action, expected in (("block_new_buy", "core_buy_authority_blocked"),
                                 ("allow", "core_buy_authority_projection_pending")):
            command = _command(action=action, source_observed_at=now, evaluated_at=now)
            with (
                patch("app.services.core_buy_authority._project_scope", side_effect=RuntimeError("busy")),
                pytest.raises(RuntimeError, match="busy"),
            ):
                apply_core_buy_authority_observation(settings=settings, db=db, command=command, now=now)
            assert core_buy_authority_block_reason(settings=settings, db=db, plan_item=item, now=now) == expected
            retry = apply_core_buy_authority_observation(settings=settings, db=db, command=command, now=now)
            assert not retry.projection_pending
            now += timedelta(seconds=1)
    engine.dispose()


@pytest.mark.parametrize("with_watch,wake_error", [(True, False), (False, False), (True, True)])
def test_route_wakes_only_on_committed_recovery_even_without_projected_items(with_watch, wake_error):
    from app.main import create_app
    from fastapi.testclient import TestClient

    settings = _settings()
    engine, factory = _db(settings)
    app = create_app(settings=settings, engine=engine, session_factory=factory)
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    market_date = now.date()
    if with_watch:
        plan, _ = _plan_item(status="watch_monitoring_active")
        plan.market_date = market_date
        with factory() as db:
            db.add(plan)
            db.commit()

    def post(action, offset):
        at = now + timedelta(seconds=offset)
        command = _command(action=action, source_observed_at=at, evaluated_at=at, market_date=market_date)
        result = client.post("/runtime/core-buy-authority/observations", json=command.model_dump(mode="json"))
        assert result.status_code == 200
        return result.json()

    def check_committed():
        with factory() as db:
            state = db.scalar(select(CoreBuyAuthorityState))
            assert not state.fence_active and not state.projection_pending
        if wake_error:
            raise RuntimeError("worker stopped after commit")

    client = TestClient(app)
    runtime = app.state.autonomous_runtime
    with (
        patch("app.api.routes.runtime.apply_core_buy_authority_observation",
              partial(apply_core_buy_authority_observation, now=now)),
        patch.object(runtime, "invalidate_dispatch_schedule") as dispatch,
        patch.object(runtime, "invalidate_monitoring_runtime_snapshot") as refresh,
        patch.object(runtime, "wake_for_core_buy_recovery", side_effect=check_committed) as wake,
    ):
        assert post("block_new_buy", -4)["fence_active"]
        assert post("block_new_buy", -3)["changed_item_count"] == 0
        assert dispatch.call_count == refresh.call_count == int(with_watch)
        assert post("allow", -3)["status"] == "rejected_stale"
        wake.assert_not_called()
        dispatch.reset_mock()
        refresh.reset_mock()
        assert not post("allow", -2)["fence_active"]
        assert post("allow", -2)["status"] == "duplicate"
        assert not post("allow", -1)["fence_active"]
        assert wake.call_count == dispatch.call_count == refresh.call_count == 1
    engine.dispose()


def test_partial_market_recovery_invalidates_each_cache_once_before_wake():
    from app.main import create_app
    from fastapi.testclient import TestClient

    settings = _settings()
    engine, factory = _db(settings)
    app = create_app(settings=settings, engine=engine, session_factory=factory)
    client = TestClient(app)
    runtime = app.state.autonomous_runtime
    now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
    plan, item = _plan_item(status="watch_monitoring_active")
    item.risk_context = {
        **item.risk_context,
        "decider_handoff_context": {"market_regime_context": {"market": "KOSPI"}},
    }
    with factory() as db:
        db.add(plan)
        db.commit()

    def post(blocked_market, offset):
        at = now + timedelta(seconds=offset)
        command = _market_command(
            observed={"KOSPI": at, "KOSDAQ": at}, evaluated_at=at,
            blocked_market=blocked_market, per_market=True,
            breadth_fingerprints={"KOSPI": "a" * 64, "KOSDAQ": "b" * 64},
        )
        result = client.post("/runtime/core-buy-authority/observations", json=command.model_dump(mode="json"))
        assert result.status_code == 200
        return result.json()

    with patch(
        "app.api.routes.runtime.apply_core_buy_authority_observation",
        partial(apply_core_buy_authority_observation, now=now),
    ):
        assert post("KOSPI", -2)["allowed_markets"] == ["KOSDAQ"]
        wakes = []
        with (
            patch.object(runtime, "invalidate_dispatch_schedule") as dispatch,
            patch.object(runtime, "invalidate_monitoring_runtime_snapshot") as refresh,
            patch.object(
                runtime, "wake_for_core_buy_recovery",
                side_effect=lambda: wakes.append((dispatch.call_count, refresh.call_count)),
            ),
        ):
            ack = post("KOSDAQ", -1)
            assert ack["fence_active"] and ack["allowed_markets"] == ["KOSPI"]
            assert ack["changed_item_count"] == 1
            assert post("KOSDAQ", -1)["status"] == "duplicate"
            assert wakes == [(1, 1)]
            assert dispatch.call_count == refresh.call_count == 1
    engine.dispose()
