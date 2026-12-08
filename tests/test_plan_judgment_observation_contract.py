import os
from datetime import UTC, date, datetime, timedelta
from uuid import uuid4

from fastapi.testclient import TestClient
import pytest
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.schema import CreateSchema, DropSchema

from app.api.schemas.plan_judgment import PlanJudgmentActionRequest
from app.core.config import Settings
from app.db.base import Base
from app.db.session import create_db_engine, create_session_factory
from app.main import create_app
from app.models.runtime import RuntimeControlEvent, RuntimeControlState
from app.services import plan_judgment_actions


@pytest.mark.parametrize(
    "payload",
    [
        {"risk_reasons": ["broad market risk"]},
        {"risk_flags": 3},
        {"risk_flags": 0, "risk_reasons": []},
        {
            "risk_flags": 0,
            "risk_reasons": [],
            "observation_id": "hourly-healthy-1",
            "market_date": "2026-10-13",
        },
    ],
)
def test_plan_judgment_request_requires_explicit_risk_and_healthy_identity(
    payload: dict[str, object],
) -> None:
    with pytest.raises(ValidationError):
        PlanJudgmentActionRequest.model_validate(payload)


def test_plan_judgment_request_keeps_legacy_risky_callers_fail_safe() -> None:
    request = PlanJudgmentActionRequest.model_validate(
        {"risk_flags": 3, "risk_reasons": [" broad market risk "]}
    )

    assert request.risk_flags == 3
    assert request.risk_reasons == ["broad market risk"]
    assert request.observation_id is None


def test_plan_judgment_request_accepts_explicit_healthy_observation() -> None:
    request = PlanJudgmentActionRequest.model_validate(
        {
            "risk_flags": 0,
            "risk_reasons": [],
            "observation_id": "hourly-healthy-1",
            "market_date": "2026-10-13",
            "source_observed_at": "2026-10-13T00:10:00Z",
        }
    )

    assert request.market_date == date(2026, 10, 13)
    assert request.source_observed_at == datetime(2026, 10, 13, 0, 10, tzinfo=UTC)


@pytest.mark.parametrize(
    "payload",
    [
        {"risk_flags": True, "risk_reasons": ["risk"]},
        {"risk_flags": "0", "risk_reasons": []},
        {"risk_flags": 0.5, "risk_reasons": []},
        {"risk_flags": None, "risk_reasons": []},
        {"risk_flags": 1, "risk_reasons": "risk"},
        {"risk_flags": 1, "risk_reasons": [1]},
        {"risk_flags": 1, "risk_reasons": None},
    ],
)
def test_plan_judgment_request_rejects_coerced_risk_material(
    payload: dict[str, object],
) -> None:
    with pytest.raises(ValidationError):
        PlanJudgmentActionRequest.model_validate(payload)


@pytest.fixture(params=["sqlite", "postgresql"])
def observation_runtime(request, tmp_path, monkeypatch):
    schema = None
    admin_engine = None
    if request.param == "postgresql":
        url = os.getenv("KAI_EXEC_TEST_POSTGRES_URL")
        if not url:
            pytest.skip("KAI_EXEC_TEST_POSTGRES_URL is required for PostgreSQL observations")
        parsed = make_url(url)
        if not (parsed.database or "").endswith("_test"):
            pytest.fail("isolated PostgreSQL database must end with _test")
        admin_engine = create_db_engine(Settings(database_url=url))
        schema = "market_observation_" + uuid4().hex[:12]
        with admin_engine.begin() as connection:
            connection.execute(CreateSchema(schema))
        url = parsed.update_query_dict({"options": f"-csearch_path={schema}"}).render_as_string(
            hide_password=False
        )
    else:
        url = f"sqlite:///{tmp_path / 'observations.db'}"

    class ObservationClock(datetime):
        current = datetime(2026, 12, 8, 0, 0, tzinfo=UTC)

        @classmethod
        def now(cls, tz=None):
            return cls.current.replace(tzinfo=None) if tz is None else cls.current.astimezone(tz)

    monkeypatch.setattr(plan_judgment_actions, "datetime", ObservationClock)
    settings = Settings(
        database_url=url, runtime_mode="mock", autonomous_runtime_enabled=False,
        hourly_plan_judgment_recovery_required_healthy_observations=2,
        hourly_plan_judgment_recovery_cooldown_seconds=0,
        hourly_plan_judgment_recovery_min_observation_interval_seconds=60,
    )
    engine = create_db_engine(settings)
    try:
        Base.metadata.create_all(engine)
        with create_session_factory(engine)() as db:
            db.add(RuntimeControlState(id="global", mode="mock", paused=False))
            db.commit()
        app = create_app(settings, engine=engine)
        yield TestClient(app), app.state.db_session_factory, ObservationClock
    finally:
        engine.dispose()
        if admin_engine is not None:
            with admin_engine.begin() as connection:
                connection.execute(DropSchema(schema, cascade=True))
            admin_engine.dispose()


@pytest.mark.parametrize("risk_flags", [0, 1])
def test_public_market_observation_persists_without_changing_transition(
    observation_runtime, risk_flags,
):
    client, session_factory, clock = observation_runtime
    response = client.post("/runtime/plan-judgment/action", json={
        "risk_flags": risk_flags,
        "risk_reasons": [] if risk_flags == 0 else ["market caution"],
        "observation_id": "market-observation-1",
        "market_date": "2026-12-08",
        "source_observed_at": clock.current.isoformat(),
    })
    assert response.status_code == 200, response.text
    fence = response.json()["hourly_risk_off"]
    assert fence["transition"] == "hourly_market_observation_recorded"
    assert fence["active"] is False
    assert fence["context"]["last_market_observation_id"] == "market-observation-1"
    with session_factory() as db:
        event = db.scalar(select(RuntimeControlEvent))
        assert event.action == "hourly_market_observed"
        state = db.get(RuntimeControlState, "global")
        assert state.hourly_risk_off_context[
            "last_market_observation_source_observed_at"
        ] == clock.current.isoformat()


def test_public_risk_fence_still_requires_spaced_distinct_healthy_observations(
    observation_runtime,
):
    client, session_factory, clock = observation_runtime

    def observe(observation_id, risk_flags):
        return client.post("/runtime/plan-judgment/action", json={
            "risk_flags": risk_flags,
            "risk_reasons": ["market risk"] if risk_flags else [],
            "observation_id": observation_id,
            "market_date": "2026-12-08",
            "source_observed_at": clock.current.isoformat(),
        })

    activated = observe("risky-1", 3)
    assert activated.status_code == 200, activated.text
    assert activated.json()["hourly_risk_off"]["active"] is True
    clock.current += timedelta(seconds=61)
    first_healthy = observe("healthy-1", 0)
    assert first_healthy.status_code == 200, first_healthy.text
    assert first_healthy.json()["hourly_risk_off"]["active"] is True

    duplicate = observe("healthy-1", 0)
    assert duplicate.status_code == 409
    assert duplicate.json()["detail"]["reason"] == "duplicate_observation"
    clock.current += timedelta(seconds=1)
    too_soon = observe("healthy-too-soon", 0)
    assert too_soon.status_code == 409
    assert too_soon.json()["detail"]["reason"] == "source_observation_interval"
    with session_factory() as db:
        state = db.get(RuntimeControlState, "global")
        assert state.hourly_risk_off_active is True
        assert state.hourly_risk_off_context["consecutive_healthy_observations"] == 1
        assert state.hourly_risk_off_context["last_healthy_observation_id"] == "healthy-1"

    clock.current += timedelta(seconds=60)
    recovered = observe("healthy-2", 0)
    assert recovered.status_code == 200, recovered.text
    assert recovered.json()["hourly_risk_off"]["active"] is False
    assert recovered.json()["hourly_risk_off"]["transition"] == "hourly_risk_off_recovered"
    with session_factory() as db:
        assert db.get(RuntimeControlState, "global").hourly_risk_off_active is False
        assert {event.action for event in db.scalars(select(RuntimeControlEvent))} == {
            "hourly_risk_off_activate", "hourly_risk_off_observed", "hourly_risk_off_recovered",
        }
