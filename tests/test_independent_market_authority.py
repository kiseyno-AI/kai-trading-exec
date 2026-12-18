from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import pytest
from app.api.schemas.buy_authority import (
    CoreBuyAuthorityObservationV1,
    core_buy_authority_material_fingerprint,
)
from app.models.runtime import CoreBuyAuthorityState
from app.services.core_buy_authority import (
    apply_core_buy_authority_observation,
    core_buy_authority_block_reason,
    project_plan_item_for_core_buy_authority,
)
from sqlalchemy import select
from test_core_buy_authority import _command, _db, _payload, _plan_item, _settings

START = datetime(2026, 9, 11, 0, 10, tzinfo=UTC)


def packet(*, allow=("KOSDAQ",), second=0, kospi_time=None, kospi_hash="a", missing=False):
    now = START + timedelta(seconds=second)
    body = _payload(
        action="allow" if len(allow) == 2 else "block_new_buy",
        source_observed_at=now,
        evaluated_at=now,
        breadth_fingerprints={"KOSPI": kospi_hash * 64, "KOSDAQ": "b" * 64},
    )
    body["market_policy"] = "observed_only_per_market_v1"
    for row in body["market_evidence"]:
        if row["market"] in allow:
            row.update(action="allow", reason_code="normal")
        else:
            row.update(reason_code="severe_market_breadth")
    if kospi_time is not None:
        body["market_evidence"][0]["observed_at"] = kospi_time
        body["source_observed_at"] = kospi_time
    if missing:
        body["market_evidence"][0].update(
            status="unavailable", authoritative=False, observed_at=None,
            breadth_fingerprint=None, reason_code="market_unavailable",
        )
        body.update(source_observed_at=None, source_status="unavailable", authoritative=False)
    fingerprint = core_buy_authority_material_fingerprint(body)
    body.update(material_fingerprint=fingerprint, observation_id=f"buy-authority-v1:{fingerprint}")
    return CoreBuyAuthorityObservationV1.model_validate(body)


def item_for(market, suffix=""):
    plan, item = _plan_item()
    plan.external_plan_id += str(market) + suffix
    if market:
        item.risk_context = {
            **item.risk_context,
            "decider_handoff_context": {"market_regime_context": {"market": market}},
        }
    return item


@pytest.fixture
def runtime():
    settings = _settings(core_buy_authority_max_observation_age_seconds=60)
    engine, factory = _db(settings)
    with factory() as db:
        pi, dq = item_for("KOSPI"), item_for("KOSDAQ")
        db.add_all([pi, dq])
        db.commit()
        yield {"settings": settings, "db": db}, pi, dq
    engine.dispose()


def apply(env, command, **kwargs):
    return apply_core_buy_authority_observation(
        **env, command=command, now=command.evaluated_at, **kwargs,
    )


def reason(env, item, second=0, **kwargs):
    return core_buy_authority_block_reason(
        **env, plan_item=item, now=START + timedelta(seconds=second), **kwargs,
    )


def test_one_market_recovers_while_the_other_blocks_and_repeat_does_not_rewrite(runtime):
    env, pi, dq = runtime
    details = {}
    ack = apply(env, packet())
    assert ack.fence_active and ack.allowed_markets == ["KOSDAQ"] and ack.changed_item_count == 1
    assert reason(env, pi, authority_details=details) == "core_buy_authority_blocked"
    assert details["blocked_markets"] == ["KOSPI"]
    assert details["reason_codes"] == ["severe_market_breadth"]
    assert reason(env, dq) is None
    assert "core_buy_authority" not in dq.risk_context
    first = pi.risk_context["core_buy_authority"]
    assert apply(env, packet(second=1)).changed_item_count == 0
    assert first == pi.risk_context["core_buy_authority"]
    wakes = []
    reverse = packet(allow=("KOSPI",), second=2)
    ack = apply(env, reverse, on_recovered=lambda: wakes.append(reason(env, pi, 2)))
    assert wakes == [None] and ack.changed_item_count == 2 and ack.fence_active
    assert ack.allowed_markets == ["KOSPI"]
    assert reason(env, dq, 2) == "core_buy_authority_blocked"
    assert pi.risk_context["core_buy_authority"]["action"] == "recovered"
    assert apply(env, packet()).allowed_markets == []
    assert apply(env, reverse).changed_item_count == 0
    assert reason(env, pi, 2) is None


def test_allow_requires_own_advancing_proof_not_a_fresher_peer(runtime):
    env, pi, dq = runtime
    apply(env, packet())
    both = ("KOSPI", "KOSDAQ")
    same = packet(second=1, allow=both, kospi_time=START)
    assert apply(env, same).allowed_markets == ["KOSDAQ"]
    assert reason(env, pi, 1) == "core_buy_authority_blocked"
    assert reason(env, dq, 1) is None
    changed = packet(second=2, allow=both, kospi_time=START, kospi_hash="c")
    assert apply(env, changed).allowed_markets == list(both)
    assert reason(env, pi, 2) is None
    assert apply(env, packet(second=70, allow=both, kospi_time=START)).allowed_markets == ["KOSDAQ"]
    assert reason(env, dq, 70) is None


def test_missing_peer_unknown_listing_and_new_intake(runtime):
    env, pi, dq = runtime
    assert apply(env, packet(missing=True)).allowed_markets == ["KOSDAQ"]
    assert reason(env, dq) is None
    assert reason(env, pi) == "core_buy_authority_blocked"
    for market, blocked in (("KOSPI", True), ("KOSDAQ", False), (None, True)):
        late = item_for(market, "-late")
        assert project_plan_item_for_core_buy_authority(**env, plan_item=late, now=START) is blocked
    unknown = item_for(None)
    conflicting = item_for("KOSDAQ", "conflict")
    conflicting.risk_context = {**conflicting.risk_context, "market": "KOSPI"}
    apply(env, packet(second=1, allow=("KOSPI", "KOSDAQ")))
    for item in (unknown, conflicting):
        assert reason(env, item, 1) == "core_buy_authority_blocked"


def test_pending_recovery_retries_only_its_market(runtime):
    env, pi, dq = runtime
    apply(env, packet())
    both = packet(allow=("KOSPI", "KOSDAQ"), second=1)
    with (
        patch("app.services.core_buy_authority._project_scope", side_effect=RuntimeError("busy")),
        pytest.raises(RuntimeError, match="busy"),
    ):
        apply(env, both)
    assert reason(env, pi, 1) == "core_buy_authority_projection_pending"
    assert reason(env, dq, 1) is None
    ack = apply(env, both)
    assert ack.status == "duplicate" and not ack.fence_active
    assert reason(env, pi, 1) is None
    assert not env["db"].scalar(select(CoreBuyAuthorityState)).projection_pending


def test_newer_cached_proof_supersedes_only_the_listed_market(runtime):
    env, pi, dq = runtime
    apply(env, packet(allow=("KOSPI", "KOSDAQ")))
    with patch("app.services.live_market_context.load_cached_live_market_regime_context", return_value={
        "market_regime_context": {"markets": {
            "KOSPI": {"observed_at": (START + timedelta(seconds=1)).isoformat()},
        }},
    }):
        assert reason(env, pi, 1) == "core_buy_authority_superseded"
        assert reason(env, dq, 1) is None


def test_legacy_allow_cannot_reopen_a_scoped_block(runtime):
    env, pi, _ = runtime
    apply(env, packet())
    later = START + timedelta(seconds=1)
    legacy = _command(action="allow", source_observed_at=later, evaluated_at=later)
    assert apply(env, legacy).status == "rejected_stale"
    assert reason(env, pi, 1) is not None


def test_delayed_packet_cannot_supersede_newer_unavailability(runtime):
    env, pi, dq = runtime
    both = ("KOSPI", "KOSDAQ")
    apply(env, packet(allow=both))
    apply(env, packet(missing=True, second=3))
    ack = apply_core_buy_authority_observation(
        **env, command=packet(allow=both, second=1), now=START + timedelta(seconds=4),
    )
    assert ack.status == "rejected_stale" and ack.allowed_markets == []
    assert reason(env, pi, 4) == "core_buy_authority_blocked"
    assert reason(env, dq, 4) is None


def test_projection_retry_does_not_release_or_wake_with_expired_evidence(runtime):
    env, pi, dq = runtime
    apply(env, packet())
    both = packet(allow=("KOSPI", "KOSDAQ"), second=1)
    with (
        patch("app.services.core_buy_authority._project_scope", side_effect=RuntimeError("busy")),
        pytest.raises(RuntimeError, match="busy"),
    ):
        apply(env, both)
    wakes = []
    ack = apply_core_buy_authority_observation(
        **env, command=both, now=START + timedelta(seconds=70), on_recovered=lambda: wakes.append(True),
    )
    assert not wakes and ack.fence_active and not ack.allowed_markets
    assert pi.risk_context["core_buy_authority"]["action"] == "block_new_buy"
    assert reason(env, dq, 70) is not None
    assert env["db"].scalar(select(CoreBuyAuthorityState)).fence_active


def test_partial_recovery_after_restart_preserves_terminal_expirations(runtime):
    env, pi, dq = runtime
    apply(env, packet(allow=()))
    pi.status = "watch_expired"
    env["db"].commit()
    env["db"].expire_all()
    wakes = []
    ack = apply(env, packet(second=1), on_recovered=lambda: wakes.append(True))
    assert ack.allowed_markets == ["KOSDAQ"] and wakes == [True]
    assert reason(env, dq, 1) is None
    assert reason(env, pi, 1) == "core_buy_authority_blocked"
    apply(env, packet(allow=("KOSPI", "KOSDAQ"), second=2))
    assert pi.status == "watch_expired"


def test_allow_without_a_breadth_hash_only_fails_for_that_leg(runtime):
    env, pi, dq = runtime
    body = packet(allow=("KOSPI", "KOSDAQ")).model_dump()
    body["market_evidence"][0].pop("breadth_fingerprint")
    fingerprint = core_buy_authority_material_fingerprint(body)
    body.update(material_fingerprint=fingerprint, observation_id=f"buy-authority-v1:{fingerprint}")
    ack = apply(env, CoreBuyAuthorityObservationV1.model_validate(body))
    assert ack.allowed_markets == ["KOSDAQ"]
    assert reason(env, pi) == "core_buy_authority_blocked"
    assert reason(env, dq) is None


@pytest.mark.parametrize("key", ["market_blocks", "recovering_markets"])
def test_interrupted_projection_with_incomplete_context_fences_both_until_new_proof(runtime, key):
    env, pi, dq = runtime
    apply(env, packet())
    release = packet(allow=("KOSPI", "KOSDAQ"), second=2)
    with (
        patch("app.services.core_buy_authority._project_scope", side_effect=RuntimeError("busy")),
        pytest.raises(RuntimeError, match="busy"),
    ):
        apply(env, release)
    state = env["db"].scalar(select(CoreBuyAuthorityState))
    state.context = {k: v for k, v in state.context.items() if k != key}
    env["db"].commit()
    assert reason(env, pi, 2) is not None
    ack = apply(env, release, on_recovered=lambda: pytest.fail("unsafe recovery"))
    assert not ack.projection_pending and ack.fence_active and ack.allowed_markets == []
    assert reason(env, dq, 2) == "core_buy_authority_blocked"
    assert apply(env, packet(second=3)).allowed_markets == ["KOSDAQ"]


def test_replayed_expired_leg_advances_block_epoch_once(runtime):
    env, pi, dq = runtime
    both = packet(allow=("KOSPI", "KOSDAQ"), second=46, kospi_time=START)
    apply(env, both)
    state = env["db"].scalar(select(CoreBuyAuthorityState))
    epoch = state.epoch
    for _ in range(2):
        ack = apply_core_buy_authority_observation(
            **env, command=both, now=START + timedelta(seconds=65),
        )
        assert ack.fence_active and ack.allowed_markets == ["KOSDAQ"]
        assert state.epoch == epoch + 1
        assert reason(env, dq, 65) is None
        assert reason(env, pi, 65) == "core_buy_authority_blocked"


def test_http_contract_keeps_legacy_shape_and_restores_after_legacy_block():
    from functools import partial

    from app.main import create_app
    from fastapi.testclient import TestClient

    settings = _settings()
    engine, factory = _db(settings)
    client = TestClient(create_app(settings=settings, engine=engine, session_factory=factory))

    def post(command):
        with patch("app.api.routes.runtime.apply_core_buy_authority_observation",
                   partial(apply_core_buy_authority_observation, now=command.evaluated_at)):
            response = client.post("/runtime/core-buy-authority/observations", json=command.model_dump(mode="json"))
        assert response.status_code == 200
        return response.json()

    legacy = post(_command(action="block_new_buy", source_observed_at=START, evaluated_at=START))
    assert "allowed_markets" not in legacy and legacy["accepted_source_observed_at"] is None
    assert legacy["schema_version"] == "core_exec_buy_authority_ack_v1"
    assert post(packet(second=1))["allowed_markets"] == ["KOSDAQ"]
    for second, action in [(2, "allow"), (3, "block_new_buy")]:
        at = START + timedelta(seconds=second)
        ack = post(_command(action=action, source_observed_at=at, evaluated_at=at))
        assert ack["fence_active"] and "allowed_markets" not in ack
        assert ack["status"] == ("rejected_stale" if action == "allow" else "applied")
    fresh = post(packet(second=4, allow=("KOSPI", "KOSDAQ")))
    assert fresh["allowed_markets"] == ["KOSPI", "KOSDAQ"] and not fresh["fence_active"]
    engine.dispose()


@pytest.mark.parametrize("refresh", ["corrected", "older", "timeout", "newer", "peer_missing", "missing_hash", "unchanged"])
@pytest.mark.parametrize("watch", [True, False])
def test_same_minute_core_correction_rechecks_only_on_next_unlocked_read(
    runtime, monkeypatch, refresh, watch,
):
    from app.services import live_market_context as market

    env, pi, dq = runtime
    env["settings"] = env["settings"].model_copy(update={
        "market_context_enabled": True, "market_context_base_url": "http://core.test",
    })
    settings = env["settings"]
    both = ("KOSPI", "KOSDAQ")
    before = packet(allow=both)
    apply(env, before)
    now = START + timedelta(seconds=2)
    def context(letter, observed=START):
        return {"market_context_status": "ready", "market_regime_context": {"markets": {
            label: {
                "source": "kai-trading-core:/market/snapshot", "market": label,
                "observed_at": (observed if label == "KOSPI" else START).isoformat(),
                "market_date": START.date().isoformat(),
                "breadth_fingerprint": (letter if label == "KOSPI" else "b") * 64,
            } for label in both
        }}}
    monkeypatch.setattr(market, "_CACHE", {
        "context": context("a"), "identity": market._market_context_cache_identity(settings),
        "loaded_at": START, "last_refresh_at": START,
    })
    fetches = []
    def fetch(**kwargs):
        fetches.append(True)
        if refresh == "timeout":
            raise TimeoutError
        offset = {"older": -60, "newer": 1}.get(refresh, 0)
        result = context("a" if refresh == "unchanged" else "c", START + timedelta(seconds=offset))
        if refresh == "peer_missing":
            del result["market_regime_context"]["markets"]["KOSDAQ"]
        if refresh == "missing_hash":
            del result["market_regime_context"]["markets"]["KOSPI"]["breadth_fingerprint"]
        return result
    monkeypatch.setattr(market, "_fetch_market_snapshot", fetch)
    monkeypatch.setattr(market, "market_regime_context_from_market_snapshot", lambda body, **kw: body)
    assert reason(env, pi, 1) is None
    market.load_live_market_regime_context(settings=settings, now=START + timedelta(seconds=1))
    assert not fetches
    corrected = packet(allow=both, second=2, kospi_time=START, kospi_hash="c")
    apply(env, corrected)
    details = {}
    assert reason(env, pi, 2, authority_details=details) == "core_buy_authority_superseded"
    assert reason(env, dq, 2) is None
    assert not fetches
    expected = None if refresh == "corrected" else "core_buy_authority_superseded"
    if watch:
        from app.services.monitoring import _watch_buy_runtime_veto
        from app.services.runtime_controls import ensure_runtime_control_state

        monkeypatch.setattr(
            "app.services.core_handoff_v4.persisted_core_plan_contract_ack",
            lambda _: {"item_acks": [{"execution_plan_item_id": pi.id}]},
        )
        ensure_runtime_control_state(**env).paused = False
        env["db"].commit()
        veto = _watch_buy_runtime_veto(**env, item=pi, now=now)
        assert (veto.reason if veto else None) == expected
    else:
        market.load_live_market_regime_context(settings=settings, now=now)
    assert len(fetches) == 1
    assert reason(env, pi, 2) == expected
    if refresh not in {"corrected", "newer"}:
        assert market._CACHE["loaded_at"] == START
    assert details["mismatch"] == "same_time_correction"
    assert details["market"] == "KOSPI"
    assert details["cached_observed_at"] == details["approved_observed_at"]
    apply(env, corrected)
    market.load_live_market_regime_context(settings=settings, now=now + timedelta(seconds=1))
    assert len(fetches) == 1
