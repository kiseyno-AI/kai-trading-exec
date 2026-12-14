from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select

from app.core.config import Settings
from app.models.runtime import ExecutionPlanItem, RuntimeControlState
from app.services.monitoring import (
    _placement_preserves_current_plan_status,
    _watch_buy_approval_reason_is_transient,
)
from app.services.execution_semantics import resolve_execution_market_scope
from app.services.runtime_controls import (
    automated_buy_submission_block_reason,
    is_transient_market_buy_filter_reason,
    market_scoped_automated_buy_submission_block_reason,
    runtime_safety_payload,
)


def _state(*, context: dict[str, object] | None = None) -> RuntimeControlState:
    return RuntimeControlState(
        id="global",
        mode="live",
        paused=False,
        kill_switch_enabled=False,
        hourly_risk_off_active=False,
        hourly_risk_off_epoch=0,
        hourly_risk_off_context=context,
    )


@pytest.mark.parametrize("legacy_active", [False, True])
def test_proven_core_buy_uses_core_authority_instead_of_hourly_latch_or_freshness(legacy_active):
    from test_core_buy_authority import _command, _settings
    from test_core_handoff_v4 import _build_test_app, _plan_payload, _refresh_material_fingerprint
    from app.services.core_buy_authority import apply_core_buy_authority_observation

    settings = _settings()
    app, engine = _build_test_app(settings=settings)
    payload = _plan_payload()
    payload["mode"] = "live"
    payload["metadata"]["account_reference"] = "KIS:12345678-01"
    for raw in payload["items"]:
        raw["risk_context"]["account_reference"] = "KIS:12345678-01"
    _refresh_material_fingerprint(payload)
    with TestClient(app) as client:
        result = client.post("/v4/execution-plans", json=payload)
        assert result.status_code == 201, result.json()
        with app.state.db_session_factory() as db:
            item = db.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
            now = datetime(2026, 9, 11, 0, 1, tzinfo=UTC)
            apply_core_buy_authority_observation(
                settings=settings, db=db,
                command=_command(action="allow", source_observed_at=now, evaluated_at=now), now=now,
            )
            state = _state()
            state.hourly_risk_off_active = legacy_active
            state.hourly_risk_off_epoch = 4
            state.hourly_risk_off_context = {"status": "legacy_latched"}
            state.last_transition_at = state.updated_at = now
            safety = runtime_safety_payload(state, settings=settings, now=now)
            assert safety["hourly_risk_off"] == {
                "applies_to_core_v4": False, "available": True, "active": legacy_active,
                "epoch": 4, "context": {"status": "legacy_latched"},
            }
            kwargs = dict(settings=settings, provider=item.provider, asset_class=item.asset_class,
                          exchange="KRX", symbol=item.symbol, risk_context=item.risk_context,
                          plan_item=item, db=db, now=now)
            assert market_scoped_automated_buy_submission_block_reason(state, **kwargs) is None
            state.paused = True
            assert market_scoped_automated_buy_submission_block_reason(state, **kwargs) == "paused"
            state.paused = False
            state.kill_switch_enabled = True
            assert market_scoped_automated_buy_submission_block_reason(state, **kwargs) == "kill_switch"
            state.kill_switch_enabled = False
            apply_core_buy_authority_observation(
                settings=settings, db=db,
                command=_command(action="block_new_buy", source_observed_at=now, evaluated_at=now), now=now,
            )
            assert market_scoped_automated_buy_submission_block_reason(state, **kwargs) == "core_buy_authority_blocked"
            item.risk_context = {**item.risk_context, "_core_v4_contract_binding": {
                "version": "core-v4-persisted-binding-v1",
            }}
            kwargs["risk_context"] = item.risk_context
            assert market_scoped_automated_buy_submission_block_reason(state, **kwargs) == (
                "hourly_plan_risk_off" if legacy_active else "hourly_market_observation_missing"
            )
    engine.dispose()


def test_buy_submission_requires_a_fresh_current_krx_market_observation() -> None:
    settings = Settings(
        hourly_plan_judgment_max_observation_age_seconds=420,
        hourly_plan_judgment_max_future_skew_seconds=5,
    )
    now = datetime(2026, 11, 5, 0, 1, tzinfo=UTC)

    assert market_scoped_automated_buy_submission_block_reason(
        _state(),
        settings=settings,
        provider="kis",
        asset_class="stock",
        exchange="KRX",
        now=now,
    ) == "hourly_market_observation_missing"
    assert market_scoped_automated_buy_submission_block_reason(
        _state(
            context={
                "last_market_observation_market_date": "2026-11-04",
                "last_market_observation_received_at": (now - timedelta(seconds=10)).isoformat(),
                "last_market_observation_source_observed_at": (now - timedelta(seconds=10)).isoformat(),
            }
        ),
        settings=settings,
        provider="kis",
        asset_class="stock",
        exchange="KRX",
        now=now,
    ) == "hourly_market_observation_stale"
    assert market_scoped_automated_buy_submission_block_reason(
        _state(
            context={
                "last_market_observation_market_date": "2026-11-05",
                "last_market_observation_received_at": (now - timedelta(seconds=30)).isoformat(),
                "last_market_observation_source_observed_at": (now - timedelta(seconds=31)).isoformat(),
            }
        ),
        settings=settings,
        provider="kis",
        asset_class="stock",
        exchange="KRX",
        now=now,
    ) is None


def test_krx_market_freshness_does_not_block_us_or_crypto_routes() -> None:
    settings = Settings()
    state = _state()
    now = datetime(2026, 11, 5, 0, 1, tzinfo=UTC)

    assert automated_buy_submission_block_reason(state) is None
    assert market_scoped_automated_buy_submission_block_reason(
        state,
        settings=settings,
        provider="alpaca",
        asset_class="us_equity",
        exchange="NASD",
        now=now,
    ) is None

    state.hourly_risk_off_active = True
    for provider, asset_class, exchange, symbol in (
        ("alpaca", "us_equity", "NASD", "AAPL"),
        ("upbit", "crypto", "UPBIT", "KRW-BTC"),
        ("kis", "us_equity", "NASD", "AAPL"),
    ):
        assert market_scoped_automated_buy_submission_block_reason(
            state,
            settings=settings,
            provider=provider,
            asset_class=asset_class,
            exchange=exchange,
            symbol=symbol,
            now=now,
        ) is None
    assert market_scoped_automated_buy_submission_block_reason(
        state,
        settings=settings,
        provider="upbit",
        asset_class="crypto",
        exchange="UPBIT",
        now=now,
    ) is None


def test_plan_scope_resolver_does_not_confuse_kis_venue_with_exchange() -> None:
    assert resolve_execution_market_scope(
        provider="kis",
        asset_class="stock",
        symbol="0017J0",
        venue="kis",
        risk_context={},
    ) == ("kis", "stock", "KRX")
    assert resolve_execution_market_scope(
        provider="kis",
        asset_class="us_equity",
        symbol="AAPL",
        venue="kis",
        risk_context={},
    ) == ("kis", "us_equity", "US")


def test_plan_scope_resolver_fails_closed_to_krx_for_legacy_kis_short_codes() -> None:
    assert resolve_execution_market_scope(
        provider="kis",
        asset_class=None,
        symbol="0017J0",
        venue="kis",
        risk_context={},
    ) == ("kis", "stock", "KRX")
    assert resolve_execution_market_scope(
        provider="kis",
        asset_class="",
        symbol="005930",
        venue="kis",
        risk_context={},
    ) == ("kis", "stock", "KRX")
    assert resolve_execution_market_scope(
        provider="kis",
        asset_class="us_equity",
        symbol="AAPL",
        venue="kis",
        risk_context={},
    ) == ("kis", "us_equity", "US")


def test_pause_kill_and_active_risk_off_remain_higher_priority_than_freshness() -> None:
    settings = Settings()
    now = datetime(2026, 11, 5, 0, 1, tzinfo=UTC)
    state = _state()
    state.hourly_risk_off_active = True
    assert market_scoped_automated_buy_submission_block_reason(
        state,
        settings=settings,
        provider="kis",
        asset_class="stock",
        exchange="KRX",
        now=now,
    ) == "hourly_plan_risk_off"
    state.paused = True
    assert market_scoped_automated_buy_submission_block_reason(
        state,
        settings=settings,
        provider="kis",
        asset_class="stock",
        exchange="KRX",
        now=now,
    ) == "paused"
    state.kill_switch_enabled = True
    assert market_scoped_automated_buy_submission_block_reason(
        state,
        settings=settings,
        provider="kis",
        asset_class="stock",
        exchange="KRX",
        now=now,
    ) == "kill_switch"


def test_dynamic_market_and_core_authority_reasons_are_transient_buy_fences() -> None:
    for reason in (
        "paused",
        "kill_switch",
        "hourly_plan_risk_off",
        "hourly_market_observation_missing",
        "hourly_market_observation_stale",
        "core_buy_authority_missing",
        "core_buy_authority_projection_pending",
        "core_buy_authority_blocked",
        "core_buy_authority_unavailable",
        "core_buy_authority_stale",
        "core_buy_authority_superseded",
    ):
        assert is_transient_market_buy_filter_reason(reason)
        assert _watch_buy_approval_reason_is_transient(reason)
    assert not is_transient_market_buy_filter_reason("execution_plan_item_state_changed")
    assert not _watch_buy_approval_reason_is_transient("execution_plan_item_state_changed")


def test_live_regime_downsize_reasons_remain_retryable_watch_blocks() -> None:
    for reason in (
        "market_breadth_incomplete_caution",
        "market_breadth_caution",
        "market_breadth_below_normal",
        "market_breadth_missing_caution",
        "market_breadth_missing_risk_off",
        "sector_weakness_or_crowding_downsize",
    ):
        assert _watch_buy_approval_reason_is_transient(reason)


def test_permanent_broker_rejection_status_is_not_overwritten_by_monitoring() -> None:
    assert _placement_preserves_current_plan_status(
        {
            "block_reason": "permanent_contract_rejection",
            "permanent_rejection": True,
        }
    )
