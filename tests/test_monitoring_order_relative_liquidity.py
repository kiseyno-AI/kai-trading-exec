from copy import deepcopy
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from fastapi.testclient import TestClient
import pytest

from app.broker.base import BrokerAccountSnapshot, BrokerConfig
from app.core.config import Settings
from app.models.runtime import ExecutionPlan, ExecutionPlanItem, ExecutionPlanItemAudit
from sqlalchemy import select
from app.services import core_quantity, monitoring
from app.services.broker_orders import PlaceBrokerOrderResult
from test_broker_auth import (
    StubBrokerAdapter,
    _bound_kis_item_payloads,
    build_test_app,
    build_token_grant,
)
from test_trigger_time_market_integrity import _core_live_breadth_context


NOW = datetime(2026, 9, 10, 1, 0, tzinfo=UTC)


class FrozenDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return NOW.astimezone(tz) if tz is not None else NOW.replace(tzinfo=None)


def _monitor(monkeypatch, tmp_path, *, quantity=10, turnover="50000000", tier=None,
             policy="order_relative_v1", quantity_type="core_sized", price_overrides=None,
             cycles=None, final_reason="live_buy_recent_liquidity_unavailable",
             settings_overrides=None, market_context=None, risk_overrides=None, cap_audits=None):
    settings = Settings(**{
        "database_url": f"sqlite:///{tmp_path / 'monitor.db'}", "runtime_mode": "live",
        "automation_enabled": True, "watch_buy_liquidity_policy": policy,
        "kis_app_key": "test-key", "kis_app_secret": "test-secret", "kis_account_number": "12345678",
        "kis_token_cache_directory": str(tmp_path / "tokens"),
        "account_drawdown_recovery_scope_secret": "test-liquidity-scope-secret-at-least-32-bytes",
        "account_drawdown_gate_enabled": False, "market_regime_guard_enabled": False,
        **(settings_overrides or {}),
    })
    adapter = StubBrokerAdapter(
        config=BrokerConfig(provider="kis", mode="live", configured=True, api_base_url="https://broker.invalid"),
        token_grant=build_token_grant(),
        account_snapshot=BrokerAccountSnapshot(
            observed_at=NOW, source="test:account", available_cash=Decimal("10000000"),
            buying_power=Decimal("10000000"), holdings=[], open_orders=[],
            holdings_complete=True, open_orders_complete=True,
        ),
    )
    monkeypatch.setattr(core_quantity, "utc_now", lambda: NOW)
    monkeypatch.setattr(monitoring, "datetime", FrozenDatetime)
    market = deepcopy(market_context) if market_context is not None else _core_live_breadth_context(
        up_count=650, down_count=250, observed_at=NOW,
    )
    market["market_context_fetched_at"] = NOW.isoformat()
    monkeypatch.setattr(monitoring, "load_live_market_regime_context", lambda **kwargs: deepcopy(market))
    monkeypatch.setattr(monitoring, "load_live_sector_regime_context", lambda **kwargs: {})
    final_calls = []

    def final_boundary(**kwargs):
        final_calls.append(kwargs["command"])
        return PlaceBrokerOrderResult(status_code=409, payload={
            "block_reason": final_reason,
            "message": "fresh final liquidity evidence is still required",
        })

    monkeypatch.setattr(monitoring, "place_broker_order", final_boundary)
    app, engine = build_test_app(settings=settings, broker_adapter=adapter)
    try:
        with TestClient(app) as client:
            assert client.post("/controls/resume").status_code == 200
            quantity_policy = {
                "type": "core_sized", "target_quantity": quantity, "revision": 1,
                "calculated_at": (NOW - timedelta(minutes=1)).isoformat(),
                "valid_until": (NOW + timedelta(hours=1)).isoformat(),
                "sizing_inputs": {"price_contract_digest": "a" * 64, "sizing_price": "100"},
            } if quantity_type == "core_sized" else {"kind": "shares", "quantity": quantity}
            risk = {
                "market": "KOSPI", "exchange": "KRX", "trigger_direction": "at_or_below",
                "stop_price": "95", "target_price": "120", "chase_limit_price": "100",
                **(risk_overrides or {}),
            }
            if tier is not None:
                risk["execution_feasibility_context"] = {"liquidity_tier": tier}
            risk, quantity_policy = _bound_kis_item_payloads(
                settings=app.state.settings, risk_context=risk, quantity_policy=quantity_policy,
            )
            with app.state.db_session_factory() as db:
                plan = ExecutionPlan(
                    external_plan_id="relative-liquidity-plan", source="kai-trading-core",
                    mode="live", market_date=NOW.date(), accepted_at=NOW - timedelta(minutes=1),
                    raw_payload={"items": [
                        {"intent": intent, "trigger_price": level,
                         "quantity_policy": {"linked_entry_item_key": "relative-entry"}}
                        for intent, level in (("target_sell", "120"), ("stop_sell", "95"))
                    ]},
                )
                db.add(ExecutionPlanItem(
                    plan=plan, symbol="005930", side="buy", intent="intraday_watch_buy",
                    status="watch_monitoring_active", provider="kis", venue="KRX", asset_class="stock",
                    decision_agent_name="signal-decider", source_plan_item_id="relative-entry",
                    trigger_price=Decimal("100"), limit_price=Decimal("100"),
                    quantity_policy=quantity_policy, risk_context=risk,
                ))
                db.commit()
            price = {
                "symbol": "005930", "price": "100", "bid": "99.9", "ask": "100",
                "observed_at": NOW.isoformat(), "freshness_source": "kis_exchange_orderbook_time",
                "turnover": turnover, "volume": "10000", "day_high": "103", "day_low": "95",
                "session_type": "regular", "normal_ordering_available": True,
                "provenance": {"field_sources": {side: {
                    "freshness_source": "kis_exchange_orderbook_time", "observed_at": NOW.isoformat(),
                } for side in ("bid", "ask")}},
                **(price_overrides or {}),
            }
            results = []
            for seconds, cycle_turnover in cycles or [(0, turnover)]:
                cycle_price = deepcopy(price)
                observed_at = (NOW + timedelta(seconds=seconds)).isoformat()
                cycle_price.update(observed_at=observed_at, turnover=cycle_turnover)
                for evidence in cycle_price["provenance"]["field_sources"].values():
                    evidence["observed_at"] = observed_at
                response = client.post("/monitoring/evaluate", json={
                    "observed_at": observed_at, "prices": [cycle_price],
                })
                assert response.status_code == 200, response.json()
                results.append(response.json())
            readback = client.get("/execution-plans").json()
            if cap_audits is not None:
                with app.state.db_session_factory() as db:
                    cap_audits.extend(db.scalars(select(ExecutionPlanItemAudit.payload).where(
                        ExecutionPlanItemAudit.event_type == "watch_buy_core_market_regime_capped",
                    )).all())
            return results, final_calls, readback
    finally:
        engine.dispose()


def test_small_core_order_below_legacy_turnover_floor_still_needs_final_evidence(monkeypatch, tmp_path):
    results, final_calls, readback = _monitor(monkeypatch, tmp_path)
    result = results[0]

    assert len(final_calls) == 1, (
        result["items"][0].get("block_reason"), result["items"][0].get("message"),
    )
    assert result["submitted_order_count"] == 0
    assert result["items"][0]["block_reason"] == "live_buy_recent_liquidity_unavailable"
    events = readback[0]["items"][0]["risk_context"]["monitoring_events"]
    check = next(event for event in events if event["event"] == "watch_buy_liquidity_precheck")
    assert check["liquidity_policy"] == "order_relative_v1"
    assert check["order_liquidity"]["status"] == "pending_final"


def test_large_core_order_is_blocked_by_order_relative_day_capacity(monkeypatch, tmp_path):
    results, final_calls, _readback = _monitor(monkeypatch, tmp_path, quantity=6000)

    assert final_calls == []
    assert results[0]["items"][0]["block_reason"] == "order_liquidity_day_capacity_exceeded"
    assert results[0]["items"][0]["status"] == "watch_buy_triggered_blocked"


def test_frozen_very_weak_tier_uses_current_order_capacity(monkeypatch, tmp_path):
    results, final_calls, _readback = _monitor(monkeypatch, tmp_path, tier="very_weak")

    assert len(final_calls) == 1
    assert results[0]["items"][0]["block_reason"] == "live_buy_recent_liquidity_unavailable"


@pytest.mark.parametrize(("policy", "quantity_type", "tier", "reason"), [
    ("legacy", "core_sized", None, "low_trigger_turnover"),
    ("legacy", "core_sized", "very_weak", "watch_buy_very_weak_liquidity"),
    ("order_relative_v1", "shares", None, "low_trigger_turnover"),
])
def test_legacy_and_non_core_monitoring_keep_existing_liquidity_rules(
    monkeypatch, tmp_path, policy, quantity_type, tier, reason,
):
    results, final_calls, _readback = _monitor(
        monkeypatch, tmp_path, policy=policy, quantity_type=quantity_type, tier=tier,
    )

    assert final_calls == []
    assert results[0]["items"][0]["block_reason"] == reason


@pytest.mark.parametrize(("overrides", "turnover", "reason"), [
    ({}, None, "cumulative_liquidity_unavailable"),
    ({"volume": "0"}, "50000000", "zero_trigger_volume"),
    ({}, "0", "zero_trigger_turnover"),
    ({"day_low": None}, "50000000", "missing_day_high_low"),
])
def test_new_policy_preserves_missing_and_zero_market_evidence_guards(
    monkeypatch, tmp_path, overrides, turnover, reason,
):
    results, final_calls, _readback = _monitor(
        monkeypatch, tmp_path, turnover=turnover, price_overrides=overrides,
    )

    assert final_calls == []
    assert results[0]["items"][0]["block_reason"] == reason


def test_capacity_failure_rechecks_after_cooldown_without_a_new_price_cross(monkeypatch, tmp_path):
    results, final_calls, _readback = _monitor(
        monkeypatch, tmp_path, quantity=6000,
        cycles=[(0, "50000000"), (4, "100000000"), (5, "100000000")],
    )

    assert results[0]["items"][0]["block_reason"] == "order_liquidity_day_capacity_exceeded"
    assert results[1]["items"][0]["block_reason"] == "retry_cooldown"
    assert results[2]["items"][0]["block_reason"] == "live_buy_recent_liquidity_unavailable"
    assert len(final_calls) == 1


@pytest.mark.parametrize("reason", [
    "live_buy_order_liquidity_capacity_exceeded",
    "live_buy_cumulative_liquidity_unavailable",
    "live_buy_recent_liquidity_unavailable",
    "live_buy_recent_liquidity_invalid",
    "live_buy_liquidity_usage_unavailable",
    "live_buy_liquidity_order_notional_unavailable",
    "live_buy_liquidity_numeric_evidence_invalid",
])
def test_final_liquidity_rejection_keeps_monitoring_with_cooldown(monkeypatch, tmp_path, reason):
    results, final_calls, _readback = _monitor(
        monkeypatch, tmp_path, final_reason=reason,
        cycles=[(0, "50000000"), (4, "50000000"), (5, "50000000")],
    )

    assert results[0]["items"][0]["block_reason"] == reason
    assert results[0]["items"][0]["status"] == "watch_buy_triggered_blocked"
    assert results[1]["items"][0]["block_reason"] == "retry_cooldown"
    assert results[2]["items"][0]["block_reason"] == reason
    assert len(final_calls) == 2
    assert all(result["submitted_order_count"] == 0 for result in results)


def test_new_policy_does_not_accept_untrusted_executable_quotes(monkeypatch, tmp_path):
    results, final_calls, _readback = _monitor(
        monkeypatch, tmp_path, price_overrides={"freshness_source": "local_receipt_time"},
    )

    assert final_calls == []
    assert results[0]["items"][0]["outcome"] == "untrusted_quote_provenance"


def test_new_policy_cannot_make_zero_core_quantity_executable(monkeypatch, tmp_path):
    results, final_calls, _readback = _monitor(monkeypatch, tmp_path, quantity=0)

    assert final_calls == []
    assert results[0]["items"][0]["outcome"] == "invalid_configuration"
