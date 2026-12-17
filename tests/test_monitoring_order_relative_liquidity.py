from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

from fastapi.testclient import TestClient
import pytest

from app.broker.base import BrokerAccountHolding, BrokerAccountSnapshot, BrokerConfig
from app.core.config import Settings
from app.models.runtime import ExecutionPlan, ExecutionPlanItem, ExecutionPlanItemAudit, ExecutionPosition
from sqlalchemy import select
from app.services import core_quantity, live_market_context, monitoring
from app.services.broker_orders import PlaceBrokerOrderResult
from app.services.position_identity import build_position_identity
from test_broker_auth import (
    StubBrokerAdapter,
    _bound_kis_item_payloads,
    build_test_app,
    build_token_grant,
    _seed_exact_strategy_family_for_sell_items,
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
             settings_overrides=None, market_context=None, risk_overrides=None, cap_audits=None,
             stock_baseline=None, stock_history=None, price_cycles=None,
             decision_agent_name='signal-decider', sector_loads=None,
             market_snapshot=None, core_fetches=None, watch_symbols=None, protective_sell=False, crosses=None):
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
            buying_power=Decimal("10000000"),
            holdings=[BrokerAccountHolding(symbol='099999', quantity=1, sellable_quantity=1,
                                          average_price=Decimal('100'))] if protective_sell else [],
            open_orders=[],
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
    if market_snapshot is not None:
        def fetch_market_snapshot(**_kwargs):
            if core_fetches is not None:
                core_fetches.append(1)
            if isinstance(market_snapshot, Exception):
                raise market_snapshot
            return deepcopy(market_snapshot)

        monkeypatch.setattr(live_market_context, '_fetch_market_snapshot', fetch_market_snapshot)
        monkeypatch.setattr(monitoring, 'load_live_market_regime_context', live_market_context.load_live_market_regime_context)
    def sector_context(**kwargs):
        if sector_loads is not None:
            sector_loads.append(kwargs['now'])
        return {}

    monkeypatch.setattr(monitoring, "load_live_sector_regime_context", sector_context)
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
                "calculated_at": (NOW + timedelta(seconds=price_cycles[0]['seconds'] if price_cycles else 0)
                                  - timedelta(minutes=1)).isoformat(),
                "valid_until": (NOW + timedelta(hours=1)).isoformat(),
                "sizing_inputs": {"price_contract_digest": "a" * 64, "sizing_price": "100"},
            } if quantity_type == "core_sized" else {"kind": "shares", "quantity": quantity}
            if stock_baseline is not None:
                quantity_policy['sizing_inputs']['stock_relative_baseline'] = stock_baseline
            if stock_history is not None:
                quantity_policy['sizing_inputs']['krx_stock_strength'] = stock_history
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
                symbols = watch_symbols or ['005930']
                for symbol in symbols:
                    db.add(ExecutionPlanItem(
                        plan=plan, symbol=symbol, side="buy", intent="intraday_watch_buy",
                        status="watch_monitoring_active", provider="kis", venue="KRX", asset_class="stock",
                        decision_agent_name=decision_agent_name, source_plan_item_id="relative-entry",
                        decision_snapshot_id=(str(stock_history['decision_snapshot_id']) if stock_history else
                                              str(stock_baseline['snapshot_id']) if stock_baseline else None),
                        source_market_date=(datetime.fromisoformat(stock_history['source_market_date']).date()
                                            if stock_history else
                                            datetime.fromisoformat(stock_baseline['previous_market_date']).date()
                                            if stock_baseline else None),
                        trigger_price=Decimal("100"), limit_price=Decimal("100"),
                        quantity_policy=deepcopy(quantity_policy), risk_context=deepcopy(risk),
                    ))
                if protective_sell:
                    sell_item = ExecutionPlanItem(
                        plan=plan, symbol='099999', side='sell', intent='stop_sell',
                        status='stop_sell_monitoring', provider='kis', venue='KRX', asset_class='stock',
                        trigger_price=Decimal('100'), quantity_policy={'kind': 'shares', 'quantity': 1},
                        risk_context=deepcopy(risk),
                    )
                    db.add(sell_item)
                    identity = build_position_identity(settings=settings, provider='kis', exchange='KRX')
                    db.add(ExecutionPosition(mode='live', symbol='099999', quantity=1,
                                             provider=identity.provider, account_scope=identity.account_scope,
                                             exchange=identity.exchange,
                                             average_price=Decimal('100'), updated_from='reconciliation'))
                db.commit()
                if protective_sell:
                    sell_id = sell_item.id
            if protective_sell:
                _seed_exact_strategy_family_for_sell_items(app, sell_item_ids=[sell_id], quantity=1,
                                                           entry_price=Decimal('100'))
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
            observations = price_cycles or [
                {'seconds': seconds, 'turnover': cycle_turnover}
                for seconds, cycle_turnover in cycles or [(0, turnover)]
            ]
            for observation in observations:
                seconds, cycle_turnover = observation['seconds'], observation.get('turnover', turnover)
                cycle_price = deepcopy(price)
                cycle_at = NOW + timedelta(seconds=seconds)
                observed_at = cycle_at.isoformat()
                if price_cycles:
                    class CycleDatetime(datetime):
                        @classmethod
                        def now(cls, tz=None):
                            return cycle_at.astimezone(tz) if tz is not None else cycle_at.replace(tzinfo=None)

                    monkeypatch.setattr(monitoring, 'datetime', CycleDatetime)
                    monkeypatch.setattr(core_quantity, 'utc_now', lambda: cycle_at)
                    market.clear()
                    market.update(deepcopy(observation['market_context']))
                    market['market_context_fetched_at'] = observed_at
                    cycle_price.update({key: observation[key] for key in ('price', 'bid', 'ask') if key in observation})
                cycle_price.update(observed_at=observed_at, turnover=cycle_turnover)
                for evidence in cycle_price["provenance"]["field_sources"].values():
                    evidence["observed_at"] = observed_at
                response = client.post("/monitoring/evaluate", json={
                    "observed_at": observed_at,
                    "prices": [{**cycle_price, 'symbol': symbol} for symbol in symbols] + (
                        [{**cycle_price, 'symbol': '099999', 'price': '95', 'bid': '95', 'ask': '95.1'}]
                        if protective_sell else []
                    ),
                })
                assert response.status_code == 200, response.json()
                results.append(response.json())
                if crosses is not None:
                    with app.state.db_session_factory() as db:
                        item = db.scalars(select(ExecutionPlanItem)).one()
                        crosses.append(item.risk_context["watch_buy_trigger_cross"])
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


def test_core_buy_uses_one_account_snapshot_for_sizing_and_cash_per_touch(monkeypatch, tmp_path):
    reads = []
    original = monitoring._load_watch_buy_account_snapshot

    def read_snapshot(**kwargs):
        reads.append(1)
        return original(**kwargs)

    monkeypatch.setattr(monitoring, "_load_watch_buy_account_snapshot", read_snapshot)
    _, final_calls, _ = _monitor(monkeypatch, tmp_path, cycles=[(0, "50000000"), (60, "50000000")])
    assert len(final_calls) == 2
    assert len(reads) == 2


@pytest.mark.parametrize("observed_at", [
    None, NOW - timedelta(seconds=301), NOW + timedelta(seconds=6), NOW.replace(tzinfo=None),
])
def test_core_cash_still_requires_current_complete_order_coverage(monkeypatch, tmp_path, observed_at):
    reads = []
    original = monitoring._load_watch_buy_account_snapshot

    def read_snapshot(**kwargs):
        reads.append(1)
        snapshot = original(**kwargs)
        if observed_at is not None:
            return replace(snapshot, observed_at=observed_at)
        return replace(snapshot, open_orders_complete=False)

    monkeypatch.setattr(monitoring, "_load_watch_buy_account_snapshot", read_snapshot)
    results, final_calls, _ = _monitor(monkeypatch, tmp_path)
    assert final_calls == []
    assert results[0]["items"][0]["block_reason"] == "account_snapshot_unavailable"
    assert len(reads) == (2 if observed_at is not None else 1)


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


def test_pre_dispatch_failure_needs_a_new_qualifying_quote(monkeypatch, tmp_path):
    crosses = []
    cutoff = NOW.astimezone(timezone(timedelta(hours=9))).isoformat()
    results, final_calls, _ = _monitor(
        monkeypatch, tmp_path, final_reason="account_drawdown_snapshot_unavailable", crosses=crosses,
        risk_overrides={"chase_limit_price": "102", "watch_buy_trigger_cross": {
            "direction": "at_or_below", "observed_at": NOW.isoformat(),
            "retry_requires_quote_after": cutoff,
        }},
        price_cycles=[{
            "seconds": seconds, "ask": ask,
            "market_context": _core_live_breadth_context(
                up_count=650, down_count=250, observed_at=NOW + timedelta(seconds=seconds),
            ),
        } for seconds, ask in [(0, "100"), (4, "101"), (5, "100"), (6, "100")]],
    )
    assert all(result["items"][0]["outcome"] == "waiting" for result in results[:2])
    assert [cross["retry_requires_quote_after"] for cross in crosses[:2]] == [cutoff, cutoff]
    assert crosses[2]["observed_at"] == (NOW + timedelta(seconds=5)).isoformat()
    assert all("retry_requires_quote_after" not in cross for cross in crosses[2:])
    assert results[2]["items"][0]["block_reason"] == "account_drawdown_snapshot_unavailable"
    assert results[3]["items"][0]["block_reason"] == "retry_cooldown"
    assert len(final_calls) == 1


def test_core_stop_holds_entries_without_account_reads_until_a_fresh_recovery(monkeypatch, tmp_path):
    reads = []
    original = monitoring._load_watch_buy_account_snapshot

    def read_snapshot(**kwargs):
        reads.append(core_quantity.utc_now())
        return original(**kwargs)

    monkeypatch.setattr(monitoring, "_load_watch_buy_account_snapshot", read_snapshot)
    crosses = []
    results, final_calls, _ = _monitor(
        monkeypatch, tmp_path, crosses=crosses,
        risk_overrides={"stop_price": "80"}, price_overrides={"day_low": "93.9"},
        price_cycles=[{
            "seconds": seconds, "ask": ask, "bid": bid, "price": "100",
            "market_context": _core_live_breadth_context(
                up_count=650, down_count=250, observed_at=NOW + timedelta(seconds=seconds),
            ),
        } for seconds, ask, bid in [
            (0, "94", "93.9"), (1, "95", "94.9"), (1, "100", "99.9"), (2, "100", "99.9"),
        ]],
    )
    assert [row["items"][0]["block_reason"] for row in results[:2]] == ["live_buy_stop_geometry_invalid"] * 2
    assert all(row["items"][0]["status"] == "watch_buy_triggered_blocked" for row in results[:2])
    assert results[2]["items"][0]["outcome"] == "waiting"
    assert crosses[2]["retry_requires_quote_after"] == (NOW + timedelta(seconds=1)).isoformat()
    assert "retry_requires_quote_after" not in crosses[3]
    assert len(final_calls) == 1 and reads == [NOW + timedelta(seconds=2)]


def test_new_policy_does_not_accept_untrusted_executable_quotes(monkeypatch, tmp_path):
    results, final_calls, _readback = _monitor(
        monkeypatch, tmp_path, price_overrides={"freshness_source": "local_receipt_time"},
    )

    assert final_calls == []
    assert results[0]["items"][0]["outcome"] == "untrusted_quote_provenance"


def test_new_policy_cannot_make_zero_core_quantity_executable(monkeypatch, tmp_path):
    results, final_calls, _readback = _monitor(monkeypatch, tmp_path, quantity=0)

    assert final_calls == []
    assert results[0]["evaluated_item_count"] == 0
    assert results[0]["submitted_order_count"] == 0


def test_core_cash_rereads_after_slow_preparation_even_with_long_account_ttl(monkeypatch, tmp_path):
    reads = []
    original = monitoring._load_watch_buy_account_snapshot

    def read_snapshot(**kwargs):
        reads.append(1)
        snapshot = original(**kwargs)
        if len(reads) == 1:
            return replace(snapshot, observed_at=NOW - timedelta(seconds=11))
        return snapshot

    monkeypatch.setattr(monitoring, "_load_watch_buy_account_snapshot", read_snapshot)
    _, final_calls, _ = _monitor(monkeypatch, tmp_path)
    assert len(reads) == 2
    assert len(final_calls) == 1
