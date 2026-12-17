"""Live-mode regression with a local clock, a fresh DB session per tick and a fake KIS."""
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal as D

from app.broker.base import BrokerAccountSnapshot, BrokerConfig, BrokerLiveMarketContext
from app.core.config import Settings
from app.models.runtime import ExecutionPlanItem
from app.services import broker_orders, core_quantity, monitoring
from app.services.core_buy_authority import apply_core_buy_authority_observation
from app.services.core_handoff_v4 import persisted_core_plan_contract_ack
from app.services.krx_rebound_plan import entry_band
from fastapi.testclient import TestClient
from sqlalchemy import select
from test_broker_auth import (
    StubBrokerAdapter,
    build_order_placement,
    build_test_app,
    build_token_grant,
)
from test_core_buy_authority import _command
from test_core_handoff_v4 import _refresh_material_fingerprint
from test_krx_rebound_plan import NOW, quote, rebound_plan
from test_trigger_time_market_integrity import _core_live_breadth_context


def test_live_rebound_waits_for_pullback_and_rechecks_book_before_one_capped_order(monkeypatch, tmp_path):
    now = NOW
    final_ask = D(3605)

    class ClockMeta(type):
        def __instancecheck__(cls, obj):
            return isinstance(obj, datetime)

    class Clock(datetime, metaclass=ClockMeta):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz) if tz is not None else now.replace(tzinfo=None)

    class Broker(StubBrokerAdapter):
        def get_live_market_context(self, token, *, symbol, **kwargs):
            return BrokerLiveMarketContext(
                symbol=symbol, exchange="KRX", observed_at=now,
                bid=final_ask - 10, ask=final_ask, normal_ordering_available=True,
                freshness_source="kis_exchange_orderbook_time",
            )

        def get_intraday_liquidity_snapshot(self, token, **kwargs):
            snapshot = super().get_intraday_liquidity_snapshot(token, **kwargs)
            start = snapshot.observed_at - timedelta(minutes=10)
            window = {
                "status": "ready", "basis": "same_response_cumulative_turnover_difference",
                "start_at": start.isoformat(), "end_at": snapshot.observed_at.isoformat(),
                "window_seconds": 600, "endpoint": snapshot.payload["endpoint"],
                "tr_id": snapshot.payload["tr_id"],
            }
            return replace(
                snapshot, day_low=D(3580), day_high=D(3900), recent_turnover=D(3000000),
                recent_window_start_at=start, recent_window_seconds=600,
                payload={**snapshot.payload, "recent_turnover_window": window},
            )

    settings = Settings(
        database_url=f"sqlite:///{tmp_path / 'rebound.db'}",
        runtime_mode="live", krx_watch_rebound_enabled=True, automation_enabled=True, domestic_order_session_routing_enabled=False,
        nxt_eligible_sync_enabled=False, watch_buy_liquidity_policy="order_relative_v1",
        kis_app_key="test-key", kis_app_secret="test-secret", kis_account_number="12345678",
        kis_token_cache_directory=str(tmp_path / "tokens"), account_drawdown_gate_enabled=True,
        account_drawdown_recovery_scope_secret="rebound-scope-secret-at-least-32-bytes",
        market_regime_guard_enabled=False, market_context_enabled=False,
        kis_krx_round_trip_non_spread_cost_bps=D(50),
    )
    broker = Broker(
        config=BrokerConfig(provider="kis", mode="live", configured=True, api_base_url="https://broker.invalid"),
        token_grant=build_token_grant(), order_placement=build_order_placement(broker_order_id="rebound-order"),
        account_snapshot=BrokerAccountSnapshot(
            observed_at=now, source="test:account", available_cash=D(10000000), buying_power=D(10000000),
            total_asset_value=D(10000000), previous_total_asset_value=D(10000000), unrealized_pnl=D(0),
            holdings=[], open_orders=[], holdings_complete=True, open_orders_complete=True,
        ),
    )
    monkeypatch.setattr(core_quantity, "utc_now", lambda: now)
    monkeypatch.setattr(monitoring, "datetime", Clock)
    monkeypatch.setattr(broker_orders, "datetime", Clock)
    monkeypatch.setattr(broker_orders, "_final_buy_boundary_checked_at", lambda **kwargs: now)
    monkeypatch.setattr(broker_orders, "monotonic", lambda: 0.0)
    monkeypatch.setattr(monitoring, "load_live_market_regime_context", lambda **kwargs:
                        _core_live_breadth_context(up_count=650, down_count=250, observed_at=now))
    monkeypatch.setattr(monitoring, "load_live_sector_regime_context", lambda **kwargs: {})

    app, engine = build_test_app(settings=settings, broker_adapter=broker)
    settings = app.state.settings
    payload = rebound_plan()
    payload["mode"] = "live"
    payload["metadata"]["account_reference"] = "KIS:12345678-01"
    for row in payload["items"]:
        row["risk_context"]["account_reference"] = "KIS:12345678-01"
    entry = payload["items"][0]
    entry["quantity_policy"]["sizing_inputs"]["risk_distance"] = "21"
    entry["risk_context"].update(stop_price="3675", target_price="4325", market_regime_context={"market": "KOSPI"})
    _refresh_material_fingerprint(payload)

    def cycle(second, ask):
        nonlocal now
        price = quote(second, ask)
        price.day_high, price.volume, price.turnover = D(3900), D(500000), D(2000000000 + second)
        price.session_type, price.normal_ordering_available = "regular", True
        now = price.observed_at
        broker.account_snapshot = replace(broker.account_snapshot, observed_at=now)
        with app.state.db_session_factory() as db:
            result = monitoring.run_autonomous_monitoring_cycle(
                settings=settings, db=db, adapter=broker, prices=[price], symbols=[price.symbol], now=now,
            )
            db.commit()
            return next(iter(result.payload["items"]), None)

    with TestClient(app) as client:
        accepted = client.post("/v4/execution-plans", json=payload)
        assert accepted.status_code == 201, accepted.text
        assert client.post("/controls/resume").status_code == 200
        with app.state.db_session_factory() as db:
            apply_core_buy_authority_observation(
                settings=settings, db=db, command=_command(
                    action="allow", source_observed_at=now, evaluated_at=now, market_date=now.date(),
                ), now=now,
            )
            db.commit()
        for second, ask in [(0, 3605), (10, 3640), (20, 3660), (25, 3620)]:
            row = cycle(second, ask)
            assert str(row.get("block_reason")).startswith("krx_rebound_"), row
        assert not broker.order_calls and not broker.intraday_liquidity_calls
        blocked = cycle(30, 3610)
        assert blocked.get("block_reason") == "live_buy_rebound_changed", blocked
        assert not broker.order_calls
        final_ask = D(3610)
        replay = cycle(30, 3610)
        assert replay["outcome"] != "submitted"
        assert not broker.order_calls
        retry = cycle(45, 3610)
        assert retry["outcome"] == "submitted", str(retry)
        cycle(55, 3610)
        order, = broker.order_calls
        # Original allowance 10 × 21 = 210 KRW, repriced worst-case distance 35 KRW.
        assert (order.order_type, order.limit_price, order.quantity) == ("limit", D(3610), 6)
        with app.state.db_session_factory() as db:
            entry = db.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
            assert persisted_core_plan_contract_ack(entry.plan)
            assert D(entry_band(entry)["cap"]) == D(3610)
            assert entry.quantity_policy["target_quantity"] == 10
            assert core_quantity.core_quantity_state(db=db, item=entry)["open_quantity"] == 6
            exits = {item.intent: item.trigger_price for item in entry.plan.items if item.side == "sell"}
            assert exits == {"stop_sell": D(3575), "target_sell": D(3760)}
    engine.dispose()
