from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from unittest.mock import Mock

import pytest

from app.api.schemas.execution import MonitoringPriceRequest
from app.core.config import Settings
from app.services import autonomous_runtime as runtime

NOW = datetime(2026, 12, 18, 0, 3, tzinfo=UTC)
SOURCE = date(2026, 12, 17)


def _coordinator():
    settings = Settings(runtime_mode="live", automation_enabled=True, autonomous_runtime_enabled=True,
                        market_context_enabled=True, market_context_base_url="http://core.test",
                        watch_buy_liquidity_policy="order_relative_v1")
    return runtime.AutonomousRuntimeCoordinator(settings, Mock(), Mock())


def _watch(symbol, quantity=1):
    return runtime.CachedMonitoringItem(
        id=symbol, symbol=symbol, intent="intraday_watch_buy", status="watch_monitoring_pending",
        trigger_price=Decimal(10000), trigger_direction="at_or_below", provider="kis", exchange="KRX",
        prewarm_source=runtime._prewarm_source(
            source_date=SOURCE, plan_date=NOW.date(), now=NOW,
            policy={"type": "core_sized", "target_quantity": quantity,
                    "valid_until": (NOW + timedelta(hours=1)).isoformat()},
        ),
    )


def _price(symbol, ask, at=NOW):
    source = "kis_exchange_orderbook_time"
    return MonitoringPriceRequest(
        symbol=symbol, price=10000, ask=ask, observed_at=at, freshness_source=source,
        provenance={"field_sources": {"ask": {"freshness_source": source, "observed_at": at.isoformat()}}},
    )


def test_prewarm_keeps_io_off_price_loop_and_prioritizes_active_close_asks(monkeypatch):
    c = _coordinator()
    items = [_watch("005930"), _watch("000660"), _watch("000001", 0), _watch("000002")]
    snapshot = runtime.MonitoringRuntimeSnapshot(NOW, [i.symbol for i in items], {}, items, [])
    c._monitoring_runtime_snapshot = snapshot
    prices = [_price("005930", 10100), _price("000660", 10010), _price("000001", 10001), _price("000002", 12000)]
    sector, market, account = Mock(return_value={"sector_context_status": "ready"}), Mock(), Mock()
    monkeypatch.setattr(runtime, "load_live_sector_regime_context", sector)
    monkeypatch.setattr(runtime, "load_live_market_regime_context", market)
    monkeypatch.setattr(runtime, "prewarm_watch_account", account)
    c._evaluate_cached_monitoring_cycle(runtime_snapshot=snapshot, prices=prices, started_at=NOW)
    assert not any(mock.called for mock in (sector, market, account))
    for lane in ("market", "sector", "account"):
        c._prepare_watch_evidence(lane, NOW)
    assert market.call_count == account.call_count == sector.call_count == 1
    assert sector.call_args.kwargs["symbol"] == "000660"
    assert sector.call_args.kwargs["source_market_date"] == SOURCE
    c._prepare_watch_evidence("sector", NOW + timedelta(seconds=5))
    assert sector.call_args.kwargs["symbol"] == "005930"
    c._prepare_watch_evidence("sector", NOW + timedelta(seconds=10))
    assert sector.call_count == 2
    c.invalidate_monitoring_runtime_snapshot(reason="test")
    c._prepare_watch_evidence("market", NOW + timedelta(seconds=20))
    assert market.call_count == 1


@pytest.mark.parametrize("quantity,ask,age", [(0,10010,0), (1,12000,0), (1,10010,80), (1,None,0)])
def test_unusable_or_distant_quote_never_schedules_ledger_or_sector(monkeypatch, quantity, ask, age):
    c = _coordinator()
    snapshot = runtime.MonitoringRuntimeSnapshot(NOW, ["000660"], {}, [_watch("000660", quantity)], [])
    c._monitoring_runtime_snapshot = snapshot
    never = Mock(side_effect=AssertionError("unneeded I/O"))
    monkeypatch.setattr(runtime, "load_live_sector_regime_context", never)
    monkeypatch.setattr(runtime, "prewarm_watch_account", never)
    c._evaluate_cached_monitoring_cycle(
        runtime_snapshot=snapshot, prices=[_price("000660", ask, NOW - timedelta(seconds=age))], started_at=NOW,
    )
    for lane in ("account", "sector"):
        c._prepare_watch_evidence(lane, NOW)
    assert not never.called


def test_stalled_sector_does_not_starve_next_name_or_account_during_dispatch(monkeypatch):
    c = _coordinator()
    items = [_watch("005930"), _watch("000660")]
    snapshot = runtime.MonitoringRuntimeSnapshot(NOW, [i.symbol for i in items], {}, items, [])
    c._monitoring_runtime_snapshot = snapshot
    prices = [_price("005930", 10001), _price("000660", 10010)]
    sector = Mock(return_value={"sector_context_status": "unavailable"})
    monkeypatch.setattr(runtime, "load_live_sector_regime_context", sector)
    account = Mock()
    monkeypatch.setattr(runtime, "prewarm_watch_account", account)
    c._evaluate_cached_monitoring_cycle(runtime_snapshot=snapshot, prices=prices, started_at=NOW)
    with c._monitoring_cycle_mutex:
        c._prepare_watch_evidence("account", NOW)
    assert not account.called
    for delay in (0, 10, 20):
        c._prepare_watch_evidence("sector", NOW + timedelta(seconds=delay))
    assert [call.kwargs["symbol"] for call in sector.call_args_list] == ["005930", "000660", "005930"]


def test_prewarm_source_rejects_expired_or_previous_day_authority():
    policy = {"type": "core_sized", "target_quantity": 1, "valid_until": NOW.isoformat()}
    assert runtime._prewarm_source(source_date=SOURCE, plan_date=NOW.date(), policy=policy, now=NOW) is None
    policy["valid_until"] = (NOW + timedelta(hours=1)).isoformat()
    assert runtime._prewarm_source(source_date=SOURCE, plan_date=SOURCE, policy=policy, now=NOW) is None


def test_refresh_drops_removed_symbols_from_prewarm(monkeypatch):
    c = _coordinator()
    c._watch_asks = {symbol: _price(symbol, 10010) for symbol in ("000660", "005930")}
    snapshot = runtime.MonitoringRuntimeSnapshot(NOW, ["000660"], {}, [_watch("000660")], [])
    monkeypatch.setattr(c, "_load_monitoring_runtime_snapshot", lambda _: snapshot)
    c._refresh_monitoring_runtime_snapshot(loaded_at=NOW, reason="new watch", reconcile_broker=False)
    assert set(c._watch_asks) == {"000660"}


def test_reused_proof_does_not_postpone_the_next_refresh_past_expiry(monkeypatch):
    c = _coordinator()
    snapshot = runtime.MonitoringRuntimeSnapshot(NOW, ["000660"], {}, [_watch("000660")], [])
    c._monitoring_runtime_snapshot = snapshot
    c._watch_asks = {"000660": _price("000660", 10010)}
    sector = Mock(return_value={
        "sector_context_status": "ready",
        "sector_context_fetched_at": (NOW - timedelta(seconds=49)).isoformat(),
    })
    monkeypatch.setattr(runtime, "load_live_sector_regime_context", sector)
    for seconds in (0, 1, 5):
        c._prepare_watch_evidence("sector", NOW + timedelta(seconds=seconds))
    assert sector.call_count == 2
