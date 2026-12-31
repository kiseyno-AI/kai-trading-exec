from pathlib import Path
from types import SimpleNamespace

from app.core.config import Settings
from app.services.four_runtime import configured_runners, run_family


def test_inactive_worker_has_no_file_or_network_dependency(tmp_path, monkeypatch):
    monkeypatch.delenv("KAI_EXEC_FOUR_WORKER_ROOT", raising=False)
    assert configured_runners(Settings(), None) == {}
    monkeypatch.setenv("KAI_EXEC_FOUR_WORKER_ROOT", str(tmp_path))
    assert configured_runners(Settings(runtime_mode="live"), None) == {}
    assert configured_runners(Settings(automation_enabled=True), None) == {}
    assert not list(tmp_path.iterdir())


def test_missing_etf_credentials_cannot_disable_stock_consumer(tmp_path, monkeypatch):
    root = tmp_path / "private"
    root.mkdir(mode=0o700)
    manifest = root / "funding.json"
    manifest.touch(mode=0o600)
    Path(str(manifest) + ".sqlite").touch(mode=0o600)
    for family in ("stock", "etf"):
        folder = root / family
        folder.mkdir(mode=0o700)
        for name in ("inbox", "records"):
            (folder / name).mkdir(mode=0o700)
    monkeypatch.setenv("KAI_EXEC_FOUR_WORKER_ROOT", str(root))
    monkeypatch.setenv("KAI_EXEC_FOUR_FUNDING_MANIFEST", str(manifest))
    settings = Settings(runtime_mode="live", runtime_broker_provider="kis", automation_enabled=True)
    runners = configured_runners(settings, None)
    assert set(runners) == {"stock"}
    assert runners["stock"].gateway.routes.etf is None
    assert runners["stock"].inbox == root / "stock" / "inbox"
    monkeypatch.setenv("KAI_EXEC_FOUR_FUNDING_MANIFEST", str(root / "etf" / "funding.json"))
    assert not configured_runners(settings, None)


def test_shutdown_drains_in_progress_tick(tmp_path):
    import asyncio
    import threading

    started = threading.Event()
    finish = threading.Event()

    def tick():
        started.set()
        assert finish.wait(3)
        return {"executed": 1}

    async def run():
        stop = asyncio.Event()
        task = asyncio.create_task(run_family("stock", SimpleNamespace(inbox=tmp_path, tick=tick), stop))
        assert await asyncio.to_thread(started.wait, 2)
        stop.set()
        await asyncio.sleep(0)
        assert not task.done()
        finish.set()
        await asyncio.wait_for(task, 3)
    asyncio.run(run())


def test_feed_snapshot_is_single_use_and_does_not_escape_one_tick(monkeypatch):
    from unittest.mock import Mock

    from app.services import four_gateway, four_runtime
    adapter = Mock()
    first, second, third = object(), object(), object()
    adapter.get_account_snapshot.side_effect = [first, second, third]
    gateway = Mock()
    gateway.issuer.authority.settings = adapter.settings

    def publish(family, runner):
        assert family == "stock"
        assert four_gateway.prepare_four_snapshot(gateway, adapter, "t") is first

    def consume():
        assert four_gateway._submission_snapshot(gateway, adapter, "t") is first
        assert four_gateway._submission_snapshot(gateway, adapter, "t") is second
        return {"executed": 1}
    monkeypatch.setattr(four_runtime, "_publish", publish)
    runner = SimpleNamespace(tick=consume, gateway=gateway)
    assert four_runtime._cycle("stock", runner, True) == {"executed": 1}
    assert four_gateway._submission_snapshot(gateway, adapter, "t") is third


def test_failed_feed_does_not_stop_reconciliation(monkeypatch):
    from unittest.mock import Mock

    from app.services import four_runtime
    runner = Mock()
    runner.tick.return_value = {"reconciled": 1}
    monkeypatch.setattr(four_runtime, "_publish", Mock(side_effect=TimeoutError))
    assert four_runtime._cycle("etf", runner, True) == {"reconciled": 1}


def test_live_stock_cycle_rechecks_token_and_reuses_only_fresh_broker_facts(tmp_path, monkeypatch):
    from datetime import UTC, datetime, timedelta
    from unittest.mock import Mock

    from app.broker import kis
    from app.services import four_gateway, four_runtime
    from app.services.four_routes import AccountBook, SplitAccounts
    from test_kis_single_price import _response

    settings = Settings(runtime_mode="live", runtime_broker_provider="kis", kis_app_key="test", kis_app_secret="test",
                        kis_token_cache_directory=str(tmp_path))
    route = AccountBook(settings, tmp_path / "stock")
    gateway = four_gateway.FourGateway(SplitAccounts(route), Mock())
    stamp = datetime(2027, 1, 4, 1, 8, tzinfo=UTC)
    clock = Mock(now=Mock(return_value=stamp))
    monkeypatch.setattr(kis, "datetime", clock)
    grants = Mock(side_effect=[SimpleNamespace(access_token=v) for v in ("feed", "submit", "later")])
    monkeypatch.setattr(four_gateway, "issue_shared_kis_token", grants)
    get = Mock(side_effect=[_response(bass_dt="20270104", opnd_yn="Y"), _response(), _response(sltr_yn="Y")])
    monkeypatch.setattr(kis.UrllibJsonHttpClient, "get_json", get)
    monkeypatch.setattr(kis.KisBrokerAdapter, "get_account_snapshot", Mock(return_value=object()))
    params = {"symbol": "005745", "market_date": stamp.date()}

    def publish(*_):
        adapter, token = gateway._transport(route)
        assert adapter.is_krx_trading_day(token, market_date=stamp.date())
        four_gateway.prepare_four_snapshot(gateway, adapter, token)
        assert adapter.krx_entry_block_reason(token, **params) is None

    def consume():
        adapter, token = gateway._transport(route)
        assert token == "submit"
        assert adapter.is_krx_trading_day(token, market_date=stamp.date())
        assert adapter.krx_entry_block_reason(token, **params) is None
        assert get.call_count == 2
        clock.now.return_value = stamp + timedelta(seconds=settings.monitoring_max_quote_age_seconds + 1)
        assert adapter.krx_entry_block_reason(token, **params) == "single_price_liquidation"
        return {"executed": 1}

    monkeypatch.setattr(four_runtime, "_publish", publish)
    assert four_runtime._cycle("stock", SimpleNamespace(tick=consume), True) == {"executed": 1}
    adapter, _ = gateway._transport(route)
    assert adapter.cached_krx_entry_block_reason(**params) == kis.KIS_SINGLE_PRICE_UNAVAILABLE
    assert grants.call_count == get.call_count == 3


def test_live_stock_cycle_never_promotes_an_injected_transport_or_crosses_accounts(tmp_path, monkeypatch):
    from unittest.mock import Mock

    import pytest
    from app.broker.kis import KisBrokerAdapter
    from app.services import four_gateway, four_runtime
    from app.services.four_routes import AccountBook, SplitAccounts

    settings = Settings(runtime_mode="live", runtime_broker_provider="kis")
    stock = AccountBook(settings, tmp_path / "stock")
    etf = AccountBook(settings.model_copy(update={"kis_account_number": "87654321"}), tmp_path / "etf")
    gateway = four_gateway.FourGateway(SplitAccounts(stock, etf), Mock())
    other = four_gateway.FourGateway(gateway.routes, Mock())
    injected = KisBrokerAdapter(settings=settings, http_client=Mock())
    injected.get_account_snapshot = Mock()
    monkeypatch.setattr(four_gateway, "issue_shared_kis_token", Mock(return_value=SimpleNamespace(access_token="test")))
    monkeypatch.setattr(KisBrokerAdapter, "get_account_snapshot", Mock(return_value=object()))

    def consume():
        adapter, token = gateway._transport(stock)
        with pytest.raises(ValueError, match="untrusted_stock_transport"):
            four_gateway.prepare_four_snapshot(gateway, injected, token)
        injected.get_account_snapshot.assert_not_called()
        four_gateway.prepare_four_snapshot(gateway, adapter, token)
        assert other._transport(stock)[0] is not adapter
        assert gateway._transport(etf)[0] is not adapter
        assert gateway._transport(stock)[0] is adapter
        assert gateway._transport(stock)[0] is not adapter
        return {}

    four_runtime._cycle("stock", SimpleNamespace(tick=consume), False)


def test_unexpected_etf_configuration_fault_does_not_stop_stock_runtime(tmp_path, monkeypatch):
    from app.services import four_runtime

    def factory(root, family, stock, session_factory):
        if family == "etf":
            raise KeyError("bad enrollment")
        return "stock-worker"

    monkeypatch.setattr(four_runtime, "_runner", factory)
    monkeypatch.setenv("KAI_EXEC_FOUR_WORKER_ROOT", str(tmp_path))
    monkeypatch.setenv("KAI_EXEC_FOUR_FUNDING_MANIFEST", str(tmp_path / "funding.json"))
    settings = Settings(runtime_mode="live", runtime_broker_provider="kis", automation_enabled=True)
    assert configured_runners(settings, None) == {"stock": "stock-worker"}
