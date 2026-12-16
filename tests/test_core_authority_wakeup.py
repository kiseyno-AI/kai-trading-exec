import asyncio
from datetime import UTC, datetime

import pytest
from app.core.config import Settings
from app.services import autonomous_runtime as runtime


@pytest.mark.parametrize("worker,wait_for_quote", [
    ("monitoring", False), ("monitoring", True), ("dispatch", False),
])
def test_core_recovery_wakes_serial_worker_from_api_thread(monkeypatch, worker, wait_for_quote):
    async def scenario():
        coordinator = runtime.AutonomousRuntimeCoordinator(
            settings=Settings(
                database_url="sqlite:///:memory:", runtime_mode="live",
                runtime_broker_provider="kis", autonomous_runtime_enabled=True,
                market_context_enabled=True, market_context_base_url="http://core.invalid",
                market_context_bearer_token="test",
            ),
            session_factory=None,
            broker_adapter_factory=lambda _: None,
        )
        waiting = asyncio.Event()
        first_started = asyncio.Event()
        finish_first = asyncio.Event()
        second_started = asyncio.Event()
        calls = []
        if wait_for_quote:
            coordinator._monitoring_runtime_snapshot = runtime.MonitoringRuntimeSnapshot(
                loaded_at=datetime.now(UTC), symbols=["005930"], positions_by_symbol={},
                items=[runtime.CachedMonitoringItem("entry", "005930", "intraday_watch_buy",
                                                    "watch_monitoring_active", None)],
                filled_today_symbols=[],
            )
            monkeypatch.setattr(runtime, "_is_regular_market_session", lambda **_: True)

            async def quote(_):
                waiting.set()
                await asyncio.Event().wait()

            monkeypatch.setattr(runtime, "_load_core_orderbook_snapshot", quote)
        else:
            monkeypatch.setattr(coordinator, "_record_worker_schedule", lambda **_: waiting.set())

        async def cycle(started_at):
            calls.append(started_at)
            if len(calls) == 1:
                first_started.set()
                await finish_first.wait()
            else:
                second_started.set()
            return {"status_code": 200}

        prior = asyncio.all_tasks()
        task = asyncio.create_task(
            coordinator._run_periodic_loop(worker_key=worker, interval_seconds=60, cycle=cycle)
        )
        setattr(coordinator, f"_{worker}_task", task)
        try:
            await asyncio.wait_for(waiting.wait(), 1)
            await asyncio.to_thread(coordinator.wake_for_core_buy_recovery)
            await asyncio.wait_for(first_started.wait(), 1)
            # A burst during evaluation must queue just one fresh pass.
            for _ in range(3):
                await asyncio.to_thread(coordinator.wake_for_core_buy_recovery)
            assert len(calls) == 1
            finish_first.set()
            await asyncio.wait_for(second_started.wait(), 1)
            await asyncio.sleep(0.01)
            assert len(calls) == 2
        finally:
            finish_first.set()
            await coordinator.stop()

        await asyncio.to_thread(coordinator.wake_for_core_buy_recovery)
        assert asyncio.all_tasks() == prior

    asyncio.run(scenario(), debug=True)


@pytest.mark.parametrize("quote_error", [False, True])
def test_recovery_signal_survives_a_simultaneous_urgent_quote_or_quote_error(monkeypatch, quote_error):
    async def scenario():
        coordinator = runtime.AutonomousRuntimeCoordinator(
            settings=Settings(), session_factory=None, broker_adapter_factory=lambda _: None,
        )
        urgent = runtime.MonitoringQuoteWake("005930", frozenset())

        async def quote(*_, **kwargs):
            coordinator._monitoring_buy_recovery.set()
            if quote_error:
                raise RuntimeError("unavailable quote")
            return urgent

        monkeypatch.setattr(coordinator, "_wait_for_monitoring_quote", quote)
        schedule = runtime.PeriodicLoopSchedule(
            delay_seconds=60, cadence_mode="startup", next_wake_at=datetime.now(UTC),
        )
        wait = coordinator._wait_for_monitoring_trigger
        deadline = asyncio.get_running_loop().time() + 60
        first = await wait(schedule, deadline=deadline, allow_urgent=True)
        if not quote_error:
            assert first is urgent
            assert await wait(schedule, deadline=deadline, allow_urgent=False) is None
        else:
            assert first is None
        assert not coordinator._monitoring_buy_recovery.is_set()

    asyncio.run(scenario())
