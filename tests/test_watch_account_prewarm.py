from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from app.broker.kis import KIS_ORDER_CANCEL_PATH, KIS_ORDER_CASH_PATH, KisBrokerAdapter
from app.broker.kis_token_coordinator import build_kis_token_cache_store
from app.core.config import Settings
from app.services import watch_account_prewarm as prewarm
from app.services.runtime_shutdown import GuardedBrokerAdapter, RuntimeCycleFence
from test_kis_snapshot_integrity import QueueHttpClient, _response


def _balances():
    return [
        _response({"output1": [], "output2": [{"ord_psbl_cash": "1000"}]}),
        _response({"output1": []}),
    ]


def _issue(settings):
    now = datetime.now(UTC)
    build_kis_token_cache_store(settings).save_token(
        access_token="fake-token", token_type="Bearer", issued_at=now,
        expires_at=now + timedelta(hours=1), refresh_after=now + timedelta(minutes=50),
    )


@pytest.fixture
def live(tmp_path, monkeypatch):
    settings = Settings(
        runtime_mode="live", kis_app_key="fake-key", kis_app_secret="fake-secret",
        kis_account_number="12345678", watch_buy_liquidity_policy="order_relative_v1",
        kis_token_cache_directory=str(tmp_path / "cache"),
        execution_position_account_scope="shared-label",
    )
    _issue(settings)
    http = QueueHttpClient(_balances())
    adapter = GuardedBrokerAdapter(KisBrokerAdapter(settings=settings, http_client=http), RuntimeCycleFence())
    monkeypatch.setattr(prewarm, "_state", prewarm._State())
    return dict(settings=settings, adapter=adapter), http


def test_active_watch_gets_one_complete_sizing_snapshot_without_another_ledger_read(live):
    scope, http = live
    assert prewarm.prewarm_watch_account(**scope)
    snapshot = prewarm.take_watch_account(**scope)
    assert snapshot.available_cash == Decimal("1000")
    assert prewarm.take_watch_account(**scope) is None
    assert not prewarm.prewarm_watch_account(**scope)
    assert len(http.get_calls) == 2


@pytest.mark.parametrize("path", [KIS_ORDER_CASH_PATH, KIS_ORDER_CANCEL_PATH])
def test_even_ambiguous_domestic_post_discards_sizing_snapshot(live, path, monkeypatch):
    scope, http = live
    assert prewarm.prewarm_watch_account(**scope)

    def failed_post(**kwargs):
        assert prewarm.take_watch_account(**scope) is None
        raise TimeoutError

    monkeypatch.setattr(http, "post_json", failed_post)
    with pytest.raises(TimeoutError):
        scope["adapter"].http_client.post_json(url=f"https://example.invalid{path}")
    assert prewarm._state.mutations == 0
    assert prewarm.take_watch_account(**scope) is None


def test_monitoring_prepared_snapshot_replaces_sizing_and_reservation_read_only(monkeypatch, tmp_path):
    from app.broker.base import BrokerAccountSnapshot
    from app.services import core_buy_authority, monitoring
    from test_monitoring_order_relative_liquidity import _monitor, NOW

    monkeypatch.setattr(core_buy_authority, "is_core_managed_live_krx_buy", lambda **kw: True)
    monkeypatch.setattr(monitoring, "_watch_buy_runtime_veto", lambda **kw: None)
    monkeypatch.setattr(prewarm, "take_watch_account", lambda **kw: BrokerAccountSnapshot(
        observed_at=NOW, available_cash=Decimal("1000000"),
    ))
    reads = []
    monkeypatch.setattr(monitoring, "_load_watch_buy_account_snapshot", lambda **kw: reads.append(1) or "duplicate ledger")
    results, final, _ = _monitor(monkeypatch, tmp_path)
    assert reads == []
    assert len(final) == 1
    assert results[0]["items"][0]["block_reason"] == "live_buy_recent_liquidity_unavailable"


@pytest.mark.parametrize("change", ["account", "generation", "expired", "invalidation"])
def test_prepared_snapshot_never_survives_scope_or_freshness_change(live, monkeypatch, change):
    scope, http = live
    assert prewarm.prewarm_watch_account(**scope)
    if change == "account":
        settings = scope["settings"].model_copy(update={"kis_account_number": "87654321"})
        scope = dict(settings=settings, adapter=KisBrokerAdapter(settings=settings, http_client=http))
    elif change == "generation":
        _issue(scope["settings"])
    elif change == "invalidation":
        prewarm.invalidate_watch_account()
    else:
        class Later(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.now(tz) + timedelta(seconds=11)

        monkeypatch.setattr(prewarm, "datetime", Later)
    assert prewarm.take_watch_account(**scope) is None


def test_active_shared_authority_is_required_and_never_issued_by_prewarm(live):
    scope, http = live
    settings = scope["settings"].model_copy(update={"kis_app_key": "another-key"})
    scope = dict(settings=settings, adapter=KisBrokerAdapter(settings=settings, http_client=http))
    assert not prewarm.prewarm_watch_account(**scope)
    assert not http.get_calls


@pytest.mark.parametrize("fault", ["holdings", "orders", "error", "stale", "future", "nonfinite", "none"])
def test_unusable_ledger_never_seeds_sizing(live, monkeypatch, fault):
    from dataclasses import replace
    from app.broker.base import BrokerAccountSnapshot

    scope, _ = live
    now = datetime.now(UTC)
    snapshot = BrokerAccountSnapshot(available_cash=Decimal("1000"), observed_at=now)
    updates = {
        "holdings": {"holdings_complete": False},
        "orders": {"open_orders_complete": False},
        "error": {"payload": {"open_orders_error": {"degraded": True}}},
        "stale": {"observed_at": now - timedelta(seconds=11)},
        "future": {"observed_at": now + timedelta(seconds=60)},
        "nonfinite": {"buying_power": Decimal("NaN")},
        "none": {"available_cash": None},
    }
    monkeypatch.setattr(scope["adapter"], "get_account_snapshot", lambda *a, **kw: replace(snapshot, **updates[fault]))
    assert not prewarm.prewarm_watch_account(**scope)
    assert prewarm.take_watch_account(**scope) is None


def test_concurrent_attempt_skips_and_mutation_discards_inflight_read(live, monkeypatch):
    scope, http = live
    get = http.get_json

    def during_get(**kw):
        assert not prewarm.prewarm_watch_account(**scope)
        prewarm.invalidate_watch_account()
        return get(**kw)

    monkeypatch.setattr(http, "get_json", during_get)
    assert not prewarm.prewarm_watch_account(**scope)
    assert prewarm.take_watch_account(**scope) is None
    assert len(http.get_calls) == 2


def test_temporary_failure_retries_reads_with_backoff_without_retrying_mutations(live, monkeypatch):
    from app.broker.base import BrokerAdapterError

    scope, http = live
    get = http.get_json
    attempts = []
    tick = 0
    monkeypatch.setattr(prewarm, "monotonic", lambda: tick)

    def flaky(**kw):
        attempts.append(tick)
        if len(attempts) <= 2:
            raise BrokerAdapterError("temporary")
        return get(**kw)

    monkeypatch.setattr(http, "get_json", flaky)
    for tick in (0, 1, 9, 10, 11, 20, 29):
        assert not prewarm.prewarm_watch_account(**scope)
    assert attempts == [0, 10]
    tick = 30
    assert prewarm.prewarm_watch_account(**scope)
    assert attempts == [0, 10, 30, 30]
    assert prewarm.take_watch_account(**scope) is not None


def test_touch_joins_existing_sizing_read_without_duplicate_ledger_pair(live, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    scope, http = live
    started, finish = Event(), Event()
    get = http.get_json

    def paused_get(**kw):
        started.set()
        assert finish.wait(2)
        return get(**kw)

    monkeypatch.setattr(http, "get_json", paused_get)
    with ThreadPoolExecutor() as pool:
        warm = pool.submit(prewarm.prewarm_watch_account, **scope)
        assert started.wait(2)
        touch = pool.submit(prewarm.take_watch_account, **scope)
        try:
            assert not touch.done()
        finally:
            finish.set()
        assert warm.result()
        assert touch.result().available_cash == Decimal("1000")
        assert len(http.get_calls) == 2


def test_fetch_budget_includes_pagination_even_if_wall_clock_does_not_advance(live, monkeypatch):
    scope, http = live
    tick = 0
    monkeypatch.setattr(prewarm, "monotonic", lambda: tick)
    get = http.get_json

    def slow_get(**kw):
        nonlocal tick
        tick += 6
        return get(**kw)

    monkeypatch.setattr(http, "get_json", slow_get)
    assert not prewarm.prewarm_watch_account(**scope)
    assert prewarm.take_watch_account(**scope) is None


def test_empty_cache_never_reads_token_store_or_ledger(live, monkeypatch):
    scope, http = live
    monkeypatch.setattr(prewarm, "read_shared_kis_token_status", lambda settings: pytest.fail("unexpected auth check"))
    assert prewarm.take_watch_account(**scope) is None
    assert not http.get_calls
