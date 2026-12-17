from datetime import UTC, datetime, timedelta
from unittest.mock import Mock
from urllib.error import URLError

import pytest

from app.core.config import Settings
from app.services.live_market_context import (
    load_cached_live_market_regime_context,
    load_live_market_regime_context,
    merge_live_market_regime_context,
)
from test_live_market_context import _ready_market

BAR = datetime(2026, 12, 17, 4, 54, tzinfo=UTC)


def snapshot(kosdaq=BAR, kospi=BAR):
    return {
        "status": "ready",
        "as_of": max(kosdaq, kospi).isoformat(),
        "missing_fields": [],
        "legs": {"index": {"status": "ready"}},
        "markets": {
            "kospi": _ready_market("KOSPI", kospi.isoformat()),
            "kosdaq": _ready_market("KOSDAQ", kosdaq.isoformat()),
        },
    }


@pytest.fixture
def settings(monkeypatch):
    monkeypatch.setattr("app.services.live_market_context._CACHE", {})
    return Settings(
        market_context_enabled=True, market_context_base_url="http://core.test",
        market_context_cache_ttl_seconds=60, watch_buy_krx_stock_strength_enabled=True,
    )


def test_market_read_refreshes_lagging_index_by_provider_time_before_transport_expiry(settings, monkeypatch):
    # The 13:54 bar received at :38 is already 68 seconds old at 13:55:08.
    new_bar = BAR + timedelta(minutes=1)
    responses = iter([snapshot(kospi=BAR + timedelta(seconds=30)), snapshot(kosdaq=new_bar, kospi=new_bar)])
    monkeypatch.setattr("app.services.live_market_context._fetch_market_snapshot", lambda **_: next(responses))
    load_live_market_regime_context(settings=settings, now=BAR + timedelta(seconds=38))
    now = BAR + timedelta(seconds=68)
    live = load_live_market_regime_context(settings=settings, now=now)
    target = merge_live_market_regime_context({"market": "KOSDAQ"}, live)
    assert datetime.fromisoformat(target["market_breadth"]["observed_at"]) == new_bar
    assert load_cached_live_market_regime_context(settings=settings, now=now) == live


def test_timeout_retains_only_current_peer_without_extending_transport_ttl(settings, monkeypatch):
    fetch = Mock(side_effect=[snapshot(kospi=BAR + timedelta(seconds=30)), URLError(TimeoutError())])
    monkeypatch.setattr("app.services.live_market_context._fetch_market_snapshot", fetch)
    first = load_live_market_regime_context(settings=settings, now=BAR + timedelta(seconds=38))
    now = BAR + timedelta(seconds=68)
    live = load_live_market_regime_context(settings=settings, now=now)
    assert set(live["market_regime_context"]["markets"]) == {"KOSPI"}
    assert live["market_context_fetched_at"] == first["market_context_fetched_at"]
    missing = merge_live_market_regime_context({"market": "KOSDAQ"}, live)
    assert "market_breadth" not in missing
    assert missing["market_context_stale_reason"] == "market_snapshot_timeout"
    assert "market_breadth" not in merge_live_market_regime_context({}, live)
    assert "market_context_stale_reason" not in merge_live_market_regime_context({"market": "KOSPI"}, live)
    assert load_cached_live_market_regime_context(settings=settings, now=now) == live
    aged = load_cached_live_market_regime_context(settings=settings, now=BAR + timedelta(seconds=91))
    assert aged["market_context_status"] == "unavailable"
    expired = load_cached_live_market_regime_context(settings=settings, now=BAR + timedelta(seconds=98))
    assert expired["market_context_status"] == "unavailable"


@pytest.mark.parametrize("overrides", [
    {"market_context_enabled": False},
    {"market_context_bearer_token": "other"},
    {"market_context_base_url": "http://another.test"},
])
def test_final_read_rejects_cache_after_settings_change(overrides, settings, monkeypatch):
    monkeypatch.setattr("app.services.live_market_context._fetch_market_snapshot", lambda **_: snapshot())
    load_live_market_regime_context(settings=settings, now=BAR)
    cached = load_cached_live_market_regime_context(settings=settings.model_copy(update=overrides), now=BAR)
    assert cached["market_context_status"] == "unavailable"


@pytest.mark.parametrize(("failure", "reason"), [
    (TimeoutError(), "market_snapshot_timeout"),
    (ValueError("malformed"), "market_snapshot_fetch_failed"),
])
def test_failed_refresh_does_not_restore_expiring_or_invalid_data(failure, reason, settings, monkeypatch):
    now = BAR + timedelta(seconds=68)
    fetch = Mock(side_effect=[snapshot(kospi=BAR + timedelta(seconds=10)), failure])
    monkeypatch.setattr("app.services.live_market_context._fetch_market_snapshot", fetch)
    load_live_market_regime_context(settings=settings, now=BAR + timedelta(seconds=38))
    monkeypatch.setattr("app.services.live_market_context.monotonic", Mock(side_effect=[0, 5]))
    live = load_live_market_regime_context(settings=settings, now=now)
    assert live["market_context_status"] == "unavailable"
    assert live["market_context_stale_reason"] == reason
    assert "malformed" not in str(live)


def test_late_timeout_cannot_replace_newer_ready_market_context(settings, monkeypatch):
    refreshed_at = BAR + timedelta(seconds=3)

    def delayed(**_):
        monkeypatch.setattr("app.services.live_market_context._fetch_market_snapshot", lambda **_: snapshot())
        load_live_market_regime_context(settings=settings, now=refreshed_at)
        raise TimeoutError()

    monkeypatch.setattr("app.services.live_market_context._fetch_market_snapshot", delayed)
    load_live_market_regime_context(settings=settings, now=BAR)
    current = load_cached_live_market_regime_context(settings=settings, now=refreshed_at)
    assert current["market_context_status"] == "ready"
    assert current["market_context_fetched_at"] == refreshed_at.isoformat()


def test_recovered_market_replaces_timeout_reason(settings, monkeypatch):
    fetch = Mock(side_effect=[TimeoutError(), snapshot()])
    monkeypatch.setattr("app.services.live_market_context._fetch_market_snapshot", fetch)
    first = load_live_market_regime_context(settings=settings, now=BAR)
    second = load_live_market_regime_context(settings=settings, now=BAR + timedelta(seconds=1))
    merged = merge_live_market_regime_context({"market": "KOSDAQ", **first}, second)
    assert merged["market_breadth"]["market"] == "KOSDAQ"
    assert "market_context_stale_reason" not in merged
    assert "market_context_error" not in merged


def test_missing_market_rechecked_without_multiple_reads_in_one_refresh_interval(settings, monkeypatch):
    one_market = snapshot()
    one_market["markets"].pop("kosdaq")
    responses = iter([one_market, snapshot()])
    monkeypatch.setattr("app.services.live_market_context._fetch_market_snapshot", lambda **_: next(responses))
    for delay in (0, 14):
        ctx = load_live_market_regime_context(settings=settings, now=BAR + timedelta(seconds=delay))
        assert "market_breadth" not in merge_live_market_regime_context({"market": "KOSDAQ"}, ctx)
    now = BAR + timedelta(seconds=15)
    cached = load_cached_live_market_regime_context(settings=settings, now=now)
    assert "market_breadth" not in merge_live_market_regime_context({"market": "KOSDAQ"}, cached)
    fresh = load_live_market_regime_context(settings=settings, now=now)
    assert merge_live_market_regime_context({"market": "KOSDAQ"}, fresh)["market_breadth"]["market"] == "KOSDAQ"
