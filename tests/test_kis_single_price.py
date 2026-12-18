from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import pytest
from app.api.schemas.execution import PlaceOrderRequest
from app.broker.kis import JsonHttpResponse, KisBrokerAdapter
from app.core.config import Settings
from app.services.broker_orders import _load_automated_kis_buy_market_evidence
from app.services.monitoring_price_source import (
    KisCurrentQuoteMonitoringPriceSource,
    _KisMonitoringRuntimeContext,
)
from app.services.runtime_shutdown import GuardedBrokerAdapter, RuntimeCycleFence


def _response(**flags):
    return JsonHttpResponse(status_code=200, headers={}, payload={"rt_cd": "0", "output": {
        "stck_prpr": "8230", "stck_lwpr": "7640", "stck_hgpr": "8640",
        "acml_tr_pbmn": "204803370", "acml_vol": "25581",
        "short_over_yn": "N", "short_over_cls_code": "과열예고",
        "sltr_yn": "N", "low_current_yn": "N", **flags,
    }})


def _adapter(mode="live"):
    settings = Settings(runtime_mode=mode, kis_app_key="test", kis_app_secret="test")
    http = Mock()
    adapter = KisBrokerAdapter(settings=settings, http_client=http)
    adapter.get_live_market_context = Mock(return_value=None)
    return adapter, http


def _monitor(adapter, sides=("buy",)):
    symbol = "005745"
    source = KisCurrentQuoteMonitoringPriceSource(
        settings=adapter.settings, session_factory=Mock(),
        broker_adapter_factory=lambda settings: adapter,
    )
    now = datetime.now(UTC)
    orders = [{"side": side, "purpose": "intraday_watch_buy" if side == "buy" else "protective_stop"}
              for side in sides]
    source._runtime_context = _KisMonitoringRuntimeContext(
        cached_at=now, refresh_before=now + timedelta(minutes=1), access_token="test",
        covered_symbols=frozenset({symbol}), execution_context_by_symbol={
            symbol: {"exchange": "KRX", "provider": "kis", **orders[0], "order_contexts": orders},
        },
    )
    try:
        price, = source.get_prices(symbols=[symbol], settings=adapter.settings, observed_at=now)
        return price
    finally:
        source.close()


def test_buy_uses_one_risk_quote_and_preserves_market_quality():
    adapter, http = _adapter()
    http.get_json.return_value = _response(low_current_yn="Y")
    price = _monitor(adapter)
    http.get_json.assert_called_once()
    call = http.get_json.call_args.kwargs
    assert call["url"].endswith("/inquire-price-2")
    assert call["headers"]["tr_id"] == "FHPST01010000"
    assert call["params"] == {"FID_INPUT_ISCD": "005745", "FID_COND_MRKT_DIV_CODE": "J"}
    assert price.provenance["single_price_reason"] == "single_price_low_liquidity"
    assert (price.price, price.day_low, price.day_high, price.turnover) == (8230, 7640, 8640, 204803370)


def _evidence(adapter, *, symbol="005745", side="buy"):
    adapter.is_krx_trading_day = Mock(return_value=True)
    result = _load_automated_kis_buy_market_evidence(
        settings=adapter.settings, adapter=GuardedBrokerAdapter(adapter, RuntimeCycleFence()), access_token="test",
        command=PlaceOrderRequest(
            idempotency_key="test", symbol=symbol, side=side, quantity=1, limit_price=7800,
        ),
        plan_item=None, request_source="monitoring:intraday_target_stop_monitor",
        reference_at=datetime.now(UTC),
    )
    return result.failure[0] if result and result.failure else None


@pytest.mark.parametrize(("flags", "reason"), [
    ({"low_current_yn": "Y"}, "single_price_low_liquidity"),
    ({"sltr_yn": "Y"}, "single_price_liquidation"),
    ({"short_over_yn": "Y", "short_over_cls_code": "과열지정"}, "single_price_short_overheat"),
    ({"short_over_yn": "Y", "short_over_cls_code": "과열연장"}, "single_price_short_overheat"),
    ({"ssts_hot_yn": "Y"}, None),
    ({"short_over_yn": "Y", "short_over_cls_code": "과열예고"}, None),
    ({"short_over_yn": " y ", "short_over_cls_code": "과열지정 "}, "single_price_short_overheat"),
    ({"low_current_yn": " y "}, "single_price_low_liquidity"),
])
def test_final_entry_uses_same_day_status_even_without_a_monitor_tick(flags, reason):
    adapter, http = _adapter()
    http.get_json.return_value = _response(**flags)
    adapter.get_live_market_context.return_value = Mock()
    assert _evidence(adapter) == reason
    assert _evidence(adapter) == reason
    http.get_json.assert_called_once()
    assert _evidence(adapter, side="sell") is None
    assert http.post_json.call_count == 0


def test_final_read_failure_is_temporary_and_does_not_leak_to_another_symbol():
    adapter, http = _adapter()
    http.get_json.side_effect = [_response(low_current_yn="Y"), TimeoutError(),
                                 _response(low_current_yn=""), _response()]
    adapter.get_live_market_context.return_value = Mock()
    _monitor(adapter)
    assert _evidence(adapter) == "single_price_low_liquidity"
    http.get_json.assert_called_once()
    for expected in ("live_buy_single_price_unavailable", "live_buy_single_price_unavailable", None):
        assert _evidence(adapter, symbol="005930") == expected
    assert _evidence(adapter) == "single_price_low_liquidity"
    assert http.get_json.call_count == 4


@pytest.mark.parametrize(("mode", "sides"), [
    ("live", ("sell",)),
    ("live", ("buy", "sell")),
    ("live", ("sell", "buy")),
    ("paper", ("buy",)),
])
def test_exit_and_paper_price_paths_stay_on_the_original_endpoint(mode, sides):
    adapter, http = _adapter(mode)
    http.get_json.return_value = _response()
    price = _monitor(adapter, sides)
    http.get_json.assert_called_once()
    assert http.get_json.call_args.kwargs["url"].endswith("/inquire-price")
    assert "single_price_reason" not in price.provenance


@pytest.fixture
def entry_clock(monkeypatch):
    from app.broker import kis

    class Clock(datetime):
        current = datetime(2026, 12, 17, 1, 0, tzinfo=UTC)

        @classmethod
        def now(cls, tz=None):
            return cls.current.astimezone(tz)

    monkeypatch.setattr(kis, "datetime", Clock)
    return Clock


def test_krx_date_boundary_expires_classification(entry_clock):
    from app.broker import kis

    entry_clock.current = datetime(2026, 12, 17, 14, 59, 59, tzinfo=UTC)
    adapter, http = _adapter()
    http.get_json.side_effect = [_response(), _response(low_current_yn="Y")]
    _monitor(adapter)
    entry_clock.current += timedelta(seconds=2)
    assert adapter.krx_entry_block_reason(
        "test", symbol="005745", market_date=entry_clock.now(kis.KIS_TIMEZONE).date(),
    ) == "single_price_low_liquidity"
    assert http.get_json.call_count == 2


@pytest.mark.parametrize(("flag", "reason"), [("N", None), ("Y", "single_price_low_liquidity")])
def test_entry_cache_bounds_clear_and_denied_reads_without_io(entry_clock, flag, reason):
    adapter, http = _adapter()
    http.get_json.side_effect = [_response(low_current_yn=flag), _response(sltr_yn="Y")]
    params = {"symbol": "005745", "market_date": entry_clock.current.date()}
    read = adapter.cached_krx_entry_block_reason
    assert read(**params) == "live_buy_single_price_unavailable"
    _monitor(adapter)
    start = entry_clock.current
    entry_clock.current = start - timedelta(seconds=1)
    assert read(**params) == "live_buy_single_price_unavailable"
    entry_clock.current = start + timedelta(seconds=adapter.settings.monitoring_max_quote_age_seconds)
    assert read(**params) == reason
    entry_clock.current += timedelta(microseconds=1)
    assert read(**params) == "live_buy_single_price_unavailable"
    http.get_json.assert_called_once()
    assert adapter.krx_entry_block_reason("test", **params) == "single_price_liquidation"
    assert http.get_json.call_count == 2


def test_inflight_and_superseded_quotes_cannot_authorize_entry(entry_clock):
    adapter, http = _adapter()
    params = {"symbol": "005745", "market_date": entry_clock.current.date()}
    read = adapter.cached_krx_entry_block_reason
    http.get_json.return_value = _response()
    _monitor(adapter)
    assert read(**params) is None

    def complete_newer_request(**kwargs):
        assert read(**params) == "live_buy_single_price_unavailable"
        http.get_json.side_effect = None
        http.get_json.return_value = _response(low_current_yn="Y")
        entry_clock.current += timedelta(seconds=1)
        adapter.get_current_price("test", symbol="005745", krx_buy_watch=True)
        return _response()

    http.get_json.side_effect = complete_newer_request
    assert _monitor(adapter).provenance["single_price_reason"] == "live_buy_single_price_unavailable"
    assert read(**params) == "single_price_low_liquidity"
    assert http.get_json.call_count == 3


@pytest.mark.parametrize("seconds", [-1, 31])
def test_reply_regression_or_lock_wait_cannot_extend_validity(entry_clock, seconds):
    adapter, http = _adapter()

    def delayed(**kwargs):
        entry_clock.current += timedelta(seconds=seconds)
        return _response()

    http.get_json.side_effect = delayed
    assert _monitor(adapter).provenance["single_price_reason"] == "live_buy_single_price_unavailable"
    assert adapter.cached_krx_entry_block_reason(
        symbol="005745", market_date=entry_clock.current.date(),
    ) == "live_buy_single_price_unavailable"


def test_failed_refresh_cannot_reuse_previous_clear_status():
    adapter, http = _adapter()
    http.get_json.side_effect = [_response(), TimeoutError(), _response(stck_shrn_iscd="005930")]
    adapter.get_live_market_context.return_value = Mock()
    _monitor(adapter)
    with pytest.raises(TimeoutError):
        adapter.get_current_price("test", symbol="005745", krx_buy_watch=True)
    assert _evidence(adapter) == "live_buy_single_price_unavailable"


def test_unknown_auction_status_requires_a_new_touch_before_retry(monkeypatch, tmp_path):
    from app.services import broker_orders
    from test_broker_order_relative_liquidity import (
        NOW,
        _core_watch_command,
        _fresh_watch_touch,
        _place,
    )

    clock = {"now": NOW}
    load = broker_orders._load_automated_kis_buy_market_evidence

    def unavailable_once(**kwargs):
        if clock["now"] == NOW:
            return broker_orders.AutomatedKisBuyMarketEvidence(
                context=None, is_domestic=True, failure=("live_buy_single_price_unavailable", "unavailable"),
            )
        return load(**kwargs)

    monkeypatch.setattr(broker_orders, "_load_automated_kis_buy_market_evidence", unavailable_once)
    app, engine, adapter, _, result = _place(
        tmp_path, monkeypatch, clock=clock, before_call=_core_watch_command,
    )
    try:
        assert result.status_code == 409 and not adapter.order_calls
        assert result.payload["block_reason"] == "live_buy_single_price_unavailable"
        assert _fresh_watch_touch(app, adapter, clock).status_code == 201
        assert len(adapter.order_calls) == 1
    finally:
        engine.dispose()


@pytest.mark.parametrize("blocked", [True, False])
def test_next_open_only_retries_unconfirmed_single_price_status(monkeypatch, tmp_path, blocked):
    from app.models.runtime import ExecutionPlanItem
    from app.services import broker_orders, execution_jobs
    from test_execution_job_safety import _next_open_app

    app, engine, adapter, item_id = _next_open_app(tmp_path, plan_id="auction-entry")
    reason = "single_price_low_liquidity" if blocked else "live_buy_single_price_unavailable"
    monkeypatch.setattr(broker_orders, "_load_automated_kis_buy_market_evidence", lambda **kwargs:
                        broker_orders.AutomatedKisBuyMarketEvidence(
                            context=None, is_domestic=True, failure=(reason, "auction check")))
    try:
        with app.state.db_session_factory() as db:
            result = execution_jobs.dispatch_due_execution_jobs(
                settings=app.state.settings, db=db, adapter=adapter,
                now=datetime(2026, 7, 28, 0, 0, tzinfo=UTC),
            )
            assert not adapter.order_calls
            assert result.payload["jobs"][0]["status"] == ("failed" if blocked else "scheduled"), result.payload
            if blocked:
                assert db.get(ExecutionPlanItem, item_id).status == "next_open_buy_failed"
    finally:
        engine.dispose()


def test_unsupported_automated_adapter_cannot_skip_the_auction_gate():
    from types import SimpleNamespace

    adapter = SimpleNamespace(provider="kis", settings=Settings(runtime_mode="live"),
                              get_live_market_context=Mock(return_value=Mock()))
    assert _evidence(adapter) == "live_buy_single_price_unavailable"
    adapter.get_live_market_context.assert_not_called()


def test_newer_auction_status_is_checked_again_without_network_io():
    from app.services.broker_orders import _automated_kis_buy_market_evidence_failure

    adapter, http = _adapter()
    http.get_json.side_effect = [_response(), _response(low_current_yn="Y")]
    adapter.is_krx_trading_day = Mock(return_value=True)
    adapter.get_live_market_context.return_value = Mock()
    command = PlaceOrderRequest(idempotency_key="test", symbol="005745", side="buy", quantity=1, limit_price=7800)
    evidence = _load_automated_kis_buy_market_evidence(
        settings=adapter.settings, adapter=adapter, access_token="test", command=command,
        plan_item=None, request_source="monitoring:intraday_target_stop_monitor", reference_at=datetime.now(UTC),
    )
    assert evidence and not evidence.failure
    _monitor(adapter)
    failure = _automated_kis_buy_market_evidence_failure(
        settings=adapter.settings, adapter=adapter, command=command, plan_item=None,
        evidence=evidence, reference_at=datetime.now(UTC),
    )
    assert failure[0] == "single_price_low_liquidity"
    assert http.get_json.call_count == 2


def test_resumed_quote_without_designation_cannot_reuse_an_earlier_clear():
    adapter, http = _adapter()
    resumed = _response(trht_yn="N")
    del resumed.payload["output"]["low_current_yn"]
    http.get_json.side_effect = [_response(), resumed, _response(low_current_yn="Y")]
    assert "single_price_reason" not in _monitor(adapter).provenance
    assert _monitor(adapter).provenance["single_price_reason"] == "live_buy_single_price_unavailable"
    assert _monitor(adapter).provenance["single_price_reason"] == "single_price_low_liquidity"
    assert http.get_json.call_count == 3
    http.post_json.assert_not_called()
