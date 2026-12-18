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


def test_krx_date_boundary_expires_classification(monkeypatch):
    from app.broker import kis

    class Clock(datetime):
        current = datetime(2026, 12, 17, 14, 59, tzinfo=UTC)

        @classmethod
        def now(cls, tz=None):
            return cls.current.astimezone(tz)

    monkeypatch.setattr(kis, "datetime", Clock)
    adapter, http = _adapter()
    http.get_json.side_effect = [_response(), _response(low_current_yn="Y")]
    _monitor(adapter)
    Clock.current += timedelta(minutes=2)
    assert adapter.krx_entry_block_reason(
        "test", symbol="005745", market_date=Clock.now(kis.KIS_TIMEZONE).date(),
    ) == "single_price_low_liquidity"
    assert http.get_json.call_count == 2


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
