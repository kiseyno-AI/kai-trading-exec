"""Run serially against a dedicated Core kis_mock instance via KIS_LAB_PORT."""

import os
from datetime import date, datetime
from decimal import Decimal
from urllib.request import HTTPRedirectHandler, ProxyHandler, build_opener

import httpx
import pytest

from app.broker import kis
from app.broker.base import BrokerAdapterError, BrokerOrderPlacementRequest
from app.core.config import Settings
from app.services.broker_orders import _broker_error_has_rejection_acknowledgement

pytestmark = pytest.mark.skipif(
    not os.environ.get("KIS_LAB_PORT"), reason="requires a dedicated Core kis_mock server"
)
SYMBOL = "005930"
PRICE = Decimal(14300)
TOKEN = "kis-lab-token"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


@pytest.fixture
def lab(tmp_path, monkeypatch):
    port = int(os.environ["KIS_LAB_PORT"])
    assert 1024 <= port <= 65535
    origin = f"http://127.0.0.1:{port}"
    opener = build_opener(ProxyHandler({}), NoRedirect())

    def loopback_only(request, *, timeout, context):
        if not request.full_url.startswith(origin + "/"):
            pytest.fail("KIS tests cannot contact external services")
        return opener.open(request, timeout=timeout)

    monkeypatch.setattr(kis, "urlopen", loopback_only)
    settings = Settings(
        runtime_mode="live",  # Exercise the real TR codes on loopback only.
        kis_base_url=origin,
        kis_mock_base_url=origin,
        kis_app_key="kis-lab-test-key",
        kis_app_secret="kis-lab-test-secret",
        kis_account_number="12345678",
        kis_account_product_code="01",
        kis_token_cache_directory=str(tmp_path),
        kis_min_request_interval_seconds=0,
        kis_get_network_retry_backoff_seconds=0,
        kis_request_timeout_seconds=1,
    )
    with httpx.Client(base_url=origin, trust_env=False, follow_redirects=False) as control:
        symbols = control.get("/__lab/symbols").raise_for_status().json()["symbols"]
        assert len(symbols) == 100 and SYMBOL in symbols
        control.post("/__lab/reset", json={}).raise_for_status()
        yield kis.KisBrokerAdapter(settings=settings), control


def _rule(control, path, **kwargs):
    rules = [{"path": path, "delay_ms": 5, **kwargs}]
    control.post("/__lab/scenarios", json={"rules": rules}).raise_for_status()


def _counts(control):
    stats = control.get("/__lab/stats").raise_for_status().json()
    assert stats["remaining_rules"] == 0
    assert sum(stats["hourly_rest"].values()) == stats["total"]
    return stats["by_path"]


def _request(side="buy", quantity=4, time_in_force="day"):
    return BrokerOrderPlacementRequest(
        idempotency_key=f"lab-{side}", symbol=SYMBOL, exchange="KRX", side=side,
        quantity=quantity, order_type="limit", limit_price=PRICE, time_in_force=time_in_force,
    )


@pytest.mark.shared_kis_rest_rate_limit
def test_auth_quotes_calendar_and_entry_reuse(lab):
    broker, control = lab
    token = broker.authenticate().access_token
    assert token == TOKEN
    assert broker.issue_realtime_approval(token).approval_key
    for _ in range(2):
        assert broker.is_krx_trading_day(token, market_date=date(2026, 12, 18))
    assert broker.get_current_price(token, symbol=SYMBOL).price == PRICE
    quote = broker.get_current_price(token, symbol=SYMBOL, krx_buy_watch=True)
    assert quote.price == PRICE
    today = quote.observed_at.astimezone(kis.KIS_TIMEZONE).date()
    assert broker.krx_entry_block_reason(token, symbol=SYMBOL, market_date=today) is None
    book = broker.get_live_market_context(token, symbol=SYMBOL, reference_price=PRICE)
    assert book.bid <= PRICE <= book.ask
    assert broker.revoke(token).message
    calls = _counts(control)
    assert calls[kis.KIS_HOLIDAY_CALENDAR_PATH] == calls[kis.KIS_ENTRY_PRICE_PATH] == 1
    assert calls[kis.KIS_CURRENT_PRICE_PATH] == calls[kis.KIS_ASKING_PRICE_PATH] == 1


@pytest.mark.parametrize("outcome", ["disconnect", "timeout"])
def test_get_after_interruption_is_bounded(lab, outcome):
    broker, control = lab
    delay_ms = 1200 if outcome == "timeout" else 5
    _rule(control, kis.KIS_CURRENT_PRICE_PATH, outcome=outcome, delay_ms=delay_ms)
    assert broker.get_current_price(TOKEN, symbol=SYMBOL).price == PRICE
    assert _counts(control)[kis.KIS_CURRENT_PRICE_PATH] == 2


@pytest.mark.parametrize("outcome", ["malformed", "empty", "business", "unauthorized"])
def test_failed_quote_clears_permission_until_next_verified_tick(lab, outcome):
    broker, control = lab
    good = broker.get_current_price(TOKEN, symbol=SYMBOL, krx_buy_watch=True)
    today = good.observed_at.astimezone(kis.KIS_TIMEZONE).date()
    assert broker.cached_krx_entry_block_reason(symbol=SYMBOL, market_date=today) is None
    _rule(control, kis.KIS_ENTRY_PRICE_PATH, outcome=outcome)
    with pytest.raises(BrokerAdapterError):
        broker.get_current_price(TOKEN, symbol=SYMBOL, krx_buy_watch=True)
    assert broker.cached_krx_entry_block_reason(
        symbol=SYMBOL, market_date=today
    ) == kis.KIS_SINGLE_PRICE_UNAVAILABLE
    assert broker.krx_entry_block_reason(TOKEN, symbol=SYMBOL, market_date=today) is None
    assert _counts(control)[kis.KIS_ENTRY_PRICE_PATH] == 3


@pytest.mark.parametrize("time_in_force", ["day", "ioc"])
def test_partial_buy_cancel_remainder_and_sell_only_fills(lab, time_in_force):
    broker, control = lab
    capacity = broker.get_domestic_cash_capacity(
        access_token=TOKEN, symbol=SYMBOL, limit_price=PRICE
    )
    assert capacity.no_misu_buying_quantity >= 4
    _rule(control, kis.KIS_ORDER_CASH_PATH, fill="partial")
    order = broker.place_order(TOKEN, _request(time_in_force=time_in_force))
    assert order.broker_order_id
    assert kis.KIS_HASHKEY_PATH not in _counts(control)
    if time_in_force == "day":
        opened = broker.get_account_snapshot(TOKEN)
        assert opened.open_orders_complete
        assert opened.open_orders[0].remaining_quantity == 2
        canceled = broker.cancel_order(TOKEN, broker_order_id=order.broker_order_id, symbol=SYMBOL)
        assert canceled["requested_cancel_quantity"] == 2
    result = broker.reconcile_order(TOKEN, order.broker_order_id, expected_symbol=SYMBOL)
    assert result["status"] == "canceled" and result["filled_quantity"] == 2
    assert result["remaining_quantity"] == 0 and result["average_fill_price"] == PRICE
    held = broker.get_account_snapshot(TOKEN)
    assert held.holdings_complete and held.holdings[0].quantity == 2
    assert held.open_orders_complete and not held.open_orders
    sold = broker.place_order(TOKEN, _request("sell", 2))
    result = broker.reconcile_order(TOKEN, sold.broker_order_id, expected_symbol=SYMBOL)
    assert result["status"] == "filled" and result["filled_quantity"] == 2
    flat = broker.get_account_snapshot(TOKEN)
    assert flat.holdings_complete and not flat.holdings
    calls = _counts(control)
    assert calls[kis.KIS_ORDER_CASH_PATH] == 2
    assert calls.get(kis.KIS_ORDER_CANCEL_PATH, 0) == int(time_in_force == "day")
    assert calls.get(kis.KIS_HASHKEY_PATH, 0) == int(time_in_force == "day")


@pytest.mark.parametrize("outcome", [
    "accepted_disconnect", "disconnect", "timeout", "business", "unauthorized",
    "throttle", "http500", "malformed", "empty",
])
def test_order_post_never_replays_after_failure_or_lost_ack(lab, outcome):
    broker, control = lab
    delay_ms = 1200 if outcome == "timeout" else 5
    _rule(control, kis.KIS_ORDER_CASH_PATH, outcome=outcome, delay_ms=delay_ms)
    with pytest.raises(BrokerAdapterError) as caught:
        broker.place_order(TOKEN, _request())
    assert caught.value.request_metadata["endpoint"] == kis.KIS_ORDER_CASH_PATH
    if outcome in {"accepted_disconnect", "disconnect", "timeout", "malformed", "empty"}:
        assert not _broker_error_has_rejection_acknowledgement(caught.value)
    if outcome == "accepted_disconnect":
        # The mock ledger accepted the POST before the response was lost.
        snapshot = broker.get_account_snapshot(TOKEN)
        assert snapshot.holdings_complete and snapshot.holdings[0].quantity == 4
    assert _counts(control)[kis.KIS_ORDER_CASH_PATH] == 1


def test_minute_bars_bind_to_verified_daily_range_once(lab):
    broker, control = lab
    bar = broker.get_intraday_liquidity_snapshot(
        TOKEN, symbol=SYMBOL, reference_at=datetime.now(kis.KIS_TIMEZONE),
    )
    assert bar.day_low <= PRICE <= bar.day_high
    assert bar.volume > 0 and bar.turnover > 0
    calls = _counts(control)
    assert calls[kis.KIS_INTRADAY_MINUTE_PRICE_PATH] == calls[kis.KIS_CURRENT_PRICE_PATH] == 1


def test_orderable_cash_does_not_include_securities_when_balance_is_partial(lab):
    broker, control = lab
    _rule(control, kis.KIS_BALANCE_PATH, tr_cont="D", payload={
        "rt_cd": "0", "output1": [
            {"pdno": SYMBOL, "hldg_qty": "4", "ord_psbl_qty": "4"},
        ],
        "output2": [{"tot_evlu_amt": "57200", "scts_evlu_amt": "57200"}],
    })
    partial = broker.get_account_snapshot(TOKEN)
    assert partial.holdings_complete and partial.holdings[0].sellable_quantity == 4
    assert partial.available_cash is None and partial.buying_power is None
    assert partial.total_asset_value == Decimal(57200)
    assert _counts(control)[kis.KIS_BALANCE_PATH] == 1


def test_malformed_account_does_not_spend_an_open_orders_read(lab):
    broker, control = lab
    _rule(control, kis.KIS_BALANCE_PATH, tr_cont="D", payload={
        "rt_cd": "0", "output1": [], "output2": [{}],
    })
    with pytest.raises(BrokerAdapterError):
        broker.get_account_snapshot(TOKEN)
    assert _counts(control) == {kis.KIS_BALANCE_PATH: 1}
    assert broker.get_account_snapshot(TOKEN).open_orders_complete


def test_lost_cancel_ack_does_not_cancel_again_or_sell_unfilled_shares(lab):
    broker, control = lab
    _rule(control, kis.KIS_ORDER_CASH_PATH, fill="partial")
    number = broker.place_order(TOKEN, _request()).broker_order_id
    _rule(control, kis.KIS_ORDER_CANCEL_PATH, outcome="accepted_disconnect")
    with pytest.raises(BrokerAdapterError):
        broker.cancel_order(TOKEN, broker_order_id=number, symbol=SYMBOL)
    result = broker.reconcile_order(TOKEN, number, expected_symbol=SYMBOL)
    assert result["status"] == "canceled" and result["filled_quantity"] == 2
    assert broker.cancel_order(TOKEN, broker_order_id=number, symbol=SYMBOL)["status"] == "not_cancelable"
    assert _counts(control)[kis.KIS_ORDER_CANCEL_PATH] == 1


@pytest.mark.parametrize("outcome", ["empty", "malformed", "disconnect", "http500"])
def test_optional_hashkey_outage_cannot_block_a_domestic_sale(lab, outcome):
    broker, control = lab
    broker.place_order(TOKEN, _request())
    _rule(control, kis.KIS_HASHKEY_PATH, outcome=outcome)
    order = broker.place_order(TOKEN, _request("sell"))
    result = broker.reconcile_order(TOKEN, order.broker_order_id, expected_symbol=SYMBOL)
    assert result["status"] == "filled" and result["filled_quantity"] == 4
    assert not broker.get_account_snapshot(TOKEN).holdings
    stats = control.get("/__lab/stats").raise_for_status().json()
    assert stats["remaining_rules"] == 1
    assert stats["by_path"][kis.KIS_ORDER_CASH_PATH] == 2
    assert kis.KIS_HASHKEY_PATH not in stats["by_path"]
