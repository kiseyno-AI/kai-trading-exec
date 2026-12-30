"""Year-end closures and the delayed first session, entirely offline."""

from datetime import UTC, date, datetime, time
from decimal import Decimal
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from app.broker.kis import _recent_krx_turnover_window
from app.core.config import Settings
from app.models.runtime import BrokerOrder
from app.services import core_quantity
from app.services.autonomous_runtime import (
    _is_regular_market_session,
    _monitoring_market_sessions,
    _next_enabled_domestic_session_start,
)
from app.services.domestic_order_router import (
    domestic_market_session,
    resolve_domestic_order_route,
)
from app.services.execution_jobs import _next_market_open_utc
from app.services.krx_stock_observations import StockObservationCache
from app.services.krx_stock_strength_sizing import validated_krx_session_bounds
from app.services.live_market_context import _market_observation_is_current
from app.services.max_holding_actionability import SIGNAL_REBOUND, signal_close_exit_at
from app.services.trading_sessions import (
    count_krx_holding_sessions,
    resolve_krx_session_deadline,
)
from app.services.weekly_slippage import _bands

KST = ZoneInfo("Asia/Seoul")
FIRST = date(2027, 1, 4)


def at(hour, minute=0, second=0, day=FIRST):
    return datetime.combine(day, time(hour, minute, second), tzinfo=KST)


def route(now, side="buy"):
    return resolve_domestic_order_route(
        settings=Settings(
            domestic_order_session_routing_enabled=True,
            allow_nxt_pre_orders=True,
            nxt_order_route_preference="nxt",
            allow_nxt_main_orders=True,
            allow_krx_pre_open_offhours_orders=True,
        ),
        now=now,
        symbol="005930",
        side=side,
        purpose="protective_stop" if side == "sell" else "approved_buy",
        desired_order_type="limit",
        limit_price=Decimal("70000"),
        requested_exchange="KRX",
        metadata={"nxt_eligible": True},
    )


@pytest.mark.parametrize(
    "now",
    [
        at(11, day=date(2026, 12, 31)),
        at(11, day=date(2027, 1, 1)),
        at(8, 15), at(8, 35), at(8, 55), at(9, 5), at(9, 29, 59), at(9, 40), at(9, 49, 59),
    ],
)
def test_closed_routes_never_submit_and_protective_retry_skips_the_holidays(now):
    assert route(now.astimezone(UTC)).action == "block"
    sell = route(now, side="sell")
    assert sell.action == "defer"
    assert sell.next_retry_at == at(10).astimezone(UTC)


def test_first_session_preserves_enabled_krx_windows_and_defers_nxt_main():
    assert route(at(9, 30)).ord_dvsn == "05"
    assert route(at(9, 39, 59)).exchange == "KRX"
    assert route(at(9, 50)).session == "krx_opening_call_auction"
    assert route(at(10)).session == "krx_regular"
    assert route(at(10, 0, 29)).exchange == "KRX"
    assert route(at(10, 0, 30)).exchange == "NXT"
    assert domestic_market_session(at(15, 29, 59)) == "krx_regular"
    assert domestic_market_session(at(15, 30)) == "nxt_after_acceptance"
    assert domestic_market_session(at(9, day=date(2027, 1, 5))) == "krx_regular"


def test_runtime_wakes_at_enabled_auction_and_only_counts_regular_evidence_from_ten():
    settings = Settings(
        domestic_order_session_routing_enabled=True,
        allow_nxt_pre_orders=True,
        nxt_order_route_preference="nxt",
        allow_krx_pre_open_offhours_orders=False,
    )
    for now in (at(21, day=date(2026, 12, 30)), at(9, 5), at(9, 31)):
        assert _next_enabled_domestic_session_start(settings=settings, now=now) == at(9, 50)
    assert _next_market_open_utc(FIRST) == at(10)
    assert _next_market_open_utc(date(2027, 1, 5)) == at(9, day=date(2027, 1, 5))
    for when, active in ((at(9, 59, 59), False), (at(10), True), (at(15, 30), True)):
        assert _is_regular_market_session(now=when, market_timezone="Asia/Seoul") is active
        assert _monitoring_market_sessions(settings=None, now=when)["domestic"]["active"] is active
        assert _market_observation_is_current(when, checked_at=when) is active
    for opens, closes, ok in ((at(9), at(15, 30), False), (at(10), at(16, 30), False), (at(10), at(15, 30), True)):
        bounds = validated_krx_session_bounds(session_open_at=opens, session_close_at=closes, session_date=FIRST)
        assert (bounds is not None) is ok


def test_turnover_uses_first_real_minute_without_including_preopen_volume():
    rows = [
        dict(stck_bsop_date="20270104", stck_cntg_hour=stamp, stck_prpr="100", acml_tr_pbmn=total)
        for stamp, total in (("100100", "600"), ("100000", "200"), ("095900", "100"))
    ]
    assert _recent_krx_turnover_window([], observed_at=at(9, 59), reference_at=at(10))[-1] == "outside_regular_session"
    assert _recent_krx_turnover_window([], observed_at=at(10), reference_at=at(10))[-1] == "insufficient_window"
    assert _recent_krx_turnover_window(rows, observed_at=at(10, 1), reference_at=at(10, 1)) == (
        Decimal("400"), 60, at(10), None,
    )


@pytest.mark.parametrize("answer", [True, None])
def test_krx_holding_period_skips_announced_closures_even_if_broker_unavailable(answer):
    entry = date(2026, 12, 30)
    calls = []

    def calendar(day):
        calls.append(day)
        return answer

    assert resolve_krx_session_deadline(entry_date=entry, sessions=1, is_trading_day=calendar).close_date == FIRST
    assert count_krx_holding_sessions(entry_date=entry, market_date=FIRST, is_trading_day=calendar).sessions == 2
    assert calls == [FIRST, FIRST]


def test_first_half_hour_liquidity_is_grouped_relative_to_the_real_open():
    order = BrokerOrder(side="sell")
    assert _bands(at(9, 5), order, {})["time"] == "outside_regular"
    assert _bands(at(9, 50), order, {})["time"] == "opening_auction"
    assert _bands(at(10, 29, 59), order, {})["time"] == "first_30min"
    assert _bands(at(10, 30), order, {})["time"] == "midday"


def test_signal_close_does_not_follow_the_delayed_open():
    for stamp, allowed in (
        (at(15, 19, day=date(2026, 12, 31)), False),
        (at(15, 19), True),
        (at(16, 19), False),
    ):
        result = signal_close_exit_at({
            "close_exit_calendar_policy": SIGNAL_REBOUND,
            "close_exit_date": stamp.date().isoformat(),
            "close_exit_at": stamp.isoformat(),
        })
        assert (result is not None) is allowed


def test_precalculated_quantity_waits_without_becoming_satisfied_before_ten(monkeypatch):
    item = SimpleNamespace(
        plan=SimpleNamespace(market_date=FIRST),
        quantity_policy={
            "type": "core_sized", "target_quantity": 10, "revision": 1,
            "calculated_at": at(9).isoformat(), "valid_until": at(15, 30).isoformat(),
            "sizing_inputs": {"price_contract_digest": "a" * 64, "sizing_price": "70000"},
        },
    )
    monkeypatch.setattr(core_quantity, "core_quantity_state", lambda **_: {
        "remaining_quantity": 10, "submission_uncertain": False,
    })
    assert core_quantity.core_quantity_wait_until(db=None, item=item, now=at(9, 50)) == at(10)
    assert core_quantity.executable_core_quantity(db=None, item=item, now=at(9, 59, 59)) == 0
    assert core_quantity.executable_core_quantity(db=None, item=item, now=at(10)) == 10
    assert core_quantity.executable_core_quantity(db=None, item=item, now=at(15, 30)) == 0


def test_strength_cache_excludes_preopening_and_after_close_quotes():
    cache = StockObservationCache()
    for stamp, accepted in ((at(9, 59), False), (at(10), True), (at(16), False)):
        cache.observe(
            symbol="005930", market_date=FIRST, midpoint="10000", observed_at=stamp,
            received_at=stamp, source="kis_exchange_trade_price",
        )
        assert bool(cache.read(symbol="005930", market_date=FIRST, as_of=stamp)) is accepted
