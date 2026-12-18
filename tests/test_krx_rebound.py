import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal as D

import pytest
from app.core.config import Settings
from app.services import krx_rebound


@pytest.mark.parametrize(
    "spread,short_term,expected",
    [(5, False, 3630), (10, False, 3625), (20, False, 3615), (10, True, 3610)],
)
def test_krx_price_cap_includes_spread_fees_and_lane_minimum(spread, short_term, expected):
    assert krx_rebound.price_cap(
        settings=Settings(), stop=D(3575), target=D(3760), spread=D(spread), short_term=short_term,
    ) == D(expected)


_START = datetime(2026, 12, 17, 1, 8, 56, tzinfo=UTC)


def _advance(previous, seconds, ask, turnover, *, low=3580, bid=None):
    return krx_rebound.advance_rebound(
        previous, observed_at=_START + timedelta(seconds=seconds),
        ask=D(ask), bid=D(bid) if bid is not None else D(ask - 10),
        turnover=D(turnover), day_low=D(low), trigger=D(3760), stop=D(3675),
    )


def test_only_a_later_pullback_can_pass_after_two_increasing_turnover_quotes():
    # 10:08:56, 10:10:42 and 10:32:06 KST. Bid is a simulated 10 won away.
    assert _advance(None, -900, 3700, 50_000_000) is None
    breach = _advance(None, -780, 3605, 48_899_000)
    assert (breach["low"], breach["floor"], breach["stop"], breach["target"]) == (
        "3580", "3610", "3575", "3760",
    )
    first = _advance(breach, 0, 3640, 69_562_145)
    confirmed = _advance(first, 106, 3660, 70_452_685)
    assert not first["ready"] and not confirmed["ready"]
    assert confirmed["confirmed_at"] == (_START + timedelta(seconds=106)).isoformat()
    restored = json.loads(json.dumps(confirmed))
    assert _advance(restored, 129, 3660, 70_452_685)["ready"] is False
    assert _advance(restored, 1390, 3620, 71_690_220)["ready"] is True


@pytest.mark.parametrize(
    "seconds,ask,turnover,bid",
    [(9, 3650, 105, 3640), (181, 3650, 105, 3640), (30, 3635, 105, 3625),
     (30, 3650, 100, 3640), (30, 3650, 105, 3660), (30, 3650, 105, 0)],
)
def test_unconfirmed_rebound_never_allows_entry(seconds, ask, turnover, bid):
    first = _advance(None, 0, 3640, 100)
    second = _advance(first, seconds, ask, turnover, bid=bid)
    assert "confirmed_at" not in second
    assert not _advance(second, seconds + 30, 3620, 110)["ready"]


def test_a_fresh_pullback_is_required_and_new_lows_reset_confirmation():
    first = _advance(None, 0, 3640, 100)
    confirmed = _advance(first, 10, 3660, 110)
    ready = _advance(confirmed, 20, 3610, 115)
    assert ready["ready"]
    for seconds in (20, 15):
        assert not _advance(ready, seconds, 3610, 120)["ready"]
    assert not _advance(ready, 25, 3620, 110)["ready"]
    assert not _advance(ready, 25, 3620, 120, bid=3575)["ready"]
    assert not _advance(ready, 1811, 3620, 120)["ready"]
    assert not _advance(ready, 86400, 3620, 120)["ready"]
    assert "confirmed_at" not in _advance(ready, 25, 3605, 120)
    reset = _advance(ready, 25, 3620, 120, low=3540)
    assert not reset["ready"]
    assert "confirmed_at" not in reset
    assert (reset["low"], reset["stop"], reset["floor"]) == ("3540", "3535", "3570")


@pytest.mark.parametrize(
    "low,expected_stop,expected_floor",
    [(2_000, 1_999, 2_030), (4_995, 4_990, 5_030), (5_000, 4_995, 5_030),
     (20_000, 19_990, 20_050), (50_000, 49_950, 50_100),
     (200_000, 199_900, 200_500), (500_000, 499_500, 501_000)],
)
def test_stop_and_floor_use_the_correct_band_on_each_side(low, expected_stop, expected_floor):
    state = krx_rebound.advance_rebound(
        None, observed_at=_START, ask=D(low), bid=None, turnover=None,
        day_low=D(low), trigger=D(low + 85), stop=D(low),
    )
    assert D(state["stop"]) == expected_stop
    assert D(state["floor"]) == expected_floor
    assert not state["ready"]


def test_no_price_when_no_tick_can_satisfy_the_cost_contract():
    for spread in (D("NaN"), D(-1), D(175)):
        assert krx_rebound.price_cap(
            settings=Settings(), stop=D(3575), target=D(3760), spread=spread, short_term=False,
        ) is None


def test_a_resting_ask_cannot_set_or_pin_a_session_trade_low():
    state = krx_rebound.advance_rebound(
        None, observed_at=_START, ask=D(6600), bid=D(6590), day_low=D(7640),
        turnover=D(100), trigger=D(7870), stop=D(7720),
    )
    assert state["low"] == "7640"
    assert not state["ready"]
    assert "confirmed_at" not in state


def test_rebound_forgets_unverified_lows_and_their_confirmation_on_restart():
    previous = _advance(None, 0, 3640, 100)
    previous = _advance(previous, 10, 3660, 110)
    previous.pop("low_source", None)
    previous["low"] = "3000"
    state = _advance(json.loads(json.dumps(previous)), 20, 3620, 115)
    assert state["low"] == "3580" and state["stop"] == "3575"
    assert not state["ready"] and "confirmed_at" not in state


def test_missing_trade_low_holds_the_watch_without_creating_prices():
    waiting = _advance(None, 0, 3550, 100, low=0)
    assert not waiting["ready"]
    assert not any(key in waiting for key in ("low", "floor", "stop", "first_at"))
    repaired = _advance(waiting, 15, 3640, 101)
    assert repaired["low"] == "3580" and not repaired["ready"]
