import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal as D

import pytest
from app.core.config import Settings
from app.services.signal_rebound import advance_signal, positive_edge, signal_quantity

_START = datetime(2026, 12, 28, 0, 15, tzinfo=UTC)


def quote(previous, second, ask, *, bid=None, delay=0, **kwargs):
    at = _START + timedelta(seconds=second)
    plan = {"trigger": D(10000), "stop": D(9750), "target": D(10800), "atr": D(500), "settings": Settings()}
    return advance_signal(
        previous,
        observed_at=at,
        received_at=at + timedelta(seconds=delay),
        ask=D(ask),
        bid=D(ask - 10 if bid is None else bid),
        **(plan | kwargs),
    )


def test_price_must_fall_from_first_eligible_ask_then_recover_one_tick():
    first = quote(None, 0, 10000)
    assert not first["ready"]
    lower = quote(first, 1, 9950)
    assert not lower["ready"]
    restored = json.loads(json.dumps(lower))
    bounced = quote(restored, 2, 9960)
    assert bounced["ready"]
    assert bounced["floor"] == bounced["cap"] == "9960"
    assert bounced["target"] == "10800"
    # ATR points to 9580, but the first legal stop keeping net reward/risk >= 1.8 is 9590.
    assert bounced["stop"] == "9590"


def test_wider_stop_cuts_size_by_all_in_risk_and_never_rounds_up_to_a_share():
    sizing = {"ask": D(9960), "bid": D(9950), "stop": D(9750), "new_stop": D(9590), "settings": Settings()}
    # Old loss is 269.805..., widened loss is 429.805... including costs on both sides.
    assert signal_quantity(quantity=50, **sizing) == 31
    assert signal_quantity(quantity=1, **sizing) == 0
    assert signal_quantity(quantity=50, **(sizing | {"new_stop": D(9750)})) == 50
    for bad in ({"new_stop": D(9800)}, {"bid": D(9960)}, {"stop": D("NaN")}, {"quantity": -1}):
        assert signal_quantity(**({"quantity": 50} | sizing | bad)) == 0


def test_confirmation_needs_distinct_receipts_and_an_uptick_not_a_replayed_ready_state():
    first = quote(None, 0, 10000, delay=1)
    # A quote from the same receipt cannot establish the lower ask.
    not_lower = quote(first, 1, 9950)
    assert not quote(not_lower, 2, 9960)["ready"]
    lower = quote(first, 3, 9950, delay=1)
    for at, delay in [(2, 0), (3, 1), (4, 0), (5, 4), (6, -1)]:
        assert not quote(lower, at, 9960, delay=delay)["ready"]
    ready = quote(lower, 5, 9970)
    assert ready["ready"]
    for at, ask in [(5, 9970), (6, 9970), (6, 9960), (6, 10010), (6, 9940)]:
        assert not quote(ready, at, ask)["ready"]


def test_stop_breach_latches_until_new_session_even_before_any_eligible_touch():
    breach = quote(None, 0, 9760)
    assert breach["invalidated"]
    first = quote(breach, 1, 10000)
    low = quote(first, 2, 9950)
    assert not quote(low, 3, 9960)["ready"]
    tomorrow = quote(breach, 86400, 10000)
    assert not tomorrow["invalidated"]
    assert quote(quote(tomorrow, 86401, 9950), 86402, 9960)["ready"]


def test_entire_sequence_must_belong_to_one_session_and_plan():
    low = quote(quote(None, 0, 10000), 1, 9950)
    assert not quote(low, 86402, 9960)["ready"]
    for update in ({"atr": D(600)}, {"trigger": D(10010)}, {"stop": D(9730)}, {"target": D(11000)}):
        assert not quote(low, 2, 9960, **update)["ready"]


def test_bad_book_or_inadequate_net_ratio_cannot_confirm():
    low = quote(quote(None, 0, 10000), 1, 9950)
    for ask, bid in [(9960, 9960), (9960, 9970), (9955, 9950), (9960, 9955), (9960, 9800)]:
        assert not quote(low, 2, ask, bid=bid)["ready"]
    assert not quote(low, 2, 9960, settings=Settings(exec_agent_min_reward_risk=D(3)))["ready"]


def test_stop_breach_precedes_the_receipt_guard_even_in_one_batch():
    first = quote(None, 0, 10000, delay=1)
    assert quote(first, 1, 9760)["invalidated"]


def test_an_ineligible_book_cannot_raise_the_first_eligible_ceiling():
    first = quote(None, 0, 9940)
    pending = quote(first, 1, 10010)
    higher = quote(pending, 2, 10000)
    lower = quote(higher, 3, 9950)
    assert not quote(lower, 4, 9960)["ready"]


@pytest.mark.parametrize("atr,expected", [(100, "9750"), (400, "9660"), (401, "9650"), (3000, "9590")])
def test_stop_cannot_tighten_and_obeys_krx_rounding_and_economics(atr, expected):
    tracker = None
    for t, ask in enumerate([10000, 9950, 9960]):
        tracker = quote(tracker, t, ask, atr=D(atr))
    assert tracker["ready"]
    assert tracker["stop"] == expected


def test_unchanged_stop_preserves_all_shares_even_with_a_repeating_spread_fraction():
    assert (
        signal_quantity(
            quantity=6,
            ask=D(9960),
            bid=D(9950),
            stop=D(9750),
            new_stop=D(9750),
            settings=Settings(),
        )
        == 6
    )


_EDGE = {
    "trigger": 3760,
    "stop": 3675,
    "target": 4325,
    "cost_bps": 51,
    "target_weight": 0.2,
    "loss_units": 0.45,
    "gain_pct": 0.1,
    "net_pct": 1.5673829521276605,
}


def edge_passes(edge=_EDGE, *, bid=3730, stop=3590, ask=3740, target=4325):
    return positive_edge(edge=edge, ask=D(ask), bid=D(bid), stop=D(stop), target=D(target), settings=Settings())


def test_approved_positive_expectancy_is_repriced_for_a_wider_stop_and_live_spread():
    assert edge_passes()
    assert not edge_passes(bid=3700)
    thin = _EDGE | {"target_weight": 0.12, "loss_units": 0.43, "net_pct": 0.4163683244680749}
    assert edge_passes(thin, stop=3675)
    assert not edge_passes(thin)


def test_edge_is_bound_to_original_prices_and_rejects_inconsistent_or_missing_evidence():
    for key in _EDGE:
        assert not edge_passes({k: v for k, v in _EDGE.items() if k != key})
        for bad in (None, True, "Infinity", "NaN", "-1"):
            assert not edge_passes(_EDGE | {key: bad})
    assert edge_passes(_EDGE | {"net_pct": 1.56738295})
    assert not edge_passes(_EDGE | {"net_pct": 1.56739})
    assert not edge_passes(target=4326)
    assert not edge_passes(ask=3765)
    assert not edge_passes(stop=3680)
    assert not edge_passes(bid=3675)
    assert not edge_passes(bid=3740)
    assert not edge_passes(bid="NaN")


def test_positive_timeouts_cannot_exceed_target_and_live_fees_never_discount_the_baseline():
    assert not edge_passes(_EDGE | {"gain_pct": 16, "net_pct": 17.386292952127658})
    assert not edge_passes(_EDGE | {"cost_bps": 150, "net_pct": 0.5567114361702208})
