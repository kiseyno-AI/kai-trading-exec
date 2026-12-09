from decimal import Decimal
from types import SimpleNamespace

import pytest

from app.services.execution_liquidity import LiquidityUsage, evaluate_order_liquidity


def test_policy_scope_is_limited_to_live_core_sized_krx_watch_buys():
    from app.core.config import Settings
    from app.services.execution_liquidity import uses_order_relative_liquidity

    settings = Settings(runtime_mode="live", watch_buy_liquidity_policy="order_relative_v1")
    item = SimpleNamespace(quantity_policy={"type": "core_sized"}, side="buy",
                           intent="intraday_watch_buy", provider="kis", asset_class="stock",
                           venue="KIS", risk_context={"exchange": "KRX"})
    assert uses_order_relative_liquidity(settings=settings, plan_item=item)
    assert not uses_order_relative_liquidity(settings=Settings(runtime_mode="live"), plan_item=item)
    for key, value in (("quantity_policy", {"kind": "shares"}), ("side", "sell"),
                       ("intent", "next_open_buy"), ("provider", "alpaca"),
                       ("asset_class", "us_equity"), ("risk_context", {"exchange": "NXT"})):
        changed = SimpleNamespace(**{**vars(item), key: value})
        assert not uses_order_relative_liquidity(settings=settings, plan_item=changed)


def test_small_order_can_fit_observed_liquidity_below_the_old_fixed_floor():
    decision = evaluate_order_liquidity(
        order_notional=Decimal("135600"),
        cumulative_turnover=Decimal("31339855"),
        recent_turnover=Decimal("3114390"),
        usage=LiquidityUsage(),
    )

    assert decision.status == "allowed"
    assert decision.remaining_day_capacity == Decimal("313398.55")
    assert decision.remaining_recent_capacity == Decimal("155719.50")
    assert decision.max_additional_notional == Decimal("155719.50")


def test_fills_and_other_pending_orders_share_the_symbol_capacity():
    decision = evaluate_order_liquidity(
        order_notional=Decimal("60000"),
        cumulative_turnover=Decimal("31339855"),
        recent_turnover=Decimal("3114390"),
        usage=LiquidityUsage(
            day_filled_notional=Decimal("70000"),
            recent_filled_notional=Decimal("60000"),
            pending_notional=Decimal("40000"),
        ),
    )

    assert decision.status == "blocked"
    assert decision.remaining_day_capacity == Decimal("203398.55")
    assert decision.remaining_recent_capacity == Decimal("55719.50")


def test_missing_recent_observation_is_unknown_rather_than_zero_capacity():
    decision = evaluate_order_liquidity(
        order_notional=Decimal("135600"),
        cumulative_turnover=Decimal("31339855"),
        recent_turnover=None,
        usage=LiquidityUsage(),
    )

    assert decision.status == "unavailable"
    assert decision.reason == "recent_liquidity_unavailable"
    assert decision.max_additional_notional is None


@pytest.mark.parametrize("value", [None, Decimal("NaN"), Decimal("Infinity"), Decimal("-1")])
def test_unusable_turnover_is_not_promoted_to_an_admission(value):
    decision = evaluate_order_liquidity(
        order_notional=Decimal("10000"), cumulative_turnover=value,
        recent_turnover=Decimal("1000000"), usage=LiquidityUsage(),
    )
    assert decision.status == "unavailable"


def test_missing_reservation_truth_never_means_nothing_is_reserved():
    decision = evaluate_order_liquidity(
        order_notional=Decimal("10000"), cumulative_turnover=Decimal("10000000"),
        recent_turnover=Decimal("1000000"), usage=None,
    )
    assert decision.status == "unavailable"
    assert decision.reason == "liquidity_usage_unavailable"


def test_known_zero_trading_is_capacity_exhaustion_not_missing_evidence():
    decision = evaluate_order_liquidity(
        order_notional=Decimal("10000"), cumulative_turnover=Decimal("10000000"),
        recent_turnover=Decimal("0"), usage=LiquidityUsage(),
    )
    assert decision.status == "blocked"
    assert decision.max_additional_notional == 0


def test_preflight_can_defer_the_authoritative_window_and_usage_to_submission():
    decision = evaluate_order_liquidity(
        order_notional=Decimal("135600"), cumulative_turnover=Decimal("31339855"),
        recent_turnover=None, usage=None, require_recent=False,
    )
    assert decision.status == "pending_final"
    assert decision.reason == "liquidity_requires_final_evidence"


def test_preflight_rejects_an_order_that_already_exceeds_the_day_capacity():
    decision = evaluate_order_liquidity(
        order_notional=Decimal("400000"), cumulative_turnover=Decimal("31339855"),
        recent_turnover=None, usage=None, require_recent=False,
    )
    assert decision.status == "blocked"


def test_extreme_provider_decimal_is_unavailable_without_crashing_preflight():
    decision = evaluate_order_liquidity(
        order_notional=Decimal("10000"), cumulative_turnover=Decimal("1e999999999"),
        recent_turnover=None, usage=None, require_recent=False,
    )
    assert decision.status == "unavailable"
    assert decision.reason == "liquidity_numeric_evidence_invalid"


@pytest.mark.parametrize("fraction", [Decimal("0"), Decimal("1.01"), Decimal("NaN")])
def test_invalid_policy_fractions_are_configuration_errors(fraction):
    with pytest.raises(ValueError):
        evaluate_order_liquidity(
            order_notional=Decimal("10000"), cumulative_turnover=Decimal("10000000"),
            recent_turnover=Decimal("1000000"), usage=LiquidityUsage(),
            recent_fraction=fraction,
        )
