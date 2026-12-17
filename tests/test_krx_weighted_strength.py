"""Exercise the four weights from verified KRX evidence through the sizing decision."""
from decimal import Decimal

import pytest

from app.core.config import Settings, load_settings
from app.services.krx_stock_strength_sizing import evaluate_stock_strength
from app.services.market_regime_guardrails import evaluate_market_regime_guardrail
from test_krx_stock_strength_sizing import NOW, inputs, rehash, stock_observations


def guard(*, evidence=None, sector_return="-3.1205", context=None, account=None, managed=True,
          target=10, extra=None, **overrides):
    args = inputs()
    payload = context or args["context"]
    payload.update(
        krx_stock_strength_context=evidence if evidence is not None else evaluate_stock_strength(**args),
        sector_context_status="ready",
        sector_context={
            "source": "kai-trading-core:/market/live-sector-projection",
            "symbol": "005930", "sector_name": "electronics", "market": "KOSPI",
            "source_market_date": "2026-12-09", "market_date": "2026-12-10",
            "observed_at": NOW.isoformat(), "relative_return_pct": sector_return,
        },
    )
    if extra:
        payload["sector_context"].update(extra)
    settings = dict(
        runtime_mode="live", automation_enabled=True, watch_buy_krx_stock_strength_enabled=True,
        watch_buy_live_breadth_caution_downsize_allowed=True, watch_buy_krx_weighted_strength_enabled=True,
    )
    return evaluate_market_regime_guardrail(
        settings=Settings(**{**settings, **overrides}), context=payload,
        market_date=NOW.date(), now=NOW, krx_core_watch=True, core_managed_watch=managed,
        original_quantity=target, reference_price=Decimal(105),
        account_context=account or {"sector_mapping_complete": True, "holdings": [], "open_orders": []},
    )


def test_weak_sector_counts_once_for_a_stock_leading_today():
    result = guard()
    assert result.multiplier == Decimal("0.598")
    assert result.audit["adjusted_quantity"] == 5
    assert result.cap_notional == 750000
    evidence = result.audit["krx_stock_strength"]
    assert Decimal(evidence["market_weight"]) == Decimal("0.4")
    assert Decimal(evidence["sector_allowance"]) == Decimal("0.33")
    assert Decimal(evidence["medium_allowance"]) == 1
    assert Decimal(evidence["day_allowance"]) == 1


def test_weak_sector_is_not_charged_twice_and_cannot_lift_the_notional_limit():
    result = guard(market_regime_sector_weak_max_notional_krw=210)
    assert result.multiplier == Decimal("0.598")
    assert result.audit["adjusted_quantity"] == 2
    assert guard(sector_return="0").multiplier == Decimal("0.732")


@pytest.mark.parametrize(("stock", "index", "expected"), [
    ("-0.10944", "0.00934", "0.398"),
    ("0", "-0.02", "0.398"),
    ("-0.01", "-0.02", "0.398"),
    ("0.01", "0.01", "0.398"),
    ("0.01", "0.02", "0.398"),
    ("0.02", "0.01", "0.598"),
])
def test_day_component_requires_positive_absolute_and_active_returns(stock, index, expected):
    evidence = evaluate_stock_strength(**inputs())
    evidence.update(stock_day_return=stock, index_day_return=index)
    result = guard(evidence=evidence)
    assert result.multiplier == Decimal(expected)
    assert Decimal(result.audit["krx_stock_strength"]["day_allowance"]) == int(expected == "0.598")


def test_short_term_does_not_count_today_twice_as_medium_strength():
    args = inputs(role="short-term-decider")
    args["history"]["history"]["stock_closes"] = [str(120 - n) for n in range(21)]
    rehash(args["history"])
    evidence = evaluate_stock_strength(**args, stock_observations=stock_observations())
    assert evidence["status"] == "qualified"
    assert Decimal(evidence["medium_allowance"]) == 0
    result = guard(evidence=evidence)
    assert result.multiplier == Decimal("0.398")
    assert result.audit["krx_stock_strength"]["day_allowance"] == "1"


@pytest.mark.parametrize("changes", [
    {"symbol": "999999"}, {"market": "KOSDAQ"}, {"source_market_date": "2026-12-08"},
    {"source": "old_decider"}, {"observed_at": "2026-12-10T00:53:59Z"},
    {"relative_return_pct": "NaN"},
])
def test_untrusted_sector_cannot_promote_a_stock(changes):
    result = guard(extra=changes)
    assert result.multiplier == Decimal("0.33")
    assert result.audit["krx_stock_strength"]["status"] == "unavailable"


@pytest.mark.parametrize(("key", "value"), [
    ("medium_allowance", "NaN"), ("medium_allowance", 2), ("stock_day_return", float("inf")),
    ("index_day_return", None), ("stock_day_return", True),
])
def test_missing_or_invalid_returns_cannot_promote_a_stock(key, value):
    evidence = evaluate_stock_strength(**inputs())
    evidence[key] = value
    result = guard(evidence=evidence)
    assert result.multiplier == Decimal("0.33")
    assert result.audit["krx_stock_strength"]["status"] == "unavailable"


def test_weighting_does_not_relax_crowding_reject_or_unknown_exposure():
    assert guard(market_regime_sector_weak_behavior="reject").rejected
    assert guard(market_regime_sector_weak_multiplier=0).multiplier == 0
    unknown = guard(account={"sector_mapping_complete": False})
    assert unknown.multiplier == Decimal("0.33")
    crowded = guard(account={
        "sector_mapping_complete": True, "open_orders": [],
        "holdings": [{"symbol": "123456", "quantity": 2, "sector_name": "electronics"}],
    })
    assert "same_sector_exposure_present" in crowded.audit["warnings"]
    assert crowded.multiplier == Decimal("0.33")


def test_rollout_requires_verified_core_management_and_preserves_legacy_weight():
    assert load_settings({}).watch_buy_krx_weighted_strength_enabled is False
    assert load_settings({"KAI_EXEC_WATCH_BUY_KRX_WEIGHTED_STRENGTH_ENABLED": "true"}).watch_buy_krx_weighted_strength_enabled
    assert guard(managed=False).multiplier == Decimal("0.33")
    assert guard(watch_buy_krx_weighted_strength_enabled=False).multiplier == Decimal("0.33")
    assert guard(watch_buy_krx_stock_strength_enabled=False).multiplier == Decimal("0.33")
    assert guard(sector_return="0", watch_buy_krx_weighted_strength_enabled=False).multiplier == Decimal("0.665")


def test_market_allowance_is_one_component_even_when_blend_is_smaller():
    # A valid but modest medium horizon and no day gain do not earn a floor.
    args = inputs(midpoint="100")
    series = args["history"]["history"]
    series["stock_closes"] = ["97.5"] * 20 + ["100"]
    series["index_closes"] = ["220"] * 21
    rehash(args["history"])
    evidence = evaluate_stock_strength(**args)
    assert evidence["status"] == "qualified"
    result = guard(evidence=evidence)
    medium = Decimal(evidence["medium_allowance"])
    assert result.multiplier == (Decimal("0.99") + medium) / 5
    assert result.multiplier < Decimal("0.33")


@pytest.mark.parametrize("case", ["missing", "stale", "risk_off"])
def test_sector_reduction_requires_fresh_non_risk_off_breadth(case):
    context = inputs()["context"]
    breadth = context["market_breadth"]
    breadth["up_ratio"] = "0.65"
    if case == "missing":
        context.pop("market_breadth")
    elif case == "stale":
        breadth["observed_at"] = "2026-12-10T00:53:59Z"
    else:
        breadth["up_ratio"] = "0.1"
    result = guard(context=context, market_regime_breadth_max_age_seconds=360)
    assert result.posture != "normal"
    assert result.multiplier <= Decimal("0.33")
    assert "krx_stock_strength" not in result.audit
    assert "krx_one_share" not in result.audit
