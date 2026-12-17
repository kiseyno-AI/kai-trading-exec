"""Weighted KRX strength through monitoring and both final broker checks."""
from decimal import Decimal

import pytest

from test_krx_stock_strength_broker import (
    evaluate,
    fresh_observations as fresh_observations,
    history,
    one_share_inputs,
    warm_stock_observations,
    weak_market,
)
from test_krx_stock_strength_sizing import rehash


def weighted_watch(monkeypatch, tmp_path, **overrides):
    options = dict(
        weighted_strength_enabled=True, sector_relative_return="-3.12",
        core_managed=True, quantity=1, one_share_enabled=True, one_share_inputs=one_share_inputs(),
    )
    return evaluate(monkeypatch, tmp_path, **{**options, **overrides})


def sizing_audit(item):
    return next(event["market_regime_guardrail"] for event in item["risk_context"]["monitoring_events"]
                if event["event"] == "watch_buy_core_market_regime_capped")


@pytest.mark.parametrize(("normal_market", "expected"), [(False, "0.598"), (True, "0.866")])
def test_strong_stock_in_a_weak_sector_uses_one_reserved_share(monkeypatch, tmp_path, normal_market, expected):
    market = weak_market()
    if normal_market:
        breadth = market["market_regime_context"]["markets"]["KOSPI"]
        breadth.update(up_count=650, down_count=300, up_ratio="0.65", advance_decline_ratio="2.166667")
        for observation in breadth["intraday_context"]["observations"]:
            observation.update(up_ratio="0.65", up_ratio_upper="0.65")
    result, adapter, item = weighted_watch(monkeypatch, tmp_path, market_context=market)
    assert [order.quantity for order in adapter.order_calls] == [1], result["items"]
    audit = sizing_audit(item)
    assert Decimal(audit["krx_stock_strength"]["combined_allowance"]) == Decimal(expected)
    assert audit["krx_one_share"]["status"] == "allowed"
    assert item["quantity_policy"]["target_quantity"] == 1


def test_short_term_strong_stock_is_not_reduced_twice_at_submission(monkeypatch, tmp_path):
    role = "short-term-decider"
    warm_stock_observations(role)
    result, adapter, item = weighted_watch(
        monkeypatch, tmp_path, strength_history=history(role=role), decision_agent_name=role,
        quantity=7, one_share_inputs=None, one_share_enabled=False,
    )
    assert [order.quantity for order in adapter.order_calls] == [4], result["items"]
    assert item["quantity_policy"]["target_quantity"] == 7
    assert Decimal(sizing_audit(item)["multiplier"]) == Decimal("0.598")


def test_positive_five_day_momentum_cannot_hide_a_falling_stock_today(monkeypatch, tmp_path):
    strength = history()
    strength["history"]["stock_closes"][-1] = "103"
    rehash(strength)
    result, adapter, item = weighted_watch(monkeypatch, tmp_path, strength_history=strength)
    assert not adapter.order_calls
    assert result["items"][0]["block_reason"] == "market_regime_min_lot_rejected"
    evidence = sizing_audit(item)["krx_stock_strength"]
    assert evidence["status"] == "qualified"
    assert Decimal(evidence["stock_return"]) > 0 > Decimal(evidence["stock_day_return"])
    assert Decimal(evidence["combined_allowance"]) == Decimal("0.398")


def test_fresh_broker_quote_can_reverse_the_day_component(monkeypatch, tmp_path):
    strength = history()
    # The monitoring midpoint is 99.95, the new broker midpoint 95.95.
    strength["history"]["stock_closes"][-1] = "98"
    rehash(strength)
    result, adapter, item = weighted_watch(
        monkeypatch, tmp_path, strength_history=strength, final_evidence="stock_strength_lost",
    )
    assert sizing_audit(item)["krx_one_share"]["status"] == "allowed"
    assert not adapter.order_calls
    assert result["items"][0]["block_reason"] == "market_regime_final_boundary_changed"
    final = adapter.dispatch_results[-1]["market_regime_final_boundary"]["audit"]
    assert Decimal(final["krx_stock_strength"]["combined_allowance"]) == Decimal("0.398")


@pytest.mark.parametrize("options", [
    {"weighted_strength_enabled": False}, {"one_share_enabled": False},
    {"strength_enabled": False}, {"core_managed": False},
    {"one_share_inputs": one_share_inputs(portfolio_risk_headroom_krw="9.99")},
    {"caution_max_notional": 99},
])
def test_blend_stays_within_core_authority_and_reservations(monkeypatch, tmp_path, options):
    result, adapter, _ = weighted_watch(monkeypatch, tmp_path, **options)
    assert not adapter.order_calls, result["items"]


@pytest.mark.parametrize(("final_evidence", "stage", "reason"), [
    ("book_provenance_missing", 1, "market_regime_final_boundary_changed"),
    ("second_book_provenance_lost", 2, "market_regime_final_boundary_changed"),
    ("sector_stale", 1, "market_regime_final_evidence_unavailable"),
    ("second_sector_stale", 2, "market_regime_final_evidence_unavailable"),
])
def test_final_checks_revoke_the_share_when_evidence_is_lost(
    monkeypatch, tmp_path, final_evidence, stage, reason,
):
    reads = []
    result, adapter, item = weighted_watch(
        monkeypatch, tmp_path, final_evidence=final_evidence,
        final_market_hook=lambda read_number, **_: reads.append(read_number),
    )
    assert sizing_audit(item)["krx_one_share"]["status"] == "allowed"
    assert reads == list(range(1, stage + 1))
    assert not adapter.order_calls
    assert result["items"][0]["block_reason"] == reason
