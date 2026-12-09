from datetime import timedelta
from dataclasses import replace
from decimal import Decimal

import pytest

from app.core.config import load_settings
from app.services import monitoring
from test_monitoring_order_relative_liquidity import NOW, _monitor
from test_trigger_time_market_integrity import _core_live_breadth_context


def test_fresh_caution_caps_core_quantity_once_through_monitoring_api(monkeypatch, tmp_path):
    audits = []
    results, orders, readback = _monitor(
        monkeypatch, tmp_path, quantity=7, cycles=[(0, "50000000"), (5, "50000000")],
        settings_overrides={
            "market_regime_guard_enabled": True,
            "market_context_enabled": True,
            "watch_buy_live_breadth_caution_downsize_allowed": True,
        },
        market_context=_core_live_breadth_context(up_count=442, down_count=449, observed_at=NOW),
        cap_audits=audits,
    )

    assert [order.quantity for order in orders] == [2, 2], results
    item = readback[0]["items"][0]
    assert item["quantity_policy"]["target_quantity"] == 7
    adjustments = [event["market_regime_guardrail"]
                   for event in item["risk_context"]["monitoring_events"]
                   if event["event"] == "watch_buy_core_market_regime_capped"]
    assert len(adjustments) == 2
    assert all(event["original_quantity"] == 7 and event["adjusted_quantity"] == 2
               for event in adjustments)
    assert len(audits) == 1


@pytest.mark.parametrize("value", [None, "missing", "invalid", True, "NaN"])
def test_invalid_guardrail_quantity_blocks_without_worker_error(monkeypatch, tmp_path, value):
    evaluate = monitoring.evaluate_market_regime_guardrail

    def malformed_quantity(**kwargs):
        guardrail = evaluate(**kwargs)
        audit = {**guardrail.audit, "adjusted_quantity": value}
        if value == "missing":
            audit.pop("adjusted_quantity")
        return replace(guardrail, audit=audit)

    monkeypatch.setattr(monitoring, "evaluate_market_regime_guardrail", malformed_quantity)
    audits = []
    results, orders, _readback = _monitor(
        monkeypatch, tmp_path, quantity=7, cycles=[(0, "50000000"), (5, "50000000")],
        settings_overrides={
            "market_regime_guard_enabled": True,
            "market_context_enabled": True,
            "watch_buy_live_breadth_caution_downsize_allowed": True,
        },
        market_context=_core_live_breadth_context(up_count=442, down_count=449, observed_at=NOW),
        cap_audits=audits,
    )
    assert orders == []
    assert all(row["items"][0]["block_reason"] == "market_regime_min_lot_rejected" for row in results)
    assert len(audits) == 1


def test_caution_environment_opt_in_preserves_broad_flag_and_trading_defaults():
    assert load_settings({}).watch_buy_live_breadth_caution_downsize_allowed is False
    settings = load_settings({"KAI_EXEC_WATCH_BUY_LIVE_BREADTH_CAUTION_DOWNSIZE_ALLOWED": "true"})
    assert settings.watch_buy_live_breadth_caution_downsize_allowed is True
    assert settings.watch_buy_live_market_regime_downsize_allowed is False
    assert settings.runtime_mode == "mock"
    assert settings.automation_enabled is False


@pytest.mark.parametrize(("multiplier", "expected"), [("0.33", 2), ("0.50", 3), ("0.75", 5)])
def test_caution_candidates_only_reduce_the_existing_core_target(monkeypatch, tmp_path, multiplier, expected):
    _results, orders, _readback = _monitor(
        monkeypatch, tmp_path, quantity=7,
        settings_overrides={
            "market_regime_guard_enabled": True,
            "market_context_enabled": True,
            "watch_buy_live_breadth_caution_downsize_allowed": True,
            "market_regime_caution_sizing_multiplier": Decimal(multiplier),
        },
        market_context=_core_live_breadth_context(up_count=442, down_count=449, observed_at=NOW),
    )
    assert [order.quantity for order in orders] == [expected]


@pytest.mark.parametrize(("up", "down", "enabled", "expected"), [
    (650, 250, True, 7),  # Normal market retains Core's full authority.
    (442, 449, False, None),
    (693, 1069, True, None),
    (480, 470, True, 2),  # Below normal without A/D < 1.
])
def test_caution_policy_preserves_normal_risk_off_and_default_behavior(
    monkeypatch, tmp_path, up, down, enabled, expected,
):
    _results, orders, _readback = _monitor(
        monkeypatch, tmp_path, quantity=7,
        settings_overrides={
            "market_regime_guard_enabled": True,
            "market_context_enabled": True,
            "watch_buy_live_breadth_caution_downsize_allowed": enabled,
        },
        market_context=_core_live_breadth_context(up_count=up, down_count=down, observed_at=NOW),
    )
    assert [order.quantity for order in orders] == ([] if expected is None else [expected])


@pytest.mark.parametrize("case", ["missing", "stale", "future", "untrusted_source", "incomplete"])
def test_caution_opt_in_never_substitutes_for_current_market_evidence(monkeypatch, tmp_path, case):
    context = _core_live_breadth_context(up_count=442, down_count=449, observed_at=NOW)
    breadth = context["market_regime_context"]["markets"]["KOSPI"]
    if case == "missing":
        context = {}
    elif case == "stale":
        breadth["observed_at"] = (NOW - timedelta(seconds=361)).isoformat()
    elif case == "future":
        breadth["observed_at"] = (NOW + timedelta(seconds=31)).isoformat()
    elif case == "untrusted_source":
        breadth["source"] = "unverified"
    else:
        for field in ("up_count", "down_count", "up_ratio", "advance_decline_ratio"):
            breadth.pop(field)
    _results, orders, _readback = _monitor(
        monkeypatch, tmp_path, quantity=7,
        settings_overrides={
            "market_regime_guard_enabled": True,
            "market_context_enabled": True,
            "watch_buy_live_breadth_caution_downsize_allowed": True,
        }, market_context=context,
    )
    assert orders == []


def test_caution_rounding_cannot_manufacture_a_whole_share(monkeypatch, tmp_path):
    results, orders, _readback = _monitor(
        monkeypatch, tmp_path, quantity=2,
        settings_overrides={
            "market_regime_guard_enabled": True,
            "market_context_enabled": True,
            "watch_buy_live_breadth_caution_downsize_allowed": True,
        },
        market_context=_core_live_breadth_context(up_count=442, down_count=449, observed_at=NOW),
    )
    assert orders == []
    assert results[0]["items"][0]["block_reason"] == "market_regime_min_lot_rejected"


def test_caution_accepts_selected_kosdaq_identity_below_generic_krx_label(monkeypatch, tmp_path):
    context = _core_live_breadth_context(up_count=442, down_count=449, observed_at=NOW)
    markets = context["market_regime_context"]["markets"]
    markets["KOSDAQ"] = markets.pop("KOSPI")
    markets["KOSDAQ"]["market"] = "KOSDAQ"
    _results, orders, _readback = _monitor(
        monkeypatch, tmp_path, quantity=7,
        settings_overrides={
            "market_regime_guard_enabled": True,
            "market_context_enabled": True,
            "watch_buy_live_breadth_caution_downsize_allowed": True,
        }, market_context=context,
        risk_overrides={"market": "KRX", "decider_handoff_context": {
            "market_regime_context": {"market": "KOSDAQ"},
        }},
    )
    assert [order.quantity for order in orders] == [2]
