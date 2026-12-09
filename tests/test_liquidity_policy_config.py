from decimal import Decimal

import pytest
from pydantic import ValidationError

from app.core.config import load_settings


def test_liquidity_policy_defaults_preserve_existing_execution_policy():
    settings = load_settings({})

    assert settings.watch_buy_liquidity_policy == "legacy"
    assert settings.watch_buy_liquidity_day_fraction == Decimal("0.01")
    assert settings.watch_buy_liquidity_recent_fraction == Decimal("0.05")
    assert settings.watch_buy_liquidity_max_age_seconds == 90
    assert settings.watch_buy_live_min_trigger_turnover_krw == Decimal("100000000")
    assert settings.monitoring_max_quote_age_seconds == 30


def test_public_environment_loader_reads_liquidity_policy_without_enabling_trading():
    settings = load_settings({
        "KAI_EXEC_WATCH_BUY_LIQUIDITY_POLICY": "order_relative_v1",
        "KAI_EXEC_WATCH_BUY_LIQUIDITY_DAY_FRACTION": "0.005",
        "KAI_EXEC_WATCH_BUY_LIQUIDITY_RECENT_FRACTION": "0.025",
        "KAI_EXEC_WATCH_BUY_LIQUIDITY_MAX_AGE_SECONDS": "120",
    })

    assert settings.watch_buy_liquidity_policy == "order_relative_v1"
    assert settings.watch_buy_liquidity_day_fraction == Decimal("0.005")
    assert settings.watch_buy_liquidity_recent_fraction == Decimal("0.025")
    assert settings.watch_buy_liquidity_max_age_seconds == 120
    assert settings.runtime_mode == "mock"
    assert settings.automation_enabled is False
    assert settings.autonomous_runtime_enabled is False


@pytest.mark.parametrize("mode", ["", "shadow", "ORDER_RELATIVE_V1"])
def test_public_environment_loader_rejects_unknown_liquidity_policy(mode):
    with pytest.raises(ValidationError, match="watch_buy_liquidity_policy"):
        load_settings({"KAI_EXEC_WATCH_BUY_LIQUIDITY_POLICY": mode})


@pytest.mark.parametrize("field", ["DAY_FRACTION", "RECENT_FRACTION"])
@pytest.mark.parametrize("value", ["NaN", "Infinity", "-Infinity", "0", "-0.01", "1.01"])
def test_public_environment_loader_rejects_unsafe_liquidity_fractions(field, value):
    with pytest.raises(ValidationError, match="watch_buy_liquidity_"):
        load_settings({f"KAI_EXEC_WATCH_BUY_LIQUIDITY_{field}": value})


@pytest.mark.parametrize("field", ["DAY_FRACTION", "RECENT_FRACTION"])
def test_public_environment_loader_accepts_unit_fraction_boundary(field):
    settings = load_settings({f"KAI_EXEC_WATCH_BUY_LIQUIDITY_{field}": "1"})

    assert getattr(settings, f"watch_buy_liquidity_{field.lower()}") == Decimal("1")


@pytest.mark.parametrize("value", ["59", "181", "NaN", "1.5"])
def test_public_environment_loader_rejects_invalid_liquidity_observation_age(value):
    with pytest.raises(ValidationError, match="watch_buy_liquidity_max_age_seconds"):
        load_settings({"KAI_EXEC_WATCH_BUY_LIQUIDITY_MAX_AGE_SECONDS": value})


@pytest.mark.parametrize("age", [60, 180])
def test_liquidity_observation_age_does_not_change_quote_freshness(age):
    settings = load_settings({
        "KAI_EXEC_WATCH_BUY_LIQUIDITY_MAX_AGE_SECONDS": str(age),
        "KAI_EXEC_MONITORING_MAX_QUOTE_AGE_SECONDS": "17",
    })

    assert settings.watch_buy_liquidity_max_age_seconds == age
    assert settings.monitoring_max_quote_age_seconds == 17
