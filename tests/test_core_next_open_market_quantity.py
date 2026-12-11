from decimal import Decimal
from types import SimpleNamespace

import pytest

from app.core.config import Settings
from app.services import core_quantity, execution_jobs, live_market_context, market_regime_guardrails
from app.services.rejected_order_retries import RetryOrderGuardError
from test_monitoring_order_relative_liquidity import NOW
from test_trigger_time_market_integrity import _core_live_breadth_context


@pytest.fixture
def market_quantity(monkeypatch):
    monkeypatch.setattr(live_market_context, "load_live_market_regime_context", lambda **kw:
                        _core_live_breadth_context(up_count=442, down_count=449, observed_at=NOW))
    monkeypatch.setattr(live_market_context, "load_live_sector_regime_context", lambda **kw: {})
    monkeypatch.setattr(core_quantity, "core_quantity_state", lambda **kw: {
        "target_quantity": 20, "filled_quantity": 0, "open_quantity": 0,
    })

    def evaluate(*, sizing_inputs, limit_price=None):
        item = SimpleNamespace(
            symbol="005930", provider="kis", side="buy", asset_class="stock", venue="KRX",
            source_market_date=NOW.date(), limit_price=limit_price,
            risk_context={"market": "KOSPI", "exchange": "KRX"},
            quantity_policy={"type": "core_sized", "target_quantity": 20, "sizing_inputs": sizing_inputs},
        )
        return execution_jobs._core_next_open_market_quantity(
            settings=Settings(runtime_mode="live", market_regime_caution_max_notional_krw=100),
            db=None, item=item, remaining=20, evaluated_at=NOW,
        )

    return evaluate


@pytest.mark.parametrize("sizing_inputs", [None, [], "invalid", 42, {}, {"sizing_price": None},
                                          {"sizing_price": "invalid"}, {"sizing_price": "NaN"},
                                          {"sizing_price": "Infinity"}, {"sizing_price": "0"}])
def test_next_open_invalid_reference_price_is_retryable(market_quantity, sizing_inputs):
    with pytest.raises(RetryOrderGuardError, match="next_open_market_reference_price_unavailable") as error:
        market_quantity(sizing_inputs=sizing_inputs)
    assert error.value.job_status == "retrying"
    assert error.value.plan_item_status == "next_open_buy_retry_pending"


@pytest.mark.parametrize("limit_price", [Decimal("0"), Decimal("-1"), Decimal("NaN"), Decimal("Infinity")])
def test_next_open_invalid_immutable_price_cannot_bypass_notional_cap(market_quantity, limit_price):
    with pytest.raises(RetryOrderGuardError, match="next_open_market_reference_price_unavailable"):
        market_quantity(sizing_inputs={}, limit_price=limit_price)


@pytest.mark.parametrize("sizing_inputs", [None, [], "invalid", 42])
def test_valid_immutable_limit_price_keeps_cap_when_optional_inputs_are_invalid(market_quantity, sizing_inputs):
    quantity, audit = market_quantity(sizing_inputs=sizing_inputs, limit_price=Decimal("100"))
    assert quantity == 1
    assert Decimal(audit["cap_notional_krw"]) == Decimal("100")


@pytest.mark.parametrize("adjusted", [None, 0])
def test_next_open_missing_or_zero_allowance_never_invents_shares(monkeypatch, market_quantity, adjusted):
    original = market_regime_guardrails.evaluate_market_regime_guardrail

    def without_quantity(**kwargs):
        result = original(**kwargs)
        return SimpleNamespace(rejected=False, reason_code=result.reason_code,
                               audit={**result.audit, "adjusted_quantity": adjusted})

    # The trigger evidence check remains real; only the quantity result lacks an allowance.
    monkeypatch.setattr(market_regime_guardrails, "evaluate_market_regime_guardrail", without_quantity)
    with pytest.raises(RetryOrderGuardError, match="market_regime_min_lot_rejected") as error:
        market_quantity(sizing_inputs={"sizing_price": "100"})
    assert error.value.job_status == "retrying"
