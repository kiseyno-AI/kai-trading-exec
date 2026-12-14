from decimal import Decimal

import pytest

from app.services import monitoring
from test_market_caution_broker_execution import _evaluate_caution_watch
from test_monitoring_order_relative_liquidity import NOW
from test_trigger_time_market_integrity import _core_live_breadth_context


@pytest.mark.parametrize("reason", [
    "core_buy_authority_missing",
    "core_buy_authority_projection_pending",
    "core_buy_authority_blocked",
    "core_buy_authority_unavailable",
    "core_buy_authority_stale",
    "core_buy_authority_superseded",
])
def test_current_core_watch_recovers_from_transient_authority_without_new_plan(
    monkeypatch, tmp_path, reason,
):
    evaluate_authority = monitoring.market_scoped_automated_buy_submission_block_reason
    attempts = []

    def one_pending_observation(state, **kwargs):
        attempts.append(kwargs["plan_item"].id)
        if len(attempts) == 1:
            return reason
        return evaluate_authority(state, **kwargs)

    monkeypatch.setattr(
        monitoring, "market_scoped_automated_buy_submission_block_reason",
        one_pending_observation,
    )
    market = _core_live_breadth_context(up_count=650, down_count=250, observed_at=NOW)
    result, adapter, item = _evaluate_caution_watch(
        monkeypatch, tmp_path, core_managed=True, market_context=market,
        initial_market_proof=market, quantity=1,
    )

    first = adapter.first_market_proof_attempt
    assert first["order_count"] == 0
    assert first["result"]["items"][0]["status"] == "watch_buy_triggered_blocked"
    assert first["result"]["items"][0]["block_reason"] == reason
    assert first["result"]["items"][0]["outcome"] == "blocked"
    assert len(attempts) >= 2
    assert len(set(attempts)) == 1
    assert result["submitted_order_count"] == 1, result
    assert [order.quantity for order in adapter.order_calls] == [1]
    assert adapter.order_calls[0].limit_price == Decimal("100")
    assert item["quantity_policy"]["target_quantity"] == 1
    assert item["trigger_price"] == "100.0000"
    assert item["status"] == "watch_buy_submitted"


def test_permanent_watch_failure_stays_terminal_when_authority_later_allows(
    monkeypatch, tmp_path,
):
    evaluate_authority = monitoring.market_scoped_automated_buy_submission_block_reason
    attempts = []

    def one_permanent_failure(state, **kwargs):
        attempts.append(kwargs["plan_item"].id)
        if len(attempts) == 1:
            return "execution_plan_item_state_changed"
        return evaluate_authority(state, **kwargs)

    monkeypatch.setattr(
        monitoring, "market_scoped_automated_buy_submission_block_reason",
        one_permanent_failure,
    )
    market = _core_live_breadth_context(up_count=650, down_count=250, observed_at=NOW)
    result, adapter, item = _evaluate_caution_watch(
        monkeypatch, tmp_path, core_managed=True, market_context=market,
        initial_market_proof=market, quantity=1,
    )

    first = adapter.first_market_proof_attempt
    assert first["result"]["items"][0]["status"] == "watch_buy_rejected"
    assert first["result"]["items"][0]["outcome"] == "rejected"
    assert len(attempts) == 1
    assert result["submitted_order_count"] == 0
    assert adapter.order_calls == []
    assert item["status"] == "watch_buy_rejected"
