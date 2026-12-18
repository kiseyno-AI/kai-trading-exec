from datetime import timedelta

import pytest
from sqlalchemy import select

from app.models.runtime import BrokerOrder
from app.services import broker_orders, monitoring
from test_broker_order_relative_liquidity import NOW, _core_watch_command, _fresh_watch_touch, _place
from test_monitoring_order_relative_liquidity import _monitor
from test_trigger_time_market_integrity import _core_live_breadth_context


@pytest.mark.parametrize(("reason", "uncertain"), [
    ("market_regime_final_evidence_unavailable", False),
    ("core_buy_authority_superseded", False),
    ("final_broker_snapshot_unavailable", False),
    ("market_regime_final_evidence_unavailable", True),
])
def test_failed_final_read_requires_proven_no_dispatch_and_a_fresh_ask(monkeypatch, tmp_path, reason, uncertain):
    clock = {"now": NOW}
    evaluate = broker_orders._evaluate_final_market_regime_boundary

    def missing_until_recovery(**kwargs):
        if clock["now"] == NOW or (not uncertain and clock["now"] == NOW + timedelta(seconds=5)):
            return reason, "evidence unavailable", {}
        return evaluate(**kwargs)

    monkeypatch.setattr(broker_orders, "_evaluate_final_market_regime_boundary", missing_until_recovery)
    app, engine, adapter, _, result = _place(
        tmp_path, monkeypatch, clock=clock, before_call=_core_watch_command,
    )
    try:
        assert result.status_code == 409 and not adapter.order_calls
        assert result.payload["block_reason"] == reason
        with app.state.db_session_factory() as db:
            order = db.scalars(select(BrokerOrder)).one()
            assert order.request_metadata["runtime_safety_fence"]["broker_call_started"] is False
            assert order.plan_item.status == "watch_buy_triggered_blocked"
            cross = order.plan_item.risk_context["watch_buy_trigger_cross"]
            assert cross["retry_requires_quote_after"] == NOW.isoformat()
            assert cross["retry_after_at"] == (NOW + timedelta(seconds=5)).isoformat()
            if uncertain:
                metadata = order.request_metadata
                order.request_metadata = {**metadata, "runtime_safety_fence": {
                    **metadata["runtime_safety_fence"], "broker_call_started": True,
                }}
                db.commit()
        if uncertain:
            repeated = _fresh_watch_touch(app, adapter, clock)
            assert repeated.status_code == 409 or repeated.payload.get("duplicate") is True
            assert not adapter.order_calls
            return
        repeated = _fresh_watch_touch(app, adapter, clock)
        assert repeated.status_code == 409 and repeated.payload["block_reason"] == reason
        assert not repeated.payload["duplicate"] and not adapter.order_calls
        assert _fresh_watch_touch(app, adapter, clock).status_code == 201
        assert len(adapter.order_calls) == 1
        with app.state.db_session_factory() as db:
            order = db.scalars(select(BrokerOrder)).one()
            assert order.idempotency_key == app.state.relative_liquidity_command.idempotency_key
            assert sum(event.event_type == "submission_blocked" for event in order.events) == 2
    finally:
        engine.dispose()


@pytest.mark.parametrize("read", ["_load_watch_buy_account_snapshot", "_load_watch_buy_cash_reservation"])
def test_account_failure_waits_for_new_in_range_ask_after_cooldown(monkeypatch, tmp_path, read):
    load = getattr(monitoring, read)
    attempts = []

    def unavailable_once(**kwargs):
        attempts.append(1)
        return "temporary read error" if len(attempts) == 1 else load(**kwargs)

    monkeypatch.setattr(monitoring, read, unavailable_once)
    crosses = []
    results, final_calls, _ = _monitor(
        monkeypatch, tmp_path, crosses=crosses, risk_overrides={"chase_limit_price": "102"},
        price_cycles=[{
            "seconds": seconds, "ask": ask,
            "market_context": _core_live_breadth_context(
                up_count=650, down_count=250, observed_at=NOW + timedelta(seconds=seconds),
            ),
        } for seconds, ask in [(0, "100"), (4, "100"), (5, "101"), (6, "100")]],
    )
    assert results[0]["items"][0]["block_reason"] == "account_snapshot_unavailable"
    assert results[1]["items"][0]["block_reason"] == "retry_cooldown"
    assert results[2]["items"][0]["outcome"] == "waiting"
    assert all(cross["retry_requires_quote_after"] == NOW.isoformat() for cross in crosses[:3])
    assert "retry_requires_quote_after" not in crosses[3]
    assert len(final_calls) == 1 and len(attempts) == 2


def test_final_read_cooldown_survives_restored_watch_without_a_monitoring_event(monkeypatch, tmp_path):
    results, final_calls, _ = _monitor(
        monkeypatch, tmp_path,
        risk_overrides={"watch_buy_trigger_cross": {
            "direction": "at_or_below", "observed_at": NOW.isoformat(),
            "retry_requires_quote_after": NOW.isoformat(),
            "retry_after_at": (NOW + timedelta(seconds=5)).isoformat(),
        }},
        cycles=[(1, "50000000"), (5, "50000000")],
    )
    assert results[0]["items"][0]["block_reason"] == "retry_cooldown"
    assert results[1]["items"][0]["block_reason"] == "live_buy_recent_liquidity_unavailable"
    assert len(final_calls) == 1


def test_account_outage_with_continuous_qualifying_asks_respects_each_cooldown(monkeypatch, tmp_path):
    reads = []
    load = monitoring._load_watch_buy_account_snapshot

    def flaky(**kwargs):
        reads.append(1)
        return "temporary read error" if len(reads) <= 2 else load(**kwargs)

    monkeypatch.setattr(monitoring, "_load_watch_buy_account_snapshot", flaky)
    results, placed, _ = _monitor(
        monkeypatch, tmp_path, risk_overrides={"chase_limit_price": "102"},
        price_cycles=[{
            "seconds": seconds, "ask": "100",
            "market_context": _core_live_breadth_context(
                up_count=650, down_count=250, observed_at=NOW + timedelta(seconds=seconds),
            ),
        } for seconds in range(11)],
    )
    for second in range(10):
        expected = "account_snapshot_unavailable" if second in (0, 5) else "retry_cooldown"
        assert results[second]["items"][0]["block_reason"] == expected
    assert len(reads) == 3 and len(placed) == 1
