from dataclasses import replace
from datetime import timedelta

import pytest
from app.broker.base import BrokerAdapterError
from app.models.runtime import BrokerOrderEvent
from app.services import broker_orders
from sqlalchemy import select
from test_broker_order_relative_liquidity import NOW, _place


def test_final_quote_survives_restart_without_an_extra_request(tmp_path, monkeypatch):
    calls = []
    clock = {"now": NOW}
    received = NOW + timedelta(seconds=1)
    submit = NOW + timedelta(seconds=2)

    def prepare(*, adapter, **_):
        original = adapter.get_live_market_context

        def quote(*args, **kwargs):
            calls.append(kwargs["symbol"])
            context = original(*args, **kwargs)
            clock["now"] = submit
            return replace(context, payload={
                "response_metadata": {"received_at": received.isoformat()},
                "output": {
                    "bidp_rsqn1": "310", "askp_rsqn1": "410",
                    "total_bidp_rsqn": "20000", "total_askp_rsqn": "92000",
                    "sensitive": "never persist raw payloads",
                },
            })

        adapter.get_live_market_context = quote

    app, engine, adapter, _, result = _place(
        tmp_path, monkeypatch, quote_age=1, clock=clock, before_call=prepare,
    )
    assert result.status_code == 201, result.payload
    assert len(adapter.order_calls) == 1
    assert calls == [adapter.order_calls[0].symbol]
    engine.dispose()
    with app.state.db_session_factory() as db:
        event = db.scalar(select(BrokerOrderEvent).where(
            BrokerOrderEvent.event_type == "submit_acknowledged",
        ))
        quote = dict(event.payload["execution_quote_evidence"])
        policy = quote.pop("liquidity_policy")
        assert policy == {
            key: event.broker_order.request_metadata["liquidity_policy"][key]
            for key in ("validation_stage", "policy_version", "status", "window_status",
                        "order_notional", "recent_turnover", "cumulative_turnover",
                        "window_start_at", "window_end_at", "window_seconds",
                        "max_age_seconds", "evaluated_at")
        }
        assert policy["validation_stage"] == "final_pre_submit"
        assert "liquidity_policy" not in event.request_payload
        assert quote == {
            "version": 1, "venue": "kis", "exchange": "KRX", "session": "krx_regular",
            "symbol": adapter.order_calls[0].symbol, "side": "buy",
            "order_type": "limit", "time_in_force": "ioc",
            "decision_at": NOW.isoformat(), "submit_at": submit.isoformat(),
            "orderbook_at": (NOW - timedelta(seconds=1)).isoformat(),
            "received_at": received.isoformat(), "source": "kis_exchange_orderbook_time",
            "bid": "5645", "ask": "5650", "bid_size": "310", "ask_size": "410",
        }
        assert "execution_quote_evidence" not in event.request_payload
    engine.dispose()


@pytest.mark.parametrize("outcome", [
    "submit_failed", "submit_outcome_unknown", "submit_acknowledged_degraded",
])
def test_final_quote_is_bound_to_the_attempt_even_without_a_normal_ack(
    tmp_path, monkeypatch, outcome,
):
    def prepare(*, adapter, **_):
        if outcome == "submit_failed":
            adapter.order_error = BrokerAdapterError("rejected", response_payload={"rt_cd": "1"})
        elif outcome == "submit_outcome_unknown":
            adapter.order_error = TimeoutError()
        else:
            def bookkeeping_failure(**_kwargs):
                raise RuntimeError("test failure after acknowledgement")

            monkeypatch.setattr(broker_orders, "_record_upbit_paper_simulated_fill", bookkeeping_failure)

    app, engine, adapter, _, result = _place(tmp_path, monkeypatch, before_call=prepare)
    assert len(adapter.order_calls) == 1
    with app.state.db_session_factory() as db:
        event = db.scalar(select(BrokerOrderEvent).where(BrokerOrderEvent.event_type == outcome))
        assert event.broker_order_pk == result.payload["order"]["broker_order_pk"]
        quote = event.payload["execution_quote_evidence"]
        assert quote["ask"] == "5650"
        assert quote["received_at"] is None
        assert quote["bid_size"] is None and quote["ask_size"] is None
    engine.dispose()


def test_audit_failure_cannot_change_submission(tmp_path, monkeypatch):
    def unavailable(**_kwargs):
        raise ValueError("optional quote unavailable")

    monkeypatch.setattr(broker_orders, "_execution_quote_event_fields", unavailable)
    app, engine, adapter, _, result = _place(tmp_path, monkeypatch)
    assert result.status_code == 201, result.payload
    assert len(adapter.order_calls) == 1
    with app.state.db_session_factory() as db:
        ack = db.scalar(select(BrokerOrderEvent).where(
            BrokerOrderEvent.event_type == "submit_acknowledged",
        ))
        assert ack.payload["execution_quote_evidence"] is None
    engine.dispose()
