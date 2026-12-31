from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from app.api.schemas.execution import MonitoringPriceRequest
from app.broker.base import BrokerAccountHolding, BrokerLiveMarketContext
from app.services import broker_orders, monitoring
from test_broker_auth import build_test_app
from test_two_track_broker_boundary import _adapter, _preserved_krx_position, _resume, _settings


@pytest.mark.parametrize("initial_status", [
    "stop_sell_monitoring", "stop_sell_triggered_pending_dispatch", "stop_sell_triggered_blocked",
])
def test_expired_balance_waits_for_new_truth_and_new_cross_without_replaying(tmp_path, initial_status, monkeypatch):
    # Keep live quote freshness on the test clock, but exercise the date guard on an open session.
    guard = broker_orders._domestic_equity_market_date_block
    monkeypatch.setattr(broker_orders, "_domestic_equity_market_date_block",
                        lambda *, now, **kwargs: guard(now=datetime(2027, 1, 4, 1, 8, tzinfo=UTC), **kwargs))
    settings = _settings(tmp_path, "stop.db").model_copy(update={"runtime_mode": "live"})
    adapter = _adapter(holdings=[BrokerAccountHolding(
        symbol="005930", quantity=5, sellable_quantity=5, average_price=Decimal(100),
    )])

    def fresh_bid(access_token, *, symbol, exchange, **kwargs):
        endpoint = "/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn"
        return BrokerLiveMarketContext(
            symbol=symbol, exchange=exchange, observed_at=datetime.now(UTC),
            freshness_source="kis_exchange_orderbook_time",
            bid=Decimal(89), ask=Decimal(90), normal_ordering_available=True,
            payload={"provider": "kis", "endpoint": endpoint, "tr_id": "FHKST01010200",
                     "field_sources": {"bid": {"endpoint": endpoint, "tr_id": "FHKST01010200", "field": "bidp1"}}},
        )

    adapter.get_live_market_context = fresh_bid
    app, engine = build_test_app(settings=settings, broker_adapter=adapter)
    _resume(app)
    with app.state.db_session_factory() as db:
        position, buy, stop = _preserved_krx_position(db, settings, "stop_sell")
        stop.status = initial_status
        stop.limit_price = None
        raw = stop.plan.raw_payload["items"][0]
        stop.plan.raw_payload = {"items": [{**raw, "limit_price": None}]}
        now = datetime.now(UTC)
        position.last_reconciled_at = now - timedelta(seconds=300, milliseconds=41)
        db.commit()

        def evaluate(bid):
            at = datetime.now(UTC)
            source = "kis_exchange_orderbook_time"
            prices = [] if bid is None else [MonitoringPriceRequest(
                symbol=stop.symbol, price=Decimal(bid), bid=Decimal(bid), observed_at=at,
                freshness_source=source, provenance={"field_sources": {"bid": {
                    "freshness_source": source, "observed_at": at.isoformat(),
                }}},
            )]
            return monitoring.run_autonomous_monitoring_cycle(
                settings=settings, db=db, adapter=adapter, prices=prices, symbols=[stop.symbol], now=at,
            ).payload

        result = evaluate(89)
        assert result["submitted_order_count"] == 0
        event = stop.risk_context["last_monitoring_event"]
        assert event["reason"] == "protective_stop_position_observation_stale"
        assert event["event"] == "protective_stop_waiting_for_reconciliation"
        assert stop.status == "stop_sell_monitoring"
        assert stop.risk_context["protective_stop_reauthorization"]["status"] == "deferred"
        assert result["protective_stop_coverage"]["status"] == "degraded"
        repeated = evaluate(88)
        warning = repeated["protective_stop_actionability"]
        assert warning["status"] == "degraded"
        assert warning["warnings"][0]["block_reason"] == "protective_stop_position_observation_stale"
        assert stop.risk_context["last_monitoring_event"] == event
        assert not adapter.order_calls
        position.last_reconciled_at = datetime.now(UTC)
        db.commit()
        evaluate(None)
        evaluate(101)
        assert stop.status == "stop_sell_monitoring"
        assert buy.plan_item.status == buy.plan_item.plan.status == "manual_review_required"
        assert not adapter.order_calls
        submitted = evaluate(89)
        assert submitted["submitted_order_count"] == 1, submitted["items"]
        assert [(call.side, call.quantity) for call in adapter.order_calls] == [("sell", 5)]
        assert stop.risk_context["protective_stop_reauthorization"]["status"] == "approved"
        assert buy.plan_item.status == buy.plan_item.plan.status == "manual_review_required"
    engine.dispose()
