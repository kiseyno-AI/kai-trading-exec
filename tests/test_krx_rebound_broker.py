"""Final submission checks for Core-sized KRX rebound entries."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal as D
from types import SimpleNamespace

import pytest
from app.api.schemas.execution import PlaceOrderRequest
from app.broker.base import BrokerIntradayLiquiditySnapshot, BrokerLiveMarketContext
from app.core.config import Settings
from app.models.runtime import ExecutionPlan, ExecutionPlanItem
from app.services import broker_orders, core_quantity, krx_rebound_plan

NOW = datetime(2026, 12, 17, 1, 32, 6, tzinfo=UTC)


@pytest.fixture
def rebound(monkeypatch):
    item = ExecutionPlanItem(
        id="entry", source_plan_item_id="signal-entry", symbol="199550",
        side="buy", intent="intraday_watch_buy", provider="kis", asset_class="stock",
        trigger_price=D(3760), decision_agent_name="signal-decider",
        quantity_policy={"type": "core_sized", "revision": 2},
        risk_context={"exchange": "KRX", "trigger_direction": "at_or_below",
                      "chase_limit_price": "3875", "stop_price": "3675", "target_price": "4325"},
        plan=ExecutionPlan(
            source="kai-trading-core", mode="live", market_date=NOW.date(),
            raw_payload={"items": [
                {"core_item_key": "signal-entry", "quantity_policy": {"sizing_inputs": {"sizing_price": "3875"}}},
                {"intent": "stop_sell", "trigger_price": "3675", "quantity_policy": {"linked_entry_item_key": "signal-entry"}},
                {"intent": "target_sell", "trigger_price": "4325", "quantity_policy": {"linked_entry_item_key": "signal-entry"}},
            ]},
        ),
    )
    command = PlaceOrderRequest(
        idempotency_key="monitoring:watch_buy:entry:core:2", execution_plan_item_id=item.id,
        provider="kis", asset_class="stock", symbol=item.symbol, side="buy", quantity=2,
        order_type="limit", limit_price=D(3610), time_in_force="day", exchange="KRX",
        metadata={"core_quantity_revision": 2, "krx_rebound_audit_id": "a1"},
    )
    state = {"filled_quantity": 0, "open_quantity": 0, "submission_uncertain": False, "entry_closed": False}
    band = {"floor": "3610", "cap": "3625", "target": "3760", "stop": "3575", "low": "3580", "revision": 2,
                "ask": "3610", "ready": True, "quantity": 2, "market_date": "2026-12-17", "observed_at": NOW.isoformat(), "audit_id": "a1"}

    def balance(*, db, item, exclude_order_id):
        assert exclude_order_id == "pending"
        return state

    monkeypatch.setattr(core_quantity, "core_quantity_state", balance)
    item.risk_context[krx_rebound_plan.TRACKER] = {
        key: band[key] for key in ("ready", "low", "stop", "floor", "target", "observed_at")
    }
    monkeypatch.setattr(krx_rebound_plan, "entry_band", lambda _: band or None)

    def failure(*, ask=3610, bid=3600, low=3580, when=NOW, payload=None):
        evidence = broker_orders.AutomatedKisBuyMarketEvidence(
            is_domestic=True,
            context=BrokerLiveMarketContext(
                symbol=item.symbol, exchange="KRX", observed_at=when, bid=D(bid), ask=D(ask),
                freshness_source="kis_exchange_orderbook_time",
                payload=payload or {},
            ),
            liquidity_snapshot=BrokerIntradayLiquiditySnapshot(
                symbol=item.symbol, exchange="KRX", observed_at=when, volume=D(2000000),
                turnover=D(5000000000), day_high=D(3980), day_low=D(low) if low is not None else None,
                freshness_source="kis_exchange_intraday_minute_time",
                payload={"provider": "kis", "endpoint": "/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice",
                         "tr_id": "FHKST03010200"},
            ),
        )
        return broker_orders._automated_kis_buy_market_evidence_failure(
            settings=Settings(runtime_mode="live", krx_watch_rebound_enabled=True, kis_krx_round_trip_non_spread_cost_bps=D(50)),
            command=command, plan_item=item, evidence=evidence, reference_at=when,
            db=object(), current_order=SimpleNamespace(id="pending"),
        )

    return failure, state, band, command, item


def test_rebound_final_economics_uses_audited_exit_prices_and_current_spread(rebound):
    failure, *_ = rebound
    assert failure() is None
    assert failure(bid=3580)[0] == "live_buy_net_reward_risk_below_minimum"


@pytest.mark.parametrize("change", [
    {"ask": 3605}, {"low": 3575}, {"low": 3585}, {"low": None}, {"bid": 3575},
    {"when": NOW + timedelta(seconds=31)}, {"when": NOW - timedelta(seconds=1)},
])
def test_rebound_requires_fresh_supported_pullback(rebound, change):
    failure, *_ = rebound
    assert failure(**change)[0] == "live_buy_rebound_changed"


@pytest.mark.parametrize("field", ["open_quantity", "filled_quantity", "submission_uncertain", "entry_closed"])
def test_rebound_never_adds_to_existing_exposure(rebound, field):
    failure, state, *_ = rebound
    state[field] = 1
    assert failure()[0] == "live_buy_rebound_changed"


@pytest.mark.parametrize("change", [
    {"revision": 3}, {"audit_id": "other"}, {"quantity": 1}, {"market_date": "2026-12-16"},
    {"cap": "3605"}, {"ask": "3605"}, {},
])
def test_invalidated_or_unapproved_rebound_is_fenced(rebound, change):
    failure, _, band, *_ = rebound
    if change:
        band.update(change)
    else:
        band.clear()
    assert failure()[0] == "live_buy_rebound_changed"


def test_only_monitor_may_submit_rebound_from_latest_audit(rebound):
    _, _, _, command, item = rebound
    assert broker_orders._persisted_monitoring_buy_reprice_authority_matches(
        plan_item=item, command=command, request_source=broker_orders.AUTOMATED_MONITORING_SOURCE,
    )
    for source in ("post:/orders", "rejected-order-retry:automated"):
        assert "rebound" in broker_orders._validate_plan_item(
            plan_item=item, command=command, request_source=source,
        )
    del command.metadata["krx_rebound_audit_id"]
    assert "rebound" in broker_orders._validate_plan_item(
        plan_item=item, command=command, request_source=broker_orders.AUTOMATED_MONITORING_SOURCE,
    )


def test_new_rebound_observation_invalidates_an_old_command_even_if_prior_exit_pair_remains(rebound):
    failure, _, _, _, item = rebound
    item.risk_context[krx_rebound_plan.TRACKER]["ready"] = False
    assert failure()[0] == "live_buy_rebound_changed"



@pytest.mark.parametrize("signal", [False, True])
def test_restart_binds_real_monitoring_command_to_current_persisted_audit(monkeypatch, signal):
    from app.services import monitoring
    from fastapi.testclient import TestClient
    from sqlalchemy import select
    from test_core_handoff_v4 import _build_test_app
    from test_krx_rebound_plan import NOW as START
    from test_krx_rebound_plan import observe, rebound_plan, signal_plan, signal_quote

    now = START + timedelta(seconds=10 if signal else 45)
    approved_ask = D(3740 if signal else 3610)
    monkeypatch.setattr(core_quantity, "utc_now", lambda: now)
    app, engine = _build_test_app()
    with TestClient(app) as client:
        assert client.post("/v4/execution-plans", json=signal_plan() if signal else rebound_plan()).status_code == 201
        query = select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy")
        with app.state.db_session_factory() as db:
            entry = db.scalar(query)
            if signal:
                settings = Settings(krx_watch_rebound_enabled=True, runtime_mode="mock")
                for second, ask in ((1, 3760), (5, 3730), (10, 3740)):
                    price = signal_quote(second, ask)
                    krx_rebound_plan.review_rebound(
                        db=db, item=entry, price=price, now=price.observed_at, settings=settings,
                    )
                    db.commit()
            else:
                for second, ask in ((0, 3605), (10, 3640), (30, 3660), (45, 3610)):
                    observe(db, entry, second, ask)
            db.commit()
        with app.state.db_session_factory() as db:
            entry = db.scalar(query)
            metadata = monitoring._monitoring_order_metadata(
                item=entry, observed_price=approved_ask, trigger_reason=None,
                trigger_metadata=None, triggered_at=now, deterministic_sell_quantity_cap=None,
            )
            assert metadata["krx_rebound_audit_id"] == krx_rebound_plan.entry_band(entry)["audit_id"]
            command = PlaceOrderRequest(
                idempotency_key=f"monitoring:watch_buy:{entry.id}:core:1",
                execution_plan_item_id=entry.id, symbol=entry.symbol, side="buy", quantity=1,
                order_type="limit", limit_price=approved_ask, exchange="KRX", venue=entry.venue,
                time_in_force=entry.time_in_force, metadata=metadata,
            )
            assert broker_orders._validate_plan_item(
                plan_item=entry, command=command, request_source=broker_orders.AUTOMATED_MONITORING_SOURCE,
            ) is None
    engine.dispose()


def _book_payload(*, received=NOW, size="2", bid_size="1"):
    return {
        "output": {"askp_rsqn1": size, "bidp_rsqn1": bid_size, "total_askp_rsqn": "99999"},
        "response_metadata": {"received_at": received.isoformat()},
    }


def test_monitoring_retains_actual_top_sizes_and_receipt_for_rebound():
    from app.broker.base import BrokerCurrentPrice
    from app.services.monitoring_price_source import monitoring_price_from_broker_quote

    def book(size):
        quote = BrokerCurrentPrice("199550", "KRX", D(3700), NOW, {})
        context = BrokerLiveMarketContext(
            symbol=quote.symbol, exchange="KRX", observed_at=NOW, ask=D(3705), bid=D(3700),
            freshness_source="kis_exchange_orderbook_time", orderbook_depth=D(99999),
            payload=_book_payload(received=NOW + timedelta(milliseconds=30), size=size),
        )
        price = monitoring_price_from_broker_quote(
            settings=Settings(runtime_mode="live"), quote=quote, context=context,
            context_failure=None, side="buy", purpose="intraday_watch_buy",
        )
        return price.provenance["orderbook"]

    current = book("2")
    assert (current["ask_size"], current["bid_size"]) == (2, 1)
    assert current["observed_at"] == NOW.isoformat()
    assert current["received_at"] == (NOW + timedelta(milliseconds=30)).isoformat()
    for bad in (None, 0, "1.5", "-1", True, "NaN"):
        assert "ask_size" not in book(bad)


@pytest.fixture
def signal_rebound(rebound):
    failure, _, band, command, item = rebound
    item.quantity_policy["sizing_inputs"] = {"signal_rebound": {"model": "signal_rebound_v1", "reason": "score"}}
    command.limit_price = D(3750)
    band.update(
        model="signal_rebound_v1", floor="3745", cap="3750", target="4325", stop="3560",
        original_stop="3675", low="3740", ask="3750", received_at=NOW.isoformat(),
    )
    item.risk_context[krx_rebound_plan.TRACKER] = dict(band)

    def check(**kwargs):
        market = {"ask": 3750, "bid": 3745, "low": None, "payload": _book_payload()}
        return failure(**{**market, **kwargs})

    return check, item, command


def test_signal_rebound_uses_observed_book_and_keeps_its_original_target(signal_rebound):
    check, *_ = signal_rebound
    assert check() is None
    assert check(low=3500) is None
    assert check(bid=3680)[0] == "live_buy_net_reward_risk_below_minimum"


@pytest.mark.parametrize("change", [
    {"bid": 3675}, {"bid": 3750}, {"ask": 3740, "bid": 3735}, {"ask": 3755},
    {"payload": {}}, {"payload": _book_payload(size="1")}, {"payload": _book_payload(bid_size=0)},
    {"payload": _book_payload(received=NOW + timedelta(seconds=1))},
    {"payload": _book_payload(received=NOW - timedelta(seconds=1))},
    {"when": NOW + timedelta(seconds=4), "payload": _book_payload(received=NOW + timedelta(seconds=4))},
])
def test_signal_rebound_requires_new_valid_book_and_actual_size(signal_rebound, change):
    check, *_ = signal_rebound
    assert check(**change)[0] == "live_buy_rebound_changed"


def test_signal_rebound_is_bound_to_lane_and_policy(signal_rebound):
    check, item, _ = signal_rebound
    item.decision_agent_name = "short-term-decider"
    assert check()[0] == "live_buy_rebound_changed"
    item.decision_agent_name = "signal-decider"
    item.quantity_policy.pop("sizing_inputs")
    assert check()[0] == "live_buy_rebound_changed"


def test_signal_rebound_policy_cannot_submit_before_first_touch(signal_rebound):
    check, item, command = signal_rebound
    item.risk_context.pop(krx_rebound_plan.TRACKER)
    del command.metadata["krx_rebound_audit_id"]
    assert "rebound" in broker_orders._validate_plan_item(
        plan_item=item, command=command, request_source=broker_orders.AUTOMATED_MONITORING_SOURCE,
    )
    assert check()[0] == "live_buy_rebound_changed"


def test_live_signal_rechecks_positive_net_after_changing_the_stop_and_book(signal_rebound):
    check, item, _ = signal_rebound
    rule = item.quantity_policy["sizing_inputs"]["signal_rebound"]
    rule.update(reason="positive_net", edge={
        "trigger": 3760, "stop": 3675, "target": 4325, "cost_bps": 51,
        "target_weight": 0.2, "loss_units": 0.45, "gain_pct": 0.1, "net_pct": 1.5673829521276605,
    })
    assert check() is None
    assert check(bid=3715)[0] == "live_buy_rebound_changed"
    rule["edge"]["net_pct"] = 5
    assert check()[0] == "live_buy_rebound_changed"
