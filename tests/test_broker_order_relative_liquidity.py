from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import json

import pytest
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from sqlalchemy import select

from app.api.schemas.execution import PlaceOrderRequest
from app.broker.base import (
    BrokerAccountSnapshot,
    BrokerAdapterError,
    BrokerConfig,
    BrokerErrorClassification,
    BrokerLiveMarketContext,
    BrokerOrderPlacementRequest,
    NormalizedBrokerOrderStatus,
)
from app.broker.kis import KisBrokerAdapter
from app.core.config import Settings
from app.models.runtime import BrokerOrder, BrokerOrderEvent, ExecutionFill, ExecutionPlan, ExecutionPlanItem
from app.services import broker_orders, core_quantity
from app.services.core_buy_authority import apply_core_buy_authority_observation
from app.services.position_identity import build_position_identity, execution_scope_payload
from test_broker_auth import RecordingHttpClient, StubBrokerAdapter, build_order_placement, build_test_app, build_token_grant
from test_core_buy_authority import _command as authority_command
from test_core_handoff_v4 import _refresh_material_fingerprint
from test_core_quantity import core_plan
from test_trigger_time_exec_agent import _structured_dynamic_gate_context
from test_two_track_broker_boundary import _persist_local_market_buy_reservation, _watch_item


NOW = datetime(2026, 9, 10, 1, 0, tzinfo=UTC)
PRICE = Decimal("5650")


def _place(tmp_path, monkeypatch, *, policy="order_relative_v1", quantity=24, minute_age=60, quote_age=0,
           cumulative="31339855", recent="3114390", evidence="valid", target="6200", ask=PRICE,
           pending_quantity=0, invalid_usage=False, explicit_gate=False, cost_bps=None, clock=None, before_call=None,
           drawdown=False, pullback=False):
    clock_at = lambda: clock["now"] if clock is not None else NOW
    settings = Settings(
        database_url=f"sqlite:///{tmp_path / 'relative-liquidity.db'}", runtime_mode="live",
        automation_enabled=False, domestic_order_session_routing_enabled=False,
        kis_app_key="test-live-key", kis_app_secret="test-live-secret", kis_account_number="12345678",
        kis_account_product_code="01", account_drawdown_recovery_scope_secret="relative-liquidity-test-secret-32-bytes",
        account_drawdown_gate_enabled=drawdown, watch_buy_liquidity_policy=policy,
        watch_buy_liquidity_day_fraction=Decimal("0.01"), watch_buy_liquidity_recent_fraction=Decimal("0.05"),
        watch_buy_liquidity_max_age_seconds=90,
        **({"kis_krx_round_trip_non_spread_cost_bps": cost_bps} if cost_bps is not None else {}),
    )
    minute_end = NOW - timedelta(seconds=minute_age)
    anchor = Decimal(cumulative) - Decimal(recent)
    rows = [{
        "stck_bsop_date": minute_end.strftime("%Y%m%d"),
        "stck_cntg_hour": (minute_end + timedelta(hours=9, minutes=-i)).strftime("%H%M%S"),
        "stck_prpr": "5650", "cntg_vol": "0",
        "acml_tr_pbmn": str(Decimal(cumulative) - Decimal(recent) * i / 10),
    } for i in range(11)]
    rows[-1]["acml_tr_pbmn"] = str(anchor)
    if evidence == "recent_missing":
        rows.pop()
    elif evidence == "gap":
        rows.pop(5)
    elif evidence == "other_day":
        rows[0]["stck_bsop_date"] = "20260909"
    elif evidence == "cumulative_missing":
        rows[0].pop("acml_tr_pbmn")
    http = RecordingHttpClient({}, get_response={
        "rt_cd": "0", "output1": {"acml_vol": "5500", "stck_hgpr": "6000", "stck_lwpr": "5400"},
        "output2": rows,
    })
    minute_adapter = KisBrokerAdapter(settings=settings, http_client=http)

    class Adapter(StubBrokerAdapter):
        def get_live_market_context(self, _token, **kwargs):
            return BrokerLiveMarketContext(
                symbol=kwargs["symbol"], exchange="KRX", observed_at=clock_at() - timedelta(seconds=quote_age),
                bid=ask - Decimal("5"), ask=ask, normal_ordering_available=True,
                freshness_source="kis_exchange_orderbook_time",
            )

        def get_intraday_liquidity_snapshot(self, token, **kwargs):
            self.intraday_liquidity_calls.append((kwargs["symbol"], kwargs["exchange"], kwargs["reference_at"]))
            result = minute_adapter.get_intraday_liquidity_snapshot(token, **kwargs)
            return replace(result, recent_turnover=Decimal("-1")) if evidence == "recent_invalid" else result

    adapter = Adapter(config=BrokerConfig(provider="kis", mode="live", configured=True,
                                         api_base_url="https://broker.invalid"),
                      token_grant=build_token_grant(), order_placement=build_order_placement(broker_order_id="relative-buy"))
    adapter.account_snapshot = BrokerAccountSnapshot(
        observed_at=NOW, source="test:account", holdings=[], open_orders=[],
        holdings_complete=True, open_orders_complete=True, available_cash=Decimal("10000000"),
        total_asset_value=Decimal("10000000"), previous_total_asset_value=Decimal("10000000"),
    )
    app, engine = build_test_app(settings=settings, broker_adapter=adapter)
    settings = app.state.settings
    if clock is not None:
        class ClockMeta(type):
            def __instancecheck__(cls, value):
                return isinstance(value, datetime)

        class BrokerDateTime(datetime, metaclass=ClockMeta):
            @classmethod
            def now(cls, tz=None):
                return clock_at().astimezone(tz) if tz is not None else clock_at().replace(tzinfo=None)

        monkeypatch.setattr(broker_orders, "datetime", BrokerDateTime)
    monkeypatch.setattr(broker_orders, "monotonic", lambda: 0.0)
    monkeypatch.setattr(broker_orders, "_final_buy_boundary_checked_at", lambda **_kwargs: clock_at())
    monkeypatch.setattr(core_quantity, "utc_now", clock_at)
    original = core_plan()
    original["mode"] = "live"
    original["metadata"]["account_reference"] = "KIS:12345678-01"
    entry_key = "core-plan-1:intraday_watch_buy"
    previous_entry_key = original["items"][0]["core_item_key"]
    for row in original["items"]:
        row["risk_context"]["account_reference"] = "KIS:12345678-01"
        if row["side"] == "buy":
            row.update(core_item_key=entry_key, source_plan_item_id=entry_key, intent="intraday_watch_buy",
                       trigger_price="5600", limit_price="5650")
            row["risk_context"].update(chase_limit_price="5700", trigger_direction="at_or_above")
            if pullback:
                row["trigger_price"] = "5650"
                row["risk_context"]["trigger_direction"] = "at_or_below"
            if explicit_gate:
                context = _structured_dynamic_gate_context(observed_at=NOW - timedelta(hours=12))
                gate = context["delegated_gates"][0]
                gate["expires_at"] = "2026-09-10T15:30:00+09:00"
                row["risk_context"].update(
                    delegated_gate_codes=context["delegated_gate_codes"][:1],
                    delegated_gate_confirmation_required=True, delegated_gates=[gate],
                )
            row["quantity_policy"]["target_quantity"] = 100
            row["quantity_policy"]["sizing_inputs"]["sizing_price"] = "5700"
        elif row["quantity_policy"].get("linked_entry_item_key") == previous_entry_key:
            row["quantity_policy"]["linked_entry_item_key"] = entry_key
            row["trigger_price"] = target if row["intent"] == "target_sell" else "5500"
    _refresh_material_fingerprint(original)
    client = TestClient(app)
    accepted = client.post("/v4/execution-plans", json=original)
    assert accepted.status_code == 201, accepted.json()
    assert client.post("/controls/resume", json={"actor": "ops", "source": "test", "reason": "liquidity test"}).status_code == 200
    with app.state.db_session_factory() as db:
        apply_core_buy_authority_observation(settings=settings, db=db, command=authority_command(
            action="allow", source_observed_at=NOW, evaluated_at=NOW, market_date=NOW.date(),
        ), now=NOW)
        item = db.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
        item.risk_context = {**item.risk_context, "watch_buy_trigger_cross": {
            "direction": "at_or_above", "observed_at": NOW.isoformat(),
        }}
        broker_orders.set_plan_item_status(db=db, plan_item=item, status="watch_buy_triggered",
                                          source="monitoring:intraday_target_stop_monitor", reason="test trigger")
        if pending_quantity:
            prior_item = _watch_item(
                settings=settings, item_id="previous-watch", lane="short-term-decider", source_key="previous-watch",
                price=PRICE, quantity=pending_quantity,
            )
            prior_item.source_market_date = NOW.date() - timedelta(days=1)
            db.add(ExecutionPlan(external_plan_id="previous-watch-plan", source="test", mode="live",
                                 market_date=NOW.date(), status="accepted", items=[prior_item]))
            db.flush()
            _persist_local_market_buy_reservation(
                session=db, settings=settings, item=prior_item, order_id="previous-buy", broker_order_id="previous-broker",
                idempotency_key="previous-buy", quantity=pending_quantity, unit_price=PRICE,
            )
        if invalid_usage:
            scope = execution_scope_payload(
                identity=build_position_identity(settings=settings, provider="kis", exchange="KRX"),
                venue=item.venue, asset_class="stock",
            )
            previous = BrokerOrder(
                id="previous-buy", broker_name="kis", mode="live", idempotency_key="previous-buy",
                symbol=item.symbol, side="buy", quantity=1,
                limit_price=PRICE, status="filled",
                venue=item.venue, asset_class="stock", request_metadata={"exchange": "KRX", "execution_scope": scope},
            )
            previous.fills.append(ExecutionFill(
                symbol=item.symbol, side="buy", quantity=0, price=PRICE,
                filled_at=NOW - timedelta(minutes=2),
            ))
            db.add(previous)
        db.commit()
        command = PlaceOrderRequest(
                idempotency_key="relative-order", execution_plan_item_id=item.id, provider="kis", asset_class="stock",
                symbol=item.symbol, venue=item.venue, side="buy", quantity=quantity, order_type="limit", limit_price=PRICE,
                time_in_force="day", exchange="KRX", metadata={"core_quantity_revision": 1})
        app.state.relative_liquidity_command = command.model_copy(deep=True)
        if before_call is not None:
            before_call(app=app, engine=engine, adapter=adapter, http=http, command=command)
        result = broker_orders.place_broker_order(
            settings=settings, db=db, adapter=adapter, command=command,
            request_source="monitoring:intraday_target_stop_monitor", now=clock_at(), freshness_reference_at=clock_at(),
        )
    JSONResponse(status_code=result.status_code, content=result.payload)
    return app, engine, adapter, http, result


def test_small_core_order_uses_observed_liquidity_instead_of_absolute_daily_floor(tmp_path, monkeypatch):
    app, engine, adapter, http, result = _place(tmp_path, monkeypatch)
    assert result.status_code == 201, result.payload
    assert len(adapter.order_calls) == 1
    assert len(adapter.intraday_liquidity_calls) == len(http.get_calls) == 1
    engine.dispose()
    with app.state.db_session_factory() as db:
        order = db.scalar(select(BrokerOrder).where(BrokerOrder.idempotency_key == "relative-order"))
        audit = order.request_metadata["liquidity_policy"]
        assert audit["policy_version"] == "order_relative_liquidity_v1"
        assert audit["status"] == "allowed"
        assert audit["validation_stage"] == "final_pre_submit"
        assert Decimal(audit["order_notional"]) == Decimal("135600")
        assert Decimal(audit["cumulative_turnover"]) == Decimal("31339855")
        assert Decimal(audit["recent_turnover"]) == Decimal("3114390")
        assert Decimal(audit["day_filled_notional"]) == Decimal("0")
        assert Decimal(audit["recent_filled_notional"]) == Decimal("0")
        assert Decimal(audit["pending_notional"]) == Decimal("0")
        assert Decimal(audit["max_additional_notional"]) == Decimal("155719.50")
        assert audit["window_seconds"] == 600
        assert audit["max_age_seconds"] == 90
        json.dumps(audit, allow_nan=False)
    engine.dispose()


@pytest.mark.parametrize("account_offset,quote_age,reason", [
    (0, 15, None),
    (-301, 15, "live_buy_liquidity_usage_unavailable"),
    (6, 15, "live_buy_liquidity_usage_unavailable"),
    (None, 15, "live_buy_liquidity_usage_unavailable"),
    (0, 31, "live_buy_quote_stale"),
])
def test_serialization_wait_evaluates_evidence_on_the_live_clock(
    tmp_path, monkeypatch, account_offset, quote_age, reason,
):
    clock = {"now": NOW}
    snapshots = []
    boundary_checked_at = broker_orders._final_buy_boundary_checked_at

    def wait_before_serialized_submission(**fixture):
        scope = broker_orders._serialized_order_intent_scope

        @contextmanager
        def delayed_scope(**kwargs):
            with scope(**kwargs):
                clock["now"] += timedelta(seconds=15)
                yield

        def current_account_snapshot(*_args, **_kwargs):
            if account_offset is None and snapshots:
                raise BrokerAdapterError("account snapshot unavailable")
            snapshot = replace(
                fixture["adapter"].account_snapshot,
                observed_at=clock["now"] + timedelta(seconds=account_offset or 0),
            )
            snapshots.append(snapshot)
            return snapshot

        monkeypatch.setattr(broker_orders, "_serialized_order_intent_scope", delayed_scope)
        monkeypatch.setattr(broker_orders, "_final_buy_boundary_checked_at", boundary_checked_at)
        monkeypatch.setattr(fixture["adapter"], "get_account_snapshot", current_account_snapshot)

    app, engine, adapter, http, result = _place(
        tmp_path, monkeypatch, clock=clock, quote_age=quote_age,
        before_call=wait_before_serialized_submission,
    )
    if reason is not None:
        assert result.status_code == 409, result.payload
        assert result.payload["block_reason"] == reason
        assert adapter.order_calls == []
        if reason == "live_buy_liquidity_usage_unavailable":
            with app.state.db_session_factory() as db:
                event = db.scalar(select(BrokerOrderEvent).where(BrokerOrderEvent.event_type == "submission_blocked"))
                audit = event.payload["final_evidence"]["liquidity_policy"]
                assert audit["usage_reason"] == {
                    -301: "liquidity_usage_account_snapshot_stale",
                    6: "liquidity_usage_account_snapshot_future_skew",
                    None: "liquidity_usage_account_snapshot_unavailable",
                }[account_offset]
        engine.dispose()
        return
    assert result.status_code == 201, result.payload
    assert len(adapter.order_calls) == 1
    assert adapter.order_calls[0].quantity == 24
    assert adapter.order_calls[0].limit_price == PRICE
    assert snapshots and all(snapshot.observed_at == NOW + timedelta(seconds=15) for snapshot in snapshots)
    assert len(adapter.intraday_liquidity_calls) == len(http.get_calls) == 1
    with app.state.db_session_factory() as db:
        order = db.scalar(select(BrokerOrder).where(BrokerOrder.idempotency_key == "relative-order"))
        audit = order.request_metadata["liquidity_policy"]
        assert audit["status"] == "allowed"
        assert audit["evaluated_at"] == (NOW + timedelta(seconds=15)).isoformat()
    engine.dispose()


@pytest.mark.parametrize("fail_on,code,classification,reason", [
    (2, "EGW00215", BrokerErrorClassification.TRANSIENT, "liquidity_usage_ledger_rate_limited"),
    (3, "EGW00215", BrokerErrorClassification.RATE_LIMIT, "liquidity_usage_ledger_rate_limited"),
    (2, None, BrokerErrorClassification.RATE_LIMIT, "liquidity_usage_account_snapshot_rate_limited"),
    (2, "PRIVATE_ECHO", BrokerErrorClassification.UNKNOWN, "liquidity_usage_account_snapshot_unavailable"),
])
def test_account_snapshot_error_is_distinct_from_insufficient_capacity(
    tmp_path, monkeypatch, fail_on, code, classification, reason,
):
    def fail_during_liquidity_check(**fixture):
        adapter = fixture["adapter"]
        get_snapshot = adapter.get_account_snapshot

        def snapshot(*args, **kwargs):
            if adapter.account_snapshot_calls + 1 == fail_on:
                raise BrokerAdapterError("PRIVATE_ECHO", code=code, classification=classification)
            return get_snapshot(*args, **kwargs)

        monkeypatch.setattr(adapter, "get_account_snapshot", snapshot)

    app, engine, adapter, _, result = _place(tmp_path, monkeypatch, before_call=fail_during_liquidity_check)
    assert result.status_code == 409
    assert result.payload["block_reason"] == "live_buy_liquidity_usage_unavailable"
    assert reason in result.payload["message"]
    assert adapter.order_calls == []
    with app.state.db_session_factory() as db:
        event = db.scalar(select(BrokerOrderEvent).where(BrokerOrderEvent.event_type == "submission_blocked"))
        audit = event.payload["final_evidence"]["liquidity_policy"]
        assert audit["window_status"] == "ready"
        assert audit["usage_reason"] == reason
        assert audit["pending_notional"] is None and audit["day_filled_notional"] is None
        assert "PRIVATE_ECHO" not in json.dumps(event.payload)
    engine.dispose()


def test_legacy_policy_keeps_the_existing_three_billion_floor(tmp_path, monkeypatch):
    _app, engine, adapter, http, result = _place(tmp_path, monkeypatch, policy="legacy", minute_age=0)
    assert result.status_code == 409, result.payload
    assert result.payload["block_reason"] == "live_buy_short_term_turnover_below_minimum"
    assert adapter.order_calls == []
    assert len(adapter.intraday_liquidity_calls) == len(http.get_calls) == 1
    engine.dispose()


@pytest.mark.parametrize("options,reason", [
    ({"quantity": 100}, "live_buy_order_liquidity_capacity_exceeded"),
    ({"cumulative": "10000000"}, "live_buy_order_liquidity_capacity_exceeded"),
    ({"recent": "1000000"}, "live_buy_order_liquidity_capacity_exceeded"),
    ({"recent": "0"}, "live_buy_order_liquidity_capacity_exceeded"),
    ({"evidence": "recent_missing"}, "live_buy_recent_liquidity_unavailable"),
    ({"evidence": "gap"}, "live_buy_recent_liquidity_unavailable"),
    ({"evidence": "recent_invalid"}, "live_buy_recent_liquidity_invalid"),
    ({"evidence": "other_day"}, "live_buy_cumulative_liquidity_unavailable"),
    ({"evidence": "cumulative_missing"}, "live_buy_cumulative_liquidity_unavailable"),
    ({"minute_age": 91}, "live_buy_cumulative_liquidity_unavailable"),
    ({"pending_quantity": 100}, "live_buy_order_liquidity_capacity_exceeded"),
    ({"invalid_usage": True}, "live_buy_liquidity_usage_unavailable"),
])
def test_unproven_or_insufficient_capacity_stays_blocked_with_durable_audit(tmp_path, monkeypatch, options, reason):
    app, engine, adapter, http, result = _place(tmp_path, monkeypatch, **options)
    assert result.status_code == 409, result.payload
    assert result.payload["block_reason"] == reason
    assert adapter.order_calls == []
    assert len(adapter.intraday_liquidity_calls) == len(http.get_calls) == 1
    engine.dispose()
    with app.state.db_session_factory() as db:
        order = db.scalar(select(BrokerOrder).where(BrokerOrder.idempotency_key == "relative-order"))
        event = db.scalar(select(BrokerOrderEvent).where(
            BrokerOrderEvent.broker_order_pk == order.id, BrokerOrderEvent.event_type == "submission_blocked",
        ))
        audit = event.payload["final_evidence"]["liquidity_policy"]
        assert audit["policy_version"] == "order_relative_liquidity_v1"
        assert audit["status"] in {"blocked", "unavailable"}
        assert audit["reason"] == reason.removeprefix("live_buy_")
        if options.get("evidence") in {"gap", "recent_missing"}:
            assert audit["window_status"] == "unavailable"
            assert audit["window_reason"] == (
                "minute_sequence_invalid" if options["evidence"] == "gap" else "missing_anchor"
            )
        assert order.response_metadata["final_evidence"]["liquidity_policy"] == audit
        if options.get("pending_quantity"):
            assert Decimal(audit["pending_notional"]) == Decimal("565000")
        json.dumps(event.payload, allow_nan=False)
    engine.dispose()


@pytest.mark.parametrize("minute_age,quote_age", [(90, 0), (60, 30)])
def test_minute_ninety_seconds_does_not_relax_the_thirty_second_quote_gate(tmp_path, monkeypatch, minute_age, quote_age):
    _app, engine, adapter, http, result = _place(tmp_path, monkeypatch, minute_age=minute_age, quote_age=quote_age)
    assert result.status_code == 201, result.payload
    assert len(adapter.order_calls) == 1
    assert len(adapter.intraday_liquidity_calls) == len(http.get_calls) == 1
    engine.dispose()


@pytest.mark.parametrize("options,reason", [
    ({"quote_age": 31}, "live_buy_quote_stale"),
    ({"ask": Decimal("5710")}, "live_buy_chase_limit_exceeded"),
    ({"cost_bps": Decimal("500")}, "live_buy_net_reward_risk_below_minimum"),
    ({"explicit_gate": True, "minute_age": 0}, "live_buy_delegated_gate_failed:short_term_liquidity_floor_block_delegated_to_exec_watch"),
])
def test_existing_quote_price_cost_and_explicit_gate_authority_remain_enforced(tmp_path, monkeypatch, options, reason):
    _app, engine, adapter, http, result = _place(tmp_path, monkeypatch, **options)
    assert result.status_code == 409, result.payload
    assert result.payload["block_reason"] == reason
    assert adapter.order_calls == []
    assert len(adapter.intraday_liquidity_calls) == len(http.get_calls) == 1
    engine.dispose()


def _core_watch_command(*, app, adapter, command, **_):
    command.idempotency_key = f"monitoring:watch_buy:{command.execution_plan_item_id}:core:1"
    command.metadata["monitoring_worker"] = "intraday_target_stop_monitor"
    app.state.relative_liquidity_command = command.model_copy(deep=True)
    adapter.account_snapshot = replace(adapter.account_snapshot, unrealized_pnl=Decimal("0"))


def _throttle_watch_account(*, adapter, **fixture):
    _core_watch_command(adapter=adapter, **fixture)
    adapter.account_snapshot_error = BrokerAdapterError(
        "private", code="EGW00215", classification=BrokerErrorClassification.TRANSIENT,
    )


def _fresh_watch_touch(app, adapter, clock):
    clock["now"] += timedelta(seconds=5)
    command = app.state.relative_liquidity_command
    with app.state.db_session_factory() as db:
        item = db.get(ExecutionPlanItem, command.execution_plan_item_id)
        assert item.status == "watch_buy_triggered_blocked"
        item.status = "watch_buy_triggered"
        db.commit()
        return broker_orders.place_broker_order(
            settings=app.state.settings, db=db, adapter=adapter, command=command,
            request_source="monitoring:intraday_target_stop_monitor", now=clock["now"],
            freshness_reference_at=clock["now"],
        )


@pytest.mark.parametrize(("exchange", "side", "endpoint"), [
    ("KRX", "buy", "order-cash"), ("NXT", "buy", "order-cash"),
    ("KRX", "sell", "order-cash"), ("NXT", "sell", "order-cash"), ("SOR", "sell", "order-cash"), ("NASD", "buy", "order"), ("NASD", "sell", "order"),
])
def test_new_domestic_cash_orders_skip_the_optional_hashkey(exchange, side, endpoint):
    http = RecordingHttpClient({
        "HASH": "sample-hash", "rt_cd": "0", "output": {"ODNO": "test-ack", "ORD_TMD": "100001"},
    })
    adapter = KisBrokerAdapter(settings=Settings(
        runtime_mode="live", kis_app_key="key", kis_app_secret="secret", kis_account_number="12345678",
        kis_use_hashkey=True, kis_us_preflight_buying_power_enabled=False,
    ), http_client=http)
    domestic = exchange != "NASD"
    adapter.place_order("token", BrokerOrderPlacementRequest(
        symbol="005930" if domestic else "AAPL", exchange=exchange, side=side, quantity=1,
        asset_class="stock" if domestic else "us_equity", idempotency_key="one-order",
        order_type="limit", limit_price=PRICE, time_in_force="day",
    ))
    paths = [call["url"].split("/")[-1] for call in http.calls]
    if domestic:
        assert paths == [endpoint]
        assert "hashkey" not in http.calls[0]["headers"]
        assert http.calls[0]["headers"]["tr_id"] == ("TTTC0012U" if side == "buy" else "TTTC0011U")
    else:
        assert paths == ["hashkey", endpoint]
        assert http.calls[-1]["headers"]["hashkey"] == "sample-hash"
        assert http.calls[0]["payload"] == http.calls[1]["payload"]


def test_account_read_failure_keeps_core_watch_without_reserving_or_replaying(tmp_path, monkeypatch):
    clock = {"now": NOW}
    app, engine, adapter, _, first = _place(
        tmp_path, monkeypatch, clock=clock, drawdown=True, before_call=_throttle_watch_account,
    )
    assert not adapter.order_calls
    assert first.status_code == 409 and first.payload["block_reason"] == "account_drawdown_snapshot_unavailable"
    with app.state.db_session_factory() as db:
        order = db.scalars(select(BrokerOrder)).one()
        assert order.status == "rejected" and order.last_error_retryable
        assert order.request_metadata["runtime_safety_fence"]["broker_call_started"] is False
        wire = broker_orders.serialize_broker_order(order)
        assert wire["broker_name"] == wire["venue"] == "kis" and wire["asset_class"] == "stock"
        assert wire["source_identity"]["source_plan_item_id"] == "core-plan-1:intraday_watch_buy"
        assert all(wire[key] is None for key in ("broker_order_id", "submitted_at", "last_broker_sync_at"))
        assert wire["request_metadata"]["runtime_safety_fence"]["block_reason"] == "account_drawdown_snapshot_unavailable"
        assert order.plan_item.status == "watch_buy_triggered_blocked"
        assert order.plan_item.risk_context["watch_buy_trigger_cross"]["retry_requires_quote_after"] == NOW.isoformat()
        state = core_quantity.core_quantity_state(db=db, item=order.plan_item)
        assert state["open_quantity"] == 0 and not state["submission_uncertain"]
        blocked = next(e for e in order.events if e.event_type == "submission_blocked")
        assert blocked.payload["broker_call_started"] is False
        assert "private" not in json.dumps(blocked.payload)

    adapter.account_snapshot_error = None
    new_price = PRICE - Decimal(5)
    app.state.relative_liquidity_command.limit_price = new_price
    context = adapter.get_live_market_context
    monkeypatch.setattr(adapter, "get_live_market_context", lambda *args, **kwargs: replace(
        context(*args, **kwargs), ask=new_price, bid=new_price - Decimal(5),
    ))
    recovered = _fresh_watch_touch(app, adapter, clock)
    assert recovered.status_code == 201, recovered.payload
    assert len(adapter.order_calls) == 1
    assert adapter.order_calls[0].limit_price == new_price
    with app.state.db_session_factory() as db:
        order = db.scalars(select(BrokerOrder)).one()
        assert order.status == "submitted"
    engine.dispose()


def test_final_stop_holds_the_watch_even_when_the_quote_drops_after_sizing(tmp_path, monkeypatch):
    clock = {"now": NOW}
    app, engine, adapter, _, first = _place(
        tmp_path, monkeypatch, ask=Decimal(5500), pullback=True, clock=clock, before_call=_core_watch_command,
    )
    assert first.status_code == 409 and first.payload["block_reason"] == "live_buy_stop_geometry_invalid"
    assert not adapter.order_calls
    with app.state.db_session_factory() as db:
        order = db.scalars(select(BrokerOrder)).one()
        assert order.plan_item.status == "watch_buy_triggered_blocked"
        assert order.request_metadata["runtime_safety_fence"]["broker_call_started"] is False
        assert order.plan_item.risk_context["watch_buy_trigger_cross"]["retry_requires_quote_after"] == NOW.isoformat()
    context = adapter.get_live_market_context
    monkeypatch.setattr(adapter, "get_live_market_context", lambda *args, **kwargs: replace(
        context(*args, **kwargs), ask=PRICE, bid=PRICE - Decimal(5),
    ))
    recovered = _fresh_watch_touch(app, adapter, clock)
    assert recovered.status_code == 201, recovered.payload
    assert len(adapter.order_calls) == 1
    engine.dispose()


@pytest.mark.parametrize("failure", ["cash_rejected", "cash_unknown"])
def test_cash_post_errors_are_never_replayed(tmp_path, monkeypatch, failure):
    calls = []

    def cash_error(app, adapter, command, **_):
        _core_watch_command(app=app, adapter=adapter, command=command)
        http = RecordingHttpClient({})
        sender = KisBrokerAdapter(settings=app.state.settings, http_client=http)

        def send(**kwargs):
            calls.append(kwargs["url"].split("/")[-1])
            assert "hashkey" not in kwargs["headers"]
            if failure == "cash_unknown":
                raise TimeoutError
            raise BrokerAdapterError(
                "rejected", code="EGW00318", response_payload={"rt_cd": "1", "msg_cd": "EGW00318"},
                normalized_status=NormalizedBrokerOrderStatus.REJECTED,
            )

        monkeypatch.setattr(http, "post_json", send)
        monkeypatch.setattr(adapter, "place_order", sender.place_order)

    app, engine, adapter, _, first = _place(tmp_path, monkeypatch, before_call=cash_error)
    assert calls == ["order-cash"]
    assert not first.payload.get("block_reason")
    with app.state.db_session_factory() as db:
        order = db.scalars(select(BrokerOrder)).one()
        assert order.status == ("manual_review_required" if failure == "cash_unknown" else "rejected")
        assert not order.request_metadata.get("runtime_safety_fence")
        duplicate = broker_orders.place_broker_order(
            settings=app.state.settings, db=db, adapter=adapter, command=app.state.relative_liquidity_command,
            request_source="monitoring:intraday_target_stop_monitor", now=NOW,
        )
        assert duplicate.payload.get("duplicate") is True
    assert calls == ["order-cash"]
    engine.dispose()


@pytest.mark.parametrize("failure", [
    BrokerAdapterError("ledger", code="EGW00215", classification=BrokerErrorClassification.TRANSIENT),
    BrokerAdapterError("admission unavailable", classification=BrokerErrorClassification.RATE_LIMIT),
    BrokerAdapterError("connection failed", classification=BrokerErrorClassification.NETWORK),
    BrokerAdapterError("temporary", classification=BrokerErrorClassification.TRANSIENT),
    TimeoutError(),
])
def test_core_watch_rechecks_transient_account_read_on_each_fresh_touch(tmp_path, monkeypatch, failure):
    def setup(**fixture):
        _core_watch_command(**fixture)
        fixture["adapter"].account_snapshot_error = failure

    clock = {"now": NOW}
    app, engine, adapter, _, first = _place(
        tmp_path, monkeypatch, clock=clock, drawdown=True, before_call=setup,
    )
    assert first.status_code == 409
    assert first.payload["block_reason"] == "account_drawdown_snapshot_unavailable"
    blocked = _fresh_watch_touch(app, adapter, clock)
    assert blocked.status_code == 409
    assert blocked.payload["block_reason"] == "account_drawdown_snapshot_unavailable"
    assert not blocked.payload.get("duplicate")
    assert adapter.account_snapshot_calls == 2 and not adapter.order_calls

    adapter.account_snapshot_error = None
    recovered = _fresh_watch_touch(app, adapter, clock)
    assert recovered.status_code == 201, recovered.payload
    assert len(adapter.order_calls) == 1
    with app.state.db_session_factory() as db:
        order = db.scalars(select(BrokerOrder)).one()
        assert order.idempotency_key == app.state.relative_liquidity_command.idempotency_key
        assert order.request_metadata["liquidity_policy"]["validation_stage"] == "final_pre_submit"
        assert sum(e.event_type == "submission_blocked" for e in order.events) == 2
    engine.dispose()


@pytest.mark.parametrize(("error", "reason"), [
    (BrokerAdapterError("ledger", code="EGW00215", classification=BrokerErrorClassification.TRANSIENT),
     "kis_ledger_rate_limited"),
    (BrokerAdapterError("limit", classification=BrokerErrorClassification.RATE_LIMIT),
     "kis_account_snapshot_rate_limited"),
    (BrokerAdapterError("network", classification=BrokerErrorClassification.NETWORK),
     "kis_account_snapshot_transient"),
])
def test_final_account_fence_is_before_dispatch(tmp_path, monkeypatch, error, reason):
    evaluate = broker_orders._evaluate_final_account_drawdown_boundary
    attempts = []

    def final_read(**kwargs):
        attempts.append(kwargs["command"].idempotency_key)
        if len(attempts) == 1:
            kwargs.update(snapshot=None, snapshot_error=broker_orders._kis_account_snapshot_error(error))
        return evaluate(**kwargs)

    monkeypatch.setattr(broker_orders, "_evaluate_final_account_drawdown_boundary", final_read)
    clock = {"now": NOW}
    app, engine, adapter, _, blocked = _place(
        tmp_path, monkeypatch, clock=clock, drawdown=True, before_call=_core_watch_command,
    )
    assert blocked.status_code == 409 and not adapter.order_calls
    assert blocked.payload["block_reason"] == "account_drawdown_snapshot_unavailable"
    with app.state.db_session_factory() as db:
        order = db.scalars(select(BrokerOrder)).one()
        assert reason in order.last_error_message
        assert order.request_metadata["runtime_safety_fence"]["broker_call_started"] is False
        assert order.plan_item.risk_context["watch_buy_trigger_cross"]["retry_requires_quote_after"] == NOW.isoformat()
        assert {"submit_requested", "submission_blocked"} <= {event.event_type for event in order.events}
    assert _fresh_watch_touch(app, adapter, clock).status_code == 201
    assert len(adapter.order_calls) == 1
    assert attempts == [app.state.relative_liquidity_command.idempotency_key] * 2
    engine.dispose()


@pytest.mark.parametrize("case", ["loss", "other_rejection", "broker_id", "uncertain", "dispatch", "source", "fills"])
def test_core_watch_does_not_reuse_non_throttle_or_possible_submission(tmp_path, monkeypatch, case):
    def setup(**fixture):
        _throttle_watch_account(**fixture)
        adapter = fixture["adapter"]
        if case == "loss":
            adapter.account_snapshot_error = None
            adapter.account_snapshot = replace(
                adapter.account_snapshot, total_asset_value=Decimal("8000000"),
            )
        elif case == "other_rejection":
            adapter.account_snapshot_error = BrokerAdapterError("unverified", code="EGW02007")

    clock = {"now": NOW}
    app, engine, adapter, _, first = _place(
        tmp_path, monkeypatch, clock=clock, drawdown=True, before_call=setup,
    )
    assert first.status_code == 409
    if case == "loss":
        assert first.payload["block_reason"] == "daily_total_asset_drawdown_pct"
    else:
        assert first.payload["block_reason"] == "account_drawdown_snapshot_unavailable"
    with app.state.db_session_factory() as db:
        order = db.scalars(select(BrokerOrder)).one()
        if case == "broker_id":
            order.broker_order_id = "broker-accepted"
        elif case == "source":
            order.request_metadata = {**order.request_metadata, "source": "operator"}
        elif case == "dispatch":
            metadata = order.request_metadata
            order.request_metadata = {**metadata, "runtime_safety_fence": {
                **metadata["runtime_safety_fence"], "broker_call_started": True,
            }}
        elif case == "fills":
            order.fills.append(ExecutionFill(symbol=order.symbol, side="buy", quantity=1, price=PRICE, filled_at=NOW))
        elif case == "uncertain":
            order.status = "manual_review_required"
            order.last_error_code = "submit_outcome_unknown"
        db.commit()
    adapter.account_snapshot_error = None
    adapter.account_snapshot = replace(adapter.account_snapshot, total_asset_value=Decimal("10000000"))
    repeated = _fresh_watch_touch(app, adapter, clock)
    assert repeated.status_code == 409 or repeated.payload.get("duplicate") is True
    assert not adapter.order_calls and adapter.account_snapshot_calls == 1
    engine.dispose()


def test_same_order_key_can_retry_after_observed_liquidity_recovers(tmp_path, monkeypatch):
    clock = {"now": NOW}
    app, engine, adapter, http, first = _place(tmp_path, monkeypatch, recent="0", clock=clock)
    assert first.status_code == 409, first.payload
    assert first.payload["block_reason"] == "live_buy_order_liquidity_capacity_exceeded"
    assert adapter.order_calls == []
    with app.state.db_session_factory() as db:
        first_order = db.scalar(select(BrokerOrder).where(BrokerOrder.idempotency_key == "relative-order"))
        first_order_id = first_order.id

    clock["now"] = NOW + timedelta(seconds=5)
    # Only new observed trading is added; the already-observed cumulative anchor never regresses.
    for i, row in enumerate(http.get_response["output2"]):
        row["stck_cntg_hour"] = (clock["now"] + timedelta(hours=9, seconds=-60, minutes=-i)).strftime("%H%M%S")
        row["acml_tr_pbmn"] = "34454245" if i == 0 else "31339855"
    http.get_response["output1"]["acml_vol"] = "6051"
    with app.state.db_session_factory() as db:
        retried = broker_orders.place_broker_order(
            settings=app.state.settings, db=db, adapter=adapter, command=app.state.relative_liquidity_command,
            request_source="monitoring:intraday_target_stop_monitor", now=clock["now"], freshness_reference_at=clock["now"],
        )
    assert retried.status_code == 201, retried.payload
    JSONResponse(status_code=retried.status_code, content=retried.payload)
    assert len(adapter.order_calls) == 1
    assert len(adapter.intraday_liquidity_calls) == len(http.get_calls) == 2
    engine.dispose()
    with app.state.db_session_factory() as db:
        orders = db.scalars(select(BrokerOrder).where(BrokerOrder.idempotency_key == "relative-order")).all()
        assert len(orders) == 1 and orders[0].id == first_order_id
        assert orders[0].status == "submitted"
        audit = orders[0].request_metadata["liquidity_policy"]
        assert audit["status"] == "allowed"
        assert audit["validation_stage"] == "final_pre_submit"
        assert Decimal(audit["recent_turnover"]) == Decimal("3114390")
        assert Decimal(audit["pending_notional"]) == Decimal("0")
    engine.dispose()


class SimulatedProcessLoss(BaseException):
    pass


def test_prepared_liquidity_proof_survives_process_loss_at_the_broker_boundary(tmp_path, monkeypatch):
    captured = {}

    def install_process_loss(**fixture):
        captured.update(fixture)
        captured["original_place"] = fixture["adapter"].place_order

        def crash_at_broker(_token, command):
            fixture["adapter"].order_calls.append(command)
            with fixture["app"].state.db_session_factory() as independent:
                durable = independent.scalar(select(BrokerOrder).where(BrokerOrder.idempotency_key == "relative-order"))
                captured["independent_order_id"] = durable.id
                captured["independent_status"] = durable.status
                captured["independent_policy"] = (durable.request_metadata or {}).get("liquidity_policy")
            raise SimulatedProcessLoss()

        monkeypatch.setattr(fixture["adapter"], "place_order", crash_at_broker)

    clock = {"now": NOW}
    with pytest.raises(SimulatedProcessLoss):
        _place(tmp_path, monkeypatch, clock=clock, before_call=install_process_loss)
    app, engine, adapter = captured["app"], captured["engine"], captured["adapter"]
    assert captured["independent_status"] == "submission_pending"
    prepared = captured["independent_policy"]
    assert prepared is not None
    assert prepared["validation_stage"] == "prepared_before_final_rechecks"
    assert prepared["status"] == "allowed"
    json.dumps(prepared, allow_nan=False)

    # The original Session has unwound and rolled back its uncommitted final-stage update.
    with app.state.db_session_factory() as db:
        durable = db.get(BrokerOrder, captured["independent_order_id"])
        assert durable.status == "submission_pending"
        assert durable.broker_order_id is None
        assert durable.request_metadata["liquidity_policy"] == prepared
    monkeypatch.setattr(adapter, "place_order", captured["original_place"])
    clock["now"] = NOW + timedelta(seconds=1)
    with app.state.db_session_factory() as db:
        duplicate = broker_orders.place_broker_order(
            settings=app.state.settings, db=db, adapter=adapter, command=captured["command"],
            request_source="monitoring:intraday_target_stop_monitor", now=clock["now"], freshness_reference_at=clock["now"],
        )
    assert duplicate.status_code != 201
    assert len(adapter.order_calls) == 1
    assert len(adapter.intraday_liquidity_calls) == len(captured["http"].get_calls) == 1
    with app.state.db_session_factory() as db:
        assert len(db.scalars(select(BrokerOrder).where(BrokerOrder.idempotency_key == "relative-order")).all()) == 1
    engine.dispose()
