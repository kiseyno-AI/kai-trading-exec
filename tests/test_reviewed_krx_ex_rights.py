from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import select

from app.models.runtime import BrokerOrderEvent, ExecutionFill, ExecutionPlanItemAudit
from app.services import broker_orders as broker, monitoring
from test_two_track_broker_boundary import _family_item, _seed_monitoring_retry_source
from test_unsent_protective_stop import incident, stale_stop  # noqa: F401
from app.services.unsent_protective_stop import restore_stale_protective_stop

pytestmark = pytest.mark.parametrize("incident", ["live"], indirect=True)
NOW = datetime(2026, 12, 30, 4, 24, tzinfo=UTC)
ISSUER = "448900"


@pytest.fixture
def case(stale_stop):
    args, old, stop, pos = stale_stop
    db, cfg = args["db"], args["settings"]
    restore_stale_protective_stop(**args, apply=True)
    fill = db.scalar(select(ExecutionFill))
    buy, plan = fill.broker_order, stop.plan
    opened = datetime(2026, 12, 17, 2, tzinfo=UTC)
    previous = datetime(2026, 12, 21, 1, 1, tzinfo=UTC)
    failed_at = datetime(2026, 12, 30, 4, 15, tzinfo=UTC)
    plan.market_date = opened.date()
    buy.symbol = fill.symbol = pos.symbol = old.symbol = ISSUER
    buy.quantity = fill.quantity = pos.quantity = old.quantity = 1
    buy.submitted_at, buy.last_broker_sync_at = opened - timedelta(seconds=1), opened
    buy.limit_price = fill.price = fill.quote_notional = pos.average_price = Decimal(90000)
    fill.filled_at = opened
    fill.payload = {**fill.payload, "symbol": ISSUER, "quantity": 1, "cumulative_quantity": 1,
                    "cumulative_quote_notional": "90000", "cumulative_average_fill_price": "90000"}
    buy.raw_broker_payload = {"order": {**buy.raw_broker_payload["order"], "pdno": ISSUER,
                                      "ord_dt": "20261217", "ord_qty": "1", "tot_ccld_qty": "1",
                                      "tot_ccld_amt": "90000"}}
    for event in buy.events:
        event.observed_at = buy.submitted_at
        event.request_payload = {**event.request_payload, "symbol": ISSUER, "quantity": 1, "limit_price": "90000"}
    for audit in db.scalars(select(ExecutionPlanItemAudit)):
        audit.occurred_at = failed_at - timedelta(minutes=1) if audit.execution_plan_item_id == stop.id else previous
    old.created_at = previous - timedelta(seconds=10)
    old.last_broker_sync_at = previous
    for i, event in enumerate(sorted(old.events, key=lambda e: e.observed_at)):
        event.observed_at = previous + timedelta(seconds=i-2)
        if i < 2:
            event.request_payload = {**event.request_payload, "symbol": ISSUER, "quantity": 1}
    target = _family_item(settings=cfg, item_id="target", index=3, side="sell",
                          intent="target_sell", lane="signal-decider", family="entry")
    target.plan, target.status = plan, "target_sell_monitoring"
    target.limit_price = None
    target.decision_snapshot_id, target.decision_run_id = stop.decision_snapshot_id, stop.decision_run_id
    target.risk_context = stop.risk_context.copy()
    db.add(target)
    buy.plan_item.symbol = ISSUER
    for item in (old.plan_item, stop, target):
        item.symbol = ISSUER
        item.trigger_price = Decimal(106200 if item == target else 86400)
        item.quantity_policy = {**item.quantity_policy, "quantity": 1}
        item.risk_context = {**item.risk_context, "entry_context": {
            **item.risk_context["entry_context"], "entry_market_date": "2026-12-17",
            "entry_quantity": 1, "entry_price": "90000",
        }}
    raw = plan.raw_payload["items"][0]
    plan.raw_payload = {"items": [{**raw, "symbol": ISSUER, "trigger_price": str(item.trigger_price),
                                   "intent": item.intent} for item in (stop, target)]}
    stop.status = "broker_order_retry_pending"
    order = _seed_monitoring_retry_source(settings=cfg, session=db, item=stop, order_id="current",
                                            error_code=old.last_error_code)
    order.quantity, order.mode = 1, "live"
    order.created_at = failed_at - timedelta(seconds=11)
    order.idempotency_key = f"monitoring:stop_sell:{stop.id}"
    order.request_metadata, order.response_metadata = old.request_metadata.copy(), old.response_metadata.copy()
    order.last_error_classification, order.raw_broker_payload = "transient", old.raw_broker_payload.copy()
    order.last_broker_sync_at = failed_at
    for i, prior in enumerate(sorted(old.events, key=lambda e: e.observed_at)[:3]):
        event = BrokerOrderEvent(
            id=f"attempt-{i}", broker_order_pk=order.id, observed_at=failed_at - timedelta(seconds=2-i),
            event_type=prior.event_type, event_source=prior.event_source, normalized_status=prior.normalized_status,
            error_classification=prior.error_classification, retryable=prior.retryable,
            broker_status=prior.broker_status, response_payload=prior.response_payload, payload=prior.payload,
        )
        if i < 2:
            event.request_payload = {**prior.request_payload, "execution_plan_item_id": stop.id,
                                     "idempotency_key": order.idempotency_key, "order_type": "market"}
        if i == 1:
            event.payload = {"provider": "kis", "symbol": ISSUER, "exchange": "KRX",
                             "freshness_source": "kis_exchange_orderbook_time",
                             "observed_at": (failed_at - timedelta(seconds=2)).isoformat(), "executable_bid": "32000"}
        db.add(event)
    stop.risk_context = {**stop.risk_context, "protective_stop_reauthorization": {
        **stop.risk_context["protective_stop_reauthorization"], "status": "approved", "reason": None,
        "position": {"position_id": pos.id, "quantity": 1}, "request": {"quantity": 1},
    }, "monitoring_order_authority": {"command": {"idempotency_key": order.idempotency_key}}}
    pos.last_reconciled_at = NOW - timedelta(seconds=5)
    pos.raw_payload = {**pos.raw_payload, "balance": {"rt_cd": "0", "output1": [
        {"pdno": ISSUER, "hldg_qty": "1", "ord_psbl_qty": "1", "pchs_amt": "90000",
         "pchs_avg_pric": "90000", "prpr": "32000", "bfdy_cprs_icdc": "2000"},
    ]}}
    db.commit()
    return dict(settings=cfg, db=db, order_id=order.id, item_id=stop.id, target_item_id=target.id,
                failure_event_id="attempt-2", symbol=ISSUER, expected_stop=Decimal(86400), expected_target=Decimal(106200)), order, target, pos, fill


def test_one_proven_retirement_and_two_converted_monitors_only(case, monkeypatch):
    from app.services import reviewed_krx_ex_rights as rights
    args, order, target, pos, fill = case
    db, stop = args["db"], order.plan_item
    monkeypatch.setattr(rights, "_now", lambda: NOW)
    raw = stop.plan.raw_payload.copy()
    assert not rights.recover_unsent_krx_stop(**args, convert=True)["applied"]
    assert not (db.new or db.dirty or db.deleted)
    assert rights.recover_unsent_krx_stop(**args, convert=True, apply=True)["applied"]
    assert order.status == "failed" and order.last_error_retryable is False
    assert stop.status == target.status == "superseded"
    assert pos.quantity == 1 and fill.broker_order.plan_item.status == "manual_review_required"
    assert stop.plan.raw_payload == raw
    replacements = [i for i in stop.plan.items if i.status.endswith("_monitoring")]
    assert sorted((i.intent, i.trigger_price) for i in replacements) == [("stop_sell", 28800), ("target_sell", 35400)]
    for current in replacements:
        assert current.quantity_policy["quantity"] == 1 and current.source_plan_item_id
        assert not {"monitoring_order_authority", "profit_protection", "protective_stop_reauthorization"} & current.risk_context.keys()
        assert broker._preserved_krx_price_exit(fill.broker_order.plan_item, current, fill)
        assert not rights.fresh_after_conversion(current, NOW)
        assert rights.fresh_after_conversion(current, NOW + timedelta(seconds=1))
    with pytest.raises(ValueError):
        rights.recover_unsent_krx_stop(**args, convert=True, apply=True)
    db.rollback()
    assert order.status == "retry_pending"


def test_retirement_without_conversion_never_rearms_original_prices(case, monkeypatch):
    from app.services import reviewed_krx_ex_rights as rights
    args, order, target, _, _ = case
    monkeypatch.setattr(rights, "_now", lambda: NOW)
    result = rights.recover_unsent_krx_stop(**args, apply=True)
    assert result == {"eligible": True, "applied": True, "converted": False}
    assert order.status == "failed"
    assert order.plan_item.status == target.status == "manual_review_required"
    assert not any(i.status.endswith("_monitoring") for i in target.plan.items)


@pytest.mark.parametrize("fault", [
    "stale", "before_error", "future", "incomplete", "reserved", "units", "changed_cost", "basis",
    "wrong_symbol", "wrong_failure", "other_target", "price", "different_qty", "extra_order",
    "fill", "submitted", "prior", "unfenced", "other_stop", "broker_call", "changed_payload", "wrong_day",
])
def test_unproven_history_or_price_basis_cannot_change_permission(case, monkeypatch, fault):
    from app.services import reviewed_krx_ex_rights as rights
    args, order, target, pos, fill = case
    db = args["db"]
    monkeypatch.setattr(rights, "_now", lambda: NOW + (timedelta(days=1) if fault == "wrong_day" else timedelta()))
    if fault in {"stale", "before_error", "future"}:
        pos.last_reconciled_at = NOW + timedelta(seconds={"stale": -301, "before_error": -600, "future": 10}[fault])
    elif fault == "incomplete":
        pos.raw_payload = {**pos.raw_payload, "holdings_coverage": "incomplete"}
    elif fault in {"reserved", "units", "changed_cost", "basis"}:
        field = {"reserved": "ord_psbl_qty", "units": "hldg_qty", "changed_cost": "pchs_amt", "basis": "prpr"}[fault]
        row = {**pos.raw_payload["balance"]["output1"][0], field: "3"}
        pos.raw_payload = {**pos.raw_payload, "balance": {"rt_cd": "0", "output1": [row]}}
    elif fault == "wrong_symbol":
        args["symbol"] = "005930"
    elif fault == "wrong_failure":
        args["failure_event_id"] = "other"
    elif fault == "other_target":
        args["target_item_id"] = order.execution_plan_item_id
    elif fault == "price":
        target.trigger_price += 1
    elif fault == "different_qty":
        pos.quantity = 3
    elif fault == "extra_order":
        duplicate = _seed_monitoring_retry_source(
            settings=args["settings"], session=db, item=target, order_id="another",
        )
        duplicate.mode = "live"
    elif fault == "fill":
        db.add(ExecutionFill(broker_order_pk=order.id, symbol=ISSUER, side="sell", quantity=1,
                             price=32000, filled_at=NOW))
    elif fault == "submitted":
        order.broker_order_id = "unexpected"
    elif fault == "prior":
        prior = db.scalar(select(BrokerOrderEvent).where(BrokerOrderEvent.event_type == "unsent_protective_stop_retired"))
        prior.payload = {**prior.payload, "broker_call_started": True}
    elif fault == "unfenced":
        fill.broker_order.plan_item.status = "filled"
    elif fault == "other_stop":
        order.plan_item.status = "stop_sell_monitoring"
    elif fault == "broker_call":
        failed = db.get(BrokerOrderEvent, "attempt-2")
        failed.payload = {**failed.payload, "broker_call_started": True}
    elif fault == "changed_payload":
        target.plan.raw_payload = {"items": []}
    db.commit()
    with pytest.raises(ValueError):
        rights.recover_unsent_krx_stop(**args, convert=True, apply=True)
    assert not (db.new or db.dirty or db.deleted)
    assert order.status == "retry_pending" and target.status == "target_sell_monitoring"


@pytest.mark.parametrize("fault", ["no_record", "price", "wrong_event", "original", "quantity"])
def test_marker_alone_never_authorizes_adjusted_price(case, monkeypatch, fault):
    from app.services import reviewed_krx_ex_rights as rights
    args, order, target, _, fill = case
    db = args["db"]
    monkeypatch.setattr(rights, "_now", lambda: NOW)
    rights.recover_unsent_krx_stop(**args, convert=True, apply=True)
    stop = next(i for i in target.plan.items if i.status == "stop_sell_monitoring")
    if fault == "price":
        stop.trigger_price += 1
    elif fault == "original":
        order.plan_item.status = "stop_sell_monitoring"
    elif fault == "quantity":
        stop.quantity_policy = {"kind": "shares", "quantity": 3}
    else:
        audit = db.scalar(select(ExecutionPlanItemAudit).where(ExecutionPlanItemAudit.execution_plan_item_id == stop.id))
        if fault == "no_record":
            db.delete(audit)
        else:
            audit.payload = {**audit.payload, "issue": {}}
    db.flush()
    assert not broker._preserved_krx_price_exit(fill.broker_order.plan_item, stop, fill)


@pytest.mark.parametrize("bid", [28800, 35400])
def test_monitor_requires_new_trusted_quote_after_replacement(case, monkeypatch, bid):
    from app.api.schemas.execution import MonitoringPriceRequest
    from app.services import reviewed_krx_ex_rights as rights
    from app.broker.base import BrokerAccountHolding, BrokerLiveMarketContext
    from app.services.runtime_controls import ControlCommand, resume_runtime
    from test_two_track_broker_boundary import _adapter

    args, _, _, _, _ = case
    db, settings = args["db"], args["settings"]
    monkeypatch.setattr(rights, "_now", lambda: NOW)
    rights.recover_unsent_krx_stop(**args, apply=True, convert=True)
    db.commit()
    resume_runtime(settings=settings, db=db, command=ControlCommand(actor="test", source="test"))
    adapter = _adapter(holdings=[BrokerAccountHolding(
        symbol=ISSUER, quantity=1, sellable_quantity=1, average_price=Decimal(90000),
    )])
    from dataclasses import replace

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return (NOW + timedelta(seconds=3)).astimezone(tz)

    monkeypatch.setattr(broker, "datetime", Clock)
    monkeypatch.setattr(monitoring, "datetime", Clock)
    adapter.account_snapshot = replace(adapter.account_snapshot, observed_at=NOW + timedelta(seconds=3))

    def fresh_bid(access_token, *, symbol, exchange, **kwargs):
        endpoint = "/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn"
        return BrokerLiveMarketContext(
            symbol=symbol, exchange=exchange, observed_at=NOW + timedelta(seconds=3),
            freshness_source="kis_exchange_orderbook_time", bid=Decimal(bid), ask=Decimal(bid + 50),
            normal_ordering_available=True,
            payload={"provider": "kis", "endpoint": endpoint, "tr_id": "FHKST01010200",
                     "field_sources": {"bid": {"endpoint": endpoint, "tr_id": "FHKST01010200", "field": "bidp1"}}},
        )

    adapter.get_live_market_context = fresh_bid

    def evaluate(price, offset):
        at = NOW + timedelta(seconds=offset)
        source = "kis_exchange_orderbook_time"
        quotes = [] if price is None else [MonitoringPriceRequest(
            symbol=ISSUER, price=Decimal(price), bid=Decimal(price), observed_at=at,
            freshness_source=source, provenance={"field_sources": {"bid": {
                "freshness_source": source, "observed_at": at.isoformat(),
            }}},
        )]
        return monitoring.run_autonomous_monitoring_cycle(
            settings=settings, db=db, adapter=adapter, prices=quotes,
            symbols=[ISSUER], now=NOW + timedelta(seconds=3),
        ).payload

    historical = evaluate(bid, -1)
    assert historical["triggered_item_count"] == 0
    assert historical["items"][0]["block_reason"] == "fresh_post_conversion_quote_required"
    assert evaluate(32150, 1)["triggered_item_count"] == 0
    assert not adapter.order_calls
    current = evaluate(bid, 2)
    assert current["submitted_order_count"] == 1, current["items"]
    assert evaluate(None, 3)["triggered_item_count"] == 0
    assert [(call.side, call.quantity) for call in adapter.order_calls] == [("sell", 1)]


@pytest.mark.parametrize(("price", "change"), [("31000", "1000"), ("29000", "-1000"), ("30000", "0")])
def test_signed_change_must_recover_the_published_ex_reference(case, monkeypatch, price, change):
    from app.services import reviewed_krx_ex_rights as rights
    args, _, _, pos, _ = case
    monkeypatch.setattr(rights, "_now", lambda: NOW)
    row = {**pos.raw_payload["balance"]["output1"][0], "prpr": price, "bfdy_cprs_icdc": change}
    pos.raw_payload = {**pos.raw_payload, "balance": {"rt_cd": "0", "output1": [row]}}
    args["db"].commit()
    assert rights.recover_unsent_krx_stop(**args, convert=True)["eligible"]


def test_preview_binds_submission_evidence_but_allows_new_balance(case):
    from scripts.recover_unsent_krx_stop import resolve_case

    args, _, _, pos, _ = case
    db = args["db"]

    def digest(convert=True):
        return resolve_case(db, ISSUER, Decimal(86400), Decimal(106200), convert)[1]

    reviewed = digest()
    assert reviewed != digest(False)
    pos.last_reconciled_at = NOW
    db.commit()
    assert reviewed == digest()
    failed = db.get(BrokerOrderEvent, args["failure_event_id"])
    failed.payload = {**failed.payload, "broker_call_started": True}
    db.commit()
    assert digest() != reviewed
