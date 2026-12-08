from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import json

from fastapi.testclient import TestClient
from fastapi.responses import JSONResponse
import pytest
from sqlalchemy import select

from app.api.schemas.execution import PlaceOrderRequest
from app.broker.base import BrokerAccountSnapshot, BrokerAdapterError, BrokerConfig, BrokerLiveMarketContext
from app.core.config import Settings
from app.models.runtime import BrokerOrder, BrokerOrderEvent, ExecutionPlan, ExecutionPlanItem, ExecutionPlanItemAudit
from app.services import broker_orders, live_market_context
from app.services.live_market_context import live_sector_regime_context_from_projection, market_regime_context_from_market_snapshot
from test_broker_auth import (
    StubBrokerAdapter, _bound_kis_item_payloads, build_order_placement,
    build_test_app, build_token_grant,
)
from test_live_market_context import _live_sector_projection


NOW = datetime(2026, 9, 9, 1, 0, tzinfo=UTC)
SECRET = "do-not-store-account-and-bearer-secret"
PROVENANCE_SECRET = "SENSITIVE_PROVIDER_ECHO_123"
NUMERIC_SECRET = 81234567


def _place_case(tmp_path, monkeypatch, *, evidence="valid", sector_failure=False, context_reason=None,
                cache_age=61, cache_ttl=60, http=False):
    class Adapter(StubBrokerAdapter):
        def get_live_market_context(self, _token, **kwargs):
            return BrokerLiveMarketContext(
                symbol=kwargs["symbol"], exchange="KRX", observed_at=NOW,
                bid=Decimal("71000"), ask=Decimal("71010"),
                normal_ordering_available=True, freshness_source="kis_exchange_orderbook_time",
            )

        def get_intraday_liquidity_snapshot(self, *args, **kwargs):
            if evidence == "fetch_failure":
                self.intraday_liquidity_calls.append((kwargs["symbol"], kwargs["exchange"], kwargs["reference_at"]))
                raise BrokerAdapterError(SECRET, code="EGW00123", status_code=503)
            snapshot = super().get_intraday_liquidity_snapshot(*args, **kwargs)
            if evidence == "missing":
                return None
            return replace(
                snapshot, observed_at=NUMERIC_SECRET if evidence == "numeric_time" else NOW - timedelta(seconds=61 if evidence == "stale" else 0),
                turnover=Decimal("3396000000"),
                symbol=NUMERIC_SECRET if evidence == "numeric_provenance" else "000660" if evidence == "symbol" else snapshot.symbol,
                exchange=NUMERIC_SECRET if evidence == "numeric_provenance" else "KOSPI" if evidence == "exchange" else snapshot.exchange,
                freshness_source="untrusted_time" if evidence == "provenance" else snapshot.freshness_source,
                payload={**snapshot.payload, "app_secret": SECRET, "account_number": SECRET,
                         **({"provider": PROVENANCE_SECRET, "endpoint": PROVENANCE_SECRET,
                             "tr_id": PROVENANCE_SECRET} if evidence == "secret_provenance" else {}),
                         **({"provider": NUMERIC_SECRET, "endpoint": NUMERIC_SECRET,
                             "tr_id": NUMERIC_SECRET} if evidence == "numeric_provenance" else {})},
            )

    real_boundary = sector_failure in {"cache_expired", "cache_missing", "projection", "market_projection"}
    settings = Settings(
        database_url=f"sqlite:///{tmp_path / 'final-audit.db'}", runtime_mode="live",
        automation_enabled=False, domestic_order_session_routing_enabled=False,
        kis_app_key="live-key", kis_app_secret="live-secret", kis_account_number="12345678",
        account_drawdown_recovery_scope_secret="test-stable-route-secret-at-least-32-bytes",
        account_drawdown_gate_enabled=False,
        market_context_enabled=real_boundary,
        market_regime_guard_enabled=real_boundary,
        market_context_base_url="http://core.invalid" if real_boundary else None,
        market_context_cache_ttl_seconds=cache_ttl,
    )
    adapter = Adapter(config=BrokerConfig(provider="kis", mode="live", configured=True,
                                         api_base_url="https://broker.invalid"),
                      token_grant=build_token_grant(), order_placement=build_order_placement(broker_order_id="audit-broker"))
    adapter.account_snapshot = BrokerAccountSnapshot(
        observed_at=NOW, source="test:account", holdings=[], open_orders=[],
        holdings_complete=True, open_orders_complete=True,
        available_cash=Decimal("10000000"), total_asset_value=Decimal("10000000"),
        previous_total_asset_value=Decimal("10000000"),
    )
    app, engine = build_test_app(settings=settings, broker_adapter=adapter)
    assert TestClient(app).post("/controls/resume", json={"actor": "ops", "source": "test", "reason": "audit"}).status_code == 200
    monkeypatch.setattr(broker_orders, "monotonic", lambda: 0.0)
    monkeypatch.setattr(broker_orders, "_final_buy_boundary_checked_at", lambda **_kwargs: NOW)
    if real_boundary:
        sector = {
            "source": "kai-trading-core:/market/live-sector-projection",
            "symbol": "005930", "market": "KOSPI", "market_date": NOW.date().isoformat(),
            "observed_at": (NOW - timedelta(seconds=361)).isoformat(),
            "sector_name": "test-sector", "relative_return_pct": "1.2",
        }
        cached_sector = {"sector_context_status": "ready", "sector_context_reason": None,
                         "sector_context_fetched_at": NOW.isoformat(), "sector_context": sector,
                         "market_regime_context": {"sector_context": sector}}
        if sector_failure == "projection":
            cached_sector = live_sector_regime_context_from_projection({
                "schema_version": "live_sector_projection_v1", "status": "pending_current_session",
                "source": "core_verified_pykrx_sector_plus_kis_current_session",
                "symbol": "005930", "source_market_date": (NOW.date() - timedelta(days=1)).isoformat(),
                "market": "KOSPI", "market_date": NOW.date().isoformat(), "reason": context_reason,
            }, symbol="005930", source_market_date=NOW.date() - timedelta(days=1), fetched_at=NOW)
        cached_market = (
            market_regime_context_from_market_snapshot({
                "status": "unavailable", "as_of": NOW.isoformat(), "stale_reason": context_reason,
            }, fetched_at=NOW)
            if sector_failure == "market_projection" else {"market_context_status": "ready"}
        )
        for name in ("load_live_market_regime_context", "load_cached_live_market_regime_context"):
            monkeypatch.setattr(broker_orders, name, lambda **_kwargs: cached_market)
        if sector_failure in {"cache_expired", "cache_missing"}:
            monkeypatch.setattr(live_market_context, "_SECTOR_CACHE", {})
            fetched_at = NOW - timedelta(seconds=cache_age)
            payload = _live_sector_projection(observed_at=fetched_at.isoformat())
            payload["market_date"] = NOW.date().isoformat()
            payload["source_market_date"] = (NOW.date() - timedelta(days=1)).isoformat()
            payload["sector_identity"]["mapping_date"] = payload["source_market_date"]
            payload["sector_identity"]["captured_at"] = (NOW - timedelta(days=1)).isoformat()
            adapter.audit_sector_fetch_calls = []

            def fetch_sector(**_kwargs):
                adapter.audit_sector_fetch_calls.append(True)
                return payload

            monkeypatch.setattr(live_market_context, "_fetch_live_sector_projection", fetch_sector)
            loaded = live_market_context.load_live_sector_regime_context(
                settings=settings, symbol="005930", source_market_date=payload["source_market_date"], now=fetched_at,
            )
            assert loaded["sector_context_status"] == "ready"
            original_warm = broker_orders._warm_final_market_regime_sector_context

            def earlier_warm(**kwargs):
                # Model warming before the final locked check advances the clock.
                if sector_failure == "cache_missing":
                    with live_market_context._SECTOR_CACHE_LOCK:
                        live_market_context._SECTOR_CACHE.clear()
                    return
                original_warm(**{**kwargs, "evaluated_at": fetched_at})

            monkeypatch.setattr(broker_orders, "_warm_final_market_regime_sector_context", earlier_warm)
        else:
            for name in ("load_live_sector_regime_context", "load_cached_live_sector_regime_context"):
                monkeypatch.setattr(broker_orders, name, lambda **_kwargs: cached_sector)
    elif sector_failure:
        monkeypatch.setattr(broker_orders, "_evaluate_final_market_regime_boundary", lambda **_kwargs: (
            "market_regime_final_evidence_unavailable", "current sector evidence unavailable", {
                "evaluated_at": NOW.isoformat(), "sector_context_status": "pending_current_session",
                "sector_context_reason": "projection_pending", "sector_observed_at": (NOW - timedelta(seconds=61)).isoformat(),
                "observation_age_seconds": 61, "account_number": SECRET,
            },
        ))
    with app.state.db_session_factory() as db:
        risk, quantity = _bound_kis_item_payloads(
            settings=settings, risk_context={"account_reference": "KIS:12345678-01",
                "trigger_direction": "at_or_above", "chase_limit_price": "72000",
                "target_price": "78000", "stop_price": "69000"},
            quantity_policy={"kind": "shares", "quantity": 1},
        )
        item = ExecutionPlanItem(id="audit-item", plan_item_index=0, symbol="005930", side="buy",
            intent="intraday_watch_buy", status="watch_buy_triggered", provider="kis", asset_class="stock",
            decision_agent_name="signal-decider", source_plan_item_id="audit-source", trigger_price=Decimal("70000"),
            limit_price=Decimal("71010") if http else None,
            quantity_policy=quantity, risk_context=risk, source_market_date=NOW.date() - timedelta(days=1))
        db.add(ExecutionPlan(external_plan_id="audit-plan", source="test", market_date=NOW.date(),
                             mode="live", status="accepted", items=[item]))
        db.commit()
        command = PlaceOrderRequest(
                idempotency_key="audit-order", execution_plan_item_id=item.id, provider="kis", asset_class="stock",
                symbol="005930", side="buy", quantity=1, order_type="limit", limit_price=Decimal("71010"),
                time_in_force="day", exchange="KRX")
        if http:
            from app.api.routes import execution
            original_place = execution.place_broker_order

            def simulated_clock(**kwargs):
                return original_place(**kwargs, now=NOW, freshness_reference_at=NOW)

            monkeypatch.setattr(execution, "place_broker_order", simulated_clock)
            response = TestClient(app).post("/orders", json=command.model_dump(mode="json"))
            result = broker_orders.PlaceBrokerOrderResult(status_code=response.status_code, payload=response.json())
        else:
            result = broker_orders.place_broker_order(
                settings=settings, db=db, adapter=adapter, command=command,
                request_source="monitoring:intraday_target_stop_monitor", now=NOW, freshness_reference_at=NOW,
            )
    # Match the actual /orders handler's response encoding for every public result.
    assert JSONResponse(status_code=result.status_code, content=result.payload).status_code == result.status_code
    return app, engine, adapter, result


@pytest.mark.parametrize("evidence", ["fetch_failure", "stale", "missing", "provenance", "symbol", "exchange", "secret_provenance", "numeric_provenance", "numeric_time"])
def test_final_turnover_failure_is_persisted_without_changing_the_gate(tmp_path, monkeypatch, evidence):
    app, engine, adapter, result = _place_case(tmp_path, monkeypatch, evidence=evidence)
    assert result.status_code == 409
    assert result.payload["block_reason"] == "live_buy_short_term_turnover_unavailable"
    assert adapter.order_calls == []
    assert len(adapter.intraday_liquidity_calls) == 1
    with app.state.db_session_factory() as db:
        event = db.scalar(select(BrokerOrderEvent).where(BrokerOrderEvent.event_type == "submission_blocked"))
        audit = event.payload["final_evidence"]["turnover"]
        assert audit["valid"] is False
        assert audit["max_age_seconds"] == 30
        assert audit["evaluated_at"] == NOW.isoformat()
        assert audit["expected_symbol"] == "005930"
        assert audit["expected_exchange"] == "KRX"
        if evidence == "fetch_failure":
            assert audit["fetch"]["exception_type"] == "BrokerAdapterError"
            assert audit["fetch"]["code"] == "EGW00123"
            assert audit["fetch"]["status_code"] == 503
        if evidence in {"missing", "fetch_failure"}:
            assert audit["turnover"] is None
            assert audit["observed_at"] is None
        elif evidence == "numeric_time":
            assert audit["observed_at"] is None
            assert audit["age_seconds"] is None
        else:
            assert audit["turnover"] == "3396000000"
            assert audit["observed_at"] == (NOW - timedelta(seconds=61 if evidence == "stale" else 0)).isoformat()
        if evidence == "stale":
            assert audit["age_seconds"] == 61
        if evidence == "symbol":
            assert audit["observed_symbol"] == "000660"
        if evidence == "exchange":
            assert audit["observed_exchange"] == "KOSPI"
        assert SECRET not in json.dumps(event.payload)
        assert PROVENANCE_SECRET not in json.dumps(event.payload)
        assert str(NUMERIC_SECRET) not in json.dumps(event.payload["final_evidence"])
        if evidence == "numeric_provenance":
            assert audit["observed_symbol"] is None
            assert audit["observed_exchange"] is None
        item_audit = db.scalars(select(ExecutionPlanItemAudit).where(
            ExecutionPlanItemAudit.execution_plan_item_id == "audit-item")).all()
        assert any(row.payload.get("final_evidence") == event.payload["final_evidence"] for row in item_audit)
    engine.dispose()


def test_final_sector_metrics_survive_database_reload(tmp_path, monkeypatch):
    app, engine, adapter, result = _place_case(tmp_path, monkeypatch, sector_failure=True)
    assert result.payload["block_reason"] == "market_regime_final_evidence_unavailable"
    assert adapter.order_calls == []
    engine.dispose()
    with app.state.db_session_factory() as db:
        order = db.scalar(select(BrokerOrder).where(BrokerOrder.idempotency_key == "audit-order"))
        event = db.scalar(select(BrokerOrderEvent).where(BrokerOrderEvent.broker_order_pk == order.id,
                                                       BrokerOrderEvent.event_type == "submission_blocked"))
        audit = event.payload["final_evidence"]["market_regime"]
        assert event.payload["final_evidence"]["turnover"]["valid"] is True
        assert audit["sector_context_status"] == "pending_current_session"
        assert audit["evaluated_at"] == NOW.isoformat()
        assert SECRET not in json.dumps(audit)
        assert order.response_metadata["final_evidence"] == event.payload["final_evidence"]
    engine.dispose()


def test_final_evidence_audit_keeps_successful_broker_behavior(tmp_path, monkeypatch):
    _app, engine, adapter, result = _place_case(tmp_path, monkeypatch)
    assert result.status_code == 201, result.payload
    assert len(adapter.order_calls) == 1
    assert len(adapter.intraday_liquidity_calls) == 1
    engine.dispose()


@pytest.mark.parametrize("cache_age,cache_ttl", [(61, 60), (361, 600)])
def test_actual_expired_sector_cache_preserves_original_evidence(tmp_path, monkeypatch, cache_age, cache_ttl):
    app, engine, adapter, result = _place_case(
        tmp_path, monkeypatch, sector_failure="cache_expired", cache_age=cache_age, cache_ttl=cache_ttl,
    )
    assert result.payload["block_reason"] == "market_regime_final_evidence_unavailable"
    assert adapter.order_calls == []
    assert adapter.audit_sector_fetch_calls == [True]
    response = JSONResponse(status_code=result.status_code, content=result.payload)
    assert json.loads(response.body)["block_reason"] == "market_regime_final_evidence_unavailable"
    engine.dispose()
    with app.state.db_session_factory() as db:
        event = db.scalar(select(BrokerOrderEvent).where(BrokerOrderEvent.event_type == "submission_blocked"))
        audit = event.payload["final_evidence"]["market_regime"]
        assert audit["sector_context_status"] == "unavailable"
        assert audit["sector_context_reason"] == "final_boundary_cached_sector_evidence_unavailable"
        assert audit["sector_observed_at"] == (NOW - timedelta(seconds=cache_age)).isoformat()
        assert audit["sector_context_fetched_at"] == (NOW - timedelta(seconds=cache_age)).isoformat()
        assert audit["sector_cache_loaded_at"] == (NOW - timedelta(seconds=cache_age)).isoformat()
        assert audit["sector_cache_age_seconds"] == cache_age
        assert audit["sector_cache_max_age_seconds"] == cache_ttl
        assert audit["sector_cached_context_status"] == "ready"
        assert audit["sector_source"] == "kai-trading-core:/market/live-sector-projection"
        assert audit["sector_market_date"] == NOW.date().isoformat()
        assert audit["evaluated_at"] == NOW.isoformat()
    engine.dispose()


def test_actual_missing_sector_cache_has_no_synthetic_fetch_time(tmp_path, monkeypatch):
    app, engine, adapter, result = _place_case(tmp_path, monkeypatch, sector_failure="cache_missing")
    assert result.payload["block_reason"] == "market_regime_final_evidence_unavailable"
    assert adapter.order_calls == []
    assert adapter.audit_sector_fetch_calls == [True]
    engine.dispose()
    with app.state.db_session_factory() as db:
        event = db.scalar(select(BrokerOrderEvent).where(BrokerOrderEvent.event_type == "submission_blocked"))
        audit = event.payload["final_evidence"]["market_regime"]
        assert audit["sector_context_status"] == "unavailable"
        assert audit["sector_observed_at"] is None
        assert audit["sector_context_fetched_at"] is None
        assert audit["sector_cache_loaded_at"] is None
        assert audit["sector_cache_age_seconds"] is None
    engine.dispose()


def test_http_orders_keeps_real_expired_cache_rejection_serializable(tmp_path, monkeypatch):
    app, engine, adapter, result = _place_case(
        tmp_path, monkeypatch, sector_failure="cache_expired", http=True,
    )
    assert result.status_code == 409
    assert result.payload["block_reason"] == "market_regime_final_evidence_unavailable"
    assert adapter.order_calls == []
    assert adapter.audit_sector_fetch_calls == [True]
    engine.dispose()
    with app.state.db_session_factory() as db:
        event = db.scalar(select(BrokerOrderEvent).where(BrokerOrderEvent.event_type == "submission_blocked"))
        audit = event.payload["final_evidence"]["market_regime"]
        assert audit["sector_cache_loaded_at"] == (NOW - timedelta(seconds=61)).isoformat()
        assert audit["sector_context_status"] == "unavailable"
    engine.dispose()


@pytest.mark.parametrize("stage,field", [
    ("projection", "sector_context_reason"), ("market_projection", "market_context_stale_reason"),
])
@pytest.mark.parametrize("unknown", [True, False])
def test_converter_context_reason_is_safe_after_database_reload(tmp_path, monkeypatch, stage, field, unknown):
    reason = "FAKE_BEARER_TOKEN_ECHO_123" if unknown else (
        "current_session_sector_performance_pending_market_open" if stage == "projection" else "final_boundary_cached_evidence_unavailable"
    )
    app, engine, adapter, result = _place_case(
        tmp_path, monkeypatch, sector_failure=stage, context_reason=reason,
    )
    assert result.payload["block_reason"] == "market_regime_final_evidence_unavailable"
    assert adapter.order_calls == []
    assert len(adapter.intraday_liquidity_calls) == 1
    engine.dispose()
    with app.state.db_session_factory() as db:
        event = db.scalar(select(BrokerOrderEvent).where(BrokerOrderEvent.event_type == "submission_blocked"))
        audit = event.payload["final_evidence"]["market_regime"]
        if unknown:
            assert reason not in json.dumps(event.payload)
            assert audit[field].startswith("broker_error_details_redacted[")
        else:
            assert audit[field] == reason
    engine.dispose()


@pytest.mark.parametrize("evidence", ["valid", "stale"])
def test_diagnostic_serialization_failure_preserves_submission_result(tmp_path, monkeypatch, evidence):
    def broken_encoder(*_args, **_kwargs):
        raise ValueError(SECRET)
    monkeypatch.setattr(broker_orders, "jsonable_encoder", broken_encoder)
    app, engine, adapter, result = _place_case(tmp_path, monkeypatch, evidence=evidence)
    assert result.status_code == (201 if evidence == "valid" else 409)
    assert len(adapter.order_calls) == (1 if evidence == "valid" else 0)
    assert len(adapter.intraday_liquidity_calls) == 1
    if evidence == "stale":
        with app.state.db_session_factory() as db:
            event = db.scalar(select(BrokerOrderEvent).where(BrokerOrderEvent.event_type == "submission_blocked"))
            assert event.payload["final_evidence"] == {"diagnostics_error": "final_evidence_unavailable"}
            assert SECRET not in json.dumps(event.payload)
    engine.dispose()
