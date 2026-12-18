from copy import deepcopy
from datetime import datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

from fastapi.testclient import TestClient
import pytest
from sqlalchemy import select

from app.api.schemas.buy_authority import market_breadth_material_fingerprint
from app.broker.base import BrokerAccountSnapshot, BrokerConfig, BrokerLiveMarketContext
from app.core.config import Settings
from app.models.runtime import BrokerOrder, ExecutionPlan, ExecutionPlanItem
from app.services import broker_orders, core_handoff_v4, core_quantity, execution_jobs, monitoring
from test_broker_auth import (
    StubBrokerAdapter,
    _bound_kis_item_payloads,
    _test_kis_execution_scope,
    build_order_placement,
    build_test_app,
    build_token_grant,
)
from test_monitoring_order_relative_liquidity import NOW
from test_trigger_time_market_integrity import _core_live_breadth_context


def _evaluate_caution_watch(monkeypatch, tmp_path, *, final_evidence="caution",
                            caution_max_notional=1000000, recovery=False,
                            strength_history=None, strength_enabled=False,
                            at=None, quantity=7, decision_agent_name='signal-decider',
                            market_context=None, final_market_hook=None, core_managed=False,
                            final_clock_hook=None, next_open=False, filled=0, open_quantity=0,
                            initial_market_proof=None, open_status="submitted",
                            one_share_inputs=None, one_share_enabled=False, market_weight="0.5",
                            weighted_strength_enabled=False, sector_relative_return="1.2"):
    # Default fixtures keep their original session; strength callers supply a
    # separately certified history/session without changing existing tests.
    now = at or NOW

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz) if tz is not None else now.replace(tzinfo=None)

    books = []
    market_proof_ready = initial_market_proof is None

    class Adapter(StubBrokerAdapter):
        def get_live_market_context(self, access_token, *, symbol, **_kwargs):
            assert access_token
            if final_evidence == 'normalized_rest_book':
                from app.broker.kis import KisBrokerAdapter
                from test_broker_auth import RecordingHttpClient

                return KisBrokerAdapter(settings=settings, http_client=RecordingHttpClient({}, get_response={
                    'rt_cd': '0', 'output': {'bidp1': '99.9', 'askp1': '100', 'aspr_acpt_hour': '100000'},
                })).get_live_market_context(access_token, symbol=symbol)
            bid = Decimal('98.9' if final_evidence == 'stock_day_strength_lost' else '99.9')
            ask = Decimal('99' if final_evidence == 'stock_day_strength_lost' else '100')
            if final_evidence == 'stock_strength_lost':
                bid, ask = Decimal('95.9'), Decimal('96')
            endpoint = '/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn'
            payload = {
                'provider': 'kis', 'endpoint': endpoint, 'tr_id': 'FHKST01010200',
                'field_sources': {side: {'field': field, 'endpoint': endpoint, 'tr_id': 'FHKST01010200'}
                                  for side, field in (('bid', 'bidp1'), ('ask', 'askp1'))},
                'output': {'bidp1': str(bid), 'askp1': str(ask)},
            }
            if final_evidence == 'book_provenance_missing':
                payload = {}
            elif final_evidence == 'book_bid_mismatch':
                payload['output']['bidp1'] = '99.8'
            elif final_evidence == 'book_wrong_endpoint':
                payload['endpoint'] = 'unknown'
            elif final_evidence == 'book_unknown_bid_field':
                payload['field_sources']['bid']['field'] = 'stck_prpr'
            context = BrokerLiveMarketContext(
                symbol=symbol, exchange="KRX", observed_at=now,
                bid=bid, ask=ask, payload=payload,
                normal_ordering_available=True,
                freshness_source="kis_exchange_orderbook_time",
            )
            books.append(context)
            return context

    settings = Settings(
        database_url=f"sqlite:///{tmp_path / 'caution-broker.db'}",
        runtime_mode="live", automation_enabled=True,
        domestic_order_session_routing_enabled=False,
        nxt_eligible_sync_enabled=False,
        watch_buy_liquidity_policy="legacy",
        watch_buy_live_breadth_caution_downsize_allowed=True,
        watch_buy_krx_market_recovery_enabled=recovery,
        watch_buy_krx_stock_strength_enabled=strength_enabled,
        watch_buy_krx_weighted_strength_enabled=weighted_strength_enabled,
        watch_buy_krx_one_share_enabled=one_share_enabled,
        watch_buy_krx_stock_strength_market_weight=Decimal(market_weight),
        watch_buy_live_market_regime_downsize_allowed=False,
        market_regime_guard_enabled=True, market_context_enabled=True,
        market_regime_caution_max_notional_krw=caution_max_notional,
        market_context_base_url="http://core.invalid",
        kis_app_key="test-key", kis_app_secret="test-secret", kis_account_number="12345678",
        kis_token_cache_directory=str(tmp_path / "tokens"),
        account_drawdown_recovery_scope_secret="test-caution-scope-secret-at-least-32-bytes",
        account_drawdown_gate_enabled=False,
    )
    adapter = Adapter(
        config=BrokerConfig(provider="kis", mode="live", configured=True,
                            api_base_url="https://broker.invalid"),
        token_grant=build_token_grant(),
        order_placement=build_order_placement(broker_order_id="caution-broker-order"),
        account_snapshot=BrokerAccountSnapshot(
            observed_at=now, source="test:account", available_cash=Decimal("10000000"),
            buying_power=Decimal("10000000"), total_asset_value=Decimal("10000000"),
            previous_total_asset_value=Decimal("10000000"), holdings=[], open_orders=[],
            holdings_complete=True, open_orders_complete=True,
        ),
    )
    adapter.dispatch_requests = []
    adapter.dispatch_results = []
    dispatch_module = execution_jobs if next_open else monitoring
    dispatch_order = dispatch_module.place_broker_order

    def record_dispatch_order(**kwargs):
        adapter.dispatch_requests.append(kwargs["command"])
        result = dispatch_order(**kwargs)
        adapter.dispatch_results.append(result.payload)
        return result

    monkeypatch.setattr(dispatch_module, "place_broker_order", record_dispatch_order)
    monkeypatch.setattr(core_quantity, "utc_now", lambda: now)
    monkeypatch.setattr(monitoring, "datetime", Clock)
    monkeypatch.setattr(execution_jobs, "datetime", Clock)
    monkeypatch.setattr(execution_jobs, "monotonic", lambda: 0.0)
    monkeypatch.setattr(monitoring, "time", SimpleNamespace(monotonic=lambda: 0.0))
    if final_evidence == 'normalized_rest_book':
        from app.broker import kis

        monkeypatch.setattr(kis, 'datetime', Clock)
    monkeypatch.setattr(broker_orders, "monotonic", lambda: 0.0)
    monkeypatch.setattr(broker_orders, "_final_buy_boundary_checked_at", lambda **_kwargs: (
        final_clock_hook(now) if final_clock_hook is not None else now
    ))
    # Start after Core intake authorization; legacy-contract restoration has separate coverage.
    monkeypatch.setattr(core_handoff_v4, "fence_unproven_legacy_core_buy_authority", lambda **_kwargs: False)
    market = _core_live_breadth_context(up_count=442, down_count=449, observed_at=now)
    if recovery:
        from test_krx_market_recovery import recovery_market_context

        market = recovery_market_context()
    if market_context is not None:
        market = deepcopy(market_context)
    for name, breadth in market["market_regime_context"]["markets"].items():
        breadth["breadth_fingerprint"] = market_breadth_material_fingerprint(
            market=name, observed_at=datetime.fromisoformat(breadth["observed_at"]), breadth=breadth,
        )
    market["market_context_fetched_at"] = now.isoformat()
    sector = {
        "source": "kai-trading-core:/market/live-sector-projection",
        "symbol": "005930", "market": "KOSPI", "market_date": now.date().isoformat(),
        "source_market_date": (now - timedelta(days=1)).date().isoformat(),
        "observed_at": now.isoformat(),
        "sector_name": "전기전자", "relative_return_pct": sector_relative_return,
    }
    sector_context = {
        "sector_context_status": "ready", "sector_context_fetched_at": now.isoformat(),
        "sector_context": sector,
        "sector_identity": {"sector_name": "전기전자", "market": "KOSPI",
                            "source_market_date": sector["source_market_date"]},
        "market_regime_context": {"sector_context": sector},
    }
    for module in (monitoring, broker_orders):
        monkeypatch.setattr(module, "load_live_market_regime_context", lambda **_kwargs:
                            deepcopy(market if market_proof_ready else initial_market_proof))
        monkeypatch.setattr(module, "load_live_sector_regime_context", lambda **_kwargs: deepcopy(sector_context))
    from app.services import live_market_context

    monkeypatch.setattr(live_market_context, "load_live_market_regime_context", lambda **_kwargs:
                        deepcopy(market if market_proof_ready else initial_market_proof))
    monkeypatch.setattr(live_market_context, "load_live_sector_regime_context", lambda **_kwargs: deepcopy(sector_context))
    cached_market = deepcopy(market)
    cached_sector = deepcopy(sector_context)
    # Monitoring sees fresh caution; only the broker's final cached evidence changes.
    if final_evidence == "risk_off":
        cached_market = _core_live_breadth_context(up_count=200, down_count=650, observed_at=now)
        cached_market["market_context_fetched_at"] = now.isoformat()
    elif final_evidence == "market_missing":
        cached_market = {"market_context_status": "unavailable"}
    elif final_evidence == "market_stale":
        cached_market["market_regime_context"]["markets"]["KOSPI"]["observed_at"] = (
            now - timedelta(seconds=361)).isoformat()
    elif final_evidence == 'market_recovery_lost':
        cached_market['market_regime_context']['markets']['KOSPI'].pop('intraday_context')
    elif final_evidence == "sector_weak":
        cached_sector["sector_context"]["relative_return_pct"] = "-2.1"
    elif final_evidence == "sector_missing":
        cached_sector = {"sector_context_status": "unavailable"}
    elif final_evidence == "sector_stale":
        cached_sector["sector_context"]["observed_at"] = (now - timedelta(seconds=361)).isoformat()
    cached_reads = 0

    def cached_market_read(**_kwargs):
        nonlocal cached_reads
        cached_reads += 1
        if not market_proof_ready:
            return deepcopy(initial_market_proof)
        value = deepcopy(cached_market)
        if final_evidence == 'second_market_recovery_lost' and cached_reads >= 2:
            value['market_regime_context']['markets']['KOSPI'].pop('intraday_context', None)
        if final_evidence == 'second_book_provenance_lost' and cached_reads >= 2:
            books[-1].payload.pop('field_sources', None)
        if final_evidence == "second_sector_stale" and cached_reads >= 2:
            cached_sector["sector_context"]["observed_at"] = (now - timedelta(seconds=361)).isoformat()
        if final_market_hook is not None:
            final_market_hook(app=app, read_number=cached_reads, books=books, context=value)
        return value

    monkeypatch.setattr(broker_orders, "load_cached_live_market_regime_context", cached_market_read)
    monkeypatch.setattr(broker_orders, "load_cached_live_sector_regime_context",
                        lambda **_kwargs: deepcopy(cached_sector))
    if core_managed:
        monkeypatch.setattr(live_market_context, "_CACHE", {
            "loaded_at": now, "context": cached_market, "error": None,
            "identity": live_market_context._market_context_cache_identity(settings),
        })
    if initial_market_proof is not None:
        monkeypatch.setattr(live_market_context, "load_cached_live_market_regime_context", lambda **kw:
                            deepcopy(cached_market if market_proof_ready else initial_market_proof))
    app, engine = build_test_app(settings=settings, broker_adapter=adapter)
    try:
        with TestClient(app) as client:
            assert client.post("/controls/resume").status_code == 200
            risk, quantity_policy = _bound_kis_item_payloads(
                settings=app.state.settings,
                risk_context={
                    "market": "KOSPI", "exchange": "KRX", "trigger_direction": "at_or_below",
                    "stop_price": "95", "target_price": "120", "chase_limit_price": "100",
                },
                quantity_policy={
                    "type": "core_sized", "target_quantity": quantity, "revision": 1,
                    "calculated_at": (now - timedelta(minutes=1)).isoformat(),
                    "valid_until": (now + timedelta(hours=1)).isoformat(),
                    "sizing_inputs": {"price_contract_digest": "a" * 64, "sizing_price": "100"},
                },
            )
            if recovery:
                from test_krx_market_recovery import stock_baseline

                quantity_policy['sizing_inputs']['stock_relative_baseline'] = stock_baseline(
                    close='98.6' if final_evidence == 'stock_day_strength_lost' else '95',
                )
            if one_share_inputs is not None:
                quantity_policy['sizing_inputs'].update(one_share_inputs)
            if strength_history is not None:
                quantity_policy["sizing_inputs"]["krx_stock_strength"] = deepcopy(strength_history)
            if not core_managed:
                with app.state.db_session_factory() as db:
                    plan = ExecutionPlan(
                        external_plan_id="caution-broker-plan", source="kai-trading-core",
                        mode="live", market_date=now.date(), accepted_at=now - timedelta(minutes=1),
                        raw_payload={"items": [{
                            "core_item_key": "caution-entry", "intent": "intraday_watch_buy",
                            "risk_context": {"chase_limit_price": "100"},
                            "quantity_policy": quantity_policy,
                        }, *[
                            {"intent": intent, "trigger_price": price,
                             "quantity_policy": {"linked_entry_item_key": "caution-entry"}}
                            for intent, price in (("target_sell", "120"), ("stop_sell", "95"))
                        ]]},
                    )
                    db.add(ExecutionPlanItem(
                        plan=plan, symbol="005930", side="buy", intent="intraday_watch_buy",
                        status="watch_monitoring_active", provider="kis", venue="KRX", asset_class="stock",
                        decision_agent_name=decision_agent_name, source_plan_item_id="caution-entry",
                        decision_snapshot_id=(strength_history["decision_snapshot_id"] if strength_history
                                              else 'test-snapshot' if recovery else None),
                        source_market_date=(now - timedelta(days=1)).date(),
                        trigger_price=Decimal("100"), limit_price=Decimal("100"),
                        quantity_policy=quantity_policy, risk_context=risk,
                    ))
                    db.commit()
            else:
                from test_core_buy_authority import _command
                from test_core_handoff_v4 import _plan_payload, _refresh_material_fingerprint
                from app.services.core_buy_authority import apply_core_buy_authority_observation

                payload = _plan_payload(plan_id="caution-broker-plan")
                payload["mode"] = "live"
                if strength_history:
                    payload["market_date"] = strength_history["market_date"]
                    payload["metadata"]["target_trade_date"] = strength_history["market_date"]
                    payload["metadata"]["source_market_date"] = strength_history["source_market_date"]
                    payload["metadata"].update(agent_name=decision_agent_name, decision_agent_name=decision_agent_name)
                    for raw in payload["items"]:
                        raw.update(agent_name=decision_agent_name, decision_agent_name=decision_agent_name)
                        raw["decision_snapshot_id"] = strength_history["decision_snapshot_id"]
                payload["metadata"]["account_reference"] = "KIS:12345678-01"
                for raw in payload["items"]:
                    raw["risk_context"]["account_reference"] = "KIS:12345678-01"
                entry = payload["items"][0]
                entry.update(intent="intraday_watch_buy", trigger_price="100", limit_price="100",
                             quantity_policy=quantity_policy)
                if next_open:
                    entry.update(intent="next_open_buy", trigger_price=None)
                entry["risk_context"].update(stop_price="95", target_price="120",
                                             trigger_direction="at_or_below", chase_limit_price="100",
                                             market_regime_context={"market": "KOSPI"})
                if next_open:
                    entry["risk_context"].pop("trigger_direction")
                    entry["risk_context"].pop("chase_limit_price")
                payload["items"][1]["trigger_price"] = "120"
                payload["items"][2]["trigger_price"] = "95"
                _refresh_material_fingerprint(payload)
                accepted = client.post("/v4/execution-plans", json=payload)
                assert accepted.status_code == 201, accepted.text
                with app.state.db_session_factory() as db:
                    apply_core_buy_authority_observation(
                        settings=settings, db=db,
                        command=_command(action="allow", source_observed_at=now,
                                         evaluated_at=now, market_date=now.date(), breadth_fingerprints={
                                             name: market_breadth_material_fingerprint(
                                                 market=name, observed_at=now,
                                                 breadth=market["market_regime_context"]["markets"].get(
                                                     name, market["market_regime_context"]["markets"]["KOSPI"],
                                                 ),
                                             ) for name in ("KOSPI", "KOSDAQ")
                                         }), now=now,
                    )
                    item = db.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
                    for status, committed in (("filled", filled), (open_status, open_quantity)):
                        if committed:
                            db.add(BrokerOrder(
                                execution_plan_item_id=item.id, broker_name="kis", mode="live",
                                idempotency_key=f"prior-{status}", broker_order_id=f"prior-{status}",
                                symbol=item.symbol, side="buy", quantity=committed, status=status,
                                asset_class="stock", venue="kis", limit_price=Decimal("100"),
                                request_metadata={
                                    "execution_scope": _test_kis_execution_scope(settings, venue="kis"),
                                    "metadata": {broker_orders.STRATEGY_ENTRY_FAMILY_METADATA_KEY:
                                                 broker_orders._strategy_entry_family_identity(item)},
                                    "original_command": {"metadata": {
                                        broker_orders.STRATEGY_ENTRY_FAMILY_METADATA_KEY:
                                        broker_orders._strategy_entry_family_identity(item),
                                    }},
                                },
                            ))
                    db.commit()
                    if initial_market_proof is not None:
                        from app.services.core_buy_authority import core_buy_authority_block_reason

                        adapter.initial_core_authority_reason = core_buy_authority_block_reason(
                            settings=settings, db=db, plan_item=item, now=now,
                        )
            evaluation_payload = {
                "observed_at": now.isoformat(),
                "prices": [{
                    "symbol": "005930", "price": "100", "bid": "99.9", "ask": "100",
                    "observed_at": now.isoformat(), "freshness_source": "kis_exchange_orderbook_time",
                    "turnover": "5000000000", "volume": "10000", "day_high": "103", "day_low": "95",
                    "session_type": "regular", "normal_ordering_available": True,
                    "provenance": {"field_sources": {side: {
                        "freshness_source": "kis_exchange_orderbook_time", "observed_at": now.isoformat(),
                    } for side in ("bid", "ask")}},
                }],
            }
            def evaluate():
                return client.post("/execution-jobs/dispatch") if next_open else client.post(
                    "/monitoring/evaluate", json=evaluation_payload,
                )

            response = evaluate()
            if initial_market_proof is not None:
                adapter.first_market_proof_attempt = {
                    "result": response.json(), "order_count": len(adapter.order_calls),
                }
                market_proof_ready = True
                if not next_open:
                    now += timedelta(seconds=settings.monitoring_watch_buy_retry_cooldown_seconds)
                    evaluation_payload["observed_at"] = now.isoformat()
                    quote = evaluation_payload["prices"][0]
                    quote["observed_at"] = now.isoformat()
                    for field in quote["provenance"]["field_sources"].values():
                        field["observed_at"] = now.isoformat()
                response = evaluate()
            assert response.status_code == 200, response.json()
            readback = client.get("/execution-plans")
            assert readback.status_code == 200, readback.json()
            return response.json(), adapter, readback.json()[0]["items"][0]
    finally:
        engine.dispose()


def test_scoped_caution_downsize_reaches_broker_without_rewriting_core_target(monkeypatch, tmp_path):
    result, adapter, item = _evaluate_caution_watch(monkeypatch, tmp_path)

    assert [order.quantity for order in adapter.order_calls] == [2], result["items"]
    assert result["submitted_order_count"] == 1
    assert item["quantity_policy"]["target_quantity"] == 7
    adjustment = next(event["market_regime_guardrail"]
                      for event in item["risk_context"]["monitoring_events"]
                      if event["event"] == "watch_buy_core_market_regime_capped")
    assert adjustment["original_quantity"] == 7
    assert adjustment["adjusted_quantity"] == 2


def test_core_allow_with_numeric_sizing_risk_off_reaches_fake_broker(monkeypatch, tmp_path):
    market = _core_live_breadth_context(up_count=350, down_count=550, observed_at=NOW)
    kospi = market["market_regime_context"]["markets"]["KOSPI"]
    kospi.update(flat_count=100, market_symbol_count=1000, up_ratio="0.35",
                 advance_decline_ratio="0.636364")
    result, adapter, item = _evaluate_caution_watch(
        monkeypatch, tmp_path, core_managed=True, market_context=market, quantity=20,
    )
    assert [order.quantity for order in adapter.order_calls] == [3], result["items"]
    assert result["submitted_order_count"] == 1
    assert item["quantity_policy"]["target_quantity"] == 20


def test_newer_core_allow_reaches_refresh_despite_lagging_fresh_market_cache(monkeypatch, tmp_path):
    market = _core_live_breadth_context(up_count=350, down_count=550, observed_at=NOW)
    refreshed = []
    load_context = monitoring._live_market_regime_context_for_item

    def record_refresh(**kwargs):
        refreshed.append(kwargs["evaluated_at"])
        return load_context(**kwargs)

    monkeypatch.setattr(monitoring, "_live_market_regime_context_for_item", record_refresh)
    evaluated_at = NOW + timedelta(seconds=20)
    result, adapter, _ = _evaluate_caution_watch(
        monkeypatch, tmp_path, core_managed=True, market_context=market,
        quantity=20, at=evaluated_at,
    )
    assert refreshed == [evaluated_at]
    assert [order.quantity for order in adapter.order_calls] == [3], result["items"]


@pytest.mark.parametrize("next_open", [False, True])
@pytest.mark.parametrize("bad_proof", [
    {}, {"market_context_status": "unavailable"},
    {"market_context_status": "ready", "market_regime_context": {"markets": []}},
    {"market_context_status": "ready", "market_regime_context": {"markets": {"KOSPI": []}}},
    {"market_context_status": "ready", "market_regime_context": {"markets": {"KOSPI": {
        "market": "KOSPI", "market_date": NOW.date().isoformat(),
        "source": "kai-trading-core:/market/snapshot", "observed_at": "malformed",
    }}}},
])
def test_core_allow_needs_local_execution_proof_then_continues_after_refresh(monkeypatch, tmp_path, next_open, bad_proof):
    result, adapter, item = _evaluate_caution_watch(
        monkeypatch, tmp_path, core_managed=True, next_open=next_open,
        quantity=20, initial_market_proof=bad_proof,
    )
    first = adapter.first_market_proof_attempt
    assert adapter.initial_core_authority_reason is None
    assert first["order_count"] == 0
    if next_open:
        assert first["result"]["jobs"][0]["status"] == "retrying"
        assert first["result"]["jobs"][0]["last_error"] == "live_market_breadth_unavailable"
    else:
        assert first["result"]["items"][0]["block_reason"] == "live_market_breadth_unavailable"
    assert [order.quantity for order in adapter.order_calls] == [6], result.get("items", result.get("jobs"))
    assert item["quantity_policy"]["target_quantity"] == 20


def test_confirmed_cancelled_next_open_reservation_releases_market_allowance(monkeypatch, tmp_path):
    market = _core_live_breadth_context(up_count=350, down_count=550, observed_at=NOW)
    result, adapter, item = _evaluate_caution_watch(
        monkeypatch, tmp_path, core_managed=True, next_open=True, market_context=market,
        quantity=20, open_quantity=5, open_status="canceled",
    )
    assert [request.quantity for request in adapter.dispatch_requests] == [3]
    assert [order.quantity for order in adapter.order_calls] == [3], result
    assert item["quantity_policy"]["target_quantity"] == 20


@pytest.mark.parametrize(("filled", "open_quantity", "expected"), [(0, 0, 3), (1, 0, 2), (0, 1, 2), (1, 1, 1)])
def test_core_next_open_submits_reduced_market_allowance_without_resizing_again(monkeypatch, tmp_path, filled, open_quantity, expected):
    market = _core_live_breadth_context(up_count=350, down_count=550, observed_at=NOW)
    market["market_regime_context"]["markets"]["KOSPI"].update(
        flat_count=100, market_symbol_count=1000, up_ratio="0.35", advance_decline_ratio="0.636364",
    )
    result, adapter, item = _evaluate_caution_watch(
        monkeypatch, tmp_path, core_managed=True, next_open=True, market_context=market, quantity=20,
        filled=filled, open_quantity=open_quantity,
    )
    assert [command.quantity for command in adapter.dispatch_requests] == [expected]
    assert [order.quantity for order in adapter.order_calls] == ([] if open_quantity else [expected]), [
        {key: job[key] for key in ("status", "last_error")} for job in result["jobs"]
    ]
    assert item["quantity_policy"]["target_quantity"] == 20
    assert adapter.dispatch_requests[0].limit_price == Decimal("100")
    if open_quantity:
        assert "durable active buy reservation" in result["jobs"][0]["last_error"]


def test_core_next_open_exhausted_market_allowance_waits_without_closing_core_target(monkeypatch, tmp_path):
    market = _core_live_breadth_context(up_count=350, down_count=550, observed_at=NOW)
    result, adapter, item = _evaluate_caution_watch(
        monkeypatch, tmp_path, core_managed=True, next_open=True,
        market_context=market, quantity=20, filled=3,
    )
    assert adapter.order_calls == []
    assert result["jobs"][0]["status"] == "retrying"
    assert item["status"] == "next_open_buy_retry_pending"
    assert item["quantity_policy"]["target_quantity"] == 20


@pytest.mark.parametrize("change", ["expiry", "new_block", "new_kospi", "new_kosdaq", "same_time_correction"])
@pytest.mark.parametrize("next_open", [False, True])
def test_core_admission_is_rechecked_after_final_authority_lock(monkeypatch, tmp_path, change, next_open):
    from app.services import live_market_context
    from app.services.core_buy_authority import apply_core_buy_authority_observation
    from test_core_buy_authority import _command

    cached = _core_live_breadth_context(up_count=442, down_count=449, observed_at=NOW)
    markets = cached["market_regime_context"]["markets"]
    markets["KOSDAQ"] = {**deepcopy(markets["KOSPI"]), "market": "KOSDAQ"}
    monkeypatch.setattr(live_market_context, "load_cached_live_market_regime_context", lambda **kw: cached)
    original = broker_orders.core_buy_authority_block_reason
    locked_checks = 0

    def authority_check(**kwargs):
        nonlocal locked_checks
        if kwargs.get("lock"):
            locked_checks += 1
            if locked_checks == 3:
                if change == "new_block":
                    apply_core_buy_authority_observation(
                        settings=kwargs["settings"], db=kwargs["db"],
                        command=_command(action="block_new_buy", source_observed_at=NOW,
                                         evaluated_at=NOW, market_date=NOW.date()), now=NOW,
                    )
                elif change in {"new_kospi", "new_kosdaq"}:
                    market = "KOSPI" if change == "new_kospi" else "KOSDAQ"
                    markets[market]["observed_at"] = (NOW + timedelta(seconds=1)).isoformat()
                elif change == "same_time_correction":
                    markets["KOSDAQ"]["breadth_fingerprint"] = "c" * 64
        return original(**kwargs)

    monkeypatch.setattr(broker_orders, "core_buy_authority_block_reason", authority_check)
    result, adapter, _ = _evaluate_caution_watch(
        monkeypatch, tmp_path, core_managed=True, quantity=20,
        next_open=next_open,
        final_clock_hook=lambda now: (
            now + timedelta(seconds=421) if change == "expiry" and locked_checks >= 3 else now
        ),
    )
    assert locked_checks == 3
    assert adapter.order_calls == [], result["items"]
    outcome = adapter.dispatch_results[-1] if next_open else result["items"][0]
    assert outcome["block_reason"] == {
        "expiry": "core_buy_authority_stale", "new_block": "core_buy_authority_blocked",
        "new_kospi": "core_buy_authority_superseded", "new_kosdaq": "core_buy_authority_superseded",
        "same_time_correction": "core_buy_authority_superseded",
    }[change]
    if change in {"same_time_correction", "new_kospi", "new_kosdaq"}:
        event = adapter.dispatch_results[-1]["order"]["events"][-1]
        proof = event["payload"]["final_evidence"]["market_authority"]
        assert proof["market"] == ("KOSPI" if change == "new_kospi" else "KOSDAQ")
        assert proof["mismatch"] == ("same_time_correction" if change == "same_time_correction" else "newer_observation")
        assert proof["approved_observed_at"] == NOW.isoformat()
        assert proof["cached_observed_at"] == markets[proof["market"]]["observed_at"]


@pytest.mark.parametrize("final_evidence", ["market_missing", "market_stale", "sector_missing", "sector_stale"])
@pytest.mark.parametrize("next_open", [False, True])
def test_core_allow_keeps_final_market_and_sector_proof_required(monkeypatch, tmp_path, final_evidence, next_open):
    result, adapter, _ = _evaluate_caution_watch(
        monkeypatch, tmp_path, core_managed=True, quantity=20, final_evidence=final_evidence, next_open=next_open,
    )
    assert adapter.order_calls == [], result["items"]
    outcome = adapter.dispatch_results[-1] if next_open else result["items"][0]
    assert outcome["block_reason"] == "market_regime_final_evidence_unavailable"


@pytest.mark.parametrize(("final_evidence", "reason"), [
    ("risk_off", "market_regime_final_boundary_changed"),
    ("market_missing", "market_regime_final_evidence_unavailable"),
    ("market_stale", "market_regime_final_evidence_unavailable"),
    ("sector_missing", "market_regime_final_evidence_unavailable"),
    ("sector_stale", "market_regime_final_evidence_unavailable"),
])
def test_caution_downsize_preserves_final_market_evidence_gate(monkeypatch, tmp_path, final_evidence, reason):
    result, adapter, item = _evaluate_caution_watch(monkeypatch, tmp_path, final_evidence=final_evidence)

    assert adapter.order_calls == [], result["items"]
    assert result["submitted_order_count"] == 0
    assert result["items"][0]["block_reason"] == reason
    assert item["quantity_policy"]["target_quantity"] == 7
    adjustment = next(event["market_regime_guardrail"]
                      for event in item["risk_context"]["monitoring_events"]
                      if event["event"] == "watch_buy_core_market_regime_capped")
    assert adjustment["original_quantity"] == 7
    assert adjustment["adjusted_quantity"] == 2


def test_caution_downsize_still_blocks_risk_off_when_numeric_cap_would_allow_one_share(monkeypatch, tmp_path):
    result, adapter, item = _evaluate_caution_watch(
        monkeypatch, tmp_path, final_evidence="risk_off", caution_max_notional=100,
    )

    assert adapter.order_calls == [], result["items"]
    assert result["submitted_order_count"] == 0
    assert result["items"][0]["block_reason"] == "market_regime_final_boundary_changed"
    adjustment = next(event["market_regime_guardrail"]
                      for event in item["risk_context"]["monitoring_events"]
                      if event["event"] == "watch_buy_core_market_regime_capped")
    assert adjustment["original_quantity"] == 7
    assert adjustment["adjusted_quantity"] == 1
