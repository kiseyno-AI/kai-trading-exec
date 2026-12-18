from datetime import UTC, datetime, timedelta
from decimal import Decimal as D

from app.api.schemas.execution import MonitoringPriceRequest
from app.core.config import Settings
from app.models.runtime import ExecutionPlanItem
from app.services.core_handoff_v4 import persisted_core_plan_contract_ack
from fastapi.testclient import TestClient
from sqlalchemy import select
from test_core_handoff_v4 import _build_test_app, _refresh_material_fingerprint
from test_core_quantity import core_plan

NOW = datetime(2026, 9, 10, 2, tzinfo=UTC)


def rebound_plan():
    payload = core_plan()
    entry, target, stop = payload["items"]
    entry.update(intent="intraday_watch_buy", trigger_price="3760", limit_price="3875")
    entry["risk_context"].update(trigger_direction="at_or_below", chase_limit_price="3875")
    entry["quantity_policy"]["sizing_inputs"]["sizing_price"] = "3875"
    target["trigger_price"], stop["trigger_price"] = "4325", "3675"
    _refresh_material_fingerprint(payload)
    return payload


def quote(second, ask, *, low=3580, spread=10):
    at = NOW + timedelta(seconds=second)
    sources = {key: {"observed_at": at.isoformat(), "source": "broker_current_price_payload"}
               for key in ("day_low", "turnover")}
    for side in ("ask", "bid"):
        sources[side] = {"observed_at": at.isoformat(), "freshness_source": "kis_exchange_orderbook_time"}
    return MonitoringPriceRequest(
        symbol="005930", price=ask, observed_at=at, freshness_source="kis_exchange_orderbook_time",
        ask=ask, bid=ask-spread, day_low=low, turnover=70000000+second,
        provenance={"field_sources": sources},
    )


def observe(db, entry, second, ask, **kwargs):
    from app.services.krx_rebound_plan import review_rebound

    price = quote(second, ask, **kwargs)
    db.flush()
    return review_rebound(
        db=db, item=entry, price=price, now=price.observed_at,
        settings=Settings(krx_watch_rebound_enabled=True, database_url="sqlite:///:memory:", runtime_mode="mock"),
    )


def test_rebound_waits_for_new_pullback_and_persists_paired_exits_without_changing_core_contract():
    app, engine = _build_test_app()
    with TestClient(app) as client:
        response = client.post("/v4/execution-plans", json=rebound_plan())
        assert response.status_code == 201, response.text
        with app.state.db_session_factory() as db:
            entry = db.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
            ack = persisted_core_plan_contract_ack(entry.plan)
            assert ack
            assert observe(db, entry, 0, 3605) == "krx_rebound_wait"
            assert observe(db, entry, 10, 3640) == "krx_rebound_wait"
            assert observe(db, entry, 30, 3660) == "krx_rebound_wait"
            db.commit()
        with app.state.db_session_factory() as db:
            from app.services.krx_rebound_plan import entry_band

            entry = db.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
            assert observe(db, entry, 40, 3620) == "krx_rebound_outside_band"
            assert observe(db, entry, 45, 3610) is None
            db.commit()
            db.expire_all()
            assert entry.trigger_price == D(3760)
            assert D(entry_band(entry)["cap"]) == D(3610)
            assert {i.intent: i.trigger_price for i in entry.plan.items if i.side == "sell"} == {
                "stop_sell": D(3575), "target_sell": D(3760),
            }
            assert persisted_core_plan_contract_ack(entry.plan) == ack
            assert observe(db, entry, 45, 3610) == "krx_rebound_wait"
    engine.dispose()


def test_autonomous_loop_cannot_use_the_original_watch_or_an_old_touch_after_breach(monkeypatch):
    from types import SimpleNamespace

    from app.services import core_quantity, monitoring

    settings = Settings(krx_watch_rebound_enabled=True, database_url="sqlite:///:memory:", runtime_mode="mock",
                        monitoring_max_broker_actions_per_cycle=0)
    app, engine = _build_test_app(settings=settings)
    monkeypatch.setattr(core_quantity, "utc_now", lambda: NOW)
    with TestClient(app) as client:
        assert client.post("/v4/execution-plans", json=rebound_plan()).status_code == 201
        with app.state.db_session_factory() as db:
            for second, ask in [(0, 3605), (20, 3640), (40, 3660), (50, 3620), (60, 3610)]:
                price = quote(second, ask)
                result = monitoring.run_autonomous_monitoring_cycle(
                    settings=settings, db=db, adapter=SimpleNamespace(provider="kis"),
                    prices=[price], symbols=[price.symbol], now=price.observed_at,
                )
                db.commit()
                row, = result.payload["items"]
                if second < 60:
                    assert str(row.get("block_reason")).startswith("krx_rebound_"), row
                else:
                    assert row["outcome"] == "deferred", row
                    assert D(row["stop_loss_price"]) == D(3575)
                    assert D(row["target_price"]) == D(3760)
    engine.dispose()


def test_disabled_rollout_preserves_locked_protection_and_cannot_replay_buy():
    from app.core.config import load_settings
    from app.services.krx_rebound_plan import entry_band, review_rebound

    settings = load_settings({})
    app, engine = _build_test_app()
    with TestClient(app) as client:
        assert client.post("/v4/execution-plans", json=rebound_plan()).status_code == 201
        with app.state.db_session_factory() as db:
            entry = db.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
            for second, ask in [(0, 3605), (10, 3640), (30, 3660), (45, 3610)]:
                observe(db, entry, second, ask)
            band = entry_band(entry)
            assert band and D(band["stop"]) == 3575
            price = quote(55, 3610)
            assert review_rebound(db=db, item=entry, settings=settings, price=price,
                                  now=price.observed_at) == "krx_rebound_disabled"
            assert entry_band(entry) == band and persisted_core_plan_contract_ack(entry.plan)
    engine.dispose()


def test_invalid_distance_cannot_interrupt_another_watch_or_replace_exits():
    app, engine = _build_test_app()
    with TestClient(app) as client:
        payload = rebound_plan()
        payload["items"][0]["quantity_policy"]["sizing_inputs"]["risk_distance"] = "NaN"
        _refresh_material_fingerprint(payload)
        assert client.post("/v4/execution-plans", json=payload).status_code == 201
        with app.state.db_session_factory() as db:
            entry = db.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
            for second, ask in [(0, 3605), (10, 3640), (30, 3660)]:
                observe(db, entry, second, ask)
            assert observe(db, entry, 45, 3610) == "krx_rebound_unverified"
            assert [i.trigger_price for i in entry.plan.items[1:]] == [4325, 3675]
    engine.dispose()


def test_new_low_invalidates_the_unfilled_band_but_never_reprices_a_partial_fill():
    from app.models.runtime import BrokerOrder
    from app.services.krx_rebound_plan import entry_band

    for filled in (0, 4):
        app, engine = _build_test_app()
        with TestClient(app) as client:
            assert client.post("/v4/execution-plans", json=rebound_plan()).status_code == 201
            with app.state.db_session_factory() as db:
                entry = db.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
                for second, ask in [(0, 3605), (10, 3640), (30, 3660), (45, 3610)]:
                    observe(db, entry, second, ask)
                band = entry_band(entry)
                assert band
                if filled:
                    db.add(BrokerOrder(
                        execution_plan_item_id=entry.id, broker_name="kis", mode="mock",
                        idempotency_key="partial-no-detail", broker_order_id="broker-canceled",
                        symbol="005930", side="buy", status="canceled", quantity=10,
                        response_metadata={"filled_quantity": filled},
                    ))
                db.commit()
                result = observe(db, entry, 60, 3550, low=3540)
                db.commit()
                db.expire_all()
                assert persisted_core_plan_contract_ack(entry.plan)
                if filled:
                    assert result == "krx_rebound_exposure"
                    assert entry_band(entry) == band
                    assert [i.trigger_price for i in entry.plan.items[1:]] == [3760, 3575]
                else:
                    assert result == "krx_rebound_wait"
                    assert entry_band(entry) is None
                    assert [i.trigger_price for i in entry.plan.items[1:]] == [4325, 3675]
                    assert observe(db, entry, 70, 3610, low=3540) == "krx_rebound_wait"
        engine.dispose()


def test_explicit_sell_limits_never_follow_a_lower_entry_with_an_unexecutable_stop():
    for exit_index in (1, 2):
        app, engine = _build_test_app()
        payload = rebound_plan()
        leg = payload["items"][exit_index]
        leg["limit_price"] = leg["trigger_price"]
        _refresh_material_fingerprint(payload)
        with TestClient(app) as client:
            assert client.post("/v4/execution-plans", json=payload).status_code == 201
            with app.state.db_session_factory() as db:
                entry = db.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
                for second, ask in [(0, 3605), (10, 3640), (30, 3660), (45, 3610)]:
                    assert observe(db, entry, second, ask) == "krx_rebound_exit_limit"
                db.commit()
                assert "krx_rebound_band_v1" not in entry.risk_context
                assert [i.trigger_price for i in entry.plan.items[1:]] == [4325, 3675]
                assert persisted_core_plan_contract_ack(entry.plan)
        engine.dispose()


def test_single_price_quote_blocks_watch_and_repairs_only_an_unfilled_legacy_low():
    from types import SimpleNamespace

    from app.models.runtime import ExecutionPlanItemAudit
    from app.services import monitoring

    settings = Settings(krx_watch_rebound_enabled=True, database_url="sqlite:///:memory:", runtime_mode="mock",
                        monitoring_max_broker_actions_per_cycle=0)
    app, engine = _build_test_app(settings=settings)
    with TestClient(app) as client:
        assert client.post("/v4/execution-plans", json=rebound_plan()).status_code == 201
        with app.state.db_session_factory() as db:
            entry = db.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
            assert observe(db, entry, 0, 3605) == "krx_rebound_wait"
            ctx = entry.risk_context
            old = {**ctx["krx_rebound_v1"], "low": "3000", "stop": "2995"}
            old.pop("low_source", None)
            entry.risk_context = {**ctx, "krx_rebound_v1": old}
            db.commit()
            for second in (20, 40, 60):
                price = quote(second, 3640)
                price.provenance["single_price_reason"] = "single_price_low_liquidity"
                result = monitoring.run_autonomous_monitoring_cycle(
                    settings=settings, db=db, adapter=SimpleNamespace(provider="kis"),
                    prices=[price], symbols=[price.symbol], now=price.observed_at,
                )
                db.commit()
                row, = result.payload["items"]
                assert row["block_reason"] == "single_price_low_liquidity"
                assert not result.payload["submitted_order_count"]
            state = entry.risk_context["krx_rebound_v1"]
            assert state["low"] == "3580" and "first_at" not in state and not state["ready"]
            assert state["low_observed_at"] == (NOW + timedelta(seconds=20)).isoformat()
            assert [i.trigger_price for i in entry.plan.items[1:]] == [4325, 3675]
            assert persisted_core_plan_contract_ack(entry.plan)
            audit, = db.scalars(select(ExecutionPlanItemAudit).where(
                ExecutionPlanItemAudit.event_type == "krx_rebound_low_rebased",
            ))
            assert audit.payload["previous_low"] == "3000" and audit.payload["low"] == "3580"
    engine.dispose()


def test_missing_low_retires_the_claim_but_keeps_legacy_audit_until_trade_evidence():
    from app.models.runtime import ExecutionPlanItemAudit

    app, engine = _build_test_app()
    with TestClient(app) as client:
        assert client.post("/v4/execution-plans", json=rebound_plan()).status_code == 201
        with app.state.db_session_factory() as db:
            entry = db.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
            entry.risk_context = {**entry.risk_context, "krx_rebound_v1": {
                "low": "3000", "observed_at": NOW.isoformat(), "ready": True,
                "original_stop": "3675", "target": "3760",
            }}
            for second in (10, 20):
                assert observe(db, entry, second, 3620, low=None) == "krx_rebound_wait"
                db.commit()
                tracker = entry.risk_context["krx_rebound_v1"]
                assert not tracker["ready"] and "low" not in tracker
            assert observe(db, entry, 30, 3620) == "krx_rebound_wait"
            db.commit()
            audit, = db.scalars(select(ExecutionPlanItemAudit).where(
                ExecutionPlanItemAudit.event_type == "krx_rebound_low_rebased",
            ))
            assert audit.payload["previous_low"] == "3000"
            assert audit.payload["low"] == "3580"
            assert "legacy_low" not in entry.risk_context["krx_rebound_v1"]
    engine.dispose()


def test_legacy_low_repair_never_overwrites_an_open_uncertain_or_filled_watch():
    from app.models.runtime import BrokerOrder, ExecutionPlanItemAudit

    for status, order_id, filled in (("submitted", "open", 0), ("submission_pending", None, 0), ("canceled", "partial", 4)):
        app, engine = _build_test_app()
        with TestClient(app) as client:
            assert client.post("/v4/execution-plans", json=rebound_plan()).status_code == 201
            with app.state.db_session_factory() as db:
                entry = db.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
                legacy = {"low": "3000", "observed_at": NOW.isoformat(), "ready": False,
                          "original_stop": "3675", "target": "3760"}
                entry.risk_context = {**entry.risk_context, "krx_rebound_v1": legacy}
                db.add(BrokerOrder(
                    execution_plan_item_id=entry.id, broker_name="kis", mode="mock",
                    idempotency_key="low-test", broker_order_id=order_id, symbol="005930",
                    side="buy", status=status, quantity=5, response_metadata={"filled_quantity": filled},
                ))
                db.commit()
                assert observe(db, entry, 60, 3610) == "krx_rebound_exposure"
                db.commit()
                assert entry.risk_context["krx_rebound_v1"] == legacy
                assert [i.trigger_price for i in entry.plan.items[1:]] == [4325, 3675]
                assert db.scalar(select(ExecutionPlanItemAudit).where(
                    ExecutionPlanItemAudit.event_type == "krx_rebound_low_rebased",
                )) is None
        engine.dispose()
