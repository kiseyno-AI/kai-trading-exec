from datetime import timedelta

import pytest

from app.core.config import Settings
from app.db.base import Base
from app.db.session import create_db_engine, create_session_factory
from app.models.runtime import BrokerOrder, ExecutionPlan, ExecutionPlanItem
from app.services import broker_orders, core_quantity
from test_broker_final_market_regime import (
    CHECKED_AT, SOURCE_MARKET_DATE, _command, _live_breadth, _live_sector, _snapshot,
)


@pytest.mark.parametrize(("filled", "open_quantity", "submitted", "sector_cap", "blocked", "problem"), [
    (0, 0, 2, None, False, None), (1, 0, 1, None, False, None),
    (1, 0, 2, None, True, None), (2, 0, 1, None, True, None),
    (0, 1, 2, None, True, None), (1, 0, 1, 70000, True, None),
    (0, 0, 1, None, True, "missing_db"),
    (0, 0, 1, None, True, "submission_uncertain"),
    (0, 0, 1, None, True, "entry_closed"),
])
def test_final_caution_allowance_uses_current_core_target_and_commitments(
    monkeypatch, filled, open_quantity, submitted, sector_cap, blocked, problem,
):
    settings = Settings(runtime_mode="live", automation_enabled=True, market_context_enabled=True,
                        market_context_base_url="http://core.invalid",
                        watch_buy_live_breadth_caution_downsize_allowed=True)
    breadth = _live_breadth()
    breadth["market_regime_context"]["markets"]["KOSPI"].update(up_count=442, down_count=449)
    monkeypatch.setattr(broker_orders, "load_cached_live_market_regime_context", lambda **kw: breadth)
    sector = _live_sector()
    if sector_cap is not None:
        settings = settings.model_copy(update={"market_regime_sector_weak_max_notional_krw": sector_cap})
        sector["sector_context"]["relative_state"] = "weak"
    monkeypatch.setattr(broker_orders, "load_cached_live_sector_regime_context", lambda **kw: sector)
    monkeypatch.setattr(broker_orders, "enrich_account_context_with_live_sector_identity",
                        lambda **kw: {**kw["account_context"], "sector_mapping_complete": True})
    monkeypatch.setattr(core_quantity, "utc_now", lambda: CHECKED_AT)
    engine = create_db_engine(Settings(database_url="sqlite:///:memory:"))
    Base.metadata.create_all(engine)
    try:
        with create_session_factory(engine)() as db:
            plan = ExecutionPlan(external_plan_id="current-core-target", source="test", mode="live")
            item = ExecutionPlanItem(
                plan=plan, symbol="005930", side="buy", intent="intraday_watch_buy",
                source_market_date=SOURCE_MARKET_DATE,
                risk_context={"market": "KOSPI", "monitoring_events": [{
                    "event": "watch_buy_core_market_regime_capped", "core_quantity_revision": 1,
                    "market_regime_guardrail": {"original_quantity": 134},
                }]},
                quantity_policy={
                    "type": "core_sized", "target_quantity": 7, "revision": 2,
                    "calculated_at": (CHECKED_AT - timedelta(minutes=1)).isoformat(),
                    "valid_until": (CHECKED_AT + timedelta(hours=1)).isoformat(),
                    "sizing_inputs": {"price_contract_digest": "a" * 64, "sizing_price": "70000"},
                },
            )
            db.add(item)
            db.flush()
            if filled:
                db.add(BrokerOrder(
                    execution_plan_item_id=item.id, broker_name="kis", mode="live",
                    idempotency_key="prior-fill", broker_order_id="prior-fill",
                    symbol=item.symbol, side="buy", status="filled", quantity=filled,
                ))
            if open_quantity:
                db.add(BrokerOrder(
                    execution_plan_item_id=item.id, broker_name="kis", mode="live",
                    idempotency_key="prior-open", broker_order_id="prior-open",
                    symbol=item.symbol, side="buy", status="submitted", quantity=open_quantity,
                ))
            current = BrokerOrder(
                execution_plan_item_id=item.id, broker_name="kis", mode="live",
                idempotency_key="current-intent", symbol=item.symbol, side="buy",
                status="submission_pending", quantity=submitted,
            )
            db.add(current)
            db.commit()
            if problem in {"submission_uncertain", "entry_closed"}:
                current_state = core_quantity.core_quantity_state
                monkeypatch.setattr(core_quantity, "core_quantity_state",
                                    lambda **kw: {**current_state(**kw), problem: True})
            command = _command(quantity=submitted)
            failure = broker_orders._evaluate_final_market_regime_boundary(
                settings=settings, command=command, plan_item=item, market_evidence=None,
                snapshot=_snapshot(), snapshot_error=None, evaluated_at=CHECKED_AT,
                db=None if problem == "missing_db" else db, current_order_id=current.id,
            )
            assert (failure is not None) is blocked
            if blocked and problem is None:
                assert failure[2]["baseline_quantity"] == 7
                assert failure[2]["committed_quantity"] == filled + open_quantity
    finally:
        engine.dispose()
