"""Core signal time exits keep price protection until session five's close window."""

import json
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest
from app.core.config import Settings
from app.models.runtime import ExecutionPlanItem
from app.services import autonomous_runtime, core_quantity, monitoring
from app.services.core_handoff_v4 import persisted_core_plan_contract_ack
from app.services.krx_rebound_plan import review_rebound
from app.services.max_holding_actionability import max_holding_actionability_summary
from fastapi.testclient import TestClient
from sqlalchemy import select
from test_core_handoff_v4 import _build_test_app, _refresh_material_fingerprint
from test_krx_rebound_plan import signal_plan, signal_quote

ENTRY = date(2026, 12, 28)
CLOSE = datetime.fromisoformat("2027-01-05T15:19:00+09:00")
OPEN = CLOSE.replace(hour=9, minute=0)
HOLIDAYS = {date(2026, 12, 31), date(2027, 1, 1)}


@pytest.fixture
def signal_exit(monkeypatch):
    settings = Settings(
        krx_watch_rebound_enabled=True, database_url="sqlite:///:memory:", runtime_mode="mock",
        kis_account_number="00000000", kis_account_product_code="00",
        execution_position_account_scope="signal-clock-fixture", account_drawdown_recovery_scope_secret="x" * 32,
    )
    app, engine = _build_test_app(settings=settings)
    payload = json.loads(json.dumps(signal_plan()).replace(
        "2026-09-09", "2026-12-24").replace("2026-09-10", "2026-12-28").replace("2026-09-16", "2027-01-05"))
    _refresh_material_fingerprint(payload)
    with TestClient(app) as client:
        result = client.post("/v4/execution-plans", json=payload)
        assert result.status_code == 201, result.text
        with app.state.db_session_factory() as db:
            entry = db.scalar(select(ExecutionPlanItem).where(ExecutionPlanItem.side == "buy"))
            for second, ask in ((1, 3760), (5, 3730), (10, 3740)):
                price = signal_quote(second, ask)
                price.observed_at = price.observed_at.replace(month=12, day=28)
                book = price.provenance["orderbook"]
                book.update(observed_at=price.observed_at.isoformat(), received_at=price.observed_at.isoformat())
                monkeypatch.setattr(core_quantity, "utc_now", lambda at=price.observed_at: at)
                reason = review_rebound(db=db, item=entry, price=price, now=price.observed_at, settings=settings)
                assert reason == ("krx_rebound_wait" if second < 10 else None)
                db.commit()
            ack = persisted_core_plan_contract_ack(entry.plan)
            assert ack
            sessions = monitoring._post_entry_max_holding_sessions(settings=settings, entry_item=entry)
            assert sessions == 5
            entry.status = "filled"
            held = {
                "db": db, "entry_item": entry, "quantity": 2, "entry_market_date": ENTRY,
                "entry_market_date_source": "first_buy_fill_kst", "entry_market_date_status": "authoritative",
                "entry_market_date_precision": "exact", "triggered_at": price.observed_at,
            }
            monitoring._ensure_post_entry_stop_monitor(**held, entry_price=Decimal(3740), stop_price=Decimal(3590))
            monitoring._ensure_post_entry_target_monitor(**held, settings=settings, entry_price=Decimal(3740))
            exit_item, _ = monitoring._ensure_post_entry_max_holding_monitor(
                **held, max_holding_sessions=sessions, krx_trading_day=lambda day: day not in HOLIDAYS,
            )
            db.commit()
            db.expire_all()
            yield db, settings, entry, exit_item, ack
    engine.dispose()


def test_signal_closes_at_fifth_session_end_or_overdue_while_price_exits_remain_active(signal_exit):
    _, _, entry, item, _ = signal_exit
    calendar = monitoring.resolve_krx_session_deadline(
        entry_date=ENTRY, sessions=4, is_trading_day=lambda day: day not in HOLIDAYS,
    )
    assert item.risk_context["close_exit_date"] == calendar.close_date.isoformat() == "2027-01-05"
    assert len(entry.plan.items) == 4
    for stamp in (OPEN - timedelta(days=1), OPEN, CLOSE - timedelta(seconds=1)):
        assert not monitoring._is_triggered(item=item, triggered_at=stamp, observed_price=None)
    for stamp in (CLOSE, OPEN + timedelta(days=1)):
        assert monitoring._is_triggered(item=item, triggered_at=stamp, observed_price=None)
    for sibling in entry.plan.items:
        if sibling.intent in ("target_sell", "stop_sell"):
            assert sibling.status == f"{sibling.intent}_monitoring"
            assert monitoring._is_triggered(item=sibling, triggered_at=OPEN, observed_price=sibling.trigger_price)


def test_derived_signal_close_keeps_original_contract_ack(signal_exit):
    _, _, entry, item, ack = signal_exit
    assert persisted_core_plan_contract_ack(entry.plan) == ack
    item.decision_agent_name = "short-term-decider"
    assert persisted_core_plan_contract_ack(entry.plan) is None
    item.decision_agent_name = "signal-decider"
    item.risk_context = {**item.risk_context, "close_exit_at": OPEN.isoformat()}
    assert persisted_core_plan_contract_ack(entry.plan) is None


def test_signal_close_cache_and_readiness_match_database(signal_exit):
    db, settings, _, item, _ = signal_exit
    risk = item.risk_context
    assert autonomous_runtime._cached_close_exit_date(risk) is None
    cached = autonomous_runtime.CachedMonitoringItem(
        id=item.id, symbol=item.symbol, intent=item.intent, status=item.status, trigger_price=None,
        exchange="KRX", close_exit_at=autonomous_runtime._cached_close_exit_at(json.dumps(risk)),
    )
    for stamp, expected in ((OPEN, False), (CLOSE, True), (OPEN + timedelta(days=1), True)):
        assert autonomous_runtime._cached_monitoring_item_triggered(
            item=cached, observed_price=None, triggered_at=stamp,
        ) is expected
        result = max_holding_actionability_summary(settings=settings, db=db, mode="mock", reference_at=stamp)
        assert result["due_item_count"] == int(expected)
    item.risk_context = {**risk, "close_exit_at": None}
    assert not monitoring._is_triggered(item=item, triggered_at=CLOSE, observed_price=None)
    assert autonomous_runtime._cached_close_exit_at(item.risk_context) is None
    assert autonomous_runtime._cached_close_exit_date(item.risk_context) is None


def test_malformed_deadline_does_not_fall_back_to_a_session_open(signal_exit):
    db, _, entry, _, _ = signal_exit
    entry.risk_context = {
        **entry.risk_context,
        "max_holding_close_policy": {**entry.risk_context["max_holding_close_policy"], "close_exit_at": "invalid"},
    }
    timer, _ = monitoring._ensure_post_entry_max_holding_monitor(
        db=db, entry_item=entry, quantity=2, entry_market_date=ENTRY,
        entry_market_date_source="first_buy_fill_kst", entry_market_date_status="authoritative",
        entry_market_date_precision="exact", triggered_at=OPEN,
        max_holding_sessions=5, krx_trading_day=lambda day: day not in HOLIDAYS,
    )
    assert not monitoring._is_triggered(item=timer, triggered_at=OPEN, observed_price=None)
