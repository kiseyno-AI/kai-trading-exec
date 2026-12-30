"""No broker connection, real credentials, or real position data."""

from datetime import datetime, timedelta

import pytest
from app.core.config import Settings
from app.db.base import Base
from app.models.runtime import (
    BrokerOrder,
    ExecutionPlan,
    ExecutionPlanItem,
    RuntimeControlState,
)
from app.services.account_drawdown_recovery import recovery_account_fingerprint
from app.services.execution_account_route import bind_kis_account_route
from app.services.four_dispatch import four_dispatch_blockers
from app.services.four_ledger import FourLedger
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

NOW = datetime.fromisoformat("2027-01-04T10:08:00+09:00")


@pytest.fixture
def context(tmp_path):
    settings = Settings(
        runtime_mode="paper",
        automation_enabled=True,
        kis_account_number="12345678",
        account_drawdown_recovery_scope_secret="unit-test-opaque-scope-at-least-32-bytes",
    )
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    try:
        with Session(engine) as db:
            db.add(RuntimeControlState(id="global", mode="paper", paused=False))
            db.commit()
            yield {
                "settings": settings,
                "db": db,
                "ledger_path": tmp_path / "dispatch.db",
                "key": "reserved-buy",
                "plan_item_id": "plan-item",
                "now": NOW,
            }
    finally:
        engine.dispose()


def _reserve(context, lane="signal", symbol="005930"):
    settings = context["settings"]
    ledger = FourLedger(
        context["ledger_path"],
        account_scope=recovery_account_fingerprint(settings),
        mode=settings.runtime_mode,
    )
    if settings.runtime_mode == "live":
        ledger.initialize_live(settings)
    else:
        ledger.initialize(2_000_000)
    if symbol == "122630":
        ledger.reserve("support", lane, "069500", "buy", 2, 10000)
        ledger.bind("support", "20270104:KRX:101")
        ledger.apply("support", "20270104:KRX:101", filled_qty=2, filled_value=20000, fees=0)
    ledger.reserve(
        context["key"],
        lane,
        symbol,
        "buy",
        2,
        10_000,
        etf_pair=(10000, 10000) if symbol == "122630" else None,
        metadata={
            "session": NOW.date().isoformat(),
            "expires_at": (NOW + timedelta(seconds=3)).isoformat(),
        },
    )
    return ledger


def test_only_a_persisted_plan_can_supply_authority(context):
    assert "ledger_unavailable" in four_dispatch_blockers(**context)
    assert not context["ledger_path"].exists()
    book = _reserve(context)
    before = book.orders()
    assert "authorized_plan_missing" in four_dispatch_blockers(**context)
    assert book.orders() == before
    assert not context["db"].query(BrokerOrder).count()


def _persist(context, *, horizon=20, agent="signal-decider", settings=None):
    db = context["db"]
    risk, policy = bind_kis_account_route(
        settings=settings or context["settings"],
        provider="kis",
        risk_context={
            "exchange": "KRX",
            "max_holding_close_policy": {"trading_sessions": horizon},
            "four_model_approval": {"trusted": True},
            "executable": True,
        },
        quantity_policy={"kind": "shares", "quantity": 2},
    )
    plan = ExecutionPlan(
        external_plan_id="example",
        source="core",
        mode="paper",
        status="accepted",
        market_date=NOW.date(),
    )
    item = ExecutionPlanItem(
        plan=plan,
        id=context["plan_item_id"],
        side="buy",
        symbol="005930",
        intent="intraday_watch_buy",
        provider="kis",
        asset_class="stock",
        venue="KRX",
        status="watch_buy_triggered_pending_dispatch",
        quantity_policy=policy,
        risk_context=risk,
        limit_price=10_000,
        decision_agent_name=agent,
    )
    db.add(item)
    db.commit()
    return item


@pytest.mark.parametrize(
    "lane,agent,horizon",
    [("short", "short-term-decider", 3), ("signal", "signal-decider", 20)],
)
def test_matching_terms_and_raw_flags_never_grant_a_new_strategy_authority(context, lane, agent, horizon):
    ledger = _reserve(context, lane)
    item = _persist(context, horizon=horizon, agent=agent)
    before = ledger.orders()
    assert four_dispatch_blockers(**context) == (
        "four_model_approval_missing",
        "legacy_plan_not_reusable",
    )
    assert ledger.orders() == before
    assert item.status == "watch_buy_triggered_pending_dispatch"
    assert not context["db"].dirty


def test_wrong_strategy_old_horizon_reused_plan_and_stale_quote(context):
    _reserve(context)
    item = _persist(context, horizon=5, agent="short-term-decider")
    item.limit_price = 11000
    db = context["db"]
    db.add(
        BrokerOrder(
            execution_plan_item_id=item.id,
            mode="paper",
            idempotency_key="earlier",
            symbol="005930",
            side="buy",
        )
    )
    db.commit()
    context["now"] += timedelta(seconds=3)
    reasons = four_dispatch_blockers(**context)
    assert {
        "reservation_expired",
        "plan_terms_mismatch",
        "strategy_mismatch",
        "holding_window_mismatch",
        "order_already_recorded",
        "four_model_approval_missing",
    } <= set(reasons)


def test_fingerprint_and_mode_are_rederived_from_configuration(context):
    _reserve(context)
    other = context["settings"].model_copy(update={"kis_account_number": "87654321"})
    _persist(context, settings=other)
    assert "account_route_mismatch" in four_dispatch_blockers(**context)
    for settings in (
        other,
        context["settings"].model_copy(update={"runtime_mode": "live"}),
    ):
        assert four_dispatch_blockers(**{**context, "settings": settings}) == ("ledger_unavailable",)


def test_ambiguous_submission_and_kill_switch_are_visible_without_mutations(context):
    ledger = _reserve(context)
    _persist(context)
    db = context["db"]
    state = db.get(RuntimeControlState, "global")
    state.kill_switch_enabled = True
    assert four_dispatch_blockers(**context) == ("uncommitted_session",)
    db.commit()
    ledger.mark_unknown(context["key"])
    reasons = four_dispatch_blockers(**context)
    assert {"kill_switch", "broker_reconciliation_required"} <= set(reasons)
    assert ledger.order(context["key"])["state"] == "unknown"


@pytest.mark.parametrize("lane,symbol", [("plain", "069500"), ("leveraged", "122630")])
def test_no_automatic_etf_authority_from_a_leg_or_legacy_decider(context, lane, symbol):
    _reserve(context, lane, symbol)
    item = _persist(context)
    item.symbol = symbol
    context["db"].commit()
    reasons = four_dispatch_blockers(**context)
    assert {
        "four_model_approval_missing",
        "etf_capital_evidence_missing",
        "strategy_mismatch",
    } <= set(reasons)
    assert ("leverage_permission_evidence_missing" in reasons) == (lane == "leveraged")


def test_native_approval_is_distinct_from_persisted_plan_terms(context):
    _reserve(context)
    item = _persist(context)
    item.plan.source = "kai-four-model"
    item.plan.status = "four_pending"
    item.status = "contract_quarantined"
    item.time_in_force = "day"
    item.decision_agent_name = None
    item.source_market_date = NOW.date()
    item.source_plan_item_id = context["key"]
    binding = {
        "schema_version": "four_origin.v1",
        "mode": "paper",
        "session": NOW.date().isoformat(),
        "key": context["key"],
        "strategy": "signal",
        "lot": 0,
        "horizon_sessions": 20,
        "account_scope": recovery_account_fingerprint(context["settings"]),
        "parent": None,
    }
    item.risk_context = {**item.risk_context, "four_origin": binding}
    context["db"].commit()
    assert four_dispatch_blockers(**context) == (
        "four_model_approval_missing",
        "contract_quarantined",
    )
    item.risk_context = {**item.risk_context, "four_origin": {**binding, "lot": 2}}
    context["db"].commit()
    assert "strategy_mismatch" in four_dispatch_blockers(**context)


def test_pause_blocks_buys_but_does_not_become_a_sell_gate(context):
    ledger = _reserve(context)
    ledger.bind(context["key"], "20270104:KRX:1")
    ledger.apply(context["key"], "20270104:KRX:1", filled_qty=2, filled_value=20_000)
    db = context["db"]
    state = db.get(RuntimeControlState, "global")
    state.paused = True
    db.commit()
    assert "paused" in four_dispatch_blockers(**context)
    ledger.reserve(
        "protect",
        "signal",
        "005930",
        "sell",
        2,
        9_900,
        metadata={
            "session": NOW.date().isoformat(),
            "expires_at": (NOW + timedelta(seconds=3)).isoformat(),
            "parent": context["key"],
        },
    )
    context["key"] = "protect"
    assert "paused" not in four_dispatch_blockers(**context)
    state.kill_switch_enabled = True
    db.commit()
    assert "kill_switch" in four_dispatch_blockers(**context)


def test_unconfigured_scope_and_naive_clock_do_not_create_a_ledger(context):
    unkeyed = context["settings"].model_copy(update={"account_drawdown_recovery_scope_secret": None})
    assert four_dispatch_blockers(**{**context, "settings": unkeyed}) == ("account_scope_unavailable",)
    assert four_dispatch_blockers(**{**context, "now": NOW.replace(tzinfo=None)}) == ("clock_unavailable",)
    assert not context["ledger_path"].exists()


def test_explicit_live_mode_needs_its_own_control_and_current_market_evidence(context, monkeypatch, tmp_path):
    from test_four_funding import _signed, _write_policy

    context["settings"] = context["settings"].model_copy(update={"runtime_mode": "live"})
    policy = _write_policy(context["settings"], tmp_path, monkeypatch)
    _signed(context["settings"], policy, monkeypatch)
    context["ledger_path"] = policy.with_name(policy.name + ".sqlite")
    _reserve(context)
    db = context["db"]
    assert "runtime_control_unavailable" in four_dispatch_blockers(**context)
    state = db.get(RuntimeControlState, "global")
    state.mode = "live"
    db.commit()
    reasons = four_dispatch_blockers(**context)
    assert "four_model_approval_missing" in reasons
    assert any("observation" in reason for reason in reasons), reasons
    assert not db.new and not db.dirty and not db.deleted


def test_a_stock_exit_cannot_take_ownership_from_a_different_strategy(context):
    ledger = _reserve(context)
    ledger.bind(context["key"], "20270104:KRX:1")
    ledger.apply(context["key"], "20270104:KRX:1", filled_qty=2, filled_value=20_000)
    ledger.reserve("other", "short", "005930", "buy", 2, 10_000)
    ledger.bind("other", "20270104:KRX:2")
    ledger.apply("other", "20270104:KRX:2", filled_qty=2, filled_value=20_000)
    ledger.reserve(
        "exit",
        "signal",
        "005930",
        "sell",
        2,
        9_950,
        metadata={"session": "2027-01-04", "expires_at": "2027-01-04T10:08:03+09:00", "parent": "other"},
    )
    assert "stock_exit_parent_mismatch" in four_dispatch_blockers(**{**context, "key": "exit"})


def test_unavailable_execution_database_is_a_blocker(context, monkeypatch):
    from sqlalchemy.exc import OperationalError

    _reserve(context)

    def unavailable(*args, **kwargs):
        raise OperationalError("unavailable", (), None)

    monkeypatch.setattr(context["db"], "get", unavailable)
    assert "diagnostics_unavailable" in four_dispatch_blockers(**context)


@pytest.mark.parametrize("corruption", ["public_file", "bad_json", "non_object"])
def test_ledger_corruption_cannot_be_treated_as_approval(context, corruption):
    import sqlite3
    from contextlib import closing

    _reserve(context)
    path = context["ledger_path"]
    if corruption == "public_file":
        path.chmod(0o644)
    else:
        with closing(sqlite3.connect(path)) as con, con:
            con.execute("UPDATE intents SET metadata = ?", ("[" if corruption == "bad_json" else "[]",))
    assert four_dispatch_blockers(**context) == ("ledger_unavailable",)


def test_fractional_prices_do_not_round_into_matching_terms(context):
    from decimal import Decimal

    _reserve(context)
    item = _persist(context)
    item.limit_price = Decimal("10000.0001")
    context["db"].commit()
    assert "plan_terms_mismatch" in four_dispatch_blockers(**context)
    item.limit_price = Decimal("10000.0000")
    context["db"].commit()
    assert "plan_terms_mismatch" not in four_dispatch_blockers(**context)
