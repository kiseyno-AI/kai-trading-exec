from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.db.base import Base
from app.models.runtime import ExecutionPlan, ExecutionPlanItem, ExecutionPlanItemAudit
from scripts.export_weekly_monitor_audits import generate_weekly_monitor_audits

MONDAY = date(2025, 5, 12)
START = datetime(2025, 5, 11, 15, tzinfo=UTC)  # Monday midnight KST
VETO = "live_watch_buy_submission_veto"


@pytest.fixture
def db():
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    engine.dispose()


def item(db, *, mode="live", day=MONDAY, **overrides):
    plan = ExecutionPlan(
        external_plan_id=f"plan-{len(db.new)}", mode=mode, source="kai-trading-core",
        strategy_run_id="run", market_date=day,
    )
    fields = dict(
        symbol="005930", side="buy", intent="watch_buy", decision_agent_name="signal-decider",
        decision_snapshot_id="43", decision_run_id="run", provider="kis", venue="kis",
        asset_class="stock", risk_context={"market": "KRX", "exchange": "KRX", "currency": "KRW"},
    )
    row = ExecutionPlanItem(plan=plan, **(fields | overrides))
    db.add(row)
    return row


def audit(db, row, *, at=START, event=VETO, **summary):
    db.add(ExecutionPlanItemAudit(
        plan_item=row, event_type=event, source="intraday_target_stop_monitor",
        summary={"reason": "market_breadth_risk_off", "skipped_quantity": 12345, **summary},
        payload={"account": "must remain private"}, error_message="private", occurred_at=at,
    ))


def test_export_joins_live_krx_target_day_and_projects_only_bounded_evidence(db):
    row = item(db)
    audit(db, row, at=START + timedelta(seconds=12))
    audit(db, row)
    audit(db, row, at=START - timedelta(microseconds=1))
    audit(db, row, at=START + timedelta(days=1))
    for overrides in (
        {"mode": "paper"}, {"side": "sell"}, {"provider": "alpaca"}, {"venue": "NXT"},
        {"risk_context": {"market": "US", "exchange": "NAS", "currency": "USD"}},
        {"decision_run_id": "another-run"}, {"decision_agent_name": "other"},
    ):
        audit(db, item(db, **overrides))
    db.commit()

    report = generate_weekly_monitor_audits(db, week_start=MONDAY)
    digest = report.pop("content_sha256")
    assert report == {
        "schema_version": "weekly-monitor-audits-v1", "runtime_mode": "live",
        "week_start": "2025-05-12", "rows": [{
            "decision_snapshot_id": "43", "decision_agent_name": "signal-decider",
            "symbol": "005930", "market_date": "2025-05-12", "event_type": VETO,
            "reason_code": "market_breadth_risk_off", "count": 2,
            "event_times": ["2025-05-12T00:00:00+09:00", "2025-05-12T00:00:12+09:00"],
            "first_at": "2025-05-12T00:00:00+09:00", "last_at": "2025-05-12T00:00:12+09:00",
        }],
    }
    assert digest == hashlib.sha256(json.dumps(report, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def test_preserve_interleaved_authority_events_and_same_time_retries(db):
    row = item(db)
    for seconds in (15, 0, 9, 9):
        audit(db, row, at=START + timedelta(seconds=seconds), event="core_buy_authority_blocked")
    audit(db, row, at=START + timedelta(seconds=8, microseconds=1), event="core_buy_authority_recovered")
    db.commit()

    report = generate_weekly_monitor_audits(db, week_start=MONDAY)
    blocked, recovered = report["rows"]
    assert blocked["event_type"] == "core_buy_authority_blocked"
    assert blocked["count"] == 4
    assert blocked["event_times"] == [
        "2025-05-12T00:00:00+09:00", "2025-05-12T00:00:09+09:00",
        "2025-05-12T00:00:09+09:00", "2025-05-12T00:00:15+09:00",
    ]
    assert recovered["event_type"] == "core_buy_authority_recovered"
    assert recovered["event_times"] == ["2025-05-12T00:00:08.000001+09:00"]
    for group in report["rows"]:
        assert group["count"] == len(group["event_times"])
        assert group["first_at"] == group["event_times"][0]
        assert group["last_at"] == group["event_times"][-1]


def test_shadow_late_gate_is_distinct_and_untrusted_codes_are_never_published(db):
    row = item(db, day=MONDAY + timedelta(days=4))
    end = START + timedelta(days=5)
    for mode in ("shadow", "block"):
        audit(db, row, at=end - timedelta(seconds=1), event="watch_buy_late_entry_gate",
              mode=mode, reason="late_entry_cutoff")
    audit(db, row, at=end - timedelta(seconds=1), reason="secret_12345")
    audit(db, row, at=end)
    audit(db, row, at=end - timedelta(seconds=1), event="secret_12345")
    db.commit()
    rows = generate_weekly_monitor_audits(db, week_start=MONDAY)["rows"]
    assert [r["reason_code"] for r in rows] == [None, "late_entry_cutoff", "shadow_late_entry_cutoff"]
    assert all(r["market_date"] == "2025-05-16" and r["count"] == 1 for r in rows)


@pytest.mark.parametrize("start", [MONDAY + timedelta(days=1), date(2125, 1, 1)])
def test_reject_incomplete_or_misaligned_weeks(db, start):
    with pytest.raises(ValueError, match="Monday"):
        generate_weekly_monitor_audits(db, week_start=start)


def test_refuse_partial_results_when_event_cap_is_hit(db, monkeypatch):
    row = item(db)
    audit(db, row)
    audit(db, row)
    db.commit()
    monkeypatch.setattr("scripts.export_weekly_monitor_audits.MAX_EVENTS", 1)
    with pytest.raises(ValueError, match="limit exceeded"):
        generate_weekly_monitor_audits(db, week_start=MONDAY)


def test_output_is_private_and_cannot_replace_an_existing_snapshot(tmp_path):
    from scripts.export_weekly_monitor_audits import save_snapshot

    dest = tmp_path / "report.json"
    save_snapshot(dest, {"rows": []})
    assert dest.stat().st_mode & 0o777 == 0o600
    with pytest.raises(FileExistsError):
        save_snapshot(dest, {"rows": [{"count": 2}]})
    assert json.loads(dest.read_text()) == {"rows": []}
    assert list(tmp_path.iterdir()) == [dest]


def test_account_gate_is_a_distinct_audit_from_same_symbol_veto(db):
    audit(db, item(db), event="account_drawdown_new_buy_blocked",
          gate_name="daily_total_asset_drawdown_pct", reason="private account detail")
    audit(db, item(db, decision_snapshot_id="44", decision_agent_name="short-term-decider"))
    db.commit()

    rows = generate_weekly_monitor_audits(db, week_start=MONDAY)["rows"]
    assert [(r["decision_snapshot_id"], r["reason_code"]) for r in rows] == [
        ("43", "daily_total_asset_drawdown_pct"), ("44", "market_breadth_risk_off"),
    ]


@pytest.mark.parametrize("mode", ["paper", "live"])
def test_cli_refuses_non_service_database_before_opening_it(tmp_path, mode):
    import subprocess
    import sys
    from pathlib import Path

    output = tmp_path / "report.json"
    db_path = tmp_path / "db.sqlite"
    process = subprocess.run(
        [sys.executable, str(Path(__file__).resolve().parents[1] / "scripts/export_weekly_monitor_audits.py"),
         "--week-start", MONDAY.isoformat(), "--output", str(output)],
        env={"KAI_EXEC_RUNTIME_MODE": mode, "KAI_EXEC_DATABASE_URL": f"sqlite:///{db_path}"},
        capture_output=True, text=True,
    )
    assert process.returncode == 2
    assert "requires the live KIS service" in process.stderr
    assert not db_path.exists() and not output.exists()


def test_invalid_short_code_cannot_enter_krx_export(db):
    audit(db, item(db, symbol="ABCDEF"))
    db.commit()
    with pytest.raises(ValueError, match="identity"):
        generate_weekly_monitor_audits(db, week_start=MONDAY)
