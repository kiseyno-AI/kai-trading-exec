#!/usr/bin/env python3
"""Summarize stored live KRX buy audits for a completed target week."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import tempfile
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from sqlalchemy import and_, case, func, or_, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

API_ROOT = str(Path(__file__).resolve().parents[1] / "apps" / "api")
if API_ROOT not in sys.path:
    sys.path.insert(0, API_ROOT)

from app.core.config import load_settings
from app.db.session import create_db_engine
from app.models.runtime import ExecutionPlan as Plan, ExecutionPlanItem as Item, ExecutionPlanItemAudit as Audit
from app.services.account_drawdown_gate import BLOCK_EVENT_TYPE
from app.services.monitoring import (
    BLOCKED_WATCH_BUY_APPROVAL_REASONS,
    RETRYABLE_WATCH_BUY_APPROVAL_REASONS,
)

KST = ZoneInfo("Asia/Seoul")
MAX_EVENTS = 100_000
EVENTS = {
    "live_watch_buy_submission_veto", "watch_buy_core_market_regime_capped",
    "watch_buy_safe_quantity_capped", "watch_buy_late_entry_gate",
    "core_buy_authority_blocked", "core_buy_authority_recovered", "core_quantity_revision",
    "core_activation_pending", "core_activation_confirmed", "core_decision_revoked",
    "legacy_core_authority_quarantined", "execution_plan_item_status_transition",
    "contract_breadth_restored", "core_contract_quarantined", "core_revocation_manual_review",
    BLOCK_EVENT_TYPE, "account_drawdown_recovery_observed", "account_drawdown_recovery_reset",
    "account_drawdown_recovery_released", "account_drawdown_gate_disabled_release",
}
REASONS = BLOCKED_WATCH_BUY_APPROVAL_REASONS | RETRYABLE_WATCH_BUY_APPROVAL_REASONS | {
    "market_breadth_stale", "max_safe_quantity_cap", "live_market_buy_authority_blocked",
    "exec_contract_quarantined", "policy_scope_changed", "account_drawdown_snapshot_unavailable",
    "daily_total_asset_drawdown_pct", "daily_total_asset_drawdown_krw",
    "weekly_total_asset_drawdown_pct", "unrealized_portfolio_loss_krw",
    "unrealized_portfolio_loss_pct", "severe_holding_unrealized_loss_pct",
    "severe_holding_unrealized_loss_krw",
}


def generate_weekly_monitor_audits(db: Session, *, week_start: date) -> dict:
    if week_start.weekday() or datetime.now(KST).date() < week_start + timedelta(days=5):
        raise ValueError("expected Monday of a completed KST trading week")

    # Authority updates can be recorded on prior plans long after their own session.
    starts = [datetime.combine(week_start + timedelta(days=n), time.min, KST) for n in range(5)]
    statement = (
        select(
            Item.decision_snapshot_id, Item.decision_agent_name, Item.symbol, Plan.market_date,
            Audit.event_type, Audit.occurred_at,
            case(
                (Audit.event_type == BLOCK_EVENT_TYPE, Audit.summary["gate_name"].as_string()),
                (Audit.event_type.in_(("core_decision_revoked", "core_revocation_manual_review")),
                 Audit.summary["reason_code"].as_string()),
                (Audit.event_type.in_(("live_watch_buy_submission_veto", "watch_buy_safe_quantity_capped",
                                       "watch_buy_core_market_regime_capped")),
                 Audit.summary["reason"].as_string()),
            ).label("reason_code"),
            Audit.summary["mode"].as_string().label("gate_mode"),
        )
        .select_from(Audit)
        .join(Item, Item.id == Audit.execution_plan_item_id)
        .join(Plan, Plan.id == Item.execution_plan_id)
        .where(
            Plan.mode == "live", Plan.source == "kai-trading-core",
            Plan.strategy_run_id == Item.decision_run_id, func.trim(Item.decision_run_id) != "",
            Item.side == "buy", Item.provider == "kis", Item.asset_class == "stock",
            Item.venue.in_(("kis", "KRX")), Item.risk_context["exchange"].as_string() == "KRX",
            Item.risk_context["market"].as_string() == "KRX",
            Item.risk_context["currency"].as_string() == "KRW",
            Item.decision_agent_name.in_(("signal-decider", "short-term-decider")),
            Audit.event_type.in_(EVENTS),
            or_(*(and_(
                Plan.market_date == start.date(),
                Audit.occurred_at >= start.astimezone(UTC),
                Audit.occurred_at < (start + timedelta(days=1)).astimezone(UTC),
            ) for start in starts)),
        )
        .limit(MAX_EVENTS + 1)
    )
    groups: dict[tuple[date, str, str, str, str, str], dict] = {}
    for index, event in enumerate(db.execute(statement), 1):
        if index > MAX_EVENTS:
            raise ValueError("weekly audit event limit exceeded")
        if (not re.fullmatch(r"[1-9][0-9]{0,18}", event.decision_snapshot_id or "")
                or not re.fullmatch(r"[0-9]{4}[0-9A-Z]{2}", event.symbol)):
            raise ValueError("invalid KRX audit identity")
        code = event.reason_code if event.reason_code in REASONS else None
        if event.event_type == "watch_buy_late_entry_gate":
            code = {"shadow": "shadow_late_entry_cutoff", "block": "late_entry_cutoff"}.get(event.gate_mode)
        stamp = event.occurred_at
        if stamp.tzinfo is None:  # SQLite fixtures store UTC without its offset.
            stamp = stamp.replace(tzinfo=UTC)
        at = stamp.astimezone(KST).isoformat()
        key = (event.market_date, event.decision_snapshot_id, event.decision_agent_name,
               event.symbol, event.event_type, code or "")
        row = groups.setdefault(key, {
            "market_date": event.market_date.isoformat(), "decision_snapshot_id": event.decision_snapshot_id,
            "decision_agent_name": event.decision_agent_name, "symbol": event.symbol,
            "event_type": event.event_type, "reason_code": code,
            "event_times": [],
        })
        row["event_times"].append(at)
    for row in groups.values():
        # All timestamps share the same KST offset. Equal stamps can be separate attempts.
        times = row["event_times"]
        times.sort()
        row.update(count=len(times), first_at=times[0], last_at=times[-1])
    result = {
        "schema_version": "weekly-monitor-audits-v1", "runtime_mode": "live",
        "week_start": week_start.isoformat(), "rows": [groups[key] for key in sorted(groups)],
    }
    canonical = json.dumps(result, sort_keys=True, separators=(",", ":"), allow_nan=False)
    result["content_sha256"] = hashlib.sha256(canonical.encode()).hexdigest()
    return result


def save_snapshot(path: Path, report: dict) -> None:
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, encoding="utf-8") as output:
        json.dump(report, output, sort_keys=True, allow_nan=False)
        output.flush()
        os.fsync(output.fileno())
        os.link(output.name, path)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--week-start", required=True, type=date.fromisoformat)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    try:
        settings = load_settings()
        if (settings.runtime_mode != "live" or settings.runtime_broker_provider != "kis"
                or make_url(settings.database_url).get_backend_name() != "postgresql"):
            parser.error("requires the live KIS service environment with an explicit PostgreSQL URL")
        engine = create_db_engine(settings)
        try:
            with Session(engine, autoflush=False) as db:
                db.execute(text("SET TRANSACTION READ ONLY"))
                db.execute(text("SET LOCAL statement_timeout='15s'"))
                db.execute(text("SET LOCAL lock_timeout='1s'"))
                report = generate_weekly_monitor_audits(db, week_start=args.week_start)
        finally:
            engine.dispose()
        save_snapshot(args.output, report)
    except FileExistsError:
        parser.exit(1, "refusing to replace an existing snapshot\n")
    except Exception as exc:
        # Settings and database exceptions may include private values.
        parser.exit(1, f"weekly monitor audit export failed ({type(exc).__name__})\n")


if __name__ == "__main__":
    main()
