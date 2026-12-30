"""Persist a quarantined proposal for inspection. No order authorization or submission."""

from collections.abc import Callable
from datetime import datetime
from pathlib import Path

from sqlalchemy.orm import Session

from app.core.config import Settings
from app.models.runtime import ExecutionPlanItem
from app.services.account_drawdown_recovery import recovery_account_fingerprint
from app.services.four_dispatch import four_execution_gaps
from app.services.four_ledger import FourLedger
from app.services.four_origin import FourApproval, build_four_origin, verify_four_origin


def stage_four_origin(
    *, settings: Settings, db: Session, ledger_path: Path, key: str, now: datetime,
    read_approval: Callable[..., FourApproval | None] | None = None,
) -> str:
    """Caller owns the transaction. Never overwrite a changed plan or create a job."""
    if db.new or db.dirty or db.deleted:
        raise ValueError("uncommitted_session")
    proposal = build_four_origin(settings=settings, ledger_path=ledger_path, key=key,
                                 now=now, read_approval=read_approval)
    item_id = proposal.plan.items[0].id
    ledger = FourLedger(ledger_path, account_scope=recovery_account_fingerprint(settings),
                        mode=settings.runtime_mode)
    # sqlite3 legacy transaction mode does not issue BEGIN on the first SAVEPOINT.
    connection = db.connection()
    if connection.dialect.name == "sqlite" and not connection.connection.in_transaction:
        connection.exec_driver_sql("BEGIN")
    with db.begin_nested():
        if not db.get(ExecutionPlanItem, item_id, populate_existing=True):
            db.add(proposal.plan)
            db.flush()
        item = db.get(ExecutionPlanItem, item_id, populate_existing=True)
        if item is None:
            raise ValueError("plan_missing")
        verify_four_origin(settings=settings, ledger_path=ledger_path, key=key, item=item,
                           now=now, read_approval=read_approval)
        row = ledger.order(key)
        if not row or row["state"] != "reserved" or row["broker_id"]:
            raise ValueError("reservation_unavailable")
        gaps = four_execution_gaps(settings, db, row, item_id, now)
        if gaps != ["contract_quarantined"]:
            raise ValueError("runtime_rejected_staging", tuple(gaps))
    return item_id
