"""Post-submit reconciliation only. Never dispatch or grant order authority."""

from datetime import UTC, date, datetime
from pathlib import Path

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.config import Settings
from app.models.runtime import BrokerOrder
from app.services.four_account import four_account_scope
from app.services.four_execution import apply_receipt, receipt_totals
from app.services.four_ledger import FourLedger
from app.services.four_origin import check_submitted_four_origin
from app.services.four_settlement import verified_four_settlement


def check_receipt_sequence(order: BrokerOrder, observed: datetime, status: str) -> None:
    previous = order.last_broker_sync_at
    if previous and observed < (previous if previous.tzinfo else previous.replace(tzinfo=UTC)):
        raise ValueError("stale_four_receipt")
    if order.status in {"filled", "canceled", "rejected"} and order.status != status:
        raise ValueError("conflicting_terminal_receipt")


def reconcile_four_receipt(
    *, settings: Settings, db: Session, ledger_path: Path, key: str, result: dict,
) -> dict:
    """Apply a fresh server-side KIS result against a committed Exec order."""
    if db.in_transaction():
        raise ValueError("uncommitted_session")
    ledger = FourLedger(ledger_path, account_scope=four_account_scope(settings), mode=settings.runtime_mode)
    row = ledger.order(key)
    if not row:
        raise ValueError("reservation_missing")
    day = date.fromisoformat(row["metadata"]["session"])
    ledger.require_family("stock" if row["strategy"] in ("short", "signal") else "etf", session=day)
    with db.begin():
        # Cached plans may survive commit even if another writer changed an item.
        db.expire_all()
        order = db.scalar(select(BrokerOrder).where(
            BrokerOrder.mode == settings.runtime_mode,
            BrokerOrder.idempotency_key == key,
            BrokerOrder.request_metadata["metadata"]["four_origin"]["account_scope"].as_string()
            == four_account_scope(settings),
        ))
        if not order or not order.broker_order_id:
            raise ValueError("missing_broker_order")
        needs_binding = row["broker_id"] is None
        if needs_binding:
            if row["state"] != "unknown":
                raise ValueError("unclaimed_reservation")
            row["broker_id"] = f"{day:%Y%m%d}:KRX:{order.broker_order_id}"
        proof = verified_four_settlement(db=db, settings=settings, row=row, result=result)
        check_receipt_sequence(order, datetime.fromisoformat(result["observed_at"]), result["status"])
        try:
            check_submitted_four_origin(settings=settings, row=row, order=order)
        except (KeyError, TypeError, AttributeError, ValueError):
            raise ValueError("unverified_four_plan") from None
    if needs_binding:
        receipt_totals(row, result)
        ledger.bind(key, proof.broker_id)
    return apply_receipt(ledger, key, result, fees=proof.fees)
