"""Journal the native KRX handoff. This module never submits or authorizes orders."""

from datetime import UTC, datetime
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.api.schemas.execution import PlaceOrderRequest
from app.broker.base import BrokerOrderPlacement
from app.broker.kis import KIS_ORDER_CASH_PATH, _transaction_id
from app.core.config import Settings
from app.core.krx_hours import KST
from app.models.runtime import BrokerOrder, BrokerOrderEvent, ExecutionPlanItem
from app.services.execution_account_route import configured_kis_account_reference
from app.services.four_account import four_account_scope
from app.services.four_origin import FourApproval, _compare_plan, _native_plan
from app.services.four_reconcile import check_receipt_sequence, reconcile_four_receipt
from app.services.position_identity import build_position_identity, execution_scope_payload
from app.services.runtime_transitions import apply_broker_order_status

_SOURCE = "kai-four-model"


def record_submission(*, db: Session, settings: Settings, command: PlaceOrderRequest, now: datetime) -> str:
    """Persist the already verified claim. Caller must commit before touching the adapter."""
    from app.services.broker_orders import _merge_order_request_metadata, _order_command_payload

    if not command.execution_plan_item_id:
        raise ValueError("missing_four_item")
    item = db.get(ExecutionPlanItem, command.execution_plan_item_id, populate_existing=True, with_for_update=True)
    origin = (command.metadata or {}).get("four_origin")
    if (not item or not item.plan or item.plan.items != [item] or item.jobs or item.broker_orders
            or settings.runtime_broker_provider != "kis" or not configured_kis_account_reference(settings)
            or not isinstance(origin, dict) or origin.get("account_scope") != four_account_scope(settings)
            or origin.get("mode") != settings.runtime_mode or origin.get("key") != command.idempotency_key
            or now.utcoffset() is None or item.plan.market_date != now.astimezone(KST).date()
            or db.scalar(select(BrokerOrder.id).where(
                BrokerOrder.mode == settings.runtime_mode, BrokerOrder.idempotency_key == command.idempotency_key,
            ))):
        raise ValueError("unavailable_four_submission")
    try:
        fields = {k: origin[k] for k in FourApproval.model_fields}
        row = {
            **command.model_dump(), "key": command.idempotency_key, "strategy": origin["strategy"],
            "lot": origin["lot"], "metadata": origin,
        }
        expected = _native_plan(settings, row, fields)
        _compare_plan(item, expected, submitted=False)
        start, end = (datetime.fromisoformat(fields[k]) for k in ("approved_at", "expires_at"))
        if expected.command != command or not start <= now < end:
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise ValueError("unverified_four_submission") from None

    scope = execution_scope_payload(
        identity=build_position_identity(settings=settings, provider="kis", exchange="KRX"),
        venue="KRX", asset_class="stock",
    )
    snapshot = _order_command_payload(command)
    metadata = _merge_order_request_metadata(
        base={"original_command": snapshot, "final_broker_command": snapshot},
        command=command, request_source=_SOURCE, canonical_execution_scope=scope,
    )
    order = BrokerOrder(
        plan_item=item, broker_name="kis", mode=settings.runtime_mode, idempotency_key=command.idempotency_key,
        symbol=command.symbol, side=command.side, quantity=command.quantity, limit_price=command.limit_price,
        venue="KRX", asset_class="stock", status="submission_pending", request_metadata=metadata,
    )
    order.events.append(BrokerOrderEvent(
        event_type="submit_requested", event_source="submission", normalized_status=order.status,
        request_payload=snapshot, observed_at=now.astimezone(UTC),
    ))
    db.add(order)
    db.flush()
    return order.id


def _valid_ack(settings: Settings, order: BrokerOrder, ack: BrokerOrderPlacement) -> bool:
    try:
        number, req = ack.broker_order_id, ack.request_payload
        return bool(
            isinstance(number, str) and number.isascii() and number.isdigit() and len(number) <= 128
            and number.strip("0") and ack.normalized_status == "submitted"
            and ack.response_metadata["status_code"] == 200 and ack.response_payload["rt_cd"] == "0"
            and ack.response_payload["output"]["ODNO"] == number
            and ack.request_metadata["provider"] == "kis" and ack.request_metadata["endpoint"] == KIS_ORDER_CASH_PATH
            and ack.request_metadata["tr_id"] == _transaction_id(order.mode, order.side)
            and req["CANO"] == settings.kis_account_number and req["ACNT_PRDT_CD"] == settings.kis_account_product_code
            and req["PDNO"] == order.symbol and req["EXCG_ID_DVSN_CD"] == "KRX"
            and req["SLL_TYPE"] == ("01" if order.side == "sell" else "") and req["ORD_DVSN"] == "00"
            and req["ORD_QTY"] == str(order.quantity) and order.limit_price is not None
            and req["ORD_UNPR"] == str(int(order.limit_price))
            and ack.submitted_at and ack.submitted_at.utcoffset() is not None
            and ack.observed_at.utcoffset() is not None and ack.submitted_at <= ack.observed_at
            and order.plan_item and ack.submitted_at.astimezone(KST).date() == order.plan_item.plan.market_date
        )
    except (KeyError, TypeError, AttributeError, ValueError, ArithmeticError):
        return False


def record_outcome(
    *, db: Session, settings: Settings, order_id: str, ack: BrokerOrderPlacement | None = None, uncertain: bool = False,
) -> bool:
    """Caller commits both positive and unknown outcomes. Never replay an uncertain send."""
    order = db.get(BrokerOrder, order_id, populate_existing=True, with_for_update=True)
    if (not order or order.mode != settings.runtime_mode or order.broker_name != "kis"
            or settings.runtime_broker_provider != "kis" or not order.plan_item
            or order.plan_item.plan.source != _SOURCE
            or not order.request_metadata or order.request_metadata.get("trusted_order_origin") != _SOURCE
            or order.request_metadata["metadata"]["four_origin"]["account_scope"] != four_account_scope(settings)):
        raise ValueError("wrong_four_order")
    if uncertain or not isinstance(ack, BrokerOrderPlacement) or not _valid_ack(settings, order, ack):
        ack = None
    target = "submitted" if ack else "manual_review_required"
    if order.status != "submission_pending":
        if order.status == target and order.broker_order_id == (ack.broker_order_id if ack else None):
            return ack is not None
        raise ValueError("conflicting_four_outcome")
    apply_broker_order_status(order=order, status=target)
    if ack and ack.submitted_at:
        order.broker_order_id = ack.broker_order_id
        order.submitted_at = ack.submitted_at.astimezone(UTC)
    else:
        order.last_error_classification = "submit_outcome_unknown"
        order.last_error_retryable = False
    order.events.append(BrokerOrderEvent(
        event_type="submit_acknowledged" if ack else "submit_outcome_unknown",
        event_source="submission", normalized_status=target, error_classification=order.last_error_classification,
        observed_at=ack.observed_at.astimezone(UTC) if ack else datetime.now(UTC),
    ))
    return ack is not None


def reconcile_submission(*, db: Session, settings: Settings, ledger_path: Path, key: str, result: dict) -> dict:
    """Replay an authoritative cumulative receipt after a restart, including delayed fees."""
    row = reconcile_four_receipt(db=db, settings=settings, ledger_path=ledger_path, key=key, result=result)
    observed = datetime.fromisoformat(result["observed_at"]).astimezone(UTC)
    status = "submitted" if result["status"] == "accepted" else result["status"]
    with db.begin():
        order = db.scalar(select(BrokerOrder).where(
            BrokerOrder.mode == settings.runtime_mode, BrokerOrder.idempotency_key == key,
            BrokerOrder.broker_name == "kis", BrokerOrder.broker_order_id == result["broker_order_id"],
            BrokerOrder.request_metadata["metadata"]["four_origin"]["account_scope"].as_string()
            == four_account_scope(settings),
        ).with_for_update().execution_options(populate_existing=True))
        if not order:
            raise ValueError("missing_four_submission")
        check_receipt_sequence(order, observed, status)
        # A daily cumulative observation is not a per-fill execution. Synthetic
        # trades would duplicate later exact evidence and prevent fee release.
        payload = {
            "filled_quantity": row["filled_qty"], "filled_value": row["filled_value"],
            "fees_provisional": row["fees_provisional"], "fees_krw": row["fees"] if not row["fees_provisional"] else None,
        }
        identity = f"four:{order.id}:{status}:{row['filled_qty']}:{payload['fees_krw']}"
        event_id = str(uuid5(NAMESPACE_URL, identity))
        order.last_broker_sync_at = observed
        if not db.get(BrokerOrderEvent, event_id):
            apply_broker_order_status(order=order, status=status)
            db.add(BrokerOrderEvent(
                id=event_id, broker_order_pk=order.id, event_type="four_reconcile_result",
                event_source="reconciliation", normalized_status=status, observed_at=observed, payload=payload,
            ))
    return row
