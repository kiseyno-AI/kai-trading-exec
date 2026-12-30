"""Read-only settlement evidence for an already bound FourLedger order.

Only pass a fresh, server-obtained KIS reconciliation result. The order row proves
shares and gross KRW independently of cost attribution. A provisional result is
never a zero-fee receipt. Keep proceeds unavailable, retain protection for the
confirmed shares, and do not pass it to FourLedger.apply as a completed settlement.
"""
import logging
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

from sqlalchemy import and_, select
from sqlalchemy.orm import Session

from app.broker.kis import (
    KIS_DAILY_CCLD_PATH,
    _daily_ccld_period_division,
    _daily_ccld_transaction_id,
    _normalize_reconcile_order,
    _reconcile_order_params,
)
from app.core.config import Settings
from app.core.krx_hours import KST
from app.models.runtime import BrokerOrder, ExecutionFill, RuntimeRemediationEvent
from app.services.account_drawdown_recovery import recovery_account_fingerprint
from app.services.execution_account_route import configured_kis_account_reference
from app.services.execution_fill_economics_import import (
    _ECONOMICS_IMPORT_OUTCOME,
    ECONOMICS_IMPORT_CANDIDATE_TYPE,
    _binding_event_matches_record,
    _exact_cost,
    _external_provenance_candidate_key,
    _persisted_import_matches_record,
)
from app.services.four_origin import four_reservation_digest
from app.services.position_identity import (
    build_position_identity,
    execution_scope_payload,
    stable_account_scope_hmac_key,
)

_logger = logging.getLogger(__name__)
# The adapter timestamps a query at request start on this same host. This bound
# applies to the query, so a fresh lookup can settle a prior trading session.
_MAX_QUERY_AGE = timedelta(seconds=30)


@dataclass(frozen=True)
class FourSettlement:
    """Apply cumulative totals. Share and reusable cash deltas are informational."""
    key: str
    broker_id: str
    filled_qty: int
    filled_value: int
    shares_delta: int
    fee_krw: Decimal | None
    tax_krw: Decimal | None
    reusable_proceeds_krw: int
    cancelled: bool

    @property
    def fees(self) -> int | None:
        if self.fee_krw is None or self.tax_krw is None:
            return None
        return int(self.fee_krw + self.tax_krw)

    @property
    def cash_provisional(self) -> bool:
        return self.fees is None


def _whole(value: object) -> int:
    if type(value) not in (int, str) or not re.fullmatch(r"[0-9]{1,19}(?:[.]0+)?", str(value)):
        raise ValueError("invalid KIS amount")
    amount = int(Decimal(value))
    if amount >= 2**63:
        raise ValueError("invalid KIS amount")
    return amount


def _bound_order(db: Session, settings: Settings, row: dict, day: date, number: str):
    order = db.execute(select(
        BrokerOrder.id, BrokerOrder.submitted_at, BrokerOrder.request_metadata,
    ).where(
        BrokerOrder.mode == settings.runtime_mode, BrokerOrder.idempotency_key == row["key"],
        BrokerOrder.broker_order_id == number, BrokerOrder.broker_name == "kis",
        BrokerOrder.venue == "KRX", BrokerOrder.asset_class == "stock",
        BrokerOrder.symbol == row["symbol"], BrokerOrder.side == row["side"],
        BrokerOrder.quantity == row["quantity"], BrokerOrder.limit_price == row["limit_price"],
    )).one_or_none()
    if not order or not order.submitted_at or not isinstance(order.request_metadata, dict):
        raise ValueError("missing bound Four order")
    submitted = order.submitted_at
    if submitted.tzinfo is None:  # SQLite stores UTC without an offset.
        submitted = submitted.replace(tzinfo=UTC)
    scope = execution_scope_payload(
        identity=build_position_identity(settings=settings, provider="kis", exchange="KRX"),
        venue="KRX", asset_class="stock",
    )
    meta = order.request_metadata
    origin = meta["metadata"]["four_origin"]
    if (submitted.astimezone(KST).date() != day or meta.get("execution_scope") != scope
            or origin["schema_version"] != "four_origin.v1" or origin["mode"] != settings.runtime_mode
            or origin["strategy"] != row["strategy"] or origin["lot"] != row["lot"]
            or origin["session"] != row["metadata"]["session"]
            or origin["key"] != row["key"] or origin["account_scope"] != recovery_account_fingerprint(settings)
            or origin["reservation_digest"] != four_reservation_digest(row)):
        raise ValueError("unverified Four order origin")
    return order.id, submitted


def _exact_charges(
    db: Session, mode: str, pk: str, number: str, row: dict, qty: int, gross: int,
    submitted: datetime, observed: datetime,
) -> tuple[Decimal, Decimal] | None:
    """Use the audited per-fill importer only. An aggregate or a gap proves no rate."""
    f, audit = ExecutionFill, RuntimeRemediationEvent
    # ExecutionFill has no mode field. Its FK targets the exact primary key
    # selected by mode in _bound_order. The independent audit is mode-bound too.
    query = select(
        f.id, f.broker_fill_id, f.symbol, f.side, f.quantity, f.price, f.quote_notional,
        f.filled_at, f.payload, f.transaction_cost, f.transaction_cost_source,
        f.transaction_cost_coverage, f.settlement_currency, f.base_quantity,
        audit.subject_id, audit.candidate_key, audit.evidence_summary,
    ).select_from(f).outerjoin(audit, and_(
        audit.subject_id == f.id, audit.mode == mode, audit.candidate_type == ECONOMICS_IMPORT_CANDIDATE_TYPE,
        audit.outcome == _ECONOMICS_IMPORT_OUTCOME,
    )).where(f.broker_order_pk == pk)
    units, value, fee_total, tax_total = 0, Decimal(0), Decimal(0), Decimal(0)
    seen = set()
    for fill in db.execute(query):
        payload, ident = fill.payload, fill.broker_fill_id
        at = fill.filled_at if fill.filled_at.tzinfo else fill.filled_at.replace(tzinfo=UTC)
        if (not ident or not ident.strip() or ident in seen or ident.startswith(f"{number}:cumulative:")
                or not isinstance(payload, dict) or payload.get("price_derivation") == "cumulative_notional_delta"
                or payload.get("source") == "operator_fill_evidence_repair" or payload.get("synthetic")
                or "cumulative_quantity" in payload
                or payload.get("fill_time_precision") != "exact" or not submitted <= at <= observed
                or at.astimezone(KST).date() != submitted.astimezone(KST).date()
                or fill.quantity <= 0 or fill.price <= 0 or fill.base_quantity is not None
                or fill.price != fill.price.to_integral_value()
                or (fill.side == "buy" and fill.price > row["limit_price"])
                or (fill.side == "sell" and fill.price < row["limit_price"])
                or (fill.quote_notional is not None and fill.quote_notional != fill.quantity * fill.price)
                or fill.symbol != row["symbol"] or fill.side != row["side"]
                or fill.settlement_currency != "KRW" or payload.get("settlement_currency_conflict")
                or fill.transaction_cost_coverage != "complete"
                or fill.transaction_cost_source != "broker_economics_import:fee+tax"):
            return None
        seen.add(ident)
        imported = payload.get("broker_economics_import")
        if not isinstance(imported, dict) or not isinstance(fill.evidence_summary, dict):
            return None
        record = {
            "broker_order_id": number, "broker_fill_id": ident, "broker_name": "kis",
            "symbol": row["symbol"], "side": row["side"], "scope": "per_fill", "settlement_currency": "KRW",
            **{k: imported.get(k) for k in ("source_reference", "broker_record_id", "fee", "tax")},
        }
        fee, tax = _exact_cost(record["fee"]), _exact_cost(record["tax"])
        if (fee is None or tax is None or fee + tax != fill.transaction_cost
                or not _binding_event_matches_record(fill, record=record, base=record, execution_fill_id=fill.id)
                or not _persisted_import_matches_record(payload, record=record)
                or fill.candidate_key != _external_provenance_candidate_key(record)
                or imported.get("external_provenance_sha256") != fill.candidate_key
                or fill.evidence_summary.get("external_provenance_sha256") != fill.candidate_key
                or fill.evidence_summary.get("identity_match_count") != 1
                or fill.evidence_summary.get("fills_fabricated") != 0
                or not imported.get("record_sha256")
                or imported["record_sha256"] != fill.evidence_summary.get("record_sha256")
                or fill.evidence_summary.get("aggregate_allocation_performed") is not False):
            return None
        units += fill.quantity
        value += fill.quantity * fill.price
        fee_total += fee
        tax_total += tax
    cost = fee_total + tax_total
    if (not units or units != qty or value != gross or cost != cost.to_integral_value()
            or not row["fees"] <= cost <= gross):
        return None
    return fee_total, tax_total


def verified_four_settlement(*, db: Session, settings: Settings, row: dict, result: dict) -> FourSettlement:
    """Reject unbound receipts. Missing cost evidence withholds cash, not share facts."""
    if (settings.runtime_broker_provider != "kis" or not configured_kis_account_reference(settings)
            or not stable_account_scope_hmac_key(settings)):
        raise ValueError("unverified KIS account")
    try:
        with db.no_autoflush:
            provisional = row["fees_provisional"]
            if type(provisional) is not bool:
                raise ValueError("invalid Four settlement flag")
            day = date.fromisoformat(row["metadata"]["session"])
            number = result["broker_order_id"]
            request = result["request_metadata"]
            if (not isinstance(number, str) or not number or row["broker_id"] != f"{day:%Y%m%d}:KRX:{number}"
                    or result["provider"] != "kis" or request["provider"] != "kis"
                    or request["endpoint"] != KIS_DAILY_CCLD_PATH or result["response_metadata"]["status_code"] != 200
                    or result["status"] not in {"filled", "partially_filled", "open", "canceled", "rejected", "accepted"}):
                raise ValueError("unverified KIS receipt")
            pk, submitted = _bound_order(db, settings, row, day, number)
            raw = result["payload"]["order"]
            observed = datetime.fromisoformat(result["observed_at"])
            if not timedelta(0) <= datetime.now(UTC) - observed <= _MAX_QUERY_AGE:
                raise ValueError("invalid KIS observation time")
            period = _daily_ccld_period_division(submitted_at=submitted, observed_at=observed)
            if (request["tr_id"] != _daily_ccld_transaction_id(settings.runtime_mode, period_division=period)
                    or request["params"] != _reconcile_order_params(
                        settings, number, observed, submitted_at=submitted, expected_symbol=row["symbol"],
                    )):
                raise ValueError("unverified KIS reconciliation scope")
            verified = _normalize_reconcile_order(
                {"output1": [raw]}, number, observed_at=observed, expected_symbol=row["symbol"],
                expected_submitted_date=day, expected_exchange="KRX",
            )
            qty = _whole(raw["tot_ccld_qty"])
            gross = _whole(raw["tot_ccld_amt"])
            delta = qty - row["filled_qty"]
            amount = gross - row["filled_value"]
            buying = row["side"] == "buy"
            if (observed < submitted or not verified or (qty and verified["average_fill_price"] is None)
                    or result["symbol"] != row["symbol"] or verified["status"] != result["status"]
                    or any(type(result[k]) is not int or result[k] != verified[k]
                           for k in ("requested_quantity", "remaining_quantity", "filled_quantity"))
                    or qty != result["filled_quantity"] or result["requested_quantity"] != row["quantity"]
                    or _whole(raw["rmn_qty"]) != result["remaining_quantity"]
                    or _whole(raw["ord_qty"]) != row["quantity"] or _whole(raw["ord_unpr"]) != row["limit_price"]
                    or raw["sll_buy_dvsn_cd"] != ("02" if buying else "01")
                    or delta < 0 or amount < delta or (not delta and amount)
                    or (buying and amount > delta * row["limit_price"])
                    or (not buying and amount < delta * row["limit_price"])):
                raise ValueError("inconsistent KIS cumulative totals")
            cancelled = result["status"] in {"canceled", "rejected"}
            if cancelled:
                field = "cnc_cfrm_qty" if result["status"] == "canceled" else "rjct_qty"
                # The adapter also checks cncl_yn if a nonzero quantity is present.
                if qty >= row["quantity"] or _whole(raw[field]) != row["quantity"] - qty:
                    raise ValueError("unconfirmed KIS remainder")
            try:
                costs = _exact_charges(db, settings.runtime_mode, pk, number, row, qty, gross, submitted, observed)
            except (ArithmeticError, AttributeError, TypeError, ValueError) as exc:
                # Keep confirmed shares protectable without logging account data.
                _logger.warning("four_settlement_cost_evidence_invalid error=%s", type(exc).__name__)
                costs = None
            fee, tax = costs or (None, None)
            proceeds = 0
            if not buying and costs is not None:
                # The book withholds the entire provisional sale. Once cleared,
                # subsequent partial receipts contribute only their net delta.
                prior_credit = 0 if provisional else row["filled_value"] - row["fees"]
                proceeds = max(0, gross - int(sum(costs)) - prior_credit)
            return FourSettlement(row["key"], row["broker_id"], qty, gross, delta if buying else -delta,
                                  fee, tax, proceeds, cancelled)
    except (AttributeError, KeyError, TypeError, ArithmeticError, ValueError):
        raise ValueError("invalid KIS settlement evidence") from None
