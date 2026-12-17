"""One-off correction for single-row KIS orders affected by the old limit fallback."""

from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from zoneinfo import ZoneInfo

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.runtime import (
    BrokerOrder,
    ExecutionFill,
    ExecutionPosition,
    RuntimeRemediationEvent,
)

_KST = ZoneInfo("Asia/Seoul")
_KIND = "legacy_kis_limit_as_fill"
# First affected order through the date of the KIS average-price parser fix.
_FIRST_DAY, _LAST_DAY = "20260515", "20260608"


def _instant(value: datetime) -> datetime:
    return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)


def _check(
    row: dict, order: BrokerOrder, fill: ExecutionFill
) -> tuple[Decimal, Decimal]:
    source = (order.raw_broker_payload or {}).get("order", {})
    old = row["old_payload"]
    at = _instant(fill.filled_at).astimezone(_KST)
    quantity = fill.quantity
    amount = Decimal(source["tot_ccld_amt"])
    limit = Decimal(source["ord_unpr"])
    if not quantity or quantity <= 0 or not amount.is_finite() or amount <= 0:
        raise ValueError("Invalid broker totals")
    average = amount / quantity
    price = average.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
    if not (
        order.broker_name == "kis"
        and order.mode == "live"
        and order.status == "filled"
        and order.id == fill.broker_order_pk == row["broker_order_pk"]
        and order.broker_order_id
        and order.broker_order_id == source["odno"] == row["broker_order_id"]
        and order.symbol
        == fill.symbol
        == old["symbol"]
        == row["symbol"]
        == source["pdno"]
        and len(order.symbol) == 6
        and order.symbol.isdigit()
        and order.side == fill.side == old["side"] == row["side"]
        and {"buy": "02", "sell": "01"}.get(order.side) == source["sll_buy_dvsn_cd"]
        and source["ord_dvsn_cd"] == "00"
        and at.isoformat() == row["filled_at"]
        and at.date().isoformat() == row["trade_day"]
        and _FIRST_DAY <= source["ord_dt"] <= _LAST_DAY
        and at.strftime("%Y%m%d%H%M%S") == source["ord_dt"] + source["ord_tmd"]
        and quantity
        == order.quantity
        == row["quantity"]
        == Decimal(str(old["quantity"]))
        and quantity == Decimal(source["ord_qty"]) == Decimal(source["tot_ccld_qty"])
        and limit
        == order.limit_price
        == Decimal(row["old_price"])
        == Decimal(str(old["price"]))
        and amount == amount.to_integral_value() == Decimal(row["amount"])
        and Decimal(source["avg_prvs"]) == int(average)
        and price == Decimal(row["price"])
        and price > 0
        and (
            (order.side == "buy" and price < limit)
            or (order.side == "sell" and price > limit)
        )
        and fill.idempotency_key is None
        and fill.broker_fill_id is None
        and fill.base_quantity is None
        and fill.settlement_currency in (None, "KRW")
        and not old.keys()
        - {"price", "quantity", "symbol", "side", "broker_fill_id", "filled_at"}
        and old.get("broker_fill_id") is None
    ):
        raise ValueError("Not a proven legacy price fallback")
    return price, amount


def reconcile_prices(db: Session, rows: list[dict], *, apply: bool, plan_sha256: str | None = None) -> int:
    """Validate the entire before-image before staging changes in the caller's transaction."""
    by_order = {r["broker_order_pk"]: r for r in rows}
    if (
        not rows
        or len(rows) != len(by_order)
        or len({r["fill_id"] for r in rows}) != len(rows)
    ):
        raise ValueError("Expected distinct orders and fills")

    orders = (
        select(BrokerOrder).where(BrokerOrder.id.in_(by_order)).order_by(BrokerOrder.id)
    )
    fills = (
        select(ExecutionFill)
        .where(ExecutionFill.broker_order_pk.in_(by_order))
        .order_by(ExecutionFill.broker_order_pk)
    )
    if apply:
        orders = orders.with_for_update()
        fills = fills.with_for_update()
    selected = db.scalars(orders).all()
    actual = db.scalars(fills).all()
    if len(selected) != len(rows) or len(actual) != len(rows):
        raise ValueError("Missing or split order")
    if db.scalar(
        select(ExecutionPosition.id)
        .where(
            ExecutionPosition.symbol.in_({o.symbol for o in selected}),
            ExecutionPosition.mode == "live",
            (ExecutionPosition.quantity != 0) | (ExecutionPosition.base_quantity != 0),
        )
        .limit(1)
    ):
        raise ValueError("Open inventory in correction scope")
    done = set(
        db.scalars(
            select(RuntimeRemediationEvent.subject_id).where(
                RuntimeRemediationEvent.candidate_type == _KIND,
                RuntimeRemediationEvent.mode == "live",
                RuntimeRemediationEvent.outcome == "applied",
                RuntimeRemediationEvent.subject_id.in_({r["fill_id"] for r in rows}),
            )
        )
    )
    pending = []
    for order, fill in zip(selected, actual, strict=True):
        row = by_order[order.id]
        if fill.id != row["fill_id"]:
            raise ValueError("Unexpected fill")
        price, amount = _check(row, order, fill)
        payload = dict(row["old_payload"], price=str(price))
        if fill.id in done:
            if (fill.price, fill.quote_notional, fill.payload) != (
                price,
                amount,
                payload,
            ):
                raise ValueError("Changed after correction")
            continue
        if (
            fill.price != order.limit_price
            or fill.payload != row["old_payload"]
            or fill.quote_notional is not None
            or _instant(fill.updated_at)
            != _instant(datetime.fromisoformat(row["old_updated_at"]))
        ):
            raise ValueError("Stale before-image")
        pending.append((fill, price, amount, payload))
    if apply:
        for fill, price, amount, payload in pending:
            db.add(
                RuntimeRemediationEvent(
                    mode="live",
                    candidate_type=_KIND,
                    candidate_key=fill.id,
                    subject_id=fill.id,
                    outcome="applied",
                    actor="operator",
                    reason="Verified single-fill KIS execution amount",
                    evidence_summary={
                        "before": str(fill.price),
                        "after": str(price),
                        "source": "tot_ccld_amt",
                        "plan_sha256": plan_sha256,
                    },
                )
            )
            fill.price, fill.quote_notional, fill.payload = price, amount, payload
        db.flush()
    return len(pending)
