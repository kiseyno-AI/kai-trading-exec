from datetime import UTC, datetime
from decimal import Decimal

import pytest
from app.db.base import Base
from app.models.runtime import (
    BrokerOrder,
    ExecutionFill,
    ExecutionPosition,
    RuntimeRemediationEvent,
)
from app.services.legacy_kis_fill_prices import reconcile_prices
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session


@pytest.fixture
def legacy():
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine) as db:
        order = BrokerOrder(
            id="order",
            broker_order_id="002",
            broker_name="kis",
            mode="live",
            status="filled",
            side="buy",
            symbol="000123",
            limit_price=105,
            quantity=3,
            idempotency_key="old",
            raw_broker_payload={
                "order": {
                    "odno": "002",
                    "pdno": "000123",
                    "sll_buy_dvsn_cd": "02",
                    "ord_dvsn_cd": "00",
                    "ord_dt": "20260518",
                    "ord_tmd": "100000",
                    "ord_qty": "3",
                    "ord_unpr": "105",
                    "tot_ccld_qty": "3",
                    "tot_ccld_amt": "301",
                    "avg_prvs": "100",
                }
            },
        )
        fill = ExecutionFill(
            id="fill",
            broker_order=order,
            symbol=order.symbol,
            side="buy",
            quantity=3,
            price=105,
            filled_at=datetime(2026, 5, 18, 1, tzinfo=UTC),
            payload={
                "symbol": order.symbol,
                "side": "buy",
                "price": "105",
                "quantity": 3,
            },
        )
        db.add(fill)
        db.commit()
        row = {
            "fill_id": fill.id,
            "broker_order_pk": order.id,
            "broker_order_id": "002",
            "symbol": fill.symbol,
            "side": fill.side,
            "trade_day": "2026-05-18",
            "quantity": 3,
            "old_price": "105",
            "price": "100.3333",
            "amount": "301",
            "filled_at": "2026-05-18T10:00:00+09:00",
            "old_payload": fill.payload,
            "old_updated_at": fill.updated_at.isoformat(),
        }
        yield db, fill, row


def test_repair_only_changes_proven_price_and_amount(legacy):
    db, fill, row = legacy
    assert reconcile_prices(db, [row], apply=False) == 1
    assert fill.price == 105 and not db.dirty
    assert reconcile_prices(db, [row], apply=True) == 1
    db.commit()
    assert fill.price == Decimal("100.3333") and fill.quote_notional == 301
    assert fill.payload == {**row["old_payload"], "price": "100.3333"}
    assert fill.broker_order.limit_price == 105
    assert reconcile_prices(db, [row], apply=True) == 0
    assert len(db.scalars(select(RuntimeRemediationEvent)).all()) == 1


@pytest.mark.parametrize(
    "bad",
    [
        "identity",
        "duplicate",
        "partial",
        "amount",
        "position",
        "side",
        "old",
        "stale",
        "new",
        "key",
        "unknown",
        "split",
    ],
)
def test_refuse_unproven_scope(legacy, bad):
    db, fill, row = legacy
    rows = [row]
    if bad == "identity":
        row["broker_order_id"] = "003"
    elif bad == "duplicate":
        rows.append(row)
    elif bad == "partial":
        fill.broker_order.quantity = 5
    elif bad == "amount":
        row["amount"] = "300"
    elif bad == "position":
        db.add(ExecutionPosition(symbol=fill.symbol, mode="live", quantity=1))
    elif bad == "side":
        fill.broker_order.side = "sell"
    elif bad == "old":
        row["old_price"] = "104"
    elif bad == "stale":
        row["old_updated_at"] = "2025-01-01T00:00:00"
    elif bad == "new":
        row["price"] = "100"
    elif bad == "key":
        fill.idempotency_key = "existing"
    elif bad == "unknown":
        row["fill_id"] = "absent"
    elif bad == "split":
        db.add(
            ExecutionFill(
                broker_order=fill.broker_order,
                symbol=fill.symbol,
                side="buy",
                price=105,
                quantity=1,
                filled_at=fill.filled_at,
            )
        )
    db.commit()
    with pytest.raises(ValueError):
        reconcile_prices(db, rows, apply=True)
    db.rollback()
    assert fill.price == 105
