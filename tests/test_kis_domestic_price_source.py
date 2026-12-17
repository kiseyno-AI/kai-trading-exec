from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, cast
from unittest.mock import Mock

import pytest
from app.broker.kis import JsonHttpResponse, KisBrokerAdapter
from app.core.config import Settings
from app.models.runtime import BrokerOrder
from app.services.execution_fill_repair import analyze_execution_fill_repairs


def _reconcile(**prices: str) -> dict:
    row = {
        "odno": "0033196600",
        "pdno": "005930",
        "excg_id_dvsn_cd": "KRX",
        "sll_buy_dvsn_cd": "02",
        "ord_qty": "4",
        "tot_ccld_qty": "3",
        "rmn_qty": "1",
        "ord_unpr": "72000",
        "ord_dt": "20260513",
        "ord_tmd": "090501",
        "ord_st_dvsn_cd_name": "부분체결",
        **prices,
    }
    http = Mock()
    http.get_json.return_value = JsonHttpResponse(
        status_code=200,
        headers={"tr_cont": "D"},
        payload={"rt_cd": "0", "output1": [row]},
    )
    adapter = KisBrokerAdapter(
        settings=Settings(
            runtime_mode="paper",
            kis_app_key="test",
            kis_app_secret="test",
            kis_account_number="12345678",
            kis_account_product_code="01",
        ),
        http_client=http,
    )
    result = adapter.reconcile_order(
        "test",
        "0033196600",
        submitted_at=datetime(2026, 5, 13, tzinfo=UTC),
        expected_symbol="005930",
    )
    assert result is not None
    assert result["filled_quantity"] == 3
    return result


def test_reconciliation_never_prices_fills_at_order_limit() -> None:
    result = _reconcile()
    assert result["average_fill_price"] is None
    assert result["payload"]["order"]["ord_unpr"] == "72000"


@pytest.mark.parametrize("prices", [{}, {"avg_prvs": "71033"}])
def test_reconciliation_preserves_amount_over_rounded_average(prices: dict) -> None:
    result = _reconcile(tot_ccld_amt="213100", **prices)
    assert result["average_fill_price"] == Decimal(213100) / 3


@pytest.mark.parametrize("missing", ["", "  "])
def test_only_absent_consideration_permits_independent_average(missing: str) -> None:
    assert _reconcile(tot_ccld_amt=missing, avg_prvs="71000")["average_fill_price"] == Decimal("71000")
    assert _reconcile(tot_ccld_amt=missing)["average_fill_price"] is None


@pytest.mark.parametrize("amount", ["-1", "0", "213000.5", "invalid", "NaN", "210000"])
def test_reconciliation_does_not_price_invalid_or_conflicting_totals(
    amount: str,
) -> None:
    result = _reconcile(tot_ccld_amt=amount, avg_prvs="71000")
    assert result["average_fill_price"] is None


@pytest.mark.parametrize(
    ("details", "expected"),
    [
        ({}, None),
        ({"tot_ccld_amt": "", "avg_prvs": "71000"}, "71000.0000"),
        ({"tot_ccld_amt": "0", "avg_prvs": "71000"}, None),
        ({"tot_ccld_amt": "213100", "avg_prvs": "71033"}, "71033.3333"),
        ({"tot_ccld_amt": "213100", "avg_prvs": "70000"}, None),
        ({"tot_ccld_amt": "NaN", "avg_prvs": "71000"}, None),
        ({"tot_ccld_amt": "213100", "quote_notional": "213200"}, None),
        ({"tot_ccld_amt": "213100", "filled_quantity": "3", "tot_ccld_qty": "2"}, None),
    ],
)
@pytest.mark.parametrize("venue", ["kis", "krx", None])
def test_repair_uses_same_domestic_price_evidence(
    venue: str | None,
    details: dict[str, str],
    expected: str | None,
) -> None:
    order = BrokerOrder(
        id="test",
        broker_name="kis",
        venue=venue,
        mode="paper",
        status="filled",
        symbol="005930",
        side="buy",
        quantity=3,
        raw_broker_payload={
            "order": {
                "tot_ccld_qty": "3",
                "ord_unpr": "72000",
                "filled_at": "2026-05-13T00:05:03+00:00",
                **details,
            },
        },
    )
    db = Mock()
    db.scalars.return_value.all.side_effect = [[order], [], [], []]
    report = analyze_execution_fill_repairs(db=db, runtime_mode="paper")
    items = cast(list[dict[str, Any]], report["missing_filled_orders"])
    proposed = items[0]["proposed_fills"]
    if expected is None:
        assert proposed == []
    else:
        assert proposed[0]["price"] == expected
        assert proposed[0].get("quote_notional") == (details.get("tot_ccld_amt") or None)


@pytest.mark.parametrize(
    "prices",
    [
        {"tot_ccld_amt": "1e1000000"},
        {"tot_ccld_amt": "213000", "avg_prvs": "NaN"},
        {"tot_ccld_amt": "213000", "avg_prvs": "71000", "avg_pric": "69000"},
        {"avg_prvs": "71000", "avg_upr": "73000"},
        {"trd_prc": "71000"},
    ],
)
def test_reconciliation_rejects_unverified_cumulative_price(prices: dict) -> None:
    assert _reconcile(**prices)["average_fill_price"] is None
