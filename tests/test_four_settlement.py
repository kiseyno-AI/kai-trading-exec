from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import patch

import pytest
import test_four_origin
from app.broker.kis import KisBrokerAdapter
from app.db.base import Base
from app.models.runtime import BrokerOrder, ExecutionFill, RuntimeRemediationEvent
from app.services.broker_orders import _merge_order_request_metadata
from app.services.execution_fill_economics_import import (
    EXECUTION_FILL_ECONOMICS_IMPORT_VERSION,
    apply_execution_fill_economics_import,
)
from app.services.four_execution import apply_receipt, reserve_exit
from app.services.four_origin import build_four_origin, four_inventory_digest
from app.services.four_settlement import verified_four_settlement
from app.services.position_identity import (
    build_position_identity,
    execution_scope_payload,
)
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session
from test_broker_auth import RecordingHttpClient
from test_four_execution import NOW, book, entry, fill

account = test_four_origin.account


@pytest.fixture(autouse=True)
def settlement_clock():
    with patch("app.services.four_settlement.datetime", wraps=datetime) as clock:
        clock.now.return_value = NOW.astimezone(UTC)
        yield clock


@pytest.fixture
def db():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    engine.dispose()


def submitted(db, simulation, side="buy"):
    settings, ledger, _ = simulation
    if side == "sell":
        key, receipt = fill(ledger)
        apply_receipt(ledger, key, receipt, fees=10)
        row = reserve_exit(ledger, key, book(9700), now=NOW)
    else:
        row = entry(ledger)
    assert row is not None
    approval = test_four_origin.approved(simulation, row, inventory_digest=four_inventory_digest(row, ledger.orders()))
    origin = build_four_origin(**approval)
    command = origin.command
    scope = execution_scope_payload(
        identity=build_position_identity(settings=settings, provider="kis", exchange="KRX"),
        venue="KRX", asset_class="stock",
    )
    order = BrokerOrder(
        id="local-order", plan_item=origin.plan.items[0], broker_name="kis", mode=settings.runtime_mode,
        idempotency_key=command.idempotency_key, broker_order_id="00007", submitted_at=NOW.astimezone(UTC),
        symbol=command.symbol, side=side, status="filled", quantity=10, limit_price=command.limit_price,
        asset_class="stock", venue="KRX",
        request_metadata=_merge_order_request_metadata(
            base={}, command=command, request_source="kai-four-model", canonical_execution_scope=scope,
        ),
    )
    db.add(order)
    db.commit()
    ledger.bind(row["key"], "20270104:KRX:00007")
    client = RecordingHttpClient({"rt_cd": "0", "output1": [{
        "ord_dt": "20270104", "odno": "00007", "excg_id_dvsn_cd": "KRX",
        "pdno": "005930", "sll_buy_dvsn_cd": "02" if side == "buy" else "01",
        "ord_qty": "10", "rmn_qty": "0", "tot_ccld_qty": "10",
        "ord_unpr": str(row["limit_price"]), "tot_ccld_amt": "99995", "avg_prvs": "10000",
    }]})
    adapter = KisBrokerAdapter(settings=settings, http_client=client)
    with patch.object(adapter, "_configured") as config, patch("app.broker.kis.datetime") as clock:
        clock.now.return_value = NOW.astimezone(UTC)
        config.return_value.api_base_url = "https://offline.invalid"
        result = adapter.reconcile_order("offline", "00007", expected_symbol=row["symbol"], submitted_at=NOW)
    return {"db": db, "settings": settings, "row": ledger.order(row["key"]), "result": result}


def import_costs(args, parts=(("1", "0"), ("2", "5"))):
    db = args["db"]
    order = db.get(BrokerOrder, "local-order")
    records = []
    for index, (fee, tax) in enumerate(parts):
        broker_fill_id = f"execution-{index}"
        db.add(ExecutionFill(
            broker_order=order, broker_fill_id=broker_fill_id, symbol=order.symbol, side=order.side,
            quantity=5, price=Decimal(9999 + index), filled_at=NOW.astimezone(UTC), payload={"fill_time_precision": "exact"},
        ))
        records.append({
            "source_reference": "broker-statement", "broker_record_id": f"statement-{index}",
            "broker_name": "kis", "broker_order_id": order.broker_order_id, "broker_fill_id": broker_fill_id,
            "symbol": order.symbol, "side": order.side, "scope": "per_fill", "settlement_currency": "KRW",
            "fee": fee, "tax": tax,
        })
    db.commit()
    outcome = apply_execution_fill_economics_import(
        db=db, runtime_mode=order.mode, actor="test", reason="offline settlement fixture",
        document={"schema_version": EXECUTION_FILL_ECONOMICS_IMPORT_VERSION, "records": records},
    )
    summary = outcome["summary"]
    assert isinstance(summary, dict) and summary["applied_record_count"] == len(parts)
    db.commit()


@pytest.mark.parametrize("side", ["buy", "sell"])
def test_authoritative_shares_survive_missing_charges_but_no_sale_cash_is_released(db, account, side):
    args = submitted(db, account, side)
    proof = verified_four_settlement(**args)
    assert proof.filled_qty == 10 and proof.filled_value == 99995
    assert proof.shares_delta == (10 if side == "buy" else -10)
    assert proof.cash_provisional and proof.fees is None
    assert proof.reusable_proceeds_krw == 0
    assert account[1].order(args["row"]["key"]) == args["row"]
    assert not db.new and not db.dirty


@pytest.mark.parametrize("side", ["buy", "sell"])
def test_delayed_charges_apply_once_to_the_persisted_book(db, account, side):
    args = submitted(db, account, side)
    ledger = account[1]
    key = args["row"]["key"]

    def settle():
        args["row"] = ledger.order(key)
        proof = verified_four_settlement(**args)
        return ledger.apply(key, proof.broker_id, filled_qty=proof.filled_qty,
                            filled_value=proof.filled_value, fees=proof.fees, cancelled=proof.cancelled)

    assert settle()["fees_provisional"]
    assert ledger.snapshot("short")["available"] == 0
    if side == "buy":
        sale = reserve_exit(ledger, key, book(9700), now=NOW)
        assert sale is not None and sale["quantity"] == 10
    import_costs(args)
    row = settle()
    available = ledger.snapshot("short")["available"]
    assert not row["fees_provisional"] and row["fees"] == 8 and available > 0
    assert settle() == row
    assert ledger.snapshot("short")["available"] == available


@pytest.mark.parametrize("parts,expected", [
    ((("1", "0"), ("2", "5")), (3, 5)),
    ((("0", "0"), ("0", "0")), (0, 0)),
])
def test_only_complete_audited_costs_release_net_proceeds(db, account, parts, expected):
    args = submitted(db, account, "sell")
    import_costs(args, parts)
    proof = verified_four_settlement(**args)
    assert (proof.fee_krw, proof.tax_krw) == expected
    assert not proof.cash_provisional and proof.fees == sum(expected)
    assert proof.reusable_proceeds_krw == 99995 - sum(expected)
    assert proof == verified_four_settlement(**args)


@pytest.mark.parametrize("invalid", [
    "source", "cumulative", "time", "fee", "tax", "currency", "scope", "audit", "amount",
    "uncovered", "ambiguous", "mismatched_record", "fractional", "id",
])
def test_unattributable_cost_is_provisional_but_stock_facts_remain(db, account, invalid):
    args = submitted(db, account, "sell")
    import_costs(args, (("1.5", "0"), ("2", "5")) if invalid == "fractional" else (("1", "0"), ("2", "5")))
    part = db.scalars(select(ExecutionFill)).first()
    event = db.scalars(select(RuntimeRemediationEvent).where(RuntimeRemediationEvent.subject_id == part.id)).one()
    if invalid == "audit":
        db.delete(event)
    elif invalid == "id":
        part.broker_fill_id = None
    elif invalid == "amount":
        part.price += 1
    elif invalid == "currency":
        part.settlement_currency = "USD"
    elif invalid == "uncovered":
        part.transaction_cost_coverage = "partial"
    elif invalid in ("fee", "tax", "scope"):
        imp = {**part.payload["broker_economics_import"], invalid: None}
        part.payload = {**part.payload, "broker_economics_import": imp}
    elif invalid == "source":
        part.payload = {**part.payload, "source": "operator_fill_evidence_repair"}
    elif invalid == "cumulative":
        part.payload = {**part.payload, "price_derivation": "cumulative_notional_delta"}
    elif invalid == "time":
        part.payload = {**part.payload, "fill_time_precision": "observed_upper_bound"}
    elif invalid == "ambiguous":
        event.evidence_summary = {**event.evidence_summary, "identity_match_count": 2}
    elif invalid == "mismatched_record":
        event.evidence_summary = {**event.evidence_summary, "broker_order_id": "different"}
    db.commit()
    proof = verified_four_settlement(**args)
    assert proof.cash_provisional and proof.fees is None
    assert proof.shares_delta == -10 and proof.reusable_proceeds_krw == 0


@pytest.mark.parametrize("section,field,value", [
    ("params", "CANO", "other"), ("request", "tr_id", "TTTC0081R"), ("request", "endpoint", "other"),
    ("result", "provider", "other"), ("result", "broker_order_id", "other"), ("result", "remaining_quantity", False),
    ("order", "ord_dt", "20270105"), ("order", "pdno", "000660"), ("order", "sll_buy_dvsn_cd", "01"),
    ("order", "ord_unpr", "9000"), ("order", "ord_qty", "9"), ("order", "avg_prvs", "9000"),
    ("order", "tot_ccld_amt", None), ("order", "tot_ccld_amt", "99995.1"), ("order", "rmn_qty", None),
    ("order", "excg_id_dvsn_cd", "NXT"), ("row", "lot", "wrong"),
])
def test_unverified_identity_or_total_rejected_before_credit(db, account, section, field, value):
    args = submitted(db, account)
    result = args["result"]
    sections = {
        "row": args["row"], "result": result, "order": result["payload"]["order"],
        "request": result["request_metadata"], "params": result["request_metadata"]["params"],
    }
    sections[section][field] = value
    with pytest.raises(ValueError):
        verified_four_settlement(**args)


def test_partial_settlement_replay_cannot_release_proceeds_twice(db, account):
    args = submitted(db, account, "sell")
    import_costs(args, (("1", "0"),))
    assert verified_four_settlement(**args).cash_provisional
    result = args["result"]
    result.update(filled_quantity=5, remaining_quantity=5, status="partially_filled")
    result["payload"]["order"].update(tot_ccld_qty="5", rmn_qty="5", tot_ccld_amt="49995", avg_prvs="9999")
    proof = verified_four_settlement(**args)
    assert proof.shares_delta == -5 and proof.reusable_proceeds_krw == 49994
    updated = apply_receipt(account[1], proof.key, result, fees=proof.fees)
    args["row"] = {"fees_provisional": False, **updated}
    replay = verified_four_settlement(**args)
    assert replay.shares_delta == replay.reusable_proceeds_krw == 0


def test_late_cost_evidence_unlocks_only_held_proceeds_without_reselling(db, account):
    args = submitted(db, account, "sell")
    gross = verified_four_settlement(**args)
    args["row"].update(
        state="filled", filled_qty=gross.filled_qty, filled_value=gross.filled_value, fees_provisional=True,
    )
    assert verified_four_settlement(**args).reusable_proceeds_krw == 0
    import_costs(args)
    cleared = verified_four_settlement(**args)
    assert cleared.shares_delta == 0 and cleared.fees == 8
    assert cleared.reusable_proceeds_krw == 99987
    args["row"].update(fees_provisional=False, fees=cleared.fees)
    assert verified_four_settlement(**args).reusable_proceeds_krw == 0


@pytest.mark.parametrize("status", ["canceled", "rejected"])
def test_zero_remaining_does_not_itself_prove_a_cancellation_or_rejection(db, account, status):
    args = submitted(db, account)
    result, raw = args["result"], args["result"]["payload"]["order"]
    result.update(filled_quantity=0, status=status)
    raw.update(tot_ccld_qty="0", tot_ccld_amt="0", avg_prvs="0", ord_sts_name=status)
    with pytest.raises(ValueError):
        verified_four_settlement(**args)
    if status == "canceled":
        raw.update(cncl_yn="Y", cnc_cfrm_qty="10")
    else:
        raw.update(cncl_yn="N", rjct_qty="10")
    proof = verified_four_settlement(**args)
    assert proof.cancelled and proof.shares_delta == proof.reusable_proceeds_krw == 0


def test_partial_cancel_retains_confirmed_shares_without_clearing_charges(db, account):
    args = submitted(db, account)
    result, raw = args["result"], args["result"]["payload"]["order"]
    result.update(filled_quantity=5, status="canceled")
    raw.update(tot_ccld_qty="5", tot_ccld_amt="49995", avg_prvs="9999", cncl_yn="Y", cnc_cfrm_qty="5")
    proof = verified_four_settlement(**args)
    assert proof.cancelled and proof.shares_delta == 5 and proof.fees is None


@pytest.mark.parametrize("age", [-1, 31])
def test_replay_cannot_clear_a_hold_from_stale_or_future_observation(db, account, settlement_clock, age):
    args = submitted(db, account, "sell")
    import_costs(args)
    args["row"].update(state="filled", filled_qty=10, filled_value=99995, fees_provisional=True)
    settlement_clock.now.return_value = NOW + timedelta(seconds=age)
    with pytest.raises(ValueError):
        verified_four_settlement(**args)


def test_recent_query_for_a_past_session_can_still_confirm_late_charges(db, account, settlement_clock):
    args = submitted(db, account, "sell")
    import_costs(args)
    later = NOW + timedelta(days=1)
    args["result"]["observed_at"] = later.isoformat()
    settlement_clock.now.return_value = later + timedelta(seconds=30)
    assert verified_four_settlement(**args).fees == 8


@pytest.mark.parametrize("value", ["missing", None, 1, "false"])
def test_missing_or_ambiguous_hold_status_cannot_be_assumed_settled(db, account, value):
    args = submitted(db, account, "sell")
    import_costs(args)
    args["row"].update(state="filled", filled_qty=10, filled_value=99995, fees_provisional=value)
    if value == "missing":
        del args["row"]["fees_provisional"]
    with pytest.raises(ValueError):
        verified_four_settlement(**args)


def test_unexpected_charge_schema_error_is_observable_and_preserves_protection(db, account, caplog):
    args = submitted(db, account)
    with patch("app.services.four_settlement._exact_charges", side_effect=TypeError("private raw data")):
        proof = verified_four_settlement(**args)
    assert proof.shares_delta == 10 and proof.fees is None
    assert "four_settlement_cost_evidence_invalid" in caplog.text
    assert "TypeError" in caplog.text and "private raw data" not in caplog.text
