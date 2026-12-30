"""Exercise the native order journal with real SQLAlchemy and offline KIS responses."""

from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import pytest
import test_four_reconcile as fixture
from app.broker.base import BrokerOrderPlacementRequest
from app.broker.kis import KisBrokerAdapter
from app.models.runtime import BrokerOrder
from app.services import four_submission as journal
from app.services import reconciliation
from app.services.four_origin import build_four_origin
from sqlalchemy import select
from test_broker_auth import RecordingHttpClient
from test_four_execution import NOW, entry
from test_four_origin import approved

raw_account = fixture.raw_account
account = fixture.account
db = fixture.db
settlement_clock = fixture.settlement_clock


@pytest.fixture
def submission(db, account):
    settings, ledger, _ = account
    row = entry(ledger)
    origin = build_four_origin(**approved(account, row))
    db.add(origin.plan)
    db.commit()
    assert ledger.claim_submission(row["key"], now=NOW)
    return dict(db=db, settings=settings, command=origin.command, now=NOW)


def test_submission_records_one_intent_and_leaves_transaction_to_caller(submission, db):
    journal.record_submission(**submission)
    db.rollback()
    assert db.scalar(select(BrokerOrder)) is None
    pk = journal.record_submission(**submission)
    db.commit()
    order = db.get(BrokerOrder, pk)
    assert order.status == "submission_pending" and order.broker_order_id is None
    assert order.request_metadata["original_command"] == submission["command"].model_dump(mode="json")
    assert [e.event_type for e in order.events] == ["submit_requested"]
    with pytest.raises(ValueError):
        journal.record_submission(**submission)


@pytest.fixture
def broker(submission):
    client = RecordingHttpClient(
        {"rt_cd": "0", "output": {"ODNO": "00007"}, "msg1": "sensitive response"},
        get_response={"rt_cd": "0", "output1": [{
            "ord_dt": "20270104", "odno": "00007", "excg_id_dvsn_cd": "KRX",
            "pdno": "005930", "sll_buy_dvsn_cd": "02", "ord_qty": "10", "rmn_qty": "0",
            "tot_ccld_qty": "10", "ord_unpr": "10000", "tot_ccld_amt": "99995", "avg_prvs": "10000",
        }]},
    )
    transport = submission["settings"].model_copy(update={"runtime_mode": "paper"})
    adapter = KisBrokerAdapter(settings=transport, http_client=client)
    with patch.object(adapter, "_configured") as config, patch("app.broker.kis.datetime", wraps=datetime) as clock:
        clock.now.return_value = NOW.astimezone(UTC)
        config.return_value.api_base_url = "https://offline.invalid"
        yield adapter


@pytest.fixture
def pending(submission, db, broker):
    pk = journal.record_submission(**submission)
    db.commit()
    request = BrokerOrderPlacementRequest(**submission["command"].model_dump(exclude={"metadata"}))
    ack = broker.place_order("offline", request)
    return dict(db=db, settings=submission["settings"], order_id=pk, ack=ack)


def test_acknowledgement_is_stored_without_broker_transport_data(pending, db):
    assert journal.record_outcome(**pending)
    db.commit()
    assert journal.record_outcome(**pending)
    db.commit()
    order = db.get(BrokerOrder, pending["order_id"])
    assert order.status == "submitted" and order.broker_order_id == "00007"
    assert order.raw_broker_payload is None and order.response_metadata is None
    assert {e.event_type for e in order.events} == {"submit_requested", "submit_acknowledged"}
    audit = repr([order.request_metadata, *(vars(e) for e in order.events)])
    assert "12345678" not in audit and "sensitive response" not in audit


@pytest.mark.parametrize("fault", ["timeout", "account", "terms", "rejected", "number"])
def test_ambiguous_outcome_requires_review_and_cannot_trigger_resubmission(pending, db, fault):
    ack = pending["ack"]
    if fault == "timeout":
        pending.update(ack=None, uncertain=True)
    elif fault == "account":
        ack.request_payload["CANO"] = "87654321"
    elif fault == "terms":
        ack.request_payload["ORD_QTY"] = "9"
    elif fault == "rejected":
        ack.response_payload["rt_cd"] = "1"
    elif fault == "number":
        ack.response_payload["output"]["ODNO"] = "00008"
    assert not journal.record_outcome(**pending)
    db.commit()
    order = db.get(BrokerOrder, pending["order_id"])
    assert order.status == "manual_review_required" and order.broker_order_id is None
    assert order.last_error_classification == "submit_outcome_unknown"
    assert not order.last_error_retryable


def test_cumulative_evidence_updates_the_order_once_without_synthesizing_executions(
    pending, db, broker, account, settlement_clock,
):
    assert journal.record_outcome(**pending)
    db.commit()
    result = broker.reconcile_order("offline", "00007", expected_symbol="005930", submitted_at=NOW)
    key = account[1].orders()[0]["key"]
    args = dict(db=db, settings=account[0], ledger_path=account[2], key=key, result=result)
    row = journal.reconcile_submission(**args)
    assert journal.reconcile_submission(**args) == row
    later = NOW.astimezone(UTC) + timedelta(seconds=1)
    settlement_clock.now.return_value = later
    result["observed_at"] = later.isoformat()
    assert journal.reconcile_submission(**args) == row
    order = db.get(BrokerOrder, pending["order_id"])
    assert order.status == row["state"] == "filled" and not order.fills
    assert order.last_broker_sync_at.replace(tzinfo=UTC) == later
    event, = [e for e in order.events if e.event_type == "four_reconcile_result"]
    assert event.payload["filled_value"] == 99_995 and event.payload["filled_quantity"] == 10
    assert event.payload["fees_provisional"] is True


def test_generic_reconciliation_skips_native_orders_and_keeps_ordinary_orders(pending, db, broker):
    journal.record_outcome(**pending)
    order = db.get(BrokerOrder, pending["order_id"])
    order.submitted_at = datetime(2020, 1, 1, tzinfo=UTC)
    db.add(BrokerOrder(
        symbol="000660", side="buy", broker_name="kis", mode="mock", status="submitted",
        broker_order_id="00008", idempotency_key="ordinary", submitted_at=order.submitted_at,
    ))
    db.commit()
    args = dict(db=db, settings=pending["settings"], adapter=broker)
    with patch.object(broker, "authenticate", side_effect=AssertionError("unexpected authentication")):
        direct = reconciliation.reconcile_broker_order(order=order, **args)
        assert direct["status_code"] == 409 and not direct["status_changed"]
        stale = reconciliation.reconcile_stale_nonterminal_broker_orders(dry_run=True, **args)
        assert stale["candidate_order_count"] == 1
        ordinary = reconciliation.reconcile_pending_broker_orders(**args)
        assert ordinary["candidate_order_count"] == ordinary["scope_quarantined_order_count"] == 1
    assert order.status == "submitted" and not order.fills


def test_older_receipt_cannot_settle_ledger_before_order_rejects_it(pending, db, broker, account):
    assert journal.record_outcome(**pending)
    db.commit()
    order = db.get(BrokerOrder, pending["order_id"])
    order.last_broker_sync_at = NOW.astimezone(UTC) + timedelta(seconds=1)
    db.commit()
    key = account[1].orders()[0]["key"]
    result = broker.reconcile_order("offline", "00007", expected_symbol="005930", submitted_at=NOW)
    with pytest.raises(ValueError, match="stale"):
        journal.reconcile_submission(db=db, settings=account[0], ledger_path=account[2], key=key, result=result)
    assert account[1].order(key)["state"] == "unknown"


@pytest.mark.parametrize("change", ["account", "mode", "key", "quantity", "expired"])
def test_mismatched_or_expired_command_never_enters_the_journal(db, submission, change):
    if change in ("account", "mode"):
        adjustment = {"kis_account_number": "87654321"} if change == "account" else {"runtime_mode": "paper"}
        submission["settings"] = submission["settings"].model_copy(update=adjustment)
    elif change == "expired":
        submission["now"] += timedelta(seconds=3)
    else:
        adjustment = {"idempotency_key": "another"} if change == "key" else {"quantity": 9}
        submission["command"] = submission["command"].model_copy(update=adjustment)
    with pytest.raises(ValueError):
        journal.record_submission(**submission)
    assert db.scalar(select(BrokerOrder)) is None


def test_partial_then_complete_receipt_leaves_one_audit_per_change(pending, db, broker, account):
    assert journal.record_outcome(**pending)
    db.commit()
    key = account[1].orders()[0]["key"]
    args = dict(db=db, settings=account[0], ledger_path=account[2], key=key)
    result = broker.reconcile_order("offline", "00007", expected_symbol="005930", submitted_at=NOW)
    partial = {**result, "filled_quantity": 5, "status": "partially_filled", "remaining_quantity": 5}
    partial["payload"] = {"order": {
        **result["payload"]["order"], "tot_ccld_qty": "5", "rmn_qty": "5",
        "tot_ccld_amt": "49995", "avg_prvs": "9999",
    }}
    assert journal.reconcile_submission(**args, result=partial)["state"] == "partial"
    assert db.get(BrokerOrder, pending["order_id"]).status == "partially_filled"
    db.rollback()
    assert journal.reconcile_submission(**args, result=result)["filled_qty"] == 10
    order = db.get(BrokerOrder, pending["order_id"])
    assert order.status == "filled" and len(order.events) == 4
