"""Offline KIS receipts, persisted native plans, and a real account ledger."""

from datetime import timedelta

import pytest
import test_four_settlement as settlement
from app.models.runtime import BrokerOrder, ExecutionFill
from app.services.four_account import four_account_scope
from app.services.four_execution import reserve_exit
from app.services.four_ledger import FourLedger
from app.services.four_reconcile import reconcile_four_receipt
from sqlalchemy import select
from sqlalchemy.orm import Session
from test_four_execution import NOW, book, entry

raw_account = settlement.account
db = settlement.db
settlement_clock = settlement.settlement_clock


@pytest.fixture
def account(raw_account):
    raw_account[1].initialize(2_000_000, family="stock")
    return raw_account


def _receipt(db, account, side="buy"):
    args = settlement.submitted(db, account, side)
    key = args.pop("row")["key"]
    return {**args, "key": key, "ledger_path": account[2]}


def test_confirmed_shares_stay_protectable_while_charges_are_unverified(db, account):
    args = _receipt(db, account)
    ledger = account[1]
    row = reconcile_four_receipt(**args)
    assert row["state"] == "filled" and row["fees_provisional"]
    assert row["filled_value"] == 99_995
    assert ledger.snapshot("short")["available"] == 0
    assert reserve_exit(ledger, args["key"], book(9700), now=NOW)["quantity"] == 10
    assert reconcile_four_receipt(**args) == row


def _restart(db, account):
    args = _receipt(db, account)
    # Reproduce the ledger checkpoint just after a claim and before storing the ACK.
    path = args["ledger_path"].with_suffix(".checkpoint")
    ledger = FourLedger(path, account_scope=four_account_scope(args["settings"]))
    ledger.initialize(2_000_000, family="stock")
    key = entry(ledger)["key"]
    ledger.claim_submission(key, now=NOW)
    return {**args, "ledger_path": path}, ledger


def test_restart_binds_only_after_account_and_receipt_agree(db, account):
    args, ledger = _restart(db, account)
    key = args["key"]
    params = args["result"]["request_metadata"]["params"]
    original = params["CANO"]
    params["CANO"] = "different"
    with pytest.raises(ValueError):
        reconcile_four_receipt(**args)
    assert ledger.order(key)["state"] == "unknown" and ledger.order(key)["broker_id"] is None
    params["CANO"] = original
    row = reconcile_four_receipt(**args)
    assert row["broker_id"] == "20270104:KRX:00007" and row["filled_qty"] == 10
    assert reconcile_four_receipt(**args) == row


@pytest.mark.parametrize("change", ["exchange", "id_alias"])
def test_ambiguous_raw_order_cannot_resolve_an_unknown_claim(db, account, change):
    args, ledger = _restart(db, account)
    raw = args["result"]["payload"]["order"]
    if change == "exchange":
        raw["excg_id_dvsn_cd"] = "krx"
    else:
        raw["ord_no"] = raw.pop("odno")
    with pytest.raises(ValueError):
        reconcile_four_receipt(**args)
    assert ledger.order(args["key"])["broker_id"] is None


@pytest.mark.parametrize("change", [
    "unlinked", "date", "price", "shares", "origin", "route", "not_native", "exchange", "original_command",
])
def test_mismatched_native_order_keeps_the_claim_unresolved(db, account, change):
    args, ledger = _restart(db, account)
    order = db.get(BrokerOrder, "local-order")
    item = order.plan_item
    if change == "unlinked":
        order.plan_item = None
    elif change == "date":
        item.plan.market_date = None
    elif change == "price":
        item.limit_price += 1
    elif change == "shares":
        item.quantity_policy = {**item.quantity_policy, "quantity": 9}
    elif change == "origin":
        item.plan.raw_payload = {"four_origin": {}}
    elif change == "route":
        item.risk_context = {"exchange": "KRX", "four_origin": item.risk_context["four_origin"]}
    elif change == "not_native":
        item.plan.source = "legacy"
    elif change == "exchange":
        order.request_metadata = {**order.request_metadata, "exchange": "NXT"}
    elif change == "original_command":
        order.request_metadata = {**order.request_metadata, "original_command": {"quantity": 9}}
    db.commit()
    with pytest.raises(ValueError):
        reconcile_four_receipt(**args)
    assert ledger.order(args["key"])["state"] == "unknown"


def test_same_broker_number_on_another_account_cannot_supply_missing_identity(db, account):
    args, ledger = _restart(db, account)
    order = db.get(BrokerOrder, "local-order")
    other_scope = {**order.request_metadata["execution_scope"], "account_scope": "0" * 24}
    db.add(BrokerOrder(
        idempotency_key="unrelated", broker_order_id=order.broker_order_id, submitted_at=order.submitted_at,
        symbol=order.symbol, side=order.side, quantity=10, venue="KRX", asset_class="stock", limit_price=10_000,
        request_metadata={**order.request_metadata, "execution_scope": other_scope},
    ))
    order.broker_order_id = None
    db.commit()
    with pytest.raises(ValueError):
        reconcile_four_receipt(**args)
    assert ledger.order(args["key"])["state"] == "unknown"
    order.broker_order_id = "00007"
    db.commit()
    assert reconcile_four_receipt(**args)["filled_qty"] == 10


def test_unpinned_book_cannot_take_a_split_account_receipt(db, raw_account):
    args = _receipt(db, raw_account)
    with pytest.raises(ValueError):
        reconcile_four_receipt(**args)
    assert raw_account[1].order(args["key"])["state"] == "bound"


def test_reconciliation_uses_committed_terms_even_with_a_cached_item(db, account):
    args, ledger = _restart(db, account)
    db.expire_on_commit = False
    cached = db.get(BrokerOrder, "local-order").plan_item
    db.commit()
    with Session(db.get_bind()) as writer, writer.begin():
        writer.get(BrokerOrder, "local-order").plan_item.limit_price += 1
    assert cached.limit_price == 10_000
    with pytest.raises(ValueError):
        reconcile_four_receipt(**args)
    assert ledger.order(args["key"])["state"] == "unknown"


def test_flushed_but_uncommitted_order_cannot_change_the_ledger(db, account):
    args, ledger = _restart(db, account)
    db.get(BrokerOrder, "local-order").status = "open"
    db.flush()
    with pytest.raises(ValueError, match="uncommitted"):
        reconcile_four_receipt(**args)
    assert ledger.order(args["key"])["state"] == "unknown"


def test_stale_broker_evidence_never_releases_a_claim(db, account, settlement_clock):
    args, ledger = _restart(db, account)
    settlement_clock.now.return_value = NOW + timedelta(seconds=31)
    with pytest.raises(ValueError):
        reconcile_four_receipt(**args)
    assert ledger.order(args["key"])["state"] == "unknown"


def test_charges_release_proceeds_once_only_in_the_confirmed_currency(db, account):
    args = _receipt(db, account, "sell")
    ledger = account[1]
    settlement.import_costs(args)
    fill = db.scalars(select(ExecutionFill)).first()
    fill.settlement_currency = "USD"
    db.commit()
    assert reconcile_four_receipt(**args)["fees_provisional"]
    assert ledger.snapshot("short")["available"] == 0
    fill.settlement_currency = "KRW"
    db.commit()
    row = reconcile_four_receipt(**args)
    assert row["fees"] == 8 and not row["fees_provisional"]
    assert reconcile_four_receipt(**args) == row
    assert ledger.snapshot("short")["available"] == 999_978


def test_restart_after_bind_and_before_apply_never_credits_twice(db, account, monkeypatch):
    from app.services import four_reconcile

    args, ledger = _restart(db, account)
    with monkeypatch.context() as patch:
        def interrupted(*args, **kwargs):
            raise OSError("interrupted between ledger writes")
        patch.setattr(four_reconcile, "apply_receipt", interrupted)
        with pytest.raises(OSError):
            reconcile_four_receipt(**args)
    assert ledger.order(args["key"])["state"] == "bound"
    assert not ledger.snapshot("short")["holdings"]
    row = reconcile_four_receipt(**args)
    assert reconcile_four_receipt(**args) == row
    assert ledger.snapshot("short")["holdings"] == {"005930": 10}
