from datetime import datetime, timedelta

import pytest
from app.services.four_execution import apply_receipt, reserve_entry, reserve_exit
from app.services.four_ledger import FourLedger

NOW = datetime.fromisoformat("2027-01-04T10:08:00+09:00")


def stock(lane="short"):
    return {
        "strategy": lane,
        "symbol": "005930",
        "status": "candidate",
        "executable": False,
        "session": "2027-01-04",
        "quantity": 10,
        "limit_price": 10000,
        "stop_price": 9800,
        "target_price": 10700,
        "cost_per_share_krw": 50,
        "risk_per_share_krw": 250,
        "horizon_sessions": 3,
        "last_session": "2027-01-06",
        "expected_net_bps": 21,
        "close_exit_at": "2027-01-06T15:19:00+09:00",
        "review_digest": "a" * 64,
        "watch_digest": "b" * 64,
        "expires_at": (NOW + timedelta(seconds=3)).isoformat(),
    }


@pytest.fixture
def ledger(tmp_path):
    book = FourLedger(tmp_path / "test.db")
    book.initialize(2_000_000)
    return book


def book(bid, now=NOW):
    return {
        "symbol": "005930",
        "ask": bid + 10,
        "bid": bid,
        "bid_size": 100,
        "ask_size": 100,
        "observed_at": now.isoformat(),
        "halted": False,
    }


def entry(ledger, **values):
    return reserve_entry(ledger, {**stock(), **values}, book(9990), now=NOW)


def fill(ledger):
    key = entry(ledger)["key"]
    ledger.bind(key, "20270104:KRX:123")
    result = {
        "status": "filled",
        "broker_order_id": "123",
        "requested_quantity": 10,
        "remaining_quantity": 0,
        "filled_quantity": 10,
        "symbol": "005930",
        "payload": {
            "order": {
                "ord_dt": "20270104",
                "odno": "123",
                "pdno": "005930",
                "sll_buy_dvsn_cd": "02",
                "ord_unpr": "10000",
                "excg_id_dvsn_cd": "KRX",
                "tot_ccld_amt": "99999",
                "tot_ccld_qty": "10",
            }
        },
    }
    return key, result


@pytest.mark.parametrize(
    "changes",
    [
        {"status": "blocked"},
        {"expected_net_bps": 0},
        {"target_price": 10200},
        {"executable": True},
        {"session": "2026-12-30"},
        {"expires_at": NOW.isoformat()},
        {"stop_price": 10000},
        {"quantity": 101},
        {"last_session": "2027-01-07"},
        {"horizon_sessions": 20},
    ],
)
def test_bad_signal_does_not_reserve(ledger, changes):
    with pytest.raises(ValueError):
        entry(ledger, **changes)
    assert not ledger.orders()


def test_repeated_entry_cannot_create_another_purchase(ledger):
    assert entry(ledger)["created"]
    assert not entry(ledger)["created"]


@pytest.mark.parametrize(
    "bid,stamp,reason",
    [
        (9700, NOW, "stop"),
        (10700, NOW, "target"),
        (10000, datetime.fromisoformat("2027-01-06T15:19:01+09:00"), "expiry"),
    ],
)
def test_exit_only_filled_shares_for_original_strategy(ledger, bid, stamp, reason):
    key, result = fill(ledger)
    apply_receipt(ledger, key, result, fees=12)
    assert ledger.snapshot("short")["cash"] == 899989
    assert reserve_exit(ledger, key, book(9990), now=NOW) is None
    order = reserve_exit(ledger, key, book(bid, stamp), now=stamp)
    assert order["quantity"] == 10 and order["limit_price"] == bid
    assert order["metadata"]["reason"] == reason
    assert ledger.snapshot("signal")["cash"] == 1_000_000


@pytest.mark.parametrize(
    "change",
    [
        {"sll_buy_dvsn_cd": "01"},
        {"ord_dt": "20261230"},
        {"tot_ccld_amt": None},
        {"pdno": "000660"},
    ],
)
def test_wrong_receipt_does_not_create_inventory(ledger, change):
    key, result = fill(ledger)
    result["payload"]["order"].update(change)
    with pytest.raises(ValueError):
        apply_receipt(ledger, key, result, fees=0)
    assert not ledger.snapshot("short")["holdings"]
