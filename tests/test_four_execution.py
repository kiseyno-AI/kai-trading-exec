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


def test_one_submission_claim_depends_on_expiry_even_after_restart(ledger):
    key = entry(ledger)["key"]
    assert not ledger.claim_submission(key, now=NOW + timedelta(seconds=3))
    assert ledger.order(key)["state"] == "rejected" and not ledger.active()


def test_competing_submissions_and_crash_after_claim(ledger):
    from concurrent.futures import ThreadPoolExecutor

    key = entry(ledger)["key"]
    with ThreadPoolExecutor(2) as pool:
        results = list(
            pool.map(lambda _: ledger.claim_submission(key, now=NOW), range(2))
        )
    assert sum(result is not None for result in results) == 1
    assert ledger.order(key)["state"] == "unknown"
    assert not ledger.claim_submission(key, now=NOW + timedelta(seconds=8))
    assert ledger.snapshot("short")["reserved"] > 0


def test_stock_entry_race_cannot_reserve_other_day_for_same_symbol(ledger):
    entry(ledger)
    with pytest.raises(ValueError, match="outstanding"):
        ledger.reserve(
            "later", "short", "005930", "buy", 1, 10000, exclusive_entry=True
        )


def test_later_special_session_deadline_does_not_disable_exits(ledger):
    row = ledger.reserve(
        "prior",
        "signal",
        "005930",
        "buy",
        1,
        10000,
        metadata={
            "session": "2027-01-04",
            "stop_price": 9600,
            "target_price": 11000,
            "close_exit_at": "2027-01-05T16:19:00+09:00",
        },
    )
    ledger.bind(row["key"], "receipt")
    ledger.apply(row["key"], "receipt", filled_qty=1, filled_value=10000)
    now = NOW + timedelta(days=2)
    order = reserve_exit(ledger, row["key"], book(10000, now), now=now)
    assert order["metadata"]["reason"] == "expiry"


def _paired(ledger, symbol, side, quantity, *, age=0, other_bid=10000):
    from app.services.four_execution import reserve_etf

    now = NOW.replace(minute=0, second=10)
    quotes = {s: {"bid": other_bid if s != symbol else 10000, "ask": 10000,
                  "as_of": (now - timedelta(seconds=age if s != symbol else 0)).isoformat()}
              for s in ("069500", "122630")}
    return reserve_etf(
        ledger, {"strategy": "leveraged", "lot": 0, "side": side, "symbol": symbol,
                 "limit_price": 10000, "quantity": quantity},
        session=str(now.date()), window="open", now=now, quotes=quotes, fee_buffer=0,
    )


def _hold(ledger, symbol, quantity):
    key = "seed-" + symbol
    ledger.reserve(key, "leveraged", symbol, "buy", quantity, 10000, etf_pair=(10000, 10000))
    ledger.bind(key, key)
    ledger.apply(key, key, filled_qty=quantity, filled_value=quantity * 10000, fees=0)


def test_leverage_cannot_exceed_settled_ordinary_value_or_outlive_backing_quote(ledger):
    _hold(ledger, "069500", 25)
    with pytest.raises(ValueError, match="backing"):
        _paired(ledger, "122630", "buy", 26)
    row = _paired(ledger, "122630", "buy", 25, age=4)
    assert datetime.fromisoformat(row["metadata"]["expires_at"]) == NOW.replace(minute=0, second=11)
    with pytest.raises(ValueError, match="backing"):
        _paired(ledger, "069500", "sell", 1)


def test_pending_leverage_sale_does_not_release_ordinary_backing(ledger):
    _hold(ledger, "069500", 25)
    _hold(ledger, "122630", 24)
    _paired(ledger, "122630", "sell", 24)
    with pytest.raises(ValueError, match="backing"):
        _paired(ledger, "069500", "sell", 2)
    with pytest.raises(ValueError, match="backing"):
        _paired(ledger, "069500", "sell", 1, age=5)
    assert _paired(ledger, "069500", "sell", 1)["created"]


def test_backing_is_checked_under_the_ledger_lock_even_without_planner(ledger):
    _hold(ledger, "069500", 25)
    with pytest.raises(ValueError, match="backing"):
        ledger.reserve("oversized", "leveraged", "122630", "buy", 26, 10000, etf_pair=(10000, 10000))
    assert len(ledger.orders()) == 1


def test_price_drift_in_another_lot_cannot_create_a_combined_breach(ledger):
    for symbol, qty in (("069500", 20), ("122630", 21)):
        ledger.reserve(symbol, "leveraged", symbol, "buy", qty, 10000, lot=2, etf_pair=(10500, 10000))
        ledger.bind(symbol, symbol)
        ledger.apply(symbol, symbol, filled_qty=qty, filled_value=qty * 10000, fees=0)
    _hold(ledger, "069500", 25)
    with pytest.raises(ValueError, match="backing"):
        _paired(ledger, "122630", "buy", 25)
    assert _paired(ledger, "122630", "buy", 24)["created"]


def test_mock_book_cannot_skip_backing_and_reducing_2x_needs_no_pair(ledger):
    _hold(ledger, "069500", 10)
    with pytest.raises(ValueError, match="backing"):
        ledger.reserve("skip", "leveraged", "122630", "buy", 1, 10000)
    with pytest.raises(ValueError, match="backing"):
        _paired(ledger, "122630", "buy", 1, age=5)
    with pytest.raises(ValueError, match="backing"):
        _paired(ledger, "122630", "buy", 1, other_bid=10005)
    _hold(ledger, "122630", 10)
    assert ledger.reserve("reduce", "leveraged", "122630", "sell", 10, 9000)["created"]


def test_pending_cost_from_receipt_still_allows_protection_after_restart(ledger, tmp_path):
    key, result = fill(ledger)
    apply_receipt(ledger, key, result, fees=None)
    restored = FourLedger(tmp_path / "test.db")
    assert restored.order(key)["fees_provisional"]
    assert not restored.snapshot("short")["available"]
    assert reserve_exit(restored, key, book(9700), now=NOW)["quantity"] == 10
    apply_receipt(restored, key, result, fees=12)
    assert restored.snapshot("short")["available"] == 899989
