from concurrent.futures import ThreadPoolExecutor

import pytest
from app.services.four_ledger import FourLedger


@pytest.fixture
def book(tmp_path):
    ledger = FourLedger(tmp_path / "books.sqlite")
    ledger.initialize(stock_capital=7_000_001)
    return ledger


def test_funding_survives_restart_with_odd_won_unassigned(book, tmp_path):
    again = FourLedger(tmp_path / "books.sqlite")
    again.initialize(stock_capital=7_000_001)
    for strategy in ("plain", "leveraged"):
        assert [again.snapshot(strategy, i)["available"] for i in range(5)] == [1_000_000] * 5
    for strategy in ("short", "signal"):
        assert again.snapshot(strategy)["cash"] == 3_500_000
    with pytest.raises(ValueError):
        again.initialize(stock_capital=9_000_000)
    with pytest.raises(ValueError):
        FourLedger(tmp_path / "books.sqlite", account_scope="another").snapshot("short")
    with pytest.raises(ValueError):
        FourLedger(tmp_path / "books.sqlite", mode="live", account_scope="another").initialize(7_000_001)


def test_concurrent_reservations_only_commit_once_and_do_not_consume_other_accounts(book):
    def reserve(key):
        return book.reserve(key, "plain", "069500", "buy", 9, 100_000, lot=1,
                            fee_buffer=2_000, metadata={"source": "2027-01-04"})

    with ThreadPoolExecutor(max_workers=2) as pool:
        retries = list(pool.map(reserve, ["first", "first"]))
    assert sorted(row["created"] for row in retries) == [False, True]
    assert book.order("first")["metadata"] == {"source": "2027-01-04"}
    assert book.snapshot("plain", 1)["available"] == 98_000
    assert book.snapshot("plain", 2)["available"] == 1_000_000
    assert book.snapshot("leveraged", 1)["available"] == 1_000_000
    with pytest.raises(ValueError):
        reserve("second")
    with pytest.raises(ValueError):
        book.reserve("first", "plain", "069500", "buy", 8, 100_000, lot=1)
    assert book.active() == book.orders() == [book.order("first")]


@pytest.mark.parametrize(("strategy", "lot", "symbol"), [
    ("plain", 0, "122630"), ("leveraged", 0, "005930"), ("leveraged", 5, "122630"),
    ("short", 1, "005930"), ("signal", 0, "114260"), ("signal", 0, "123"),
    ("legacy", 0, "005930"), ("signal", True, "005930"),
])
def test_unsupported_authority_never_reserves(book, strategy, lot, symbol):
    with pytest.raises(ValueError):
        book.reserve("intent", strategy, symbol, "buy", 1, 1, lot=lot)
    assert not book.orders()


def test_lost_receipt_blocks_new_reservations_until_reconciled(book, tmp_path):
    key = "stock-entry"
    book.reserve(key, "short", "005930", "buy", 10, 30_000)
    book.mark_unknown(key)
    restored = FourLedger(tmp_path / "books.sqlite")
    assert restored.order(key)["state"] == "unknown"
    assert not restored.reserve(key, "short", "005930", "buy", 10, 30_000)["created"]
    with pytest.raises(ValueError):
        restored.reserve("different", "signal", "005930", "buy", 1, 10_000)
    with pytest.raises(ValueError):
        restored.reject(key)
    restored.bind(key, "2027-01-04/1")
    assert restored.bind(key, "2027-01-04/1")["state"] == "bound"
    with pytest.raises(ValueError):
        restored.bind(key, "2027-01-04/2")
    restored.reserve("different", "signal", "005930", "buy", 1, 10_000)
    with pytest.raises(ValueError):
        restored.bind("different", "2027-01-04/1")
    assert restored.reject("different")["state"] == "rejected"
    assert restored.snapshot("signal")["reserved"] == 0
    with pytest.raises(ValueError):
        restored.reject(key)
    assert [row["key"] for row in restored.active()] == [key]


def test_cumulative_partial_refunds_and_completed_sales_reinvest_net_in_same_lot(book, tmp_path):
    args = ("a", "2027-01-04/1")
    book.reserve("a", "leveraged", "114260", "buy", 10, 99_900, lot=3, fee_buffer=1_000)
    book.bind(*args)
    totals = {"filled_qty": 4, "filled_value": 380_000, "fees": 100}
    partial = book.apply(*args, **totals)
    assert partial["state"] == "partial"
    restored = FourLedger(tmp_path / "books.sqlite")
    assert restored.apply(*args, **totals) == partial
    assert restored.snapshot("leveraged", 3) == {
        "quarantined": False, "cash": 619_900, "reserved": 600_300, "available": 19_600,
        "holdings": {"114260": 4}, "reserved_sales": {},
    }
    cancelled = restored.apply(*args, **totals, cancelled=True)
    assert cancelled["state"] == "cancelled"
    assert restored.apply(*args, **totals, cancelled=True) == cancelled
    assert restored.snapshot("leveraged", 3)["available"] == 619_900
    restored.reserve("sale", "leveraged", "114260", "sell", 4, 110_000, lot=3)
    restored.bind("sale", "2027-01-05/1")
    with pytest.raises(ValueError):
        restored.reserve("other", "leveraged", "114260", "sell", 1, 110_000, lot=3)
    restored.apply("sale", "2027-01-05/1", filled_qty=1, filled_value=110_000, fees=30)
    assert restored.snapshot("leveraged", 3)["reserved_sales"] == {"114260": 3}
    closed = restored.apply("sale", "2027-01-05/1", filled_qty=4, filled_value=450_000, fees=200)
    assert closed["state"] == "filled"
    assert restored.snapshot("leveraged", 3)["available"] == 1_069_700
    assert not restored.snapshot("leveraged", 3)["holdings"]
    assert not restored.active()
    restored.reserve("next", "leveraged", "069500", "buy", 10, 106_970, lot=3)
    assert restored.snapshot("leveraged", 3)["available"] == 0
    assert restored.snapshot("leveraged", 0)["available"] == 1_000_000


def test_confirmed_stock_inventory_is_never_shared_or_inferred(book):
    book.reserve("owned", "short", "005930", "buy", 2, 100_000)
    book.bind("owned", "day:1")
    book.apply("owned", "day:1", filled_qty=2, filled_value=190_000)
    with pytest.raises(ValueError):
        book.reserve("unowned", "signal", "005930", "sell", 1, 100_000)
    with pytest.raises(ValueError):
        book.reserve("legacy", "short", "448900", "sell", 1, 100_000)
    book.reserve("other", "signal", "005930", "buy", 1, 100_000)
    book.bind("other", "day:2")
    book.apply("other", "day:2", filled_qty=1, filled_value=100_000)
    assert book.snapshot("signal")["holdings"] == {"005930": 1}
    assert book.snapshot("short")["holdings"] == {"005930": 2}


def test_contradictory_cumulative_evidence_never_releases_reservations(book):
    book.reserve("a", "short", "005930", "buy", 10, 100_000)
    book.bind("a", "day:1")
    book.apply("a", "day:1", filled_qty=3, filled_value=280_000, fees=90)
    before = book.snapshot("short")
    for qty, value, fee in [(2, 200_000, 91), (3, 290_000, 91), (4, 380_001, 91),
                            (11, 999_999, 100), (4, 280_000, 91), (4, 370_000, 1)]:
        with pytest.raises(ValueError):
            book.apply("a", "day:1", filled_qty=qty, filled_value=value, fees=fee)
        assert book.snapshot("short") == before
    with pytest.raises(ValueError):
        book.apply("a", "day:2", filled_qty=10, filled_value=980_000, fees=120)
    book.mark_unknown("a")
    assert book.bind("a", "day:1")["state"] == "unknown"
    final = book.apply("a", "day:1", filled_qty=10, filled_value=980_000, fees=120)
    assert final["state"] == "filled"
    with pytest.raises(ValueError):
        book.apply("a", "day:1", filled_qty=10, filled_value=980_000, fees=121)


def test_reserve_rejects_invalid_numbers_and_non_json_metadata(book):
    for patch in [
        {"quantity": True}, {"limit_price": 0}, {"fee_buffer": -1}, {"strategy": []},
        {"metadata": {"a": float("nan")}}, {"metadata": {"x": {1, 2}}},
    ]:
        order = {"key": "k", "strategy": "signal", "symbol": "005930", "side": "buy",
                 "quantity": 1, "limit_price": 3_000, **patch}
        with pytest.raises(ValueError):
            book.reserve(**order)
    assert book.orders() == []


def test_non_private_or_substituted_path_rejected(book, tmp_path):
    path = tmp_path / "books.sqlite"
    alias = tmp_path / "alias"
    alias.symlink_to(path)
    with pytest.raises(ValueError):
        FourLedger(alias).initialize(7_000_001)
    path.chmod(0o644)
    with pytest.raises(ValueError):
        book.orders()


def test_distinct_competing_keys_cannot_double_spend_the_same_lot(book):
    def attempt(i):
        try:
            return book.reserve(str(i), "plain", "069500", "buy", 7, 100_000)["created"]
        except ValueError:
            return False

    with ThreadPoolExecutor(max_workers=4) as pool:
        assert sum(pool.map(attempt, range(4))) == 1
    assert book.snapshot("plain")["available"] == 300_000


def test_cannot_repurpose_an_order_for_a_changed_exit_and_never_resend_after_rejection(book):
    args = ("k", "short", "005930", "buy", 1, 10_000)
    old = book.reserve(*args, metadata={"stop": 9_200})
    assert old["created"]
    with pytest.raises(ValueError):
        book.reserve(*args, metadata={"stop": 8_500})
    book.reject("k")
    assert book.reject("k")["state"] == "rejected"
    repeat = book.reserve(*args, metadata={"stop": 9_200})
    assert not repeat["created"] and repeat["state"] == "rejected"
    assert book.order("missing") is None


def test_fee_overrun_keeps_real_fill_and_only_prevents_new_exposure(book, tmp_path):
    book.reserve("buy", "plain", "069500", "buy", 10, 100_000)
    book.bind("buy", "day:1")
    receipt = book.apply("buy", "day:1", filled_qty=10, filled_value=1_000_000, fees=90)
    restored = FourLedger(tmp_path / "books.sqlite")
    assert receipt["state"] == "filled"
    assert restored.order("buy") == receipt
    assert not restored.active()
    state = restored.snapshot("plain")
    assert state["quarantined"] and state["cash"] == -90 and state["available"] == 0
    assert state["holdings"] == {"069500": 10}
    with pytest.raises(ValueError):
        restored.reserve("more", "plain", "069500", "buy", 1, 10)
    restored.reserve("elsewhere", "plain", "069500", "buy", 1, 10, lot=1)
    restored.reserve("sell", "plain", "069500", "sell", 10, 100_000)
    restored.bind("sell", "day:2")
    restored.apply("sell", "day:2", filled_qty=10, filled_value=1_000_000, fees=90)
    assert not restored.snapshot("plain")["quarantined"]
    assert restored.snapshot("plain")["available"] == 999_820


def test_only_explicit_unsent_evidence_can_resolve_unbound_unknown(book, tmp_path):
    book.reserve("a", "signal", "005930", "buy", 1, 100_000)
    book.mark_unknown("a")
    for bad in (None, "", "   "):
        with pytest.raises(ValueError):
            book.reject("a", unsent_evidence=bad)
    assert book.snapshot("signal")["reserved"] == 100_000
    receipt = book.reject("a", unsent_evidence="audit:verified-no-submission:12")
    restored = FourLedger(tmp_path / "books.sqlite")
    assert restored.order("a") == receipt
    assert receipt["state"] == "rejected"
    assert receipt["unsent_evidence"] == "audit:verified-no-submission:12"
    assert not restored.active()
    assert restored.snapshot("signal")["reserved"] == 0
    assert not restored.reserve("a", "signal", "005930", "buy", 1, 100_000)["created"]


@pytest.mark.parametrize("filled", [0, 1])
def test_unknown_bound_order_requires_new_fill_or_confirmed_cancellation(book, filled):
    book.reserve("a", "short", "005930", "buy", 2, 100_000)
    book.bind("a", "day:1")
    evidence = {"filled_qty": filled, "filled_value": filled * 100_000}
    book.apply("a", "day:1", **evidence)
    book.mark_unknown("a")
    assert book.apply("a", "day:1", **evidence)["state"] == "unknown"
    with pytest.raises(ValueError):
        book.reject("a", unsent_evidence="invalid:already-bound")
    with pytest.raises(ValueError):
        book.reserve("b", "short", "005930", "buy", 1, 100_000)
    receipt = book.apply("a", "day:1", **evidence, cancelled=True)
    assert receipt["state"] == "cancelled"
    assert book.apply("a", "day:1", **evidence, cancelled=True) == receipt
    with pytest.raises(ValueError):
        book.apply("a", "day:1", **evidence)


def test_unknown_charges_preserve_protection_across_restart_but_do_not_release_cash(book, tmp_path):
    book.reserve("buy", "short", "005930", "buy", 10, 10000)
    book.bind("buy", "day:2")
    purchase = book.apply("buy", "day:2", filled_qty=10, filled_value=100000, fees=None)
    assert purchase["fees_provisional"]
    again = FourLedger(tmp_path / "books.sqlite")
    assert again.snapshot("short")["holdings"] == {"005930": 10}
    assert again.snapshot("short")["available"] == 0
    with pytest.raises(ValueError, match="insufficient"):
        again.reserve("extra", "short", "005930", "buy", 1, 10000)
    assert again.snapshot("signal")["available"] == 3_500_000
    again.reserve("sell", "short", "005930", "sell", 10, 11000)
    again.bind("sell", "day:3")
    again.apply("sell", "day:3", filled_qty=10, filled_value=110000, fees=None)
    assert not again.snapshot("short")["holdings"]
    assert again.snapshot("short")["available"] == 0
    with pytest.raises(ValueError):
        again.apply("sell", "day:3", filled_qty=10, filled_value=110001, fees=8)
    again.apply("sell", "day:3", filled_qty=10, filled_value=110000, fees=8)
    assert not again.snapshot("short")["available"]
    again.apply("buy", "day:2", filled_qty=10, filled_value=100000, fees=0)
    assert again.snapshot("short")["available"] == 3_509_992
    assert not again.order("buy")["fees_provisional"]
    with pytest.raises(ValueError):
        again.apply("sell", "day:3", filled_qty=10, filled_value=110000, fees=7)


def test_provisional_partial_cancel_never_forgets_an_existing_charge_or_reopens(book):
    book.reserve("buy", "signal", "005930", "buy", 10, 10000)
    book.bind("buy", "day:1")
    book.apply("buy", "day:1", filled_qty=3, filled_value=30000, fees=11)
    row = book.apply("buy", "day:1", filled_qty=4, filled_value=40000, fees=None, cancelled=True)
    assert row["fees_provisional"] and row["fees"] == 11
    with pytest.raises(ValueError):
        book.apply("buy", "day:1", filled_qty=5, filled_value=50000, fees=16, cancelled=True)
    with pytest.raises(ValueError):
        book.apply("buy", "day:1", filled_qty=4, filled_value=40000, fees=10, cancelled=True)
    assert book.apply("buy", "day:1", filled_qty=4, filled_value=40000, fees=16, cancelled=True)["state"] == "cancelled"
    assert book.snapshot("signal")["available"] == 3_459_984


def test_old_book_preserves_confirmed_fills_when_cost_tracking_is_added(book, tmp_path):
    import sqlite3

    from app.services.four_ledger import _LATEST_VIEW

    book.reserve("buy", "short", "005930", "buy", 10, 10000)
    book.bind("buy", "day:1")
    book.apply("buy", "day:1", filled_qty=4, filled_value=40000, fees=11)
    with sqlite3.connect(tmp_path / "books.sqlite") as old:
        old.execute("DROP VIEW latest")
        old.execute("ALTER TABLE receipts DROP COLUMN fees_provisional")
        old.execute(_LATEST_VIEW.replace(", r.fees_provisional", ""))
    assert not book.order("buy")["fees_provisional"]
    assert book.snapshot("short")["available"] == 3_399_989
    row = book.apply("buy", "day:1", filled_qty=10, filled_value=100000)
    assert row["fees_provisional"] and not book.snapshot("short")["available"]
    book.apply("buy", "day:1", filled_qty=10, filled_value=100000, fees=20)
    assert book.snapshot("short")["available"] == 3_399_980
