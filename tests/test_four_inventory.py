"""Synthetic ETF inventories for the Core planner."""

from datetime import UTC, date, datetime, timedelta

import pytest
from app.services.four_ledger import FourLedger
from test_four_funding import _live_book, _signed, manifest, settings
from test_four_origin import OPEN, etf

FIRST = date(2027, 1, 4)
NOW = datetime(2027, 1, 5, 0, 0, 1, tzinfo=UTC)
SESSION = {"session": "2027-01-05"}


@pytest.fixture
def book(tmp_path):
    ledger = FourLedger(tmp_path / "etf.db", account_scope="private")
    ledger.initialize(0, family="etf")
    return ledger


def test_inventory_keeps_prior_fills_and_current_reservations_private_to_each_lot(book):
    book.reserve("prior", "plain", "069500", "buy", 3, 10_000, metadata={"session": "2027-01-04"})
    book.bind("prior", "20270104:KRX:1")
    book.apply("prior", "20270104:KRX:1", filled_qty=3, filled_value=30_000, fees=10)
    book.reserve("exit", "plain", "069500", "sell", 1, 11_000, metadata=SESSION)
    book.reserve("entry", "leveraged", "114260", "buy", 2, 20_000, lot=4, fee_buffer=10, metadata=SESSION)
    result = book.etf_inventory(now=NOW, first_session=FIRST)
    empty = {
        "cash": 1_000_000, "reserved": 0, "available": 1_000_000, "quarantined": False,
        "holdings": {}, "reserved_sales": {},
    }
    assert result == {
        "session": "2027-01-05", "first_session": "2027-01-04", "as_of": "2027-01-05T09:00:01+09:00",
        "inventory": {
            "plain": [
                {**empty, "cash": 969_990, "available": 969_990, "holdings": {"069500": 3},
                 "reserved_sales": {"069500": 1}},
            ] + [empty] * 4,
            "leveraged": [empty] * 4 + [{**empty, "reserved": 40_010, "available": 959_990}],
        },
    }


def test_same_session_provisional_shares_can_exit_but_cannot_fund_a_buy_or_new_freeze(book):
    entry = etf(book, "plain")
    number = "20270104:KRX:00007"
    book.bind(entry["key"], number)
    book.apply(entry["key"], number, filled_qty=2, filled_value=100_000, fees=None)
    closing = OPEN.replace(hour=15, minute=20)
    snapshot = book.etf_inventory(now=closing, first_session=FIRST)["inventory"]
    lot = snapshot["plain"][0]
    assert lot["holdings"] == {"069500": 2} and lot["quarantined"]
    assert lot["available"] == lot["cash"] == lot["reserved"] == 0
    assert book.snapshot("plain")["cash"] == 900_000
    assert snapshot["plain"][1]["available"] == snapshot["leveraged"][0]["available"] == 1_000_000
    with pytest.raises(ValueError, match="insufficient strategy cash"):
        book.reserve("additional", "plain", "114260", "buy", 1, 10_000)
    for stamp in (OPEN.replace(hour=8), NOW):
        with pytest.raises(ValueError):
            book.etf_inventory(now=stamp, first_session=FIRST)
    sale = etf(book, "plain", side="sell", window="close", now=closing)
    book.bind(sale["key"], "20270104:KRX:00008")
    book.apply(sale["key"], "20270104:KRX:00008", filled_qty=2, filled_value=100_000, fees=None)
    flat = book.etf_inventory(now=closing, first_session=FIRST)["inventory"]["plain"][0]
    assert not flat["holdings"] and flat["quarantined"]
    assert flat["cash"] == flat["reserved"] == 1_000_000 and flat["available"] == 0
    assert book.snapshot("plain")["cash"] == 900_000
    book.apply(entry["key"], number, filled_qty=2, filled_value=100_000, fees=8)
    book.apply(sale["key"], "20270104:KRX:00008", filled_qty=2, filled_value=100_000, fees=12)
    cleared = book.etf_inventory(now=NOW, first_session=FIRST)["inventory"]["plain"][0]
    assert cleared["available"] == 999_980 and not cleared["quarantined"]


@pytest.mark.parametrize("case", ["unknown", "quarantined", "prior_day", "missing_day"])
def test_one_unsafe_lot_blocks_the_entire_handoff(book, case):
    metadata = {"prior_day": {"session": "2027-01-04"}, "missing_day": {}}.get(case, SESSION)
    book.reserve("pending", "leveraged", "069500", "buy", 1, 10_000, lot=4, metadata=metadata)
    if case == "unknown":
        book.mark_unknown("pending")
    elif case == "quarantined":
        book.bind("pending", "20270105:KRX:1")
        book.apply("pending", "20270105:KRX:1", filled_qty=1, filled_value=10_000, fees=None)
    with pytest.raises(ValueError):
        book.etf_inventory(now=NOW, first_session=FIRST)


@pytest.mark.parametrize("family", ["stock", None])
def test_only_explicit_etf_pins_are_eligible(tmp_path, family):
    ledger = FourLedger(tmp_path / "other.db")
    ledger.initialize(3_000_000, family=family)
    with pytest.raises(ValueError):
        ledger.etf_inventory(now=NOW, first_session=FIRST)


@pytest.mark.parametrize("kwargs", [
    {"first_session": FIRST},
    {"now": NOW},
    {"now": NOW.replace(tzinfo=None), "first_session": FIRST},
    {"now": NOW, "first_session": date(2027, 1, 6)},
])
def test_mock_needs_its_original_funding_date_and_aware_clock(book, kwargs):
    with pytest.raises(ValueError):
        book.etf_inventory(**kwargs)


@pytest.fixture
def enrolled(settings, manifest, monkeypatch):
    ledger = _live_book(settings, manifest)
    _signed(settings, manifest, monkeypatch, existing_disposable_krw=0,
            additional_deposit_krw=10_000_000, deposit_digest="b" * 64)
    ledger.initialize_live(settings, family="etf")
    return ledger


def _clock(monkeypatch, start, end):
    ticks = iter((start, end))

    class Clock(datetime):
        @classmethod
        def now(cls, tz):
            return next(ticks).astimezone(tz)

    monkeypatch.setattr("app.services.four_ledger.datetime", Clock)


def test_live_clock_and_funding_date_are_not_caller_supplied(enrolled, monkeypatch):
    _clock(monkeypatch, NOW, NOW + timedelta(milliseconds=100))
    result = enrolled.etf_inventory()
    assert result["session"] == "2027-01-05"
    assert result["first_session"] == "2027-01-04"
    assert result["as_of"] == "2027-01-05T09:00:01+09:00"
    with pytest.raises(ValueError):
        enrolled.etf_inventory(first_session=NOW.date())
    with pytest.raises(ValueError):
        enrolled.etf_inventory(now=NOW)


@pytest.mark.parametrize("start, end", [
    (NOW, NOW + timedelta(seconds=5, microseconds=1)),
    (NOW, NOW - timedelta(microseconds=1)),
    (NOW.replace(hour=14, minute=59, second=59), NOW.replace(hour=15)),
    (NOW - timedelta(days=2), NOW - timedelta(days=2)),
])
def test_live_stale_reversed_mixed_day_or_before_activation_rejected(enrolled, monkeypatch, start, end):
    _clock(monkeypatch, start, end)
    with pytest.raises(ValueError):
        enrolled.etf_inventory()
