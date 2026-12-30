"""Split account funding with synthetic proofs and private, temporary ledgers."""

import sqlite3
from contextlib import closing
from datetime import timedelta

import pytest
from app.services.four_account import four_account_scope
from app.services.four_ledger import FourLedger
from test_four_funding import CLOCK, _live_book, _signed, manifest, settings

DEPOSIT = {"additional_deposit_krw": 10_000_000, "deposit_digest": "b" * 64}


def test_pin_existing_stock_once_without_reseeding_or_allowing_later_etf_deposit(
    settings, manifest, monkeypatch
):
    original = _live_book(settings, manifest)
    proof = _signed(settings, manifest, monkeypatch)
    original.initialize_live(settings)
    original.reserve("entry", "short", "005930", "buy", 1, 10_000)
    before = original.snapshot("short")
    with pytest.raises(ValueError):
        original.require_family("stock", session=CLOCK.date())
    proof.unlink()
    original.pin_live_family("stock")
    restarted = _live_book(settings, manifest)
    restarted.pin_live_family("stock")
    assert restarted.require_family("stock", session=CLOCK.date()) == {
        "family": "stock",
        "account_scope": four_account_scope(settings),
        "capital_krw": 3_000_001,
        "effective_session": CLOCK.date(),
    }
    _signed(settings, manifest, monkeypatch, **DEPOSIT)
    with pytest.raises(ValueError):
        restarted.initialize_live(settings)
    with pytest.raises(ValueError):
        restarted.pin_live_family("etf")
    with pytest.raises(ValueError):
        restarted.snapshot("plain")
    with pytest.raises(ValueError):
        restarted.reserve("other", "leveraged", "069500", "buy", 1, 10_000)
    assert restarted.snapshot("short") == before
    assert restarted.snapshot("signal")["available"] == 1_500_000
    assert restarted.order("other") is None


def test_older_funding_writer_cannot_unlock_pinned_stock_book(settings, manifest, monkeypatch):
    book = _live_book(settings, manifest)
    _signed(settings, manifest, monkeypatch)
    book.initialize_live(settings, family="stock")
    # Simulate the v1 writer during a rolling upgrade or rollback.
    with closing(sqlite3.connect(str(manifest) + ".sqlite")) as db, db:
        with pytest.raises(sqlite3.IntegrityError):
            db.execute(
                "UPDATE live_funding SET deposit_digest=?, verified_at=? WHERE id=1 AND deposit_digest IS NULL",
                ("b" * 64, CLOCK.isoformat()),
            )
    assert book.require_family("stock", session=CLOCK.date())["capital_krw"] == 3_000_001


@pytest.mark.parametrize("live", [False, True])
@pytest.mark.parametrize("family, lane, symbol, rejected", [
    ("stock", "short", "005930", "plain"),
    ("etf", "leveraged", "069500", "signal"),
])
def test_older_writer_cannot_insert_or_reassign_cross_family_intents(
    settings, manifest, monkeypatch, live, family, lane, symbol, rejected
):
    path = str(manifest) + ".sqlite"
    if live:
        book = _live_book(settings, manifest)
        if family == "stock":
            _signed(settings, manifest, monkeypatch)
            book.initialize_live(settings)
            book.pin_live_family("stock")
        else:
            _signed(settings, manifest, monkeypatch, existing_disposable_krw=0, **DEPOSIT)
            book.initialize_live(settings, family="etf")
    else:
        book = FourLedger(path)
        book.initialize(3_000_001 if family == "stock" else 0, family=family)
    book.reserve("entry", lane, symbol, "buy", 1, 10_000)
    # A v1 writer has no knowledge of the family pin and writes intents directly.
    with closing(sqlite3.connect(path)) as db, db:
        with pytest.raises(sqlite3.IntegrityError, match="strategy outside ledger family"):
            db.execute(
                """INSERT INTO intents (key,strategy,lot,symbol,side,quantity,limit_price,fee_buffer,metadata)
                   VALUES ('wrong',?,0,?,'buy',1,10000,0,'{}')""",
                (rejected, "069500" if family == "stock" else "005930"),
            )
        with pytest.raises(sqlite3.IntegrityError, match="strategy outside ledger family"):
            db.execute("UPDATE intents SET strategy=? WHERE key='entry'", (rejected,))
    assert book.bind("entry", "20270104:KRX:1")["strategy"] == lane


def test_mixed_legacy_book_cannot_be_reclassified_or_lose_its_reservations(settings, manifest, monkeypatch):
    book = _live_book(settings, manifest)
    _signed(settings, manifest, monkeypatch, **DEPOSIT)
    book.initialize_live(settings)
    book.reserve("legacy", "plain", "069500", "buy", 1, 10_000)
    for family in ("stock", "etf"):
        with pytest.raises(ValueError):
            book.pin_live_family(family)
        with pytest.raises(ValueError):
            book.require_family(family, session=CLOCK.date())
    assert book.snapshot("plain")["reserved"] == 10_000
    assert book.snapshot("signal")["available"] == 1_500_000


@pytest.mark.parametrize(
    "family, facts",
    [
        ("stock", DEPOSIT),
        ("stock", {"existing_disposable_krw": 0}),
        ("etf", DEPOSIT),
        ("etf", {"existing_disposable_krw": 0}),
        ("etf", {"existing_disposable_krw": 0, **DEPOSIT, "additional_deposit_krw": 9_999_999}),
        ("other", {}),
    ],
)
def test_wrong_split_capital_never_starts_live_enrollment(
    settings, manifest, monkeypatch, family, facts
):
    book = _live_book(settings, manifest)
    _signed(settings, manifest, monkeypatch, **facts)
    with pytest.raises(ValueError):
        book.initialize_live(settings, family=family)
    assert not manifest.with_name(manifest.name + ".sqlite").exists()
    assert not manifest.with_name(manifest.name + ".sqlite.enrolled").exists()


def test_verified_etf_account_funds_only_two_five_lot_books(settings, manifest, monkeypatch):
    _signed(settings, manifest, monkeypatch, existing_disposable_krw=0, **DEPOSIT)
    book = _live_book(settings, manifest)
    book.initialize_live(settings, family="etf")
    book.reserve("entry", "plain", "069500", "buy", 1, 50_000)
    reopened = _live_book(settings, manifest)
    reopened.initialize_live(settings, family="etf")
    assert reopened.require_family("etf", session=CLOCK.date())["capital_krw"] == 10_000_000
    other = FourLedger(str(manifest) + ".sqlite", mode="live", account_scope="another")
    with pytest.raises(ValueError):
        other.require_family("etf", session=CLOCK.date())
    for lane in ("plain", "leveraged"):
        assert [reopened.snapshot(lane, i)["cash"] for i in range(5)] == [1_000_000] * 5
    assert reopened.snapshot("plain")["available"] == 950_000
    with pytest.raises(ValueError):
        reopened.require_family("stock", session=CLOCK.date())
    with pytest.raises(ValueError):
        reopened.require_family("etf", session=CLOCK.date() - timedelta(days=1))
    with pytest.raises(ValueError):
        reopened.snapshot("short")
    with pytest.raises(ValueError):
        reopened.reserve("wrong", "signal", "005930", "buy", 1, 1)
    assert reopened.order("wrong") is None


def test_rehearsal_books_obey_the_same_family_restrictions(tmp_path):
    etf = FourLedger(tmp_path / "etf", account_scope="separate")
    etf.initialize(0, family="etf")
    stock = FourLedger(tmp_path / "stock", account_scope="original")
    stock.initialize(3_000_001, family="stock")
    assert etf.require_family("etf", session=CLOCK.date()) == {
        "family": "etf", "account_scope": "separate", "capital_krw": 10_000_000, "effective_session": None,
    }
    assert stock.require_family("stock", session=CLOCK.date())["capital_krw"] == 3_000_001
    assert etf.snapshot("plain", 4)["cash"] == 1_000_000
    assert stock.snapshot("short")["cash"] == 1_500_000
    with pytest.raises(ValueError):
        stock.reserve("e", "plain", "069500", "buy", 1, 1)
    with pytest.raises(ValueError):
        etf.reserve("s", "short", "005930", "buy", 1, 1)
    with pytest.raises(ValueError):
        stock.initialize(3_000_001, family="etf")
    with pytest.raises(ValueError):
        etf.initialize(0, family="stock")


def test_rehearsal_pin_cannot_hide_existing_etf_order(tmp_path):
    book = FourLedger(tmp_path / "mixed")
    book.initialize(3_000_001)
    book.reserve("entry", "plain", "069500", "buy", 1, 10_000)
    with pytest.raises(ValueError):
        book.initialize(3_000_001, family="stock")
    assert book.snapshot("plain")["reserved"] == 10_000
