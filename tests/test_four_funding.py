"""Synthetic funding policy only. No broker or operating account."""

import json
import os
from datetime import datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest
from app.api.schemas.execution import PlaceOrderRequest
from app.core.config import Settings
from app.services.account_drawdown_recovery import recovery_account_fingerprint
from app.services.broker_orders import _evaluate_final_automated_buy_cash_boundary

CLOCK = datetime.fromisoformat("2027-01-04T10:01:00+09:00")
ENV = "KAI_EXEC_FOUR_FUNDING_MANIFEST"


@pytest.fixture
def settings():
    return Settings(
        runtime_mode="live",
        kis_account_number="12345678",
        account_drawdown_recovery_scope_secret="synthetic-funding-account-key-only-123",
    )


@pytest.fixture
def manifest(settings, tmp_path, monkeypatch):
    return _write_policy(settings, tmp_path, monkeypatch)


def _write_policy(settings, tmp_path, monkeypatch):
    path = tmp_path / "allocation.json"
    path.write_text(
        json.dumps(
            {
                "schema_version": "four_funding.v1",
                "mode": "live",
                "account_scope": recovery_account_fingerprint(settings),
                "effective_session": "2027-01-04",
                "legacy_krw": 0,
            }
        )
    )
    path.chmod(0o600)
    monkeypatch.setenv(ENV, str(path))
    return path


def boundary(settings, *, side="buy", exchange="KRX", source="execution-job:a", now=CLOCK):
    command = PlaceOrderRequest(
        idempotency_key="i",
        symbol="005930",
        side=side,
        exchange=exchange,
        quantity=1,
        limit_price=Decimal(10000),
        metadata={"four_origin": {"approved": True}},
    )
    return _evaluate_final_automated_buy_cash_boundary(
        settings=settings,
        db=None,
        adapter=SimpleNamespace(provider="kis"),
        command=command,
        plan_item=None,
        request_source=source,
        execution_scope=None,
        snapshot=None,
        snapshot_error=None,
        exclude_order_id="current",
        observed_at=now,
        access_token="",
    )


@pytest.mark.parametrize(
    "source", ["monitoring:intraday_target_stop_monitor", "short-term-watcher:decision", "execution-job:a"]
)
@pytest.mark.parametrize("exchange", ["KRX", "NXT", "SOR"])
def test_zero_legacy_budget_reaches_every_domestic_auto_buy_even_without_a_watch_item(
    settings, manifest, source, exchange
):
    result = boundary(settings, source=source, exchange=exchange)
    assert not result.allowed and result.gate_name == "legacy_buy_budget_zero"
    assert result.sells_risk_reduction_allowed
    assert "12345678" not in str(result.payload)
    assert boundary(settings, source=source, exchange=exchange, side="sell") is None


def test_unconfigured_boundary_manual_and_non_domestic_unchanged(settings, manifest, monkeypatch):
    assert boundary(settings, exchange="NASD") is None
    assert boundary(settings, source="post:/orders") is None
    monkeypatch.delenv(ENV)
    assert boundary(settings) is None


@pytest.mark.parametrize(
    "corrupt",
    [
        "gone",
        "empty_path",
        "public",
        "symlink",
        "bad",
        "wrong_account",
        "extra",
        "false_zero",
        "duplicate",
        "present_but_missing_key",
    ],
)
def test_configured_unverifiable_policy_only_fences_automatic_entries(settings, manifest, monkeypatch, corrupt):
    policy = json.loads(manifest.read_text())
    if corrupt == "gone":
        manifest.unlink()
    elif corrupt == "empty_path":
        monkeypatch.setenv(ENV, "")
    elif corrupt == "public":
        manifest.chmod(0o644)
    elif corrupt == "symlink":
        target = manifest.rename(manifest.with_name("other"))
        manifest.symlink_to(target)
    elif corrupt == "bad":
        manifest.write_text("{")
    elif corrupt == "wrong_account":
        settings = settings.model_copy(update={"kis_account_number": "87654321"})
    elif corrupt == "extra":
        manifest.write_text(json.dumps({**policy, "deposit_confirmed": True}))
    elif corrupt == "false_zero":
        manifest.write_text(json.dumps({**policy, "legacy_krw": False}))
    elif corrupt == "duplicate":
        manifest.write_text('{"legacy_krw": 42,' + manifest.read_text()[1:])
    else:
        settings = settings.model_copy(update={"account_drawdown_recovery_scope_secret": None})
    from app.services.four_funding import read_four_funding

    with pytest.raises(ValueError):
        read_four_funding(settings, now=CLOCK)
    assert boundary(settings).gate_name == "legacy_buy_budget_zero"
    assert boundary(settings, side="sell") is None
    assert boundary(settings, source="post:/orders") is None


def test_effective_date_is_kst_and_does_not_expire_the_next_day(settings, manifest):
    assert boundary(settings, now=CLOCK - timedelta(days=1)).gate_name == "legacy_buy_budget_zero"
    assert boundary(settings, now=CLOCK + timedelta(days=65)).gate_name == "legacy_buy_budget_zero"


def test_zero_budget_does_not_prove_existing_cash_or_an_additional_deposit(settings, manifest):
    from app.services.four_funding import read_four_funding

    plan = read_four_funding(settings, now=CLOCK)
    assert plan.legacy_krw == plan.plain_krw == plan.leveraged_krw == 0
    assert plan.stock_capital is None
    assert plan.short_krw == plan.signal_krw == 0


def test_previous_disposable_balance_and_settled_new_deposit_are_independent(settings, manifest):
    from app.services.four_funding import FundingEvidence, read_four_funding

    def read(**scope):
        return FundingEvidence(
            **scope, existing_disposable_krw=3_000_001, existing_digest="a" * 64, verified_at=CLOCK
        )

    plan = read_four_funding(settings, now=CLOCK, read_evidence=read)
    assert plan.stock_capital == 3_000_001
    assert plan.short_krw == plan.signal_krw == 1_500_000
    assert plan.plain_krw == plan.leveraged_krw == plan.legacy_krw == 0

    def full(**scope):
        return read(**scope).model_copy(update={"additional_deposit_krw": 10_000_000, "deposit_digest": "b" * 64})

    plan = read_four_funding(settings, now=CLOCK, read_evidence=full)
    assert plan.plain_krw == plan.leveraged_krw == 5_000_000
    assert plan.short_krw == plan.signal_krw == 1_500_000
    assert plan.legacy_krw == 0
    assert boundary(settings).gate_name == "legacy_buy_budget_zero"


@pytest.mark.parametrize(
    "change",
    [
        {"account_scope": "1" * 24},
        {"mode": "paper"},
        {"verified_at": CLOCK + timedelta(seconds=1)},
        {"verified_at": CLOCK - timedelta(minutes=6)},
        {"verified_at": CLOCK - timedelta(days=1)},
        {"effective_session": (CLOCK - timedelta(days=1)).date()},
        {"existing_disposable_krw": True},
        {"additional_deposit_krw": 10_000_000},
        {"additional_deposit_krw": 10_000_000, "deposit_digest": "a" * 64},
        {"additional_deposit_krw": 9_999_999, "deposit_digest": "b" * 64},
    ],
)
def test_reused_mismatched_or_insufficient_cash_evidence_is_rejected(settings, manifest, change):
    from app.services.four_funding import FundingEvidence, read_four_funding

    def read(**scope):
        return FundingEvidence(
            **scope, verified_at=CLOCK, existing_disposable_krw=50, existing_digest="a" * 64
        ).model_copy(update=change)

    with pytest.raises(ValueError):
        read_four_funding(settings, now=CLOCK, read_evidence=read)


@pytest.mark.parametrize("configured", [False, True])
def test_full_paper_submission_stops_before_adapter_when_configured_policy_is_unavailable(
    configured, tmp_path, monkeypatch
):
    from app.models.runtime import ExecutionPlanItem
    from app.services.broker_orders import place_broker_order
    from test_two_track_broker_boundary import (
        MONITORING_SOURCE,
        _adapter,
        _persist_watch_plan,
        _resume,
        _settings,
        _watch_command,
        _watch_item,
        build_test_app,
    )

    monkeypatch.delenv(ENV, raising=False)
    if configured:
        monkeypatch.setenv(ENV, str(tmp_path / "missing.json"))
    cfg = _settings(tmp_path, "funding-boundary.db")
    adapter = _adapter()
    app, engine = build_test_app(settings=cfg, broker_adapter=adapter)
    try:
        _resume(app)
        item = _watch_item(
            settings=cfg,
            item_id="watch",
            lane="signal-decider",
            source_key="watch-source",
            price=Decimal(100000),
            quantity=1,
        )
        with app.state.db_session_factory() as db:
            _persist_watch_plan(session=db, items=[item], suffix="funding")
            command = _watch_command(db.get(ExecutionPlanItem, "watch"))
            result = place_broker_order(
                settings=cfg,
                adapter=adapter,
                db=db,
                command=command,
                request_source=MONITORING_SOURCE,
            )
            if configured:
                assert result.status_code == 409, result.payload
                assert result.payload["block_reason"] == "legacy_buy_budget_zero"
                assert not adapter.order_calls
            else:
                assert result.status_code == 201, result.payload
                assert len(adapter.order_calls) == 1
    finally:
        engine.dispose()


def _signed(settings, manifest, monkeypatch, **updates):
    import hmac
    from datetime import UTC
    from hashlib import sha256

    ledger = str(manifest) + ".sqlite"
    proof = {
        "mode": "live",
        "account_scope": recovery_account_fingerprint(settings),
        "effective_session": "2027-01-04",
        "verified_at": datetime.now(UTC).isoformat(),
        "existing_disposable_krw": 3_000_001,
        "existing_digest": "a" * 64,
        "additional_deposit_krw": 0,
        "deposit_digest": None,
        **updates,
    }
    encoded = json.dumps(proof, sort_keys=True, separators=(",", ":")).encode()
    message = b"kai:four-funding:v1\0" + ledger.encode() + b"\0" + encoded
    static = json.dumps({k: v for k, v in proof.items() if k != "verified_at"}, sort_keys=True, separators=(",", ":"))
    monkeypatch.setenv("KAI_EXEC_FOUR_FUNDING_EVIDENCE_SHA256", sha256(static.encode()).hexdigest())
    proof["signature"] = hmac.digest(
        settings.account_drawdown_recovery_scope_secret.encode(), message, "sha256"
    ).hex()
    path = manifest.with_name(manifest.name + ".evidence.json")
    path.write_text(json.dumps(proof))
    path.chmod(0o600)
    return path


def _live_book(settings, manifest):
    from app.services.four_ledger import FourLedger

    return FourLedger(str(manifest) + ".sqlite", mode="live", account_scope=recovery_account_fingerprint(settings))


def test_no_unsigned_initialization_or_book_creation_without_verification(settings, manifest, monkeypatch):
    book = _live_book(settings, manifest)
    with pytest.raises(ValueError):
        book.initialize(5_000_000)
    with pytest.raises(ValueError):
        book.initialize_live(settings)
    proof = _signed(settings, manifest, monkeypatch)
    proof.write_text(proof.read_text().replace("3000001", "9000001"))
    with pytest.raises(ValueError):
        book.initialize_live(settings)
    assert not manifest.with_name(manifest.name + ".sqlite").exists()


def test_live_stock_first_then_verified_deposit_once_without_top_up(settings, manifest, monkeypatch):
    book = _live_book(settings, manifest)
    _signed(settings, manifest, monkeypatch)
    book.initialize_live(settings)
    assert book.snapshot("plain")["cash"] == book.snapshot("leveraged")["cash"] == 0
    assert book.snapshot("short")["cash"] == book.snapshot("signal")["cash"] == 1_500_000
    with pytest.raises(ValueError):
        book.reserve("x", "plain", "069500", "buy", 1, 10000)
    _signed(settings, manifest, monkeypatch, additional_deposit_krw=10_000_000, deposit_digest="b" * 64)
    book.initialize_live(settings)
    book.reserve("etf", "plain", "069500", "buy", 2, 10_000)
    book.bind("etf", "20270104:KRX:1")
    book.apply("etf", "20270104:KRX:1", filled_qty=2, filled_value=20_000)
    restarted = _live_book(settings, manifest)
    restarted.initialize_live(settings)
    assert restarted.snapshot("plain")["cash"] == 980_000
    assert sum(restarted.snapshot("leveraged", lot)["cash"] for lot in range(5)) == 5_000_000
    for changed in (
        {"existing_disposable_krw": 13_000_001},
        {"existing_digest": "c" * 64},
        {"deposit_digest": "d" * 64},
    ):
        _signed(settings, manifest, monkeypatch, **{"additional_deposit_krw": 10_000_000, "deposit_digest": "b" * 64, **changed})
        with pytest.raises(ValueError):
            book.initialize_live(settings)
    assert book.snapshot("short")["cash"] == 1_500_000
    assert book.snapshot("plain")["cash"] == 980_000


def test_no_io_on_final_cash_path(settings, manifest, monkeypatch):
    def unexpected(*args, **kwargs):
        raise AssertionError("no storage access under the account lock")

    monkeypatch.setattr("app.services.four_funding.os.open", unexpected)
    assert boundary(settings).gate_name == "legacy_buy_budget_zero"


def test_bound_evidence_cannot_bootstrap_another_or_missing_ledger(settings, manifest, tmp_path, monkeypatch):
    from shutil import copyfile

    from app.services.four_ledger import FourLedger

    book = _live_book(settings, manifest)
    _signed(settings, manifest, monkeypatch, additional_deposit_krw=10_000_000, deposit_digest="b" * 64)
    book.initialize_live(settings)
    path = manifest.with_name(manifest.name + ".sqlite")
    other = tmp_path / "copied.db"
    copyfile(path, other)
    other.chmod(0o600)
    duplicate = FourLedger(other, mode="live", account_scope=recovery_account_fingerprint(settings))
    with pytest.raises(ValueError):
        duplicate.initialize_live(settings)
    with pytest.raises(ValueError):
        duplicate.snapshot("plain")
    path.unlink()
    with pytest.raises(ValueError):
        book.initialize_live(settings)


def test_private_attestation_must_be_reverified_before_enrollment(settings, manifest, monkeypatch):
    from datetime import UTC

    book = _live_book(settings, manifest)
    _signed(settings, manifest, monkeypatch, verified_at=(datetime.now(UTC) - timedelta(hours=1)).isoformat())
    with pytest.raises(ValueError):
        book.initialize_live(settings)
    _signed(settings, manifest, monkeypatch)
    book.initialize_live(settings)
    assert book.snapshot("short")["cash"] == 1_500_000


def test_signed_evidence_requires_a_deployment_pin_independent_of_the_hmac(settings, manifest, monkeypatch):
    from datetime import UTC

    book = _live_book(settings, manifest)
    key = "KAI_EXEC_FOUR_FUNDING_EVIDENCE_SHA256"
    _signed(settings, manifest, monkeypatch)
    monkeypatch.delenv(key)
    with pytest.raises(ValueError):
        book.initialize_live(settings)
    _signed(settings, manifest, monkeypatch)
    pin = os.environ[key]
    _signed(settings, manifest, monkeypatch, additional_deposit_krw=10_000_000, deposit_digest="b" * 64)
    monkeypatch.setenv(key, pin)
    with pytest.raises(ValueError):
        book.initialize_live(settings)
    _signed(settings, manifest, monkeypatch, verified_at=(datetime.now(UTC) - timedelta(seconds=1)).isoformat())
    assert os.environ[key] == pin
    book.initialize_live(settings)
    assert book.snapshot("plain")["cash"] == 0


def test_future_opening_can_be_verified_without_lifting_the_legacy_gate(settings, manifest):
    from app.services.four_funding import FundingEvidence, read_four_funding

    before_open = CLOCK - timedelta(days=4)

    def read(**scope):
        return FundingEvidence(**scope, existing_disposable_krw=3_000_001, existing_digest="a" * 64, verified_at=before_open)

    assert read_four_funding(settings, now=before_open, read_evidence=read).short_krw == 1_500_000
    assert boundary(settings, now=before_open).gate_name == "legacy_buy_budget_zero"


@pytest.mark.parametrize("has_marker", [False, True])
def test_interrupted_initial_enrollment(settings, manifest, monkeypatch, has_marker):
    path = manifest.with_name(manifest.name + ".sqlite")
    path.touch(mode=0o600)
    book = _live_book(settings, manifest)
    _signed(settings, manifest, monkeypatch)
    if has_marker:
        path.with_name(path.name + ".enrolled").touch(mode=0o600)
        with pytest.raises(ValueError, match="restore the enrolled ledger"):
            book.initialize_live(settings)
    else:
        book.initialize_live(settings)
        assert book.snapshot("signal")["cash"] == 1_500_000


def test_unattested_prior_live_book_requires_reconciliation_without_reseeding(settings, manifest, monkeypatch):
    import sqlite3
    from contextlib import closing

    path = manifest.with_name(manifest.name + ".sqlite")
    path.touch(mode=0o600)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE funding(id INTEGER, mode TEXT, scope TEXT, stock_capital INTEGER)")
        db.execute("INSERT INTO funding VALUES(1,'live',?,3000001)", (recovery_account_fingerprint(settings),))
    before = path.read_bytes()
    _signed(settings, manifest, monkeypatch)
    book = _live_book(settings, manifest)
    with pytest.raises(ValueError, match="live funding evidence required"):
        book.initialize_live(settings)
    assert path.read_bytes() == before
    assert not path.with_name(path.name + ".enrolled").exists()
