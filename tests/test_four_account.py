"""Native execution identity must remain stable across an optional enrollment."""

import json

import pytest
from app.core.config import Settings
from app.services.account_drawdown_recovery import recovery_account_fingerprint
from app.services.four_account import four_account_scope, four_key
from app.services.four_funding import read_four_funding
from app.services.four_ledger import FourLedger
from app.services.position_identity import build_position_identity
from test_four_funding import CLOCK, _signed, _write_policy


@pytest.fixture
def alias():
    return Settings(
        runtime_mode="live", kis_account_number="12345678", kis_account_product_code="01",
        execution_position_account_scope="synthetic legacy route",
    )


def test_separate_key_keeps_legacy_route_and_funds_one_book(alias, tmp_path, monkeypatch):
    original = build_position_identity(settings=alias, provider="kis", exchange="KRX")
    recovery = recovery_account_fingerprint(alias)
    key = tmp_path / "book.key"
    key.write_bytes(b"a" * 32)
    key.chmod(0o600)
    monkeypatch.setenv("KAI_EXEC_FOUR_ACCOUNT_KEY_PATH", str(key))
    scope = four_account_scope(alias)
    assert scope != recovery
    manifest = _write_policy(alias, tmp_path, monkeypatch)
    manifest.write_text(json.dumps({**json.loads(manifest.read_bytes()), "account_scope": scope}))
    # Generate a test attestation with the dedicated key. Exec never receives this settings copy.
    signer = alias.model_copy(update={"account_drawdown_recovery_scope_secret": "a" * 32})
    _signed(signer, manifest, monkeypatch, account_scope=scope)
    ledger = FourLedger(str(manifest) + ".sqlite", mode="live", account_scope=scope)
    ledger.initialize_live(alias)
    assert ledger.snapshot("short")["available"] == ledger.snapshot("signal")["available"] == 1500000
    assert ledger.snapshot("leveraged")["available"] == ledger.snapshot("plain")["available"] == 0
    _signed(signer, manifest, monkeypatch, account_scope=scope,
            additional_deposit_krw=10_000_000, deposit_digest="b" * 64)
    ledger.initialize_live(alias)
    reopened = FourLedger(str(manifest) + ".sqlite", mode="live", account_scope=scope)
    reopened.initialize_live(alias)
    for lane in ("plain", "leveraged"):
        assert sum(reopened.snapshot(lane, lot)["available"] for lot in range(5)) == 5_000_000
    assert reopened.snapshot("short")["available"] == reopened.snapshot("signal")["available"] == 1_500_000
    assert not reopened.orders()
    assert recovery_account_fingerprint(alias) == recovery
    assert build_position_identity(settings=alias, provider="kis", exchange="KRX") == original
    for field, value in (("kis_account_number", "87654321"), ("kis_account_product_code", "02"),
                         ("execution_position_account_scope", "unrelated")):
        changed = alias.model_copy(update={field: value})
        assert four_account_scope(changed) != scope
        with pytest.raises(ValueError):
            ledger.initialize_live(changed)


def test_missing_or_unsafe_key_never_falls_back_to_alias(alias, tmp_path, monkeypatch):
    key = tmp_path / "book.key"
    monkeypatch.setenv("KAI_EXEC_FOUR_ACCOUNT_KEY_PATH", str(key))
    assert four_key(alias) is None
    key.write_bytes(b"a" * 32)
    key.chmod(0o644)
    assert four_key(alias) is None
    key.chmod(0o600)
    link = tmp_path / "redirect"
    link.symlink_to(key)
    monkeypatch.setenv("KAI_EXEC_FOUR_ACCOUNT_KEY_PATH", str(link))
    assert four_key(alias) is None
    monkeypatch.setenv("KAI_EXEC_FOUR_ACCOUNT_KEY_PATH", str(key))
    key.write_bytes(b"short")
    assert four_key(alias) is None
    _write_policy(alias, tmp_path, monkeypatch)
    with pytest.raises(ValueError, match="funding policy or evidence unavailable"):
        read_four_funding(alias, now=CLOCK)


@pytest.mark.parametrize("case", ["shared", "short_secret", "relative", "paper", "directory", "linked"])
def test_unsafe_or_ambiguous_account_binding_fails_closed(alias, tmp_path, monkeypatch, case):
    key = tmp_path / "book.key"
    key.write_bytes(b"a" * 32)
    key.chmod(0o600)
    monkeypatch.setenv("KAI_EXEC_FOUR_ACCOUNT_KEY_PATH", str(key))
    assert four_key(alias) == b"a" * 32
    if case in ("shared", "short_secret"):
        secret = "b" * 32 if case == "shared" else "b"
        alias = alias.model_copy(update={"account_drawdown_recovery_scope_secret": secret})
    elif case == "relative":
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("KAI_EXEC_FOUR_ACCOUNT_KEY_PATH", key.name)
    elif case == "paper":
        alias = alias.model_copy(update={"runtime_mode": "paper"})
    elif case == "directory":
        tmp_path.chmod(0o750)
    else:
        (tmp_path / "second").hardlink_to(key)
    assert four_key(alias) is None
    with pytest.raises(ValueError, match="account_scope_unavailable"):
        four_account_scope(alias)
