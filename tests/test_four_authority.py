import hmac
import os
from datetime import UTC, datetime, timedelta
from hashlib import sha256

import pytest
from app.core.config import Settings
from app.services.four_account import four_account_scope
from app.services.four_authority import FourAuthority
from app.services.four_origin import FourApproval

NOW = datetime(2027, 1, 4, 0, 7, tzinfo=UTC)


@pytest.fixture
def book(tmp_path, monkeypatch):
    monkeypatch.delenv("KAI_EXEC_FOUR_ACCOUNT_KEY_PATH", raising=False)
    settings = Settings(
        kis_account_number="12345678", kis_account_product_code="01",
        account_drawdown_recovery_scope_secret="a" * 32,
    )
    directory = tmp_path / "approvals"
    directory.mkdir(mode=0o700)
    key = tmp_path / "issuer.key"
    key.write_bytes(b"b" * 32)
    key.chmod(0o600)
    return settings, directory, key


def proof(settings, now=NOW):
    return FourApproval(
        mode=settings.runtime_mode, account_scope=four_account_scope(settings),
        key="2027-01-04:short:005930:entry", approved_at=now, expires_at=now + timedelta(seconds=3),
        reservation_digest="d" * 64, evidence_digest="e" * 64,
    )


def lookup(approval):
    return {"mode": approval.mode, "account_scope": approval.account_scope, "key": approval.key}


@pytest.mark.parametrize("mode", ["mock", "paper"])
def test_offline_approval_can_be_reread_after_restart_until_expiry(book, mode):
    settings, directory, key = book
    settings = settings.model_copy(update={"runtime_mode": mode})
    approval = proof(settings)
    now = NOW
    issuer = FourAuthority(settings, directory, key, clock=lambda: now)
    assert issuer.read_approval(**lookup(approval)) is None
    issuer.publish(approval)
    reader = FourAuthority(settings, directory, key, clock=lambda: now)
    assert reader.read_approval(**lookup(approval)) == approval
    assert reader.read_approval(**lookup(approval)) == approval
    now = approval.expires_at
    assert reader.read_approval(**lookup(approval)) is None


def test_revocation_is_permanent_across_restarts_and_replayed_evidence(book):
    issuer = FourAuthority(*book, clock=lambda: NOW)
    approval = proof(book[0])
    issuer.publish(approval)
    with pytest.raises(ValueError, match="already_decided"):
        issuer.publish(approval.model_copy(update={"reservation_digest": "b" * 64}))
    record, = book[1].iterdir()
    original = record.read_bytes()
    issuer.revoke(approval.key)
    issuer.revoke(approval.key)
    record.write_bytes(original)
    reopened = FourAuthority(*book, clock=lambda: NOW)
    assert reopened.read_approval(**lookup(approval)) is None
    with pytest.raises(ValueError, match="already_decided"):
        reopened.publish(approval)


def test_revocation_before_publication_blocks_a_late_decision(book):
    issuer = FourAuthority(*book, clock=lambda: NOW)
    approval = proof(book[0])
    issuer.revoke(approval.key)
    with pytest.raises(ValueError, match="already_decided"):
        issuer.publish(approval)


def test_live_requires_an_external_attestation_and_the_pinned_issuer_key(book, monkeypatch):
    settings, directory, key = book
    settings = settings.model_copy(update={"runtime_mode": "live"})
    monkeypatch.delenv("KAI_EXEC_FOUR_APPROVAL_KEY_SHA256", raising=False)
    yesterday = datetime.now(UTC) - timedelta(days=1)
    authority = FourAuthority(settings, directory, key, clock=lambda: yesterday)
    approval = proof(settings, datetime.now(UTC))
    with pytest.raises(ValueError, match="rehearsal_approval_required"):
        authority.publish(approval)
    assert not list(directory.iterdir())

    # Independent fixture for the on-disk wire format, never call the rehearsal writer.
    path = directory / f"live-{approval.account_scope}-{sha256(approval.key.encode()).hexdigest()}"

    def attest(record, *, duplicate=False):
        body = record.model_dump_json().encode()
        if duplicate:
            body = b'{"mode":"mock",' + body[1:]
        message = b"kai:four-approval:v1\0" + os.fsencode(path) + b"\0" + body
        signature = hmac.digest(key.read_bytes(), message, "sha256").hex().encode()
        path.write_bytes(signature + b"\n" + body)
        path.chmod(0o600)

    attest(approval)
    assert authority.read_approval(**lookup(approval)) is None
    monkeypatch.setenv("KAI_EXEC_FOUR_APPROVAL_KEY_SHA256", "f" * 64)
    assert authority.read_approval(**lookup(approval)) is None
    monkeypatch.setenv("KAI_EXEC_FOUR_APPROVAL_KEY_SHA256", sha256(key.read_bytes()).hexdigest())
    assert authority.read_approval(**lookup(approval)) == approval
    attest(approval, duplicate=True)
    assert authority.read_approval(**lookup(approval)) is None
    attest(proof(settings, yesterday))
    assert authority.read_approval(**lookup(approval)) is None
    authority.revoke(approval.key)
    attest(approval)
    assert authority.read_approval(**lookup(approval)) is None


def test_record_cannot_move_between_directories_or_change_economics(book):
    settings, directory, key = book
    issuer = FourAuthority(*book, clock=lambda: NOW)
    approval = proof(settings)
    issuer.publish(approval)
    record, = directory.iterdir()
    alternate = directory.parent / "secondary"
    alternate.mkdir(mode=0o700)
    copy = alternate / record.name
    copy.write_bytes(record.read_bytes())
    copy.chmod(0o600)
    assert FourAuthority(settings, alternate, key, clock=lambda: NOW).read_approval(**lookup(approval)) is None
    for mismatch in ({"mode": "paper"}, {"account_scope": "0" * 24}, {"key": "../other"}):
        assert issuer.read_approval(**(lookup(approval) | mismatch)) is None
    record.write_bytes(record.read_bytes().replace(b"d" * 64, b"f" * 64))
    assert issuer.read_approval(**lookup(approval)) is None


@pytest.mark.parametrize("bad", [
    {"account_scope": "0" * 24}, {"mode": "live"}, {"approved_at": NOW + timedelta(seconds=1)},
    {"expires_at": NOW}, {"expires_at": NOW + timedelta(seconds=6)},
])
def test_no_publication_for_wrong_scope_or_stale_terms(book, bad):
    issuer = FourAuthority(*book, clock=lambda: NOW)
    with pytest.raises(ValueError):
        issuer.publish(proof(book[0]).model_copy(update=bad))
    assert not list(book[1].iterdir())


@pytest.mark.parametrize("problem", ["account_key", "short", "permissions", "symlink", "linked", "parent"])
def test_issuer_key_is_private_and_independent_of_the_account_key(book, problem):
    settings, _, key = book
    if problem == "account_key":
        key.write_bytes(settings.account_drawdown_recovery_scope_secret.encode())
    elif problem == "short":
        key.write_bytes(b"x" * 31)
    elif problem == "permissions":
        key.chmod(0o644)
    elif problem == "symlink":
        moved = key.rename(key.with_suffix(".moved"))
        key.symlink_to(moved)
    elif problem == "linked":
        key.with_suffix(".copy").hardlink_to(key)
    else:
        key.parent.chmod(0o755)
    with pytest.raises((OSError, ValueError)):
        FourAuthority(*book, clock=lambda: NOW).publish(proof(settings))


@pytest.mark.parametrize("problem", ["parent", "permissions", "symlink", "linked", "new_key"])
def test_each_read_rechecks_the_file_and_issuer(book, problem):
    settings, directory, key = book
    issuer = FourAuthority(*book, clock=lambda: NOW)
    approval = proof(settings)
    issuer.publish(approval)
    record, = directory.iterdir()
    if problem == "parent":
        directory.chmod(0o750)
    elif problem == "permissions":
        record.chmod(0o644)
    elif problem == "symlink":
        moved = record.rename(record.with_suffix(".moved"))
        record.symlink_to(moved)
    elif problem == "linked":
        record.with_suffix(".copy").hardlink_to(record)
    else:
        key.write_bytes(b"z" * 32)
    assert issuer.read_approval(**lookup(approval)) is None


def test_publish_interruption_before_sync_leaves_no_readable_decision(book, monkeypatch):
    issuer = FourAuthority(*book, clock=lambda: NOW)
    approval = proof(book[0])

    def unavailable(fd):
        raise OSError("sync failed")

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", unavailable)
        with pytest.raises(OSError):
            issuer.publish(approval)
    assert issuer.read_approval(**lookup(approval)) is None
    issuer.publish(approval)
    assert issuer.read_approval(**lookup(approval)) == approval


def test_concurrent_publish_has_one_winner(book):
    from concurrent.futures import ThreadPoolExecutor

    def publish(digest):
        candidate = proof(book[0]).model_copy(update={"evidence_digest": digest * 64})
        try:
            FourAuthority(*book, clock=lambda: NOW).publish(candidate)
        except ValueError as exc:
            assert str(exc) == "approval_already_decided"
            return None
        return candidate

    with ThreadPoolExecutor(max_workers=4) as pool:
        decisions = list(pool.map(publish, "abcd"))
    winner, = [record for record in decisions if record]
    assert FourAuthority(*book, clock=lambda: NOW).read_approval(**lookup(winner)) == winner


def test_authority_cannot_be_reconfigured_to_return_caller_supplied_proof(book):
    issuer = FourAuthority(*book, clock=lambda: NOW)
    with pytest.raises(AttributeError):
        issuer.read_approval = lambda **_: proof(book[0])


def test_invalid_signature_reports_only_a_reason_code(book, caplog):
    issuer = FourAuthority(*book, clock=lambda: NOW)
    approval = proof(book[0])
    issuer.publish(approval)
    record, = book[1].iterdir()
    record.write_bytes(b"untrusted-secret\n" + approval.model_dump_json().encode())
    assert issuer.read_approval(**lookup(approval)) is None
    assert "invalid_signature" in caplog.text
    for private in ("untrusted-secret", approval.key, approval.account_scope, str(record)):
        assert private not in caplog.text
