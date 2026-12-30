"""Private offline attestations for quarantined proposals. No broker or HTTP entry point."""

import fcntl
import hmac
import logging
import os
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from secrets import token_hex

from app.core.config import Settings
from app.services.execution_account_route import configured_kis_account_reference
from app.services.four_account import four_account_scope, four_key
from app.services.four_funding import _checked_file
from app.services.four_origin import FourApproval

_LOG = logging.getLogger(__name__)
_READ = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK


@contextmanager
def _directory(path: Path) -> Iterator[int]:
    if not path.is_absolute() or ".." in path.parts:
        raise ValueError("private_absolute_path_required")
    fd = os.open(path, _READ | os.O_DIRECTORY)
    try:
        _checked_file(fd, directory=True)
        yield fd
    finally:
        os.close(fd)


def _read(directory: int, name: str, limit: int) -> bytes:
    with os.fdopen(os.open(name, _READ, dir_fd=directory), "rb") as stream:
        _checked_file(stream.fileno())
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError("oversized_approval_file")
    return data


def _exists(directory: int, name: str) -> bool:
    try:
        os.stat(name, dir_fd=directory, follow_symlinks=False)
    except FileNotFoundError:
        return False
    return True


def _write_once(directory: int, name: str, data: bytes) -> None:
    if _exists(directory, name + ".revoked"):
        raise ValueError("approval_already_decided")
    # Only link fully synced evidence. Never replace an earlier decision.
    temporary = "." + token_hex(16)
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(fd)
        os.link(temporary, name, src_dir_fd=directory, dst_dir_fd=directory, follow_symlinks=False)
    except FileExistsError:
        raise ValueError("approval_already_decided") from None
    finally:
        os.unlink(temporary, dir_fd=directory)
    os.fsync(directory)


@dataclass(frozen=True, repr=False)
class FourAuthority:
    """The offline publisher and reader share a dedicated 32-byte secret."""

    settings: Settings
    directory: Path
    key_path: Path
    clock: Callable[[], datetime] | None = field(default=None, kw_only=True)

    def _name(self, key: str) -> str:
        if self.settings.runtime_broker_provider != "kis" or not configured_kis_account_reference(self.settings):
            raise ValueError("invalid_approval_route")
        return f"{self.settings.runtime_mode}-{four_account_scope(self.settings)}-{sha256(key.encode()).hexdigest()}"

    def _signature(self, name: str, body: bytes) -> bytes:
        with _directory(self.key_path.parent) as directory:
            secret = _read(directory, self.key_path.name, 32)
        account_key = four_key(self.settings)
        if len(secret) != 32 or not account_key or hmac.compare_digest(secret, account_key):
            raise ValueError("invalid_approval_key")
        if self.settings.runtime_mode == "live":
            pin = os.environ.get("KAI_EXEC_FOUR_APPROVAL_KEY_SHA256", "")
            if not hmac.compare_digest(pin, sha256(secret).hexdigest()):
                raise ValueError("untrusted_approval_key")
        message = b"kai:four-approval:v1\0" + os.fsencode(self.directory / name) + b"\0" + body
        return hmac.digest(secret, message, "sha256").hex().encode()

    def _check(self, approval: FourApproval, key: str) -> None:
        if (approval.mode != self.settings.runtime_mode or approval.account_scope != four_account_scope(self.settings)
                or approval.key != key):
            raise ValueError("approval_binding_mismatch")
        now = self.clock() if self.clock and approval.mode != "live" else datetime.now(UTC)
        if not approval.approved_at <= now < approval.expires_at <= approval.approved_at + timedelta(seconds=5):
            raise ValueError("expired_or_invalid_approval")

    def publish(self, approval: FourApproval) -> None:
        """Publish at most once, exclusively from an offline rehearsal."""
        if self.settings.runtime_mode not in ("mock", "paper") or type(approval) is not FourApproval:
            raise ValueError("rehearsal_approval_required")
        approval = FourApproval.model_validate(approval.model_dump())
        name = self._name(approval.key)
        with _directory(self.directory) as directory:
            fcntl.flock(directory, fcntl.LOCK_EX)
            self._check(approval, approval.key)
            body = approval.model_dump_json().encode()
            data = self._signature(name, body) + b"\n" + body
            _write_once(directory, name, data)

    def revoke(self, key: str) -> None:
        """Permanent deny marker, even if the positive record has yet to arrive."""
        name = self._name(key)
        with _directory(self.directory) as directory:
            fcntl.flock(directory, fcntl.LOCK_EX)
            if not _exists(directory, name + ".revoked"):
                os.close(os.open(name + ".revoked", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory))
            os.fsync(directory)

    def read_approval(self, *, account_scope: str, mode: str, key: str) -> FourApproval | None:
        """Always reread the evidence. The origin verifier checks the exact reservation and lane TTL."""
        try:
            if mode != self.settings.runtime_mode or account_scope != four_account_scope(self.settings):
                raise ValueError("approval_binding_mismatch")
            name = self._name(key)
            with _directory(self.directory) as directory:
                fcntl.flock(directory, fcntl.LOCK_SH)
                if _exists(directory, name + ".revoked"):
                    raise ValueError("revoked")
                signature, _, body = _read(directory, name, 4096).partition(b"\n")
                if not hmac.compare_digest(signature, self._signature(name, body)):
                    raise ValueError("invalid_signature")
                approval = FourApproval.model_validate_json(body)
                if approval.model_dump_json().encode() != body:  # Reject ambiguous or duplicate fields.
                    raise ValueError("ambiguous_record")
                self._check(approval, key)
                return approval
        except (OSError, ValueError, TypeError, OverflowError) as exc:
            codes = {
                "revoked", "invalid_signature", "ambiguous_record", "expired_or_invalid_approval",
                "untrusted_approval_key", "invalid_approval_key", "approval_binding_mismatch",
            }
            reason = str(exc) if type(exc) is ValueError and str(exc) in codes else "record_unavailable"
            _LOG.warning("four_approval_denied reason=%s", reason)
            return None
