"""Bind a dedicated book without rotating a live position's account identity."""

import hmac
import json
import os
import stat
from pathlib import Path

from app.core.config import Settings
from app.services.account_drawdown_recovery import recovery_account_fingerprint
from app.services.execution_account_route import configured_kis_account_reference
from app.services.position_identity import stable_account_scope_hmac_key


def four_key(settings: Settings) -> bytes | None:
    """Use the stable key where already configured. Alias-only live accounts opt in separately."""
    path = os.environ.get("KAI_EXEC_FOUR_ACCOUNT_KEY_PATH")
    shared = stable_account_scope_hmac_key(settings)
    if path is None:
        return shared
    if (shared or settings.account_drawdown_recovery_scope_secret or settings.runtime_mode != "live"
            or settings.runtime_broker_provider != "kis" or not configured_kis_account_reference(settings)
            or not str(settings.execution_position_account_scope or "").strip()):
        return None
    location = Path(path)
    if not location.is_absolute():
        return None
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    try:
        directory = os.open(location.parent, flags | os.O_DIRECTORY)
        try:
            parent = os.fstat(directory)
            if parent.st_uid != os.getuid() or parent.st_mode & 0o077:
                return None
            with os.fdopen(os.open(location.name, flags, dir_fd=directory), "rb") as stream:
                info = os.fstat(stream.fileno())
                if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                        or info.st_mode & 0o077 or info.st_nlink != 1):
                    return None
                key = stream.read(33)
                return key if len(key) == 32 else None
        finally:
            os.close(directory)
    except (OSError, ValueError):
        return None


def four_account_scope(settings: Settings) -> str:
    """The optional binding covers the legacy scope, mode, product and account together."""
    key = four_key(settings)
    if key is None:
        raise ValueError("account_scope_unavailable")
    legacy = recovery_account_fingerprint(settings)
    if "KAI_EXEC_FOUR_ACCOUNT_KEY_PATH" not in os.environ:
        return legacy
    fields = [settings.runtime_mode, legacy, configured_kis_account_reference(settings)]
    payload = json.dumps(fields, separators=(",", ":")).encode()
    return hmac.digest(key, b"kai:four-scope:v1\0" + payload, "sha256").hex()[:24]
