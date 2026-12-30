"""Opt-in protection for the four books. Funding evidence never grants order authority.

The private policy only removes legacy domestic auto-buy capacity. Unsetting
the environment variable restores the original boundary. Never provision a
book from an aggregate balance or an asserted receipt in the policy file.

KAI_EXEC_FOUR_FUNDING_MANIFEST is an absolute private policy path. An
independent verifier must reconcile available stock cash excluding the
deposit and any outstanding liabilities. It signs FundingEvidence in
<policy>.evidence.json only after checking the underlying records. Digests
identify the original evidence for audit, and are never proof by themselves.
The signature binds that attestation to <policy>.sqlite. Preserve the ledger
and its .enrolled marker together. A lost ledger requires explicit recovery.
"""

import hmac
import json
import os
import stat
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from app.core.config import Settings
from app.services.account_drawdown_gate import AccountDrawdownDecision
from app.services.account_drawdown_recovery import recovery_account_fingerprint
from app.services.execution_account_route import configured_kis_account_reference
from app.services.position_identity import stable_account_scope_hmac_key

_MANIFEST = "KAI_EXEC_FOUR_FUNDING_MANIFEST"


def _checked_file(fd: int, *, directory: bool = False) -> None:
    info = os.fstat(fd)
    valid = stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode) and info.st_nlink == 1
    if not valid or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("private funding path required")


def _unique(pairs: list[tuple[str, object]]) -> dict:
    if len(dict(pairs)) != len(pairs):
        raise ValueError("duplicate funding field")
    return dict(pairs)


def _private_json(path: Path) -> dict:
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    directory = os.open(path.parent, flags | os.O_DIRECTORY)
    try:
        _checked_file(directory, directory=True)
        with os.fdopen(os.open(path.name, flags, dir_fd=directory), "rb") as stream:
            _checked_file(stream.fileno())
            raw = stream.read(4097)
    finally:
        os.close(directory)
    if len(raw) > 4096:
        raise ValueError("invalid funding manifest")
    data = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique)
    if not isinstance(data, dict):
        raise TypeError("invalid funding data")
    return data


def _policy(settings: Settings, now: datetime) -> tuple[Path, date] | None:
    configured = os.environ.get(_MANIFEST)
    if configured is None:
        return None
    path = Path(configured)
    if (
        not path.is_absolute()
        or now.utcoffset() is None
        or settings.runtime_mode != "live"
        or settings.runtime_broker_provider != "kis"
        or not configured_kis_account_reference(settings)
        or not stable_account_scope_hmac_key(settings)
    ):
        raise ValueError("unverified funding route")
    policy = _private_json(path)
    if not isinstance(policy.get("effective_session"), str):
        raise TypeError("invalid funding policy")
    start = date.fromisoformat(policy["effective_session"])
    expected = {
        "schema_version": "four_funding.v1",
        "mode": "live",
        "account_scope": recovery_account_fingerprint(settings),
        "effective_session": start.isoformat(),
        "legacy_krw": 0,
    }
    if type(policy.get("legacy_krw")) is not int or policy != expected:
        raise ValueError("funding policy conflict")
    return path, start


_Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


class FundingEvidence(BaseModel):
    """Independent opening-capital evidence, with the new deposit excluded from stock cash."""

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid", revalidate_instances="always")
    mode: Literal["live"]
    account_scope: str = Field(pattern=r"^[0-9a-f]{24}$")
    effective_session: date
    verified_at: AwareDatetime
    existing_disposable_krw: int = Field(ge=0, le=2**63 - 1)
    existing_digest: _Digest
    additional_deposit_krw: int = Field(default=0, ge=0)
    deposit_digest: _Digest | None = None


@dataclass(frozen=True)
class FourFunding:
    """Opening allocation only. No authority to initialize, top up, or trade."""

    stock_capital: int | None = None
    short_krw: int = 0
    signal_krw: int = 0
    plain_krw: int = 0
    leveraged_krw: int = 0
    legacy_krw: int = 0


def _private_evidence(path: Path, settings: Settings) -> FundingEvidence | None:
    """Verify a signed, local, ledger-bound attestation. This runtime has no signing endpoint."""
    try:
        payload = _private_json(Path(f"{path}.evidence.json"))
    except FileNotFoundError:
        return None
    signature = payload.pop("signature", None)
    secret = stable_account_scope_hmac_key(settings)
    if not secret or not isinstance(signature, str):
        raise ValueError("missing funding attestation")
    body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    message = b"kai:four-funding:v1\0" + os.fsencode(f"{path}.sqlite") + b"\0" + body
    expected = hmac.digest(secret, message, "sha256").hex()
    if not hmac.compare_digest(signature, expected):
        raise ValueError("invalid funding attestation")
    # The HMAC key is shared with Exec. Bind the static facts separately to
    # the operator's independently checked process configuration so a newly
    # signed file alone cannot add funds. Reverification changes only the time.
    payload.pop("verified_at", None)
    facts = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    pin = os.environ.get("KAI_EXEC_FOUR_FUNDING_EVIDENCE_SHA256", "")
    if not hmac.compare_digest(pin, sha256(facts).hexdigest()):
        raise ValueError("unapproved opening capital")
    return FundingEvidence.model_validate_json(body)


def _proof(
    settings: Settings,
    now: datetime,
    path: Path,
    start: date,
    read_evidence: Callable[..., FundingEvidence | None] | None = None,
) -> FundingEvidence | None:
    scope = recovery_account_fingerprint(settings)
    evidence = (
        _private_evidence(path, settings)
        if read_evidence is None
        else read_evidence(account_scope=scope, mode=settings.runtime_mode, effective_session=start)
    )
    if evidence is None:
        return None
    if type(evidence) is not FundingEvidence:
        raise ValueError("unverified funding evidence")
    proof = FundingEvidence.model_validate(evidence)
    deposit = proof.additional_deposit_krw
    # Freshness applies to independent verification, not to the original deposit
    # date. A previously settled transfer can be reverified before the open.
    if (
        proof.account_scope != scope
        or proof.effective_session != start
        or not timedelta(0)
        <= now - proof.verified_at
        <= timedelta(seconds=settings.exec_agent_max_account_snapshot_age_seconds)
        or deposit not in {0, 10_000_000}
        or bool(deposit) != bool(proof.deposit_digest)
        or proof.deposit_digest == proof.existing_digest
    ):
        raise ValueError("inconsistent funding evidence")
    return proof


def live_funding_evidence(settings: Settings, ledger_path: Path) -> FundingEvidence:
    """Only the fixed private file can seed a real book, never injected evidence."""
    now = datetime.now(UTC)
    try:
        policy = _policy(settings, now)
        if policy and ledger_path == Path(f"{policy[0]}.sqlite"):
            proof = _proof(settings, now, *policy)
            if proof is not None:
                return proof
    except (OSError, ValueError, TypeError, RecursionError, OverflowError):
        pass
    raise ValueError("verified funding evidence unavailable")


def read_four_funding(
    settings: Settings,
    *,
    now: datetime,
    read_evidence: Callable[..., FundingEvidence | None] | None = None,
) -> FourFunding | None:
    """Preview only. Injected readers can never create or top up a live book."""
    try:
        policy = _policy(settings, now)
        if policy is None:
            return None
        proof = _proof(settings, now, *policy, read_evidence=read_evidence)
    except (OSError, ValueError, TypeError, RecursionError, OverflowError):
        raise ValueError("funding policy or evidence unavailable") from None
    if proof is None:
        return FourFunding()
    deposit = proof.additional_deposit_krw
    # Leave an odd won unallocated, matching FourLedger.initialize.
    per_stock = proof.existing_disposable_krw // 2
    return FourFunding(
        stock_capital=proof.existing_disposable_krw,
        short_krw=per_stock,
        signal_krw=per_stock,
        plain_krw=deposit // 2,
        leveraged_krw=deposit // 2,
    )


def legacy_buy_funding_decision(
    *,
    now: datetime,
    key: str,
    item_id: str | None,
) -> AccountDrawdownDecision | None:
    """Called only for domestic KIS automated buys under the final account lock."""
    # Presence alone is a zero-budget fence. Avoid filesystem I/O inside
    # the account lock. Missing or malformed files can never lift the fence.
    if _MANIFEST not in os.environ:
        return None
    code = "legacy_buy_budget_zero"
    reason = "The four-model allocation leaves zero KRW for legacy automated purchases"
    summary = {
        "blocked": True,
        "gate_name": code,
        "reason": reason,
        "order_idempotency_key": key,
        "execution_plan_item_id": item_id,
        "sells_risk_reduction_allowed": True,
    }
    return AccountDrawdownDecision(
        allowed=False,
        gate_name=code,
        reason=reason,
        current_metric=None,
        threshold=Decimal(0),
        baseline_value=None,
        baseline_timestamp=None,
        sells_risk_reduction_allowed=True,
        summary=summary,
        payload={"blocked": True, "evaluated_at": now.isoformat(), "decision": summary},
    )
