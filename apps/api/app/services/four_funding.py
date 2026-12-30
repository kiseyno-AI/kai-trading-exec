"""Opt-in protection for the four books. Funding evidence never grants order authority.

The private policy only removes legacy domestic auto-buy capacity. Unsetting
the environment variable restores the original boundary. Never provision a
book from an aggregate balance or an asserted receipt in the policy file.
"""

import json
import os
import stat
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from app.core.config import Settings
from app.services.account_drawdown_gate import AccountDrawdownDecision
from app.services.account_drawdown_recovery import recovery_account_fingerprint
from app.services.domestic_order_router import KST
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


def _policy(settings: Settings, now: datetime) -> date | None:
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
    policy = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique)
    if not isinstance(policy, dict) or not isinstance(policy.get("effective_session"), str):
        raise TypeError("invalid funding policy")
    start = date.fromisoformat(policy["effective_session"])
    expected = {
        "schema_version": "four_funding.v1",
        "mode": "live",
        "account_scope": recovery_account_fingerprint(settings),
        "effective_session": start.isoformat(),
        "legacy_krw": 0,
    }
    if type(policy.get("legacy_krw")) is not int or policy != expected or start > now.astimezone(KST).date():
        raise ValueError("funding policy conflict")
    return start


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
    additional_deposit_krw: int = 0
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


def read_four_funding(
    settings: Settings,
    *,
    now: datetime,
    read_evidence: Callable[..., FundingEvidence | None] | None = None,
) -> FourFunding | None:
    """Only an independent, server-owned reader may attest the two sources of cash."""
    start = _policy(settings, now)
    if start is None:
        return None
    if read_evidence is None:
        return FourFunding()
    scope = recovery_account_fingerprint(settings)
    evidence = read_evidence(account_scope=scope, mode=settings.runtime_mode, effective_session=start)
    if evidence is None:
        return FourFunding()
    if type(evidence) is not FundingEvidence:
        raise ValueError("unverified funding evidence")
    proof = FundingEvidence.model_validate(evidence)
    deposit = proof.additional_deposit_krw
    if (
        proof.account_scope != scope
        or proof.effective_session != start
        or proof.verified_at.astimezone(KST).date() < start
        or proof.verified_at > now
        or deposit not in {0, 10_000_000}
        or bool(deposit) != bool(proof.deposit_digest)
        or proof.deposit_digest == proof.existing_digest
    ):
        raise ValueError("inconsistent funding evidence")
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
    settings: Settings,
    now: datetime,
    key: str,
    item_id: str | None,
) -> AccountDrawdownDecision | None:
    """Called only for domestic KIS automated buys under the final account lock."""
    try:
        if _policy(settings, now) is None:
            return None
    except (TypeError, ValueError, OSError, RecursionError, OverflowError):
        code = "four_funding_policy_unavailable"
        reason = "Configured four-model funding policy cannot be verified for this live account"
    else:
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
