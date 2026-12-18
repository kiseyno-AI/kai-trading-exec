from __future__ import annotations

import hashlib
import hmac
import json
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from pydantic import ValidationError
from sqlalchemy import and_, or_, select, update
from sqlalchemy.orm import Session, undefer

from app.api.schemas.buy_authority import (
    ACK_SCHEMA_VERSION,
    OBSERVATION_ID_PREFIX,
    CoreBuyAuthorityAckV1,
    CoreBuyAuthorityMarketEvidenceV1,
    CoreBuyAuthorityObservationV1,
    core_buy_authority_material_fingerprint,
)
from app.core.config import Settings
from app.models.runtime import (
    CoreBuyAuthorityObservation,
    CoreBuyAuthorityState,
    ExecutionPlan,
    ExecutionPlanItem,
    ExecutionPlanItemAudit,
    RuntimeControlState,
)
from app.services.execution_account_route import (
    classify_kis_account_route,
    configured_kis_account_reference,
    redact_account_references,
)
from app.services.plan_judgment_actions import (
    BUY_MUTABLE_STATUSES,
    BUY_WATCH_INTENTS,
    RISK_OFF_EXPIRABLE_STATUSES,
)
from app.services.position_identity import build_position_identity
from app.services.runtime_controls import RUNTIME_CONTROL_ID, ensure_runtime_control_state


LOGGER = logging.getLogger(__name__)
SOURCE = "core_live_market_buy_authority"
ADJUSTMENT_KEY = "core_buy_authority"
CORE_V4_BINDING_KEY = "_core_v4_contract_binding"
CORE_V4_BINDING_VERSION = "core-v4-persisted-binding-v1"
SEOUL = ZoneInfo("Asia/Seoul")


class CoreBuyAuthorityConflictError(RuntimeError):
    pass


class CoreBuyAuthorityScopeError(RuntimeError):
    pass


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _scope_identity(
    *,
    settings: Settings,
    command: CoreBuyAuthorityObservationV1,
) -> tuple[str, str]:
    scope = command.scope
    if scope.runtime_mode != settings.runtime_mode:
        raise CoreBuyAuthorityScopeError(
            "authority runtime_mode does not match the execution runtime"
        )
    if (scope.provider, scope.market, scope.currency) != ("kis", "KRX", "KRW"):
        raise CoreBuyAuthorityScopeError("authority route must be exactly KIS/KRX/KRW")
    expected_reference = configured_kis_account_reference(settings)
    if expected_reference is None or scope.account_reference != expected_reference:
        raise CoreBuyAuthorityScopeError(
            "authority account_reference does not match the configured KIS route"
        )
    identity = build_position_identity(
        settings=settings,
        provider="kis",
        exchange="KRX",
    )
    material = {
        "provider": "kis",
        "market": "KRX",
        "currency": "KRW",
        "runtime_mode": settings.runtime_mode,
        "account_scope": identity.account_scope,
    }
    encoded = json.dumps(
        material,
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest(), identity.account_scope


def _lock_global_control(*, settings: Settings, db: Session) -> RuntimeControlState:
    ensure_runtime_control_state(settings=settings, db=db)
    if db.get_bind().dialect.name == "sqlite":
        db.execute(
            update(RuntimeControlState)
            .where(RuntimeControlState.id == RUNTIME_CONTROL_ID)
            .values(hourly_risk_off_epoch=RuntimeControlState.hourly_risk_off_epoch)
        )
    state = db.scalar(
        select(RuntimeControlState)
        .where(RuntimeControlState.id == RUNTIME_CONTROL_ID)
        .with_for_update()
    )
    if state is None:
        raise RuntimeError("runtime control state disappeared during authority transition")
    return state


def _load_state(
    *,
    db: Session,
    scope_fingerprint: str,
    lock: bool,
) -> CoreBuyAuthorityState | None:
    query = (
        select(CoreBuyAuthorityState)
        .where(CoreBuyAuthorityState.scope_fingerprint == scope_fingerprint)
        .options(undefer(CoreBuyAuthorityState.context))
        .execution_options(populate_existing=True)
    )
    if lock:
        query = query.with_for_update()
    return db.scalar(query)


def _temporal_freshness_failure(
    *,
    settings: Settings,
    command: CoreBuyAuthorityObservationV1,
    now: datetime,
) -> str | None:
    if command.action != "allow":
        return None
    observed_at = command.source_observed_at
    if observed_at is None:
        return "source_observed_at_missing"
    observed_utc = _utc(observed_at)
    now_utc = _utc(now)
    if _utc(command.evaluated_at) > now_utc + timedelta(
        seconds=settings.core_buy_authority_max_future_skew_seconds
    ):
        return "evaluated_at_in_future"
    if any(
        evidence.observed_at is not None
        and _utc(evidence.observed_at)
        > now_utc
        + timedelta(
            seconds=settings.core_buy_authority_max_future_skew_seconds
        )
        for evidence in command.market_evidence
    ):
        return "market_evidence_observed_at_in_future"
    if observed_utc > now_utc + timedelta(
        seconds=settings.core_buy_authority_max_future_skew_seconds
    ):
        return "source_observed_at_in_future"
    if observed_utc < now_utc - timedelta(
        seconds=settings.core_buy_authority_max_observation_age_seconds
    ):
        return "source_observation_stale"
    if command.market_date != now_utc.astimezone(SEOUL).date():
        return "market_date_not_current"
    return None


def _trusted_block_source_observed_at(
    *,
    settings: Settings,
    command: CoreBuyAuthorityObservationV1,
    now: datetime,
) -> datetime | None:
    """Return the newest trustworthy market observation that caused a block."""
    if command.action != "block_new_buy":
        return None
    candidates = [
        _utc(evidence.observed_at)
        for evidence in command.market_evidence
        if evidence.action == "block_new_buy"
        and _trusted_market_evidence(settings=settings, evidence=evidence, now=now)
    ]
    return max(candidates) if candidates else None


def _freshness_failure(
    *,
    settings: Settings,
    db: Session,
    command: CoreBuyAuthorityObservationV1,
    state: CoreBuyAuthorityState | None,
    now: datetime,
) -> str | None:
    if command.action != "allow":
        return None
    temporal_failure = _temporal_freshness_failure(
        settings=settings,
        command=command,
        now=now,
    )
    if temporal_failure is not None:
        return temporal_failure
    if state is None:
        return None
    watermarks, blocking_watermarks = _market_watermarks(
        settings=settings, db=db, state=state, now=now,
    )
    current = {e.market: _utc(e.observed_at) for e in command.market_evidence
               if e.observed_at is not None}
    if any(current[market] < value for market, value in watermarks.items()):
        return "source_observation_regressed"
    if state.fence_active:
        prior_evidence, prior_evaluated_at = _state_market_evidence(settings=settings, db=db, state=state)
        context = state.context if isinstance(state.context, dict) else {}
        previous_hashes = context.get("market_breadth_fingerprints") or {
            e.market: e.breadth_fingerprint for e in prior_evidence
        }
        blocking_hashes = context.get("blocking_market_breadth_fingerprints") or {
            e.market: e.breadth_fingerprint for e in prior_evidence if e.action == "block_new_buy"
        }
        trusted_evaluated_at = _parse_trusted_evaluated_at(
            settings=settings, value=context.get("trusted_evaluated_at") or prior_evaluated_at, now=now,
        )
        current_evaluated_at = _parse_trusted_evaluated_at(
            settings=settings, value=command.evaluated_at, now=now,
        )
        later_evaluation = bool(current_evaluated_at is not None and (
            trusted_evaluated_at is None or current_evaluated_at > trusted_evaluated_at
        ))
        current_hashes = {e.market: e.breadth_fingerprint for e in command.market_evidence}
        changed_hashes = {
            e.market for e in command.market_evidence
            if later_evaluation and e.breadth_fingerprint is not None
            and e.breadth_fingerprint != previous_hashes.get(e.market)
        }
        if any(
            current[market] < value or (
                current[market] == value and not (
                    later_evaluation
                    and current_hashes[market] is not None
                    and current_hashes[market] != blocking_hashes.get(market)
                )
            ) for market, value in blocking_watermarks.items()
        ):
            return "source_observation_precedes_latest_block"
        if watermarks and not any(
            market not in watermarks or value > watermarks[market] or market in changed_hashes
            for market, value in current.items()
        ):
            return "source_observation_precedes_latest_block"
    return None


def _state_market_evidence(
    *, settings: Settings, db: Session, state: CoreBuyAuthorityState,
) -> tuple[list[CoreBuyAuthorityMarketEvidenceV1], datetime | None]:
    context = state.context if isinstance(state.context, dict) else {}
    if (
        context.get("observation_id") == state.last_observation_id
        and context.get("material_fingerprint") == state.last_material_fingerprint
        and context.get("action") == state.last_action
        and context.get("market_date") == state.market_date.isoformat()
    ):
        try:
            evidence = [CoreBuyAuthorityMarketEvidenceV1.model_validate(e)
                        for e in context.get("market_evidence", [])]
            if [e.market for e in evidence] == ["KOSPI", "KOSDAQ"]:
                evaluated_at = datetime.fromisoformat(str(context.get("evaluated_at")))
                return evidence, evaluated_at if evaluated_at.tzinfo is not None else None
        except (ValidationError, TypeError, ValueError):
            pass
    # Older states lack per-market evidence. The immutable ledger is keyed by
    # the accepted observation, never by a caller-supplied item marker.
    row = db.get(CoreBuyAuthorityObservation, state.last_observation_id)
    if (
        row is None or row.scope_fingerprint != state.scope_fingerprint
        or row.material_fingerprint != state.last_material_fingerprint
        or row.action != state.last_action or not isinstance(row.payload, dict)
    ):
        return [], None
    payload = dict(row.payload)
    scope = payload.get("scope")
    if not isinstance(scope, dict):
        return [], None
    # Account references are redacted in the ledger; the exact configured scope
    # was proven before persistence and is checked again below.
    payload["scope"] = {**scope, "account_reference": configured_kis_account_reference(settings)}
    try:
        command = CoreBuyAuthorityObservationV1.model_validate(payload)
        scope_identity = _scope_identity(settings=settings, command=command)
    except (ValidationError, CoreBuyAuthorityScopeError):
        return [], None
    if (
        command.observation_id != state.last_observation_id
        or command.material_fingerprint != state.last_material_fingerprint
        or command.action != state.last_action or command.market_date != state.market_date
        or scope_identity != (state.scope_fingerprint, state.account_scope)
    ):
        return [], None
    return list(command.market_evidence), command.evaluated_at


def _market_watermarks(
    *, settings: Settings, db: Session, state: CoreBuyAuthorityState, now: datetime,
) -> tuple[dict[str, datetime], dict[str, datetime]]:
    context = state.context if isinstance(state.context, dict) else {}
    result: list[dict[str, datetime]] = []
    for key in ("market_source_watermarks", "blocking_market_source_watermarks"):
        values = context.get(key)
        parsed: dict[str, datetime] = {}
        if isinstance(values, dict):
            for market in ("KOSPI", "KOSDAQ"):
                try:
                    value = datetime.fromisoformat(str(values[market]))
                    if value.tzinfo is not None:
                        parsed[market] = _utc(value)
                except (KeyError, TypeError, ValueError):
                    pass
        result.append(parsed)
    watermarks, blocking = result
    if not watermarks:
        evidence_rows, _ = _state_market_evidence(settings=settings, db=db, state=state)
        for evidence in evidence_rows:
            if _trusted_market_evidence(settings=settings, evidence=evidence, now=now):
                value = _utc(evidence.observed_at)  # type: ignore[arg-type]
                watermarks[evidence.market] = value
                if state.fence_active and evidence.action == "block_new_buy":
                    blocking[evidence.market] = value
    return watermarks, blocking


def _parse_trusted_evaluated_at(*, settings: Settings, value: object, now: datetime) -> datetime | None:
    try:
        evaluated_at = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    if (
        evaluated_at.tzinfo is None
        or _utc(evaluated_at) > _utc(now) + timedelta(seconds=settings.core_buy_authority_max_future_skew_seconds)
        or evaluated_at.astimezone(SEOUL).date() != _utc(now).astimezone(SEOUL).date()
    ):
        return None
    return _utc(evaluated_at)


def _trusted_market_evidence(
    *, settings: Settings, evidence: CoreBuyAuthorityMarketEvidenceV1, now: datetime,
) -> bool:
    return bool(
        evidence.status == "available" and evidence.authoritative
        and evidence.observed_at is not None
        and _utc(now) - timedelta(seconds=settings.core_buy_authority_max_observation_age_seconds)
        <= _utc(evidence.observed_at)
        <= _utc(now) + timedelta(seconds=settings.core_buy_authority_max_future_skew_seconds)
        and evidence.observed_at.astimezone(SEOUL).date() == _utc(now).astimezone(SEOUL).date()
    )


def _new_state(
    *,
    settings: Settings,
    command: CoreBuyAuthorityObservationV1,
    scope_fingerprint: str,
    account_scope: str,
    now: datetime,
) -> CoreBuyAuthorityState:
    return CoreBuyAuthorityState(
        scope_fingerprint=scope_fingerprint,
        provider="kis",
        market="KRX",
        currency="KRW",
        runtime_mode=settings.runtime_mode,
        account_scope=account_scope,
        fence_active=True,
        epoch=0,
        delivery_status="pending",
        projection_pending=True,
        healthy_observation_count=0,
        last_observation_id=command.observation_id,
        last_material_fingerprint=command.material_fingerprint,
        last_action=command.action,
        market_date=command.market_date,
        source_observed_at=None,
        last_block_source_observed_at=None,
        last_received_at=now,
        context={},
    )


def _market_blocks(
    *, settings: Settings, command: CoreBuyAuthorityObservationV1, now: datetime,
    watermarks: dict[str, datetime], blocking_watermarks: dict[str, datetime],
    breadth_hashes: dict[str, str], blocking_hashes: dict[str, str],
    trusted_evaluated_at: datetime | None, previously_allowed: set[str],
) -> dict[str, str]:
    """Evaluate each leg against its own last known sample, including after an outage."""
    evaluated = _parse_trusted_evaluated_at(settings=settings, value=command.evaluated_at, now=now)
    reasons: dict[str, str] = {}
    for leg in command.market_evidence:
        market = leg.market
        observed = _utc(leg.observed_at) if leg.observed_at else None
        previous = watermarks.get(market)
        if leg.action != "allow":
            reasons[market] = leg.reason_code
        elif evaluated is None or not observed or not _trusted_market_evidence(
            settings=settings, evidence=leg, now=now,
        ):
            reasons[market] = "source_observation_stale"
        elif not leg.breadth_fingerprint:
            reasons[market] = "market_breadth_fingerprint_missing"
        elif previous and observed < previous:
            reasons[market] = "source_observation_regressed"
        elif previous == observed and market not in previously_allowed:
            last_hash = (blocking_hashes if blocking_watermarks.get(market) == observed
                         else breadth_hashes).get(market)
            if not last_hash or leg.breadth_fingerprint == last_hash or (
                trusted_evaluated_at is not None and evaluated <= trusted_evaluated_at
            ):
                reasons[market] = "source_observation_precedes_latest_block"
    return reasons


def _valid_projection(context: dict) -> bool:
    blocks = context.get("market_blocks")
    recovering = context.get("recovering_markets")
    return (
        isinstance(blocks, dict) and isinstance(recovering, list)
        and all(m in ("KOSPI", "KOSDAQ") and isinstance(reason, str) and reason
                for m, reason in blocks.items())
        and all(m in ("KOSPI", "KOSDAQ") and m not in blocks for m in recovering)
    )


def _listing(item: ExecutionPlanItem) -> str | None:
    from app.services.live_market_context import market_regime_target_market

    return market_regime_target_market(item.risk_context)


def _listing_block(market: str | None, blocks: dict[str, str]) -> str | None:
    if market is None:
        return "market_identity_unavailable"
    return blocks.get(market)


def _ack(
    *,
    settings: Settings,
    now: datetime,
    status: str,
    command: CoreBuyAuthorityObservationV1,
    state: CoreBuyAuthorityState,
    changed_item_count: int,
) -> CoreBuyAuthorityAckV1:
    allowed = []
    context = state.context or {}
    if (
        status != "rejected_stale" and command.market_policy and state.last_observation_id == command.observation_id
        and state.delivery_status == "accepted" and not state.projection_pending
        and context.get("market_policy") == command.market_policy
        and _valid_projection(context)
    ):
        allowed = [
            leg.market for leg in command.market_evidence
            if leg.market not in context["market_blocks"] and leg.action == "allow"
            and leg.breadth_fingerprint
            and _trusted_market_evidence(settings=settings, evidence=leg, now=now)
        ]
    return CoreBuyAuthorityAckV1.model_validate(
        {
            **({"allowed_markets": allowed} if command.market_policy else {}),
            "schema_version": ACK_SCHEMA_VERSION,
            "status": status,
            "observation_id": command.observation_id,
            "material_fingerprint": command.material_fingerprint,
            "scope_fingerprint": state.scope_fingerprint,
            "fence_active": state.fence_active or status == "rejected_stale"
            or bool(command.market_policy and len(allowed) < 2),
            "projection_pending": state.projection_pending,
            "healthy_observation_count": state.healthy_observation_count,
            "changed_item_count": changed_item_count,
            "accepted_source_observed_at": (
                _utc(state.source_observed_at)
                if state.source_observed_at is not None
                else None
            ),
        }
    )


def _validate_material(command: CoreBuyAuthorityObservationV1) -> None:
    payload = command.model_dump(mode="python")
    expected = core_buy_authority_material_fingerprint(payload)
    if (
        not hmac.compare_digest(expected, command.material_fingerprint)
        or command.observation_id != f"{OBSERVATION_ID_PREFIX}{expected}"
    ):
        raise CoreBuyAuthorityConflictError(
            "authority observation identity conflicts with its canonical material"
        )


def apply_core_buy_authority_observation(
    *,
    settings: Settings,
    db: Session,
    command: CoreBuyAuthorityObservationV1,
    now: datetime | None = None,
    on_recovered: Callable[[], None] | None = None,
) -> CoreBuyAuthorityAckV1:
    received_at = _utc(now or datetime.now(UTC))
    scope_fingerprint, account_scope = _scope_identity(
        settings=settings,
        command=command,
    )
    _lock_global_control(settings=settings, db=db)
    state = _load_state(
        db=db,
        scope_fingerprint=scope_fingerprint,
        lock=True,
    )
    # A rolling downgrade must not re-enable the old two-market allow path.
    if (state is not None and (state.context or {}).get("market_policy")
            and not command.market_policy and command.action == "allow"):
        _validate_material(command)
        return _ack(settings=settings, now=received_at, status="rejected_stale",
                    command=command, state=state, changed_item_count=0)
    existing = db.get(CoreBuyAuthorityObservation, command.observation_id)
    if existing is not None:
        if (
            existing.scope_fingerprint == scope_fingerprint
            and hmac.compare_digest(
                existing.material_fingerprint,
                command.material_fingerprint,
            )
        ):
            if state is None:
                raise RuntimeError("authority observation exists without its scope state")
            # Replayed split ACKs recheck each leg. A stale peer cannot revoke
            # the other market or replace a newer durable observation.
            temporal_failure = None if command.market_policy else _temporal_freshness_failure(
                settings=settings,
                command=command,
                now=received_at,
            )
            if temporal_failure is not None:
                state.fence_active = True
                state.epoch += 1
                state.delivery_status = "rejected_stale"
                state.projection_pending = True
                state.healthy_observation_count = 0
                state.last_healthy_source_observed_at = None
                state.last_blocked_at = received_at
                state.last_received_at = received_at
                state.context = {
                    **(state.context if isinstance(state.context, dict) else {}),
                    "status": "blocked",
                    "observation_id": command.observation_id,
                    "material_fingerprint": command.material_fingerprint,
                    "reason_codes": list(command.reason_codes),
                    "freshness_failure": temporal_failure,
                    "received_at": received_at.isoformat(),
                }
                db.commit()
                changed = _project_scope(
                    settings=settings,
                    db=db,
                    state_scope_fingerprint=scope_fingerprint,
                    mode="block",
                    command=command,
                    now=received_at,
                )
                state = _load_state(
                    db=db,
                    scope_fingerprint=scope_fingerprint,
                    lock=False,
                )
                if state is None:
                    raise RuntimeError(
                        "authority scope state disappeared after stale duplicate"
                    )
                return _ack(
                    settings=settings, now=now or datetime.now(UTC),
                    status="rejected_stale",
                    command=command,
                    state=state,
                    changed_item_count=changed,
                )
            context = state.context or {}
            if (
                command.market_policy and state.last_observation_id == command.observation_id
                and state.delivery_status == "accepted"
                and (not _valid_projection(context) or any(
                    leg.market not in context["market_blocks"]
                    and not _trusted_market_evidence(settings=settings, evidence=leg, now=received_at)
                    for leg in command.market_evidence
                ))
            ):
                state.projection_pending = True
                state.fence_active = True
                db.commit()
            if state.projection_pending:
                context = state.context if isinstance(state.context, dict) else {}
                context_status = str(context.get("status") or "")
                projection_mode = (
                    "markets"
                    if command.market_policy and state.delivery_status == "accepted"
                    else "recover"
                    if context_status == "recovery_ready"
                    else "observe"
                    if context_status == "observing"
                    else "block"
                )
                changed = _project_scope(
                    settings=settings,
                    db=db,
                    state_scope_fingerprint=scope_fingerprint,
                    mode=projection_mode,
                    on_recovered=on_recovered,
                    command=command,
                    now=now or datetime.now(UTC),
                )
                state = _load_state(
                    db=db,
                    scope_fingerprint=scope_fingerprint,
                    lock=False,
                )
                if state is None:
                    raise RuntimeError(
                        "authority scope state disappeared after projection retry"
                    )
                return _ack(
                    settings=settings, now=now or datetime.now(UTC),
                    status=(
                        "rejected_stale"
                        if state.delivery_status == "rejected_stale"
                        else "duplicate"
                    ),
                    command=command,
                    state=state,
                    changed_item_count=changed,
                )
            return _ack(
                settings=settings, now=received_at,
                status="duplicate",
                command=command,
                state=state,
                changed_item_count=0,
            )
        if state is None:
            state = _new_state(
                settings=settings,
                command=command,
                scope_fingerprint=scope_fingerprint,
                account_scope=account_scope,
                now=received_at,
            )
            db.add(state)
        state.fence_active = True
        state.epoch += 1
        state.delivery_status = "conflict"
        state.projection_pending = True
        state.healthy_observation_count = 0
        state.last_received_at = received_at
        state.context = {
            **(state.context if isinstance(state.context, dict) else {}),
            "status": "conflict",
            "conflicting_observation_id": command.observation_id,
            "received_at": received_at.isoformat(),
        }
        db.commit()
        _project_scope(
            settings=settings,
            db=db,
            state_scope_fingerprint=scope_fingerprint,
            mode="block",
            command=command,
            now=received_at,
        )
        raise CoreBuyAuthorityConflictError(
            "observation_id was previously bound to different authority material"
        )

    try:
        _validate_material(command)
    except CoreBuyAuthorityConflictError:
        if state is None:
            state = _new_state(
                settings=settings,
                command=command,
                scope_fingerprint=scope_fingerprint,
                account_scope=account_scope,
                now=received_at,
            )
            db.add(state)
        state.fence_active = True
        state.epoch += 1
        state.delivery_status = "conflict"
        state.projection_pending = True
        state.healthy_observation_count = 0
        state.last_received_at = received_at
        state.context = {
            **(state.context if isinstance(state.context, dict) else {}),
            "status": "conflict",
            "conflicting_observation_id": command.observation_id,
            "received_at": received_at.isoformat(),
        }
        db.commit()
        _project_scope(
            settings=settings,
            db=db,
            state_scope_fingerprint=scope_fingerprint,
            mode="block",
            command=command,
            now=received_at,
        )
        raise

    state_was_new = state is None
    if state is None:
        state = _new_state(
            settings=settings,
            command=command,
            scope_fingerprint=scope_fingerprint,
            account_scope=account_scope,
            now=received_at,
        )
        db.add(state)
        db.flush()

    freshness_failure = None if command.market_policy else _freshness_failure(
        settings=settings,
        db=db,
        command=command,
        state=state,
        now=received_at,
    )
    prior_active = bool(state.fence_active and not state_was_new)
    watermarks, blocking_watermarks = _market_watermarks(
        settings=settings, db=db, state=state, now=received_at,
    )
    prior_evidence, prior_evaluated_at = _state_market_evidence(settings=settings, db=db, state=state)
    prior_context = state.context if isinstance(state.context, dict) else {}
    # Market time and breadth change every tick. They advance replay protection,
    # but do not change an already projected block for the same session.
    repeat_block = (
        prior_active and not state.projection_pending and state.delivery_status == "accepted"
        and freshness_failure is None
        and state.last_action == command.action == "block_new_buy"
        and state.market_date == command.market_date == received_at.astimezone(SEOUL).date()
        and prior_context.get("status") == "blocked"
        and prior_context.get("reason_codes") == list(command.reason_codes)
        and [(e.market, e.action, e.reason_code) for e in prior_evidence]
        == [(e.market, e.action, e.reason_code) for e in command.market_evidence]
    )
    breadth_hashes = dict(prior_context.get("market_breadth_fingerprints") or {
        e.market: e.breadth_fingerprint for e in prior_evidence if e.breadth_fingerprint is not None
    })
    blocking_hashes = dict(prior_context.get("blocking_market_breadth_fingerprints") or {
        e.market: e.breadth_fingerprint for e in prior_evidence
        if e.action == "block_new_buy" and e.breadth_fingerprint is not None
    })
    trusted_evaluated_at = _parse_trusted_evaluated_at(
        settings=settings, value=prior_context.get("trusted_evaluated_at") or prior_evaluated_at, now=received_at,
    )
    trusted_block_source = _trusted_block_source_observed_at(
        settings=settings,
        command=command,
        now=received_at,
    )
    market_context = {}
    blocks = {}
    if command.market_policy:
        # A leg without a provider time (e.g. an outage) still has a durable
        # decision time. Do not let a delayed packet supersede that decision.
        if trusted_evaluated_at and _utc(command.evaluated_at) < trusted_evaluated_at:
            return _ack(settings=settings, now=received_at, status="rejected_stale",
                        command=command, state=state, changed_item_count=0)
        previously_allowed: set[str] = set()
        if not state_was_new and state.delivery_status == "accepted":
            if prior_context.get("market_policy") and _valid_projection(prior_context):
                previously_allowed = set[str](command.required_markets).difference(prior_context["market_blocks"])
            elif not prior_context.get("market_policy") and not state.fence_active:
                previously_allowed = set[str](command.required_markets)
        blocks = _market_blocks(
            settings=settings, command=command, now=received_at,
            watermarks=watermarks, blocking_watermarks=blocking_watermarks,
            breadth_hashes=breadth_hashes, blocking_hashes=blocking_hashes,
            trusted_evaluated_at=trusted_evaluated_at, previously_allowed=previously_allowed,
        )
        # Carry interrupted projections forward without requiring another
        # provider tick for proof already accepted in phase one.
        if state.projection_pending and _valid_projection(prior_context):
            previously_allowed.difference_update(prior_context.get("recovering_markets", []))
        recovering = [
            m for m in command.required_markets
            if not state_was_new and m not in blocks and m not in previously_allowed
        ]
        market_context = {
            "market_policy": command.market_policy,
            "market_blocks": blocks,
            "recovering_markets": recovering,
        }
    elif prior_context.get("market_policy"):
        # A legacy block still stops both markets, including across restarts.
        market_context = {"market_policy": prior_context["market_policy"],
                          "market_blocks": {m: "legacy_market_block" for m in command.required_markets},
                          "recovering_markets": []}
    state.last_observation_id = command.observation_id
    state.last_material_fingerprint = command.material_fingerprint
    state.last_action = command.action
    state.market_date = command.market_date
    state.last_received_at = received_at
    state.delivery_status = "accepted" if freshness_failure is None else "rejected_stale"
    # Only probe for late intake here. Persist the new replay watermark before
    # taking any child lock, even if that lock later times out.
    if command.market_policy:
        projection_mode = "markets"
        state.projection_pending = bool(recovering or _projection_items(
            db=db, settings=settings, now=received_at, mode="markets", lock=False, blocks=blocks,
        ))
        state.fence_active = bool(blocks or state.projection_pending)
        state.healthy_observation_count = int(not blocks)
        state.source_observed_at = None if blocks else command.source_observed_at
        state.last_healthy_source_observed_at = state.source_observed_at
        if blocks:
            if blocks != prior_context.get("market_blocks"):
                state.epoch += 1
            state.last_blocked_at = received_at
            if trusted_block_source and (
                state.last_block_source_observed_at is None
                or trusted_block_source > _utc(state.last_block_source_observed_at)
            ):
                state.last_block_source_observed_at = trusted_block_source
    else:
        state.projection_pending = not repeat_block or bool(_projection_items(
            db=db, settings=settings, now=received_at, mode="late", lock=False,
        ))

        if command.action != "allow" or freshness_failure is not None:
            state.fence_active = True
            if not repeat_block:
                state.epoch += 1
            state.healthy_observation_count = 0
            state.last_healthy_source_observed_at = None
            state.last_blocked_at = received_at
            if trusted_block_source is not None and (
                state.last_block_source_observed_at is None
                or trusted_block_source > _utc(state.last_block_source_observed_at)
            ):
                state.last_block_source_observed_at = trusted_block_source
            # Blocking is always fail-closed, including malformed/future source
            # time.  It must never advance the trusted healthy watermark used to
            # decide whether later recovery evidence regressed.
            projection_mode = "block"
        elif not prior_active:
            state.fence_active = False
            state.healthy_observation_count = 1
            state.source_observed_at = command.source_observed_at
            state.last_healthy_source_observed_at = command.source_observed_at
            state.projection_pending = False
            projection_mode = "none"
        else:
            # Freshness already requires evidence newer than the durable block.
            state.healthy_observation_count = 1
            state.source_observed_at = command.source_observed_at
            state.last_healthy_source_observed_at = command.source_observed_at
            state.fence_active = True
            projection_mode = "recover"

    if freshness_failure is None:
        for evidence in command.market_evidence:
            if _trusted_market_evidence(settings=settings, evidence=evidence, now=received_at):
                value = _utc(evidence.observed_at)  # type: ignore[arg-type]
                if value >= watermarks.get(evidence.market, value):
                    breadth_hashes[evidence.market] = evidence.breadth_fingerprint
                watermarks[evidence.market] = max(watermarks.get(evidence.market, value), value)
                if evidence.action == "block_new_buy":
                    if value >= blocking_watermarks.get(evidence.market, value):
                        blocking_hashes[evidence.market] = evidence.breadth_fingerprint
                    blocking_watermarks[evidence.market] = max(
                        blocking_watermarks.get(evidence.market, value), value,
                    )
        if command.market_policy:
            for market in command.required_markets:
                if market not in blocks:
                    blocking_watermarks.pop(market, None)
                    blocking_hashes.pop(market, None)
        elif command.action == "allow":
            blocking_watermarks = {}
            blocking_hashes = {}
        current_evaluated_at = _parse_trusted_evaluated_at(
            settings=settings, value=command.evaluated_at, now=received_at,
        )
        if current_evaluated_at is not None:
            trusted_evaluated_at = max(trusted_evaluated_at or current_evaluated_at, current_evaluated_at)
    state.context = {
        **market_context,
        "status": (
            ("blocked" if blocks else "healthy") if command.market_policy else
            "blocked"
            if projection_mode == "block"
            else "healthy"
            if projection_mode == "none"
            else "recovery_ready"
            if projection_mode == "recover"
            else "observing"
        ),
        "observation_id": command.observation_id,
        "material_fingerprint": command.material_fingerprint,
        "action": command.action,
        "market_date": command.market_date.isoformat(),
        "evaluated_at": command.evaluated_at.isoformat(),
        "market_evidence": [e.model_dump(mode="json") for e in command.market_evidence],
        "market_source_watermarks": {k: v.isoformat() for k, v in watermarks.items()},
        "blocking_market_source_watermarks": {k: v.isoformat() for k, v in blocking_watermarks.items()},
        "market_breadth_fingerprints": breadth_hashes,
        "blocking_market_breadth_fingerprints": blocking_hashes,
        "trusted_evaluated_at": trusted_evaluated_at.isoformat() if trusted_evaluated_at is not None else None,
        "reason_codes": list(command.reason_codes),
        "freshness_failure": freshness_failure,
        "received_at": received_at.isoformat(),
        "late_items_only": repeat_block,
        "required_healthy_observations": 1,
        "cooldown_seconds": 0,
        "min_observation_interval_seconds": 0,
        "recovery_policy": "fresh_advancing_core_allow",
    }
    ledger = CoreBuyAuthorityObservation(
        observation_id=command.observation_id,
        scope_fingerprint=scope_fingerprint,
        material_fingerprint=command.material_fingerprint,
        action=command.action,
        status=state.delivery_status,
        source_observed_at=command.source_observed_at,
        received_at=received_at,
        payload=redact_account_references(command.model_dump(mode="json")),
    )
    db.add(ledger)
    needs_projection = state.projection_pending
    db.commit()

    if command.market_policy and freshness_failure is None:
        from app.services.live_market_context import mark_market_correction

        for leg in command.market_evidence:
            if leg.action == "allow" and leg.market not in blocks and leg.observed_at and leg.breadth_fingerprint:
                mark_market_correction(
                    settings=settings, now=received_at, market=leg.market,
                    observed_at=leg.observed_at, fingerprint=leg.breadth_fingerprint,
                )

    changed = 0
    if needs_projection:
        changed = _project_scope(
            settings=settings,
            db=db,
            state_scope_fingerprint=scope_fingerprint,
            mode=projection_mode,
            on_recovered=on_recovered,
            command=command,
            now=now or datetime.now(UTC),
        )
    state = _load_state(
        db=db,
        scope_fingerprint=scope_fingerprint,
        lock=False,
    )
    if state is None:
        raise RuntimeError("authority scope state disappeared after projection")
    status = "rejected_stale" if freshness_failure is not None else "applied"
    response = _ack(
        settings=settings, now=now or datetime.now(UTC),
        status=status,
        command=command,
        state=state,
        changed_item_count=changed,
    )
    ledger = db.get(CoreBuyAuthorityObservation, command.observation_id)
    if ledger is not None:
        ledger.ack_payload = response.model_dump(mode="json")
        db.commit()
    return response


def _project_scope(
    *,
    settings: Settings,
    db: Session,
    state_scope_fingerprint: str,
    mode: str,
    command: CoreBuyAuthorityObservationV1,
    now: datetime,
    on_recovered: Callable[[], None] | None = None,
) -> int:
    _lock_global_control(settings=settings, db=db)
    state = _load_state(
        db=db,
        scope_fingerprint=state_scope_fingerprint,
        lock=True,
    )
    if state is None:
        raise RuntimeError("authority scope state disappeared during projection")
    if (
        state.projection_pending is not True
        or state.last_observation_id != command.observation_id
        or not hmac.compare_digest(
            str(state.last_material_fingerprint or ""),
            command.material_fingerprint,
        )
        or state.last_action != command.action
    ):
        # Another observation won after this request committed phase one.  The
        # newer state owns projection; a delayed request must not mutate its
        # plan items or clear its pending bit.
        return 0
    context = state.context if isinstance(state.context, dict) else {}
    if mode == "markets":
        # A retried phase two may run long after acceptance. Never resume
        # expired markets or wake their monitoring loops using old proof.
        if not _valid_projection(context):
            blocks = {market: "market_projection_incomplete" for market in command.required_markets}
            recovering = []
        else:
            blocks = dict(context["market_blocks"])
            for leg in command.market_evidence:
                if not _trusted_market_evidence(settings=settings, evidence=leg, now=now):
                    blocks.setdefault(leg.market, "source_observation_stale")
            recovering = [m for m in context["recovering_markets"] if m not in blocks]
        if blocks != context.get("market_blocks") or recovering != context.get("recovering_markets"):
            context = {
                **context, "status": "blocked", "market_policy": command.market_policy,
                "market_blocks": blocks, "recovering_markets": recovering,
            }
            state.context = context
            state.epoch += 1
            state.healthy_observation_count = 0
            state.last_healthy_source_observed_at = state.source_observed_at = None
            state.last_blocked_at = now
    late_only = mode == "block" and state.delivery_status == "accepted" and context.get("late_items_only")
    matching = _projection_items(
        db=db, settings=settings, now=now, mode="late" if late_only else mode,
        blocks=context.get("market_blocks") if mode == "markets" else None,
    )
    changed = 0
    if mode == "markets":
        blocks = context["market_blocks"]
        for item in matching:
            market = _listing(item)
            reason = _listing_block(market, blocks)
            # The audit describes the individual decision. Keep the original
            # envelope identity and ledger payload intact for replay checks.
            scoped = command.model_copy(update={
                "action": "block_new_buy" if reason else "allow",
                "reason_codes": [reason or next(e.reason_code for e in command.market_evidence if e.market == market)],
            })
            if reason:
                updated = _project_block(item=item, command=scoped, now=now)
            else:
                updated = _restore_blocked_item(item=item, state=state, now=now)
            if updated:
                changed += 1
                _audit(db=db, item=item, command=scoped, now=now,
                       event_type="core_buy_authority_blocked" if reason else "core_buy_authority_recovered")
        state.fence_active = bool(blocks)
    elif mode == "block":
        for item in matching:
            if _project_block(item=item, command=command, now=now):
                changed += 1
                _audit(
                    db=db,
                    item=item,
                    event_type="core_buy_authority_blocked",
                    command=command,
                    now=now,
                )
        state.fence_active = True
    elif mode == "observe":
        for item in matching:
            _record_recovery_progress(item=item, state=state, now=now)
    elif mode == "recover":
        for item in matching:
            restored = _restore_blocked_item(item=item, state=state, now=now)
            if restored:
                changed += 1
                _audit(
                    db=db,
                    item=item,
                    event_type="core_buy_authority_recovered",
                    command=command,
                    now=now,
                )
        state.fence_active = False
        state.context = {
            **(state.context if isinstance(state.context, dict) else {}),
            "status": "recovered",
            "recovered_at": now.isoformat(),
        }
    state.projection_pending = False
    db.commit()
    if on_recovered is not None and (
        mode == "recover" or (mode == "markets" and context.get("recovering_markets"))
    ):
        try:
            on_recovered()
        except Exception as exc:  # noqa: BLE001 - notification cannot undo committed recovery
            LOGGER.warning("core_buy_recovery_notification_failed", extra={"error_type": type(exc).__name__})
    return changed


def _projection_items(
    *, db: Session, settings: Settings, now: datetime, mode: str, lock: bool = True,
    blocks: dict[str, str] | None = None,
) -> list[ExecutionPlanItem]:
    # Resolve the session before touching large historical JSON payloads.
    plan_ids = db.scalars(select(ExecutionPlan.id).where(
        ExecutionPlan.mode == settings.runtime_mode,
        ExecutionPlan.market_date == _utc(now).astimezone(SEOUL).date(),
    )).all()
    if not plan_ids:
        return []
    projection = ExecutionPlanItem.risk_context[ADJUSTMENT_KEY]
    marker = projection["source"].as_string() == SOURCE
    blocked = and_(
        marker,
        projection["schema_version"].as_string() == "core_buy_authority_projection_v1",
        projection["action"].as_string() == "block_new_buy",
    )
    active = ExecutionPlanItem.status.in_(RISK_OFF_EXPIRABLE_STATUSES)
    if mode == "late":
        candidate = and_(active, blocked.is_not(True))
    elif mode in {"block", "markets"}:
        candidate = or_(active, marker)
    elif mode == "observe":
        candidate = marker
    else:
        candidate = blocked
    # The scope lock serializes decisions. Only lock matching child rows, in
    # order, and refresh any session-cached JSON after waiting for a writer.
    query = (
        select(ExecutionPlanItem)
        .options(undefer(ExecutionPlanItem.risk_context))
        .where(
            ExecutionPlanItem.execution_plan_id.in_(plan_ids),
            ExecutionPlanItem.provider == "kis",
            ExecutionPlanItem.side == "buy",
            ExecutionPlanItem.intent.in_(BUY_WATCH_INTENTS),
            candidate,
        )
        .order_by(ExecutionPlanItem.id)
    )
    query = query.execution_options(populate_existing=True)
    def needs_projection(item: ExecutionPlanItem) -> bool:
        if not _item_matches_scope(settings=settings, item=item):
            return False
        if blocks is None:
            return True
        reason = _listing_block(_listing(item), blocks)
        prior = (item.risk_context or {}).get(ADJUSTMENT_KEY)
        marked = (isinstance(prior, dict) and prior.get("source") == SOURCE
                  and prior.get("schema_version") == "core_buy_authority_projection_v1"
                  and prior.get("action") == "block_new_buy")
        if reason:
            return not marked or not isinstance(prior, dict) or prior.get("reason_codes") != [reason]
        return marked and item.status != "watch_expired"

    matching = [item for item in db.scalars(query) if needs_projection(item)]
    if not lock or not matching:
        return matching
    locked = query.where(
        ExecutionPlanItem.id.in_([item.id for item in matching]),
    ).with_for_update(of=ExecutionPlanItem)
    return [item for item in db.scalars(locked) if needs_projection(item)]


def _item_matches_scope(*, settings: Settings, item: ExecutionPlanItem) -> bool:
    risk = item.risk_context if isinstance(item.risk_context, dict) else {}
    binding = risk.get(CORE_V4_BINDING_KEY)
    exchange = str(risk.get("exchange") or item.venue or "").strip().upper()
    currency = str(risk.get("currency") or "").strip().upper()
    if (
        not isinstance(binding, dict)
        or binding.get("version") != CORE_V4_BINDING_VERSION
        or str(item.provider or "").strip().lower() != "kis"
        or str(item.asset_class or "").strip().lower() not in {"stock", "kr_equity"}
        or exchange != "KRX"
        or currency != "KRW"
    ):
        return False
    return (
        classify_kis_account_route(
            settings=settings,
            provider=item.provider,
            risk_context=risk,
            quantity_policy=item.quantity_policy,
        )
        == "active"
    )


def is_core_managed_live_krx_buy(
    *, settings: Settings, plan_item: ExecutionPlanItem | None,
) -> bool:
    if (
        settings.runtime_mode != "live" or plan_item is None
        or getattr(plan_item, "side", None) != "buy"
        or not _item_matches_scope(settings=settings, item=plan_item)
    ):
        return False
    plan = getattr(plan_item, "plan", None)
    if plan is None or plan.mode != "live":
        return False
    from app.services.core_handoff_v4 import persisted_core_plan_contract_ack

    proof = persisted_core_plan_contract_ack(plan)
    return bool(proof is not None and any(
        ack.get("execution_plan_item_id") == plan_item.id
        for ack in proof["item_acks"]
    ))


def _project_block(
    *,
    item: ExecutionPlanItem,
    command: CoreBuyAuthorityObservationV1,
    now: datetime,
) -> bool:
    risk = dict(item.risk_context) if isinstance(item.risk_context, dict) else {}
    existing = risk.get(ADJUSTMENT_KEY)
    if isinstance(existing, dict) and existing.get("source") == SOURCE:
        existing = dict(existing)
        marker_active = existing.get("action") == "block_new_buy"
        if not marker_active:
            existing["previous"] = {
                "status": item.status,
                "trigger_price": (
                    str(item.trigger_price)
                    if item.trigger_price is not None
                    else None
                ),
                "limit_price": (
                    str(item.limit_price) if item.limit_price is not None else None
                ),
            }
        existing["action"] = "block_new_buy"
        existing["observation_id"] = command.observation_id
        existing["material_fingerprint"] = command.material_fingerprint
        existing["reason_codes"] = list(command.reason_codes)
        existing["applied_at"] = now.isoformat()
        existing["recovery"] = {
            "status": "blocked",
            "healthy_observation_count": 0,
        }
        risk[ADJUSTMENT_KEY] = existing
        item.risk_context = risk
        item.updated_at = now
        return True
    if item.status not in RISK_OFF_EXPIRABLE_STATUSES:
        return False
    risk[ADJUSTMENT_KEY] = {
        "schema_version": "core_buy_authority_projection_v1",
        "source": SOURCE,
        "action": "block_new_buy",
        "observation_id": command.observation_id,
        "material_fingerprint": command.material_fingerprint,
        "reason_codes": list(command.reason_codes),
        "applied_at": now.isoformat(),
        "previous": {
            "status": item.status,
            "trigger_price": str(item.trigger_price) if item.trigger_price is not None else None,
            "limit_price": str(item.limit_price) if item.limit_price is not None else None,
        },
        "recovery": {
            "status": "blocked",
            "healthy_observation_count": 0,
        },
    }
    item.risk_context = risk
    item.updated_at = now
    return True


def _record_recovery_progress(
    *,
    item: ExecutionPlanItem,
    state: CoreBuyAuthorityState,
    now: datetime,
) -> None:
    risk = dict(item.risk_context) if isinstance(item.risk_context, dict) else {}
    adjustment = risk.get(ADJUSTMENT_KEY)
    if not isinstance(adjustment, dict) or adjustment.get("source") != SOURCE:
        return
    updated = dict(adjustment)
    updated["recovery"] = {
        "status": "observing",
        "healthy_observation_count": state.healthy_observation_count,
        "last_source_observed_at": (
            state.last_healthy_source_observed_at.isoformat()
            if state.last_healthy_source_observed_at is not None
            else None
        ),
        "updated_at": now.isoformat(),
    }
    risk[ADJUSTMENT_KEY] = updated
    item.risk_context = risk


def _restore_blocked_item(
    *,
    item: ExecutionPlanItem,
    state: CoreBuyAuthorityState,
    now: datetime,
) -> bool:
    risk = dict(item.risk_context) if isinstance(item.risk_context, dict) else {}
    adjustment = risk.get(ADJUSTMENT_KEY)
    if (
        not isinstance(adjustment, dict)
        or adjustment.get("source") != SOURCE
        or adjustment.get("schema_version")
        != "core_buy_authority_projection_v1"
        or adjustment.get("action") != "block_new_buy"
    ):
        return False
    previous = adjustment.get("previous")
    previous_status = (
        str(previous.get("status") or "") if isinstance(previous, dict) else ""
    )
    if item.status != "watch_expired":
        updated = dict(adjustment)
        updated["action"] = "recovered"
        updated["recovery"] = {
            "status": "resumed",
            "healthy_observation_count": state.healthy_observation_count,
            "resumed_at": now.isoformat(),
        }
        risk[ADJUSTMENT_KEY] = updated
        item.risk_context = risk
        item.updated_at = now
        return True
    if previous_status not in BUY_MUTABLE_STATUSES:
        updated = dict(adjustment)
        updated["recovery"] = {
            "status": "not_restored_terminal",
            "healthy_observation_count": state.healthy_observation_count,
            "updated_at": now.isoformat(),
        }
        risk[ADJUSTMENT_KEY] = updated
        item.risk_context = risk
        return False
    item.status = previous_status
    updated = dict(adjustment)
    updated["action"] = "recovered"
    updated["recovery"] = {
        "status": "resumed",
        "healthy_observation_count": state.healthy_observation_count,
        "resumed_at": now.isoformat(),
    }
    risk[ADJUSTMENT_KEY] = updated
    item.risk_context = risk
    item.updated_at = now
    return True


def _audit(
    *,
    db: Session,
    item: ExecutionPlanItem,
    event_type: str,
    command: CoreBuyAuthorityObservationV1,
    now: datetime,
) -> None:
    db.add(
        ExecutionPlanItemAudit(
            execution_plan_item_id=item.id,
            event_type=event_type,
            source=SOURCE,
            summary={
                "symbol": item.symbol,
                "observation_id": command.observation_id,
                "action": command.action,
            },
            payload={"reason_codes": list(command.reason_codes)},
            occurred_at=now,
            created_at=now,
            updated_at=now,
        )
    )


def core_buy_authority_block_reason(
    *,
    settings: Settings,
    db: Session,
    plan_item: ExecutionPlanItem | None,
    now: datetime | None = None,
    lock: bool = False,
    authority_details: dict[str, object] | None = None,
) -> str | None:
    if plan_item is None or not _item_matches_scope(settings=settings, item=plan_item):
        return None
    observed_at = _utc(now or datetime.now(UTC))
    identity = build_position_identity(
        settings=settings,
        provider="kis",
        exchange="KRX",
    )
    material = {
        "provider": "kis",
        "market": "KRX",
        "currency": "KRW",
        "runtime_mode": settings.runtime_mode,
        "account_scope": identity.account_scope,
    }
    scope_fingerprint = hashlib.sha256(
        json.dumps(
            material,
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    state = _load_state(
        db=db,
        scope_fingerprint=scope_fingerprint,
        lock=lock,
    )
    if state is None:
        return "core_buy_authority_missing"
    context = state.context if isinstance(state.context, dict) else {}
    if context.get("market_policy") and state.delivery_status == "accepted":
        market = _listing(plan_item)
        if not _valid_projection(context):
            return "core_buy_authority_unavailable"
        reason = _listing_block(market, context["market_blocks"])
        if reason:
            if authority_details is not None:
                authority_details.update(reason_codes=[reason], blocked_markets=[market] if market else [],
                                         projection_pending=state.projection_pending)
            return "core_buy_authority_blocked"
        if state.projection_pending and market in context.get("recovering_markets", []):
            return "core_buy_authority_projection_pending"
        rows, _ = _state_market_evidence(settings=settings, db=db, state=state)
        evidence = [leg for leg in rows if leg.market == market]
        if len(evidence) != 1 or evidence[0].action != "allow" or not evidence[0].breadth_fingerprint:
            return "core_buy_authority_unavailable"
        if not _trusted_market_evidence(settings=settings, evidence=evidence[0], now=observed_at):
            return "core_buy_authority_stale"
    else:
        if state.fence_active and state.delivery_status == "accepted" and state.last_action == "block_new_buy":
            if authority_details is not None:
                authority_details.update(
                    reason_codes=context.get("reason_codes") or [],
                    blocked_markets=[
                        e["market"] for e in context.get("market_evidence", [])
                        if isinstance(e, dict) and e.get("action") == "block_new_buy"
                        and e.get("market") in {"KOSPI", "KOSDAQ"}
                    ],
                    projection_pending=state.projection_pending,
                )
            return "core_buy_authority_blocked"
        if authority_details is not None and state.delivery_status == "rejected_stale":
            authority_details["freshness_failure"] = context.get("freshness_failure")
        if state.projection_pending or state.delivery_status in {"conflict", "pending"}:
            return "core_buy_authority_projection_pending"
        if state.fence_active or state.last_action != "allow":
            return "core_buy_authority_blocked"
        source_observed_at = state.source_observed_at
        if source_observed_at is None:
            return "core_buy_authority_unavailable"
        source_utc = _utc(source_observed_at)
        if (
            source_utc
            < observed_at
            - timedelta(seconds=settings.core_buy_authority_max_observation_age_seconds)
            or source_utc
            > observed_at
            + timedelta(seconds=settings.core_buy_authority_max_future_skew_seconds)
            or state.market_date != observed_at.astimezone(SEOUL).date()
        ):
            return "core_buy_authority_stale"
        evidence, _ = _state_market_evidence(settings=settings, db=db, state=state)
        if len(evidence) != 2 or any(e.action != "allow" or e.observed_at is None for e in evidence):
            return "core_buy_authority_unavailable"
    from app.services.live_market_context import load_cached_live_market_regime_context

    cached = load_cached_live_market_regime_context(settings=settings, now=observed_at)
    # Missing local proof must reach the existing loader; trigger/final proof gates still forbid submission.
    regime = cached.get("market_regime_context")
    markets = regime.get("markets") if isinstance(regime, dict) else None
    if isinstance(markets, dict):
        for accepted in evidence:
            current = markets.get(accepted.market)
            if not isinstance(current, dict):
                continue
            try:
                current_at = datetime.fromisoformat(str(current.get("observed_at")))
            except (TypeError, ValueError):
                continue
            newer = current_at.tzinfo is not None and _utc(current_at) > _utc(accepted.observed_at)
            current_hash = current.get("breadth_fingerprint")
            if newer or (
                isinstance(current_hash, str) and current_hash != accepted.breadth_fingerprint
                and (accepted.breadth_fingerprint is None or (
                    current_at.tzinfo is not None and _utc(current_at) == _utc(accepted.observed_at)
                ))
            ):
                if authority_details is not None and accepted.observed_at and current_at.tzinfo:
                    authority_details.update(
                        market=accepted.market,
                        mismatch="newer_observation" if newer else "same_time_correction",
                        approved_observed_at=_utc(accepted.observed_at).isoformat(),
                        cached_observed_at=_utc(current_at).isoformat(),
                    )
                return "core_buy_authority_superseded"
    return None


def project_plan_item_for_core_buy_authority(
    *,
    settings: Settings,
    db: Session,
    plan_item: ExecutionPlanItem,
    now: datetime | None = None,
) -> bool:
    if not _item_matches_scope(settings=settings, item=plan_item):
        return False
    observed_at = _utc(now or datetime.now(UTC))
    identity = build_position_identity(
        settings=settings,
        provider="kis",
        exchange="KRX",
    )
    scope_material = json.dumps(
        {
            "provider": "kis",
            "market": "KRX",
            "currency": "KRW",
            "runtime_mode": settings.runtime_mode,
            "account_scope": identity.account_scope,
        },
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    state = _load_state(
        db=db,
        scope_fingerprint=hashlib.sha256(scope_material).hexdigest(),
        lock=True,
    )
    if state is None:
        return False
    context = state.context if isinstance(state.context, dict) else {}
    reasons = context.get("reason_codes") or ["active_core_buy_authority_fence"]
    if context.get("market_policy") and state.delivery_status == "accepted":
        reason = (_listing_block(_listing(plan_item), context["market_blocks"])
                  if _valid_projection(context) else "market_projection_incomplete")
        if not reason:
            return False
        reasons = [reason]
    elif not state.fence_active:
        return False
    marker = (plan_item.risk_context or {}).get(ADJUSTMENT_KEY)
    if (
        isinstance(marker, dict)
        and marker.get("source") == SOURCE
        and marker.get("action") == "block_new_buy"
        and marker.get("reason_codes") == reasons
    ):
        return False
    command_payload = {
        "schema_version": "core_exec_buy_authority_observation_v1",
        "authority_schema_version": "current_live_market_buy_authority_v1",
        "source": "current_market_snapshot_cache",
        "observation_id": state.last_observation_id,
        "material_fingerprint": state.last_material_fingerprint,
        "scope": {
            "provider": "kis",
            "market": "KRX",
            "currency": "KRW",
            "runtime_mode": settings.runtime_mode,
            "account_reference": configured_kis_account_reference(settings),
        },
        "market_date": state.market_date,
        "evaluated_at": state.last_received_at,
        "source_observed_at": state.source_observed_at,
        "action": "block_new_buy",
        "authoritative": False,
        "source_status": "unavailable",
        "reason_codes": reasons,
        "required_markets": ["KOSPI", "KOSDAQ"],
        "market_evidence": [
            {
                "market": market,
                "status": "unavailable",
                "authoritative": False,
                "action": "block_new_buy",
                "observed_at": None,
                "reason_code": "active_core_buy_authority_fence",
            }
            for market in ("KOSPI", "KOSDAQ")
        ],
    }
    # The synthetic object is used only to carry the already-validated durable
    # observation identity into the late-candidate projection. Its material is
    # intentionally not revalidated against the original payload.
    command = CoreBuyAuthorityObservationV1.model_construct(**command_payload)
    return _project_block(item=plan_item, command=command, now=observed_at)
