from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy.orm import Session

from app.api.dependencies import get_broker_adapter, get_db_session, get_runtime_metadata, get_settings
from app.api.schemas.buy_authority import (
    CoreBuyAuthorityAckV1,
    CoreBuyAuthorityObservationV1,
)
from app.api.schemas.plan_judgment import PlanJudgmentActionRequest
from app.broker.base import BrokerAdapter
from app.core.config import Settings
from app.services.portfolio_risk import build_portfolio_risk_snapshot
from app.services.plan_judgment_actions import (
    HourlyPlanJudgmentObservationError,
    apply_hourly_plan_judgment_action,
)
from app.services.core_buy_authority import (
    CoreBuyAuthorityConflictError,
    CoreBuyAuthorityScopeError,
    apply_core_buy_authority_observation,
)
from app.services.runtime import (
    RuntimeMetadata,
    build_runtime_monitored_symbol_membership,
    build_runtime_daily_board,
    build_runtime_safety,
    build_runtime_status,
)

router = APIRouter(prefix="/runtime", tags=["runtime"])


@router.get("/alpaca-crypto")
def alpaca_crypto_runtime_status(request: Request) -> dict[str, object]:
    return request.app.state.alpaca_crypto_runtime.snapshot()


@router.get("/alpaca-us-equity")
def alpaca_us_equity_runtime_status(request: Request) -> dict[str, object]:
    return request.app.state.alpaca_us_equity_runtime.snapshot()


@router.get("/status")
def runtime_status(
    request: Request,
    db: Annotated[Session, Depends(get_db_session)],
    adapter: Annotated[BrokerAdapter, Depends(get_broker_adapter)],
) -> dict[str, object]:
    settings: Settings = get_settings(request)
    runtime: RuntimeMetadata = get_runtime_metadata(request)
    autonomous_runtime = None
    if hasattr(request.app.state, "autonomous_runtime"):
        autonomous_runtime = request.app.state.autonomous_runtime.snapshot()
    return build_runtime_status(
        settings=settings,
        runtime=runtime,
        db=db,
        broker_adapter=adapter,
        autonomous_runtime=autonomous_runtime,
        include_expensive_sections=not settings.autonomous_runtime_enabled,
        runtime_startup_gate=getattr(
            request.app.state,
            "runtime_startup_gate",
            None,
        ),
    )


@router.get("/monitored-symbol-membership")
def runtime_monitored_symbol_membership(
    request: Request,
    db: Annotated[Session, Depends(get_db_session)],
) -> dict[str, object]:
    settings: Settings = get_settings(request)
    return build_runtime_monitored_symbol_membership(settings=settings, db=db)


@router.get("/safety")
def runtime_safety(
    request: Request,
    db: Annotated[Session, Depends(get_db_session)],
) -> dict[str, object]:
    settings: Settings = get_settings(request)
    return build_runtime_safety(settings=settings, db=db)


@router.get("/daily-board")
def runtime_daily_board(
    request: Request,
    db: Annotated[Session, Depends(get_db_session)],
    adapter: Annotated[BrokerAdapter, Depends(get_broker_adapter)],
) -> dict[str, object]:
    settings: Settings = get_settings(request)
    runtime: RuntimeMetadata = get_runtime_metadata(request)
    autonomous_runtime = None
    if hasattr(request.app.state, "autonomous_runtime"):
        autonomous_runtime = request.app.state.autonomous_runtime.snapshot()
    return build_runtime_daily_board(
        settings=settings,
        runtime=runtime,
        db=db,
        broker_adapter=adapter,
        autonomous_runtime=autonomous_runtime,
        runtime_startup_gate=getattr(
            request.app.state,
            "runtime_startup_gate",
            None,
        ),
    )


@router.get("/portfolio-risk")
def runtime_portfolio_risk(
    request: Request,
    db: Annotated[Session, Depends(get_db_session)],
    adapter: Annotated[BrokerAdapter, Depends(get_broker_adapter)],
    market: Literal["all", "krx", "us"] = "all",
) -> dict[str, object]:
    settings: Settings = get_settings(request)
    return build_portfolio_risk_snapshot(
        settings=settings,
        db=db,
        adapter=adapter,
        market_scope=market,
    )


@router.post("/plan-judgment/action")
def runtime_plan_judgment_action(
    request: Request,
    command: PlanJudgmentActionRequest,
    db: Annotated[Session, Depends(get_db_session)],
) -> dict[str, object]:
    settings: Settings = get_settings(request)
    try:
        result = apply_hourly_plan_judgment_action(
            settings=settings,
            db=db,
            risk_flags=command.risk_flags,
            risk_reasons=command.risk_reasons,
            observation_id=command.observation_id,
            market_date=command.market_date,
            source_observed_at=command.source_observed_at,
        )
    except HourlyPlanJudgmentObservationError as exc:
        raise HTTPException(
            status_code=409,
            detail={
                "status": "rejected_observation",
                "reason": exc.reason,
                "message": str(exc),
            },
        ) from exc
    if result.get("status") == "retry_required":
        raise HTTPException(status_code=503, detail=result)
    if result.get("status") == "applied":
        _invalidate_execution_runtime(
            request,
            reason="runtime_plan_judgment_applied",
        )
    return result


@router.post(
    "/core-buy-authority/observations",
    response_model=CoreBuyAuthorityAckV1,
    response_model_exclude_unset=True,
)
def runtime_core_buy_authority_observation(
    request: Request,
    command: CoreBuyAuthorityObservationV1,
    db: Annotated[Session, Depends(get_db_session)],
) -> CoreBuyAuthorityAckV1:
    settings: Settings = get_settings(request)
    recovery_invalidated = False

    def resume_monitoring() -> None:
        nonlocal recovery_invalidated
        _invalidate_execution_runtime(request, reason="core_buy_authority_recovered")
        recovery_invalidated = True
        runtime = getattr(request.app.state, "autonomous_runtime", None)
        wake = getattr(runtime, "wake_for_core_buy_recovery", None)
        if callable(wake):
            wake()

    try:
        result = apply_core_buy_authority_observation(
            settings=settings,
            db=db,
            command=command,
            on_recovered=resume_monitoring,
        )
    except (CoreBuyAuthorityConflictError, CoreBuyAuthorityScopeError) as exc:
        _invalidate_execution_runtime(
            request,
            reason="core_buy_authority_conflict",
        )
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    # A peer market can remain fenced after the recovery already woke both workers.
    if result.changed_item_count > 0 and result.fence_active and not recovery_invalidated:
        _invalidate_execution_runtime(
            request,
            reason="core_buy_authority_projection_changed",
        )
    return result


def _invalidate_execution_runtime(request: Request, *, reason: str) -> None:
    runtime = getattr(request.app.state, "autonomous_runtime", None)
    if runtime is None:
        return
    invalidate_monitoring = getattr(
        runtime,
        "invalidate_monitoring_runtime_snapshot",
        None,
    )
    if callable(invalidate_monitoring):
        invalidate_monitoring(reason=reason)
    invalidate_dispatch = getattr(runtime, "invalidate_dispatch_schedule", None)
    if callable(invalidate_dispatch):
        invalidate_dispatch(reason=reason)
