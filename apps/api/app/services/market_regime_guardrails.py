from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal, DecimalException, InvalidOperation, ROUND_DOWN
from typing import Any
from zoneinfo import ZoneInfo

from app.core.config import Settings
from app.services.krx_watch_market_context import krx_stock_strength_allowance_evidence, krx_watch_recovery_evidence


_MARKET_BREADTH_MAX_FUTURE_SKEW_SECONDS = 30


@dataclass(frozen=True)
class MarketRegimeGuardrailResult:
    action: str
    posture: str
    reason_code: str
    multiplier: Decimal
    cap_notional: Decimal | None
    audit: dict[str, object]

    @property
    def rejected(self) -> bool:
        return self.action == "reject"


@dataclass(frozen=True)
class KrxOneShareBudget:
    sizing_inputs: object
    stop_price: Decimal | None
    available_cash: Decimal | None


def _one_share_risk(
    *, budget: KrxOneShareBudget, price: Decimal, target: int, cost_floor_bps: Decimal,
) -> dict[str, str]:
    """Acknowledge only risk already reserved for this untouched Core target."""
    inputs = budget.sizing_inputs
    invalid = {"status": "blocked", "reason": "unverified_reservation"}
    if (
        not isinstance(inputs, dict) or inputs.get("schema_version") != "core_quantity_sizing_v2"
        or inputs.get("portfolio_risk_commitments_known") is not True
        or inputs.get("account_submission_uncertain") is not False
        or inputs.get("portfolio_committed_risk_over_budget") is not False
        or inputs.get("balance_fallback_increase_blocked", False) is not False
        or inputs.get("reasons") != []
    ):
        return invalid

    def amount(key: str) -> Decimal:
        value = _decimal_value(inputs.get(key))
        if value is None or value < 0:
            raise ValueError(key)
        return value

    try:
        stop, cash = budget.stop_price, budget.available_cash
        sizing = amount("sizing_price")
        if (stop is None or cash is None or not stop.is_finite() or not cash.is_finite()
                or not 0 < stop < price <= sizing or target < 1 or amount("pending_risk_over_budget_krw")):
            return invalid
        cost_bps = amount("round_trip_cost_bps")
        if cost_bps < cost_floor_bps:
            return invalid
        cost = cost_bps / 10000
        distance = amount("risk_distance")
        risk = amount("portfolio_risk_per_additional_share_krw")
        reserved = amount("additional_portfolio_risk_krw")
        batch = amount("portfolio_additional_risk_committed_krw")
        cash_per_share = amount("cash_cost_per_additional_share_krw")
        pending = amount("pending_portfolio_risk_krw")
        capacity = (
            amount("portfolio_risk_budget_krw") - amount("portfolio_held_risk_krw")
            - amount("portfolio_outside_commitment_risk_krw") - amount("portfolio_local_commitment_risk_krw")
        )
        headroom = min(capacity - pending, amount("portfolio_risk_headroom_krw"),
                       amount("allocation_portfolio_risk_headroom_krw"))
        # The batch includes this plan. Subtract only the other plans once.
        remaining = headroom - (batch - reserved)
        required = max(distance, price - stop) + price * cost
        evidence = {"remaining_risk_krw": str(remaining), "required_risk_krw": str(required)}
        if (
            distance <= 0 or risk != distance + sizing * cost or reserved != risk * target
            or not reserved <= batch <= headroom or not batch <= amount("portfolio_target_risk_committed_krw") <= capacity
            or required > min(remaining, risk, amount("risk_budget_krw"))
        ):
            return {**evidence, "status": "blocked", "reason": "risk_capacity_insufficient"}
        reserved_cash = amount("additional_cash_committed_krw")
        batch_cash = amount("portfolio_additional_cash_committed_krw")
        if (
            cash_per_share != sizing * (1 + cost) or cash < price * (1 + cost)
            or reserved_cash != cash_per_share * target
            or not reserved_cash <= batch_cash <= amount("allocation_cash_krw")
        ):
            return {**evidence, "status": "blocked", "reason": "cash_capacity_insufficient"}
    except (ValueError, DecimalException):
        return invalid
    return {**evidence, "status": "allowed", "reason": "qualified_stock_reserved_risk",
            "required_cash_krw": str(price * (1 + cost))}


def evaluate_market_regime_guardrail(
    *,
    settings: Settings,
    context: dict[str, object] | None,
    market_date: date | str | None = None,
    original_notional: Decimal | None = None,
    original_quantity: int | None = None,
    reference_price: Decimal | None = None,
    account_context: dict[str, object] | None = None,
    now: datetime | None = None,
    krx_core_watch: bool = False,
    core_managed_watch: bool = False,
    one_share_budget: KrxOneShareBudget | None = None,
) -> MarketRegimeGuardrailResult:
    evaluated_at = now or datetime.now(UTC)
    enabled = bool(getattr(settings, "market_regime_guard_enabled", True))
    payload = context if isinstance(context, dict) else {}
    warnings: list[str] = []
    breadth, breadth_source = _extract_market_breadth(payload)
    sector, sector_source = _extract_sector_context(payload)
    if (
        sector is not None
        and settings.runtime_mode == "live"
        and bool(settings.automation_enabled)
        and not _sector_context_is_current(
            settings=settings,
            sector=sector,
            market_date=market_date,
            evaluated_at=evaluated_at,
        )
    ):
        warnings.append("sector_context_stale")
        sector = None
        sector_source = f"{sector_source or 'unknown'}:stale_omitted"
    market = _text(_first_present(payload, ("market", "exchange", "market_name")))
    if not market or market.upper() == "KRX":
        market = _text(breadth.get("market") if isinstance(breadth, dict) else None) or "KRX"

    if not enabled:
        audit = _audit_payload(
            settings=settings,
            enabled=False,
            action="allow",
            posture="normal",
            reason_code="market_regime_guard_disabled",
            market=market,
            breadth=breadth,
            breadth_source=breadth_source,
            sector=sector,
            sector_source=sector_source,
            warnings=warnings,
            original_notional=original_notional,
            adjusted_notional=original_notional,
            original_quantity=original_quantity,
            adjusted_quantity=original_quantity,
            multiplier=Decimal("1"),
            cap_notional=None,
            evaluated_at=evaluated_at,
            market_date=market_date,
            account_context=account_context,
        )
        return MarketRegimeGuardrailResult(
            action="allow",
            posture="normal",
            reason_code="market_regime_guard_disabled",
            multiplier=Decimal("1"),
            cap_notional=None,
            audit=audit,
        )

    posture, reason_code = _market_posture(
        settings=settings,
        breadth=breadth,
        market_date=market_date,
        evaluated_at=evaluated_at,
        warnings=warnings,
    )
    sector_action, sector_reason, sector_multiplier = _sector_adjustment(
        settings=settings,
        sector=sector,
        account_context=account_context,
        warnings=warnings,
    )
    action = "allow"
    multiplier = Decimal("1")
    cap_notional = None
    recovery_evidence = None
    strength_evidence = None
    if posture == "risk_off":
        action = "downsize"
        multiplier = min(multiplier, Decimal(str(settings.market_regime_risk_off_sizing_multiplier)))
        cap_notional = _positive_decimal(settings.market_regime_risk_off_max_notional_krw)
    elif posture in {"caution", "stale"}:
        action = "downsize"
        multiplier = min(multiplier, Decimal(str(settings.market_regime_caution_sizing_multiplier)))
        cap_notional = _positive_decimal(settings.market_regime_caution_max_notional_krw)

    live_strength = (
        krx_core_watch and settings.watch_buy_live_breadth_caution_downsize_allowed
        and settings.runtime_mode == "live" and settings.automation_enabled
    )
    weighted = core_managed_watch and settings.watch_buy_krx_weighted_strength_enabled
    fresh_caution = posture == "caution" and reason_code in {"market_breadth_caution", "market_breadth_below_normal"}
    normal_with_reduction = (
        weighted and reason_code == "market_breadth_normal" and sector_action == "downsize"
    )
    sector_weighted = False
    if (live_strength and settings.watch_buy_krx_stock_strength_enabled
            and (fresh_caution or normal_with_reduction)):
        strength_evidence = krx_stock_strength_allowance_evidence(
            context=payload, breadth=breadth, evaluated_at=evaluated_at,
            base=multiplier, market_weight=settings.watch_buy_krx_stock_strength_market_weight,
            weighted=weighted,
            sector_allowance=sector_multiplier if not warnings and sector_action != "reject" else None,
        )
        if strength_evidence["status"] == "qualified":
            multiplier = Decimal(str(strength_evidence["combined_allowance"]))
            sector_weighted = weighted
    elif live_strength and fresh_caution and settings.watch_buy_krx_market_recovery_enabled:
        recovery_evidence = krx_watch_recovery_evidence(
            context=payload, breadth=breadth, evaluated_at=evaluated_at,
        )
        if recovery_evidence["status"] == "restored":
            multiplier = Decimal("1")
    if sector_action == "reject":
        action = "reject"
        reason_code = sector_reason
    elif sector_action == "downsize":
        if action == "allow":
            action = "downsize"
        # Ordinary weakness is already priced into the blend. Crowding and
        # missing evidence retain the original reduction and cannot round up.
        if not sector_weighted:
            multiplier = min(multiplier, sector_multiplier)
        cap_notional = _min_positive(
            cap_notional,
            _positive_decimal(settings.market_regime_sector_weak_max_notional_krw),
        )
        if reason_code in {
            "market_breadth_normal",
            "market_breadth_missing_neutral",
            "market_breadth_stale_neutral",
        }:
            reason_code = sector_reason
    adjusted_notional = _adjusted_notional(
        original_notional=original_notional,
        reference_price=reference_price,
        original_quantity=original_quantity,
        multiplier=multiplier,
        cap_notional=cap_notional,
        reject=action == "reject",
    )
    adjusted_quantity = _adjusted_quantity(
        original_quantity=original_quantity,
        reference_price=reference_price,
        adjusted_notional=adjusted_notional,
        reject=action == "reject",
    )
    one_share = None
    if (
        settings.watch_buy_krx_one_share_enabled and one_share_budget is not None
        and action == "downsize" and adjusted_quantity == 0 and original_quantity
        and strength_evidence is not None and strength_evidence.get("status") == "qualified"
        and reference_price is not None and reference_price > 0 and adjusted_notional is not None
    ):
        pre_round = adjusted_notional
        if (warnings or (sector_action != "allow" and not sector_weighted) or sector is None
                or _decimal_value(sector.get("relative_return_pct")) is None):
            one_share = {"status": "blocked", "reason": "sector_not_clear"}
        elif cap_notional is None or reference_price > cap_notional:
            one_share = {"status": "blocked", "reason": "notional_cap"}
        elif adjusted_notional * 2 < reference_price:
            one_share = {"status": "blocked", "reason": "below_half_share"}
        else:
            one_share = _one_share_risk(
                budget=one_share_budget, price=reference_price, target=original_quantity,
                cost_floor_bps=settings.kis_krx_round_trip_non_spread_cost_bps,
            )
            if one_share["status"] == "allowed":
                adjusted_quantity, adjusted_notional = 1, reference_price
        one_share["pre_round_notional_krw"] = str(pre_round)
    audit = _audit_payload(
        settings=settings,
        enabled=True,
        action=action,
        posture=posture,
        reason_code=reason_code,
        market=market,
        breadth=breadth,
        breadth_source=breadth_source,
        sector=sector,
        sector_source=sector_source,
        warnings=warnings,
        original_notional=original_notional,
        adjusted_notional=adjusted_notional,
        original_quantity=original_quantity,
        adjusted_quantity=adjusted_quantity,
        multiplier=Decimal("0") if action == "reject" else multiplier,
        cap_notional=cap_notional,
        evaluated_at=evaluated_at,
        market_date=market_date,
        account_context=account_context,
    )
    if one_share is not None:
        audit['krx_one_share'] = one_share
    if recovery_evidence is not None:
        audit['krx_market_recovery'] = recovery_evidence
    if strength_evidence is not None:
        audit['krx_stock_strength'] = {**strength_evidence, 'applied_multiplier': str(multiplier)}
    return MarketRegimeGuardrailResult(
        action=action,
        posture=posture,
        reason_code=reason_code,
        multiplier=Decimal("0") if action == "reject" else multiplier,
        cap_notional=cap_notional,
        audit=audit,
    )


def market_regime_context_from_item_payloads(*payloads: object) -> dict[str, object]:
    merged: dict[str, object] = {}
    for payload in payloads:
        if isinstance(payload, dict):
            _merge_context(merged, payload)
    return merged


def _market_posture(
    *,
    settings: Settings,
    breadth: dict[str, object] | None,
    market_date: date | str | None,
    evaluated_at: datetime,
    warnings: list[str],
) -> tuple[str, str]:
    if breadth is None:
        behavior = str(settings.market_regime_missing_breadth_behavior).lower()
        if settings.runtime_mode == "live" and bool(settings.automation_enabled):
            behavior = str(settings.market_regime_live_missing_breadth_behavior).lower()
        warnings.append("market_breadth_missing")
        if behavior == "caution":
            return "caution", "market_breadth_missing_caution"
        if behavior == "risk_off":
            return "risk_off", "market_breadth_missing_risk_off"
        return "unavailable", "market_breadth_missing_neutral"

    if _breadth_stale(settings=settings, breadth=breadth, market_date=market_date, evaluated_at=evaluated_at):
        warnings.append("market_breadth_stale")
        behavior = str(settings.market_regime_stale_breadth_behavior).lower()
        if behavior == "neutral_with_warning":
            return "unavailable", "market_breadth_stale_neutral"
        if behavior == "caution":
            return "caution", "market_breadth_stale_caution"
        if behavior == "risk_off":
            return "risk_off", "market_breadth_stale_risk_off"
        return "caution", "market_breadth_stale_caution"

    up_ratio = _ratio_value(_first_present(breadth, ("up_ratio", "advance_ratio", "advancing_ratio")))
    ad_ratio = _decimal_value(
        _first_present(
            breadth,
            ("advance_decline_ratio", "adv_dec_ratio", "advance_to_decline_ratio"),
        )
    )
    up_count = _decimal_value(_first_present(breadth, ("up_count", "advance_count", "advancers")))
    down_count = _decimal_value(_first_present(breadth, ("down_count", "decline_count", "decliners")))
    if ad_ratio is None and up_count is not None and down_count is not None:
        ad_ratio = up_count / down_count if down_count > 0 else Decimal("99")
    if up_ratio is None and up_count is not None and down_count is not None:
        total = up_count + down_count
        if total > 0:
            up_ratio = up_count / total

    if up_ratio is None and ad_ratio is None:
        warnings.append("market_breadth_incomplete")
        return "caution", "market_breadth_incomplete_caution"
    if (
        up_ratio is not None
        and up_ratio < Decimal(str(settings.market_regime_risk_off_up_ratio_threshold))
    ) or (
        ad_ratio is not None
        and ad_ratio < Decimal(str(settings.market_regime_risk_off_advance_decline_threshold))
    ):
        return "risk_off", "market_breadth_risk_off"
    if (
        up_ratio is not None
        and up_ratio < Decimal(str(settings.market_regime_caution_up_ratio_threshold))
    ) or (
        ad_ratio is not None
        and ad_ratio < Decimal(str(settings.market_regime_caution_advance_decline_threshold))
    ):
        return "caution", "market_breadth_caution"
    if (
        up_ratio is not None
        and up_ratio < Decimal(str(settings.market_regime_normal_up_ratio_threshold))
    ):
        return "caution", "market_breadth_below_normal"
    return "normal", "market_breadth_normal"


def _sector_adjustment(
    *,
    settings: Settings,
    sector: dict[str, object] | None,
    account_context: dict[str, object] | None,
    warnings: list[str],
) -> tuple[str, str, Decimal]:
    if sector is None:
        warnings.append("sector_context_missing")
        return "allow", "sector_context_missing_warning", Decimal("1")
    exposure_count = _sector_exposure_count(sector=sector, account_context=account_context)
    weak = _sector_is_weak(settings=settings, sector=sector)
    if exposure_count is None:
        warnings.append("sector_account_exposure_unavailable")
    elif exposure_count > 0:
        warnings.append("same_sector_exposure_present")
    if not weak and (exposure_count is None or exposure_count <= 0):
        return "allow", "sector_context_neutral", Decimal("1")
    behavior = str(settings.market_regime_sector_weak_behavior).lower()
    if weak and behavior == "reject":
        return "reject", "sector_weakness_reject", Decimal("0")
    return (
        "downsize",
        "sector_weakness_or_crowding_downsize",
        Decimal(str(settings.market_regime_sector_weak_multiplier)),
    )


def _sector_is_weak(*, settings: Settings, sector: dict[str, object]) -> bool:
    state = _text(_first_present(sector, ("relative_state", "sector_relative_state", "state", "trend_state")))
    if state is not None and any(token in state.lower() for token in ("weak", "lag", "underperform", "bear")):
        return True
    percentile = _decimal_value(_first_present(sector, ("relative_percentile", "sector_percentile", "percentile")))
    if percentile is not None and percentile <= Decimal(str(settings.market_regime_sector_weak_percentile_threshold)):
        return True
    rel_return = _decimal_value(
        _first_present(sector, ("relative_return_pct", "sector_relative_return_pct", "market_relative_return_pct"))
    )
    if rel_return is not None and rel_return <= Decimal(str(settings.market_regime_sector_weak_relative_return_pct)):
        return True
    return False


def _extract_market_breadth(payload: dict[str, object]) -> tuple[dict[str, object] | None, str | None]:
    # Once a live lookup has run, the selected leg is the only sizing evidence.
    # A missing target must not revive a frozen decider or enrichment snapshot.
    if "market_context_status" in payload and not isinstance(payload.get("market_breadth"), dict):
        return None, None
    for path in (
        ("market_breadth",),
        ("market_regime_context", "market_breadth"),
        ("market_context", "market_breadth"),
        ("decider_handoff_context", "market_regime_context", "market_breadth"),
        ("decider_handoff_context", "market_breadth"),
        ("decider_handoff_context", "decider_input_context", "market_breadth"),
        ("decider_handoff_context", "decider_input_context", "request_payload", "market_breadth"),
        ("pre_decider_enrichment_context", "market_breadth"),
        ("decider_handoff_context", "decider_input_context", "pre_decider_enrichment_context", "market_breadth"),
    ):
        value = _nested(payload, path)
        if isinstance(value, dict):
            return value, ".".join(path)
    return None, None


def _extract_sector_context(payload: dict[str, object]) -> tuple[dict[str, object] | None, str | None]:
    for path in (
        ("sector_context",),
        ("sector_peer_context",),
        ("sector_peers_context",),
        ("market_regime_context", "sector_context"),
        ("market_regime_context", "sector"),
        ("market_relative_context",),
        ("decider_handoff_context", "market_regime_context", "sector_context"),
        ("decider_handoff_context", "market_regime_context", "sector"),
        ("decider_flow_short_sector_context", "flow_short_sector_context", "sector_peers"),
        ("decider_handoff_context", "sector_peer_context"),
        ("decider_handoff_context", "decider_input_context", "sector_peer_context"),
        ("decider_handoff_context", "decider_input_context", "request_payload", "sector_peer_context"),
        ("pre_decider_enrichment_context", "sector_peer_context"),
        ("decider_handoff_context", "decider_input_context", "pre_decider_enrichment_context", "sector_peer_context"),
    ):
        value = _nested(payload, path)
        if isinstance(value, dict):
            return value, ".".join(path)
    return None, None


def _merge_context(target: dict[str, object], payload: dict[str, object]) -> None:
    for key in (
        "market",
        "exchange",
        "market_breadth",
        "market_regime_context",
        "market_context",
        "sector_context",
        "sector_peer_context",
        "sector_peers_context",
        "market_relative_context",
        "pre_decider_enrichment_context",
        "decider_handoff_context",
        "decider_flow_short_sector_context",
    ):
        if key in payload and key not in target:
            target[key] = payload[key]


def _breadth_stale(
    *,
    settings: Settings,
    breadth: dict[str, object],
    market_date: date | str | None,
    evaluated_at: datetime,
) -> bool:
    observed_date = _date_value(_first_present(breadth, ("market_date", "date", "as_of_date", "trading_date")))
    market_timezone = ZoneInfo(settings.market_timezone)
    normalized_evaluated_at = evaluated_at if evaluated_at.tzinfo is not None else evaluated_at.replace(tzinfo=UTC)
    expected_date = _date_value(market_date) or normalized_evaluated_at.astimezone(market_timezone).date()
    observed_at = _datetime_value(_first_present(breadth, ("observed_at", "as_of", "created_at", "updated_at")))
    if observed_at is None or observed_at.tzinfo is None:
        return True
    normalized_observed_at = observed_at.astimezone(UTC)
    if observed_date is None or observed_date != expected_date:
        return True
    if observed_at.astimezone(market_timezone).date() != observed_date:
        return True
    age_seconds = (normalized_evaluated_at.astimezone(UTC) - normalized_observed_at).total_seconds()
    if age_seconds < -_MARKET_BREADTH_MAX_FUTURE_SKEW_SECONDS:
        return True
    max_age = int(settings.market_regime_breadth_max_age_seconds)
    return age_seconds > max_age


def _sector_context_is_current(
    *,
    settings: Settings,
    sector: dict[str, object],
    market_date: date | str | None,
    evaluated_at: datetime,
) -> bool:
    observed_at = _datetime_value(
        _first_present(
            sector,
            ("observed_at", "source_observed_at", "as_of", "updated_at"),
        )
    )
    observed_date = _date_value(
        _first_present(
            sector,
            ("market_date", "date", "as_of_date", "trading_date"),
        )
    )
    if observed_at is None or observed_at.tzinfo is None or observed_date is None:
        return False
    market_timezone = ZoneInfo(settings.market_timezone)
    normalized_evaluated_at = (
        evaluated_at
        if evaluated_at.tzinfo is not None
        else evaluated_at.replace(tzinfo=UTC)
    )
    expected_date = _date_value(market_date) or normalized_evaluated_at.astimezone(
        market_timezone
    ).date()
    if observed_date != expected_date:
        return False
    if observed_at.astimezone(market_timezone).date() != observed_date:
        return False
    age_seconds = (
        normalized_evaluated_at.astimezone(UTC) - observed_at.astimezone(UTC)
    ).total_seconds()
    if age_seconds < -_MARKET_BREADTH_MAX_FUTURE_SKEW_SECONDS:
        return False
    # Sector evidence participates in live execution authority, so it cannot
    # inherit the broader end-of-day breadth tolerance.
    max_age = min(int(settings.market_regime_breadth_max_age_seconds), 360)
    return age_seconds <= max_age


def _audit_payload(
    *,
    settings: Settings,
    enabled: bool,
    action: str,
    posture: str,
    reason_code: str,
    market: str,
    breadth: dict[str, object] | None,
    breadth_source: str | None,
    sector: dict[str, object] | None,
    sector_source: str | None,
    warnings: list[str],
    original_notional: Decimal | None,
    adjusted_notional: Decimal | None,
    original_quantity: int | None,
    adjusted_quantity: int | None,
    multiplier: Decimal,
    cap_notional: Decimal | None,
    evaluated_at: datetime,
    market_date: date | str | None,
    account_context: dict[str, object] | None,
) -> dict[str, object]:
    breadth_audit = _breadth_audit(breadth)
    sector_audit = _sector_audit(sector, account_context=account_context)
    freshness_audit = _freshness_audit(breadth)
    return {
        "schema_version": "market_regime_guardrail_v1",
        "enabled": enabled,
        "market_regime_posture": posture,
        "market_regime_reason_code": reason_code,
        "market": market,
        "market_date": market_date.isoformat() if isinstance(market_date, date) else market_date,
        "action": action,
        "multiplier": _decimal_text(multiplier),
        "cap_notional_krw": _decimal_text(cap_notional),
        "original_notional_krw": _decimal_text(original_notional),
        "adjusted_notional_krw": _decimal_text(adjusted_notional),
        "original_quantity": original_quantity,
        "adjusted_quantity": adjusted_quantity,
        "breadth": breadth_audit,
        "breadth_source": breadth_source,
        "breadth_freshness": freshness_audit,
        "sector": sector_audit,
        "sector_source": sector_source,
        "summary": _summary_audit(
            enabled=enabled,
            action=action,
            posture=posture,
            reason_code=reason_code,
            market=market,
            breadth=breadth_audit,
            breadth_freshness=freshness_audit,
            sector=sector_audit,
            warnings=warnings,
            multiplier=multiplier,
            cap_notional=cap_notional,
        ),
        "warnings": warnings,
        "settings": {
            "missing_breadth_behavior": settings.market_regime_missing_breadth_behavior,
            "live_missing_breadth_behavior": settings.market_regime_live_missing_breadth_behavior,
            "stale_breadth_behavior": settings.market_regime_stale_breadth_behavior,
            "risk_off_multiplier": _decimal_text(settings.market_regime_risk_off_sizing_multiplier),
            "risk_off_max_notional_krw": _decimal_text(settings.market_regime_risk_off_max_notional_krw),
            "caution_multiplier": _decimal_text(settings.market_regime_caution_sizing_multiplier),
            "sector_weak_behavior": settings.market_regime_sector_weak_behavior,
            "sector_weak_multiplier": _decimal_text(settings.market_regime_sector_weak_multiplier),
        },
        "evaluated_at": evaluated_at.isoformat(),
    }


def _summary_audit(
    *,
    enabled: bool,
    action: str,
    posture: str,
    reason_code: str,
    market: str,
    breadth: dict[str, object] | None,
    breadth_freshness: dict[str, object] | None,
    sector: dict[str, object] | None,
    warnings: list[str],
    multiplier: Decimal,
    cap_notional: Decimal | None,
) -> dict[str, object]:
    return {
        "enabled": enabled,
        "market": market,
        "posture": posture,
        "action": action,
        "reason_code": reason_code,
        "multiplier": _decimal_text(multiplier),
        "cap_notional_krw": _decimal_text(cap_notional),
        "up_ratio": breadth.get("up_ratio") if isinstance(breadth, dict) else None,
        "advance_decline_ratio": breadth.get("advance_decline_ratio") if isinstance(breadth, dict) else None,
        "breadth_market_date": breadth_freshness.get("market_date") if isinstance(breadth_freshness, dict) else None,
        "sector_name": sector.get("sector_name") if isinstance(sector, dict) else None,
        "sector_relative_state": sector.get("relative_state") if isinstance(sector, dict) else None,
        "warnings": list(warnings),
    }


def _breadth_audit(breadth: dict[str, object] | None) -> dict[str, object] | None:
    if breadth is None:
        return None
    up_count = _decimal_value(_first_present(breadth, ("up_count", "advance_count", "advancers")))
    down_count = _decimal_value(_first_present(breadth, ("down_count", "decline_count", "decliners")))
    flat_count = _decimal_value(_first_present(breadth, ("flat_count", "unchanged_count", "flats")))
    symbol_count = _decimal_value(_first_present(breadth, ("market_symbol_count", "symbol_count", "total_count")))
    up_ratio = _ratio_value(_first_present(breadth, ("up_ratio", "advance_ratio", "advancing_ratio")))
    ad_ratio = _decimal_value(
        _first_present(breadth, ("advance_decline_ratio", "adv_dec_ratio", "advance_to_decline_ratio"))
    )
    if symbol_count is None:
        parts = [value for value in (up_count, down_count, flat_count) if value is not None]
        symbol_count = sum(parts, Decimal("0")) if parts else None
    if up_ratio is None and up_count is not None and symbol_count is not None and symbol_count > 0:
        up_ratio = up_count / symbol_count
    if ad_ratio is None and up_count is not None and down_count is not None:
        ad_ratio = up_count / down_count if down_count > 0 else Decimal("99")
    return {
        "market_symbol_count": _int_or_text(symbol_count),
        "up_count": _int_or_text(up_count),
        "down_count": _int_or_text(down_count),
        "flat_count": _int_or_text(flat_count),
        "up_ratio": _decimal_text(up_ratio),
        "advance_decline_ratio": _decimal_text(ad_ratio),
    }


def _freshness_audit(breadth: dict[str, object] | None) -> dict[str, object] | None:
    if breadth is None:
        return None
    return {
        "market": _text(breadth.get("market")),
        "source": _text(_first_present(breadth, ("source", "provider"))),
        "market_date": _text(_first_present(breadth, ("market_date", "date", "as_of_date", "trading_date"))),
        "observed_at": _text(_first_present(breadth, ("observed_at", "as_of", "created_at", "updated_at"))),
    }


def _sector_audit(sector: dict[str, object] | None, *, account_context: dict[str, object] | None) -> dict[str, object] | None:
    if sector is None:
        return None
    exposure_count = _sector_exposure_count(sector=sector, account_context=account_context)
    return {
        "sector_name": _text(_first_present(sector, ("sector_name", "name", "category", "industry"))),
        "relative_state": _text(_first_present(sector, ("relative_state", "sector_relative_state", "state", "trend_state"))),
        "relative_percentile": _decimal_text(
            _decimal_value(_first_present(sector, ("relative_percentile", "sector_percentile", "percentile")))
        ),
        "relative_return_pct": _decimal_text(
            _decimal_value(
                _first_present(sector, ("relative_return_pct", "sector_relative_return_pct", "market_relative_return_pct"))
            )
        ),
        "same_sector_exposure_count": exposure_count,
    }


def _sector_exposure_count(
    *,
    sector: dict[str, object],
    account_context: dict[str, object] | None,
) -> int | None:
    direct = _decimal_value(
        _first_present(
            sector,
            (
                "same_sector_exposure_count",
                "current_exposure_count",
                "open_buy_count",
                "same_sector_open_buy_count",
            ),
        )
    )
    if direct is not None:
        return max(0, int(direct))
    if not isinstance(account_context, dict):
        return None
    sector_name = _text(_first_present(sector, ("sector_name", "name", "category", "industry")))
    if sector_name is None:
        return None
    if account_context.get("sector_mapping_complete") is not True:
        return None
    holdings = account_context.get("holdings")
    open_orders = account_context.get("open_orders")
    if not isinstance(holdings, list) or not isinstance(open_orders, list):
        return None

    exposed_symbols: set[str] = set()
    for row in holdings:
        if not isinstance(row, dict):
            return None
        row_sector = _text(row.get("sector_name") or row.get("sector"))
        symbol = _text(row.get("symbol"))
        quantity = _decimal_value(row.get("quantity"))
        if row_sector is None or symbol is None:
            return None
        if row_sector == sector_name and quantity is not None and quantity > 0:
            exposed_symbols.add(symbol.upper())
    for row in open_orders:
        if not isinstance(row, dict):
            return None
        side = _text(row.get("side"))
        remaining_quantity = _decimal_value(
            row.get("remaining_quantity")
            if row.get("remaining_quantity") is not None
            else row.get("quantity")
        )
        if side is None or side.lower() != "buy" or remaining_quantity is None or remaining_quantity <= 0:
            continue
        row_sector = _text(row.get("sector_name") or row.get("sector"))
        symbol = _text(row.get("symbol"))
        if row_sector is None or symbol is None:
            return None
        if row_sector == sector_name:
            exposed_symbols.add(symbol.upper())
    return len(exposed_symbols)


def _adjusted_notional(
    *,
    original_notional: Decimal | None,
    reference_price: Decimal | None,
    original_quantity: int | None,
    multiplier: Decimal,
    cap_notional: Decimal | None,
    reject: bool,
) -> Decimal | None:
    if reject:
        return Decimal("0")
    base = original_notional
    if base is None and reference_price is not None and original_quantity is not None:
        base = reference_price * Decimal(original_quantity)
    if base is None:
        return None
    adjusted = (base * multiplier).quantize(Decimal("0.0001"), rounding=ROUND_DOWN)
    if cap_notional is not None:
        adjusted = min(adjusted, cap_notional)
    return adjusted


def _adjusted_quantity(
    *,
    original_quantity: int | None,
    reference_price: Decimal | None,
    adjusted_notional: Decimal | None,
    reject: bool,
) -> int | None:
    if reject:
        return 0
    if original_quantity is None or reference_price is None or reference_price <= 0 or adjusted_notional is None:
        return original_quantity
    return min(original_quantity, int((adjusted_notional / reference_price).quantize(Decimal("1"), rounding=ROUND_DOWN)))


def _nested(payload: dict[str, object], path: tuple[str, ...]) -> object:
    current: object = payload
    for key in path:
        if not isinstance(current, dict):
            return None
        current = current.get(key)
    return current


def _first_present(payload: dict[str, object], keys: tuple[str, ...]) -> object:
    for key in keys:
        if key in payload:
            return payload.get(key)
    return None


def _ratio_value(value: object) -> Decimal | None:
    parsed = _decimal_value(value)
    if parsed is None:
        return None
    if parsed > 1:
        return parsed / Decimal("100")
    return parsed


def _positive_decimal(value: object) -> Decimal | None:
    parsed = _decimal_value(value)
    if parsed is None or parsed <= 0:
        return None
    return parsed


def _min_positive(left: Decimal | None, right: Decimal | None) -> Decimal | None:
    if left is None:
        return right
    if right is None:
        return left
    return min(left, right)


def _decimal_value(value: object) -> Decimal | None:
    if value is None:
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return parsed if parsed.is_finite() else None


def _date_value(value: object) -> date | None:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, str) and value.strip():
        try:
            return date.fromisoformat(value.strip()[:10])
        except ValueError:
            return None
    return None


def _datetime_value(value: object) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str) and value.strip():
        text = value.strip().replace("Z", "+00:00")
        try:
            return datetime.fromisoformat(text)
        except ValueError:
            return None
    return None


def _text(value: object) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _decimal_text(value: Decimal | None) -> str | None:
    if value is None:
        return None
    return f"{value.quantize(Decimal('0.0001'), rounding=ROUND_DOWN):.4f}"


def _int_or_text(value: Decimal | None) -> int | str | None:
    if value is None:
        return None
    if value == value.to_integral_value():
        return int(value)
    return _decimal_text(value)
