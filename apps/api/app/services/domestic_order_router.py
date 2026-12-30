from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, time
from decimal import Decimal
from zoneinfo import ZoneInfo

from app.core.config import Settings
from app.core.krx_hours import closed_day, next_regular_open, opening_hours
from app.services.nxt_eligibility import is_nxt_eligible_symbol

KST = ZoneInfo("Asia/Seoul")


@dataclass(frozen=True)
class RouteDecision:
    action: str
    exchange: str
    session: str
    ord_dvsn: str | None
    effective_order_type: str
    price_source: str
    next_retry_at: datetime | None
    reason: str


def resolve_domestic_order_route(
    *,
    settings: Settings,
    now: datetime,
    symbol: str,
    side: str,
    purpose: str,
    desired_order_type: str,
    limit_price: Decimal | None,
    requested_exchange: str,
    metadata: dict[str, object] | None = None,
) -> RouteDecision:
    local_now = _localize(now)
    metadata = metadata or {}
    session = domestic_market_session(local_now)
    hours = opening_hours(local_now.date())
    route_preference = settings.nxt_order_route_preference.strip().lower()
    protective = purpose in {"protective_stop", "stop_sell"}

    # A cold catalogue can require network I/O. Check session and policy first.
    def nxt_eligible() -> bool:
        explicit = metadata.get("nxt_eligible")
        if isinstance(explicit, bool):
            return explicit
        return is_nxt_eligible_symbol(settings=settings, symbol=symbol)

    if session == "krx_regular":
        if (local_now.time() >= hours.nxt_main and settings.allow_nxt_main_orders
                and _prefer_nxt(route_preference) and nxt_eligible()):
            return _submit(
                local_now=local_now,
                exchange="NXT" if route_preference == "nxt" else "SOR",
                session="nxt_main",
                order_type=desired_order_type,
                limit_price=limit_price,
                side=side,
                protective=protective,
                reason="nxt_main_preferred",
            )
        return _submit(
            local_now=local_now,
            exchange="SOR" if requested_exchange == "SOR" and local_now.time() >= hours.nxt_main else "KRX",
            session="krx_regular",
            order_type=desired_order_type,
            limit_price=limit_price,
            side=side,
            protective=protective,
            reason="krx_regular_session",
        )

    if session == "krx_opening_call_auction":
        return _submit(
            local_now=local_now,
            exchange="KRX",
            session="krx_opening_call_auction",
            order_type=_limit_only_order_type(desired_order_type),
            limit_price=limit_price,
            side=side,
            protective=protective,
            reason="krx_opening_call_auction",
        )

    if session == "nxt_pre":
        if settings.allow_nxt_pre_orders and nxt_eligible():
            return _submit(
                local_now=local_now,
                exchange="NXT",
                session="nxt_pre",
                order_type=_limit_only_order_type(desired_order_type),
                limit_price=limit_price,
                side=side,
                protective=protective,
                reason="nxt_pre_session",
            )
        return _defer_or_block(
            local_now=local_now,
            side=side,
            protective=protective,
            reason="nxt_pre_unavailable_for_symbol_or_policy",
        )

    if session == "krx_preopen_close":
        if hours.nxt_pre and settings.allow_nxt_pre_orders and _prefer_nxt(route_preference) and nxt_eligible():
            return _submit(
                local_now=local_now,
                exchange="NXT",
                session="nxt_pre",
                order_type=_limit_only_order_type(desired_order_type),
                limit_price=limit_price,
                side=side,
                protective=protective,
                reason="nxt_pre_preferred",
            )
        if settings.allow_krx_pre_open_offhours_orders:
            return RouteDecision(
                action="submit",
                exchange="KRX",
                session="krx_preopen_close",
                ord_dvsn="05",
                effective_order_type="limit",
                price_source="closing_price_session",
                next_retry_at=None,
                reason="krx_preopen_close_enabled",
            )
        return _defer_or_block(
            local_now=local_now,
            side=side,
            protective=protective,
            reason="krx_preopen_close_disabled",
        )

    if session in {"nxt_after_acceptance", "nxt_after", "nxt_after_late"}:
        if settings.allow_nxt_after_orders and _after_hours_side_allowed(settings, side) and nxt_eligible():
            return _submit(
                local_now=local_now,
                exchange="NXT",
                session="nxt_after",
                order_type=_limit_only_order_type(desired_order_type),
                limit_price=limit_price,
                side=side,
                protective=protective,
                reason="nxt_after_session",
            )
        if session == "nxt_after" and settings.allow_krx_after_hours_closing_orders and _after_hours_side_allowed(settings, side):
            return RouteDecision(
                action="submit",
                exchange="KRX",
                session="krx_after_close",
                ord_dvsn="06",
                effective_order_type="limit",
                price_source="closing_price_session",
                next_retry_at=None,
                reason="krx_after_hours_closing_enabled",
            )
        return _defer_or_block(
            local_now=local_now,
            side=side,
            protective=protective,
            reason="after_hours_route_unavailable",
        )

    if session == "krx_after_single_price":
        if settings.allow_nxt_after_orders and _after_hours_side_allowed(settings, side) and nxt_eligible():
            return _submit(
                local_now=local_now,
                exchange="NXT",
                session="nxt_after",
                order_type=_limit_only_order_type(desired_order_type),
                limit_price=limit_price,
                side=side,
                protective=protective,
                reason="nxt_after_preferred_for_nxt_symbol",
            )
        if settings.allow_krx_after_hours_single_price_orders and _after_hours_side_allowed(settings, side):
            return RouteDecision(
                action="submit",
                exchange="KRX",
                session="krx_after_single_price",
                ord_dvsn="07",
                effective_order_type="limit",
                price_source="single_price_session",
                next_retry_at=None,
                reason="krx_after_hours_single_price_enabled",
            )
        return _defer_or_block(
            local_now=local_now,
            side=side,
            protective=protective,
            reason="after_single_price_route_unavailable",
        )

    return _defer_or_block(
        local_now=local_now,
        side=side,
        protective=protective,
        reason=f"{session}_not_orderable",
    )


def domestic_market_session(now: datetime) -> str:
    local = _localize(now)
    if closed_day(local.date()):
        return "closed"
    local_time = local.time()
    hours = opening_hours(local.date())
    if hours.preopen_close <= local_time < hours.preopen_end:
        return "krx_preopen_close"
    if hours.nxt_pre and time(8) <= local_time < hours.auction:
        return "nxt_pre"
    if hours.auction <= local_time < hours.regular:
        return "krx_opening_call_auction"
    if hours.regular <= local_time < time(15, 30):
        return "krx_regular"
    if time(15, 30) <= local_time < time(15, 40):
        return "nxt_after_acceptance"
    if time(15, 40) <= local_time < time(16, 0):
        return "nxt_after"
    if time(16, 0) <= local_time < time(18, 0):
        return "krx_after_single_price"
    if time(18, 0) <= local_time < time(20, 0):
        return "nxt_after_late"
    return "closed"


def nxt_catalogue_sync_enabled(settings: Settings) -> bool:
    """Only warm the catalogue when some route can use its membership."""
    return settings.nxt_eligible_sync_enabled and (
        settings.allow_nxt_pre_orders
        or (settings.allow_nxt_main_orders and _prefer_nxt(settings.nxt_order_route_preference.strip().lower()))
        or (
            settings.allow_nxt_after_orders
            and (settings.allow_after_hours_buy_orders or settings.allow_after_hours_sell_orders)
        )
    )


def domestic_session_has_enabled_route(
    *, settings: Settings, session: str, nxt_pre_available: bool = True,
) -> bool:
    """Return whether any configured domestic route can act in ``session``.

    This is intentionally conservative and symbol-agnostic. The order router
    still performs the exact symbol, side, and NXT-eligibility checks before a
    broker submission.
    """

    regular_krx_session = session in {"krx_opening_call_auction", "krx_regular"}
    if not settings.domestic_order_session_routing_enabled:
        return regular_krx_session
    if regular_krx_session:
        return True
    if session == "nxt_pre":
        return settings.allow_nxt_pre_orders
    if session == "krx_preopen_close":
        return bool(
            settings.allow_krx_pre_open_offhours_orders
            or (
                nxt_pre_available and settings.allow_nxt_pre_orders
                and _prefer_nxt(settings.nxt_order_route_preference.strip().lower())
            )
        )

    after_hours_side_enabled = bool(
        settings.allow_after_hours_buy_orders
        or settings.allow_after_hours_sell_orders
    )
    if not after_hours_side_enabled:
        return False
    if session in {"nxt_after_acceptance", "nxt_after_late"}:
        return settings.allow_nxt_after_orders
    if session == "nxt_after":
        return bool(
            settings.allow_nxt_after_orders
            or settings.allow_krx_after_hours_closing_orders
        )
    if session == "krx_after_single_price":
        return bool(
            settings.allow_nxt_after_orders
            or settings.allow_krx_after_hours_single_price_orders
        )
    return False


def _submit(
    *,
    local_now: datetime,
    exchange: str,
    session: str,
    order_type: str,
    limit_price: Decimal | None,
    side: str,
    protective: bool,
    reason: str,
) -> RouteDecision:
    effective_order_type = _limit_only_order_type(order_type) if session != "krx_regular" else order_type
    if effective_order_type == "limit" and limit_price is None:
        return _defer_or_block(
            local_now=local_now,
            side=side,
            protective=protective,
            reason=f"{reason}:limit_required",
        )
    return RouteDecision(
        action="submit",
        exchange=exchange,
        session=session,
        ord_dvsn=_regular_order_division(effective_order_type),
        effective_order_type=effective_order_type,
        price_source="market" if effective_order_type == "market" else "explicit_limit",
        next_retry_at=None,
        reason=reason,
    )


def _defer_or_block(
    *,
    local_now: datetime,
    side: str,
    protective: bool,
    reason: str,
) -> RouteDecision:
    next_retry_at = next_regular_open(local_now).astimezone(UTC)
    return RouteDecision(
        action="defer" if protective or side == "sell" else "block",
        exchange="KRX",
        session="closed",
        ord_dvsn=None,
        effective_order_type="limit",
        price_source="none",
        next_retry_at=next_retry_at,
        reason=reason,
    )


def _regular_order_division(order_type: str) -> str:
    return "01" if order_type == "market" else "00"


def _limit_only_order_type(order_type: str) -> str:
    return "limit" if order_type == "market" else order_type


def _localize(now: datetime) -> datetime:
    if now.tzinfo is None:
        return now.replace(tzinfo=KST)
    return now.astimezone(KST)


def _prefer_nxt(route_preference: str) -> bool:
    return route_preference in {"nxt", "sor"}


def _after_hours_side_allowed(settings: Settings, side: str) -> bool:
    return settings.allow_after_hours_sell_orders if side == "sell" else settings.allow_after_hours_buy_orders
