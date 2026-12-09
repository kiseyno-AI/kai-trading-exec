"""Read liquidity already consumed by a proven account route and symbol.

The caller holds account serialization and supplies its already-validated broker
snapshot. This loader never fetches broker data or grants a capital reservation.
"""

from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal, DecimalException
from zoneinfo import ZoneInfo

from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload, undefer

from app.broker.base import BrokerAccountSnapshot, BrokerAdapter
from app.core.config import Settings
from app.models.runtime import BrokerOrder, ExecutionFill
from app.services.broker_order_state import CAPITAL_RESERVING_ORDER_STATUSES
from app.services.execution_liquidity import LiquidityUsage
from app.services.fill_idempotency import (
    dedupe_execution_fills,
    execution_fills_have_relevant_conflicting_identity,
)


def _utc(value: datetime) -> datetime:
    # SQLite drops the timezone of persisted UTC timestamps.
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def load_liquidity_usage(
    *,
    db: Session,
    settings: Settings,
    adapter: BrokerAdapter,
    current_order: BrokerOrder,
    execution_scope: dict[str, object] | None,
    snapshot: BrokerAccountSnapshot | None,
    evaluated_at: datetime,
    window_start_at: datetime,
) -> tuple[LiquidityUsage | None, str | None]:
    from app.services.broker_orders import (
        _execution_scope_route,
        _local_capital_reserving_orders,
        _order_identity_claims_conflict,
        _order_identity_claims_overlap,
        _resolve_open_buy_reservations,
        _select_local_orders_for_execution_scope,
        _self_cross_local_order_remaining_quantity,
        _snapshot_open_order_remaining_quantity,
    )

    if evaluated_at.tzinfo is None or window_start_at.tzinfo is None:
        return None, "liquidity_usage_time_unavailable"
    evaluated_at, window_start_at = _utc(evaluated_at), _utc(window_start_at)
    day_start = evaluated_at.astimezone(ZoneInfo("Asia/Seoul")).replace(
        hour=0, minute=0, second=0, microsecond=0,
    ).astimezone(UTC)
    if not day_start <= window_start_at < evaluated_at:
        return None, "liquidity_usage_window_invalid"
    route = _execution_scope_route(execution_scope)
    selection = _select_local_orders_for_execution_scope(
        orders=[current_order], execution_scope=execution_scope,
    )
    if (
        route is None or route.provider != adapter.provider
        or current_order.broker_name != adapter.provider
        or current_order.mode != settings.runtime_mode or current_order.side != "buy"
        or selection.indeterminate_order is not None or not selection.matching_orders
    ):
        return None, "liquidity_usage_scope_indeterminate"
    if snapshot is None or snapshot.open_orders_complete is not True:
        return None, "liquidity_usage_open_orders_incomplete"

    # Repeated submission checks share a Session, but reconciliation may commit
    # new fills and reservation facts through another Session between checks.
    db.flush()
    db.scalars(select(BrokerOrder).where(
        BrokerOrder.broker_name == adapter.provider,
        BrokerOrder.mode == settings.runtime_mode,
        BrokerOrder.side == "buy", BrokerOrder.symbol == current_order.symbol,
        BrokerOrder.id != current_order.id,
        BrokerOrder.status.in_(CAPITAL_RESERVING_ORDER_STATUSES),
    ).options(
        undefer(BrokerOrder.request_metadata), selectinload(BrokerOrder.fills),
    ).execution_options(populate_existing=True)).all()
    pending = _local_capital_reserving_orders(
        settings=settings, db=db, adapter=adapter, side="buy",
        execution_scope=execution_scope, symbol=current_order.symbol,
        exclude_order_id=current_order.id,
    )
    if pending.indeterminate_order is not None:
        return None, "liquidity_usage_scope_indeterminate"
    own_rows = [
        row for row in snapshot.open_orders
        if _order_identity_claims_overlap(local=current_order, snapshot=row)
    ]
    if own_rows:
        db.scalars(select(BrokerOrder).where(
            BrokerOrder.id == current_order.id,
        ).options(selectinload(BrokerOrder.fills)).execution_options(
            populate_existing=True,
        )).all()
    # A smaller broker remainder can hide fills not yet reconciled locally.
    # Their price/time cannot be inferred from the reservation price.
    for row in snapshot.open_orders:
        if (
            str(row.symbol or "").strip().upper() != current_order.symbol
            or str(row.side or "").strip().lower() != "buy"
        ):
            continue
        remaining = _snapshot_open_order_remaining_quantity(row)
        if (
            type(row.quantity) is not int or row.quantity <= 0
            or remaining is None or remaining > row.quantity
        ):
            return None, "liquidity_usage_reservation_indeterminate"
        matching = [
            local for local in (current_order, *pending.matching_orders)
            if _order_identity_claims_overlap(local=local, snapshot=row)
        ]
        if len(matching) > 1 or any(
            _order_identity_claims_conflict(local=local, snapshot=row) for local in matching
        ):
            return None, "liquidity_usage_reservation_indeterminate"
        if matching:
            local = matching[0]
            if local.quantity != row.quantity:
                return None, "liquidity_usage_reservation_indeterminate"
            if (
                any(_utc(fill.filled_at) > evaluated_at for fill in local.fills)
                or _self_cross_local_order_remaining_quantity(local) != remaining
            ):
                return None, "liquidity_usage_fills_indeterminate"
        elif remaining != row.quantity:
            return None, "liquidity_usage_fills_indeterminate"
    if own_rows:
        if len(own_rows) != 1:
            return None, "liquidity_usage_reservation_indeterminate"
        row = own_rows[0]
        remaining = _snapshot_open_order_remaining_quantity(row)
        if (
            _order_identity_claims_conflict(local=current_order, snapshot=row)
            or row.symbol != current_order.symbol or row.side != "buy"
            or type(row.quantity) is not int or row.quantity != current_order.quantity
            or remaining is None or remaining > row.quantity
            or any(_order_identity_claims_overlap(local=peer, snapshot=row)
                   for peer in pending.matching_orders)
        ):
            return None, "liquidity_usage_reservation_indeterminate"
        own_reservation = _resolve_open_buy_reservations(
            snapshot=replace(snapshot, open_orders=own_rows), local_orders=(current_order,),
            symbol=current_order.symbol,
        )
        if own_reservation.broker_unknown_count or own_reservation.local_unknown_count:
            return None, "liquidity_usage_reservation_indeterminate"
        snapshot = replace(snapshot, open_orders=[
            candidate for candidate in snapshot.open_orders if candidate is not row
        ])
    reservation = _resolve_open_buy_reservations(
        snapshot=snapshot, local_orders=pending.matching_orders,
        symbol=current_order.symbol,
    )
    if reservation.broker_unknown_count or reservation.local_unknown_count:
        return None, "liquidity_usage_reservation_indeterminate"

    completed = db.scalars(select(BrokerOrder).where(
        BrokerOrder.broker_name == adapter.provider,
        BrokerOrder.mode == settings.runtime_mode,
        BrokerOrder.side == "buy", BrokerOrder.symbol == current_order.symbol,
        BrokerOrder.status == "filled",
        BrokerOrder.submitted_at >= day_start, BrokerOrder.submitted_at <= evaluated_at,
    ).options(
        undefer(BrokerOrder.request_metadata), selectinload(BrokerOrder.fills),
    ).execution_options(populate_existing=True)).all()
    completed_ids = {order.id for order in completed}
    orders = db.scalars(select(BrokerOrder).where(
        BrokerOrder.broker_name == adapter.provider,
        BrokerOrder.mode == settings.runtime_mode,
        BrokerOrder.side == "buy", BrokerOrder.symbol == current_order.symbol,
        BrokerOrder.fills.any(
            (ExecutionFill.filled_at >= day_start) & (ExecutionFill.filled_at <= evaluated_at)
        ),
    ).options(
        undefer(BrokerOrder.request_metadata), selectinload(BrokerOrder.fills),
    ).execution_options(populate_existing=True)).all()
    selection = _select_local_orders_for_execution_scope(
        orders=list({order.id: order for order in (*orders, *completed)}.values()),
        execution_scope=execution_scope,
    )
    if selection.indeterminate_order is not None:
        return None, "liquidity_usage_scope_indeterminate"
    day_filled, recent_filled = Decimal("0"), Decimal("0")
    for order in selection.matching_orders:
        fills = list(order.fills)
        try:
            if order.id in completed_ids and (
                _self_cross_local_order_remaining_quantity(order) != 0
                or sum((Decimal(fill.quantity) for fill in dedupe_execution_fills(fills)), Decimal("0"))
                != order.quantity
                or any(not _utc(order.submitted_at) <= _utc(fill.filled_at) <= evaluated_at
                       for fill in fills)
            ):
                return None, "liquidity_usage_fills_indeterminate"
            relevant = lambda fill: day_start <= _utc(fill.filled_at) <= evaluated_at
            if execution_fills_have_relevant_conflicting_identity(fills, is_relevant=relevant):
                return None, "liquidity_usage_fills_indeterminate"
            for fill in dedupe_execution_fills(fills):
                filled_at = _utc(fill.filled_at)
                if not day_start <= filled_at <= evaluated_at:
                    continue
                price = Decimal(fill.price)
                if (
                    fill.symbol != current_order.symbol or fill.side != "buy"
                    or type(fill.quantity) is not int or fill.quantity <= 0
                    or not price.is_finite() or price <= 0
                ):
                    return None, "liquidity_usage_fills_indeterminate"
                notional = price * fill.quantity
                day_filled += notional
                if window_start_at < filled_at:
                    recent_filled += notional
        except (DecimalException, TypeError, ValueError):
            return None, "liquidity_usage_fills_indeterminate"

    return LiquidityUsage(
        day_filled_notional=day_filled, recent_filled_notional=recent_filled,
        pending_notional=reservation.broker_open_notional + reservation.local_unmatched_notional,
    ), None
