"""Recheck locked runtime policy against the server's current KRX evidence."""

from contextvars import ContextVar
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from weakref import ReferenceType, ref

from sqlalchemy.orm import Session

from app.api.schemas.execution import PlaceOrderRequest
from app.broker.base import BrokerAccountSnapshot, BrokerAdapter, BrokerAdapterError
from app.broker.kis import _mask_account
from app.core.config import Settings
from app.core.krx_hours import KST, closed_day, is_regular
from app.models.runtime import ExecutionPlanItem, RuntimeControlState
from app.services import broker_orders
from app.services.account_drawdown_gate import AccountDrawdownDecision
from app.services.account_drawdown_recovery import (
    RECOVERABLE_LOSS_GATE_NAMES,
    account_snapshot_freshness_failure,
)
from app.services.execution_account_route import (
    configured_kis_account_reference,
    validate_kis_account_route,
)
from app.services.four_account import four_account_scope
from app.services.four_execution import _check_book, _deadline, _positive, _stamp
from app.services.four_origin import _check_terms, four_reservation_digest
from app.services.live_market_context import (
    enrich_account_context_with_live_sector_identity,
    load_live_market_regime_context,
    load_live_sector_regime_context,
    market_regime_account_context_from_snapshot,
    merge_live_market_regime_context,
)
from app.services.position_identity import (
    PositionIdentityConflictError,
    build_position_identity,
    execution_scope_payload,
)
from app.services.runtime_controls import (
    RUNTIME_CONTROL_ID,
    automated_order_submission_block_reason,
    market_scoped_automated_buy_submission_block_reason,
)

_mapping: ContextVar[tuple[ReferenceType[BrokerAccountSnapshot], date, date | None] | None] = ContextVar(
    "four_sector_mapping", default=None,
)


def _previous_open(adapter, token, session: date) -> date | None:
    # Bound the amount of broker I/O even if the calendar reports only closed days.
    candidate = session
    for _ in range(5):
        candidate -= timedelta(days=1)
        while closed_day(candidate):
            candidate -= timedelta(days=1)
        try:
            opened = adapter.is_krx_trading_day(token, market_date=candidate)
        except (BrokerAdapterError, OSError):
            return None
        if opened is True:
            return candidate
        if opened is not False:
            return None
    return None


def warm_four_risk(settings, symbol, now, snapshot, *, adapter=None, token=None) -> bool:
    """Prime the same Core evidence used by the locked boundary before reading the book."""
    if not (settings.runtime_mode == "live" and settings.market_context_enabled
            and settings.market_regime_guard_enabled):
        return True
    if now.utcoffset() is None:
        raise ValueError("clock_unavailable")
    session = now.astimezone(KST).date()
    prior = _mapping.get()
    if prior and prior[0]() is snapshot and prior[1] == session:
        source = prior[2]
    else:
        if adapter is not None and (adapter.provider != "kis" or adapter.settings != settings or not token):
            raise ValueError("krx_session_unverified")
        # Only the verified calendar may move the mapping off the native plan date.
        source = session if adapter is None else _previous_open(adapter, token, session)
        _mapping.set((ref(snapshot), session, source))
    if source is None:
        return False
    market = load_live_market_regime_context(settings=settings, now=now)
    projection = load_live_sector_regime_context(
        settings=settings, symbol=symbol, source_market_date=source, now=now, before_submission=True,
    )
    account = enrich_account_context_with_live_sector_identity(
        settings=settings, account_context=market_regime_account_context_from_snapshot(snapshot),
        source_market_date=source, now=now, cached_only=False,
    )
    sector = projection.get("sector_context")
    if (projection.get("sector_context_status") != "ready" or not isinstance(sector, dict)
            or account.get("sector_mapping_complete") is not True):
        return False
    listing = sector.get("market")
    breadth = merge_live_market_regime_context({"market": listing}, market).get("market_breadth")
    return isinstance(breadth, dict) and breadth.get("market") == listing


def _check_quote(row, command, quote, now):
    local = now.astimezone(KST)
    meta = row["metadata"]
    if not is_regular(local) or meta["session"] != str(local.date()) or now >= _deadline(meta["expires_at"]):
        raise ValueError("reservation_expired")
    _check_terms(row, local)
    side = "ask" if command.side == "buy" else "bid"
    if row["strategy"] in ("short", "signal"):
        _check_book(quote, command.symbol, local)
        if command.side == "buy" and (
            not meta["stop_price"] < quote["bid"] < quote["ask"] < meta["target_price"]
            or (quote["ask"] - quote["bid"]) * command.quantity > row["fee_buffer"]
        ):
            raise ValueError("invalid_stock_levels")
    else:
        stamp = _stamp(quote["observed_at"])
        if (quote["symbol"] != command.symbol or quote["halted"] is not False
                or not _positive(quote["bid"], quote["ask"], quote["bid_size"], quote["ask_size"])
                or quote["ask"] < quote["bid"] or quote[side] % 5
                or not timedelta(0) <= local - stamp < timedelta(seconds=5)):
            raise ValueError("invalid_etf_quote")
    if command.limit_price != quote[side] or command.quantity > quote[side + "_size"]:
        raise ValueError("executable_quote_changed")


def _check_account(settings, adapter, item, command, row, snapshot, now):
    if snapshot is None:
        raise ValueError("account_snapshot_unavailable")
    if not isinstance(snapshot, BrokerAccountSnapshot):
        raise TypeError("invalid_account_snapshot")
    transport = getattr(adapter, "settings", None)
    if (transport is not None and configured_kis_account_reference(transport) != configured_kis_account_reference(settings)
            or settings.runtime_mode == "live" and transport != settings):
        raise ValueError("account_snapshot_mismatch")
    mismatch = validate_kis_account_route(
        settings=settings, provider="kis", risk_context=item.risk_context,
        quantity_policy=item.quantity_policy, require_binding=True,
    )
    origin = item.risk_context.get("four_origin") if isinstance(item.risk_context, dict) else None
    if (mismatch or adapter.provider != "kis" or settings.runtime_broker_provider != "kis"
            or not item.plan or item.plan.source != "kai-four-model" or item.plan.mode != settings.runtime_mode
            or not isinstance(origin, dict) or origin.get("account_scope") != four_account_scope(settings)
            or origin.get("reservation_digest") != four_reservation_digest(row)
            or (command.metadata or {}).get("four_origin") != origin
            or origin.get("key") != row["key"] or command.idempotency_key != row["key"]
            or command.execution_plan_item_id != item.id or command.provider != "kis"
            or command.side != row["side"] or command.symbol != row["symbol"]
            or command.quantity != row["quantity"] or command.limit_price != row["limit_price"]
            or command.asset_class != "stock" or command.venue != "KRX" or command.exchange != "KRX"
            or command.order_type != "limit" or command.time_in_force != "day"):
        raise ValueError("native_order_mismatch")
    stale = account_snapshot_freshness_failure(observed_at=snapshot.observed_at, now=now, settings=settings)
    if stale:
        raise ValueError(stale)
    payload = snapshot.payload
    if (not isinstance(payload, dict) or not isinstance(snapshot.diagnostics, dict)
            or snapshot.open_orders_complete is not True or snapshot.holdings_complete is not True
            or payload.get("open_orders_error") or payload.get("open_orders_errors")
            or payload.get("exchange", "KRX") != "KRX"
            or snapshot.diagnostics.get("requested_exchange", "KRX") != "KRX"):
        raise ValueError("account_snapshot_incomplete")
    if snapshot.source != "kis:account_snapshot" and (
        settings.runtime_mode == "live" or snapshot.source != "compat:unknown"
    ):
        raise ValueError("account_snapshot_mismatch")
    if (("account_number_masked" in payload or settings.runtime_mode == "live")
            and payload.get("account_number_masked") != _mask_account(settings.kis_account_number)):
        raise ValueError("account_snapshot_mismatch")
    if any(o.side not in ("buy", "sell") or not _positive(o.quantity, o.remaining_quantity)
           or o.remaining_quantity > o.quantity for o in snapshot.open_orders):
        raise ValueError("open_order_indeterminate")
    if (len({h.symbol for h in snapshot.holdings}) != len(snapshot.holdings)
            or any(type(h.quantity) is not int or h.quantity < 0 for h in snapshot.holdings)
            or sorted((h.symbol, h.quantity) for h in snapshot.positions)
            != sorted((h.symbol, h.quantity) for h in snapshot.holdings)):
        raise ValueError("account_position_conflict")
    try:
        identity = build_position_identity(settings=settings, provider="kis", exchange="KRX")
    except PositionIdentityConflictError:
        raise ValueError("account_scope_unavailable") from None
    return execution_scope_payload(identity=identity, venue="KRX", asset_class="stock")


class NativeAccountLoss(ValueError):
    """A verified loss requires durable account recovery before the transaction ends."""

    def __init__(self, decision: AccountDrawdownDecision, observed_at: datetime):
        super().__init__(decision.gate_name)
        self.decision = decision
        self.observed_at = observed_at


def _check_buy(db, settings, adapter, item, row, command, now, snapshot, scope, exclude, quote=None, ledger=None):
    for metric in (snapshot.available_cash, snapshot.buying_power, snapshot.total_asset_value,
                   snapshot.previous_total_asset_value, snapshot.unrealized_pnl, snapshot.asset_change_amount):
        if metric is not None and (not isinstance(metric, Decimal) or not metric.is_finite()):
            raise ValueError("invalid_account_metric")
    route = {"adapter": adapter, "command": command, "plan_item": item, "request_source": "kai-four-model"}
    if not broker_orders._is_trusted_automated_watch_buy(**route):
        raise ValueError("native_buy_gate_unavailable")
    if broker_orders._load_active_account_drawdown_recovery_source(
        settings=settings, db=db, adapter=adapter, command=command,
    ):
        raise ValueError("account_drawdown_recovery_required")
    evidence = dict(**route, settings=settings, snapshot=snapshot, snapshot_error=None, observed_at=now)
    loss = broker_orders._evaluate_final_account_drawdown_boundary(**evidence)
    if loss and not loss.allowed:
        if loss.gate_name in RECOVERABLE_LOSS_GATE_NAMES:
            raise NativeAccountLoss(loss, now)
        raise ValueError(loss.gate_name or "account_drawdown")
    checks = dict(**evidence, db=db, execution_scope=scope, exclude_order_id=exclude, operation_reference_at=now)
    opposite = broker_orders._automated_kis_opposite_order_boundary_failure(**checks, retry_lineage_proof=None)
    if opposite:
        raise ValueError(opposite.block_reason)
    exposure = broker_orders._evaluate_automated_kis_buy_symbol_exposure_boundary(**checks)
    if exposure:
        raise ValueError(exposure.block_reason)
    daily = broker_orders._evaluate_final_daily_new_buy_notional_boundary(
        **route, settings=settings, db=db, exclude_order_id=exclude, observed_at=now,
    )
    if daily:
        raise ValueError(daily.block_reason)
    volatility = broker_orders._evaluate_final_vol_corr_quantity_boundary(**evidence)
    if volatility:
        raise ValueError(volatility.block_reason)
    if settings.runtime_mode == "live" and row["strategy"] in ("plain", "leveraged"):
        from app.services.four_etf_risk import check_etf_backing, check_etf_risk

        origin = item.risk_context["four_origin"]
        if (origin.get("strategy") != row["strategy"] or item.symbol != command.symbol
                or item.quantity_policy.get("quantity") != command.quantity):
            raise ValueError("native_order_mismatch")
        local = broker_orders._local_capital_reserving_orders(
            settings=settings, db=db, adapter=adapter, execution_scope=scope, side="buy",
            settlement_currency=broker_orders._command_settlement_currency(adapter=adapter, command=command),
            exclude_order_id=exclude,
        )
        if local.indeterminate_order is not None:
            raise ValueError("reservation_scope_indeterminate")
        if command.symbol == "122630":
            sales = broker_orders._local_capital_reserving_orders(
                settings=settings, db=db, adapter=adapter, execution_scope=scope, symbol="069500",
                side="sell", exclude_order_id=exclude, fifo_inventory_scope=True,
            )
            if sales.indeterminate_order is not None:
                raise ValueError("reservation_scope_indeterminate")
            ordinary = next((h for h in snapshot.holdings if h.symbol == "069500"), None)
            if not ordinary or ordinary.sellable_quantity is None:
                raise ValueError("etf_backing_unavailable")
            free = _available_shares(ordinary, snapshot.open_orders, sales.matching_orders)
            check_etf_backing(
                ledger=ledger, snapshot=snapshot, origin=origin, command=command, quote=quote, now=now,
                free=free, local_buys=local.matching_orders,
            )
        check_etf_risk(
            settings=settings, snapshot=snapshot, origin=origin,
            command=command, quote=quote, now=now, local_buys=local.matching_orders,
        )
    else:
        mapping = _mapping.get()
        source = (mapping[2] if mapping and mapping[0]() is snapshot and mapping[1] == now.astimezone(KST).date()
                  else None)
        if source is None and broker_orders._final_market_regime_boundary_applies(
            settings=settings, command=command, plan_item=item,
        ):
            raise ValueError("market_regime_final_evidence_unavailable")
        regime = broker_orders._evaluate_final_market_regime_boundary(
            **route, settings=settings, snapshot=snapshot, snapshot_error=None, evaluated_at=now, db=db,
            execution_scope=scope, current_order_id=exclude, market_evidence=None, four_sector_date=source,
        )
        if regime:
            raise ValueError(regime[0])
    reserved, uncertain = broker_orders._scoped_open_buy_reservation(
        db=db, settings=settings, adapter=adapter, command=command, snapshot=snapshot,
        request_source="kai-four-model", execution_scope=scope, exclude_order_id=exclude,
    )
    if uncertain or not reserved or reserved.broker_unknown_count or reserved.local_unknown_count:
        raise ValueError("buy_reservation_indeterminate")
    cash = (snapshot.available_cash, snapshot.buying_power)
    cost = Decimal(row["quantity"] * row["limit_price"] + row["fee_buffer"])
    if (not all(isinstance(n, Decimal) and n.is_finite() for n in cash)
            or min(cash) < cost + reserved.local_unmatched_notional + reserved.broker_open_notional):
        raise ValueError("buy_capital_reservation")


def _check_sell(db, settings, adapter, command, snapshot, scope, exclude):
    holding = next((h for h in snapshot.holdings if h.symbol == command.symbol), None)
    if not holding or holding.quantity < command.quantity:
        raise ValueError("insufficient_position")
    orders = [o for o in snapshot.open_orders if o.symbol == command.symbol]
    local = {}
    for side in ("buy", "sell"):
        selection = broker_orders._local_capital_reserving_orders(
            settings=settings, db=db, adapter=adapter, execution_scope=scope, symbol=command.symbol,
            side=side, exclude_order_id=exclude, fifo_inventory_scope=True,
        )
        if selection.indeterminate_order is not None:
            raise ValueError("reservation_scope_indeterminate")
        local[side] = selection.matching_orders
    for buy in (*local["buy"], *(o for o in orders if o.side == "buy")):
        if (not isinstance(buy.limit_price, Decimal) or not buy.limit_price.is_finite()
                or not 0 < buy.limit_price < command.limit_price):
            raise ValueError("opposite_order_conflict")

    if _available_shares(holding, orders, local["sell"]) < command.quantity:
        raise ValueError("insufficient_unreserved_position")


def _available_shares(holding, orders, local_sales):
    # KIS sellable quantity is net of broker reservations. Only subtract
    # unacknowledged local sales again, including those routed via NXT/SOR.
    sales = [o for o in orders if o.symbol == holding.symbol and o.side == "sell"]
    broker_free = holding.quantity - sum(o.remaining_quantity for o in sales)
    if holding.sellable_quantity is not None:
        if type(holding.sellable_quantity) is not int or not 0 <= holding.sellable_quantity <= holding.quantity:
            raise ValueError("invalid_sellable_position")
        broker_free = min(broker_free, holding.sellable_quantity)
    for order in local_sales:
        if any(broker_orders._same_order_identity(local=order, snapshot=sale) for sale in sales):
            continue
        if not _positive(order.quantity):
            raise ValueError("sell_reservation_unknown")
        broker_free -= order.quantity
    return broker_free


def check_final_risk(
    *, db: Session, settings: Settings, adapter: BrokerAdapter, item: ExecutionPlanItem,
    row: dict, command: PlaceOrderRequest, now: datetime, snapshot: BrokerAccountSnapshot, quote: dict, ledger=None,
) -> None:
    """Run in the account transaction immediately before the order handoff."""
    state = db.get(RuntimeControlState, RUNTIME_CONTROL_ID, populate_existing=True)
    if not state or state.mode != settings.runtime_mode:
        raise ValueError("runtime_control_unavailable")
    state = broker_orders._lock_runtime_control_for_broker_boundary(db=db, control_state=state)
    if not isinstance(now, datetime) or now.utcoffset() is None:
        raise ValueError("clock_unavailable")
    if settings.runtime_mode == "live":
        now = datetime.now(UTC)
    reason = (
        market_scoped_automated_buy_submission_block_reason(
            state, settings=settings, provider="kis", asset_class="stock", exchange="KRX",
            symbol=command.symbol, plan_item=item, db=db, now=now,
        ) if command.side == "buy" else automated_order_submission_block_reason(state)
    )
    if reason:
        raise ValueError(reason)
    try:
        _check_quote(row, command, quote, now)
    except (KeyError, TypeError, AttributeError, OverflowError, ValueError):
        raise ValueError("invalid_final_quote") from None
    try:
        scope = _check_account(settings, adapter, item, command, row, snapshot, now)
        exclude = next((o.id for o in item.broker_orders if o.idempotency_key == command.idempotency_key
                        and o.status == "submission_pending" and not o.broker_order_id), None)
        if command.side == "buy":
            _check_buy(db, settings, adapter, item, row, command, now, snapshot, scope, exclude, quote, ledger)
        else:
            _check_sell(db, settings, adapter, command, snapshot, scope, exclude)
    except (KeyError, TypeError, AttributeError, ArithmeticError):
        raise ValueError("invalid_account_evidence") from None
