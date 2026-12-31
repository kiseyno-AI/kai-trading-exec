"""Read-only stock budget evidence, independent from review signatures and the order path."""

from collections import Counter
from decimal import Decimal

from app.core.krx_hours import KST
from app.services import broker_orders, core_quantity_portfolio_risk
from app.services.account_drawdown_recovery import account_snapshot_freshness_failure
from app.services.four_execution import _check_book, _local, _positive
from app.services.four_ledger import _ACTIVE
from app.services.four_origin import _check
from app.services.portfolio_risk import PortfolioPositionScope
from app.services.position_identity import (
    build_position_identity,
    execution_scope_payload,
)


def _legacy_risk(settings, db, identity, now, holdings, owned):
    scope = PortfolioPositionScope(identity=identity, exchanges=("KRX",))
    positions = core_quantity_portfolio_risk._positions(
        settings=settings, db=db, scope=scope, now=now, ledger_holdings=owned,
    )
    risk = Decimal(0)
    for position in positions:
        symbol, quantity = position["symbol"], position["quantity"]
        _check(symbol in holdings and quantity == holdings[symbol][0], "unverified_legacy_position")
        mark = holdings[symbol][1] / quantity
        for family in position["families"]:
            stop = Decimal(family["stop_loss_price"] or 0)
            risk += family["held_quantity"] * max(0, mark - stop)
    _check(len(positions) == len(holdings), "unverified_legacy_position")
    return risk


def _native_risk(rows, holdings):
    """Consume only shares owned by these two lanes. Treat pending sales as still held."""
    sold = Counter()
    for row in rows:
        _check(row["state"] != "unknown" and (not row["filled_qty"] or row["broker_id"]),
               "unverified_stock_order")
        if row["side"] == "sell" and row["filled_qty"]:
            sold[(row["metadata"]["parent"], row["symbol"], row["strategy"])] += row["filled_qty"]

    risk, active, inventory = 0, [], Counter()
    for row in rows:
        if row["side"] != "buy":
            continue
        symbol = row["symbol"]
        owned = row["filled_qty"] - sold.pop((row["key"], symbol, row["strategy"]), 0)
        _check(owned >= 0, "unverified_stock_sale")
        if owned:
            inventory[symbol] += owned
        if row["state"] in _ACTIVE:
            active.append(row)
            owned += row["quantity"] - row["filled_qty"]
        if owned:
            unit = row["metadata"]["risk_per_share_krw"]
            _check(_positive(unit), "invalid_stock_risk")
            risk += owned * unit
    _check(not sold, "unverified_stock_sale")
    for symbol, quantity in inventory.items():
        # A mixed or stale aggregate cannot prove ownership of the remaining lot.
        _check(holdings.pop(symbol, (0, 0))[0] == quantity, "unverified_stock_holding")
    return risk, active, inventory


def _own_reservation(rows, key, symbol, strategy, day):
    matching = [r for r in rows if r["key"] == key]
    _check(key == f"{day}:{strategy}:{symbol}:entry" and len(matching) == 1, "unverified_review_exclusion")
    row = matching[0]
    _check(row["strategy"] == strategy and row["symbol"] == symbol and row["side"] == "buy"
           and row["metadata"]["session"] == str(day) and row["state"] in {"reserved", "unknown"}
           and not row["broker_id"] and row["filled_qty"] == row["filled_value"] == row["fees"] == 0,
           "unverified_review_exclusion")
    return row


def _reservations(settings, db, identity, adapter, snapshot, symbol, active, own):
    selected = broker_orders._local_capital_reserving_orders(
        settings=settings, db=db, adapter=adapter, side="buy", settlement_currency="KRW",
        execution_scope=execution_scope_payload(identity=identity, venue="KRX", asset_class="stock"),
    )
    _check(selected.indeterminate_order is None, "unverified_review_reservations")

    orders = selected.matching_orders
    if own:
        journal = [o for o in orders if o.idempotency_key == own["key"]]
        if own["state"] == "unknown":
            _check(len(journal) == 1 and journal[0].status == "submission_pending"
                   and not journal[0].broker_order_id and not journal[0].submitted_at and not journal[0].fills
                   and journal[0].symbol == symbol and journal[0].quantity == own["quantity"]
                   and journal[0].limit_price == own["limit_price"], "unverified_review_exclusion")
            orders = tuple(o for o in orders if o.id != journal[0].id)
        else:
            _check(not journal, "unverified_review_exclusion")

    def notional(target=None):
        local = tuple(row for row in orders if target is None or row.symbol == target)
        total = broker_orders._resolve_open_buy_reservations(snapshot=snapshot, local_orders=local, symbol=target)
        _check(not total.broker_unknown_count and not total.local_unknown_count, "unverified_review_reservations")
        return total.broker_open_notional + total.local_unmatched_notional

    total, target = notional(), notional(symbol)
    external, external_target = total, target
    for row in active:
        left = row["quantity"] - row["filled_qty"]
        amount = left * row["limit_price"]
        if row["state"] == "reserved":
            # Not yet submitted. Only the ledger knows this commitment.
            total += amount
            if row["symbol"] == symbol:
                target += amount
        else:
            # Match by broker identity, never by symbol alone. A broker receipt
            # and a local journal for the same order already count once above.
            day = snapshot.observed_at.astimezone(KST).date()
            prefix = f"{day:%Y%m%d}:KRX:"
            number = (row["broker_id"] or "").removeprefix(prefix)
            matched = [o for o in snapshot.open_orders if o.broker_order_id == number]
            local = [o for o in orders if o.idempotency_key == row["key"]]
            _check(row["metadata"]["session"] == day.isoformat() and row["broker_id"] == prefix + number
                   and len(local) == len(matched) == 1 and local[0].broker_order_id == number
                   and local[0].symbol == row["symbol"] and matched[0].side == "buy"
                   and matched[0].symbol == row["symbol"] and matched[0].limit_price == row["limit_price"]
                   and broker_orders._snapshot_open_order_remaining_quantity(matched[0]) == left,
                   "unverified_native_reservation")
            external -= amount
            if row["symbol"] == symbol:
                external_target -= amount
        total += max(0, row["fee_buffer"] - row["fees"])
    _check(external_target == 0, "existing_external_exposure")
    _check(external >= 0, "unverified_review_reservations")
    return total, target, external


def review_limits(settings, adapter, snapshot, ledger, *, symbol, strategy, quote, now, db, exclude_key=None) -> dict:
    """Check one candidate at review and again under both pre-send account locks."""
    local = _local(now)
    _check_book(quote, symbol, local)
    money = snapshot.available_cash, snapshot.buying_power, snapshot.total_asset_value
    _check(strategy in ("short", "signal") and adapter.provider == "kis"
           and all(isinstance(x, Decimal) and x.is_finite() and x > 0 for x in money)
           and snapshot.holdings_complete and snapshot.open_orders_complete
           and not account_snapshot_freshness_failure(settings=settings, observed_at=snapshot.observed_at,
                                                      now=now), "unverified_review_account")
    equity = int(snapshot.total_asset_value)
    lane = ledger.snapshot(strategy)
    rows, available, own = ledger.orders(), lane["available"], None
    if exclude_key is not None:
        own = _own_reservation(rows, exclude_key, symbol, strategy, local.date())
        rows = [row for row in rows if row is not own]
        # Restore only the exact cash this unsent buy locked, including its fee buffer.
        restored = own["quantity"] * own["limit_price"] + own["fee_buffer"]
        _check(0 < restored <= lane["reserved"] and not lane["quarantined"], "unverified_review_exclusion")
        available += restored
    identity = build_position_identity(settings=settings, provider="kis", exchange="KRX")
    holdings = {}
    for holding in snapshot.holdings:
        if holding.quantity == 0:
            continue
        mark = broker_orders._holding_current_market_value(holding)
        _check(holding.symbol not in holdings and _positive(holding.quantity) and mark and mark > 0,
               "unverified_stock_holding")
        holdings[holding.symbol] = (holding.quantity, mark)
    held, value = holdings.get(symbol, (0, 0))
    native, active, owned = _native_risk(rows, holdings)
    reserved, pending, external = _reservations(settings, db, identity, adapter, snapshot, symbol, active, own)
    # Broker-only purchases have no proven protective stop. Charge their full notional.
    risk = native + external + _legacy_risk(settings, db, identity, now, holdings, owned)
    # Do not create mixed ownership that would make future reconciliation ambiguous.
    _check(symbol not in holdings, "existing_external_exposure")
    risk_cap = equity * min(Decimal("0.015"), settings.exec_agent_max_trade_risk_pct)
    cap = min(
        equity * 30 // 100, settings.exec_agent_max_symbol_budget,
        equity * settings.exec_agent_max_position_allocation_pct,
        equity * settings.exec_agent_max_symbol_exposure_pct,
        equity * settings.exec_agent_max_symbol_total_exposure_pct,
    )
    limits = {
        "lane_cash_krw": min(available, int(min(money[:2]) - reserved)),
        "account_equity_krw": equity,
        "risk_left_krw": int(risk_cap - risk),
        "symbol_room_krw": int(cap - pending - max(held * quote["ask"], value)),
    }
    _check(not lane["quarantined"] and _positive(*limits.values()), "stock_budget_exhausted")
    return limits
