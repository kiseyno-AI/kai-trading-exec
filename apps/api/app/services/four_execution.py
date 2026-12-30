"""Bounded reservations and fill attribution for the four domestic books.

Only validated internal planner outputs enter this module. A reservation is
not a broker instruction. Operate on one strategy-owned lot at a time.
"""

import re
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Protocol

from app.core.krx_hours import KST, is_regular, regular_open
from app.services.four_ledger import FourLedger


def _require(ok, reason):
    if not ok:
        raise ValueError(reason)


def _local(now):
    _require(now.utcoffset() is not None, "missing time zone")
    local = now.astimezone(KST)
    _require(is_regular(local), "outside KRX hours")
    return local


def _deadline(value):
    at = datetime.fromisoformat(value)
    _require(at.utcoffset() is not None, "missing deadline zone")
    return at.astimezone(KST)


def _stamp(value):
    return _local(_deadline(value))


def _positive(*values):
    return all(type(n) is int and n > 0 for n in values)


def _check_book(book, symbol, now):
    bid, ask = book["bid"], book["ask"]
    stamp = _stamp(book["observed_at"])
    _require(
        book["symbol"] == symbol
        and book["halted"] is False
        and _positive(bid, ask, book["bid_size"], book["ask_size"])
        and bid < ask
        and 0 <= (now - stamp).total_seconds() < 3,
        "ineligible stock book",
    )


def reserve_entry(
    ledger: FourLedger, candidate: dict, book: dict, *, now: datetime
) -> dict:
    local = _local(now)
    day = local.date()
    age = local - regular_open(day)
    strategy, symbol = candidate["strategy"], candidate["symbol"]
    _check_book(book, symbol, local)
    deadline = _stamp(candidate["expires_at"])
    _require(
        strategy in ("short", "signal")
        and candidate["session"] == day.isoformat()
        and candidate["executable"] is False
        and candidate["status"] == "candidate"
        and timedelta(minutes=6) <= age < timedelta(minutes=15)
        and local < deadline <= _stamp(book["observed_at"]) + timedelta(seconds=3)
        and all(
            re.fullmatch("[a-f0-9]{64}", candidate[k])
            for k in ("review_digest", "watch_digest")
        ),
        "inactive candidate",
    )
    horizon = 3 if strategy == "short" else 20
    end = _stamp(candidate["close_exit_at"])
    _require(
        end.date() > day
        and end.date().isoformat() == candidate["last_session"]
        and end.time() == time(15, 19)
        and candidate["horizon_sessions"] == horizon,
        "inconsistent holding window",
    )
    stop, price, target = (
        candidate[k] for k in ("stop_price", "limit_price", "target_price")
    )
    cost, qty = candidate["cost_per_share_krw"], candidate["quantity"]
    _require(
        _positive(stop, price, target, cost, qty, candidate["expected_net_bps"])
        and qty <= book["ask_size"]
        and price == book["ask"]
        and stop < book["bid"] < price < target
        and cost >= price - book["bid"]
        and price - stop + cost == candidate["risk_per_share_krw"]
        and 5 * (target - price - cost) >= 9 * (price - stop + cost),
        "invalid risk or price",
    )
    key = f"{day}:{strategy}:{symbol}:entry"
    return ledger.reserve(
        key,
        strategy,
        symbol,
        "buy",
        qty,
        price,
        fee_buffer=qty * cost,
        exclusive_entry=True,
        metadata={
            k: candidate[k]
            for k in (
                "session",
                "stop_price",
                "target_price",
                "close_exit_at",
                "expires_at",
                "review_digest",
                "watch_digest",
                "risk_per_share_krw",
            )
        },
    )


class _ExitLedger(Protocol):
    """A preview and a committed reservation must use the same exit calculation."""

    def order(self, key: str) -> dict | None: ...
    def orders(self) -> list[dict]: ...
    def reserve(self, key: str, strategy: str, symbol: str, side: str, quantity: int, limit_price: int,
                *, metadata: dict) -> dict: ...


def reserve_exit(
    ledger: _ExitLedger, parent: str, book: dict, *, now: datetime, amended=False
) -> dict | None:
    local = _local(now)
    entry = ledger.order(parent)
    if entry is None:
        raise ValueError("missing entry")
    _require(
        entry["strategy"] in ("short", "signal")
        and entry["side"] == "buy"
        and entry["filled_qty"] > 0,
        "unowned stock",
    )
    symbol, meta = entry["symbol"], entry["metadata"]
    _check_book(book, symbol, local)
    _require(local.date() >= date.fromisoformat(meta["session"]), "before entry")
    bid = book["bid"]
    if bid <= meta["stop_price"]:
        reason = "stop"
    elif bid >= meta["target_price"]:
        reason = "target"
    elif local >= _deadline(meta["close_exit_at"]):
        reason = "expiry"
    elif amended is True and entry["strategy"] == "signal":
        reason = "amendment"
    else:
        return None
    prior = [r for r in ledger.orders() if r["metadata"].get("parent") == parent]
    if any(r["state"] not in ("filled", "cancelled", "rejected") for r in prior):
        return None
    left = entry["filled_qty"] - sum(r["filled_qty"] for r in prior)
    if left <= 0:
        return None
    return ledger.reserve(
        f"{parent}:exit:{len(prior)}",
        entry["strategy"],
        symbol,
        "sell",
        min(left, book["bid_size"]),
        bid,
        metadata={
            "parent": parent,
            "session": local.date().isoformat(),
            "reason": reason,
            "expires_at": (
                _stamp(book["observed_at"]) + timedelta(seconds=3)
            ).isoformat(),
        },
    )


def reserve_etf(
    ledger: FourLedger,
    proposal: dict,
    *,
    session: str,
    window: str,
    quotes: dict,
    now: datetime,
    fee_buffer: int,
) -> dict:
    local = _local(now)
    day = local.date()
    start = (
        regular_open(day)
        if window == "open"
        else local.replace(hour=15, minute=20, second=0, microsecond=0)
    )
    end = start + timedelta(minutes=1 if window == "open" else 10)
    lane, lot, sym, side = (proposal[k] for k in ("strategy", "lot", "symbol", "side"))
    price, qty = proposal["limit_price"], proposal["quantity"]
    quote = quotes[sym]
    at = _stamp(quote["as_of"])
    _require(
        session == day.isoformat()
        and window in ("open", "close")
        and start <= at <= local < end
        and (local - at).total_seconds() < 5
        and lane in ("plain", "leveraged")
        and _positive(quote["ask"], quote["bid"], price, qty)
        and quote["ask"] >= quote["bid"]
        and price == quote["ask" if side == "buy" else "bid"]
        and price % 5 == 0,
        "invalid ETF leg",
    )
    pair = None
    if lane == "leveraged" and (sym, side) in (("122630", "buy"), ("069500", "sell")):
        # A buy of leverage and a reduction of the ordinary allocation both
        # increase the leveraged share. The older side determines the TTL.
        other = quotes.get("069500" if side == "buy" else "122630")
        if other is None:
            raise ValueError("missing backing quote")
        paired_at = _stamp(other["as_of"])
        _require(
            start <= paired_at <= local
            and (local - paired_at).total_seconds() < 5
            and _positive(other["bid"], other["ask"])
            and other["bid"] <= other["ask"],
            "invalid backing quote",
        )
        pair = (quotes["069500"]["bid"], quotes["122630"]["ask"])
        at = min(at, paired_at)
    key = f"{day}:{window}:{lane}:{lot}:{sym}:{side}"
    return ledger.reserve(
        key,
        lane,
        sym,
        side,
        qty,
        price,
        lot=lot,
        fee_buffer=fee_buffer,
        etf_pair=pair,
        metadata={
            "session": session,
            "window": window,
            "expires_at": min(at + timedelta(seconds=5), end).isoformat(),
        },
    )


def receipt_totals(row: dict, result: dict) -> tuple[int, int, bool]:
    """Check the raw KIS fields before binding a claim or applying a receipt."""
    _require(
        row["broker_id"]
        and result.get("status")
        in ("filled", "partially_filled", "open", "canceled", "rejected", "accepted"),
        "unconfirmed fill",
    )
    day = row["metadata"]["session"].replace("-", "")
    broker_id = result["broker_order_id"]
    raw = result["payload"]["order"]
    filled, remaining = result["filled_quantity"], result["remaining_quantity"]
    terminal = result["status"] in ("canceled", "rejected")
    _require(
        row["broker_id"] == f"{day}:KRX:{broker_id}"
        and raw.get("ord_dt") == day
        and result["symbol"] == row["symbol"] == raw.get("pdno")
        and raw.get("odno") == broker_id
        and raw.get("excg_id_dvsn_cd") == "KRX"
        and result["requested_quantity"] == row["quantity"]
        and raw["sll_buy_dvsn_cd"] == ("02" if row["side"] == "buy" else "01")
        and Decimal(raw["ord_unpr"]) == row["limit_price"]
        and str(raw["tot_ccld_qty"]) == str(filled)
        and type(remaining) is int
        and remaining >= 0
        and (remaining == 0 if terminal else remaining + filled == row["quantity"])
        and (result["status"] == "filled") == (filled == row["quantity"])
        and (result["status"] != "rejected" or filled == 0),
        "mismatched KIS receipt",
    )
    gross = str(raw.get("tot_ccld_amt"))
    _require(re.fullmatch("[0-9]+(?:[.]0+)?", gross), "missing gross amount")
    return filled, int(Decimal(gross)), terminal


def apply_receipt(ledger: FourLedger, key: str, result: dict, *, fees: int | None) -> dict:
    """Use exact KIS cumulative amount. Never estimate from the rounded average."""
    row = ledger.order(key)
    if row is None:
        raise ValueError("missing order")
    filled, gross, terminal = receipt_totals(row, result)
    return ledger.apply(
        key,
        row["broker_id"],
        filled_qty=filled,
        filled_value=gross,
        fees=fees,
        cancelled=terminal,
    )
