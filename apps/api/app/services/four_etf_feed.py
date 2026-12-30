"""Collect exchange-stamped ETF quotes for one pinned Core delta. No submission authority."""

import logging
import os
import stat
import time
from datetime import date, datetime, timedelta
from pathlib import Path

from app.broker.base import BrokerAdapterError
from app.core.krx_hours import is_regular, regular_open
from app.services.four_authority import _directory
from app.services.four_etf_quote import BENCHMARKS, read_etf_quote
from app.services.four_etf_risk import prepare_etf_risk
from app.services.four_execution import _positive
from app.services.four_gateway import FourGateway, prepare_four_snapshot, read_four_book
from app.services.four_origin import _check, _deadline, _digest
from app.services.four_publisher import FourPublisher, _frozen

_LAST_POLL: dict[Path, tuple[str, float]] = {}
_BUY_EVIDENCE_ERRORS = (BrokerAdapterError, OSError, ValueError, TypeError, LookupError, AttributeError, ArithmeticError)


def _window(now: datetime) -> str | None:
    if is_regular(now):
        if now < regular_open(now.date()) + timedelta(minutes=1):
            return "open"
        if now.hour == 15 and now.minute >= 20:
            return "close"
    return None


def tick(gateway: FourGateway, *, inbox: Path) -> str | None:
    """Publish at most one eligible model leg, then wait for a new inventory snapshot."""
    now = gateway._now()
    window = _window(now)
    if not window or gateway.issuer.authority.settings.automation_enabled is not True:
        return None
    policy, pin = gateway.issuer._read_policy("etf")
    if policy.get("auto_publish") is not True or policy.get("session") != str(now.date()):
        return None
    _check(policy.get("inbox") == str(inbox) and inbox.resolve() == inbox and policy["strategies"]
           and set(policy["strategies"]) <= {"plain", "leveraged"}, "invalid_etf_feed_policy")
    lane = policy["strategies"][0]
    route = gateway._route(lane)
    funding = route.ledger.require_family("etf", session=now.date())
    _check(gateway.issuer._policy("etf", funding, lane, now)[1] == pin, "changed_issuer_policy")
    with _directory(inbox) as directory:
        _check(stat.S_IMODE(os.fstat(directory).st_mode) == 0o700, "private_inbox_required")
        if any(name.endswith(".json") for name in os.listdir(directory)):
            return None
    if route.ledger.active():
        return None
    _, _, _, plan = _frozen(policy)
    inventory = (route.ledger.etf_inventory() if route.settings.runtime_mode == "live" else
                 route.ledger.etf_inventory(now=now, first_session=date.fromisoformat(plan["first_session"])))
    _check(plan["executable"] is False and plan["first_session"] == inventory["first_session"],
           "invalid_etf_start")
    # Only throttle polling. Each order still needs fresh inventory and signed evidence.
    state = _digest([pin, window, inventory["inventory"]])
    previous, until = _LAST_POLL.get(inbox, ("", 0.0))
    if previous == state and time.monotonic() < until:
        return None
    _LAST_POLL[inbox] = state, time.monotonic() + 15
    adapter, token = gateway._transport(route)
    _check(adapter.is_krx_trading_day(token, market_date=now.date()) is True, "krx_session_unverified")
    snapshot = prepare_four_snapshot(gateway, adapter, token)
    allow_buys = True
    if adapter.settings.runtime_mode == "live":
        # A missing benchmark invalidates the whole buy context. Still plan reductions.
        try:
            proofs = {code: read_etf_quote(adapter, token, code) for code in BENCHMARKS}
        except _BUY_EVIDENCE_ERRORS:
            proofs = {}
        try:
            allow_buys = prepare_etf_risk(adapter.settings, snapshot, proofs, gateway._now()) is True
        except _BUY_EVIDENCE_ERRORS:
            allow_buys = False
        if not allow_buys:
            logging.getLogger(__name__).warning("four_etf_feed reason=buy_evidence_unavailable")
    quotes = {}
    for symbol in BENCHMARKS:
        book = read_four_book(adapter, token, symbol)
        _check(_positive(book["bid"], book["ask"], book["bid_size"], book["ask_size"])
               and book["ask"] >= book["bid"] and not book["ask"] % 5 and not book["bid"] % 5,
               "invalid_etf_book")
        quotes[symbol] = {"bid": book["bid"], "ask": book["ask"], "as_of": book["observed_at"]}
    end = gateway._now()
    for quote in quotes.values():
        stamp = _deadline(quote["as_of"])
        _check(_window(end) == _window(stamp) == window and stamp.date() == now.date()
               and timedelta(0) <= end - stamp < timedelta(seconds=5), "stale_etf_book")
    return FourPublisher(gateway.issuer, inbox).dual_handoff(
        window=window, quotes=quotes, expected_pin=pin, allow_buys=allow_buys,
    )
