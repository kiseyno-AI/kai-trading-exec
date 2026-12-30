"""One signed stock proposal per tick. No submissions, account mutations or blanket review."""

import hmac
import json
import logging
import os
import re
import subprocess
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path

from app.broker.base import BrokerAccountSnapshot, BrokerAdapterError
from app.broker.kis import _mask_account
from app.core.krx_hours import is_regular, regular_open
from app.services.account_drawdown_recovery import account_snapshot_freshness_failure
from app.services.execution_account_route import configured_kis_account_reference
from app.services.execution_semantics import is_canonical_krx_short_code
from app.services.four_account import four_key
from app.services.four_authority import _directory, _exists, _read, _write_once
from app.services.four_execution import _positive, reserve_exit
from app.services.four_funding import _unique
from app.services.four_gateway import FourGateway, prepare_four_snapshot, read_four_book
from app.services.four_issuer import _Draft
from app.services.four_origin import _check, _deadline, _digest
from app.services.four_publisher import FourPublisher, _ENV, _python, _release


_LOG = logging.getLogger(__name__)


def _rotate(items, now):
    # Match the 15-second producer cadence. A bad symbol cannot monopolize the next pass.
    start = int(now.timestamp() // 15) % len(items) if items else 0
    return items[start:] + items[:start]


def _account(gateway, route):
    adapter, token = gateway._transport(route)
    settings = route.settings
    now = gateway._now()
    _check(adapter.provider == "kis" and (adapter.settings == settings or (
               settings.runtime_mode == "mock"
               and configured_kis_account_reference(adapter.settings) == configured_kis_account_reference(settings)))
           and adapter.is_krx_trading_day(token, market_date=now.date()) is True, "stock_route_unavailable")
    snapshot = prepare_four_snapshot(gateway, adapter, token)
    _check(isinstance(snapshot, BrokerAccountSnapshot) and snapshot.source == "kis:account_snapshot"
           and snapshot.open_orders_complete is True and snapshot.holdings_complete is True
           and not snapshot.payload.get("open_orders_error") and not snapshot.payload.get("open_orders_errors")
           and snapshot.payload.get("account_number_masked") == _mask_account(settings.kis_account_number)
           and snapshot.diagnostics.get("requested_exchange", "KRX") == "KRX"
           and not account_snapshot_freshness_failure(settings=settings, observed_at=snapshot.observed_at,
                                                      now=gateway._now()), "stock_snapshot_unverified")
    return adapter, token, snapshot


def _held(rows, lanes):
    for parent in rows:
        if parent["side"] != "buy" or parent["strategy"] not in lanes or not parent["broker_id"]:
            continue
        sales = [r for r in rows if r["metadata"].get("parent") == parent["key"]]
        if (all(r["state"] in ("filled", "cancelled", "rejected") for r in sales)
                and parent["filled_qty"] > sum(r["filled_qty"] for r in sales)):
            yield parent


def _reviews(issuer, policy, now):
    if "review_key_sha256" not in policy:
        return []
    with _directory(issuer.policy_path.parent) as directory:
        if not _exists(directory, "reviews.json"):
            return []
        secret = _read(directory, "review.key", 32)
        raw = _read(directory, "reviews.json", 65536)
    with _directory(issuer.authority.key_path.parent) as directory:
        approval_key = _read(directory, issuer.authority.key_path.name, 32)
    _check(len(secret) == 32 and secret not in (four_key(issuer.authority.settings), approval_key)
           and sha256(secret).hexdigest() != policy["model_key_sha256"]
           and hmac.compare_digest(policy["review_key_sha256"], sha256(secret).hexdigest()), "invalid_review_key")
    record = json.loads(raw, object_pairs_hook=_unique)
    signature = record.pop("signature", "")
    data = json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    expected = hmac.digest(secret, b"kai:four-stock-reviews:v1\0" + data, "sha256").hex()
    expires = _deadline(record["expires_at"])
    _check(hmac.compare_digest(expected, signature)
           and record["schema_version"] == "four_stock_reviews.v1"
           and all(record[k] == policy[k] for k in ("mode", "account_scope", "session"))
           and now < expires and expires.date() == now.date(),
           "invalid_stock_review")
    items = record["items"]
    _check(isinstance(items, list) and len({(r["strategy"], r["symbol"]) for r in items}) == len(items),
           "ambiguous_stock_review")
    return [r for r in items if r["strategy"] in policy["strategies"] and r["review_status"] == "approved"
            and r["hold"] is False and is_canonical_krx_short_code(r["symbol"])
            and all(re.fullmatch("[a-f0-9]{64}", r[k]) for k in ("watch_digest", "review_digest"))
            and _positive(r["risk_left_krw"], r["symbol_room_krw"])]


# The trusted Core provider owns URL selection, response bounds and credentials.
_DART = """
import asyncio, json, sys
from app.internal.stock_candidates import _disclosures
from app.krx_archive.access import now
args = json.load(sys.stdin)
start = now()
page = asyncio.run(_disclosures(*args))
print(json.dumps(dict(disclosure_page=page, disclosure_started_at=start.isoformat(),
                      disclosure_checked_at=now().isoformat()), allow_nan=False))
"""


def _disclosure(policy, ready):
    secret = os.environ.get("KAI_EXEC_FOUR_DART_API_KEY")
    _check(secret and re.fullmatch("[0-9]{8}", ready["corp_code"]), "disclosure_unavailable")
    query = [ready["corp_code"], ready["source_day"].replace("-", ""), ready["session"].replace("-", "")]
    result = subprocess.run(
        [*_python(), "-c", _DART], cwd=_release(policy, stock=True), env={**_ENV, "DART_API_KEY": secret},
        input=json.dumps(query).encode(), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=5,
    )
    _check(result.returncode == 0 and secret.encode() not in result.stdout, "disclosure_unavailable")
    return json.loads(result.stdout, object_pairs_hook=_unique)


def _limits(snapshot, ledger, review, quote):
    money = snapshot.available_cash, snapshot.buying_power, snapshot.total_asset_value
    _check(all(isinstance(x, Decimal) and x.is_finite() and x > 0 for x in money), "invalid_stock_cash")
    equity = int(snapshot.total_asset_value)
    held = sum(h.quantity for h in snapshot.holdings if h.symbol == review["symbol"])
    reserved = 0
    risk = 0
    rows = ledger.orders()
    for row in rows:
        if row["side"] != "buy":
            continue
        active = row["state"] in {"reserved", "partial", "bound", "unknown"}
        shares = row["quantity"] if active else row["filled_qty"]
        sold = sum(r["filled_qty"] for r in rows if r["metadata"].get("parent") == row["key"]
                   and r["side"] == "sell" and r["broker_id"] and r["strategy"] == row["strategy"]
                   and r["symbol"] == row["symbol"])
        _check(0 <= sold <= row["filled_qty"], "inconsistent_stock_inventory")
        risk += (shares - sold) * row["metadata"]["risk_per_share_krw"]
        if active and row["symbol"] == review["symbol"]:
            reserved += (shares - row["filled_qty"]) * row["limit_price"]
    lane = ledger.snapshot(review["strategy"])
    limits = {
        "lane_cash_krw": min(lane["available"], int(min(money[:2]))), "account_equity_krw": equity,
        "risk_left_krw": min(review["risk_left_krw"], equity * 15 // 1000 - risk),
        "symbol_room_krw": min(review["symbol_room_krw"], equity * 30 // 100 - held * quote["ask"] - reserved),
    }
    _check(not lane["quarantined"] and _positive(*limits.values()), "stock_budget_exhausted")
    return limits


def _entry(gateway, publisher, policy, pin, route):
    issuer = gateway.issuer
    now = gateway._now()
    for review in _rotate(_reviews(issuer, policy, now), now):
        symbol, lane = review["symbol"], review["strategy"]
        key = f"{policy['session']}:{lane}:{symbol}:entry"
        marker = ".stock-attempt-" + _digest([key, review["watch_digest"]])
        with _directory(issuer.policy_path.parent) as directory:
            if _exists(directory, marker) or route.ledger.order(key):
                continue

        def fresh(ready):
            _check(ready["session"] == policy["session"] and all(ready[k] == review[k] for k in (
                "symbol", "strategy", "watch_digest", "review_digest",
            )), "changed_stock_review")
            adapter, token, snapshot = _account(gateway, route)
            _check(not adapter.krx_entry_block_reason(token, symbol=symbol, market_date=gateway._now().date()),
                   "krx_symbol_restricted")
            if route.settings.runtime_mode == "live":
                from app.services.four_final_checks import warm_four_risk

                ready_risk = warm_four_risk(
                    adapter.settings, symbol, gateway._now(), snapshot, adapter=adapter, token=token,
                )
                _check(ready_risk is not False, "stock_risk_not_ready")
            # Consume a watch once, even if the provider refuses or Core holds the candidate.
            with _directory(issuer.policy_path.parent) as directory:
                _write_once(directory, marker, b"")
            disclosure = _disclosure(policy, ready)
            quote = read_four_book(adapter, token, symbol)
            now = gateway._now()
            _check(review in _reviews(issuer, policy, now)
                   and not account_snapshot_freshness_failure(observed_at=snapshot.observed_at, now=now,
                                                              settings=route.settings), "stock_review_unavailable")
            return {
                **{k: policy[k] for k in ("mode", "session", "account_scope")},
                **{k: review[k] for k in ("strategy", "symbol", "watch_digest", "review_digest", "review_status", "hold")},
                "limits": _limits(snapshot, route.ledger, review, quote), "book": quote, **disclosure,
            }

        return publisher.stock_handoff(strategy=lane, symbol=symbol, snapshot=fresh, expected_pin=pin)
    return None


def tick(gateway: FourGateway, *, inbox: Path) -> str | None:
    """Publish at most one verified trigger, prioritizing exits from settled stock lots."""
    now = gateway._now()
    issuer = gateway.issuer
    if not is_regular(now) or not issuer.authority.settings.automation_enabled:
        return None
    policy, pin = issuer._read_policy("stock")
    if policy.get("auto_publish") is not True:
        return None
    lanes = policy["strategies"]
    _check(lanes and lanes[0] in ("short", "signal") and str(inbox) == policy.get("inbox"), "invalid_feed_policy")
    route = gateway._route(lanes[0])
    funding = route.ledger.require_family("stock", session=now.date())
    _check(issuer._policy("stock", funding, lanes[0], now, protective_exit=True)[1] == pin, "changed_issuer_policy")
    with _directory(inbox) as directory:
        if any(name.endswith(".json") for name in os.listdir(directory)):
            return None
    publisher = FourPublisher(issuer, inbox)
    rows = route.ledger.orders()
    parents = list(_held(rows, lanes))
    if parents:
        adapter, token, snapshot = _account(gateway, route)
        quotes: dict[str, dict | None] = {}
        for parent in _rotate(parents, now):
            symbol = parent["symbol"]
            try:
                if symbol not in quotes:
                    if len(quotes) >= 5:
                        continue
                    quotes[symbol] = None
                    quotes[symbol] = read_four_book(adapter, token, symbol)
                quote = quotes[symbol]
                if quote is None:
                    continue
                sale = reserve_exit(_Draft(rows, None), parent["key"], quote, now=gateway._now())
                if sale is None:
                    continue
                held = [h for h in snapshot.holdings if h.symbol == symbol]
                _check(len(held) == 1 and held[0].quantity >= sale["quantity"], "stock_position_mismatch")
            except (BrokerAdapterError, OSError, ValueError, TypeError, LookupError, AttributeError):
                _LOG.warning("four_stock_position_unavailable")
                continue
            return publisher.exit(parent=parent["key"], book=quote, expected_pin=pin)
    if (policy["session"] == str(now.date())
            and timedelta(minutes=6) <= now - regular_open(now.date()) < timedelta(minutes=15)):
        return _entry(gateway, publisher, policy, pin, route)
    return None
