"""One short-lived stock hypothesis review. It cannot reserve funds or issue orders."""

import hmac
import json
from datetime import timedelta
from hashlib import sha256

from sqlalchemy import text

from app.core.krx_hours import in_stock_review_window, is_regular, regular_open
from app.services.four_account import four_account_scope, four_key
from app.services.four_authority import _directory, _exists, _read, _write_once
from app.services.four_execution import _check_book, _positive
from app.services.four_funding import _unique
from app.services.four_ledger import FourLedger
from app.services.four_origin import _check, _deadline, _digest

_DOMAIN = b"kai:independent-stock-review:v1\0"


def independent(policy):
    if "auto_review" not in policy:
        return False
    _check(policy["auto_review"] == "independent_v1" and policy.get("auto_publish") is True,
           "unsupported_stock_reviewer")
    return True


def _key(issuer, policy, directory):
    _check(not _exists(directory, "reviews.json"), "manual_review_present")
    secret = _read(directory, "auto-review.key", 32)
    with _directory(issuer.authority.key_path.parent) as root:
        authority = _read(root, issuer.authority.key_path.name, 32)
    pin = sha256(secret).hexdigest()
    _check(len(secret) == 32 and secret not in (authority, four_key(issuer.authority.settings))
           and hmac.compare_digest(pin, policy["auto_review_key_sha256"])
           and pin not in (policy["model_key_sha256"], policy["review_key_sha256"]), "invalid_auto_review_key")
    return secret


def _evidence(issuer, policy, request, now, rows, observed):
    settings = issuer.authority.settings
    symbol, strategy = request["symbol"], request["strategy"]
    current, pin = issuer._read_policy("stock")
    _check(current == policy and independent(current) and settings.automation_enabled
           and is_regular(now) and in_stock_review_window(now)
           and request["session"] == policy["session"] == str(now.date())
           and request["mode"] == policy["mode"] == settings.runtime_mode
           and request["account_scope"] == policy["account_scope"] == four_account_scope(settings)
           and strategy in policy["strategies"] and strategy in ("short", "signal")
           and request["review_status"] == "approved" and request["hold"] is False, "inactive_auto_review")
    _check_book(request["book"], symbol, now)
    start = _deadline(request["disclosure_started_at"])
    balance_at = _deadline(observed)
    _check(balance_at <= now, "unverified_review_account")
    expires = min(balance_at + timedelta(seconds=15), start + timedelta(seconds=3),
                  _deadline(request["book"]["observed_at"]) + timedelta(seconds=3),
                  regular_open(now.date()) + timedelta(minutes=15))
    _check(start <= _deadline(request["disclosure_checked_at"]) <= now < expires, "stale_auto_review")
    key = f"{request['session']}:{strategy}:{symbol}:entry"
    # The same reservation is rechecked after its own claim changes state. Every other change invalidates it.
    return {
        "balance_at": observed, "key": key, "expires_at": expires.isoformat(), "policy": pin, "request": _digest(request),
        "watch": request["watch_digest"], "review": request["review_digest"], "limits": request["limits"],
        "other_orders": _digest([row for row in rows if row["key"] != key]),
    }


def _signature(secret, evidence):
    return hmac.digest(secret, _DOMAIN + _digest(evidence).encode(), "sha256").hex()


def authorize(gateway, route, policy, inspected, ready, adapter, snapshot, quote, disclosure, session_factory):
    """Recompute the caps against this account. Core still checks amendments and economics."""
    from app.services.four_review_limits import review_limits

    issuer = gateway.issuer
    ledger = route.ledger
    before = ledger.orders()
    now = gateway._now()
    _check_book(quote, ready["symbol"], now)
    _check(ready["status"] == "review_required" and ready["executable"] is False
           and all(ready[k] == inspected[k] for k in ("strategy", "symbol", "watch_digest", "review_digest"))
           and ready["session"] == str(now.date()) == policy["session"]
           and set(disclosure) == {"disclosure_started_at", "disclosure_checked_at", "disclosure_page"}
           and isinstance(disclosure["disclosure_page"], dict)
           and snapshot.observed_at is not None and 0 <= (now - snapshot.observed_at).total_seconds() < 15,
           "unverified_auto_inputs")
    with session_factory() as db:
        if db.get_bind().dialect.name == "postgresql":
            db.execute(text("SET TRANSACTION READ ONLY"))
            db.execute(text("SET LOCAL statement_timeout = '1000ms'"))
        limits = review_limits(route.settings, adapter, snapshot, ledger, symbol=ready["symbol"],
                               strategy=ready["strategy"], quote=quote, now=now, db=db)
    _check(_positive(*limits.values()), "stock_budget_exhausted")
    request = {
        **{k: policy[k] for k in ("mode", "session", "account_scope")},
        **{k: ready[k] for k in ("strategy", "symbol", "watch_digest", "review_digest")},
        "limits": limits, "book": quote, **disclosure, "review_status": "approved", "hold": False,
    }
    data = _evidence(issuer, policy, request, gateway._now(), before, snapshot.observed_at.isoformat())
    _check(not ledger.order(data["key"]) and before == ledger.orders(), "changed_review_inventory")
    with _directory(issuer.policy_path.parent) as directory:
        secret = _key(issuer, policy, directory)
        record = {"evidence": data, "signature": _signature(secret, data)}
        _write_once(directory, "review-" + data["request"] + ".json", json.dumps(record, allow_nan=False).encode())
    return request


def verify(issuer, policy, request, now):
    ledger = FourLedger(issuer.ledger_path, mode=policy["mode"], account_scope=policy["account_scope"])
    name = "review-" + _digest(request) + ".json"
    with _directory(issuer.policy_path.parent) as directory:
        secret = _key(issuer, policy, directory)
        _check(not _exists(directory, name + ".revoked"), "revoked_stock_review")
        record = json.loads(_read(directory, name, 4096), object_pairs_hook=_unique)
    data = _evidence(issuer, policy, request, now, ledger.orders(), record["evidence"]["balance_at"])
    _check(record["evidence"] == data and hmac.compare_digest(_signature(secret, data), record["signature"]),
           "changed_stock_review")
