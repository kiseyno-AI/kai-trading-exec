"""Inspect today's sealed stock watches offline. Never publish or authorize orders."""

import argparse
import json
import os
import re
import subprocess
import sys
from datetime import datetime
from pathlib import Path

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "apps/api"))

from app.core.config import load_settings
from app.core.krx_hours import KST, closed_day, in_stock_review_window
from app.services.execution_semantics import KRX_SHORT_CODE_PATTERN
from app.services.four_account import four_account_scope
from app.services.four_authority import FourAuthority, _directory, _read
from app.services.four_issuer import FourIssuer, _verify_stock_reviews
from app.services.four_origin import _check
from app.services.four_publisher import _ENV, _command, _packet, _release

_DIGESTS = ("watch_digest", "review_digest")


def _session():
    now = datetime.now(KST)
    _check(not closed_day(now.date()), "closed")
    _check(in_stock_review_window(now), "outside_slot")
    return str(now.date())


def _inspect(policy):
    root = Path(policy["stock_root"])
    with _directory(root):
        _check(root.resolve() == root, "unsafe_stock_root")
    result = subprocess.run(
        [*_command("app.internal.stock_handoff"), "--root", str(root), "--inspect"],
        cwd=_release(policy, stock=True), env=_ENV, stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=15, check=False,
    )
    packet = _packet(result.stdout)
    if packet["status"] == "hold":
        _check(result.returncode == 3 and packet["reason"] in {
            "closed", "outside_slot", "unverified_watch", "session_unverified", "no_verified_long_view",
        }, "invalid_hold")
    else:
        _check(result.returncode == 0 and packet["status"] == "review_required"
               and isinstance(packet["items"], list) and isinstance(packet["held"], list), "invalid_inspection")

    seen = set()

    def identity(row):
        lane, symbol = row["strategy"], row["symbol"]
        _check(lane in ("short", "signal") and KRX_SHORT_CODE_PATTERN.fullmatch(symbol)
               and (lane, symbol) not in seen, "invalid_stock_identity")
        seen.add((lane, symbol))
        return {"strategy": lane, "symbol": symbol}

    held = [identity(row) for row in packet.get("held", []) if row["strategy"] in policy["strategies"]]
    if packet["status"] == "hold":
        return {"status": "hold", "reason": packet["reason"], "held": held}
    items = []
    for row in packet["items"]:
        entry = identity(row)
        _check(row["status"] == "review_required" and row["executable"] is False
               and row["session"] == policy["session"]
               and all(re.fullmatch("[0-9a-f]{64}", row[k]) for k in _DIGESTS), "invalid_review")
        if row["strategy"] in policy["strategies"]:
            items.append({**entry, **{k: row[k] for k in _DIGESTS}})
    _check(len({r["watch_digest"] for r in items}) == 1, "missing_or_ambiguous_watch")
    return {"status": "review_required", "session": policy["session"], "items": items, "held": held}


def _match(issuer, policy, path, items):
    folder = issuer.policy_path.parent
    _check(path.resolve(strict=True) == path and path != folder / "reviews.json", "staged_file_required")
    with _directory(path.parent) as directory:
        raw = _read(directory, path.name, 65536)
    with _directory(folder) as directory:
        secret = _read(directory, "review.key", 32)
    record, approved = _verify_stock_reviews(issuer, policy, datetime.now(KST), secret, raw)
    _check(set(record) == {"schema_version", "mode", "account_scope", "session", "expires_at", "items"}
           and approved and len(approved) == len(record["items"]), "incomplete_reviews")
    matches = []
    for row in approved:
        identity = {k: row[k] for k in ("strategy", "symbol", *_DIGESTS)}
        _check(set(row) == {*identity, "review_status", "hold", "risk_left_krw", "symbol_room_krw"}
               and identity in items, "changed_stock_review")
        matches.append(identity)
    return matches


def _preflight(reviews):
    session = _session()
    root = Path(os.environ["KAI_EXEC_FOUR_WORKER_ROOT"])
    folder = root / "stock"
    with _directory(root):
        _check(folder.resolve(strict=True) == folder, "unsafe_worker_path")
    settings = load_settings()
    authority = FourAuthority(settings, folder / "records", root / "approval.key")
    issuer = FourIssuer(authority, root / "funding.json.sqlite", folder / "policy.json")
    policy, pin = issuer._read_policy("stock")
    lanes = policy["strategies"]
    _check(settings.runtime_broker_provider == "kis" and policy["mode"] == settings.runtime_mode
           and policy["schema_version"] == "four_issuer.v1" and policy["account_scope"] == four_account_scope(settings)
           and policy["session"] == session
           and isinstance(lanes, list) and lanes and set(lanes) <= {"short", "signal"}, "invalid_policy")
    report = _inspect(policy)
    if report["status"] == "hold":
        return report
    if reviews is not None:
        report["items"] = _match(issuer, policy, reviews, report["items"])
        report["status"] = "reviews_match"
    _check(_session() == session and issuer._read_policy("stock")[1] == pin, "stale_inspection")
    return report


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--reviews", type=Path, help="Absolute path to a private, independently signed staged file")
    args = parser.parse_args(argv)
    try:
        report = _preflight(args.reviews)
    except Exception as exc:  # noqa: BLE001 - Never expose settings, private paths or subprocess output.
        public = {
            "closed", "outside_slot", "staged_file_required", "invalid_review_key", "invalid_stock_review",
            "ambiguous_stock_review", "incomplete_reviews", "changed_stock_review",
        }
        reason = str(exc) if type(exc) is ValueError and str(exc) in public else "preflight_failed"
        report = {"status": "hold", "reason": reason}
    print(json.dumps({**report, "executable": False, "order_authorized": False}, sort_keys=True))
    return 1 if report["status"] == "hold" else 0


if __name__ == "__main__":
    sys.exit(main())
