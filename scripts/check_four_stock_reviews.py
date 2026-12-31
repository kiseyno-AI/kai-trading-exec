"""Inspect today's sealed stock watches offline. Never publish or authorize orders."""

import argparse
import json
import os
import sys
from datetime import datetime
from pathlib import Path

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "apps/api"))

from app.core.config import load_settings
from app.core.krx_hours import KST, closed_day, in_stock_review_window
from app.services.four_account import four_account_scope
from app.services.four_authority import FourAuthority, _directory, _read
from app.services.four_issuer import FourIssuer, _verify_stock_reviews
from app.services.four_origin import _check
from app.services.four_stock_inspection import inspect_stock

_DIGESTS = ("watch_digest", "review_digest")


def _session():
    now = datetime.now(KST)
    _check(not closed_day(now.date()), "closed")
    _check(in_stock_review_window(now), "outside_slot")
    return str(now.date())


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
    report = inspect_stock(policy)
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
