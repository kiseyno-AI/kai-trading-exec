"""Only the pinned Core subprocess can identify a verified intraday watch."""

import re
import subprocess
from pathlib import Path

from app.services.execution_semantics import KRX_SHORT_CODE_PATTERN
from app.services.four_authority import _directory
from app.services.four_origin import _check
from app.services.four_publisher import _ENV, _command, _packet, _release

_DIGESTS = ("watch_digest", "review_digest")


def inspect_stock(policy, *, verify_tape=False):
    root = Path(policy["stock_root"])
    with _directory(root):
        _check(root.resolve() == root, "unsafe_stock_root")
    result = subprocess.run(
        [*_command("app.internal.stock_handoff"), "--root", str(root), "--inspect",
         *(["--verify-tape"] if verify_tape else [])],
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
               and (not verify_tape or packet.get("tape_verified") is True)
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
