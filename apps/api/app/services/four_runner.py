"""One private, opt-in inbox per enrolled gateway. Only the gateway may authorize orders."""

import fcntl
import json
import logging
import os
import re
import stat
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from secrets import token_hex

from sqlalchemy.orm import Session

from app.services.four_account import four_account_scope
from app.services.four_authority import _READ, _directory, _exists
from app.services.four_funding import _checked_file, _unique
from app.services.four_gateway import FourGateway
from app.services.four_origin import _check, _deadline
from app.services.four_routes import AccountBook

_LIMIT = 256 * 1024
_ENVELOPE = re.compile(r"[0-9a-f]{64}\.json")
_LOG = logging.getLogger(__name__)


def _fields(pairs):
    data = _unique(pairs)
    if any(key.lower().split("_")[-1] in {"token", "path", "secret"} for key in data):
        raise ValueError("unsafe_envelope_field")
    return data


def _quarantine(directory: int, name: str) -> None:
    # A crash after link() already consumed this signature. Keep the durable claim.
    if _ENVELOPE.fullmatch(name) and _exists(directory, name + ".claimed"):
        claimed = os.stat(name + ".claimed", dir_fd=directory, follow_symlinks=False)
        source = os.stat(name, dir_fd=directory, follow_symlinks=False)
        if stat.S_ISREG(source.st_mode) and os.path.samestat(source, claimed):
            os.unlink(name, dir_fd=directory)
            os.fsync(directory)
            return
    os.rename(name, ".rejected-" + token_hex(16), src_dir_fd=directory, dst_dir_fd=directory)
    os.fsync(directory)


def _consume(directory: int, name: str) -> bytes:
    source = os.stat(name, dir_fd=directory, follow_symlinks=False)
    if not _ENVELOPE.fullmatch(name) or not stat.S_ISREG(source.st_mode):
        raise ValueError("invalid_envelope")
    with os.fdopen(os.open(name, _READ, dir_fd=directory), "rb") as stream:
        fd = stream.fileno()
        _checked_file(fd)
        if stat.S_IMODE(os.fstat(fd).st_mode) != 0o600:
            raise ValueError("private_envelope_required")
        # A durable exclusive link consumes the signature before any gateway call, even on timeout.
        os.link(name, name + ".claimed", src_dir_fd=directory, dst_dir_fd=directory, follow_symlinks=False)
        os.unlink(name, dir_fd=directory)
        os.fsync(directory)
        _checked_file(fd)
        return stream.read(_LIMIT + 1)


def _claim(directory: int, name: str) -> dict:
    # Serialize only with the publisher's temporary hardlink and other claims.
    fcntl.flock(directory, fcntl.LOCK_EX)
    try:
        raw = _consume(directory, name)
    except (OSError, ValueError):
        _quarantine(directory, name)
        raise
    finally:
        fcntl.flock(directory, fcntl.LOCK_UN)
    if len(raw) > _LIMIT:
        raise ValueError("oversized_envelope")
    record = json.loads(raw.decode("utf-8"), object_pairs_hook=_fields)
    json.dumps(record, allow_nan=False)
    if not isinstance(record, dict) or record.get("signature") != name[:-5]:
        raise ValueError("invalid_envelope_signature")
    required = {"strategy", "packet", "inputs", "signature"}
    _check(required <= record.keys() <= required | {"parent", "leg_index"}
           and isinstance(record["packet"], dict) and isinstance(record["inputs"], dict)
           and type(record.get("leg_index", 0)) is int, "invalid_envelope")
    return record


def _validate(record: dict, account: AccountBook, now: datetime) -> None:
    """Bind routing selectors before the issuer independently authenticates the full evidence."""
    strategy, packet, inputs = record["strategy"], record["packet"], record["inputs"]
    parent, index = record.get("parent"), record.get("leg_index", 0)
    if strategy in ("plain", "leveraged"):
        _check(parent is None and 0 <= index < len(packet["orders"])
               and packet["orders"][index]["strategy"] == strategy
               and packet["session"] == str(now.date()), "wrong_etf_leg")
        stamp, ttl = _deadline(packet["checked_at"]), 5
        for name in ("frozen", "inventory"):
            data = json.loads(inputs[name], object_pairs_hook=_fields)
            json.dumps(data, allow_nan=False)
            inputs[name] = inputs[name].encode("utf-8")
    else:
        _check(index == 0 and strategy in ("short", "signal"), "wrong_stock_lane")
        if parent is None:
            candidate = packet["candidate"]
            _check(candidate["strategy"] == strategy and candidate["session"] == str(now.date())
                   and now < _deadline(candidate["expires_at"])
                   and packet["account_scope"] == inputs["account_scope"] == four_account_scope(account.settings)
                   and packet["mode"] == inputs["mode"] == account.settings.runtime_mode, "wrong_stock_candidate")
            quote = inputs["book"]
        else:
            _check(not packet and isinstance(parent, str) and 0 < len(parent) <= 128, "invalid_exit")
            row = account.ledger.order(parent)
            _check(row and row["strategy"] == strategy and row["side"] == "buy", "wrong_stock_parent")
            quote = inputs
        stamp, ttl = _deadline(quote["observed_at"]), 3
    _check(stamp.date() == now.date() and timedelta(0) <= now - stamp < timedelta(seconds=ttl), "stale_envelope")


@dataclass(frozen=True, repr=False)
class FourRunner:
    gateway: FourGateway
    inbox: Path
    session_factory: Callable[[], Session]
    enabled: bool = False
    _polled: dict[str, float] = field(default_factory=dict, init=False, compare=False)

    def _recover(self, account: AccountBook, counts: dict[str, int]) -> None:
        ledger, now = account.ledger, self.gateway._now()
        pending = []
        for row in ledger.orders():
            if row["state"] == "reserved":
                expiry = row["metadata"].get("expires_at")
                if expiry and _deadline(expiry) < now:
                    ledger.claim_submission(row["key"], now=now)
            elif row["state"] in {"bound", "partial", "unknown"} or row["fees_provisional"]:
                pending.append(row)
        # Oldest check first, including failed attempts. Never poll more than four in 15 seconds.
        cutoff = time.monotonic() - 15
        pending_keys = {row["key"] for row in pending}
        for key in self._polled.keys() - pending_keys:
            if self._polled[key] <= cutoff:
                del self._polled[key]
        room = 4 - sum(last > cutoff for last in self._polled.values())
        pending.sort(key=lambda row: self._polled.get(row["key"], float("-inf")))
        for row in pending:
            if room <= 0:
                break
            if row["key"] in self._polled and self._polled[row["key"]] > cutoff:
                break
            # KIS daily totals cannot establish exact charges. Revisit terminal
            # records for delayed settlement, without starving actual open orders.
            if (row["state"] in {"filled", "cancelled", "rejected"} and row["fees_provisional"]
                    and row["key"] in self._polled
                    and self._polled[row["key"]] > time.monotonic() - 1800):
                continue
            room -= 1
            self._polled[row["key"]] = time.monotonic()
            try:
                with self.session_factory() as db:
                    self.gateway.reconcile(db=db, strategy=row["strategy"], key=row["key"])
                counts["reconciled"] += 1
            except Exception:
                _LOG.warning("four_runner reason=reconciliation_failed")
                counts["failed"] += 1

    def tick(self) -> dict[str, int]:
        counts = {"executed": 0, "reconciled": 0, "rejected": 0, "failed": 0}
        if self.enabled is not True or not self.gateway.issuer.authority.settings.automation_enabled:
            return counts
        issuer = self.gateway.issuer
        account = AccountBook(issuer.authority.settings, issuer.ledger_path)
        family = "stock" if account == self.gateway.routes.stock else "etf"
        _check(family == "stock" or account == self.gateway.routes.etf, "wrong_runner_route")
        funding = account.ledger.require_family(family, session=self.gateway._now().date())
        if self.inbox.resolve(strict=True) != self.inbox:
            raise ValueError("private_inbox_required")
        with _directory(self.inbox) as directory:
            if stat.S_IMODE(os.fstat(directory).st_mode) != 0o700:
                raise ValueError("private_inbox_required")
            for name in os.listdir(directory):
                if not name.endswith(".json"):
                    continue
                try:
                    record = _claim(directory, name)
                    now = self.gateway._now()
                    _check(self.gateway.routes.resolve(record["strategy"], now=now) == account, "wrong_runner_route")
                    _validate(record, account, now)
                    policy, _ = issuer._policy(
                        family, funding, record["strategy"], now,
                        protective_exit=family == "stock" and record.get("parent") is not None,
                    )
                    _check(policy["inbox"] == str(self.inbox), "wrong_runner_inbox")
                except (OSError, ValueError, TypeError, LookupError, RecursionError, OverflowError):
                    _LOG.warning("four_runner reason=envelope_rejected")
                    counts["rejected"] += 1
                    continue
                try:
                    with self.session_factory() as db:
                        self.gateway.execute(
                            db=db, strategy=record["strategy"], key=None, packet=record["packet"],
                            inputs=record["inputs"], signature=record["signature"],
                            parent=record.get("parent"), leg_index=record.get("leg_index", 0),
                        )
                    counts["executed"] += 1
                except Exception:
                    # Submission may have crossed the broker boundary. Never return this file to the queue.
                    _LOG.warning("four_runner reason=gateway_failed")
                    counts["failed"] += 1
        if not counts["executed"] and not counts["failed"]:
            self._recover(account, counts)
        return counts
