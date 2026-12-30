"""Send a checked Core decision to one operator-pinned private inbox. No HTTP or broker access."""

import fcntl
import json
import os
import re
import select
import stat
import subprocess
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from app.core.krx_hours import KST
from app.services.four_account import four_account_scope
from app.services.four_authority import _directory, _exists, _read, _write_once
from app.services.four_funding import _unique
from app.services.four_issuer import FourIssuer
from app.services.four_ledger import FourLedger
from app.services.four_origin import _check, _deadline

_ENV = {"PATH": "/usr/bin:/bin", "OPENBLAS_NUM_THREADS": "1", "DB_AUTO_UPGRADE": "false"}


def _release(policy, *, stock):
    revision, tree = policy.get("core_revision", ""), policy.get("core_api_tree", "")
    _check(all(re.fullmatch("[0-9a-f]{40}", pin) for pin in (revision, tree)), "missing_core_release")
    project = "kai-krx-daily" if stock else "kai-paper-dual"
    root = Path.home() / ".local/share" / project / revision
    api = root / "apps/api"
    _check(api.resolve() == api, "redirected_core_release")
    for folder in (root, api):
        with _directory(folder):
            pass

    def git(*args):
        result = subprocess.run(
            ["/usr/bin/git", "--no-optional-locks", "--no-replace-objects", *args], cwd=root,
            env={"PATH": _ENV["PATH"], "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"},
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=3, check=False,
        )
        _check(result.returncode == 0, "unverified_core_release")
        return result.stdout.splitlines()

    _check(git("rev-parse", "HEAD", "HEAD:apps/api") == [revision.encode(), tree.encode()],
           "unverified_core_release")
    changes = git("status", "--porcelain", "--ignored=matching", "--untracked-files=all", "--", "apps/api")
    _check(not set(changes) - {b"!! apps/api/.omx/"}, "dirty_core_release")
    return api


def _python():
    # Ignore user Python configuration and bytecode caches outside the verified tree.
    python = Path.home() / "kai-trading-core/apps/api/.venv/bin/python"
    return [str(python), "-B", "-E", "-s", "-X", "pycache_prefix=/dev/null"]


def _command(module):
    return [*_python(), "-m", module]


def _frozen(policy):
    targets, path = Path(policy["targets_root"]), Path(policy["frozen_path"])
    with _directory(path.parent) as directory:
        frozen = _read(directory, path.name, 65536)
    _check(sha256(frozen).hexdigest() == policy["frozen_sha256"], "changed_frozen_plan")
    plan = json.loads(frozen, object_pairs_hook=_unique)
    _check(plan["leverage_cap"] == 0.5 and plan["session"] == policy["session"], "invalid_half_cap")
    return targets, path, frozen, plan


def _packet(raw):
    _check(len(raw) <= 256 * 1024, "oversized_core_handoff")
    result = json.loads(raw, object_pairs_hook=_unique)
    _check(isinstance(result, dict) and result.get("executable") is False, "invalid_core_handoff")
    return result


@dataclass(frozen=True, repr=False)
class FourPublisher:
    issuer: FourIssuer
    inbox: Path

    def _policy(self, family, expected_pin):
        policy, pin = self.issuer._read_policy(family)
        if expected_pin is not None:
            _check(expected_pin == pin and policy.get("auto_publish") is True, "changed_issuer_policy")
        return policy, pin

    def stock_handoff(
        self, *, strategy: str, symbol: str, snapshot: Callable[[dict], dict], expected_pin: str | None = None,
    ) -> str:
        """Collect the fresh book only after Core has loaded the sealed watch and history."""
        policy, pin = self._policy("stock", expected_pin)
        api = _release(policy, stock=True)
        _check(strategy in ("short", "signal") and strategy in policy["strategies"]
               and re.fullmatch("[0-9A-Z]{6}", symbol), "invalid_stock_identity")
        root = Path(policy["stock_root"])
        with _directory(root):
            _check(root.resolve() == root, "unsafe_stock_root")
        db = os.environ.get("KAI_EXEC_FOUR_CORE_READONLY_DATABASE_URL")
        if not db:
            raise ValueError("readonly_history_required")
        args = _command("app.internal.stock_handoff") + [
            "--root", str(root), "--strategy", strategy, "--symbol", symbol, "--ready",
        ]
        with subprocess.Popen(args, cwd=api, env={**_ENV, "DATABASE_URL": db}, stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as child:
            try:
                if child.stdout is None:
                    raise ValueError("core_not_ready")
                _check(select.select([child.stdout], [], [], 15)[0], "core_not_ready")
                ready = _packet(child.stdout.readline(4096))
                _check(ready.get("status") == "review_required" and ready["strategy"] == strategy
                       and ready["symbol"] == symbol and ready["session"] == policy["session"], "core_not_ready")
                request = deepcopy(snapshot(ready))
                body = json.dumps(request, ensure_ascii=False, allow_nan=False).encode() + b"\n"
                raw, _ = child.communicate(body, timeout=3)
                _check(child.returncode == 0, "core_stock_held")
            finally:
                if child.poll() is None:
                    child.kill()
        return self._publish(_packet(raw), request, source_pin=pin)

    def dual_handoff(
        self, *, window: str, quotes: dict, leg_index: int = 0, expected_pin: str | None = None,
        allow_buys: bool = True,
    ) -> str | None:
        """Only the pinned, non-executable half-cap deltas can reach the inbox."""
        policy, pin = self._policy("etf", expected_pin)
        api = _release(policy, stock=False)
        _check(window in ("open", "close"), "invalid_window")
        targets, path, frozen, plan = _frozen(policy)
        authority = self.issuer.authority
        mode = authority.settings.runtime_mode
        ledger = FourLedger(self.issuer.ledger_path, account_scope=four_account_scope(authority.settings), mode=mode)
        if mode == "live":
            snapshot = ledger.etf_inventory()
        else:
            if authority.clock is None:
                raise ValueError("rehearsal_clock_required")
            snapshot = ledger.etf_inventory(now=authority.clock(), first_session=date.fromisoformat(plan["first_session"]))
        inventory = json.dumps(snapshot, allow_nan=False).encode()
        quotes = deepcopy(quotes)
        with TemporaryDirectory(dir=self.issuer.policy_path.parent) as tmp:
            for name, data in (("inventory", inventory), ("quotes", json.dumps(quotes, allow_nan=False).encode())):
                file = Path(tmp) / name
                file.touch(mode=0o600)
                file.write_bytes(data)
            args = _command("app.krx_archive.dual_handoff") + [
                "deltas", "--window", window, "--targets", str(targets), "--frozen", str(path),
                "--frozen-sha", policy["frozen_sha256"], "--inventory", str(Path(tmp) / "inventory"),
                "--quotes", str(Path(tmp) / "quotes"),
            ]
            result = subprocess.run(args, cwd=api, env=_ENV, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                    stderr=subprocess.DEVNULL, timeout=5, check=False)
        _check(result.returncode == 0, "core_etf_held")
        inputs = {"frozen": frozen, "inventory": inventory, "quotes": quotes}
        packet = _packet(result.stdout)
        if packet.get("orders") == []:
            now = authority.clock() if mode == "mock" and authority.clock else datetime.now(KST)
            _check(packet["session"] == policy["session"] == str(now.date()) and packet["window"] == window
                   and packet["frozen_sha256"] == policy["frozen_sha256"]
                   and packet["inventory_sha256"] == sha256(inventory).hexdigest()
                   and now - timedelta(seconds=5) < _deadline(snapshot["as_of"]) <= _deadline(packet["checked_at"]) <= now,
                   "invalid_empty_delta")
            return None
        if allow_buys is not True:
            # Keep the full Core packet intact for signature verification.
            _check(isinstance(packet.get("orders"), list), "invalid_delta_handoff")
            for index, order in enumerate(packet["orders"]):
                if (isinstance(order, dict) and order.get("side") == "sell"
                        and order.get("strategy") in policy["strategies"]):
                    leg_index = index
                    break
            else:
                return None
        return self._publish(packet, inputs, leg_index=leg_index, source_pin=pin)

    def stock(self, *, packet: dict, request: dict) -> str:
        """In-memory fixtures are strictly for the isolated mock rehearsal."""
        _check(self.issuer.authority.settings.runtime_mode == "mock", "pinned_core_required")
        return self._publish(packet, request)

    def etf(self, *, packet: dict, frozen: bytes, inventory: bytes, quotes: dict, leg_index: int = 0) -> str:
        _check(self.issuer.authority.settings.runtime_mode == "mock", "pinned_core_required")
        return self._publish(packet, {"frozen": frozen, "inventory": inventory, "quotes": quotes}, leg_index=leg_index)

    def exit(self, *, parent: str, book: dict, expected_pin: str | None = None) -> str:
        if expected_pin is not None:
            self._policy("stock", expected_pin)
        return self._publish({}, book, parent=parent, source_pin=expected_pin)

    def _publish(self, packet, inputs, *, parent=None, leg_index=0, source_pin=None):
        packet, inputs = deepcopy(packet), deepcopy(inputs)
        try:
            proof, policy, _, draft = self.issuer._prepare(None, packet, inputs, parent, leg_index)
        except (LookupError, TypeError, AttributeError, RecursionError, OverflowError):
            raise ValueError("invalid_publication") from None
        _check(policy.get("inbox") == str(self.inbox) and self.inbox.resolve() == self.inbox,
               "untrusted_inbox")
        if source_pin is not None:
            _check(self.issuer._read_policy("etf" if "orders" in packet else "stock")[1] == source_pin,
                   "changed_issuer_policy")
        signature = self.issuer._model_signature(policy, proof.evidence_digest)
        record = {"strategy": draft.args[1], "signature": signature, "packet": packet, "inputs": inputs}
        if parent is not None:
            record["parent"] = parent
        if "orders" in packet:
            record["leg_index"] = leg_index
            for field in ("inventory", "frozen"):
                inputs[field] = inputs[field].decode("utf-8")
        raw = json.dumps(record, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
        _check(len(raw) <= 256 * 1024, "oversized_envelope")
        name = signature + ".json"
        with _directory(self.inbox) as directory:
            fcntl.flock(directory, fcntl.LOCK_EX)
            _check(stat.S_IMODE(os.fstat(directory).st_mode) == 0o700, "private_inbox_required")
            self.issuer.authority._check(proof, proof.key)
            _check(not _exists(directory, name + ".claimed"), "already_claimed")
            _write_once(directory, name, raw)
        return name
