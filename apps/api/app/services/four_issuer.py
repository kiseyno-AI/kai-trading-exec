"""Server-only evidence verification for a single KRX reservation."""

import fcntl
import hmac
import json
import os
import re
from copy import deepcopy
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path

from app.core.krx_hours import KST
from app.services.execution_semantics import is_canonical_krx_short_code
from app.services.four_account import four_account_scope, four_key
from app.services.four_authority import (
    FourAuthority,
    _directory,
    _exists,
    _read,
    _write_once,
)
from app.services.four_execution import (
    _positive,
    reserve_entry,
    reserve_etf,
    reserve_exit,
)
from app.services.four_funding import _unique
from app.services.four_ledger import FourLedger
from app.services.four_origin import (
    FourApproval,
    _check,
    _check_terms,
    _deadline,
    _digest,
    build_four_origin,
    four_inventory_digest,
    four_reservation_digest,
)


def _core_digest(data) -> str:
    # Core's stock_handoff hashes JSON with spaces and unescaped Unicode.
    return sha256(json.dumps(data, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()).hexdigest()


class _Draft:
    """Run the existing reservation checks against a snapshot before committing any funds."""

    def __init__(self, rows, exclude):
        self.rows = [r for r in rows if r["key"] != exclude]

    def orders(self):
        return self.rows

    def order(self, key):
        return next((r for r in self.rows if r["key"] == key), None)

    def reserve(self, key, strategy, symbol, side, quantity, limit_price, **options):
        self.args = key, strategy, symbol, side, quantity, limit_price
        self.options = options
        return dict(key=key, strategy=strategy, symbol=symbol, side=side, quantity=quantity, limit_price=limit_price,
                    metadata=options["metadata"], lot=options.get("lot", 0), fee_buffer=options.get("fee_buffer", 0),
                    state="reserved", filled_qty=0, broker_id=None)


def _entry(packet, request, policy, now):
    candidate = packet["candidate"]
    sessions = packet["sessions"]
    _check(
        set(packet) == {"status", "executable", "mode", "account_scope", "candidate", "sessions",
                        "request_digest", "bars_digest", "evidence_digest"}
        and set(request) == {"mode", "account_scope", "strategy", "symbol", "session", "review_digest",
                             "watch_digest", "review_status", "hold", "book", "limits", "disclosure_started_at",
                             "disclosure_checked_at", "disclosure_page"}
        and packet["status"] == "candidate" and packet["executable"] is False
        and all(packet[k] == request[k] == policy[k] for k in ("mode", "account_scope"))
        and request["review_status"] == "approved" and request["hold"] is False
        and all(candidate[k] == request[k] for k in ("session", "strategy", "symbol", "watch_digest", "review_digest"))
        and packet["request_digest"] == _core_digest(request)
        and packet["evidence_digest"] == _core_digest({k: v for k, v in packet.items() if k != "evidence_digest"})
        and re.fullmatch("[a-f0-9]{64}", packet["bars_digest"])
        and sessions == sorted(set(sessions)) and len(sessions) == candidate["horizon_sessions"]
        and sessions[0] == candidate["session"] and sessions[-1] == candidate["last_session"],
        "invalid_stock_handoff",
    )
    cash, equity, risk, room = (request["limits"][k] for k in (
        "lane_cash_krw", "account_equity_krw", "risk_left_krw", "symbol_room_krw",
    ))
    qty = candidate["quantity"]
    _check(_positive(cash, equity, risk, room)
           and qty * (candidate["limit_price"] + candidate["cost_per_share_krw"]) <= min(cash, room, equity)
           and qty * candidate["risk_per_share_krw"] <= risk, "invalid_stock_limits")
    start = _deadline(request["disclosure_started_at"])
    checked = _deadline(request["disclosure_checked_at"])
    _check(start <= checked == _deadline(candidate["amendment_checked_at"]) <= now
           < _deadline(candidate["expires_at"]) <= start + timedelta(seconds=3), "stale_disclosure")


def _etf(ledger, draft, leg, packet, inputs, policy, now, existing):
    _check(set(inputs) == {"frozen", "inventory", "quotes"} and set(packet) == {
        "session", "window", "executable", "orders", "frozen_sha256", "inventory_sha256", "checked_at",
    }, "invalid_delta_handoff")
    frozen, snapshot = (json.loads(inputs[k], object_pairs_hook=_unique) for k in ("frozen", "inventory"))
    stamp = _deadline(packet["checked_at"])
    _check(
        frozen["leverage_cap"] == 0.5 and frozen["executable"] is packet["executable"] is False
        and packet["frozen_sha256"] == policy["frozen_sha256"] == sha256(inputs["frozen"]).hexdigest()
        and packet["inventory_sha256"] == sha256(inputs["inventory"]).hexdigest()
        and frozen["session"] == snapshot["session"] == packet["session"] == policy["session"]
        and frozen["first_session"] == snapshot["first_session"]
        and now - timedelta(seconds=5) < _deadline(snapshot["as_of"]) <= stamp <= now,
        "unverified_half_cap_plan",
    )
    _check(isinstance(packet["orders"], list)
           and sum(_digest(item) == _digest(leg) for item in packet["orders"]) == 1, "delta_not_found")
    bps = policy["etf_fee_bps"]
    _check(type(bps) is int and (0 if policy["mode"] == "mock" else 1) <= bps <= 10000, "invalid_cost_policy")
    value = leg["quantity"] * leg["limit_price"]
    fee = (value * bps + 9999) // 10000
    quotes = inputs["quotes"]
    _check(set(quotes) == {"069500", "122630", "114260"}
           and all(_positive(q["ask"], q["bid"]) and q["ask"] >= q["bid"]
                   and now - timedelta(seconds=5) < _deadline(q["as_of"]) <= stamp for q in quotes.values()),
           "invalid_etf_quotes")
    row = reserve_etf(draft, leg, session=packet["session"], window=packet["window"], quotes=quotes, now=now,
                      fee_buffer=fee)
    # Reconstruct the exact pre-reservation snapshot. Replan after any other change.
    current = (ledger.etf_inventory() if policy["mode"] == "live" else
               ledger.etf_inventory(now=now, first_session=date.fromisoformat(snapshot["first_session"])))
    lot = current["inventory"][row["strategy"]][row["lot"]]
    if existing and row["side"] == "buy":
        lot["reserved"] -= value + fee
        lot["available"] += value + fee
    elif existing:
        _check(lot["reserved_sales"].pop(row["symbol"]) == row["quantity"], "pending_etf_sale")
    current["as_of"] = snapshot["as_of"]
    _check(_digest(current) == _digest(snapshot) and not lot["reserved"] and not lot["reserved_sales"],
           "changed_etf_inventory")
    if row["strategy"] == "leveraged" and row["side"] == "buy":
        proof = policy.get("leverage_digest", "")
        _check(re.fullmatch("[0-9a-f]{64}", proof)
               and hmac.compare_digest(proof, os.environ.get("KAI_EXEC_FOUR_LEVERAGE_SHA256", "")),
               "unverified_leverage_permission")
        return row, proof
    return row, None


def _reviews(issuer, policy, now):
    if "review_key_sha256" not in policy:
        return []
    with _directory(issuer.policy_path.parent) as directory:
        if not _exists(directory, "reviews.json"):
            return []
        secret = _read(directory, "review.key", 32)
        raw = _read(directory, "reviews.json", 65536)
    _, approved = _verify_stock_reviews(issuer, policy, now, secret, raw)
    return approved


def _verify_stock_reviews(issuer, policy, now, secret, raw):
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
    approved = [r for r in items if r["strategy"] in policy["strategies"] and r["review_status"] == "approved"
                and r["hold"] is False and is_canonical_krx_short_code(r["symbol"])
                and all(re.fullmatch("[a-f0-9]{64}", r[k]) for k in ("watch_digest", "review_digest"))
                and _positive(r["risk_left_krw"], r["symbol_room_krw"])]
    return record, approved


def check_stock_review(issuer, policy, request, now):
    from app.services import four_review_seal

    if four_review_seal.independent(policy):
        return four_review_seal.verify(issuer, policy, request, now)
    if issuer.authority.settings.runtime_mode == "mock" and "review_key_sha256" not in policy:
        return
    limits = request["limits"]
    matches = [
        item for item in _reviews(issuer, policy, now)
        if all(item[k] == request[k] for k in ("strategy", "symbol", "watch_digest", "review_digest"))
    ]
    _check(len(matches) == 1 and limits["risk_left_krw"] <= matches[0]["risk_left_krw"]
           and limits["symbol_room_krw"] <= matches[0]["symbol_room_krw"], "unconfirmed_stock_review")


@dataclass(frozen=True, repr=False)
class FourIssuer:
    authority: FourAuthority
    ledger_path: Path
    policy_path: Path

    def _read_policy(self, family):
        with _directory(self.policy_path.parent) as directory:
            raw = _read(directory, self.policy_path.name, 4096)
        pin = sha256(raw).hexdigest()
        expected = os.environ.get(f"KAI_EXEC_FOUR_{family.upper()}_ISSUER_SHA256", "")
        _check(hmac.compare_digest(expected, pin), "untrusted_issuer_policy")
        return json.loads(raw, object_pairs_hook=_unique), pin

    def _policy(self, family, funding, strategy, now, *, protective_exit=False):
        policy, pin = self._read_policy(family)
        lanes = policy["strategies"]
        _check(
            policy["schema_version"] == "four_issuer.v1"
            and policy["mode"] == self.authority.settings.runtime_mode
            and (policy["session"] == str(now.date()) or (
                protective_exit and family == "stock" and date.fromisoformat(policy["session"]) < now.date()
            ))
            and policy["account_scope"] == funding["account_scope"]
            and type(policy["capital_krw"]) is int and policy["capital_krw"] == funding["capital_krw"]
            and isinstance(lanes, list) and strategy in lanes
            and set(lanes) <= ({"short", "signal"} if family == "stock" else {"plain", "leveraged"}),
            "issuer_policy_mismatch",
        )
        return policy, pin

    def _model_signature(self, policy, evidence):
        pin = policy.get("model_key_sha256")
        _check(isinstance(pin, str), "missing_model_key")
        with _directory(self.policy_path.parent) as directory:
            secret = _read(directory, "model.key", 32)
        with _directory(self.authority.key_path.parent) as directory:
            approval_key = _read(directory, self.authority.key_path.name, 32)
        _check(len(secret) == 32 and secret not in (approval_key, four_key(self.authority.settings))
               and hmac.compare_digest(sha256(secret).hexdigest(), pin), "untrusted_model_key")
        return hmac.digest(secret, b"kai:four-model:v1\0" + evidence.encode(), "sha256").hex()

    def issue(self, *, key: str, packet: dict, inputs: dict, signature: str | None = None) -> None:
        """Only trusted in-process Core handoffs. A separate verifier signs every non-mock input."""
        _check(isinstance(key, str) and key, "missing_reservation_key")
        self._process(key, packet, inputs, signature, None, 0)

    def reserve_and_issue(
        self, *, packet: dict, inputs: dict, signature: str | None = None,
        parent: str | None = None, leg_index: int = 0,
    ) -> str:
        """Authenticate one proposed leg before committing its reservation. Never retry an existing key."""
        return self._process(None, packet, inputs, signature, parent, leg_index)

    def _process(self, key, packet, inputs, signature, parent, leg_index):
        try:
            return self._issue(key, deepcopy(packet), deepcopy(inputs), signature, parent, leg_index)
        except (LookupError, TypeError, AttributeError, OSError, RecursionError, OverflowError):
            raise ValueError("issuer_evidence_unavailable") from None

    def _prepare(self, key, packet, inputs, parent, leg_index):
        settings = self.authority.settings
        mode, scope = settings.runtime_mode, four_account_scope(settings)
        now = self.authority.clock() if mode == "mock" and self.authority.clock else datetime.now(KST)
        _check(now.utcoffset() is not None, "missing_issuer_clock")
        now = now.astimezone(KST)
        ledger = FourLedger(self.ledger_path, mode=mode, account_scope=scope)
        rows = ledger.orders()
        draft = _Draft(rows, key)
        saved = next((r for r in rows if r["key"] == key), None)
        if key is not None:
            _check(saved and saved["state"] == "reserved" and not saved["broker_id"], "reservation_unavailable")
            parent = saved["metadata"].get("parent")
        _check(type(leg_index) is int and leg_index >= 0, "invalid_delta_index")
        leverage = None
        if parent is not None or "candidate" in packet:
            _check(leg_index == 0, "unexpected_stock_index")
            if parent is not None:
                _check(packet == {}, "unexpected_exit_packet")
                row = reserve_exit(draft, parent, inputs, now=now)
                _check(row is not None, "unverified_stock_exit")
            else:
                row = reserve_entry(draft, packet["candidate"], inputs["book"], now=now)
            funding = ledger.require_family("stock", session=now.date())
            policy, pin = self._policy("stock", funding, row["strategy"], now, protective_exit=parent is not None)
            if parent is None:
                _entry(packet, inputs, policy, now)
                check_stock_review(self, policy, inputs, now)
        else:
            fields = ("strategy", "lot", "symbol", "quantity", "limit_price", "side")
            leg = {k: saved[k] for k in fields} if saved else packet["orders"][leg_index]
            _check(set(leg) == set(fields), "unexpected_delta_fields")
            funding = ledger.require_family("etf", session=now.date())
            policy, pin = self._policy("etf", funding, leg["strategy"], now)
            row, leverage = _etf(ledger, draft, leg, packet, inputs, policy, now, saved)
            inputs = {"quotes": inputs["quotes"]}  # The packet already binds both input files by digest.
        _check(is_canonical_krx_short_code(row["symbol"]), "invalid_symbol")
        _check_terms(row, now)
        reservation = four_reservation_digest(row)
        key = row["key"]
        _check(draft.order(key) is None and (saved is None or reservation == four_reservation_digest(saved)),
               "reservation_conflict")
        evidence = _digest({"policy_sha256": pin, "reservation_digest": reservation, "packet": packet, "inputs": inputs})
        approval = FourApproval(
            mode=mode, account_scope=scope, key=key, approved_at=now,
            expires_at=_deadline(row["metadata"]["expires_at"]), reservation_digest=reservation,
            evidence_digest=evidence, inventory_digest=four_inventory_digest(row, [*draft.rows, row]),
            capital_digest=pin if funding["family"] == "etf" else None, leverage_digest=leverage,
        )
        self.authority._check(approval, key)
        return approval, policy, ledger, draft

    def _issue(self, key, packet, inputs, signature, parent, leg_index):
        approval, policy, ledger, draft = self._prepare(key, packet, inputs, parent, leg_index)
        if policy["mode"] != "mock" or "model_key_sha256" in policy or signature is not None:
            _check(isinstance(signature, str) and hmac.compare_digest(
                signature, self._model_signature(policy, approval.evidence_digest),
            ), "invalid_model_attestation")
        name = self.authority._name(approval.key)
        with _directory(self.authority.directory) as directory:
            fcntl.flock(directory, fcntl.LOCK_EX)
            self.authority._check(approval, approval.key)
            body = approval.model_dump_json().encode()
            data = self.authority._signature(name, body) + b"\n" + body
            if key is None:
                _check(not _exists(directory, name + ".revoked") and not _exists(directory, name),
                       "approval_already_decided")
                committed = ledger.reserve(*draft.args, **draft.options)
                _check(committed["created"], "reservation_conflict")
            build_four_origin(settings=self.authority.settings, ledger_path=self.ledger_path, key=approval.key,
                              now=approval.approved_at, read_approval=lambda **_: approval)
            self.authority._check(approval, approval.key)
            _write_once(directory, name, data)
        return approval.key
