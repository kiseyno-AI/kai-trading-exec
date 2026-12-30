"""Transient, quarantined plan templates. No approval writer, activation, persistence or broker call.

The reader is a trusted server dependency, not a request parameter. Hashes bind its
decision to one reservation but never grant authority on their own. The future
bridge must check the native runtime gates and claim under lock before submission.
The issuer attests current quote and amendment evidence. Only simulations may use
a simulated clock. Live checks against wall time even when a clock is supplied.
"""

import json
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from typing import Annotated, Literal
from uuid import NAMESPACE_URL, uuid5

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from app.api.schemas.execution import PlaceOrderRequest
from app.core.config import Settings
from app.core.krx_hours import KST, is_regular, regular_open
from app.models.runtime import BrokerOrder, ExecutionPlan, ExecutionPlanItem
from app.services.execution_account_route import (
    bind_kis_account_route,
    configured_kis_account_reference,
)
from app.services.execution_semantics import (
    CANONICAL_INTRADAY_WATCH_BUY_INTENT,
    is_canonical_krx_short_code,
)
from app.services.four_account import four_account_scope, four_key
from app.services.four_ledger import FourLedger

_HORIZONS = {"short": 3, "signal": 20}
_Digest = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]


class FourApproval(BaseModel):
    """A positive, revocable read from a trusted store. Never parse this from a plan."""

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)
    mode: Literal["mock", "paper", "live"]
    account_scope: str = Field(pattern=r"^[a-f0-9]{24}$")
    key: str = Field(min_length=1, max_length=128)
    approved_at: AwareDatetime
    expires_at: AwareDatetime
    reservation_digest: _Digest
    evidence_digest: _Digest
    capital_digest: _Digest | None = None
    leverage_digest: _Digest | None = None
    inventory_digest: _Digest | None = None


@dataclass(frozen=True)
class FourOrigin:
    plan: ExecutionPlan
    command: PlaceOrderRequest


def _digest(payload) -> str:
    return sha256(json.dumps(payload, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()).hexdigest()


def four_reservation_digest(row: dict) -> str:
    """Identify the exact immutable principal, economics and complete model evidence."""
    return _digest({k: row[k] for k in (
        "key", "strategy", "lot", "symbol", "side", "quantity", "limit_price", "fee_buffer", "metadata",
    )})


def _check(ok, reason):
    if not ok:
        raise ValueError(reason)


def four_inventory_digest(row: dict, rows: list[dict]) -> str | None:
    """Bind actual settled inventory, never broker-wide holdings or another lane's position."""
    sell = row["side"] == "sell"
    if not sell and row["symbol"] != "122630":
        return None
    strategy = row["strategy"]
    symbol = row["symbol"] if sell else "069500"
    family = [r for r in rows if (r["strategy"], r["lot"], r["symbol"]) == (strategy, row["lot"], symbol)]
    if strategy in _HORIZONS:
        parent = row["metadata"].get("parent")
        _check(parent and any(r["key"] == parent and r["side"] == "buy" and r["filled_qty"] > 0
                              for r in family), "missing_stock_parent")
        family = [r for r in family if r["key"] == parent or r["metadata"].get("parent") == parent]
    settled = [r for r in family if r["filled_qty"]]
    _check(all(r["broker_id"] for r in settled), "unconfirmed_inventory")
    shares = sum(r["filled_qty"] * (1 if r["side"] == "buy" else -1) for r in settled)
    pending = sum(r["quantity"] - r["filled_qty"] for r in family
                  if r["side"] == "sell" and r["state"] in {"reserved", "partial", "bound", "unknown"})
    _check(shares >= pending >= row["quantity"] if sell else shares > 0 and not pending,
           "insufficient_inventory")
    return _digest([
        (four_reservation_digest(r), r["broker_id"], r["filled_qty"], r["filled_value"], r["fees"])
        for r in settled
    ])


def _deadline(value) -> datetime:
    _check(isinstance(value, str), "missing_approval_expiry")
    stamp = datetime.fromisoformat(value)
    _check(stamp.utcoffset() is not None, "missing_expiry_timezone")
    return stamp.astimezone(KST)


def _stock_exit(row: dict, rows: list[dict], approved_at: datetime) -> None:
    """Match the original reserve_exit priority at the time of authorization."""
    parent = next((r for r in rows if r["key"] == row["metadata"]["parent"]), None)
    if not parent or parent["metadata"]["session"] > row["metadata"]["session"]:
        raise ValueError("invalid_stock_parent")
    levels, price = parent["metadata"], row["limit_price"]
    expected: str | None
    if price <= levels["stop_price"]:
        expected = "stop"
    elif price >= levels["target_price"]:
        expected = "target"
    elif approved_at >= _deadline(levels.get("close_exit_at")):
        expected = "expiry"
    else:
        expected = "amendment" if row["strategy"] == "signal" else None
    _check(row["metadata"]["reason"] == expected, "stock_exit_trigger_mismatch")


def _check_terms(row: dict, local: datetime) -> None:
    meta = row["metadata"]
    code, lane, side, key = (row[k] for k in ("symbol", "strategy", "side", "key"))
    day = local.date()
    opening = regular_open(day)
    if lane not in _HORIZONS:
        _check(set(meta) == {"session", "window", "expires_at"}, "unexpected_etf_metadata")
        window = meta.get("window")
        start = opening if window == "open" else local.replace(hour=15, minute=20, second=0, microsecond=0)
        end = start + timedelta(minutes=1 if window == "open" else 10)
        _check(window in ("open", "close") and start <= local < end
               and _deadline(meta.get("expires_at")) <= end
               and key == f"{day}:{window}:{lane}:{row['lot']}:{code}:{side}", "invalid_etf_window")
    elif side == "buy":
        _check(set(meta) == {"session", "expires_at", "stop_price", "target_price", "risk_per_share_krw",
                             "close_exit_at", "review_digest", "watch_digest"}, "unexpected_stock_metadata")
        _check(key == f"{day}:{lane}:{code}:entry"
               and timedelta(minutes=6) <= local - opening < timedelta(minutes=15)
               and all(re.fullmatch(r"[a-f0-9]{64}", meta.get(k, "")) for k in ("watch_digest", "review_digest")),
               "invalid_stock_entry")
        _check(all(type(meta.get(k)) is int and meta[k] > 0
                   for k in ("stop_price", "target_price", "risk_per_share_krw"))
               and meta["stop_price"] < row["limit_price"] < meta["target_price"], "invalid_stock_levels")
        end = _deadline(meta["close_exit_at"])
        _check(end.date() > day and end.time() == time(15, 19), "invalid_stock_expiry")
    else:
        _check(set(meta) == {"session", "expires_at", "reason", "parent"}, "unexpected_exit_metadata")
        parent = meta.get("parent", "")
        _check(re.fullmatch(rf"[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}:{lane}:{code}:entry", parent)
               and re.fullmatch(re.escape(parent) + r":exit:[0-9]+", key)
               and (meta.get("reason") in ("target", "stop", "expiry")
                    or (lane == "signal" and meta.get("reason") == "amendment")), "invalid_stock_parent")


def build_four_origin(
    *, settings: Settings, ledger_path: Path, key: str, now: datetime,
    read_approval: Callable[..., FourApproval | None] | None = None,
) -> FourOrigin:
    """Build only from the account's own persisted reservation and separately retrieved approval."""
    _check(settings.runtime_broker_provider == "kis" and four_key(settings)
           and configured_kis_account_reference(settings), "account_scope_unavailable")
    _check(now.utcoffset() is not None and is_regular(now.astimezone(KST)), "outside_krx_session")
    if read_approval is None:
        raise ValueError("four_model_approval_missing")
    scope, mode = four_account_scope(settings), settings.runtime_mode
    approval = read_approval(account_scope=scope, mode=mode, key=key)
    if type(approval) is not FourApproval:
        raise ValueError("four_model_approval_missing")
    approval = FourApproval.model_validate(approval.model_dump())
    ledger = FourLedger(ledger_path, account_scope=scope, mode=mode)
    rows = ledger.orders()
    row = next((r for r in rows if r["key"] == key), None)
    if not row or row["state"] != "reserved" or row["broker_id"] or any(r["state"] == "unknown" for r in rows):
        raise ValueError("reservation_unavailable")
    strategy, lot, side, symbol = (row[k] for k in ("strategy", "lot", "side", "symbol"))
    _check(approval.mode == mode and approval.account_scope == scope and approval.key == key
           and approval.reservation_digest == four_reservation_digest(row), "approval_binding_mismatch")
    local = now.astimezone(KST)
    session = local.date()
    meta = row["metadata"]
    ttl = timedelta(seconds=3 if strategy in _HORIZONS else 5)
    _check(
        meta.get("session") == str(session) and approval.expires_at == _deadline(meta.get("expires_at"))
        and regular_open(session) <= approval.approved_at <= now < approval.expires_at <= approval.approved_at + ttl
        and approval.expires_at.astimezone(KST).date() == session,
        "expired_or_invalid_approval",
    )
    _check(is_canonical_krx_short_code(symbol), "invalid_symbol")
    if mode == "live":
        _check(approval.approved_at <= datetime.now(UTC) < approval.expires_at, "stale_live_approval")
    _check_terms(row, local)
    _check(approval.inventory_digest == four_inventory_digest(row, rows), "inventory_binding_mismatch")
    if side == "sell" and strategy in _HORIZONS:
        _stock_exit(row, rows, approval.approved_at)
    if side == "buy":
        _check(not ledger.snapshot(strategy, lot)["quarantined"], "book_quarantined")
    if side == "buy" and strategy not in _HORIZONS:
        _check(approval.capital_digest, "etf_capital_evidence_missing")
        if strategy == "leveraged":
            _check(approval.leverage_digest, "leverage_permission_evidence_missing")
    return _native_plan(settings, row, approval.model_dump(mode="json"))


def _native_plan(settings: Settings, row: dict, fields: dict) -> FourOrigin:
    """Pure projection for comparison. These fields confer no approval."""
    strategy, lot, side, symbol = (row[k] for k in ("strategy", "lot", "side", "symbol"))
    key, meta = row["key"], row["metadata"]
    mode, scope = settings.runtime_mode, fields["account_scope"]
    session = date.fromisoformat(meta["session"])
    origin = {
        **fields, "schema_version": "four_origin.v1",
        "strategy": strategy, "lot": lot, "parent": meta.get("parent"), "session": str(session),
        "horizon_sessions": _HORIZONS.get(strategy),
        **{k: meta[k] for k in ("stop_price", "target_price", "close_exit_at", "review_digest",
                                "watch_digest", "risk_per_share_krw", "window", "reason") if k in meta},
    }
    risk, policy = bind_kis_account_route(
        settings=settings, provider="kis", risk_context={"exchange": "KRX", "four_origin": origin},
        quantity_policy={"kind": "fixed_quantity", "quantity": row["quantity"]},
    )
    identity = f"kai-four-model:{mode}:{scope}:{key}"
    plan_id = str(uuid5(NAMESPACE_URL, identity))
    item_id = str(uuid5(NAMESPACE_URL, identity + ":item"))
    plan = ExecutionPlan(
        id=plan_id, external_plan_id=plan_id, dispatch_batch_key=plan_id, source="kai-four-model", mode=mode,
        status="four_pending", market_date=session, requested_at=_deadline(fields["approved_at"]).astimezone(UTC),
        raw_payload={"four_origin": dict(origin)},
    )
    command = PlaceOrderRequest(
        execution_plan_item_id=item_id, idempotency_key=key, symbol=symbol, side=side, quantity=row["quantity"],
        provider="kis", venue="KRX", asset_class="stock", exchange="KRX", time_in_force="day",
        order_type="limit", limit_price=Decimal(row["limit_price"]), metadata={"four_origin": dict(origin)},
    )
    plan.items.append(ExecutionPlanItem(
        id=item_id, execution_plan_id=plan_id, plan_item_index=0, symbol=symbol, side=side,
        source_plan_item_id=key, source_market_date=session, provider="kis", venue="KRX", asset_class="stock",
        intent=CANONICAL_INTRADAY_WATCH_BUY_INTENT if side == "buy" else "four_sell",
        status="contract_quarantined", quantity_policy=policy, limit_price=command.limit_price,
        time_in_force="day", risk_context=risk,
    ))
    return FourOrigin(plan, command)


def verify_four_origin(
    *, settings: Settings, ledger_path: Path, key: str, now: datetime, item: ExecutionPlanItem,
    read_approval: Callable[..., FourApproval | None] | None = None,
) -> PlaceOrderRequest:
    """Rebuild the canonical command instead of accepting or trusting caller-supplied order fields."""
    expected = build_four_origin(settings=settings, ledger_path=ledger_path, key=key, now=now,
                                 read_approval=read_approval)
    _check(item.plan is not None and item.plan.items == [item] and not item.jobs and not item.broker_orders,
           "unexpected_plan_family")
    _compare_plan(item, expected, submitted=False)
    return expected.command


def _compare_plan(item: ExecutionPlanItem, expected: FourOrigin, *, submitted: bool) -> None:
    for current, original in ((item.plan, expected.plan), (item, expected.plan.items[0])):
        for column in original.__table__.columns:
            name = column.name
            if name in ("created_at", "updated_at", "accepted_at") or (submitted and name == "status"):
                continue
            actual, wanted = getattr(current, name), getattr(original, name)
            if isinstance(wanted, dict):
                _check(_digest(actual) == _digest(wanted), "plan_binding_mismatch")
            else:
                if isinstance(actual, datetime) and actual.utcoffset() is None:
                    actual = actual.replace(tzinfo=UTC)  # SQLite returns UTC columns without offsets.
                _check(actual == wanted, "plan_binding_mismatch")


def check_submitted_four_origin(*, settings: Settings, row: dict, order: BrokerOrder) -> None:
    """Compare the order's historical evidence without issuing or renewing approval."""
    item, meta = order.plan_item, order.request_metadata
    if (not item or not item.plan or item.plan.items != [item] or item.broker_orders != [order]
            or not isinstance(meta, dict)):
        raise ValueError("unexpected_plan_family")
    origin = meta["metadata"]["four_origin"]
    fields = {k: origin[k] for k in FourApproval.model_fields}
    expected = _native_plan(settings, row, fields)
    _check(_digest(origin) == _digest((expected.plan.raw_payload or {})["four_origin"]), "origin_binding_mismatch")
    _compare_plan(item, expected, submitted=True)
    command = expected.command.model_dump(mode="json")
    for key in ("exchange", "time_in_force", "provider", "asset_class", "venue"):
        _check(key not in meta or meta[key] == command[key], "order_route_mismatch")
    for key in ("original_command", "final_broker_command"):
        if key in meta:
            # Routing may add diagnostics to metadata. Only the native origin binds ownership.
            saved = meta[key]
            _check(_digest(saved["metadata"]["four_origin"]) == _digest(origin)
                   and all(saved[k] == value for k, value in command.items() if k != "metadata"),
                   "order_command_mismatch")
