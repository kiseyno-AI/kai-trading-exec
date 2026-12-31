"""Private four-model execution. The broker identity is derived exclusively from the enrolled route."""

import re
from collections.abc import Callable
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.api.schemas.execution import PlaceOrderRequest
from app.broker.kis import KIS_LIVE_API_BASE_URL, KisBrokerAdapter, _before_cash_send
from app.broker.kis_token_coordinator import issue_shared_kis_token
from app.core.krx_hours import KST
from app.models.runtime import BrokerOrder, BrokerOrderEvent, ExecutionPlanItem
from app.services import broker_orders
from app.services.execution_account_route import configured_kis_account_reference
from app.services.four_account import four_account_scope
from app.services.four_final_checks import NativeAccountLoss, check_final_risk
from app.services.four_issuer import FourIssuer, check_stock_review
from app.services.four_origin import (
    build_four_origin,
    check_submitted_four_origin,
    four_inventory_digest,
    four_reservation_digest,
    verify_four_origin,
)
from app.services.four_routes import AccountBook, SplitAccounts
from app.services.four_submission import (
    reconcile_submission,
    record_outcome,
    record_submission,
)
from app.services.position_identity import (
    build_position_identity,
    execution_scope_payload,
)
from app.services.runtime_transitions import apply_broker_order_status

# A single trusted cycle may prefetch account data before the short quote window.
# The consumer still checks freshness, scope, completeness and limits at both locks.
@dataclass(frozen=True, repr=False)
class _CycleData:
    gateway: "FourGateway"
    settings: object
    snapshot: object
    stock_adapter: KisBrokerAdapter | None = None


_cycle_snapshot: ContextVar[_CycleData | tuple[()] | None] = ContextVar("four_cycle_snapshot", default=None)


def prepare_four_snapshot(gateway, adapter, token):
    saved = _cycle_snapshot.get()
    if saved and saved.stock_adapter is not None:
        if saved.gateway is not gateway or saved.stock_adapter is not adapter or saved.settings is not adapter.settings:
            raise ValueError("untrusted_stock_transport")
    snapshot = adapter.get_account_snapshot(token)
    if saved is not None:
        _cycle_snapshot.set(_CycleData(gateway, adapter.settings, snapshot, saved.stock_adapter if saved else None))
    return snapshot


def _submission_snapshot(gateway, adapter, token):
    saved = _cycle_snapshot.get()
    if saved:
        _cycle_snapshot.set(())
        if saved.gateway is gateway and saved.settings == adapter.settings and saved.snapshot is not None:
            return saved.snapshot
    return adapter.get_account_snapshot(token)


def _quote(adapter, token, command, day):
    if adapter.is_krx_trading_day(token, market_date=day) is not True:
        raise ValueError("krx_session_unverified")
    if (command.side == "buy" and adapter.settings.runtime_mode == "live"
            and adapter.krx_entry_block_reason(token, symbol=command.symbol, market_date=day)):
        raise ValueError("krx_symbol_restricted")
    return read_four_book(adapter, token, command.symbol)


def read_four_book(adapter, token, symbol):
    ctx = adapter.get_live_market_context(token, symbol=symbol)
    if not ctx or ctx.symbol != symbol or ctx.exchange != "KRX" or (
        ctx.freshness_source != "kis_exchange_orderbook_time" or ctx.normal_ordering_available is False
    ):
        raise ValueError("unverified_quote")
    raw = ctx.payload["output"]
    if (raw.get("stck_shrn_iscd", symbol) != symbol
            or any(raw.get(f) == "Y" for f in ("temp_stop_yn", "trht_yn", "tr_stop_yn"))):
        raise ValueError("krx_symbol_restricted")
    result = {"symbol": ctx.symbol, "observed_at": ctx.observed_at.isoformat(), "halted": False}
    for name, value in (("bid", ctx.bid), ("ask", ctx.ask),
                        ("ask_size", raw.get("askp_rsqn1")), ("bid_size", raw.get("bidp_rsqn1"))):
        if not re.fullmatch(r"[0-9]{1,16}(?:\.0+)?", str(value)):
            raise ValueError("unverified_quote")
        result[name] = int(Decimal(value))
    return result


def _capacity(adapter, token, command):
    if command.side == "sell":
        return None
    proof = adapter.get_domestic_cash_capacity(
        access_token=token, symbol=command.symbol, limit_price=command.limit_price,
    )
    if (proof.provider != "kis" or proof.account_reference != configured_kis_account_reference(adapter.settings)
            or proof.runtime_mode != adapter.settings.runtime_mode or proof.symbol != command.symbol
            or proof.requested_price != command.limit_price or proof.exchange != "KRX" or proof.currency != "KRW"
            or proof.no_misu_buying_quantity < command.quantity
            or min(proof.orderable_cash_krw, proof.no_misu_buying_amount_krw) < command.limit_price * command.quantity
            or proof.cma_included or proof.overseas_included or proof.source_order_type != "00"):
        raise ValueError("cash_capacity_insufficient")
    return proof.received_at


@dataclass(frozen=True, repr=False)
class FourGateway:
    routes: SplitAccounts
    issuer: FourIssuer
    lab_url: str | None = None
    lab_token: str | None = None
    clock: Callable[[], datetime] | None = None

    def _now(self):
        if self.clock and self.issuer.authority.settings.runtime_mode == "mock":
            return self.clock().astimezone(KST)
        return datetime.now(KST)

    def _route(self, strategy):
        route = self.routes.resolve(strategy, now=self._now())
        if (type(self.issuer) is not FourIssuer or self.issuer.authority.settings != route.settings
                or self.issuer.ledger_path != route.path):
            raise ValueError("wrong_issuer_route")
        return route

    def _transport(self, route):
        settings = route.settings
        if settings.runtime_mode == "mock":
            if (not self.clock or not self.lab_token
                    or not re.fullmatch(r"http://127\.0\.0\.1:[0-9]{4,5}", self.lab_url or "")
                    or not 1024 <= int(self.lab_url.split(":")[-1]) <= 65535):
                raise ValueError("mock_transport_required")
            # Local KIS uses the paper TR codes, even when the execution book is mock.
            return KisBrokerAdapter(settings=settings.model_copy(update={
                "runtime_mode": "paper", "kis_mock_base_url": self.lab_url,
                "kis_token_cache_directory": str(route.path.parent), "kis_min_request_interval_seconds": 0,
            })), self.lab_token
        if (settings.runtime_mode != "live" or settings.kis_base_url != KIS_LIVE_API_BASE_URL
                or any(x is not None for x in (self.lab_url, self.clock, self.lab_token))):
            raise ValueError("unverified_transport")
        # Only a live stock adapter created here can carry its own dated KRX
        # checks into dispatch. The shared token is still acquired on every call.
        saved = _cycle_snapshot.get()
        stock = route is self.routes.stock
        if (stock and saved and saved.gateway is self and saved.settings is settings
                and saved.snapshot is not None and type(saved.stock_adapter) is KisBrokerAdapter
                and saved.stock_adapter.settings is settings):
            adapter = saved.stock_adapter
            _cycle_snapshot.set(_CycleData(self, settings, saved.snapshot))
        else:
            adapter = KisBrokerAdapter(settings=settings)
        grant = issue_shared_kis_token(settings=settings, issue_token=adapter.authenticate)
        if stock and saved == ():
            _cycle_snapshot.set(_CycleData(self, settings, None, adapter))
        return adapter, grant.access_token

    def execute(self, *, db: Session, strategy: str, key: str | None, packet: dict, inputs: dict,
                signature: str | None = None, parent: str | None = None, leg_index: int = 0) -> dict:
        route = self._route(strategy)
        settings = route.settings
        if db.in_transaction() or not settings.automation_enabled:
            raise ValueError("automation_unavailable")
        if key is not None and settings.runtime_mode != "mock":
            raise ValueError("pre_reserved_rehearsal_only")
        mock = self._transport(route) if settings.runtime_mode == "mock" else None
        if key is None:
            key = self.issuer.reserve_and_issue(packet=packet, inputs=inputs, signature=signature,
                                                parent=parent, leg_index=leg_index)
        else:
            self.issuer.issue(key=key, packet=packet, inputs=inputs, signature=signature)
        authority = self.issuer.authority
        with db.begin():
            self.routes.prepare(db=db, strategy=strategy, key=key, authority=authority, now=self._now())
        command = build_four_origin(settings=settings, ledger_path=route.path, key=key, now=self._now(),
                                    read_approval=authority.read_approval).command
        adapter, token = mock or self._transport(route)
        dispatch = NativeDispatch(self, route, adapter, token, strategy, key, inputs)
        result = broker_orders.place_broker_order(
            settings=settings, db=db, adapter=adapter, command=command,
            request_source="kai-four-model", _native=dispatch,
        )
        if result.status_code != 201:
            raise ValueError("unknown_submission_requires_reconciliation")
        return self._reconcile(db, route, key, adapter, token)

    def reconcile(self, *, db: Session, strategy: str, key: str) -> dict:
        route = self._route(strategy)
        row = route.ledger.order(key)
        if not row or row["strategy"] != strategy:
            raise ValueError("wrong_reconciliation_route")
        return self._reconcile(db, route, key, *self._transport(route))

    @staticmethod
    def _reconcile(db, route, key, adapter, token):
        settings = route.settings
        with db.begin():
            order = db.scalars(select(BrokerOrder).where(
                BrokerOrder.mode == settings.runtime_mode, BrokerOrder.idempotency_key == key,
                BrokerOrder.broker_name == "kis",
                BrokerOrder.request_metadata["metadata"]["four_origin"]["account_scope"].as_string()
                == four_account_scope(settings),
            ).execution_options(populate_existing=True)).one_or_none()
            if not order or not order.broker_order_id or not order.submitted_at:
                raise ValueError("unconfirmed_submission")
            number, symbol, stamp = order.broker_order_id, order.symbol, order.submitted_at
            if stamp.utcoffset() is None:
                stamp = stamp.replace(tzinfo=UTC)
        receipt = adapter.reconcile_order(token, number, expected_symbol=symbol, submitted_at=stamp)
        return reconcile_submission(db=db, settings=settings, ledger_path=route.path, key=key, result=receipt)


@contextmanager
def _submission_transaction(db: Session):
    # The shared loss writer commits its rejection and then reloads it. An
    # enclosing Session.begin() context would forbid that follow-up read.
    db.begin()
    try:
        yield
        db.commit()
    except BaseException:
        db.rollback()
        raise


@dataclass(frozen=True, repr=False)
class NativeDispatch:
    gateway: FourGateway
    route: AccountBook
    broker: KisBrokerAdapter
    token: str = field(repr=False)
    strategy: str
    key: str
    inputs: dict = field(repr=False)

    def submit(self, *, settings, db, adapter, command: PlaceOrderRequest):
        if (adapter is not self.broker or self.gateway._route(self.strategy) != self.route
                or settings != self.route.settings or self.key != command.idempotency_key
                or not settings.automation_enabled or db.in_transaction()):
            raise ValueError("invalid_native_dispatch")
        authority = self.gateway.issuer.authority
        ledger = self.route.ledger
        now = self.gateway._now
        row = ledger.order(self.key)
        if not row or row["strategy"] != self.strategy or row["state"] != "reserved":
            raise ValueError("reservation_unavailable")
        snapshot = _submission_snapshot(self.gateway, adapter, self.token)
        capacity_stamp = _capacity(adapter, self.token, command)
        quote = _quote(adapter, self.token, command, now().date())
        if settings.runtime_mode == "live" and command.symbol == "122630" and command.side == "buy":
            backing = read_four_book(adapter, self.token, "069500")
            if not 0 < backing["bid"] <= backing["ask"] or backing["bid_size"] <= 0:
                raise ValueError("invalid_ordinary_backing")
            quote.update(backing_bid=backing["bid"], backing_observed_at=backing["observed_at"])
        scope = execution_scope_payload(
            identity=build_position_identity(settings=settings, provider="kis", exchange="KRX"),
            venue="KRX", asset_class="stock",
        )

        def lock_intent():
            broker_orders._acquire_cross_process_order_intent_lock(
                settings=settings, db=db, adapter=adapter, command=command, execution_scope=scope,
            )

        def final_check(item, pending=None):
            try:
                check_final_risk(
                    settings=settings, adapter=adapter, command=command, row=row, item=item,
                    db=db, snapshot=snapshot, quote=quote, ledger=ledger, now=now(),
                )
                if self.strategy in {"short", "signal"} and command.side == "buy":
                    from app.services import four_review_seal
                    from app.services.four_review_limits import review_limits

                    policy, _ = self.gateway.issuer._read_policy("stock")
                    if four_review_seal.independent(policy):
                        # A legacy stop or another reservation may change after the seal.
                        # Reprice under each account lock, excluding only this unsent claim.
                        current_limits = review_limits(
                            settings, adapter, snapshot, ledger, symbol=command.symbol, strategy=self.strategy,
                            quote=quote, now=now(), db=db, exclude_key=self.key,
                        )
                        if any(self.inputs["limits"][k] > value for k, value in current_limits.items()):
                            raise ValueError("stock_review_limits_changed")
            except NativeAccountLoss as loss:
                # Keep the account lock through the durable latch and reuse this
                # claim's pending journal if we have reached the second check.
                result = broker_orders._persist_account_gate_block(
                    settings=settings, db=db, adapter=adapter, command=command, original_command=command,
                    request_source="kai-four-model", plan_item=item, route_decision=None,
                    decision=loss.decision, existing_order=pending, observed_at=loss.observed_at,
                    final_boundary_recheck=pending is not None,
                )
                if result.status_code == 409 and result.payload.get("duplicate") is False:
                    ledger.reject(
                        self.key, unsent_evidence=f"submission_blocked:{pending.id}" if pending is not None else None,
                    )
                raise

        with _submission_transaction(db):
            lock_intent()
            item = db.get(ExecutionPlanItem, command.execution_plan_item_id, with_for_update=True, populate_existing=True)
            expected = verify_four_origin(settings=settings, ledger_path=self.route.path, key=self.key,
                                          item=item, now=now(), read_approval=authority.read_approval)
            if command != expected:
                raise ValueError("order_command_mismatch")
            final_check(item)
            order_id = record_submission(db=db, settings=settings, command=command, now=now())
            if not ledger.claim_submission(self.key, now=now()):
                raise ValueError("claim_already_taken")
        # The journal and single-use claim must survive a crash before any transport I/O.
        transport_started = False
        try:
            with _submission_transaction(db):
                lock_intent()
                db.expire_all()
                order = db.get(BrokerOrder, order_id, with_for_update=True)
                if order.status != "submission_pending" or order.broker_order_id:
                    raise ValueError("submission_not_pending")
                check_submitted_four_origin(settings=settings, row=row, order=order)

                # Keep SQL and account checks outside the broker's short send lease.
                final_check(order.plan_item, order)

                def guard(admission):
                    nonlocal transport_started
                    if transport_started:
                        raise ValueError("duplicate_native_post")
                    family = "stock" if self.strategy in {"short", "signal"} else "etf"
                    policy, _ = self.gateway.issuer._read_policy(family)
                    if family == "stock" and command.side == "buy":
                        check_stock_review(self.gateway.issuer, policy, self.inputs, now())
                    current = ledger.order(self.key)
                    approval = authority.read_approval(
                        account_scope=four_account_scope(settings), mode=settings.runtime_mode, key=self.key,
                    )
                    if (not approval or current["state"] != "unknown" or current["broker_id"]
                            or approval.reservation_digest != four_reservation_digest(current)
                            or approval.inventory_digest != four_inventory_digest(current, ledger.orders())
                            or any(command.metadata["four_origin"].get(k) != v
                                   for k, v in approval.model_dump(mode="json").items())
                            or not now() < approval.expires_at
                            or capacity_stamp and not timedelta(0) <= now() - capacity_stamp < timedelta(seconds=3)):
                        raise ValueError("final_approval_invalid")
                    if (settings.runtime_mode == "live" or admission is not None) and (
                            admission is None or not admission.is_current()):
                        raise ValueError("expired_kis_admission")
                    transport_started = True

                marker = _before_cash_send.set(guard)
                try:
                    ack = broker_orders._place_at_broker(
                        adapter=adapter, access_token=self.token, command=command, routed_command=command, route_decision=None,
                    )
                finally:
                    _before_cash_send.reset(marker)
        except Exception:
            # Only this holder of the durable claim can prove that transport never started.
            aborted = False
            with db.begin():
                lock_intent()
                journal = db.get(BrokerOrder, order_id, with_for_update=True, populate_existing=True)
                if (journal and journal.idempotency_key == self.key and not journal.broker_order_id
                        and journal.status == "submission_pending"):
                    if transport_started:
                        record_outcome(db=db, settings=settings, order_id=order_id, uncertain=True)
                    else:
                        apply_broker_order_status(order=journal, status="failed")
                        journal.last_error_retryable = False
                        journal.events.append(BrokerOrderEvent(
                            event_type="four_aborted_before_send", event_source="submission",
                            normalized_status="failed", observed_at=now().astimezone(UTC),
                        ))
                        aborted = True
            if aborted:
                ledger.reject(self.key, unsent_evidence=f"four_aborted_before_send:{order_id}")
            raise
        with db.begin():
            ok = record_outcome(db=db, settings=settings, order_id=order_id, ack=ack)
        return broker_orders.PlaceBrokerOrderResult(status_code=201 if ok else 409, payload={"accepted": ok})
