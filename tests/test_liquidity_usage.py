from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.broker.base import BrokerAccountOpenOrder, BrokerAccountSnapshot
from app.core.config import Settings
from app.db.base import Base
from app.models.runtime import BrokerOrder, BrokerOrderEvent, ExecutionFill, ExecutionPlan, ExecutionPlanItem
from app.services.execution_liquidity import LiquidityUsage
from app.services.liquidity_usage import load_liquidity_usage


NOW = datetime(2026, 12, 9, 1, 0, tzinfo=UTC)
WINDOW_START = NOW - timedelta(minutes=10)
SCOPE = {
    "policy_version": 1,
    "provider": "kis",
    "account_scope": "a" * 24,
    "venue": "KIS",
    "asset_class": "stock",
    "exchange": "KRX",
}


@pytest.fixture
def db():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    engine.dispose()


def order(db, *, status="filled", lane=None, **overrides):
    values = {
        "broker_name": "kis", "mode": "paper", "idempotency_key": str(uuid4()),
        "symbol": "009160", "side": "buy", "status": status,
        "quantity": 10, "limit_price": Decimal("1000"),
        "venue": "KIS", "asset_class": "stock",
        "request_metadata": {"exchange": "KRX", "execution_scope": dict(SCOPE)},
    }
    if lane is not None:
        plan = ExecutionPlan(external_plan_id=str(uuid4()), source="core", mode="paper")
        item = ExecutionPlanItem(
            plan=plan, symbol="009160", side="buy", intent="intraday_buy",
            decision_agent_name=lane, quantity_policy={"kind": "shares", "quantity": 10},
        )
        values["plan_item"] = item
    values.update(overrides)
    result = BrokerOrder(**values)
    db.add(result)
    db.flush()
    return result


def fill(db, parent, *, quantity=1, price="1000", at=NOW):
    result = ExecutionFill(
        broker_order=parent, symbol=parent.symbol, side="buy",
        quantity=quantity, price=Decimal(price), filled_at=at,
    )
    db.add(result)
    db.flush()
    return result


def load(db, current, *, snapshot=None, **overrides):
    values = {
        "db": db, "settings": Settings(runtime_mode="paper"),
        "adapter": SimpleNamespace(provider="kis"),
        "current_order": current, "execution_scope": dict(SCOPE),
        "snapshot": snapshot or BrokerAccountSnapshot(observed_at=NOW),
        "evaluated_at": NOW, "window_start_at": WINDOW_START,
    }
    values.update(overrides)
    return load_liquidity_usage(**values)


def test_same_session_actual_fills_include_the_current_order_and_recent_window(db):
    current = order(db, status="submission_pending")
    fill(db, current, quantity=2, price="1020", at=NOW - timedelta(minutes=2))
    prior = order(db, quantity=4)
    fill(db, prior, quantity=3, price="990", at=NOW - timedelta(hours=1))
    fill(db, prior, price="5000", at=NOW - timedelta(days=1))

    usage, reason = load(db, current)

    assert reason is None
    assert usage == LiquidityUsage(
        day_filled_notional=Decimal("5010"),
        recent_filled_notional=Decimal("2040"),
        pending_notional=Decimal("0"),
    )


def test_other_lane_partial_and_previous_session_unknown_reservations_are_shared(db):
    current = order(db, status="submission_pending", lane="signal-decider")
    partial = order(
        db, status="partially_filled", lane="short-term-decider", broker_order_id="partial",
    )
    fill(db, partial, quantity=4, price="980", at=NOW - timedelta(minutes=3))
    order(
        db, status="manual_review_required", quantity=2, limit_price=Decimal("1100"),
        submitted_at=NOW - timedelta(days=1), last_error_code="submit_outcome_unknown",
    )
    snapshot = BrokerAccountSnapshot(observed_at=NOW, open_orders=[
        BrokerAccountOpenOrder(
            symbol="009160", side="buy", quantity=10, remaining_quantity=6,
            broker_order_id="partial", limit_price=Decimal("1000"),
        ),
        BrokerAccountOpenOrder(
            symbol="009160", side="buy", quantity=3, remaining_quantity=3,
            broker_order_id="broker-only", limit_price=Decimal("1050"),
        ),
    ])

    usage, reason = load(db, current, snapshot=snapshot)

    assert reason is None
    assert usage == LiquidityUsage(
        day_filled_notional=Decimal("3920"), recent_filled_notional=Decimal("3920"),
        pending_notional=Decimal("11350"),
    )


def test_only_the_exact_current_reservation_is_excluded_even_in_the_same_family(db):
    current = order(
        db, status="partially_filled", lane="signal-decider", broker_order_id="current",
    )
    fill(db, current, quantity=2)
    order(
        db, status="submission_pending", plan_item=current.plan_item,
        quantity=3, limit_price=Decimal("1100"),
    )
    snapshot = BrokerAccountSnapshot(observed_at=NOW, open_orders=[
        BrokerAccountOpenOrder(
            symbol="009160", side="buy", quantity=10, remaining_quantity=8,
            broker_order_id="current", limit_price=Decimal("1000"),
        ),
    ])

    usage, reason = load(db, current, snapshot=snapshot)

    assert reason is None
    assert usage == LiquidityUsage(
        day_filled_notional=Decimal("2000"), recent_filled_notional=Decimal("2000"),
        pending_notional=Decimal("3300"),
    )


@pytest.mark.parametrize("different", ["provider", "mode", "account", "symbol", "route"])
def test_verified_other_account_routes_modes_and_symbols_are_not_charged(db, different):
    current = order(db, status="submission_pending")
    scope = dict(SCOPE)
    changes = {}
    if different == "provider":
        changes["broker_name"] = scope["provider"] = "alpaca"
    elif different == "mode":
        changes["mode"] = "live"
    elif different == "account":
        scope["account_scope"] = "b" * 24
    elif different == "symbol":
        changes["symbol"] = "005930"
    else:
        changes["venue"] = scope["venue"] = "KRX"
    changes["request_metadata"] = {"exchange": "KRX", "execution_scope": scope}
    peer = order(db, status="partially_filled", **changes)
    fill(db, peer)
    snapshot = BrokerAccountSnapshot(observed_at=NOW, open_orders=[
        BrokerAccountOpenOrder(
            symbol="035420", side="buy", quantity=1, limit_price=Decimal("5000"),
        ),
    ])

    assert load(db, current, snapshot=snapshot) == (LiquidityUsage(), None)


@pytest.mark.parametrize("evidence", ["current", "pending", "filled"])
def test_missing_or_conflicting_local_account_scope_fails_closed(db, evidence):
    current = order(db, status="submission_pending")
    if evidence == "current":
        current.request_metadata = None
    elif evidence == "pending":
        order(db, status="manual_review_required", request_metadata=None)
    else:
        peer = order(db, request_metadata={
            "exchange": "NASD", "execution_scope": dict(SCOPE),
        })
        fill(db, peer)

    assert load(db, current) == (None, "liquidity_usage_scope_indeterminate")


@pytest.mark.parametrize("missing", ["price", "quantity", "broker_price", "coverage"])
def test_unknown_remaining_reservation_or_incomplete_snapshot_fails_closed(db, missing):
    current = order(db, status="submission_pending")
    snapshot = BrokerAccountSnapshot(observed_at=NOW)
    if missing in {"price", "quantity"}:
        order(
            db, status="manual_review_required",
            quantity=None if missing == "quantity" else 2,
            limit_price=None if missing == "price" else Decimal("1000"),
            submitted_at=NOW - timedelta(days=1),
        )
    elif missing == "broker_price":
        snapshot = BrokerAccountSnapshot(observed_at=NOW, open_orders=[
            BrokerAccountOpenOrder(symbol="009160", side="buy", quantity=2),
        ])
    else:
        snapshot = BrokerAccountSnapshot(observed_at=NOW, open_orders_complete=False)

    usage, reason = load(db, current, snapshot=snapshot)

    assert usage is None
    assert reason == (
        "liquidity_usage_open_orders_incomplete" if missing == "coverage"
        else "liquidity_usage_reservation_indeterminate"
    )


def test_day_scope_is_the_krx_calendar_date_and_window_start_is_excluded(db):
    current = order(db, status="submission_pending")
    peer = order(db, quantity=4)
    fill(db, peer, price="1200", at=NOW - timedelta(hours=9))
    fill(db, peer, price="7000", at=NOW - timedelta(hours=11))
    fill(db, peer, price="1500", at=WINDOW_START)
    fill(db, peer, price="1600", at=WINDOW_START + timedelta(microseconds=1))

    assert load(db, current) == (LiquidityUsage(
        day_filled_notional=Decimal("4300"), recent_filled_notional=Decimal("1600"),
    ), None)


def test_conflicting_fill_identity_fails_closed_instead_of_disappearing(db):
    current = order(db, status="submission_pending")
    peer = order(db)
    first = fill(db, peer, price="1000")
    first.broker_fill_id = "conflict"
    second = fill(db, peer, price="1100")
    second.broker_fill_id = "conflict"

    assert load(db, current) == (None, "liquidity_usage_fills_indeterminate")


def test_an_ambiguous_broker_identity_cannot_exclude_another_order_reservation(db):
    current = order(db, status="submission_pending", broker_order_id="duplicate")
    order(db, status="open", broker_order_id="duplicate")
    snapshot = BrokerAccountSnapshot(observed_at=NOW, open_orders=[
        BrokerAccountOpenOrder(
            symbol="009160", side="buy", quantity=10,
            broker_order_id="duplicate", limit_price=Decimal("1000"),
        ),
    ])

    assert load(db, current, snapshot=snapshot) == (
        None, "liquidity_usage_reservation_indeterminate",
    )


def test_future_only_fills_do_not_prove_a_completed_order_has_zero_current_usage(db):
    current = order(db, status="submission_pending")
    future = order(db, quantity=1)
    fill(db, future, at=NOW + timedelta(days=1))

    assert load(db, current) == (None, "liquidity_usage_fills_indeterminate")


def test_repeated_evaluation_refreshes_another_sessions_committed_fills_and_reservation(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'liquidity.db'}")
    Base.metadata.create_all(engine)
    with Session(engine, expire_on_commit=False) as db:
        current = order(db, status="submission_pending")
        peer = order(db, status="partially_filled")
        original_fill = fill(db, peer, quantity=2, price="900")
        db.commit()
        assert load(db, current) == (LiquidityUsage(
            day_filled_notional=Decimal("1800"), recent_filled_notional=Decimal("1800"),
            pending_notional=Decimal("8000"),
        ), None)

        with Session(engine) as writer:
            refreshed_peer = writer.get(BrokerOrder, peer.id)
            refreshed_peer.limit_price = Decimal("1200")
            refreshed_fill = writer.get(ExecutionFill, original_fill.id)
            refreshed_fill.quantity = 3
            refreshed_fill.price = Decimal("950")
            fill(writer, refreshed_peer, quantity=2, price="1100")
            writer.commit()

        current.request_metadata = {**current.request_metadata, "pre_submit_marker": "kept"}
        usage, reason = load(db, current)

        assert reason is None
        assert usage == LiquidityUsage(
            day_filled_notional=Decimal("5050"), recent_filled_notional=Decimal("5050"),
            pending_notional=Decimal("6000"),
        )
        assert current.request_metadata["pre_submit_marker"] == "kept"
    engine.dispose()


@pytest.mark.parametrize(("owner", "persisted_quantity"), [
    ("peer", 0), ("peer", 2), ("current", 0), ("current", 2), ("broker_only", 0),
])
def test_partial_broker_execution_without_complete_actual_fills_is_unknown(
    db, owner, persisted_quantity,
):
    current = order(db, status="submission_pending")
    if owner == "current":
        matching = current
        matching.broker_order_id = "partial-evidence"
    elif owner == "peer":
        matching = order(db, status="partially_filled", broker_order_id="partial-evidence")
    else:
        matching = None
    if persisted_quantity:
        fill(db, matching, quantity=persisted_quantity)
    snapshot = BrokerAccountSnapshot(observed_at=NOW, open_orders=[
        BrokerAccountOpenOrder(
            symbol="009160", side="buy", quantity=10, remaining_quantity=6,
            broker_order_id="partial-evidence", limit_price=Decimal("1000"),
        ),
    ])

    assert load(db, current, snapshot=snapshot) == (
        None, "liquidity_usage_fills_indeterminate",
    )


def test_future_dated_fills_cannot_prove_an_already_executed_broker_quantity(db):
    current = order(db, status="submission_pending")
    peer = order(db, status="partially_filled", broker_order_id="future-partial")
    fill(db, peer, quantity=4, at=NOW + timedelta(minutes=1))
    snapshot = BrokerAccountSnapshot(observed_at=NOW, open_orders=[
        BrokerAccountOpenOrder(
            symbol="009160", side="buy", quantity=10, remaining_quantity=6,
            broker_order_id="future-partial", limit_price=Decimal("1000"),
        ),
    ])

    assert load(db, current, snapshot=snapshot) == (
        None, "liquidity_usage_fills_indeterminate",
    )


@pytest.mark.parametrize(("submission", "actual_quantity", "expected"), [
    (NOW - timedelta(minutes=5), 0, None),
    (NOW - timedelta(minutes=5), 2, None),
    (NOW - timedelta(minutes=5), 10, Decimal("10000")),
    (NOW - timedelta(days=1), 0, None),
    (None, 0, None),
    (NOW + timedelta(minutes=1), 0, None),
])
def test_filled_orders_submitted_this_session_require_complete_actual_fills(
    db, submission, actual_quantity, expected,
):
    current = order(db, status="submission_pending")
    peer = order(
        db, status="filled", broker_order_id="complete", submitted_at=submission,
        last_broker_sync_at=NOW - timedelta(minutes=1),
    )
    if actual_quantity:
        fill(db, peer, quantity=actual_quantity)

    result = load(db, current)

    if expected is None:
        assert result == (None, "liquidity_usage_fills_indeterminate")
    else:
        assert result == (LiquidityUsage(
            day_filled_notional=expected, recent_filled_notional=expected,
        ), None)


@pytest.mark.parametrize(("price", "filled_at"), [
    ("0", NOW),
    ("1000", NOW - timedelta(minutes=10)),
    ("1000", NOW + timedelta(minutes=1)),
])
def test_completed_quantity_requires_valid_actual_price_and_submission_chronology(db, price, filled_at):
    current = order(db, status="submission_pending")
    peer = order(db, submitted_at=NOW - timedelta(minutes=5))
    fill(db, peer, quantity=10, price=price, at=filled_at)

    assert load(db, current) == (None, "liquidity_usage_fills_indeterminate")


def test_missing_fills_in_another_verified_account_do_not_block_this_account(db):
    current = order(db, status="submission_pending")
    order(db, submitted_at=NOW - timedelta(minutes=5), request_metadata={
        "exchange": "KRX", "execution_scope": {**SCOPE, "account_scope": "b" * 24},
    })

    assert load(db, current) == (LiquidityUsage(), None)


@pytest.mark.parametrize("evidence", ["old_filled_partial", "canceled_raw", "expired_event"])
def test_terminal_execution_progress_without_complete_actual_fills_is_unknown(db, evidence):
    current = order(db, status="submission_pending")
    peer = order(
        db, status="filled" if evidence == "old_filled_partial" else evidence.split("_")[0],
        submitted_at=NOW - timedelta(days=1),
    )
    if evidence == "old_filled_partial":
        fill(db, peer, quantity=2, at=NOW - timedelta(days=1))
    elif evidence == "canceled_raw":
        peer.raw_broker_payload = {"ord_qty": "10", "tot_ccld_qty": "4", "rmn_qty": "0"}
    else:
        db.add(BrokerOrderEvent(
            broker_order=peer, event_type="reconcile_result", event_source="reconciliation",
            normalized_status="expired", payload={"filled_quantity": 4}, observed_at=NOW,
        ))

    assert load(db, current) == (None, "liquidity_usage_fills_indeterminate")


def test_explicit_zero_broker_fill_proof_preserves_a_canceled_retry(db):
    current = order(db, status="submission_pending")
    order(db, status="canceled", response_metadata={"filled_quantity": 0})

    assert load(db, current) == (LiquidityUsage(), None)


@pytest.mark.parametrize("submission", [None, NOW - timedelta(days=2)])
def test_complete_old_fills_prove_zero_current_usage_without_inferring_trade_date(db, submission):
    current = order(db, status="submission_pending")
    peer = order(db, submitted_at=submission, last_broker_sync_at=NOW)
    fill(db, peer, quantity=10, at=NOW - timedelta(days=1))

    assert load(db, current) == (LiquidityUsage(), None)


@pytest.mark.parametrize(("quantity", "expected"), [(4, "4000"), (6, "6000")])
def test_canceled_positive_progress_is_covered_by_complete_actual_economics(db, quantity, expected):
    current = order(db, status="submission_pending")
    peer = order(
        db, status="canceled", submitted_at=NOW - timedelta(minutes=5),
        response_metadata={"filled_quantity": 4},
    )
    fill(db, peer, quantity=quantity, at=NOW - timedelta(minutes=2))

    assert load(db, current) == (LiquidityUsage(
        day_filled_notional=Decimal(expected), recent_filled_notional=Decimal(expected),
    ), None)


def test_canceled_status_without_fill_progress_proof_is_unknown(db):
    current = order(db, status="submission_pending")
    order(db, status="canceled")

    assert load(db, current) == (None, "liquidity_usage_fills_indeterminate")


@pytest.mark.parametrize("hint", [None, True, "bad", "NaN", "-1", "1.5"])
def test_malformed_terminal_progress_is_not_promoted_to_zero(db, hint):
    current = order(db, status="submission_pending")
    order(db, status="canceled", raw_broker_payload={"filled_quantity": hint})

    assert load(db, current) == (None, "liquidity_usage_fills_indeterminate")


def test_latest_reconciliation_anomaly_invalidates_an_apparent_zero_fill(db):
    current = order(db, status="submission_pending")
    peer = order(db, status="expired")
    db.add(BrokerOrderEvent(
        broker_order=peer, event_type="reconcile_result", event_source="reconciliation",
        payload={"filled_quantity": 0, "fill_delta_anomalies": [{"code": "invalid_delta"}]},
        observed_at=NOW,
    ))

    assert load(db, current) == (None, "liquidity_usage_fills_indeterminate")


def test_before_submission_failure_and_rejection_do_not_create_a_new_fill_claim(db):
    current = order(db, status="submission_pending")
    order(db, status="failed")
    order(db, status="rejected")

    assert load(db, current) == (LiquidityUsage(), None)


def test_repeated_evaluation_refreshes_events_and_preserves_prior_positive_progress(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'progress.db'}")
    Base.metadata.create_all(engine)
    with Session(engine, expire_on_commit=False) as db:
        current = order(db, status="submission_pending")
        peer = order(
            db, status="canceled", submitted_at=NOW - timedelta(minutes=5),
            raw_broker_payload={"tot_ccld_qty": "0"},
            last_broker_sync_at=NOW - timedelta(minutes=4),
        )
        original = BrokerOrderEvent(
            broker_order=peer, event_type="reconcile_result", event_source="reconciliation",
            payload={"filled_quantity": 0}, observed_at=NOW - timedelta(minutes=4),
        )
        db.add(original)
        db.commit()
        assert load(db, current) == (LiquidityUsage(), None)

        with Session(engine) as writer:
            changed = writer.get(BrokerOrderEvent, original.id)
            changed.payload = {"filled_quantity": 4}
            changed.observed_at = NOW - timedelta(minutes=3)
            writer.get(BrokerOrder, peer.id).last_broker_sync_at = NOW - timedelta(minutes=1)
            writer.add(BrokerOrderEvent(
                broker_order_pk=peer.id, event_type="reconcile_result", event_source="realtime",
                payload={"filled_quantity": 0}, observed_at=NOW - timedelta(minutes=1),
            ))
            writer.commit()

        assert load(db, current) == (None, "liquidity_usage_fills_indeterminate")

        with Session(engine) as writer:
            fill(writer, writer.get(BrokerOrder, peer.id), quantity=4,
                 at=NOW - timedelta(minutes=3, seconds=30))
            writer.commit()

        assert load(db, current) == (LiquidityUsage(
            day_filled_notional=Decimal("4000"), recent_filled_notional=Decimal("4000"),
        ), None)
    engine.dispose()


def test_repeated_evaluation_accepts_later_verified_zero_after_malformed_evidence(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'corrected-progress.db'}")
    Base.metadata.create_all(engine)
    with Session(engine, expire_on_commit=False) as db:
        current = order(db, status="submission_pending")
        peer = order(
            db, status="canceled", raw_broker_payload={"filled_quantity": "bad"},
            last_broker_sync_at=NOW - timedelta(minutes=4),
        )
        db.add(BrokerOrderEvent(
            broker_order=peer, event_type="reconcile_result", event_source="reconciliation",
            payload={"filled_quantity": "bad"}, observed_at=NOW - timedelta(minutes=4),
        ))
        db.commit()
        assert load(db, current) == (None, "liquidity_usage_fills_indeterminate")

        with Session(engine) as writer:
            writer.get(BrokerOrder, peer.id).last_broker_sync_at = NOW - timedelta(minutes=1)
            writer.add(BrokerOrderEvent(
                broker_order_pk=peer.id, event_type="reconcile_result", event_source="reconciliation",
                payload={"filled_quantity": 0}, observed_at=NOW - timedelta(minutes=1),
            ))
            writer.commit()

        assert load(db, current) == (LiquidityUsage(), None)
    engine.dispose()


def test_same_observation_conflicting_event_evidence_cannot_choose_the_zero(db):
    current = order(db, status="submission_pending")
    peer = order(db, status="canceled")
    for value in (0, "bad"):
        db.add(BrokerOrderEvent(
            broker_order=peer, event_type="reconcile_result", event_source="reconciliation",
            payload={"filled_quantity": value}, observed_at=NOW,
        ))

    assert load(db, current) == (None, "liquidity_usage_fills_indeterminate")


def test_older_open_zero_cannot_prove_a_later_terminal_observation_without_progress(db):
    current = order(db, status="submission_pending")
    peer = order(
        db, status="canceled", last_broker_sync_at=NOW,
        raw_broker_payload={"filled_quantity": 0},
    )
    db.add_all([
        BrokerOrderEvent(
            broker_order=peer, event_type="reconcile_result", event_source="reconciliation",
            normalized_status="open", payload={"filled_quantity": 0},
            observed_at=NOW - timedelta(minutes=1),
        ),
        BrokerOrderEvent(
            broker_order=peer, event_type="reconcile_result", event_source="reconciliation",
            normalized_status="canceled", payload={"status": "canceled"}, observed_at=NOW,
        ),
    ])

    assert load(db, current) == (None, "liquidity_usage_fills_indeterminate")


def test_terminal_progress_missing_from_latest_observation_cannot_reuse_old_positive_total(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'latest-total.db'}")
    Base.metadata.create_all(engine)
    with Session(engine, expire_on_commit=False) as db:
        current = order(db, status="submission_pending")
        peer = order(
            db, status="canceled", submitted_at=NOW - timedelta(minutes=5),
            last_broker_sync_at=NOW - timedelta(minutes=1),
            raw_broker_payload={"filled_quantity": 4},
        )
        fill(db, peer, quantity=4, at=NOW - timedelta(minutes=3))
        db.add_all([
            BrokerOrderEvent(
                broker_order=peer, event_type="reconcile_result", event_source="reconciliation",
                normalized_status="open", payload={"filled_quantity": 4},
                observed_at=NOW - timedelta(minutes=2),
            ),
            BrokerOrderEvent(
                broker_order=peer, event_type="reconcile_result", event_source="reconciliation",
                normalized_status="canceled", payload={"status": "canceled"},
                observed_at=NOW - timedelta(minutes=1),
            ),
        ])
        db.commit()

        assert load(db, current) == (None, "liquidity_usage_fills_indeterminate")

        with Session(engine) as writer:
            writer.get(BrokerOrder, peer.id).last_broker_sync_at = NOW
            writer.add(BrokerOrderEvent(
                broker_order_pk=peer.id, event_type="reconcile_result", event_source="reconciliation",
                normalized_status="canceled", payload={"filled_quantity": 4}, observed_at=NOW,
            ))
            writer.commit()

        assert load(db, current) == (LiquidityUsage(
            day_filled_notional=Decimal("4000"), recent_filled_notional=Decimal("4000"),
        ), None)
    engine.dispose()


@pytest.mark.parametrize("evidence", ["unmatched_future", "unmatched_past", "current_future", "foreign_future"])
def test_local_fill_evidence_is_validated_before_reducing_any_reservation(db, evidence):
    current = order(db, status="submission_pending")
    if evidence == "current_future":
        peer = current
    else:
        metadata = {"exchange": "KRX", "execution_scope": dict(SCOPE)}
        if evidence == "foreign_future":
            metadata["execution_scope"]["account_scope"] = "b" * 24
        peer = order(db, status="partially_filled", request_metadata=metadata)
    fill(db, peer, quantity=9, at=(
        NOW - timedelta(minutes=1) if evidence == "unmatched_past"
        else NOW + timedelta(minutes=1)
    ))

    result = load(db, current)

    if evidence in {"unmatched_future", "current_future"}:
        assert result == (None, "liquidity_usage_fills_indeterminate")
    elif evidence == "unmatched_past":
        assert result == (LiquidityUsage(
            day_filled_notional=Decimal("9000"), recent_filled_notional=Decimal("9000"),
            pending_notional=Decimal("1000"),
        ), None)
    else:
        assert result == (LiquidityUsage(), None)


def test_current_fill_refresh_without_snapshot_own_row_preserves_dirty_metadata(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'current-fill.db'}")
    Base.metadata.create_all(engine)
    with Session(engine, expire_on_commit=False) as db:
        current = order(db, status="submission_pending")
        db.commit()
        assert load(db, current) == (LiquidityUsage(), None)

        with Session(engine) as writer:
            fill(writer, writer.get(BrokerOrder, current.id), quantity=9,
                 at=NOW + timedelta(minutes=1))
            writer.commit()

        current.request_metadata = {**current.request_metadata, "pre_submit_marker": "kept"}

        assert load(db, current) == (None, "liquidity_usage_fills_indeterminate")
        assert current.request_metadata["pre_submit_marker"] == "kept"
    engine.dispose()
