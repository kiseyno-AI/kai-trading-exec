"""Offline, single incident only. Stop all Exec writers before applying a reviewed preview."""

import argparse
import hashlib
import json
import sys
from decimal import Decimal
from pathlib import Path

from sqlalchemy import create_engine, select, text
from sqlalchemy.orm import Session

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "apps/api"))
from app.core.config import load_settings
from app.models.runtime import BrokerOrder, BrokerOrderEvent, ExecutionFill, ExecutionPlanItem
from app.services.reviewed_krx_ex_rights import ISSUE, recover_unsent_krx_stop
from app.services.unsent_protective_stop import StopEvidenceError


def resolve_case(db, symbol, expected_stop, expected_target, convert):
    order = db.scalars(select(BrokerOrder).where(
        BrokerOrder.mode == "live", BrokerOrder.broker_name == "kis", BrokerOrder.side == "sell",
        BrokerOrder.symbol == symbol, BrokerOrder.status == "retry_pending",
    )).one()
    failed = db.scalars(select(BrokerOrderEvent).where(
        BrokerOrderEvent.broker_order_pk == order.id,
        BrokerOrderEvent.event_type == "submit_failed_before_broker_call",
    )).one()
    target = db.scalars(select(ExecutionPlanItem).where(
        ExecutionPlanItem.execution_plan_id == order.plan_item.execution_plan_id,
        ExecutionPlanItem.symbol == symbol, ExecutionPlanItem.status == "target_sell_monitoring",
    )).one()
    values = dict(symbol=symbol, order_id=order.id, item_id=order.execution_plan_item_id,
                  failure_event_id=failed.id, target_item_id=target.id, expected_stop=expected_stop,
                  expected_target=expected_target, convert=convert)
    # Bind immutable order and event evidence to the preview. Live holdings
    # and prices must advance and are independently rechecked under lock.
    history = db.scalars(select(BrokerOrder).where(
        BrokerOrder.mode == "live", BrokerOrder.broker_name == "kis", BrokerOrder.symbol == symbol,
    ).order_by(BrokerOrder.id)).all()
    ids = [row.id for row in history]
    events = db.scalars(select(BrokerOrderEvent).where(
        BrokerOrderEvent.broker_order_pk.in_(ids),
    ).order_by(BrokerOrderEvent.id)).all()
    fills = db.scalars(select(ExecutionFill).where(
        ExecutionFill.broker_order_pk.in_(ids),
    ).order_by(ExecutionFill.id)).all()
    evidence = [
        values, ISSUE, order.plan_item.execution_plan_id,
        [[i.id, i.source_plan_item_id, i.decision_snapshot_id, i.decision_run_id, i.trigger_price,
          i.limit_price, i.quantity_policy] for i in (order.plan_item, target)],
        [[row.id, row.execution_plan_item_id, row.idempotency_key, row.side, row.status, row.quantity,
          row.broker_order_id, row.submitted_at, row.request_metadata.get("execution_scope")
          if isinstance(row.request_metadata, dict) else None] for row in history],
        [[e.id, e.broker_order_pk, e.event_type, e.event_source, e.observed_at, e.normalized_status,
          e.retryable, e.broker_status, e.error_classification, e.request_payload, e.response_payload, e.payload]
         for e in events],
        [[f.id, f.broker_order_pk, f.filled_at, f.quantity, f.price, f.payload] for f in fills],
    ]
    digest = hashlib.sha256(json.dumps(evidence, sort_keys=True, default=str).encode()).hexdigest()
    return values, digest


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--symbol", required=True, choices=[ISSUE["symbol"]])
    parser.add_argument("--expected-stop", type=Decimal, required=True)
    parser.add_argument("--expected-target", type=Decimal, required=True)
    parser.add_argument("--convert-reviewed-exits", action="store_true")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--dispatch-stopped", action="store_true")
    parser.add_argument("--expected-digest")
    args = parser.parse_args()
    if args.apply and not (args.dispatch_stopped and args.expected_digest):
        parser.error("Apply requires stopped writers and the exact reviewed preview digest")
    try:
        settings = load_settings()
        engine = create_engine(settings.database_url, hide_parameters=True)
        if engine.dialect.name != "postgresql":
            raise ValueError("PostgreSQL required")
        with Session(engine, autoflush=False) as db, db.begin():
            db.execute(text("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"))
            if not args.apply:
                db.execute(text("SET TRANSACTION READ ONLY"))
            db.execute(text("SET LOCAL lock_timeout = '1s'"))
            db.execute(text("SET LOCAL statement_timeout = '5s'"))
            values, digest = resolve_case(
                db, args.symbol, args.expected_stop, args.expected_target, args.convert_reviewed_exits,
            )
            if args.expected_digest is not None and args.expected_digest != digest:
                raise StopEvidenceError("preview_mismatch")
            result = recover_unsent_krx_stop(settings=settings, db=db, **values, apply=args.apply)
        print(json.dumps({**result, "conversion_requested": args.convert_reviewed_exits, "digest": digest}))
    except StopEvidenceError as exc:
        parser.exit(1, f"Review refused ({exc}).\n")
    except Exception as exc:  # noqa: BLE001 - never expose broker data
        parser.exit(1, f"Review failed ({type(exc).__name__}).\n")


if __name__ == "__main__":
    main()
