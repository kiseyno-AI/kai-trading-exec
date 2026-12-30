"""Exercise independent mock authorization against a reloaded Exec database."""

from datetime import datetime

import pytest
from app.core.config import Settings
from app.db.base import Base
from app.models.runtime import ExecutionPlanItem, RuntimeControlState
from app.services.account_drawdown_recovery import recovery_account_fingerprint
from app.services.four_ledger import FourLedger
from app.services.four_origin import (
    FourApproval,
    four_inventory_digest,
    four_reservation_digest,
    verify_four_origin,
)
from app.services.four_staged import stage_four_origin
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from test_four_execution import NOW, entry


class MockBook(FourLedger):
    def __init__(self, path):
        self.settings = Settings(
            runtime_mode="mock", runtime_broker_provider="kis", automation_enabled=True,
            kis_account_number="12345678", kis_account_product_code="01",
            account_drawdown_recovery_scope_secret="mock-only-opaque-scope-at-least-32-bytes",
        )
        self.scope = recovery_account_fingerprint(self.settings)
        self.path = path
        super().__init__(path, account_scope=self.scope, mode="mock")
        self.engine = create_engine(f"sqlite:///{path}.plans")
        Base.metadata.create_all(self.engine)
        with Session(self.engine) as db:
            if not db.get(RuntimeControlState, "global"):
                db.add(RuntimeControlState(id="global", mode="mock", paused=False))
                db.commit()
        # Force a fresh connection to the persisted plan database.
        self.engine.dispose()

    def context(self, order, now):
        row = self.order(order["key"])
        proof = FourApproval(
            mode="mock", account_scope=self.scope, key=row["key"], approved_at=now,
            expires_at=datetime.fromisoformat(row["metadata"]["expires_at"]),
            reservation_digest=four_reservation_digest(row),
            evidence_digest="c" * 64, capital_digest="d" * 64, leverage_digest="e" * 64,
            inventory_digest=four_inventory_digest(row, self.orders()),
        )
        return {"settings": self.settings, "ledger_path": self.path, "key": row["key"],
                "now": now, "read_approval": lambda **_: proof}

    def command(self, order, now):
        ctx = self.context(order, now)
        with Session(self.engine) as db, db.begin():
            item_id = stage_four_origin(db=db, **ctx)
        with Session(self.engine) as db:
            item = db.get(ExecutionPlanItem, item_id)
            assert item.status == "contract_quarantined" and not item.jobs
            return verify_four_origin(item=item, **ctx)


def test_staging_binds_an_immutable_single_plan_without_order_authority(tmp_path):
    ledger = MockBook(tmp_path / "model.db")
    ledger.initialize(4_000_000)
    order = entry(ledger)
    command = ledger.command(order, NOW)
    assert ledger.command(order, NOW) == command
    assert ledger.order(order["key"])["state"] == "reserved"
    with Session(ledger.engine) as db, db.begin():
        db.get(ExecutionPlanItem, command.execution_plan_item_id).limit_price += 10
    with pytest.raises(ValueError, match="plan_binding_mismatch"):
        ledger.command(order, NOW)


def test_missing_approval_and_pause_do_not_persist_a_plan(tmp_path):
    ledger = MockBook(tmp_path / "model.db")
    ledger.initialize(4_000_000)
    order = entry(ledger)
    ctx = ledger.context(order, NOW)
    with Session(ledger.engine) as db:
        with pytest.raises(ValueError, match="approval_missing"):
            stage_four_origin(db=db, **{**ctx, "read_approval": None})
        db.get(RuntimeControlState, "global").paused = True
        db.commit()
        with pytest.raises(ValueError, match="runtime"):
            stage_four_origin(db=db, **ctx)
        assert not db.query(ExecutionPlanItem).count()


def test_outer_transaction_owns_staged_plan(tmp_path):
    ledger = MockBook(tmp_path / "model.db")
    ledger.initialize(4_000_000)
    ctx = ledger.context(entry(ledger), NOW)
    with Session(ledger.engine) as db:
        stage_four_origin(db=db, **ctx)
        db.rollback()
        assert not db.query(ExecutionPlanItem).count()


@pytest.mark.parametrize("change", ["revoked", "expired", "digest"])
def test_approved_staging_cannot_replay_after_evidence_changes(tmp_path, change):
    ledger = MockBook(tmp_path / "model.db")
    ledger.initialize(4_000_000)
    order = entry(ledger)
    ctx = ledger.context(order, NOW)
    command = ledger.command(order, NOW)
    proof = ctx["read_approval"]()
    if change == "expired":
        ctx["now"] = proof.expires_at
    else:
        changed = None if change == "revoked" else proof.model_copy(update={"reservation_digest": "0" * 64})
        ctx["read_approval"] = lambda **_: changed
    with Session(ledger.engine) as db:
        with pytest.raises(ValueError, match="approval"):
            stage_four_origin(db=db, **ctx)
        assert db.get(ExecutionPlanItem, command.execution_plan_item_id).status == "contract_quarantined"
        assert ledger.order(order["key"])["state"] == "reserved"
