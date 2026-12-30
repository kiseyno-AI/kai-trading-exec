"""Resolve strategy ownership before reading a quote, staging a plan or reconciling."""

import sqlite3
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy.orm import Session

from app.api.schemas.execution import PlaceOrderRequest
from app.core.config import Settings
from app.core.krx_hours import KST
from app.models.runtime import ExecutionPlanItem
from app.services.four_account import four_account_scope
from app.services.four_authority import FourAuthority
from app.services.four_ledger import FourLedger
from app.services.four_origin import verify_four_origin
from app.services.four_preflight import require_distinct_accounts
from app.services.four_staged import stage_four_origin


@dataclass(frozen=True)
class AccountBook:
    settings: Settings = field(repr=False)
    path: Path

    @property
    def ledger(self) -> FourLedger:
        return FourLedger(
            self.path, mode=self.settings.runtime_mode,
            account_scope=four_account_scope(self.settings),
        )


@dataclass(frozen=True)
class SplitAccounts:
    stock: AccountBook
    etf: AccountBook | None = None

    def resolve(self, strategy: str, *, now: datetime) -> AccountBook:
        if now.utcoffset() is None:
            raise ValueError("missing_session_zone")
        if strategy in ("short", "signal"):
            family, route = "stock", self.stock
        elif strategy in ("plain", "leveraged"):
            if self.etf is None:
                raise ValueError("etf_account_missing")
            family, route = "etf", self.etf
            require_distinct_accounts(self.stock.settings, route.settings)
            try:
                if route.path.samefile(self.stock.path):
                    raise ValueError("shared_ledger")
            except OSError as exc:
                raise ValueError("ledger_unavailable") from exc
        else:
            raise ValueError("unknown_strategy")
        if route.settings.runtime_mode == "live":
            now = datetime.now(UTC)
        try:
            route.ledger.require_family(family, session=now.astimezone(KST).date())
        except (OSError, sqlite3.Error) as exc:
            raise ValueError("ledger_unavailable") from exc
        return route

    def prepare(
        self, *, strategy: str, key: str, now: datetime, db: Session, authority: FourAuthority,
    ) -> str:
        """Caller commits a quarantined plan. Never changes order permission."""
        route = self.resolve(strategy, now=now)
        row = route.ledger.order(key)
        if not row or row["strategy"] != strategy:
            raise ValueError("strategy_mismatch")
        if type(authority) is not FourAuthority or authority.settings != route.settings:
            raise ValueError("wrong_approval_route")
        return stage_four_origin(
            db=db, settings=route.settings, ledger_path=route.path, key=key,
            now=datetime.now(UTC) if route.settings.runtime_mode == "live" else now,
            read_approval=authority.read_approval,
        )

    def claim_rehearsal(
        self, *, strategy: str, key: str, item_id: str, now: datetime, db: Session,
        authority: FourAuthority,
    ) -> PlaceOrderRequest:
        """Verify from committed storage and claim once. Live claims belong at Exec's final risk checks."""
        route = self.resolve(strategy, now=now)
        if route.settings.runtime_mode != "mock":
            raise ValueError("local_rehearsal_only")
        with db.begin():
            item = db.get(ExecutionPlanItem, item_id, populate_existing=True)
            if item is None or self.prepare(
                strategy=strategy, key=key, now=now, db=db, authority=authority,
            ) != item_id:
                raise ValueError("missing_or_wrong_plan")
            command = verify_four_origin(
                settings=route.settings, ledger_path=route.path, key=key,
                item=item, now=now, read_approval=authority.read_approval,
            )
            if not route.ledger.claim_submission(key, now=now):
                raise ValueError("claim_already_taken")
        return command
