"""Two synthetic KIS accounts. No order can leave the loopback fixture."""

import os
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import pytest
import test_four_kis_roundtrip as shared_lab
from app.broker import kis
from app.broker.base import BrokerOrderPlacementRequest
from app.models.runtime import BrokerOrder
from app.services.broker_orders import _merge_order_request_metadata
from app.services.four_execution import (
    apply_receipt,
    reserve_entry,
    reserve_etf,
    reserve_exit,
)
from app.services.four_reconcile import reconcile_four_receipt
from app.services.four_routes import SplitAccounts
from app.services.position_identity import (
    build_position_identity,
    execution_scope_payload,
)
from sqlalchemy.orm import Session
from test_four_kis_roundtrip import _core, _stocks, _tick
from test_four_routes import account, database, sign
from test_kis_local_server import TOKEN, _counts

lab = shared_lab.lab
pytestmark = shared_lab.pytestmark


def _etfs(ledger, window):
    opening = datetime.fromisoformat("2027-01-04T10:00:01+09:00")
    stamp = opening if window == "open" else datetime.fromisoformat("2027-01-11T15:20:01+09:00")
    packet = ledger.etf_inventory(first_session=opening.date(), now=stamp)
    return _core(
        "ETF",
        """
import json, runpy, sys, tempfile
from datetime import datetime
from pathlib import Path
from unittest.mock import patch
from app.krx_archive import dual_handoff
data, window = json.load(sys.stdin)
with tempfile.TemporaryDirectory() as folder:
    path = Path(folder).resolve() / "inventory.json"
    path.touch(mode=0o600)
    path.write_text(json.dumps(data))
    with patch.object(dual_handoff, "now", return_value=datetime.fromisoformat(data["as_of"])):
        checked, _, stamp = dual_handoff._inventory(path)
exercise = runpy.run_path("tests/four_etf_lab.py")["exercise"]
batch = exercise(checked["inventory"], window, half=True)
assert batch["now"] == stamp.isoformat()
print(json.dumps(batch))
""",
        [packet, window],
    )


def test_split_accounts_use_separate_quotes_approvals_and_fills(lab, tmp_path):
    template, control = lab
    origin = f"http://127.0.0.1:{os.environ['KIS_LAB_PORT']}"
    assert template.settings.kis_base_url == origin
    routes = SplitAccounts(account(tmp_path, "stock"), account(tmp_path, "etf"))
    engine = database(tmp_path)

    def transport(route):
        # The paper transaction codes are also the ones verified for mock receipts.
        return kis.KisBrokerAdapter(settings=route.settings.model_copy(update={
            "runtime_mode": "paper", "kis_mock_base_url": origin,
            "kis_token_cache_directory": str(tmp_path), "kis_min_request_interval_seconds": 0,
        }))

    def send(row, now):
        strategy, key = row["strategy"], row["key"]
        _tick(control, now)
        route = routes.resolve(strategy, now=now)
        approval = sign(tmp_path, route, row, now)
        args = {"strategy": strategy, "key": key, "authority": approval, "now": now}
        with Session(engine) as db, db.begin():
            item_id = routes.prepare(db=db, **args)
        engine.dispose()
        with Session(engine) as db:
            command = routes.claim_rehearsal(db=db, item_id=item_id, **args)
        scope = execution_scope_payload(
            identity=build_position_identity(settings=route.settings, provider="kis", exchange="KRX"),
            venue="KRX", asset_class="stock",
        )
        with Session(engine) as db, db.begin():
            order = BrokerOrder(
                execution_plan_item_id=item_id, mode="mock", idempotency_key=key,
                broker_name="kis", symbol=row["symbol"], side=row["side"], status="submitting",
                quantity=command.quantity, limit_price=command.limit_price,
                asset_class="stock", venue="KRX", submitted_at=now.astimezone(UTC),
                request_metadata=_merge_order_request_metadata(
                    base={}, command=command, request_source="kai-four-model", canonical_execution_scope=scope,
                ),
            )
            db.add(order)
            db.flush()
            pk = order.id
        broker = transport(route)
        ack = broker.place_order(TOKEN, BrokerOrderPlacementRequest(
            idempotency_key=key, execution_plan_item_id=item_id, symbol=command.symbol, exchange=command.exchange,
            side=command.side, quantity=command.quantity, order_type=command.order_type, limit_price=command.limit_price,
            time_in_force=command.time_in_force,
        ))
        with Session(engine) as db, db.begin():
            order = db.get(BrokerOrder, pk)
            order.broker_order_id, order.status = ack.broker_order_id, "accepted"
        with patch("app.broker.kis.datetime", wraps=datetime) as clock:
            clock.now.return_value = now.astimezone(UTC)
            result = broker.reconcile_order(TOKEN, ack.broker_order_id, expected_symbol=row["symbol"], submitted_at=now)
        with Session(engine) as db, patch("app.services.four_settlement.datetime", wraps=datetime) as clock:
            clock.now.return_value = now.astimezone(UTC)
            ctx = {"settings": route.settings, "db": db, "ledger_path": route.path, "key": key, "result": result}
            settled = reconcile_four_receipt(**ctx)
            assert settled["state"] == "filled" and settled["fees_provisional"]
            assert route.ledger.snapshot(strategy, row["lot"])["available"] == 0
            assert reconcile_four_receipt(**ctx)["filled_qty"] == row["quantity"]
        # Only this synthetic KIS server guarantees a zero commission and tax schedule.
        apply_receipt(route.ledger, key, result, fees=0)

    def rebalance(window):
        for _ in range(4):
            batch = _etfs(routes.etf.ledger, window)
            if not batch["orders"]:
                return
            now = datetime.fromisoformat(batch["now"])
            for leg in batch["orders"]:
                row = reserve_etf(
                    routes.etf.ledger, leg, session=batch["session"], window=window,
                    quotes=batch["quotes"], now=now, fee_buffer=0,
                )
                send(row, now)
        pytest.fail("ETF rebalance did not converge")

    def holdings(route):
        return {h.symbol: h.quantity for h in transport(route).get_account_snapshot(TOKEN).holdings}

    rebalance("open")
    assert not holdings(routes.stock)
    entries = _stocks()
    for candidate, book in entries:
        now = datetime.fromisoformat(book["observed_at"])
        send(reserve_entry(routes.stock.ledger, candidate, book, now=now), now)
    assert holdings(routes.stock) == {"005930": 200}
    assert holdings(routes.etf) == {"069500": 149, "122630": 43}
    for i, (candidate, book) in enumerate(entries):
        now = datetime.fromisoformat(book["observed_at"]) + timedelta(minutes=i + 1)
        price = candidate["stop_price" if i else "target_price"]
        key = f"{now.date()}:{candidate['strategy']}:005930:entry"
        quote = {**book, "bid": price, "ask": price + 10, "observed_at": now.isoformat()}
        send(reserve_exit(routes.stock.ledger, key, quote, now=now), now)
        if not i:
            assert holdings(routes.stock) == {"005930": 100}
    rebalance("close")
    assert not holdings(routes.stock)
    assert set(holdings(routes.etf)) == {"114260"}
    assert not routes.stock.ledger.active() and not routes.etf.ledger.active()
    orders = routes.stock.ledger.orders() + routes.etf.ledger.orders()
    assert _counts(control)[kis.KIS_ORDER_CASH_PATH] == len(orders) == 12
    for lane in ("short", "signal", "plain", "leveraged"):
        assert {r["side"] for r in orders if r["strategy"] == lane} == {"buy", "sell"}
