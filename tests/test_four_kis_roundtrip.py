"""Run serially against Core's loopback kis_mock with two pinned Core checkout paths."""

import json
import os
import subprocess
from datetime import datetime, timedelta

import pytest
import test_kis_local_server as local_server
from app.broker import kis
from app.broker.base import BrokerAdapterError, BrokerOrderPlacementRequest
from app.services.four_execution import (
    apply_receipt,
    reserve_entry,
    reserve_etf,
    reserve_exit,
)
from test_four_staged import MockBook
from test_kis_local_server import TOKEN, _counts, _rule

lab = local_server.lab

pytestmark = [
    pytest.mark.skipif(
        not all(
            os.environ.get(k)
            for k in (
                "KIS_LAB_PORT",
                "FOUR_ETF_ROOT",
                "FOUR_STOCK_ROOT",
                "FOUR_CORE_PYTHON",
            )
        ),
        reason="needs isolated Core model checkouts and a dedicated KIS lab",
    ),
    pytest.mark.shared_kis_rest_rate_limit,
]


def _core(model, script, payload):
    completed = subprocess.run(
        [os.environ["FOUR_CORE_PYTHON"], "-B", "-c", script],
        input=json.dumps(payload),
        text=True,
        capture_output=True,
        check=False,
        timeout=30,
        env={
            "PATH": os.environ["PATH"],
            "DB_AUTO_UPGRADE": "false",
            "OPENBLAS_NUM_THREADS": "1",
        },
        cwd=os.environ[f"FOUR_{model}_ROOT"],
    )
    assert completed.returncode == 0, completed.stderr[-1000:]
    return json.loads(completed.stdout)


def _etfs(ledger, stage):
    funds = {
        k: [ledger.snapshot(k, slot) for slot in range(5)]
        for k in ("plain", "leveraged")
    }
    return _core(
        "ETF",
        """
import sys,json,runpy
exercise=runpy.run_path('tests/four_etf_lab.py')['exercise']
print(json.dumps(exercise(*json.load(sys.stdin), half=True)))
""",
        [funds, stage],
    )


def _stocks():
    return _core(
        "STOCK",
        """
import json,runpy
d=runpy.run_path('tests/test_event_intents.py')
out=[]
for strategy in ('short','signal'):
    c=d['stock_case'](strategy)
    out.append([d['build_stock_intent'](**c),c['book']])
print(json.dumps(out))
""",
        None,
    )


def _tick(control, now):
    control.post("/__lab/clock", json={"as_of": now.isoformat()}).raise_for_status()


def _send(lab, ledger, order, now):
    broker, control = lab
    assert (
        broker.settings.kis_base_url == f"http://127.0.0.1:{os.environ['KIS_LAB_PORT']}"
    )
    assert order["created"] and order["state"] == "reserved"
    _tick(control, now)
    command = ledger.command(order, now)
    request = BrokerOrderPlacementRequest(
        idempotency_key=command.idempotency_key,
        execution_plan_item_id=command.execution_plan_item_id,
        symbol=command.symbol, exchange=command.exchange, side=command.side,
        quantity=command.quantity, order_type=command.order_type,
        limit_price=command.limit_price, time_in_force=command.time_in_force,
    )
    claim = ledger.claim_submission(order["key"], now=now)
    assert claim and claim["state"] == "unknown"
    try:
        ack = broker.place_order(TOKEN, request)
    except BrokerAdapterError:
        ledger.mark_unknown(order["key"])
        raise
    broker_id = ack.broker_order_id
    ledger.bind(order["key"], f"{now:%Y%m%d}:KRX:{broker_id}")
    receipt = broker.reconcile_order(
        TOKEN, broker_id, expected_symbol=order["symbol"], submitted_at=now
    )
    # This lab's in-memory account charges exactly zero. No production fee fallback.
    return apply_receipt(ledger, order["key"], receipt, fees=0)


def _etf_window(lab, ledger, stage):
    for _ in range(4):
        batch = _etfs(ledger, stage)
        if not batch["orders"]:
            return
        now = datetime.fromisoformat(batch["now"])
        for leg in batch["orders"]:
            row = reserve_etf(
                ledger,
                leg,
                session=batch["session"],
                window=stage,
                quotes=batch["quotes"],
                now=now,
                fee_buffer=0,
            )
            assert _send(lab, ledger, row, now)["state"] == "filled"
    pytest.fail("rebalance did not converge")


def test_same_symbol_four_strategy_round_trip_and_restart(lab, tmp_path):
    broker, control = lab
    path = tmp_path / "strategy.db"
    ledger = MockBook(path)
    ledger.initialize(4_000_000)
    _etf_window(lab, ledger, "open")
    assert ledger.snapshot("plain")["holdings"] == {"069500": 99}
    assert ledger.snapshot("leveraged")["holdings"] == {"069500": 50, "122630": 43}
    entries = _stocks()
    for candidate, book in entries:
        now = datetime.fromisoformat(book["observed_at"])
        row = reserve_entry(ledger, candidate, book, now=now)
        assert _send(lab, ledger, row, now)["state"] == "filled"
        ledger = MockBook(path)
        assert not reserve_entry(ledger, candidate, book, now=now)["created"]
    snapshot = broker.get_account_snapshot(TOKEN)
    assert {h.symbol: h.quantity for h in snapshot.holdings} == {
        "005930": 200,
        "069500": 149,
        "122630": 43,
    }
    for i, (candidate, book) in enumerate(entries):
        lane = candidate["strategy"]
        now = datetime.fromisoformat(book["observed_at"]) + timedelta(minutes=i + 1)
        price = candidate["stop_price" if i else "target_price"]
        quote = {
            **book,
            "bid": price,
            "ask": price + 10,
            "observed_at": now.isoformat(),
        }
        key = f"{now.date()}:{lane}:005930:entry"
        sale = reserve_exit(ledger, key, quote, now=now)
        assert sale["metadata"]["reason"] == ("stop" if i else "target")
        assert _send(lab, ledger, sale, now)["state"] == "filled"
        assert not reserve_exit(ledger, key, quote, now=now)
        assert not ledger.snapshot(lane)["holdings"]
        if not i:
            assert ledger.snapshot("signal")["holdings"] == {"005930": 100}
    _etf_window(lab, ledger, "close")
    assert not ledger.active()
    for lane in ("plain", "leveraged", "short", "signal"):
        assert {r["side"] for r in ledger.orders() if r["strategy"] == lane} == {
            "buy",
            "sell",
        }
    owned = sum(
        ledger.snapshot(lane)["holdings"].get("114260", 0)
        for lane in ("plain", "leveraged")
    )
    assert owned > 0
    assert {
        h.symbol: h.quantity for h in broker.get_account_snapshot(TOKEN).holdings
    } == {"114260": owned}
    assert _counts(control)[kis.KIS_ORDER_CASH_PATH] == len(ledger.orders())


def test_ambiguous_ack_preserves_reservation_across_restart(lab, tmp_path):
    _, control = lab
    path = tmp_path / "strategy.db"
    ledger = MockBook(path)
    ledger.initialize(4_000_000)
    candidate, book = _stocks()[0]
    now = datetime.fromisoformat(book["observed_at"])
    row = reserve_entry(ledger, candidate, book, now=now)
    _rule(control, kis.KIS_ORDER_CASH_PATH, outcome="accepted_disconnect")
    with pytest.raises(BrokerAdapterError):
        _send(lab, ledger, row, now)
    retry = reserve_entry(MockBook(path), candidate, book, now=now)
    assert retry["state"] == "unknown" and not retry["created"]
    assert _counts(control)[kis.KIS_ORDER_CASH_PATH] == 1


@pytest.mark.parametrize("lane", ["short", "signal"])
def test_partial_then_cancel_and_time_exit(lab, tmp_path, lane):
    broker, control = lab
    ledger = MockBook(tmp_path / "model.db")
    ledger.initialize(4_000_000)
    candidate, book = next(pair for pair in _stocks() if pair[0]["strategy"] == lane)
    now = datetime.fromisoformat(book["observed_at"])
    row = reserve_entry(ledger, candidate, book, now=now)
    _rule(control, kis.KIS_ORDER_CASH_PATH, fill="partial")
    entry = _send(lab, ledger, row, now)
    assert entry["state"] == "partial" and entry["filled_qty"] == 50
    oid = entry["broker_id"].split(":")[-1]
    broker.cancel_order(TOKEN, broker_order_id=oid, symbol=entry["symbol"])
    settled = broker.reconcile_order(
        TOKEN, oid, expected_symbol=entry["symbol"], submitted_at=now
    )
    assert apply_receipt(ledger, entry["key"], settled, fees=0)["state"] == "cancelled"
    assert ledger.snapshot(lane)["reserved"] == 0
    expiry = datetime.fromisoformat(candidate["close_exit_at"])
    quote = {**book, "observed_at": expiry.isoformat()}
    sale = reserve_exit(ledger, entry["key"], quote, now=expiry)
    assert sale["quantity"] == 50 and sale["metadata"]["reason"] == "expiry"
    assert _send(lab, ledger, sale, expiry)["state"] == "filled"
    assert not broker.get_account_snapshot(TOKEN).holdings and not ledger.active()
