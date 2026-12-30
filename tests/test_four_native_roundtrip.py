"""The loopback lab owns both synthetic accounts. Only FourGateway can submit."""

import json
import os
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from unittest.mock import patch

import pytest
import test_four_kis_roundtrip as shared_lab
from app.broker import kis
from app.models.runtime import BrokerOrder
from app.services.four_account import four_account_scope
from app.services.four_gateway import FourGateway
from app.services.four_publisher import FourPublisher
from app.services.four_routes import SplitAccounts
from app.services.four_runner import FourRunner
from sqlalchemy import select
from sqlalchemy.orm import Session
from test_four_issuer import issuer_for
from test_four_kis_roundtrip import _core, _tick
from test_four_routes import account, database
from test_kis_local_server import TOKEN, _counts, _rule

lab = shared_lab.lab
pytestmark = shared_lab.pytestmark


def _stock_packets(scope):
    return _core(
        "STOCK",
        r"""
import io, json, os, pytest, sys, tempfile
from contextlib import redirect_stdout
from pathlib import Path
# Core's fixture guards its database name. Its sealed bars come entirely from memory.
os.environ["DATABASE_URL"] = "postgresql://localhost:1/kai_trading_test_four"
from tests import test_stock_handoff as fixture
from app.internal import stock_handoff

scope, results = json.load(sys.stdin), []
with tempfile.TemporaryDirectory() as root, pytest.MonkeyPatch.context() as patch:
    observed = fixture.observed.__wrapped__(Path(root).resolve(), patch)
    for strategy in ("short", "signal"):
        request = dict(fixture.snapshot(observed, strategy), account_scope=scope)
        patch.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO((json.dumps(request) + "\n").encode())))
        with redirect_stdout(io.StringIO()) as out:
            assert stock_handoff.main(["--root", str(observed[0]), "--strategy", strategy, "--symbol", "005930"]) == 0
        results.append([json.loads(out.getvalue()), request])
    assert not observed[1]
print(json.dumps(results))
""",
        scope,
    )


def _etf_packet(window, initial, inventory):
    # Pin a pre-open model target and ask Core for fresh deltas after each individual settlement.
    frozen, quotes, packet = _core(
        "ETF",
        """
import io, json, runpy, sys, tempfile
from contextlib import redirect_stdout
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch
from app.krx_archive import dual_handoff, dual_rebalance

window, initial, inventory = json.load(sys.stdin)
day = inventory["session"]
opening = window == "open"
prior = "2026-12-30" if opening else "2027-01-08"
prices = runpy.run_path("tests/four_etf_lab.py")["_PRICES"]
capture = {
    "session": day, "signal_day": prior, "executable": False,
    "captured": f"{prior}T20:00:00+09:00", "checked_at": initial["as_of"],
    "reference_closes_krw": prices,
    "signal": {"broad": float(opening), "guard": not opening, "leveraged_fraction": 0.75 if opening else 0.0,
               "day1": 0.1, "emergency": False},
}
frozen = dual_rebalance.freeze_half(capture, initial["inventory"], first_session=initial["first_session"],
                                    now=datetime.fromisoformat(initial["as_of"]))
quotes = {s: {"bid": p, "ask": p, "as_of": inventory["as_of"]} for s, p in prices.items()}
with tempfile.TemporaryDirectory() as directory:
    root = Path(directory).resolve()
    def save(name, data):
        path = root / name
        path.touch(mode=0o600)
        path.write_text(json.dumps(data))
        return sha256(path.read_bytes()).hexdigest()
    frozen.update(capture_sha256=save(day + ".json", capture), frozen_at=initial["as_of"],
                  inventory_sha256=save("initial", initial))
    digest = save("frozen", frozen)
    save("inventory", inventory)
    save("quotes", quotes)
    with patch.object(dual_handoff, "now", return_value=datetime.fromisoformat(inventory["as_of"])):
        with redirect_stdout(io.StringIO()) as out:
            dual_handoff.main(["deltas", "--targets", str(root), "--window", window,
                               "--inventory", str(root/"inventory"), "--frozen", str(root/"frozen"),
                               "--quotes", str(root/"quotes"), "--frozen-sha", digest])
    print(json.dumps([(root/"frozen").read_text(), quotes, json.loads(out.getvalue())]))
""",
        [window, initial, inventory],
    )
    return packet, {"frozen": frozen.encode(), "inventory": json.dumps(inventory).encode(), "quotes": quotes}


def test_native_core_to_kis_roundtrip(lab, tmp_path, monkeypatch):
    template, control = lab
    origin = f"http://127.0.0.1:{os.environ['KIS_LAB_PORT']}"
    assert template.settings.kis_base_url == origin
    routes = SplitAccounts(account(tmp_path, "stock"), account(tmp_path, "etf"))
    engine = database(tmp_path)

    def execute(strategy, now, packet, inputs, *, parent=None):
        route = routes.resolve(strategy, now=now)
        root = tmp_path.resolve() / ("etf" if route is routes.etf else "stock")
        inbox, model = root / "inbox", root / "model.key"
        if not root.exists():
            root.mkdir(mode=0o700)
            inbox.mkdir(mode=0o700)
            model.write_bytes(os.urandom(32))
            model.chmod(0o600)
        policy = {"inbox": str(inbox), "model_key_sha256": sha256(model.read_bytes()).hexdigest()}
        if route is routes.etf:
            proof = sha256(b"loopback-only leveraged ETF rehearsal").hexdigest()
            monkeypatch.setenv("KAI_EXEC_FOUR_LEVERAGE_SHA256", proof)
            issuer = issuer_for(root, monkeypatch, route, now, ["plain", "leveraged"], **policy,
                                etf_fee_bps=0, frozen_sha256=packet["frozen_sha256"], leverage_digest=proof)
            symbol = packet["orders"][0]["symbol"]
            book = {**inputs["quotes"][symbol], "ask_size": 300, "bid_size": 300}
        else:
            issuer = issuer_for(root, monkeypatch, route, now, ["short", "signal"], **policy)
            book = inputs.get("book", inputs)
            symbol = book["symbol"]
        gateway = FourGateway(routes=routes, issuer=issuer, lab_url=origin, lab_token=TOKEN, clock=lambda: now)
        runner = FourRunner(gateway=gateway, inbox=inbox, session_factory=lambda: Session(engine), enabled=True)
        before = route.ledger.orders()
        publisher = FourPublisher(issuer, inbox)
        if route is routes.etf:
            publisher.etf(packet=packet, **inputs)
        elif parent:
            publisher.exit(parent=parent, book=book)
        else:
            publisher.stock(packet=packet, request=inputs)
        assert route.ledger.orders() == before
        _tick(control, now)
        _rule(control, kis.KIS_ASKING_PRICE_PATH, payload={"rt_cd": "0", "output1": {
            "askp1": str(book["ask"]), "bidp1": str(book["bid"]), "stck_shrn_iscd": symbol,
            "askp_rsqn1": str(book["ask_size"]), "bidp_rsqn1": str(book["bid_size"]),
            "aspr_acpt_hour": now.strftime("%H%M%S"),
        }})
        with (patch("app.broker.kis.datetime", wraps=datetime) as clock,
              patch("app.services.four_settlement.datetime", wraps=datetime) as settlement):
            clock.now.return_value = settlement.now.return_value = now.astimezone(UTC)
            assert runner.tick() == {"executed": 1, "reconciled": 0, "rejected": 0, "failed": 0}
        result, = route.ledger.orders()[len(before):]
        assert result["state"] == "filled" and result["fees_provisional"]
        assert result["strategy"] == strategy and result["symbol"] == symbol
        assert result["filled_qty"] == result["quantity"]
        assert route.ledger.snapshot(strategy, result["lot"])["available"] == 0
        # The isolated broker has a fixed zero commission and tax schedule.
        route.ledger.apply(result["key"], result["broker_id"], filled_qty=result["filled_qty"],
                           filled_value=result["filled_value"], fees=0)

    opening = datetime.fromisoformat("2027-01-04T10:00:01+09:00")

    def rebalance(window, now):
        ledger = routes.etf.ledger
        initial = ledger.etf_inventory(now=now.replace(hour=8, minute=5), first_session=opening.date())
        pinned = None
        for _ in range(6):
            current = ledger.etf_inventory(now=now, first_session=opening.date())
            packet, inputs = _etf_packet(window, initial, current)
            pinned = pinned or packet["frozen_sha256"]
            assert packet["frozen_sha256"] == pinned
            if not packet["orders"]:
                return
            execute(packet["orders"][0]["strategy"], now, packet, inputs)
        pytest.fail("ETF rebalance did not converge")

    rebalance("open", opening)
    assert not routes.stock.ledger.orders()
    assert routes.etf.ledger.snapshot("plain")["holdings"] == {"069500": 99}
    assert routes.etf.ledger.snapshot("leveraged")["holdings"] == {"069500": 50, "122630": 43}
    entries = _stock_packets(four_account_scope(routes.stock.settings))
    for packet, request in entries:
        now = datetime.fromisoformat(request["book"]["observed_at"])
        execute(packet["candidate"]["strategy"], now, packet, request)
    for i, (packet, request) in enumerate(entries):
        candidate, book = packet["candidate"], request["book"]
        now = datetime.fromisoformat(book["observed_at"]) + timedelta(minutes=i + 1)
        price = candidate["stop_price" if i else "target_price"]
        quote = {**book, "bid": price, "ask": price + 10, "observed_at": now.isoformat()}
        parent = f"{now.date()}:{candidate['strategy']}:005930:entry"
        execute(candidate["strategy"], now, {}, quote, parent=parent)
    rebalance("close", datetime.fromisoformat("2027-01-11T15:20:01+09:00"))
    assert not routes.stock.ledger.active() and not routes.etf.ledger.active()
    for lane in ("short", "signal"):
        assert not routes.stock.ledger.snapshot(lane)["holdings"]
    for lane in ("plain", "leveraged"):
        assert set(routes.etf.ledger.snapshot(lane)["holdings"]) == {"114260"}
    rows = routes.stock.ledger.orders() + routes.etf.ledger.orders()
    with Session(engine) as db:
        orders = list(db.scalars(select(BrokerOrder)))
        calls = _counts(control)
        assert routes.stock.settings.kis_use_hashkey and routes.etf.settings.kis_use_hashkey
        assert calls.get(kis.KIS_HASHKEY_PATH, 0) == 0
        assert len(orders) == len(rows) == calls[kis.KIS_ORDER_CASH_PATH] == 12
        assert calls[kis.KIS_BALANCE_PATH] == calls[kis.KIS_ASKING_PRICE_PATH] == 12
        assert calls[kis.KIS_DOMESTIC_CASH_CAPACITY_PATH] == 7
        scopes = {r["key"]: four_account_scope(route.settings)
                  for route in (routes.stock, routes.etf) for r in route.ledger.orders()}
        for order in orders:
            evidence = order.request_metadata["metadata"]["four_origin"]
            assert evidence["account_scope"] == scopes[order.idempotency_key]
            assert order.request_metadata["trusted_order_origin"] == "kai-four-model"
            assert {e.event_type for e in order.events} >= {
                "submit_requested", "submit_acknowledged", "four_reconcile_result",
            }
        assert {o.idempotency_key for o in orders if o.status == "filled"} == {r["key"] for r in rows}
    for lane in ("short", "signal", "plain", "leveraged"):
        assert {r["side"] for r in rows if r["strategy"] == lane} == {"buy", "sell"}
    engine.dispose()
