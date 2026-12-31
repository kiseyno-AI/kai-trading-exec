"""Independent stock reviews against Core fixtures and an isolated loopback KIS server."""

import json
import os
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

import pytest
import test_kis_local_server as local_server
from app.broker import kis
from app.models.runtime import BrokerOrder
from app.services import four_publisher, four_stock_feed, four_stock_inspection
from app.services.four_gateway import FourGateway
from app.services.four_routes import SplitAccounts
from app.services.four_runner import FourRunner
from sqlalchemy import select
from sqlalchemy.orm import Session
from test_four_execution import NOW
from test_four_kis_roundtrip import _core, _tick
from test_four_publisher import signed_publisher
from test_four_routes import account, database
from test_kis_local_server import TOKEN, _counts, _rule

lab = local_server.lab
pytestmark = [
    pytest.mark.skipif(
        not all(os.environ.get(k) for k in ("KIS_LAB_PORT", "FOUR_STOCK_ROOT", "FOUR_CORE_PYTHON")),
        reason="needs the isolated Core stock fixtures and a dedicated loopback KIS lab",
    ),
    pytest.mark.shared_kis_rest_rate_limit,
]

# Replay the same synthetic sealed watch in the inspection and interactive Core processes.
_CORE = """
import io, json, os, pytest, sys, tempfile
from contextlib import redirect_stdout
from datetime import UTC, datetime, timedelta
from pathlib import Path
os.environ["DATABASE_URL"] = "postgresql://localhost:1/kai_trading_test_four"
from tests import test_stock_handoff as fixture, test_short_reaction as tape
from app.internal import stock_handoff

with tempfile.TemporaryDirectory() as folder, pytest.MonkeyPatch.context() as patch:
    args = sys.argv[1:]
    root = Path(args[1] if args else json.load(sys.stdin))
    # ResearchTape stores times in UTC. Keep both fixture reviews independent of tape reads.
    stock_case = fixture.test_stock_candidates.stock_case
    def utc_case(strategy):
        case = stock_case(strategy)
        reaction = case["review"]["reaction"]
        for key in ("first_at", "last_at", "book_at"):
            reaction[key] = datetime.fromisoformat(reaction[key]).astimezone(UTC).isoformat()
        return case
    patch.setattr(fixture.test_stock_candidates, "stock_case", utc_case)
    observed = fixture.observed.__wrapped__(Path(folder).resolve() if args else root, patch)
    if not args:
        directory = root.parent / "tape"
        directory.mkdir(mode=0o700)
        opening = observed[-1][0] - timedelta(minutes=8)
        prints = [tape.tick(5 + 294 * i // 99, price=9800 if i == 0 else 10000,
                            volume=30, cumulative_volume=(i + 1) * 30) for i in range(100)]
        depth = tape.book(ask=10000, observed_at=tape.OPEN + timedelta(seconds=298))
        for event in [*prints, depth]:
            event["observed_at"] += opening - tape.OPEN
            event["received_at"] = event["observed_at"]
        tape.save(directory, *prints, depth)
        print(json.dumps(fixture.snapshot(observed)))
    elif "--ready" in args:
        raise SystemExit(stock_handoff.main(args))
    else:
        assert "--inspect" in args and "--verify-tape" in args
        with redirect_stdout(io.StringIO()) as out:
            assert stock_handoff.main(args) == 0
        packet = json.loads(out.getvalue())
        assert packet["tape_verified"] is True and not observed[1]
        print(json.dumps(packet))
"""


@pytest.fixture(scope="module")
def observed(tmp_path_factory):
    root = tmp_path_factory.mktemp("stock-archive").resolve() / "event-monitor"
    root.mkdir(mode=0o700)
    return root, _core("STOCK", _CORE, str(root))


@pytest.mark.parametrize(("strategy", "invalidated"), [("short", False), ("signal", False), ("signal", True), ("short", "risk_changed")])
def test_independent_review_reaches_only_the_mock_native_order(lab, tmp_path, monkeypatch, strategy, invalidated, observed):
    template, control = lab
    origin = f"http://127.0.0.1:{os.environ['KIS_LAB_PORT']}"
    assert template.settings.kis_base_url == origin
    root = tmp_path.resolve()
    stock = account(root, "stock")
    archive, sample = observed

    def pin(name):
        path = root / name
        path.touch(mode=0o600)
        path.write_bytes(os.urandom(32))
        return sha256(path.read_bytes()).hexdigest()

    publisher = signed_publisher(
        root, monkeypatch, stock, NOW, [strategy], auto_publish=True, stock_root=str(archive),
        review_key_sha256=pin("review.key"), auto_review="independent_v1",
        auto_review_key_sha256=pin("auto-review.key"),
    )
    gateway = FourGateway(SplitAccounts(stock), publisher.issuer, origin, TOKEN, clock=lambda: NOW)
    engine = database(root)
    runner = FourRunner(gateway, publisher.inbox, lambda: Session(engine), enabled=True)
    monkeypatch.setattr(four_stock_feed, "_disclosure", lambda *_: {
        k: v for k, v in sample.items() if k.startswith("disclosure_")
    })
    for module in (four_stock_inspection, four_publisher):
        monkeypatch.setattr(module, "_release", lambda *a, **kw: Path(os.environ["FOUR_STOCK_ROOT"]))
        monkeypatch.setattr(module, "_command", lambda _: [os.environ["FOUR_CORE_PYTHON"], "-B", "-c", _CORE])
    monkeypatch.setenv("KAI_EXEC_FOUR_CORE_READONLY_DATABASE_URL", "postgresql://localhost:1/kai_trading_test_four")
    # Paper TR codes lack the restriction lookup. The lab's same-account adapter
    # runs the live TR code against the same strictly loopback-only transport.
    entry_check = template.krx_entry_block_reason
    monkeypatch.setattr(kis.KisBrokerAdapter, "krx_entry_block_reason",
                        lambda self, token, **kw: entry_check(token, **kw))
    _tick(control, NOW)
    book = sample["book"]
    _rule(control, kis.KIS_ASKING_PRICE_PATH, times=1 if invalidated is True else 2, payload={"rt_cd": "0", "output1": {
        "askp1": str(book["ask"]), "bidp1": str(book["bid"]), "stck_shrn_iscd": book["symbol"],
        "askp_rsqn1": str(book["ask_size"]), "bidp_rsqn1": str(book["bid_size"]),
        "aspr_acpt_hour": NOW.strftime("%H%M%S"),
    }})
    try:
        with (patch("app.broker.kis.datetime", wraps=datetime) as clock,
              patch("app.services.four_settlement.datetime", wraps=datetime) as settlement):
            clock.now.return_value = settlement.now.return_value = NOW.astimezone(UTC)
            name = four_stock_feed.tick(gateway, inbox=runner.inbox, session_factory=runner.session_factory)
            assert name and not stock.ledger.orders() and not (root / "reviews.json").exists()
            request = json.loads((runner.inbox / name).read_bytes())["inputs"]
            assert request["strategy"] == strategy and request["review_status"] == "approved"
            assert request["limits"] == {
                "lane_cash_krw": 4_479_386, "account_equity_krw": 100_000_000,
                "risk_left_krw": 1_500_000, "symbol_room_krw": 3_000_000,
            }
            if invalidated == "risk_changed":
                from app.services import four_review_limits

                original = four_review_limits.review_limits
                phases = []

                def altered(*args, **kwargs):
                    phase = stock.ledger.order(kwargs["exclude_key"])["state"]
                    phases.append(phase)
                    limits = original(*args, **kwargs)
                    if phase == "unknown":
                        limits["risk_left_krw"] = 1
                    return limits

                monkeypatch.setattr(four_review_limits, "review_limits", altered)
                assert not runner.tick()["executed"]
                assert phases == ["reserved", "unknown"]
                assert not _counts(control).get(kis.KIS_ORDER_CASH_PATH)
                return
            if invalidated:
                (root / "auto-review.key").write_bytes((root / "review.key").read_bytes())
                assert runner.tick() == {"executed": 0, "reconciled": 0, "rejected": 0, "failed": 1}
                assert not stock.ledger.orders()
                with Session(engine) as db:
                    assert db.scalars(select(BrokerOrder)).first() is None
                assert not _counts(control).get(kis.KIS_ORDER_CASH_PATH)
                return
            assert runner.tick() == {"executed": 1, "reconciled": 0, "rejected": 0, "failed": 0}
        row, = stock.ledger.orders()
        assert row["strategy"] == strategy and row["symbol"] == "005930"
        assert row["state"] == "filled" and row["filled_qty"] == row["quantity"] > 0
        with Session(engine) as db:
            order = db.scalars(select(BrokerOrder)).one()
            assert order.idempotency_key == row["key"] and order.status == "filled"
            assert order.request_metadata["trusted_order_origin"] == "kai-four-model"
        calls = _counts(control)
        assert calls[kis.KIS_ENTRY_PRICE_PATH] == calls[kis.KIS_DOMESTIC_CASH_CAPACITY_PATH] == 1
        assert calls[kis.KIS_ASKING_PRICE_PATH] == 2 and calls[kis.KIS_ORDER_CASH_PATH] == 1
    finally:
        engine.dispose()
