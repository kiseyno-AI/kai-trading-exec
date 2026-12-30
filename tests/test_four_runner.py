"""Temporary private inboxes, synthetic ledgers and a recording gateway only."""

import json
import os
from dataclasses import replace
from datetime import timedelta
from unittest.mock import Mock

import pytest
from app.services.four_account import four_account_scope
from app.services.four_routes import SplitAccounts
from app.services.four_runner import FourRunner
from sqlalchemy.orm import Session
from test_four_execution import NOW, book, stock
from test_four_issuer import etf_case, issuer_for
from test_four_routes import account


@pytest.fixture
def runner(tmp_path, monkeypatch):
    stock_route = account(tmp_path, "stock")
    inbox = tmp_path / "inbox"
    issuer = issuer_for(tmp_path, monkeypatch, stock_route, NOW, ["short", "signal"], inbox=str(inbox))
    gateway = Mock(issuer=issuer, routes=SplitAccounts(stock_route), clock=lambda: NOW)
    gateway._now.return_value = NOW
    inbox.mkdir(mode=0o700)
    return FourRunner(gateway=gateway, session_factory=Session, inbox=inbox, enabled=True)


def incoming(runner):
    binding = {"account_scope": four_account_scope(runner.gateway.routes.stock.settings), "mode": "mock"}
    return {
        "strategy": "short", "signature": "a" * 64,
        "packet": {**binding, "candidate": stock()},
        "inputs": {**binding, "book": book(9990)},
    }


def put(runner, record):
    path = runner.inbox / (record["signature"] + ".json")
    path.write_text(json.dumps(record))
    path.chmod(0o600)
    return path


def test_opt_in_delivery_claims_signed_message_before_gateway_and_never_replays(runner):
    record = incoming(runner)
    path = put(runner, record)
    disabled = FourRunner(gateway=runner.gateway, inbox=runner.inbox, session_factory=Session)
    disabled.tick()
    runner.gateway.execute.assert_not_called()

    def execute(*, db, **kwargs):
        assert isinstance(db, Session) and not db.in_transaction()
        assert not path.exists()
        assert kwargs == {**record, "key": None, "parent": None, "leg_index": 0}
        return {"state": "bound"}

    runner.gateway.execute.side_effect = execute
    assert runner.tick() == {"executed": 1, "reconciled": 0, "rejected": 0, "failed": 0}
    put(runner, record)
    assert replace(runner).tick()["rejected"] == 1
    runner.gateway.execute.assert_called_once()


def test_recovery_is_bounded_and_does_not_need_current_issuer_policy(runner, monkeypatch, caplog):
    ledger = runner.gateway.routes.stock.ledger
    for index in range(6):
        ledger.reserve(str(index), "short", "005930", "buy", 1, 10_000)
        ledger.bind(str(index), f"20270104:KRX:{index + 1}")
    runner.gateway.issuer.policy_path.unlink()
    runner.gateway.reconcile.side_effect = TimeoutError("private-order-contents")
    monkeypatch.setattr("time.monotonic", lambda: 100.0)
    assert runner.tick()["failed"] == 4
    assert runner.tick()["failed"] == 0
    monkeypatch.setattr("time.monotonic", lambda: 115.0)
    assert runner.tick()["failed"] == 4
    assert len({c.kwargs["key"] for c in runner.gateway.reconcile.call_args_list}) == 6
    assert "reconciliation_failed" in caplog.text
    assert "private-order-contents" not in caplog.text


def test_cleanup_releases_only_expired_unsent_reservations(runner):
    ledger = runner.gateway.routes.stock.ledger
    for key, offset in (("expired", -1), ("current", 0), ("fresh", 1)):
        ledger.reserve(key, "short", "005930", "buy", 1, 10_000, metadata={
            "session": str(NOW.date()), "expires_at": (NOW + timedelta(seconds=offset)).isoformat(),
        })
    runner.tick()
    assert ledger.order("expired")["unsent_evidence"] == "expired_before_first_claim"
    assert ledger.order("fresh")["state"] == ledger.order("current")["state"] == "reserved"
    runner.gateway.execute.assert_not_called()


def test_frequent_inbox_scans_cannot_repoll_one_key(runner):
    ledger = runner.gateway.routes.stock.ledger
    ledger.reserve("key", "short", "005930", "buy", 1, 10_000)
    ledger.bind("key", "20270104:KRX:1")
    assert runner.tick()["reconciled"] == 1
    assert runner.tick()["reconciled"] == 0
    runner.gateway.reconcile.assert_called_once()


def test_rejected_only_tick_quarantines_bad_name_without_starving_recovery(runner):
    ledger = runner.gateway.routes.stock.ledger
    ledger.reserve("prior", "short", "005930", "buy", 1, 10_000)
    ledger.bind("prior", "20270104:KRX:1")
    path = put(runner, incoming(runner)).rename(runner.inbox / "invalid.json")
    original = path.read_bytes()
    assert runner.tick() == {"executed": 0, "reconciled": 1, "rejected": 1, "failed": 0}
    assert not path.exists()
    assert [item.read_bytes() for item in runner.inbox.iterdir()] == [original]
    assert not any(runner.tick().values())
    runner.gateway.execute.assert_not_called()
    runner.gateway.reconcile.assert_called_once()


def test_restart_finishes_interrupted_claim_and_preserves_the_replay_fence(runner):
    record = incoming(runner)
    path = put(runner, record)
    claimed = path.with_suffix(".json.claimed")
    claimed.hardlink_to(path)
    assert runner.tick()["rejected"] == 1
    assert not path.exists() and claimed.stat().st_nlink == 1
    assert json.loads(claimed.read_text()) == record
    put(runner, record)
    assert replace(runner).tick()["rejected"] == 1
    assert not path.exists() and json.loads(claimed.read_text()) == record
    assert not any(runner.tick().values())
    runner.gateway.execute.assert_not_called()


def test_quarantined_symlink_never_touches_external_target(runner):
    target = put(runner, incoming(runner))
    source = target.rename(runner.inbox.parent / "outside")
    original = source.read_bytes()
    target.symlink_to(source)
    assert runner.tick()["rejected"] == 1
    assert source.read_bytes() == original
    assert not target.is_symlink()
    assert [item.readlink() for item in runner.inbox.iterdir()] == [source]
    assert not any(runner.tick().values())
    runner.gateway.execute.assert_not_called()


def test_special_files_do_not_block_a_fresh_decision_or_recur(runner):
    os.mkfifo(runner.inbox / ("b" * 64 + ".json"))
    (runner.inbox / ("c" * 64 + ".json")).mkdir()
    put(runner, incoming(runner))
    assert runner.tick() == {"executed": 1, "reconciled": 0, "rejected": 2, "failed": 0}
    assert not any(runner.tick().values())
    runner.gateway.execute.assert_called_once()


def test_mismatched_operator_inbox_is_rejected(runner, tmp_path):
    other = tmp_path / "other"
    other.mkdir(mode=0o700)
    wrong = replace(runner, inbox=other)
    put(wrong, incoming(wrong))
    assert wrong.tick()["rejected"] == 1
    runner.gateway.execute.assert_not_called()


def test_unpinned_ledger_is_never_mutated_during_recovery(runner, tmp_path):
    route = replace(runner.gateway.routes.stock, path=tmp_path / "legacy.db")
    route.ledger.initialize(8_958_772)
    route.ledger.reserve("old", "short", "005930", "buy", 1, 10_000,
                         metadata={"expires_at": (NOW - timedelta(seconds=1)).isoformat()})
    runner.gateway.routes = SplitAccounts(route)
    runner.gateway.issuer = replace(runner.gateway.issuer, ledger_path=route.path)
    with pytest.raises(ValueError):
        runner.tick()
    assert route.ledger.order("old")["state"] == "reserved"


def test_exact_etf_bytes_reach_only_the_configured_route(runner, tmp_path, monkeypatch):
    etf = account(tmp_path, "etf")
    planner = tmp_path / "planner"
    planner.mkdir(mode=0o700)
    now, args = etf_case(account(planner, "etf"))
    args.pop("key")
    runner.gateway.routes = SplitAccounts(runner.gateway.routes.stock, etf)
    runner.gateway.issuer = issuer_for(tmp_path, monkeypatch, etf, now, ["plain"], inbox=str(runner.inbox))
    runner.gateway._now.return_value = now
    inputs = dict(args["inputs"])
    for key in ("frozen", "inventory"):
        inputs[key] = inputs[key].decode()
    put(runner, dict(args, inputs=inputs, strategy="plain", signature="b" * 64))
    assert runner.tick()["executed"] == 1
    assert runner.gateway.execute.call_args.kwargs["inputs"] == args["inputs"]


def test_exit_cannot_relabel_the_held_parent(runner):
    ledger = runner.gateway.routes.stock.ledger
    ledger.reserve("entry", "short", "005930", "buy", 1, 10_000)
    ledger.bind("entry", "20270104:KRX:1")
    ledger.apply("entry", "20270104:KRX:1", filled_qty=1, filled_value=10_000, fees=0)
    sale = {"packet": {}, "inputs": book(9700), "parent": "entry"}
    put(runner, dict(sale, strategy="short", signature="a" * 64))
    put(runner, dict(sale, strategy="signal", signature="b" * 64))
    assert runner.tick() == {"executed": 1, "reconciled": 0, "rejected": 1, "failed": 0}
    assert runner.gateway.execute.call_args.kwargs["strategy"] == "short"


@pytest.mark.parametrize("problem", [
    "stale", "future", "wrong_lane", "wrong_account", "expired", "path", "token", "leg", "duplicate",
    "oversized", "public", "symlink", "linked", "filename", "nan", "missing", "route",
])
def test_unsafe_or_stale_envelope_never_reaches_gateway(runner, problem):
    record = incoming(runner)
    if problem in ("stale", "future"):
        seconds = -3 if problem == "stale" else 1
        record["inputs"]["book"]["observed_at"] = (NOW + timedelta(seconds=seconds)).isoformat()
    elif problem == "wrong_lane":
        record["strategy"] = "signal"
    elif problem == "wrong_account":
        record["packet"]["account_scope"] = "0" * 24
    elif problem == "expired":
        record["packet"]["candidate"]["expires_at"] = NOW.isoformat()
    elif problem == "path":
        record["policy_path"] = "/invalid"
    elif problem == "token":
        record["inputs"]["access_token"] = "untrusted"
    elif problem == "leg":
        record["leg_index"] = True
    elif problem == "nan":
        record["inputs"]["book"]["bid"] = float("nan")
    elif problem == "missing":
        del record["packet"]
    elif problem == "route":
        record["strategy"] = "plain"
    path = put(runner, record)
    if problem == "duplicate":
        path.write_text('{"strategy":"short",' + path.read_text()[1:])
    elif problem == "oversized":
        path.write_bytes(path.read_bytes() + b" " * (256 * 1024))
    elif problem == "public":
        path.chmod(0o640)
    elif problem == "symlink":
        path.symlink_to(path.rename(path.with_suffix(".elsewhere")))
    elif problem == "linked":
        path.with_suffix(".extra").hardlink_to(path)
    elif problem == "filename":
        path.rename(path.with_name("b" * 64 + ".json"))
    assert runner.tick()["rejected"] == 1
    assert not any(runner.tick().values())
    runner.gateway.execute.assert_not_called()


def test_timeout_and_restart_reconcile_without_ever_resubmitting(runner):
    ledger = runner.gateway.routes.stock.ledger
    put(runner, incoming(runner))

    def timeout(**kwargs):
        ledger.reserve("uncertain", "short", "005930", "buy", 1, 10000)
        ledger.mark_unknown("uncertain")
        raise TimeoutError

    for index, state in enumerate(("reserved", "bound", "partial", "settled", "provisional"), 1):
        ledger.reserve(state, "signal", "005930", "buy", 2, 10000)
        if state == "reserved":
            continue
        number = f"20270104:KRX:{index}"
        ledger.bind(state, number)
        if state != "bound":
            qty = 1 if state == "partial" else 2
            ledger.apply(state, number, filled_qty=qty, filled_value=qty * 10000,
                         fees=None if state == "provisional" else 10)
    runner.gateway.execute.side_effect = timeout
    assert runner.tick()["failed"] == 1
    runner.gateway.reconcile.reset_mock()
    assert replace(runner).tick()["reconciled"] == 4
    assert {call.kwargs["key"] for call in runner.gateway.reconcile.call_args_list} == {
        "uncertain", "bound", "partial", "provisional",
    }
    runner.gateway.execute.assert_called_once()


def test_recovery_cannot_consume_a_fresh_decisions_quote_window(runner):
    ledger = runner.gateway.routes.stock.ledger
    ledger.reserve("prior", "signal", "005930", "buy", 2, 10000)
    ledger.bind("prior", "20270104:KRX:102")
    put(runner, incoming(runner))
    order = []
    runner.gateway.execute.side_effect = lambda **kw: order.append("submit")
    runner.gateway.reconcile.side_effect = lambda **kw: order.append("recover")
    runner.tick()
    runner.tick()
    assert order == ["submit", "recover"]


def test_terminal_provisional_costs_do_not_poll_for_missing_fees_every_tick(runner, monkeypatch):
    ledger = runner.gateway.routes.stock.ledger
    ledger.reserve("terminal", "short", "005930", "buy", 1, 10_000)
    number = "20270104:KRX:1"
    ledger.bind("terminal", number)
    ledger.apply("terminal", number, filled_qty=1, filled_value=10_000, fees=None)
    monkeypatch.setattr("time.monotonic", lambda: 100.0)
    assert runner.tick()["reconciled"] == 1
    monkeypatch.setattr("time.monotonic", lambda: 120.0)
    assert runner.tick()["reconciled"] == 0
    assert ledger.order("terminal")["fees_provisional"]


def test_unknown_submission_stays_on_active_cadence_after_transient_broker_failure(runner, monkeypatch):
    ledger = runner.gateway.routes.stock.ledger
    ledger.reserve("ack", "short", "005930", "buy", 1, 10_000)
    ledger.mark_unknown("ack")
    runner.gateway.reconcile.side_effect = [TimeoutError(), {"state": "bound"}]
    monkeypatch.setattr("time.monotonic", lambda: 100.0)
    assert runner.tick()["failed"] == 1
    monkeypatch.setattr("time.monotonic", lambda: 114.9)
    assert runner.tick()["reconciled"] == 0
    monkeypatch.setattr("time.monotonic", lambda: 115.0)
    assert runner.tick()["reconciled"] == 1
    assert runner.gateway.reconcile.call_count == 2
    runner.gateway.execute.assert_not_called()
