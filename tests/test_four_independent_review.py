"""Independent review never creates a route or issues a standing order permission."""

import json
from datetime import timedelta
from hashlib import sha256
from unittest.mock import Mock

import pytest
import test_four_stock_feed
from app.services import four_stock_feed as feed
from app.services.four_issuer import check_stock_review
from sqlalchemy.orm import sessionmaker
from test_four_execution import NOW, book
from test_four_routes import database

environment = test_four_stock_feed.environment


@pytest.fixture
def automatic(environment, monkeypatch):
    gateway, inbox, adapter = environment
    path = gateway.issuer.policy_path
    secret = path.parent / "auto-review.key"
    secret.write_bytes(b"v" * 32)
    secret.chmod(0o600)
    policy = json.loads(path.read_bytes())
    policy.update(auto_review="independent_v1", auto_review_key_sha256=sha256(secret.read_bytes()).hexdigest())
    path.write_text(json.dumps(policy))
    monkeypatch.setenv("KAI_EXEC_FOUR_STOCK_ISSUER_SHA256", sha256(path.read_bytes()).hexdigest())
    row = {"strategy": "short", "symbol": "005930", "watch_digest": "b" * 64, "review_digest": "a" * 64}
    report = {"status": "review_required", "items": [row], "session": str(NOW.date()), "held": []}
    ready = dict(row, session=str(NOW.date()), status="review_required", executable=False,
                 source_day="2026-12-30", corp_code="12345678")
    inspect = Mock(return_value=report)
    monkeypatch.setattr(feed, "inspect_stock", inspect)
    monkeypatch.setattr(feed, "_disclosure", lambda *_: {
        "disclosure_page": {"status": "000"}, "disclosure_started_at": NOW.isoformat(),
        "disclosure_checked_at": NOW.isoformat(),
    })
    monkeypatch.setattr(feed, "read_four_book", lambda *_: book(9990))
    monkeypatch.setattr(feed.FourPublisher, "stock_handoff", lambda self, **kw: kw["snapshot"](ready))
    return gateway, inbox, adapter, policy, report, ready, inspect


@pytest.fixture
def sessions(tmp_path):
    engine = database(tmp_path)
    yield sessionmaker(engine)
    engine.dispose()


def test_automatic_review_binds_only_one_verified_request(automatic, sessions):
    gateway, inbox, _, policy, _, _, inspect = automatic
    request = feed.tick(gateway, inbox=inbox, session_factory=sessions)
    inspect.assert_called_once_with(policy, verify_tape=True)
    assert request["review_status"] == "approved" and request["hold"] is False
    assert not (inbox.parent / "reviews.json").exists()
    assert not gateway.routes.stock.ledger.orders()
    check_stock_review(gateway.issuer, policy, request, NOW)
    for change in ({"symbol": "000660"}, {"strategy": "signal"}, {"watch_digest": "f" * 64},
                   {"limits": dict(request["limits"], risk_left_krw=request["limits"]["risk_left_krw"] + 1)}):
        with pytest.raises((ValueError, OSError)):
            check_stock_review(gateway.issuer, policy, {**request, **change}, NOW)
    with pytest.raises(ValueError):
        check_stock_review(gateway.issuer, policy, request, NOW + timedelta(seconds=3))


@pytest.mark.parametrize("case", ["blocked", "stale", "unknown", "manual", "late", "changed", "same_key"])
def test_auto_review_withholds_unverified_hypotheses(automatic, sessions, case, monkeypatch):
    from dataclasses import replace

    gateway, inbox, adapter, _, report, ready, _ = automatic
    if case == "blocked":
        adapter.krx_entry_block_reason.return_value = "restricted"
    elif case == "stale":
        monkeypatch.setattr(feed, "read_four_book", lambda *_: book(9990, NOW - timedelta(seconds=3)))
    elif case == "unknown":
        report.update(status="hold", reason="unverified_watch")
    elif case == "manual":
        (inbox.parent / "reviews.json").write_text("{}")
    elif case == "late":
        gateway = replace(gateway, clock=lambda: NOW + timedelta(minutes=7))
    elif case == "changed":
        ready["review_digest"] = "c" * 64
    else:
        (inbox.parent / "auto-review.key").write_bytes(b"r" * 32)
    if case in ("late", "unknown"):
        assert feed.tick(gateway, inbox=inbox, session_factory=sessions) is None
    else:
        with pytest.raises(ValueError):
            feed.tick(gateway, inbox=inbox, session_factory=sessions)
    if case in ("manual", "unknown", "late", "changed"):
        assert not adapter.mock_calls
    assert not list(inbox.parent.glob("review-*.json"))
    assert not list(inbox.iterdir()) and not gateway.routes.stock.ledger.orders()


@pytest.mark.parametrize("case", ["other_order", "manual", "tampered", "revoked", "key_changed"])
def test_cannot_reuse_automatic_evidence_after_state_change(automatic, sessions, case):
    from test_four_stock_feed import second_entry

    gateway, inbox, _, policy, *_ = automatic
    request = feed.tick(gateway, inbox=inbox, session_factory=sessions)
    evidence, = inbox.parent.glob("review-*.json")
    if case == "other_order":
        second_entry(gateway.routes.stock.ledger)
    elif case == "manual":
        (inbox.parent / "reviews.json").write_text("{}")
    elif case == "tampered":
        data = json.loads(evidence.read_bytes())
        data["evidence"]["limits"]["risk_left_krw"] += 1
        evidence.write_text(json.dumps(data))
    elif case == "revoked":
        evidence.with_suffix(".json.revoked").touch()
    else:
        (inbox.parent / "auto-review.key").write_bytes(b"x" * 32)
    with pytest.raises(ValueError):
        check_stock_review(gateway.issuer, policy, request, NOW)


def test_transient_disclosure_failure_can_be_reviewed_on_next_tick(automatic, sessions, monkeypatch):
    gateway, inbox, adapter, policy, *_ = automatic
    with monkeypatch.context() as patch:
        patch.setattr(feed, "_disclosure", Mock(side_effect=TimeoutError))
        with pytest.raises(TimeoutError):
            feed.tick(gateway, inbox=inbox, session_factory=sessions)
    assert not list(inbox.parent.glob("review-*.json"))
    request = feed.tick(gateway, inbox=inbox, session_factory=sessions)
    check_stock_review(gateway.issuer, policy, request, NOW)
    assert adapter.get_account_snapshot.call_count == 2


@pytest.mark.parametrize("case", ["missing", "false", "string", "duplicated", "unsigned"])
def test_inspection_requires_positive_tape_evidence_and_excludes_held_rows(tmp_path, monkeypatch, case):
    import subprocess

    from app.services import four_stock_inspection

    row = {"strategy": "short", "symbol": "005930", "session": str(NOW.date()), "review_digest": "a" * 64,
           "watch_digest": "b" * 64, "status": "review_required", "executable": False}
    packet = {"status": "review_required", "items": [row], "executable": False, "held": []}
    if case == "false":
        packet["tape_verified"] = False
    elif case == "string":
        packet["tape_verified"] = "true"
    elif case == "duplicated":
        packet.update(tape_verified=True, held=[row])
    elif case == "unsigned":
        packet.update(tape_verified=True)
        row["review_digest"] = ""

    def inspect(args, **kw):
        assert args[-2:] == ["--inspect", "--verify-tape"]
        return subprocess.CompletedProcess(args, 0, stdout=json.dumps(packet).encode())

    monkeypatch.setattr(four_stock_inspection, "_release", lambda *a, **kw: tmp_path)
    monkeypatch.setattr(subprocess, "run", inspect)
    with pytest.raises(ValueError):
        feed.inspect_stock({"stock_root": str(tmp_path.resolve()), "strategies": ["short"],
                            "session": str(NOW.date())}, verify_tape=True)


def test_revalidation_cannot_authorize_an_expired_account_snapshot(automatic, sessions):
    from dataclasses import replace

    gateway, inbox, adapter, *_ = automatic
    old = adapter.get_account_snapshot.return_value
    adapter.get_account_snapshot.return_value = replace(old, observed_at=NOW - timedelta(seconds=16))
    with pytest.raises(ValueError):
        feed.tick(gateway, inbox=inbox, session_factory=sessions)
    assert not list(inbox.parent.glob("review-*.json"))


def test_signature_expires_at_original_balance_boundary(automatic, sessions):
    from dataclasses import replace

    gateway, inbox, adapter, policy, *_ = automatic
    old = adapter.get_account_snapshot.return_value
    adapter.get_account_snapshot.return_value = replace(old, observed_at=NOW - timedelta(seconds=14.9))
    request = feed.tick(gateway, inbox=inbox, session_factory=sessions)
    check_stock_review(gateway.issuer, policy, request, NOW)
    with pytest.raises(ValueError):
        check_stock_review(gateway.issuer, policy, request, NOW + timedelta(milliseconds=100))
