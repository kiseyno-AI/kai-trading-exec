"""Only synthetic policies, private temporary files and a local Core inspection double."""

import hmac
import json
import subprocess
from datetime import timedelta
from hashlib import sha256
from unittest.mock import Mock

import pytest
from scripts import check_four_stock_reviews as cli
from test_four_execution import NOW
from test_four_publisher import release, signed_publisher
from test_four_routes import account


@pytest.fixture
def inspection(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    stock = root / "stock"
    stock.mkdir(mode=0o700)
    route = account(root, "stock")
    key = stock / "review.key"
    key.write_bytes(b"r" * 32)
    key.chmod(0o600)
    publisher = signed_publisher(stock, monkeypatch, route, NOW, ["short", "signal"], auto_publish=True,
                                 review_key_sha256=sha256(key.read_bytes()).hexdigest())
    api, git = release(root, monkeypatch, publisher, stock_root=str(root))
    publisher.issuer.policy_path.rename(stock / "policy.json")
    (stock / "approval.key").rename(root / "approval.key")
    monkeypatch.setenv("KAI_EXEC_FOUR_WORKER_ROOT", str(root))
    monkeypatch.setattr(cli, "load_settings", lambda: route.settings)
    monkeypatch.setattr(cli, "datetime", Mock(now=lambda _: NOW))
    row = {"status": "review_required", "executable": False, "session": "2027-01-04", "strategy": "short",
           "symbol": "005930", "watch_digest": "b" * 64, "review_digest": "a" * 64, "corp_code": "12345678"}
    packet = {"status": "review_required", "executable": False,
              "items": [row, dict(row, strategy="signal", review_digest="c" * 64)],
              "held": [{"strategy": "short", "symbol": "000660", "reason": "unverified_review"}]}

    def run(args, **kwargs):
        if args[0] == "/usr/bin/git":
            return git(args, **kwargs)
        assert args[-5:] == ["-m", "app.internal.stock_handoff", "--root", str(root), "--inspect"]
        assert kwargs["cwd"] == api and kwargs["stdin"] == subprocess.DEVNULL
        assert set(kwargs["env"]) == {"PATH", "OPENBLAS_NUM_THREADS", "DB_AUTO_UPGRADE"}
        return subprocess.CompletedProcess(args, 3 if packet["status"] == "hold" else 0,
                                           stdout=json.dumps(packet).encode())

    monkeypatch.setattr(subprocess, "run", run)
    return packet


def test_preview_exposes_review_identities_and_held_rows_only(inspection, capsys):
    assert cli.main([]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "status": "review_required", "session": "2027-01-04", "executable": False, "order_authorized": False,
        "items": [{"strategy": "short", "symbol": "005930", "watch_digest": "b" * 64, "review_digest": "a" * 64},
                  {"strategy": "signal", "symbol": "005930", "watch_digest": "b" * 64, "review_digest": "c" * 64}],
        "held": [{"strategy": "short", "symbol": "000660"}],
    }


@pytest.mark.parametrize("reason", ["outside_slot", "no_verified_long_view", "unexpected private details"])
def test_core_holds_stay_closed_with_only_known_reasons(inspection, capsys, reason):
    inspection.clear()
    inspection.update(status="hold", executable=False, reason=reason)
    if reason == "no_verified_long_view":
        inspection["held"] = [{"strategy": "signal", "symbol": "000660", "reason": "unverified_review"}]
    assert cli.main([]) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "hold" and report["executable"] is report["order_authorized"] is False
    assert report["reason"] == ("preflight_failed" if reason.startswith("unexpected") else reason)
    if reason == "no_verified_long_view":
        assert report["held"] == [{"strategy": "signal", "symbol": "000660"}]


@pytest.fixture
def staged(inspection, tmp_path):
    root = tmp_path.resolve()
    policy = json.loads((root / "stock/policy.json").read_bytes())
    item = {"strategy": "signal", "symbol": "005930", "review_status": "approved", "hold": False,
            "risk_left_krw": 20000, "symbol_room_krw": 2000000, "watch_digest": "b" * 64, "review_digest": "c" * 64}
    record = {"schema_version": "four_stock_reviews.v1", "mode": "mock", "account_scope": policy["account_scope"],
              "session": "2027-01-04", "expires_at": (NOW + timedelta(minutes=2)).isoformat(), "items": [item]}

    def stage(**changes):
        contents = {**record, **changes}
        data = json.dumps(contents, sort_keys=True, separators=(",", ":")).encode()
        signature = hmac.digest(b"r" * 32, b"kai:four-stock-reviews:v1\0" + data, "sha256").hex()
        path = root / "staged.json"
        path.write_text(json.dumps({**contents, "signature": signature}))
        path.chmod(0o600)
        return path

    return item, stage


def test_exact_review_subset_matches_without_touching_any_files(staged, capsys):
    _, stage = staged
    path = stage()

    def files():
        return {f: (f.stat().st_mtime_ns, f.read_bytes()) for f in path.parent.rglob("*") if f.is_file()}

    before = files()
    assert cli.main(["--reviews", str(path)]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "reviews_match" and report["order_authorized"] is report["executable"] is False
    assert report["items"] == [{"strategy": "signal", "symbol": "005930",
                                 "watch_digest": "b" * 64, "review_digest": "c" * 64}]
    assert files() == before


@pytest.mark.parametrize("problem", [
    "tampered", "duplicate", "empty", "held", "unapproved", "mixed", "other_session", "expired",
    "account", "mode", "watch", "review", "core_held", "zero_limit", "private", "symlink",
    "installed", "wrong_key", "unknown_decision", "conflicting_session",
])
def test_never_confirm_partial_or_invalid_reviews(staged, capsys, problem):
    item, stage = staged
    updates = {
        "duplicate": {"items": [item, item]}, "empty": {"items": []},
        "mixed": {"items": [item, dict(item, symbol="000660", hold=True)]},
        "other_session": {"session": "2027-01-05"}, "expired": {"expires_at": NOW.isoformat()},
        "account": {"account_scope": "0" * 24}, "mode": {"mode": "live"}, "unknown_decision": {"hold": True},
    }
    item.update({
        "held": {"hold": True}, "unapproved": {"review_status": "pending"},
        "watch": {"watch_digest": "d" * 64}, "review": {"review_digest": "a" * 64},
        "core_held": {"symbol": "000660", "strategy": "short"}, "zero_limit": {"risk_left_krw": 0},
        "conflicting_session": {"session": "2027-01-05"},
    }.get(problem, {}))
    path = stage(**updates.get(problem, {}))
    if problem == "tampered":
        path.write_text(path.read_text().replace("20000", "50000"))
    elif problem == "private":
        path.chmod(0o644)
    elif problem == "symlink":
        path.symlink_to(path.rename(path.with_name("hidden")))
    elif problem == "installed":
        path = path.rename(path.parent / "stock/reviews.json")
    elif problem == "wrong_key":
        (path.parent / "stock/review.key").write_bytes(b"x" * 32)
    assert cli.main(["--reviews", str(path)]) == 1
    out = capsys.readouterr()
    assert not out.err and str(path) not in out.out
    reason = {
        "tampered": "invalid_stock_review", "expired": "invalid_stock_review", "other_session": "invalid_stock_review",
        "account": "invalid_stock_review", "mode": "invalid_stock_review", "duplicate": "ambiguous_stock_review",
        "watch": "changed_stock_review", "review": "changed_stock_review", "core_held": "changed_stock_review",
        "conflicting_session": "changed_stock_review", "wrong_key": "invalid_review_key",
        "symlink": "staged_file_required", "installed": "staged_file_required", "private": "preflight_failed",
    }.get(problem, "incomplete_reviews")
    assert json.loads(out.out) == {"status": "hold", "reason": reason,
                                  "executable": False, "order_authorized": False}


@pytest.mark.parametrize("problem", [
    "untrusted_policy", "wrong_binding", "wrong_session", "executable", "bad_status", "duplicate",
    "ambiguous_hold", "outside_window", "mixed_watch", "malformed", "key_in_symbol", "changed_policy",
])
def test_bad_inspection_never_reaches_a_reviewer(inspection, monkeypatch, tmp_path, capsys, problem):
    first, second = inspection["items"]
    policy = tmp_path / "stock/policy.json"
    if problem == "untrusted_policy":
        monkeypatch.delenv("KAI_EXEC_FOUR_STOCK_ISSUER_SHA256")
    elif problem == "wrong_binding":
        policy.write_text(json.dumps(dict(json.loads(policy.read_bytes()), account_scope="0" * 24)))
        monkeypatch.setenv("KAI_EXEC_FOUR_STOCK_ISSUER_SHA256", sha256(policy.read_bytes()).hexdigest())
    elif problem == "executable":
        inspection["executable"] = True
    elif problem == "duplicate":
        inspection["items"].append(first)
    elif problem == "ambiguous_hold":
        inspection["held"].append({"strategy": "short", "symbol": "005930", "reason": "unverified_review"})
    elif problem == "outside_window":
        monkeypatch.setattr(cli, "datetime", Mock(now=Mock(side_effect=[NOW, NOW.replace(minute=15)])))
    elif problem == "mixed_watch":
        second["watch_digest"] = "d" * 64
    elif problem == "changed_policy":
        run = subprocess.run

        def change(*args, **kwargs):
            result = run(*args, **kwargs)
            if "--inspect" in args[0]:
                policy.write_text("{}")
            return result

        monkeypatch.setattr(subprocess, "run", change)
    else:
        first.update({"wrong_session": {"session": "2027-01-05"}, "bad_status": {"status": "candidate"},
                      "malformed": {"watch_digest": "short"}, "key_in_symbol": {"symbol": "private"}}[problem])
    assert cli.main([]) == 1
    reason = "outside_slot" if problem == "outside_window" else "preflight_failed"
    assert json.loads(capsys.readouterr().out) == {"status": "hold", "reason": reason,
                                                  "executable": False, "order_authorized": False}


@pytest.mark.parametrize(("stamp", "reason"), [
    (NOW.replace(year=2026, month=12, day=31), "closed"),
    (NOW.replace(hour=9), "outside_slot"),
    (NOW.replace(minute=5, second=59), "outside_slot"),
    (NOW.replace(minute=15), "outside_slot"),
])
def test_closed_or_outside_window_needs_no_policy_or_child_process(monkeypatch, capsys, stamp, reason):
    monkeypatch.delenv("KAI_EXEC_FOUR_WORKER_ROOT", raising=False)
    monkeypatch.setattr(cli, "datetime", Mock(now=lambda _: stamp))
    assert cli.main([]) == 1
    assert json.loads(capsys.readouterr().out)["reason"] == reason


def test_first_minute_of_delayed_open_review_window_accepts_an_inspection(inspection, monkeypatch, capsys):
    monkeypatch.setattr(cli, "datetime", Mock(now=lambda _: NOW.replace(minute=6)))
    assert cli.main([]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "review_required"


def test_relative_review_path_is_not_a_private_staging_location(staged, monkeypatch, capsys):
    _, stage = staged
    path = stage()
    monkeypatch.chdir(path.parent)
    assert cli.main(["--reviews", path.name]) == 1
    assert json.loads(capsys.readouterr().out)["reason"] == "staged_file_required"
