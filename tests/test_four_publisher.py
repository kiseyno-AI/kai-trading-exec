import json
from hashlib import sha256

import pytest
from app.services.four_publisher import FourPublisher
from test_four_execution import NOW
from test_four_issuer import issuer_for, stock_case
from test_four_routes import account


def signed_publisher(tmp_path, monkeypatch, route, now, lanes, **extra):
    model = tmp_path / "model.key"
    model.write_bytes(b"m" * 32)
    model.chmod(0o600)
    inbox = tmp_path / "inbox"
    inbox.mkdir(mode=0o700)
    issuer = issuer_for(tmp_path, monkeypatch, route, now, lanes, inbox=str(inbox),
                        model_key_sha256=sha256(model.read_bytes()).hexdigest(), **extra)
    return FourPublisher(issuer, inbox)


@pytest.fixture
def stock_handoff(tmp_path, monkeypatch):
    planner = tmp_path / "planner"
    planner.mkdir(mode=0o700)
    handoff = stock_case(account(planner, "stock"))
    route = account(tmp_path, "stock")
    publisher = signed_publisher(tmp_path, monkeypatch, route, NOW, ["short"])
    return route, publisher, handoff


def test_published_stock_envelope_requires_unchanged_bound_evidence(stock_handoff):
    route, publisher, handoff = stock_handoff
    name = publisher.stock(packet=handoff["packet"], request=handoff["inputs"])
    envelope = publisher.inbox / name
    assert envelope.stat().st_mode & 0o777 == 0o600
    record = json.loads(envelope.read_bytes())
    assert record.pop("strategy") == "short" and name == record["signature"] + ".json"
    assert not route.ledger.orders()
    with pytest.raises(ValueError):
        publisher.stock(packet=handoff["packet"], request=handoff["inputs"])
    with pytest.raises(ValueError):
        publisher.issuer.reserve_and_issue(**{**record, "signature": "e" * 64})
    assert publisher.issuer.reserve_and_issue(**record) == handoff["key"]


@pytest.mark.parametrize("problem", ["inbox", "key", "changed", "hold", "private", "disabled"])
def test_unverified_model_output_or_destination_never_leaves_an_envelope(stock_handoff, problem, tmp_path):
    from dataclasses import replace

    route, publisher, handoff = stock_handoff
    if problem == "inbox":
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir(mode=0o700)
        publisher = replace(publisher, inbox=elsewhere)
    elif problem == "key":
        (tmp_path / "model.key").write_bytes(b"x" * 32)
    elif problem == "changed":
        handoff["packet"]["candidate"]["quantity"] = 1
    elif problem == "hold":
        handoff["inputs"]["hold"] = True
    elif problem == "private":
        publisher.inbox.chmod(0o750)
    elif problem == "disabled":
        publisher.issuer.policy_path.unlink()
    with pytest.raises((OSError, ValueError)):
        publisher.stock(packet=handoff["packet"], request=handoff["inputs"])
    assert not route.ledger.orders() and not list(publisher.inbox.iterdir())


def test_cannot_republish_a_claimed_message(stock_handoff):
    _, publisher, handoff = stock_handoff
    kwargs = {"packet": handoff["packet"], "request": handoff["inputs"]}
    name = publisher.stock(**kwargs)
    (publisher.inbox / name).rename(publisher.inbox / (name + ".claimed"))
    with pytest.raises(ValueError, match="already_claimed"):
        publisher.stock(**kwargs)


def test_unpinned_release_cannot_start_a_handoff(stock_handoff, monkeypatch):
    _, publisher, _ = stock_handoff
    monkeypatch.setattr("subprocess.Popen", lambda *_a, **_kw: pytest.fail("must not launch"))
    with pytest.raises(ValueError, match="core_release"):
        publisher.stock_handoff(strategy="short", symbol="005930", snapshot=lambda _: {})


def release(tmp_path, monkeypatch, publisher, *, stock=True, dirty=False, **settings):
    from subprocess import CompletedProcess

    revision, tree = "a" * 40, "b" * 40
    monkeypatch.setenv("HOME", str(tmp_path))
    project = "kai-krx-daily" if stock else "kai-paper-dual"
    root = tmp_path / ".local/share" / project / revision
    root.mkdir(mode=0o700, parents=True)
    api = root / "apps/api"
    api.mkdir(mode=0o700, parents=True)
    policy = publisher.issuer.policy_path
    updated = dict(json.loads(policy.read_text()), core_revision=revision, core_api_tree=tree, **settings)
    policy.write_text(json.dumps(updated))
    family = "STOCK" if stock else "ETF"
    monkeypatch.setenv(f"KAI_EXEC_FOUR_{family}_ISSUER_SHA256", sha256(policy.read_bytes()).hexdigest())

    def git(args, **kwargs):
        assert args[0] == "/usr/bin/git" and kwargs["cwd"] == root
        out = b" M apps/api/app/changed.py\n" if dirty else b""
        if "rev-parse" in args:
            out = f"{revision}\n{tree}\n".encode()
        return CompletedProcess(args, 0, stdout=out)

    monkeypatch.setattr("subprocess.run", git)
    return api, git


def test_modified_imported_code_blocks_the_child_process(stock_handoff, tmp_path, monkeypatch):
    _, publisher, _ = stock_handoff
    release(tmp_path, monkeypatch, publisher, dirty=True)
    monkeypatch.setattr("subprocess.Popen", lambda *_a, **_kw: pytest.fail("must not launch"))
    with pytest.raises(ValueError, match="dirty_core_release"):
        publisher.stock_handoff(strategy="short", symbol="005930", snapshot=lambda _: {})
    assert not list(publisher.inbox.iterdir())


def test_stock_launcher_takes_the_snapshot_only_after_verified_ready(stock_handoff, tmp_path, monkeypatch):
    from io import BytesIO
    from unittest.mock import MagicMock

    route, publisher, handoff = stock_handoff
    api, _ = release(tmp_path, monkeypatch, publisher, stock_root=str(tmp_path))
    monkeypatch.setenv("KAI_EXEC_FOUR_CORE_READONLY_DATABASE_URL", "synthetic_readonly_url")
    monkeypatch.setenv("UNRELATED_PRIVATE_SETTING", "must-not-be-inherited")
    ready = {"status": "review_required", "executable": False, "session": "2027-01-04",
             "symbol": "005930", "strategy": "short"}
    child = MagicMock(returncode=0, stdout=BytesIO(json.dumps(ready).encode() + b"\n"))
    child.communicate.return_value = (json.dumps(handoff["packet"]).encode(), None)
    popen = MagicMock()
    popen.return_value.__enter__.return_value = child
    monkeypatch.setattr("subprocess.Popen", popen)
    monkeypatch.setattr("select.select", lambda streams, *_: (streams, [], []))

    def snapshot(observed):
        assert observed == ready and not child.communicate.called
        return handoff["inputs"]

    name = publisher.stock_handoff(strategy="short", symbol="005930", snapshot=snapshot)
    args, options = popen.call_args
    assert "app.internal.stock_handoff" in args[0] and "--ready" in args[0]
    assert options["cwd"] == api and "UNRELATED_PRIVATE_SETTING" not in options["env"]
    assert options["env"]["DATABASE_URL"] not in args[0]
    assert json.loads(child.communicate.call_args.args[0]) == handoff["inputs"]
    assert (publisher.inbox / name).exists() and not route.ledger.orders()


@pytest.mark.parametrize("case", ["buy", "empty", "buy_held", "sell_only"])
def test_dual_launcher_binds_exact_core_files_to_one_order(tmp_path, monkeypatch, case):
    from pathlib import Path
    from subprocess import CompletedProcess

    from test_four_issuer import etf_case

    planner = tmp_path / "planner"
    planner.mkdir(mode=0o700)
    route = account(tmp_path, "etf")
    now, handoff = etf_case(account(planner, "etf"))
    frozen = tmp_path / "frozen.json"
    frozen.write_bytes(handoff["inputs"]["frozen"])
    frozen.chmod(0o600)
    publisher = signed_publisher(tmp_path, monkeypatch, route, now, ["plain"], etf_fee_bps=10,
                                 frozen_sha256=sha256(frozen.read_bytes()).hexdigest())
    api, git = release(tmp_path, monkeypatch, publisher, stock=False, frozen_path=str(frozen), auto_publish=True,
                       targets_root=str(tmp_path))

    def commands(args, **options):
        if args[0] == "/usr/bin/git":
            return git(args, **options)
        assert options["cwd"] == api and "app.krx_archive.dual_handoff" in args and "deltas" in args
        assert Path(args[args.index("--inventory") + 1]).read_bytes() == handoff["inputs"]["inventory"]
        assert "DATABASE_URL" not in options["env"]
        return CompletedProcess(args, 0, stdout=json.dumps(handoff["packet"]).encode())

    monkeypatch.setattr("subprocess.run", commands)
    if case == "empty":
        handoff["packet"]["orders"] = []
    if case == "sell_only":
        ledger = route.ledger
        ledger.reserve("prior", "plain", "114260", "buy", 2, 50000)
        ledger.bind("prior", "20270104:KRX:1")
        ledger.apply("prior", "20270104:KRX:1", filled_qty=2, filled_value=100000, fees=10)
        inventory = json.dumps(ledger.etf_inventory(now=now, first_session=now.date())).encode()
        handoff["inputs"]["inventory"] = inventory
        handoff["packet"]["inventory_sha256"] = sha256(inventory).hexdigest()
        orders = handoff["packet"]["orders"]
        orders.append(dict(orders[0], side="sell", symbol="114260"))
    arguments = {"window": "open", "quotes": handoff["inputs"]["quotes"], "allow_buys": case in ("buy", "empty")}
    with pytest.raises(ValueError, match="changed_issuer_policy"):
        publisher.dual_handoff(**arguments, expected_pin="0" * 64)
    name = publisher.dual_handoff(**arguments, expected_pin=sha256(publisher.issuer.policy_path.read_bytes()).hexdigest())
    if case in ("empty", "buy_held"):
        assert name is None and not list(publisher.inbox.iterdir())
        return
    record = json.loads((publisher.inbox / name).read_bytes())
    assert record.pop("strategy") == "plain"
    assert record["packet"] == handoff["packet"]
    assert record["leg_index"] == (1 if case == "sell_only" else 0)
    for key in ("frozen", "inventory"):
        record["inputs"][key] = record["inputs"][key].encode()
    expected = "2027-01-04:open:plain:0:114260:sell" if case == "sell_only" else handoff["key"]
    assert publisher.issuer.reserve_and_issue(**record) == expected
