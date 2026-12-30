"""Synthetic dual-model releases, KIS quotes and ETF ledgers only."""

import json
from dataclasses import replace
from datetime import timedelta
from hashlib import sha256
from pathlib import Path
from subprocess import CompletedProcess
from unittest.mock import Mock

import pytest
from app.services import four_etf_feed
from app.services.four_gateway import FourGateway
from app.services.four_routes import SplitAccounts
from test_four_issuer import etf_case
from test_four_publisher import release, signed_publisher
from test_four_routes import account


@pytest.fixture
def feed(tmp_path, monkeypatch):
    planner = tmp_path / "planner"
    planner.mkdir(mode=0o700)
    route = account(tmp_path, "etf")
    now, handoff = etf_case(account(planner, "etf"))
    frozen = tmp_path / "frozen.json"
    frozen.write_bytes(handoff["inputs"]["frozen"])
    frozen.chmod(0o600)
    publisher = signed_publisher(tmp_path, monkeypatch, route, now, ["plain"], auto_publish=True,
                                 etf_fee_bps=10, frozen_sha256=sha256(frozen.read_bytes()).hexdigest())
    api, git = release(tmp_path, monkeypatch, publisher, stock=False, frozen_path=str(frozen),
                       targets_root=str(tmp_path))
    gateway = FourGateway(SplitAccounts(account(tmp_path, "stock"), route), publisher.issuer, clock=lambda: now)
    broker = Mock()
    broker.is_krx_trading_day.return_value = True
    transport = Mock(return_value=(broker, "synthetic"))
    monkeypatch.setattr(FourGateway, "_transport", transport)
    monkeypatch.setattr(four_etf_feed, "prepare_four_snapshot", broker.prepare)

    def commands(args, **options):
        if args[0] == "/usr/bin/git":
            return git(args, **options)
        assert options["cwd"] == api and "app.krx_archive.dual_handoff" in args
        assert args[args.index("--window") + 1] == "open"
        assert Path(args[args.index("--inventory") + 1]).read_bytes() == handoff["inputs"]["inventory"]
        assert json.loads(Path(args[args.index("--quotes") + 1]).read_bytes()) == handoff["inputs"]["quotes"]
        return CompletedProcess(args, 0, stdout=json.dumps(handoff["packet"]).encode())

    monkeypatch.setattr("subprocess.run", commands)
    quote = Mock(return_value={
        "bid": 50_000, "ask": 50_000, "bid_size": 20, "ask_size": 10, "observed_at": now.isoformat(),
    })
    monkeypatch.setattr(four_etf_feed, "read_four_book", quote)
    return gateway, publisher.inbox, transport, quote


def test_exchange_books_reach_pinned_release_and_only_publish_one_signed_leg(feed):
    gateway, inbox, transport, quote = feed
    name = four_etf_feed.tick(gateway, inbox=inbox)
    record = json.loads((inbox / name).read_bytes())
    assert record["strategy"] == "plain" and name == record["signature"] + ".json"
    assert not gateway.routes.etf.ledger.orders()
    assert four_etf_feed.tick(gateway, inbox=inbox) is None
    transport.assert_called_once_with(gateway.routes.etf)
    broker, token = transport.return_value
    broker.prepare.assert_called_once_with(gateway, broker, token)
    assert {call.args[2] for call in quote.call_args_list} == {"069500", "114260", "122630"}
    assert quote.call_count == 3


@pytest.mark.parametrize("case", [
    "before_delayed_open", "after_open", "missing_opt_in", "disabled", "active", "queued",
])
def test_quiet_or_unsettled_accounts_do_not_poll_the_broker(feed, monkeypatch, case):
    gateway, inbox, transport, _ = feed
    now = gateway._now()
    if case in ("before_delayed_open", "after_open"):
        hour, minute = (9, 0) if case == "before_delayed_open" else (10, 1)
        gateway = replace(gateway, clock=lambda: now.replace(hour=hour, minute=minute))
    elif case in ("missing_opt_in", "disabled"):
        path = gateway.issuer.policy_path
        policy = json.loads(path.read_bytes())
        del policy["auto_publish"]
        if case == "disabled":
            policy["auto_publish"] = "true"
        path.write_text(json.dumps(policy))
        monkeypatch.setenv("KAI_EXEC_FOUR_ETF_ISSUER_SHA256", sha256(path.read_bytes()).hexdigest())
    elif case == "queued":
        (inbox / "pending.json").touch(mode=0o600)
    else:
        ledger = gateway.routes.etf.ledger
        ledger.reserve("order", "plain", "069500", "buy", 1, 50000, metadata={"session": str(now.date())})
    assert four_etf_feed.tick(gateway, inbox=inbox) is None
    transport.assert_not_called()


def test_unsettled_fees_allow_only_verified_inventory_to_reach_core(feed, monkeypatch):
    gateway, inbox, _, _ = feed
    ledger = gateway.routes.etf.ledger
    key = "2027-01-04:open:plain:0:069500:buy"
    ledger.reserve(key, "plain", "069500", "buy", 1, 50000, metadata={"session": "2027-01-04", "window": "open"})
    ledger.bind(key, "20270104:KRX:1")
    ledger.apply(key, "20270104:KRX:1", filled_qty=1, filled_value=50000, fees=None)
    launch = Mock(return_value=None)
    monkeypatch.setattr(four_etf_feed.FourPublisher, "dual_handoff", launch)
    four_etf_feed.tick(gateway, inbox=inbox)
    launch.assert_called_once()
    assert ledger.snapshot("plain")["available"] == 0


def test_live_transport_warms_each_symbol_before_collecting_fresh_quotes(feed, monkeypatch):
    gateway, inbox, transport, quote = feed
    broker, token = transport.return_value
    broker.settings.runtime_mode = "live"
    benchmark = Mock(side_effect=lambda adapter, token, symbol: {"symbol": symbol})
    warm = Mock(return_value=True)
    monkeypatch.setattr(four_etf_feed, "read_etf_quote", benchmark)
    monkeypatch.setattr(four_etf_feed, "prepare_etf_risk", warm)

    def read(*args):
        assert warm.call_count == 1 and benchmark.call_count == 3
        return quote.return_value

    quote.side_effect = read
    four_etf_feed.tick(gateway, inbox=inbox)
    proofs = {code: {"symbol": code} for code in ("069500", "114260", "122630")}
    warm.assert_called_once_with(broker.settings, broker.prepare.return_value, proofs, gateway._now())
    for code in proofs:
        benchmark.assert_any_call(broker, token, code)


@pytest.mark.parametrize("problem", ["transport", "identity", "breadth", "rejected"])
def test_failed_buy_evidence_does_not_prevent_sell_planning(feed, monkeypatch, problem):
    gateway, inbox, transport, quote = feed
    broker, _ = transport.return_value
    broker.settings.runtime_mode = "live"
    benchmark = Mock(return_value={})
    warm = Mock(return_value=False)
    if problem == "breadth":
        warm.side_effect = TimeoutError
    elif problem != "rejected":
        benchmark.side_effect = [{}, TimeoutError() if problem == "transport" else ValueError()]
    publish = Mock(return_value=None)
    monkeypatch.setattr(four_etf_feed, "read_etf_quote", benchmark)
    monkeypatch.setattr(four_etf_feed, "prepare_etf_risk", warm)
    monkeypatch.setattr(four_etf_feed.FourPublisher, "dual_handoff", publish)
    four_etf_feed.tick(gateway, inbox=inbox)
    assert warm.call_count == 1
    if problem in ("transport", "identity"):
        assert warm.call_args.args[2] == {}
    assert quote.call_count == 3
    publish.assert_called_once()
    assert publish.call_args.kwargs["allow_buys"] is False


def test_modified_frozen_model_stops_before_transport(feed):
    gateway, inbox, transport, _ = feed
    path = Path(json.loads(gateway.issuer.policy_path.read_bytes())["frozen_path"])
    path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises(ValueError):
        four_etf_feed.tick(gateway, inbox=inbox)
    transport.assert_not_called()


@pytest.mark.parametrize("case", ["closed", "stale", "wrong_window", "zero_depth", "crossed", "tick"])
def test_only_current_executable_exchange_books_reach_core(feed, monkeypatch, case):
    gateway, inbox, transport, quote = feed
    now = gateway._now()
    if case == "closed":
        transport.return_value[0].is_krx_trading_day.return_value = None
    elif case in ("stale", "wrong_window"):
        seconds = 5 if case == "stale" else 2
        quote.return_value["observed_at"] = (now - timedelta(seconds=seconds)).isoformat()
    elif case == "zero_depth":
        quote.return_value["bid_size"] = 0
    else:
        quote.return_value["ask"] = 49995 if case == "crossed" else 50001
    launch = Mock()
    monkeypatch.setattr(four_etf_feed.FourPublisher, "dual_handoff", launch)
    with pytest.raises(ValueError):
        four_etf_feed.tick(gateway, inbox=inbox)
    launch.assert_not_called()


def test_unchanged_inventory_backs_off_but_settlement_allows_an_immediate_replan(feed, monkeypatch):
    gateway, inbox, transport, _ = feed
    launch = Mock(return_value=None)
    monkeypatch.setattr(four_etf_feed.FourPublisher, "dual_handoff", launch)
    monkeypatch.setattr("time.monotonic", lambda: 100.0)
    for _ in range(4):
        assert four_etf_feed.tick(gateway, inbox=inbox) is None
    assert transport.call_count == launch.call_count == 1
    assert transport.return_value[0].prepare.call_count == 1
    monkeypatch.setattr("time.monotonic", lambda: 115.0)
    four_etf_feed.tick(gateway, inbox=inbox)
    assert transport.call_count == launch.call_count == 2
    ledger = gateway.routes.etf.ledger
    ledger.reserve("fill", "plain", "069500", "buy", 1, 50000)
    ledger.bind("fill", "20270104:KRX:1")
    ledger.apply("fill", "20270104:KRX:1", filled_qty=1, filled_value=50000, fees=10)
    four_etf_feed.tick(gateway, inbox=inbox)
    assert transport.call_count == launch.call_count == 3


def test_close_auction_uses_only_the_close_window(feed, monkeypatch):
    gateway, inbox, _, quote = feed
    close = gateway._now().replace(hour=15, minute=20)
    gateway = replace(gateway, clock=lambda: close)
    quote.return_value["observed_at"] = close.isoformat()
    launch = Mock(return_value=None)
    monkeypatch.setattr(four_etf_feed.FourPublisher, "dual_handoff", launch)
    four_etf_feed.tick(gateway, inbox=inbox)
    assert launch.call_args.kwargs["window"] == "close"
