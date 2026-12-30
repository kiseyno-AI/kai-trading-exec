import hmac
import json
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
from unittest.mock import Mock

import pytest
from app.broker.base import BrokerAccountHolding, BrokerAccountSnapshot
from app.broker.kis import _mask_account
from app.services import four_stock_feed as feed
from app.services.four_gateway import FourGateway
from app.services.four_routes import SplitAccounts
from test_four_execution import NOW, book, entry
from test_four_publisher import signed_publisher
from test_four_routes import account


@pytest.fixture
def environment(tmp_path, monkeypatch):
    stock = account(tmp_path, "stock")
    key = tmp_path / "review.key"
    key.write_bytes(b"r" * 32)
    key.chmod(0o600)
    publisher = signed_publisher(tmp_path, monkeypatch, stock, NOW, ["short", "signal"], auto_publish=True,
                                 review_key_sha256=sha256(key.read_bytes()).hexdigest())
    gateway = FourGateway(SplitAccounts(stock), publisher.issuer, clock=lambda: NOW)
    adapter = Mock(provider="kis", settings=stock.settings)
    adapter.is_krx_trading_day.return_value = True
    adapter.krx_entry_block_reason.return_value = None
    adapter.get_account_snapshot.return_value = BrokerAccountSnapshot(
        observed_at=NOW, source="kis:account_snapshot", available_cash=Decimal(3000000),
        total_asset_value=Decimal(8000000),
        payload={"account_number_masked": _mask_account(stock.settings.kis_account_number)},
    )
    monkeypatch.setattr(FourGateway, "_transport", lambda self, route: (adapter, "fake"))
    monkeypatch.setattr(feed, "read_four_book", lambda *_: book(9700))
    return gateway, publisher.inbox, adapter


def test_idle_and_missing_review_never_query_market_or_trigger_buy(environment):
    gateway, inbox, adapter = environment
    assert feed.tick(gateway, inbox=inbox) is None
    assert not adapter.mock_calls and not list(inbox.iterdir())


def test_owned_protective_exit_has_priority_without_buy_reviews(environment):
    gateway, inbox, adapter = environment
    ledger = gateway.routes.stock.ledger
    key = entry(ledger)["key"]
    ledger.bind(key, "20270104:KRX:123")
    ledger.apply(key, "20270104:KRX:123", filled_qty=10, filled_value=100000, fees=20)
    adapter.get_account_snapshot.return_value.holdings.append(BrokerAccountHolding(symbol="005930", quantity=10))
    name = feed.tick(gateway, inbox=inbox)
    record = json.loads((inbox / name).read_bytes())
    assert record.pop("strategy") == "short" and record["parent"] == key
    assert len(ledger.orders()) == 1
    new = gateway.issuer.reserve_and_issue(**record)
    assert ledger.order(new)["metadata"]["reason"] == "stop"


def approve(gateway, **updates):
    path = gateway.issuer.policy_path.parent
    policy = json.loads(gateway.issuer.policy_path.read_bytes())
    row = {"strategy": "short", "symbol": "005930", "watch_digest": "b" * 64, "review_digest": "a" * 64,
           "review_status": "approved", "hold": False, "risk_left_krw": 20000, "symbol_room_krw": 2000000}
    row.update(updates)
    signed = {"schema_version": "four_stock_reviews.v1", "mode": "mock", "account_scope": policy["account_scope"],
              "session": "2027-01-04", "expires_at": (NOW + timedelta(minutes=2)).isoformat(), "items": [row]}
    data = json.dumps(signed, sort_keys=True, separators=(",", ":")).encode()
    sig = hmac.digest((path / "review.key").read_bytes(), b"kai:four-stock-reviews:v1\0" + data, "sha256")
    reviews = path / "reviews.json"
    reviews.write_text(json.dumps({**signed, "signature": sig.hex()}))
    reviews.chmod(0o600)
    return {k: row[k] for k in ("strategy", "symbol", "review_digest", "watch_digest")} | {
        "session": "2027-01-04", "source_day": "2026-12-30", "corp_code": "12345678",
    }


def test_entry_once_after_matching_review_and_current_disclosure(environment, monkeypatch):
    gateway, inbox, adapter = environment
    ready = approve(gateway)
    disclosure = Mock(return_value={"disclosure_page": {"status": "000"}, "disclosure_started_at": NOW.isoformat(),
                                    "disclosure_checked_at": NOW.isoformat()})
    monkeypatch.setattr(feed, "_disclosure", disclosure)

    def checked(self, *, strategy, symbol, snapshot, expected_pin):
        assert strategy == "short" and symbol == "005930"
        request = snapshot(ready)
        assert request["review_status"] == "approved" and request["hold"] is False
        assert request["limits"] == {"lane_cash_krw": 3000000, "risk_left_krw": 20000,
                                     "symbol_room_krw": 2000000, "account_equity_krw": 8000000}
        assert request["book"] == book(9700) and request["disclosure_page"]["status"] == "000"
        return "published"

    monkeypatch.setattr(feed.FourPublisher, "stock_handoff", checked)
    assert feed.tick(gateway, inbox=inbox) == "published"
    assert feed.tick(gateway, inbox=inbox) is None
    disclosure.assert_called_once()
    adapter.get_account_snapshot.assert_called_once()


@pytest.mark.parametrize("problem", ["unsigned", "held", "mismatch", "revoked", "account"])
def test_missing_or_changed_clearance_never_authorizes_entry(environment, monkeypatch, problem):
    gateway, inbox, adapter = environment
    ready = approve(gateway, hold=problem == "held")
    if problem == "unsigned":
        path = gateway.issuer.policy_path.parent / "reviews.json"
        path.write_text(path.read_text().replace("20000", "50000"))
    elif problem == "account":
        adapter.get_account_snapshot.return_value.payload.clear()
    elif problem == "mismatch":
        ready["watch_digest"] = "d" * 64

    def permission(*args):
        assert problem == "revoked"
        approve(gateway, hold=True)
        return {"disclosure_page": {"status": "000"}, "disclosure_started_at": NOW.isoformat(),
                "disclosure_checked_at": NOW.isoformat()}

    monkeypatch.setattr(feed, "_disclosure", permission)
    monkeypatch.setattr(feed.FourPublisher, "stock_handoff", lambda self, **kw: kw["snapshot"](ready))
    if problem == "held":
        assert feed.tick(gateway, inbox=inbox) is None
    else:
        with pytest.raises(ValueError):
            feed.tick(gateway, inbox=inbox)
    assert not gateway.routes.stock.ledger.orders() and not list(inbox.iterdir())


def test_prior_policy_still_protects_a_held_lot_but_cannot_fund_new_entries(environment, monkeypatch):
    from dataclasses import replace

    gateway, inbox, adapter = environment
    old = gateway.issuer
    ledger = gateway.routes.stock.ledger
    key = entry(ledger)["key"]
    ledger.bind(key, "20270104:KRX:123")
    ledger.apply(key, "20270104:KRX:123", filled_qty=10, filled_value=100000, fees=20)
    stamp = NOW + timedelta(days=1)
    issuer = replace(old, authority=replace(old.authority, clock=lambda: stamp))
    gateway = replace(gateway, issuer=issuer, clock=lambda: stamp)
    account_data = adapter.get_account_snapshot.return_value
    adapter.get_account_snapshot.return_value = replace(account_data, observed_at=stamp, positions=[],
        holdings=[BrokerAccountHolding(symbol="005930", quantity=10)])
    monkeypatch.setattr(feed, "read_four_book", lambda *_: book(9700, stamp))
    name = feed.tick(gateway, inbox=inbox)
    record = json.loads((inbox / name).read_bytes())
    assert record.pop("strategy") == "short"
    sale = issuer.reserve_and_issue(**record)
    assert ledger.order(sale)["metadata"]["session"] == "2027-01-05"
    with pytest.raises(ValueError, match="policy_mismatch"):
        issuer._policy("stock", ledger.require_family("stock", session=stamp.date()), "short", stamp)


def second_entry(ledger):
    from app.services.four_execution import reserve_entry
    from test_four_execution import stock

    return reserve_entry(ledger, {**stock(), "symbol": "000660"}, {**book(9990), "symbol": "000660"}, now=NOW)


@pytest.mark.parametrize("sold", [4, 10])
def test_budget_counts_only_open_risk_and_unfilled_reservations(environment, monkeypatch, sold):
    from app.services.four_execution import reserve_exit

    gateway, inbox, adapter = environment
    ready = approve(gateway, strategy="signal", risk_left_krw=200000)
    ledger = gateway.routes.stock.ledger
    key = entry(ledger)["key"]
    ledger.bind(key, "20270104:KRX:123")
    ledger.apply(key, "20270104:KRX:123", filled_qty=10, filled_value=100000, fees=20)
    sale = reserve_exit(ledger, key, {**book(9700), "bid_size": sold}, now=NOW)
    ledger.bind(sale["key"], "20270104:KRX:124")
    ledger.apply(sale["key"], "20270104:KRX:124", filled_qty=sold, filled_value=9700 * sold, fees=10)
    second_entry(ledger)
    monkeypatch.setattr(feed, "read_four_book", lambda *_: book(9990))
    monkeypatch.setattr(feed, "_disclosure", lambda *_: {})
    monkeypatch.setattr(feed.FourPublisher, "stock_handoff", lambda self, **kw: kw["snapshot"](ready))
    request = feed.tick(gateway, inbox=inbox)
    assert request["limits"]["risk_left_krw"] == (116000 if sold == 4 else 117500)


def test_missing_quote_for_one_parent_does_not_block_another_exit(environment, monkeypatch):
    gateway, inbox, adapter = environment
    ledger = gateway.routes.stock.ledger
    for idx, row in enumerate([entry(ledger), second_entry(ledger)]):
        oid = f"20270104:KRX:{123 + idx}"
        ledger.bind(row["key"], oid)
        ledger.apply(row["key"], oid, filled_qty=10, filled_value=100000, fees=20)
        adapter.get_account_snapshot.return_value.holdings.append(BrokerAccountHolding(symbol=row["symbol"], quantity=10))

    def quote(_, token, symbol):
        if symbol == "005930":
            raise ValueError("missing quote")
        return {**book(9700), "symbol": symbol}

    monkeypatch.setattr(feed, "read_four_book", quote)
    name = feed.tick(gateway, inbox=inbox)
    assert json.loads((inbox / name).read_bytes())["parent"] == "2027-01-04:short:000660:entry"


@pytest.mark.parametrize("restriction", [
    {"hold": True}, {"risk_left_krw": 1}, {"symbol_room_krw": 1},
    {"watch_digest": "c" * 64}, {"review_digest": "d" * 64},
])
def test_signed_limits_must_still_cover_the_decision_at_consumption(environment, restriction):
    from test_four_issuer import stock_case

    gateway, _, _ = environment
    decision = stock_case(gateway.routes.stock)
    approve(gateway, **restriction)
    with pytest.raises(ValueError, match="unconfirmed_stock_review"):
        gateway.issuer.issue(**decision)
    assert not list(gateway.issuer.authority.directory.iterdir())
