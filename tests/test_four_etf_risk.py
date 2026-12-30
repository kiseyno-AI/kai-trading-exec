"""Offline ETF admission with synthetic KIS observations and real breadth/cache checks."""

from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest
from app.broker.base import (
    BrokerAccountHolding,
    BrokerAccountOpenOrder,
    BrokerAccountSnapshot,
)
from app.services import live_market_context as context
from app.services.four_final_checks import _check_buy
from sqlalchemy.orm import Session
from test_four_origin import OPEN, etf
from test_four_staged import MockBook
from test_live_market_context import _ready_market, _snapshot_with_market


def _proof(symbol):
    price = 20000 if symbol == "122630" else 50000
    return {
        "symbol": symbol, "provider": "kis", "account_scope": "test-account",
        "started_at": OPEN - timedelta(seconds=2), "received_at": OPEN - timedelta(seconds=1),
        "output": {
            "bstp_kor_isnm": "ETF(실물복제/수익증권)",
            "etf_trgt_nmix_bstp_code": "9201" if symbol == "114260" else "2001",
            "etf_rprs_bstp_kor_isnm": "MKF 국고채지수(총수익)" if symbol == "114260" else "KOSPI200",
            "nav": str(price + 2), "prdy_last_nav": str(price), "nav_prdy_ctrt": "+0.01",
            "stck_prpr": str(price), "stck_prdy_clpr": str(price), "prdy_ctrt": "0.00",
        },
    }


@pytest.fixture
def admission(tmp_path, monkeypatch):
    from app.services import four_etf_risk

    ledger = MockBook(tmp_path / "etf")
    ledger.initialize(0, family="etf")
    row = etf(ledger, "plain")
    command = ledger.command(row, OPEN)
    settings = ledger.settings.model_copy(update={
        "runtime_mode": "live", "market_context_enabled": True, "market_regime_guard_enabled": True,
        "market_context_base_url": "http://core.test",
    })
    snapshot = BrokerAccountSnapshot(
        observed_at=OPEN, available_cash=Decimal(10000000), total_asset_value=Decimal(10000000),
        previous_total_asset_value=Decimal(10000000), unrealized_pnl=Decimal(0),
    )
    quote = {"bid": 49995, "ask": 50000, "symbol": command.symbol, "halted": False,
             "bid_size": 10, "ask_size": 10, "observed_at": OPEN.isoformat()}
    monkeypatch.setattr(context, "_CACHE", {})
    monkeypatch.setattr(context, "_fetch_market_snapshot", lambda **kw: _snapshot_with_market(
        _ready_market("KOSPI", OPEN.isoformat(), advancers=700, decliners=200),
    ))
    monkeypatch.setattr(context, "urlopen", lambda *a, **kw: pytest.fail("unexpected provider I/O"))
    monkeypatch.setattr(four_etf_risk, "four_account_scope", lambda settings: "test-account")
    with Session(ledger.engine) as db:
        from app.models.runtime import ExecutionPlanItem

        item = db.get(ExecutionPlanItem, command.execution_plan_item_id)
        item.risk_context["four_origin"]["account_scope"] = "test-account"
        yield {
            "db": db, "settings": settings, "adapter": SimpleNamespace(provider="kis", settings=settings),
            "item": item, "row": row, "command": command, "now": OPEN,
            "snapshot": snapshot, "scope": None, "exclude": None, "quote": quote,
        }


def _prepare(order, **changes):
    from app.services.four_etf_risk import prepare_etf_risk

    proofs = {symbol: _proof(symbol) for symbol in ("069500", "114260", "122630")}
    proofs.update(changes)
    return prepare_etf_risk(order["settings"], order["snapshot"], proofs, order["now"])


def test_etf_buy_needs_authenticated_benchmark_and_fresh_book_without_a_stock_sector(admission, monkeypatch):
    with pytest.raises(ValueError, match="etf_risk_evidence_unavailable"):
        _check_buy(**admission)
    assert _prepare(admission)
    monkeypatch.setattr(context, "_fetch_market_snapshot", lambda **kw: pytest.fail("I/O under final lock"))
    assert _check_buy(**admission) is None


@pytest.mark.parametrize("bad", [
    {"provider": "other"}, {"symbol": "122630"}, {"account_scope": "wrong"},
    {"received_at": OPEN + timedelta(milliseconds=1)}, {"started_at": OPEN},
    {"started_at": OPEN.replace(tzinfo=None)}, {"started_at": OPEN - timedelta(days=1)},
    {"output": {"etf_trgt_nmix_bstp_code": "9201"}}, {"output": {"etf_rprs_bstp_kor_isnm": ""}},
    {"output": {"bstp_kor_isnm": "stock"}}, {"output": {"stck_shrn_iscd": "114260"}},
    {"output": {"nav": "NaN"}}, {"output": {"prdy_last_nav": "0"}}, {"output": {"prdy_ctrt": "0.011"}},
    {"output": {"stck_prdy_clpr": "-1"}}, {"output": {"nav_prdy_ctrt": "0.02"}},
])
def test_bad_proof_invalidates_previous_success_even_for_same_snapshot(admission, bad):
    assert _prepare(admission)
    proof = _proof("069500")
    if "output" in bad:
        proof["output"].update(bad["output"])
    else:
        proof.update(bad)
    assert not _prepare(admission, **{"069500": proof})
    with pytest.raises(ValueError, match="etf_risk_evidence_unavailable"):
        _check_buy(**admission)


def test_rounded_negative_rates_and_a_moving_last_print_are_supported(admission):
    proof = _proof("069500")
    proof["output"].update(stck_prpr="49990", stck_prdy_clpr="50000", prdy_ctrt="-0.01",
                           nav="49992.13", nav_prdy_ctrt="-0.02")
    assert _prepare(admission, **{"069500": proof})
    assert _check_buy(**admission) is None


@pytest.mark.parametrize("weak", ["last", "nav", "book", "boundary"])
def test_dislocation_cannot_retain_unadjusted_quantity(admission, weak):
    proof = _proof("069500")
    if weak == "last":
        proof["output"].update(stck_prpr="48000", prdy_ctrt="-4.00")
    elif weak == "nav":
        proof["output"].update(nav="47000", nav_prdy_ctrt="-6.00")
    elif weak == "boundary":
        proof["output"].update(nav="51000", nav_prdy_ctrt="2.00")
    else:
        admission["quote"]["bid"] = 48000
    assert _prepare(admission, **{"069500": proof})
    with pytest.raises(ValueError, match="market_regime_final_boundary_changed"):
        _check_buy(**admission)


def _guard(order, *, local=()):
    from app.services.four_etf_risk import check_etf_risk

    check_etf_risk(
        settings=order["settings"], snapshot=order["snapshot"], origin=order["item"].risk_context["four_origin"],
        command=order["command"], quote=order["quote"], now=order["now"], local_buys=local,
    )


@pytest.mark.parametrize("source", ["holding", "open", "local"])
@pytest.mark.parametrize("symbol", ["122630", "114260", "005930"])
def test_benchmark_coverage_and_overlap_include_current_account_commitments(admission, source, symbol):
    local = ()
    if source == "holding":
        admission["snapshot"] = replace(admission["snapshot"], holdings=[BrokerAccountHolding(symbol, 1)])
    elif source == "open":
        admission["snapshot"] = replace(admission["snapshot"], open_orders=[BrokerAccountOpenOrder(symbol, "buy", 1, 1)])
    else:
        local = (SimpleNamespace(symbol=symbol, side="buy"),)
    assert _prepare(admission)
    if symbol == "114260":
        assert _guard(admission, local=local) is None
    else:
        reason = "market_regime_final_boundary_changed" if symbol == "122630" else "etf_risk_evidence_unavailable"
        with pytest.raises(ValueError, match=reason):
            _guard(admission, local=local)


@pytest.mark.parametrize("problem", ["identity", "replaced", "stale", "wrong_day", "wrong_book", "old_book"])
def test_final_boundary_revalidates_scope_snapshot_and_exchange_time(admission, problem):
    assert _prepare(admission)
    if problem == "identity":
        admission["item"].risk_context["four_origin"]["account_scope"] = "another"
    elif problem == "replaced":
        admission["snapshot"] = replace(admission["snapshot"])
    elif problem == "stale":
        admission["now"] += timedelta(seconds=admission["settings"].monitoring_max_quote_age_seconds)
        admission["quote"]["observed_at"] = admission["now"].isoformat()
    elif problem == "wrong_day":
        admission["quote"]["observed_at"] = (OPEN - timedelta(days=5)).isoformat()
    elif problem == "wrong_book":
        admission["quote"]["symbol"] = "122630"
    else:
        admission["quote"]["observed_at"] = (OPEN - timedelta(seconds=5)).isoformat()
    with pytest.raises(ValueError, match="etf_risk_evidence_unavailable"):
        _guard(admission)


def test_market_and_capital_vetoes_still_apply(admission, monkeypatch):
    monkeypatch.setattr(context, "_fetch_market_snapshot", lambda **kw: _snapshot_with_market(
        _ready_market("KOSPI", OPEN.isoformat(), advancers=100, decliners=700),
    ))
    assert _prepare(admission)
    with pytest.raises(ValueError, match="market_regime_final_boundary_changed"):
        _check_buy(**admission)
    admission["settings"] = admission["settings"].model_copy(update={"vol_corr_sizing_enabled": True})
    with pytest.raises(ValueError, match="vol_corr_quantity_cap_changed"):
        _check_buy(**admission)


def test_effective_price_for_leverage_doubles_notional_against_weak_cap(admission):
    admission["settings"] = admission["settings"].model_copy(update={
        "market_regime_sector_weak_multiplier": Decimal(1),
        "market_regime_sector_weak_max_notional_krw": Decimal(60000),
    })
    admission["command"] = admission["command"].model_copy(update={"symbol": "122630", "limit_price": Decimal(20000)})
    admission["quote"].update(symbol="122630", bid=19995, ask=20000)
    assert _prepare(admission)
    # The plain lane cannot buy the leveraged instrument.
    with pytest.raises(ValueError, match="etf_risk_evidence_unavailable"):
        _guard(admission)
    admission["item"].risk_context["four_origin"]["strategy"] = "leveraged"
    assert _guard(admission) is None
    with pytest.raises(ValueError, match="market_regime_final_boundary_changed"):
        _guard(admission, local=(SimpleNamespace(side="buy", symbol="069500"),))


def test_absent_or_evicted_kospi_breadth_never_falls_back_to_a_different_market(admission, monkeypatch):
    assert _prepare(admission)
    monkeypatch.setattr(context, "_CACHE", {})
    with pytest.raises(ValueError, match="etf_risk_evidence_unavailable"):
        _guard(admission)
    wrong = _snapshot_with_market(_ready_market("KOSDAQ", OPEN.isoformat()))
    wrong["markets"] = {"kosdaq": wrong["markets"]["kospi"]}
    monkeypatch.setattr(context, "_fetch_market_snapshot", lambda **kw: wrong)
    assert not _prepare(admission)


@pytest.mark.parametrize("change", ["lane", "quantity", "symbol"])
def test_native_approved_terms_must_match_before_using_benchmark_evidence(admission, change):
    assert _prepare(admission)
    if change == "lane":
        admission["row"]["strategy"] = "leveraged"
    elif change == "quantity":
        admission["item"].quantity_policy["quantity"] += 1
    else:
        admission["item"].symbol = "114260"
    with pytest.raises(ValueError, match="native_order_mismatch"):
        _check_buy(**admission)


def test_current_observation_cannot_authorize_a_prior_clock_after_rollback(admission):
    assert _prepare(admission)
    # Breadth may already have been warm before reading the ETF prices.
    context._CACHE["loaded_at"] = OPEN - timedelta(seconds=3)
    admission["now"] -= timedelta(milliseconds=1500)
    admission["quote"]["observed_at"] = admission["now"].isoformat()
    with pytest.raises(ValueError, match="etf_risk_evidence_unavailable"):
        _guard(admission)


@pytest.fixture
def leverage(admission, tmp_path, monkeypatch):
    from app.services.four_ledger import FourLedger
    from app.services.four_origin import four_reservation_digest

    book = FourLedger(tmp_path / "leverage", account_scope="test-account")
    book.initialize(0, family="etf")
    for i, (lane, lot, symbol, units) in enumerate([
        ("plain", 4, "069500", 5), ("plain", 3, "114260", 1), ("leveraged", 2, "069500", 1),
    ]):
        key, fill = f"seed-{i}", f"20270104:KRX:{i + 1}"
        book.reserve(key, lane, symbol, "buy", units, 50000, lot=lot)
        book.bind(key, fill)
        book.apply(key, fill, filled_qty=units, filled_value=units * 50000, fees=1)
    row = etf(book, "leveraged", symbol="122630", lot=2)
    admission["row"] = row
    admission["command"] = admission["command"].model_copy(update={
        "symbol": "122630", "limit_price": Decimal(20000), "idempotency_key": row["key"],
    })
    admission["item"].symbol = "122630"
    admission["item"].risk_context["four_origin"].update(
        strategy="leveraged", lot=2, key=row["key"], reservation_digest=four_reservation_digest(row),
    )
    admission["quote"].update(symbol="122630", bid=19995, ask=20000,
                              backing_bid=50000, backing_observed_at=OPEN.isoformat())
    admission["settings"] = admission["settings"].model_copy(update={"market_regime_sector_weak_multiplier": Decimal(1)})
    holdings = [
        BrokerAccountHolding(symbol, quantity, average_price=Decimal(50000), sellable_quantity=quantity,
                             unrealized_pnl=Decimal(0), unrealized_pnl_pct=Decimal(0))
        for symbol, quantity in (("069500", 6), ("114260", 1))
    ]
    admission["snapshot"] = replace(admission["snapshot"], holdings=holdings)
    funding = book.require_family
    monkeypatch.setattr(book, "require_family", lambda family, session: {
        **funding(family, session=session), "effective_session": session,
    })
    admission["ledger"] = book
    return admission


def test_122630_needs_enrolled_backing_on_both_sides_of_claim(leverage):
    assert _prepare(leverage)
    without_ledger = {k: v for k, v in leverage.items() if k != "ledger"}
    with pytest.raises(ValueError, match="etf_backing"):
        _check_buy(**without_ledger)
    assert _check_buy(**leverage) is None
    assert leverage["ledger"].claim_submission(leverage["row"]["key"], now=OPEN)["state"] == "unknown"
    assert _check_buy(**leverage) is None


@pytest.mark.parametrize("problem", [
    "missing", "short", "extra", "missing_bond", "missing_sellable", "not_sellable", "open_sale",
    "no_bid", "stale_bid", "price_drift", "unexpected_2x", "wrong_scope",
])
def test_122630_rejects_unverified_backing_and_cannot_borrow_plain_lot_shares(leverage, problem):
    snapshot = leverage["snapshot"]
    ordinary, bond = snapshot.holdings
    holdings, orders = [ordinary, bond], []
    if problem == "missing":
        holdings = [bond]
    elif problem == "missing_bond":
        holdings = [ordinary]
    elif problem in ("short", "extra"):
        qty = 5 if problem == "short" else 7
        holdings[0] = replace(ordinary, quantity=qty, sellable_quantity=qty)
    elif problem in ("missing_sellable", "not_sellable"):
        holdings[0] = replace(ordinary, sellable_quantity=None if problem == "missing_sellable" else 5)
    elif problem == "open_sale":
        orders = [BrokerAccountOpenOrder("069500", "sell", 2, 1, limit_price=Decimal(50000))]
    elif problem == "no_bid":
        leverage["quote"].pop("backing_bid")
    elif problem == "stale_bid":
        leverage["quote"]["backing_observed_at"] = (OPEN - timedelta(seconds=5)).isoformat()
    elif problem == "price_drift":
        leverage["quote"]["backing_bid"] = 39995
    elif problem == "unexpected_2x":
        holdings.append(replace(ordinary, symbol="122630", quantity=1, sellable_quantity=1, payload={"prpr": "20000"}))
    elif problem == "wrong_scope":
        leverage["item"].risk_context["four_origin"]["account_scope"] = "other"
    leverage["snapshot"] = replace(snapshot, holdings=holdings, positions=[], open_orders=orders)
    assert _prepare(leverage)
    with pytest.raises(ValueError, match="etf_backing"):
        _check_buy(**leverage)


def test_122630_reprices_another_leveraged_lot_even_when_own_lot_is_covered(leverage):
    ledger = leverage["ledger"]
    for symbol, qty, px in (("069500", 1, 70000), ("122630", 3, 20000)):
        key = "other-" + symbol
        ledger.reserve(key, "leveraged", symbol, "buy", qty, px, lot=4, etf_pair=(70000, 20000))
        ledger.bind(key, key)
        ledger.apply(key, key, filled_qty=qty, filled_value=px * qty, fees=1)
    ordinary, bond = leverage["snapshot"].holdings
    holdings = [replace(ordinary, quantity=7, sellable_quantity=7), bond,
                replace(ordinary, symbol="122630", quantity=3, sellable_quantity=3, payload={"prpr": "20000"})]
    leverage["snapshot"] = replace(leverage["snapshot"], holdings=holdings, positions=[])
    assert _prepare(leverage)
    assert _check_buy(**leverage) is None
    leverage["quote"]["backing_bid"] = 49995
    with pytest.raises(ValueError, match="etf_backing_insufficient"):
        _check_buy(**leverage)
