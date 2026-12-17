from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from app.db.base import Base
from app.models.runtime import BrokerOrder, BrokerOrderEvent, ExecutionFill
from app.services.artifact_integrity import artifact_integrity_is_valid
from app.services.weekly_slippage import weekly_slippage
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

MONDAY = date(2026, 11, 2)
SUBMIT = datetime(2026, 11, 2, 1, 0, 1, 300000, tzinfo=UTC)


@pytest.fixture()
def db():
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    engine.dispose()


def order(key="0000000001", *, side="buy", kind="limit", at=SUBMIT, amount=20060):
    symbol = "991234"
    book = {
        "version": 1, "exchange": "KRX", "venue": "kis", "session": "krx_regular",
        "symbol": symbol, "side": side, "order_type": kind, "time_in_force": "day",
        "decision_at": (at - timedelta(seconds=1)).isoformat(), "submit_at": at.isoformat(),
        "orderbook_at": (at - timedelta(milliseconds=300)).isoformat(),
        "received_at": (at - timedelta(milliseconds=100)).isoformat(),
        "source": "kis_exchange_orderbook_time",
        "bid": "9990", "ask": "10010", "bid_size": "100", "ask_size": "10",
    }
    row = {
        "ord_dt": at.strftime("%Y%m%d"), "ord_tmd": (at + timedelta(hours=9)).strftime("%H%M%S"),
        "pdno": symbol, "odno": key, "excg_id_dvsn_Cd": "KRX",
        "sll_buy_dvsn_cd": "02" if side == "buy" else "01",
        "ord_dvsn_cd": "00" if kind == "limit" else "01",
        "ord_qty": "2", "tot_ccld_qty": "2", "tot_ccld_amt": str(amount),
        "ord_unpr": "20000", "account": "never-publish",
    }
    return BrokerOrder(
        idempotency_key="internal-" + key, broker_order_id=key, symbol=symbol, mode="live",
        broker_name="kis", asset_class="stock", venue="kis", quantity=2,
        status="filled", side=side, created_at=at, submitted_at=at + timedelta(hours=9),
        request_metadata={"exchange": "KRX"}, raw_broker_payload={"order": row},
        events=[BrokerOrderEvent(
            event_type="submit_acknowledged", observed_at=at + timedelta(seconds=1),
            payload={"execution_quote_evidence": book},
        )],
        fills=[ExecutionFill(
            side=side, symbol=symbol, quantity=2, price=Decimal(amount) / 2,
            filled_at=at + timedelta(hours=9), settlement_currency="KRW",
        )],
    )


def report(db, *orders):
    db.add_all(orders)
    db.commit()
    return weekly_slippage(db, week_start=MONDAY)


def estimate(result, side="buy", kind="limit"):
    return next(item for item in result["estimates"]
                if item["side"] == side and item["order_type"] == kind)


def test_aggregate_uses_broker_notional_without_assuming_legacy_fill_times(db):
    result = report(db, order())
    assert artifact_integrity_is_valid(result)
    assert result["window_start"] == "2026-08-17"
    assert result["through"] == "2026-11-06"
    assert result["coverage"]["matched"] == 1
    assert len(result["estimates"]) == 4
    buy = estimate(result)
    assert buy["signed_touch_bps"] == pytest.approx(19.98002)
    assert buy["signed_mid_bps"] == buy["adverse_mid_bps"] == 30
    assert buy["upper_mid_bps"] is None
    assert not buy["usable"]
    assert estimate(result, "sell")["signed_mid_bps"] is None
    for value in ["991234", "0000000001", "never-publish", "internal-", "20060"]:
        assert value not in json.dumps(result)


def test_directional_fill_costs_keep_partial_fill_cancel_and_unknown_coverage(db):
    partial = order("partial", side="sell", kind="market", amount=9970)
    partial.status = "canceled"
    partial.raw_broker_payload["order"]["tot_ccld_qty"] = "1"
    partial.fills[0].quantity = 1
    partial.fills[0].price = Decimal(9970)
    partial.fills[0].payload = {"fill_time_precision": "observed_upper_bound"}
    favorable = order("improved", side="sell", kind="market", amount=20040)
    favorable.events[0].event_type = "submit_outcome_unknown"
    favorable.events[0].payload["broker_call_started"] = True
    unfilled = order("unfilled", amount=0)
    unfilled.status = "canceled"
    unfilled.fills = []
    unfilled.raw_broker_payload["order"]["tot_ccld_qty"] = "0"
    revised = order("revised")
    revised.raw_broker_payload["order"]["orgn_odno"] = "0000000066"
    no_book = order("legacy")
    no_book.events = []
    result = report(db, partial, favorable, unfilled, revised, no_book)
    overall = result["coverage"]
    assert (overall["orders"], overall["filled"], overall["matched"]) == (5, 4, 2)
    assert (overall["partial"], overall["amended"], overall["canceled"]) == (1, 1, 2)
    assert overall["fill_clock"] == {"observed_upper_bound": 1, "unknown": 3}
    assert overall["status"]["canceled"] == 2
    sell = estimate(result, "sell", "market")
    assert sell["signed_mid_bps"] == pytest.approx(-3.333333)
    assert sell["adverse_mid_bps"] == 10   # Favorable fills cannot offset this stress cost.
    assert sell["signed_touch_bps"] == pytest.approx(-13.34668)
    assert sell["improved_touch"] == sell["worse_touch"] == 1
    assert result["breakdowns"]["depth"]["at_most_10pct"]["matched"] == 2
    assert result["breakdowns"]["time"]["midday"]["matched"] == 2
    assert result["breakdowns"]["size"]["under_10"]["matched"] == 2


def sample(*, days=10, shock=False):
    rows = []
    for n in range(days):
        at = SUBMIT - timedelta(days=7 * (n // 5 + 1) - n % 5)
        for _ in range(3):
            rows.append(order(f"{len(rows):010}", at=at, amount=21000 if shock and n == 0 else 20060))
    return rows


@pytest.mark.parametrize("days,shock,missing,usable", [(10, False, 0, True), (9, False, 0, False),
                                                      (10, True, 0, False), (11, False, 9, False)])
def test_only_well_supported_stable_costs_are_eligible(db, days, shock, missing, usable):
    rows = sample(days=days, shock=shock)
    for n in range(missing):
        legacy = order(f"legacy{n}")
        legacy.events = []
        rows.append(legacy)
    result = estimate(report(db, *rows))
    assert result["matched"] == 3 * days
    assert result["days"] == days
    assert result["usable"] is usable
    if shock:
        assert result["adverse_mid_bps"] == 77
        assert result["upper_mid_bps"] == 171
    else:
        assert result["upper_mid_bps"] == 30


def run_cli(directory, url, week="2026-11-02"):
    script = Path(__file__).resolve().parents[1] / "scripts" / "export_weekly_slippage.py"
    return subprocess.run(
        [sys.executable, str(script), "--week-start", week, "--output-dir", str(directory)],
        env={"KAI_EXEC_DATABASE_URL": url, "PATH": os.environ["PATH"]}, cwd=directory,
        capture_output=True, text=True, timeout=10, check=False,
    )


def test_cli_is_read_only_restart_safe_and_never_overwrites_a_report(tmp_path):
    path = tmp_path / "fixture.sqlite"
    url = f"sqlite:///{path}"
    assert run_cli(tmp_path, url).returncode != 0
    assert not path.exists()
    engine = create_engine(url)
    Base.metadata.create_all(engine)
    with Session(engine) as db:
        expected = report(db, order())
    engine.dispose()
    before = path.read_bytes()
    first = run_cli(tmp_path, url)
    assert first.returncode == 0, first.stderr
    assert not any(value in first.stdout for value in ("991234", "never-publish", str(path)))
    artifact = tmp_path / "2026-11-02.slippage.json"
    assert json.loads(artifact.read_text()) == expected
    assert run_cli(tmp_path, url).returncode == 0
    artifact.write_text("preserve")
    assert run_cli(tmp_path, url).returncode != 0
    assert artifact.read_text() == "preserve"
    assert path.read_bytes() == before
    for week in ("2026-11-03", "2999-01-07"):
        assert run_cli(tmp_path, url, week).returncode != 0
        assert not (tmp_path / f"{week}.slippage.json").exists()
    failed = run_cli(tmp_path, "invalid://username:never-publish@localhost")
    assert failed.returncode != 0 and "never-publish" not in failed.stderr


@pytest.mark.parametrize(
    "book,row",
    [
        ({"source": "receipt_only"}, {}),
        ({"exchange": "NXT"}, {}),
        ({"venue": "other"}, {}),
        ({"symbol": "different"}, {}),
        ({"bid": "-5"}, {}),
        ({"bid": "NaN"}, {}),
        ({"ask": "9990"}, {}),
        ({"orderbook_at": "2026-11-02T00:59:53Z"}, {}),
        ({"received_at": "2026-11-02T01:00:03Z"}, {}),
        ({"submit_at": "2026-11-02T01:00:01"}, {}),
        ({"session": "krx_after_single_price"}, {}),
        ({}, {"ord_tmd": None}),
        ({}, {"ord_tmd": "100011"}),
        ({}, {"tot_ccld_qty": "1"}),
        ({}, {"tot_ccld_amt": None}),
        ({}, {"avg_prvs": "8850"}),
        ({}, {"sll_buy_dvsn_cd": "01"}),
        ({}, {"odno": "mismatch"}),
        ({}, {"pdno": "mismatch"}),
    ],
)
def test_unverified_prices_timestamps_or_identities_cannot_supply_a_zero_cost(db, book, row):
    sample_order = order()
    sample_order.events[0].payload["execution_quote_evidence"].update(book)
    sample_order.raw_broker_payload["order"].update(row)
    result = report(db, sample_order)
    assert result["coverage"]["filled"] == sum(result["coverage"]["excluded_filled"].values()) == 1
    assert result["coverage"]["matched"] == 0
    assert estimate(result)["adverse_mid_bps"] is None


def test_session_scope_keeps_auction_and_missing_truth_out_of_estimates(db):
    auction = order("auction", at=SUBMIT.replace(hour=6, minute=25))
    pending = order("pending")
    pending.status = "partially_filled"
    paper = order("mock")
    paper.mode = "paper"
    other = order("other")
    other.raw_broker_payload["order"]["excg_id_dvsn_Cd"] = "NXT"
    next_week = order("next", at=SUBMIT + timedelta(days=7))
    previous = order("previous", at=SUBMIT - timedelta(weeks=12))
    result = report(db, auction, pending, next_week, previous, paper, other)
    assert result["coverage"]["orders"] == 2
    assert result["coverage"]["matched"] == 0
    assert estimate(result)["orders"] == 1
    assert result["breakdowns"]["time"]["closing_auction"]["orders"] == 1


def test_cost_decomposition_separates_latency_from_unobserved_decision_price(db):
    wrong = order("contradiction")
    wrong.fills[0].price = Decimal(20000)
    duplicate = order()
    duplicate.idempotency_key = "other-key"
    opening = order("opening", at=SUBMIT.replace(hour=0, minute=0, second=0) - timedelta(minutes=5))
    opening.raw_broker_payload["order"]["ord_dt"] = "20261102"
    result = report(db, wrong, order(), duplicate, order("valid"), opening)
    assert result["coverage"]["matched"] == 1
    assert result["coverage"]["excluded_filled"]["duplicate_order"] == 2
    assert result["breakdowns"]["time"]["opening_auction"]["orders"] == 1
    assert result["breakdowns"]["spread_bps"]["10_to_30"]["matched"] == 1
    assert result["breakdowns"]["order_krw"]["under_1m"]["matched"] == 1
    buy = estimate(result)
    assert buy["decision_to_submit_ms"] == 1000
    assert buy["decision_to_submit_bps"] is None
    assert buy["signed_touch_bps"] == pytest.approx(19.98002)


def test_recent_turnover_requires_same_order_fresh_final_policy(db):
    policy = {
        "validation_stage": "final_pre_submit", "policy_version": "order_relative_liquidity_v1",
        "window_status": "ready", "status": "allowed",
        "order_notional": "20100", "recent_turnover": "1000000", "cumulative_turnover": "5000000",
        "window_start_at": "2026-11-02T09:50:00+09:00", "window_end_at": "2026-11-02T10:00:00+09:00",
        "window_seconds": 600, "max_age_seconds": 90, "evaluated_at": "2026-11-02T10:00:01+09:00",
    }
    saved = order("event-survives-reconciliation")
    saved.limit_price = Decimal(10050)
    saved.events[0].payload["execution_quote_evidence"]["liquidity_policy"] = policy
    orders = [order("missing"), saved]
    for i, override in enumerate((
        {}, {"order_notional": "19900"}, {"validation_stage": "prepared_before_final_rechecks"},
        {"window_seconds": 400}, {"recent_turnover": "7000000"}, {"status": "blocked"},
        {"evaluated_at": "2026-11-02T10:00:03+09:00"},
    )):
        sample_order = order(str(i))
        sample_order.limit_price = Decimal(10050)
        sample_order.request_metadata["liquidity_policy"] = {**policy, **override}
        orders.append(sample_order)
    result = report(db, *orders)
    bands = result["breakdowns"]["order_to_recent_turnover"]
    assert bands["1_to_5pct"]["matched"] == 2
    assert bands["unknown"]["matched"] == 7
    assert result["coverage"]["decision_to_submit_bps"] is None


def test_order_created_outside_window_is_measured_on_broker_submission_day(db):
    sample = order()
    sample.created_at = SUBMIT - timedelta(days=95)
    assert report(db, sample)["coverage"]["matched"] == 1
