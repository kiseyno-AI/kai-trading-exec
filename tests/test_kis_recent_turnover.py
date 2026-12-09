from copy import deepcopy
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from app.broker.base import BrokerIntradayLiquiditySnapshot
from app.broker.kis import KisBrokerAdapter
from app.core.config import Settings
from test_broker_auth import RecordingHttpClient


END = datetime(2026, 12, 9, 1, 0, tzinfo=UTC)


def _rows(*, end=END, count=11):
    local_end = end.astimezone(ZoneInfo("Asia/Seoul"))
    return [
        {
            "stck_bsop_date": local_end.strftime("%Y%m%d"),
            "stck_cntg_hour": (local_end - timedelta(minutes=i)).strftime("%H%M%S"),
            "stck_prpr": "5700", "cntg_vol": "1", "acml_tr_pbmn": str(101000 - i * 100),
        }
        for i in range(count)
    ]


def _snapshot(rows, *, reference_at=END + timedelta(seconds=7)):
    payload = {
        "rt_cd": "0", "output1": {"acml_vol": "1000000", "stck_hgpr": "6000", "stck_lwpr": "5000",
                                      "acml_tr_pbmn": "999999999", "stck_cntg_hour": "153000"},
        "output2": deepcopy(rows),
    }
    http = RecordingHttpClient({}, get_response=payload)
    adapter = KisBrokerAdapter(settings=Settings(
        runtime_mode="paper", kis_app_key="test-key", kis_app_secret="test-secret",
    ), http_client=http)
    snapshot = adapter.get_intraday_liquidity_snapshot(
        "test-token", symbol="010120", reference_at=reference_at,
    )
    assert len(http.get_calls) == 1
    assert http.calls == []
    assert payload["output2"] == rows
    return snapshot


def test_adapter_exposes_observed_ten_minute_cumulative_turnover_difference():
    snapshot = _snapshot(_rows())
    assert snapshot.recent_turnover == Decimal("1000")
    assert snapshot.recent_window_seconds == 600
    assert snapshot.recent_window_start_at == END - timedelta(minutes=10)
    assert snapshot.observed_at == END
    assert snapshot.turnover == Decimal("101000")
    assert snapshot.volume == Decimal("1000000")
    assert snapshot.day_high == Decimal("6000")
    assert snapshot.day_low == Decimal("5000")
    assert snapshot.freshness_source == "kis_exchange_intraday_minute_time"


@pytest.mark.parametrize("minute,count,turnover,span", [(1, 2, "100", 60), (5, 6, "500", 300)])
def test_adapter_uses_only_the_observed_opening_interval(minute, count, turnover, span):
    end = END.replace(hour=0, minute=minute)
    snapshot = _snapshot(_rows(end=end, count=count), reference_at=end + timedelta(seconds=7))
    assert snapshot.recent_turnover == Decimal(turnover)
    assert snapshot.recent_window_seconds == span
    assert snapshot.recent_window_start_at == END.replace(hour=0, minute=0)


def test_adapter_does_not_accept_a_duplicate_anchor():
    rows = _rows()
    rows.append(deepcopy(rows[-1]))
    snapshot = _snapshot(rows)
    assert snapshot.recent_turnover is None
    assert snapshot.payload["recent_turnover_window"]["status"] == "unavailable"


@pytest.mark.parametrize("invalidity", [
    "missing_anchor", "gap", "duplicate", "decrease", "mixed_day", "missing_total",
    "negative_total", "non_finite_total", "zero_price", "missing_price", "invalid_time", "non_row",
])
def test_adapter_leaves_unproven_recent_window_unknown_without_changing_daily_snapshot(invalidity):
    rows = _rows()
    if invalidity == "missing_anchor":
        rows.pop()
    elif invalidity == "gap":
        rows.pop(5)
    elif invalidity == "duplicate":
        rows.insert(5, deepcopy(rows[5]))
    elif invalidity == "decrease":
        rows[5]["acml_tr_pbmn"] = "101001"
    elif invalidity == "mixed_day":
        rows[5]["stck_bsop_date"] = "20261208"
    elif invalidity == "missing_total":
        rows[5].pop("acml_tr_pbmn")
    elif invalidity == "negative_total":
        rows[5]["acml_tr_pbmn"] = "-1"
    elif invalidity == "non_finite_total":
        rows[5]["acml_tr_pbmn"] = "NaN"
    elif invalidity == "zero_price":
        rows[5]["stck_prpr"] = "0"
    elif invalidity == "missing_price":
        rows[5].pop("stck_prpr")
    elif invalidity == "invalid_time":
        rows[5]["stck_cntg_hour"] = "09xx00"
    else:
        rows[5] = None
    snapshot = _snapshot(rows)
    assert snapshot.recent_turnover is None
    assert snapshot.recent_window_seconds is None
    assert snapshot.recent_window_start_at is None
    assert snapshot.turnover == Decimal("101000")
    assert snapshot.payload["recent_turnover_window"]["status"] == "unavailable"
    assert snapshot.payload["recent_turnover_window"]["reason"]


@pytest.mark.parametrize("minute,count", [(0, 1), (5, 5)])
def test_adapter_never_invents_the_opening_cumulative_anchor(minute, count):
    end = END.replace(hour=0, minute=minute)
    snapshot = _snapshot(_rows(end=end, count=count), reference_at=end + timedelta(seconds=7))
    assert snapshot.recent_turnover is None
    assert snapshot.recent_window_seconds is None


def test_adapter_preserves_a_proven_zero_trading_window_as_zero():
    rows = _rows()
    for row in rows:
        row["acml_tr_pbmn"] = "100000"
        row["cntg_vol"] = "0"
    snapshot = _snapshot(rows)
    assert snapshot.recent_turnover == Decimal("0")
    assert snapshot.recent_window_seconds == 600
    assert snapshot.payload["recent_turnover_window"]["status"] == "ready"


def test_adapter_keeps_unrepresentable_recent_difference_unknown():
    rows = _rows()
    rows[0]["acml_tr_pbmn"] = "1e999999999"
    snapshot = _snapshot(rows)
    assert snapshot.recent_turnover is None
    assert snapshot.turnover == Decimal("1e999999999")


@pytest.mark.parametrize("end,reference", [
    (END, END - timedelta(seconds=1)),
    (END.replace(hour=6, minute=31), END.replace(hour=6, minute=31, second=7)),
    (END.replace(hour=23), END.replace(hour=23, second=7)),
])
def test_adapter_does_not_project_recent_trading_outside_observed_regular_session(end, reference):
    snapshot = _snapshot(_rows(end=end), reference_at=reference)
    assert snapshot.recent_turnover is None


def test_snapshot_optional_fields_preserve_original_positional_arguments():
    snapshot = BrokerIntradayLiquiditySnapshot(
        "010120", "KRX", END, Decimal("1"), Decimal("2"), Decimal("3"), Decimal("2"),
        {"legacy": True}, "kis_exchange_intraday_minute_time",
    )
    assert snapshot.payload == {"legacy": True}
    assert snapshot.freshness_source == "kis_exchange_intraday_minute_time"
    assert snapshot.recent_turnover is None
    assert snapshot.recent_window_seconds is None
    assert snapshot.recent_window_start_at is None


def test_adapter_reproduces_captured_simpac_ten_minute_flow_without_using_summary_totals():
    # Public minute fields from the saved 2026-12-09 SIMPAC response only.
    captured = [
        ("100000", "5690", "31339855"), ("095900", "5680", "31243135"),
        ("095800", "5680", "31243135"), ("095700", "5700", "31186335"),
        ("095600", "5700", "31186335"), ("095500", "5700", "31186335"),
        ("095400", "5700", "31186335"), ("095300", "5650", "30349335"),
        ("095200", "5650", "30258915"), ("095100", "5700", "29366185"),
        ("095000", "5700", "28225465"),
    ]
    rows = [{"stck_bsop_date": "20261209", "stck_cntg_hour": clock,
             "stck_prpr": price, "acml_tr_pbmn": total, "cntg_vol": "0"}
            for clock, price, total in captured]
    snapshot = _snapshot(rows)
    assert snapshot.recent_turnover == Decimal("3114390")
    assert snapshot.recent_window_seconds == 600
    assert snapshot.recent_window_start_at == datetime(2026, 12, 9, 0, 50, tzinfo=UTC)
    assert snapshot.turnover == Decimal("31339855")
    assert snapshot.payload["recent_turnover_window"]["end_at"] == END.isoformat()
