"""Private synthetic files and fake KIS transport only."""

import json
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from typing import ClassVar
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

import pytest
from app.broker import kis
from app.broker.kis_token_coordinator import build_kis_token_cache_store
from app.core.config import Settings
from app.services.four_preflight import (
    check_etf_account,
    load_etf_settings,
    require_distinct_accounts,
)


@pytest.fixture
def stock(tmp_path):
    return Settings(
        runtime_mode="live", kis_app_key="stock-key", kis_app_secret="stock-secret",
        kis_account_number="12345678", execution_position_account_scope="stock",
        kis_token_cache_directory=str(tmp_path.resolve() / "tokens"),
        automation_enabled=True, autonomous_runtime_enabled=True, kis_min_request_interval_seconds=0,
    )


@pytest.fixture
def etf_env(tmp_path):
    path = tmp_path.resolve() / "etf.env"
    path.write_text(
        "KAI_EXEC_KIS_APP_KEY=etf-key\n"
        "KAI_EXEC_KIS_APP_SECRET=etf-secret\n"
        "KAI_EXEC_KIS_ACCOUNT_NUMBER=87654321\n"
        "KAI_EXEC_KIS_ACCOUNT_PRODUCT_CODE=01\n"
        "KAI_EXEC_EXECUTION_POSITION_ACCOUNT_SCOPE=etf\n"
    )
    path.chmod(0o600)
    return path


def test_private_etf_route_shares_only_transport_policy(stock, etf_env, monkeypatch):
    monkeypatch.setenv("KAI_EXEC_KIS_APP_KEY", "stock-key")
    etf = load_etf_settings(stock, etf_env)
    assert etf.kis_app_key == "etf-key" and etf.kis_account_number == "87654321"
    assert etf.kis_token_cache_directory == stock.kis_token_cache_directory
    assert not etf.automation_enabled and not etf.autonomous_runtime_enabled
    etf_env.write_text(etf_env.read_text().split("\n", 1)[1])
    with pytest.raises(ValueError, match="etf_app_key_missing"):
        load_etf_settings(stock, etf_env)


@pytest.mark.parametrize(("old", "new"), [
    ("87654321", "12345678"), ("87654321", "8765432"), ("87654321", "00000000"),
    ("etf-key", "stock-key"), ("etf-secret", "stock-secret"), ("=etf\n", "=stock\n"),
    ("=01", "=02"), ("=01", "=1"), ("=01", "=01\nKAI_EXEC_KIS_APP_KEY=extra"),
    ("=01", "=01\nKAI_EXEC_KIS_BASE_URL=localhost"), ("etf-key", "$(echo key)"),
])
def test_unverified_or_ambiguous_route_blocked(stock, etf_env, old, new):
    etf_env.write_text(etf_env.read_text().replace(old, new))
    with pytest.raises(ValueError):
        load_etf_settings(stock, etf_env)


@pytest.mark.parametrize("unsafe", ["file", "parent", "link", "ancestor", "hardlink"])
def test_owner_only_files_and_directory_required(stock, etf_env, unsafe):
    if unsafe == "file":
        etf_env.chmod(0o640)
    elif unsafe == "parent":
        etf_env.parent.chmod(0o750)
    elif unsafe == "link":
        old = etf_env.rename(etf_env.with_name("old"))
        etf_env.symlink_to(old)
    elif unsafe == "ancestor":
        link = etf_env.with_name("link")
        link.symlink_to(etf_env.parent, target_is_directory=True)
        etf_env = link / etf_env.name
    else:
        etf_env.with_name("other").hardlink_to(etf_env)
    with pytest.raises(ValueError):
        load_etf_settings(stock, etf_env)


@pytest.mark.parametrize("change", [
    {"runtime_mode": "paper"}, {"runtime_broker_provider": "alpaca"},
    {"kis_app_key": None}, {"kis_account_number": None},
    {"execution_position_account_scope": None},
])
def test_no_etf_probe_without_a_proven_stock_route(stock, etf_env, change):
    with pytest.raises(ValueError):
        load_etf_settings(stock.model_copy(update=change), etf_env)


def _seed(settings, value="etf-token"):
    now = datetime.now(UTC)
    store = build_kis_token_cache_store(settings)
    store.save_token(
        access_token=value, token_type="Bearer", issued_at=now,
        expires_at=now + timedelta(hours=2), refresh_after=now + timedelta(hours=1),
    )
    return store.token_path


def test_offline_never_issues_or_reuses_stock_token(stock, etf_env, monkeypatch):
    monkeypatch.setattr(kis, "urlopen", lambda *a, **kw: pytest.fail("unexpected network request"))
    etf = load_etf_settings(stock, etf_env)
    assert check_etf_account(stock, etf_env, query=True)["status"] == "etf_token_missing"
    assert not Path(etf.kis_token_cache_directory).exists()
    _seed(etf)
    assert check_etf_account(stock, etf_env)["status"] == "offline_checked"
    _seed(stock)
    assert check_etf_account(stock, etf_env, query=True)["status"] == "shared_token"


def test_cli_offline_missing_token_reports_blocker_without_identifiers(stock, etf_env):
    process = subprocess.run(
        [sys.executable, "scripts/check_four_etf_account.py", "--etf-env", str(etf_env)],
        cwd=Path(__file__).resolve().parents[1], text=True, capture_output=True, check=False, timeout=10,
        env={"PATH": os.environ["PATH"], **{
            f"KAI_EXEC_{name.upper()}": str(value)
            for name, value in stock.model_dump(exclude_unset=True).items()
        }},
    )
    assert process.returncode == 1 and process.stderr == ""
    report = json.loads(process.stdout)
    assert report["status"] == "etf_token_missing" and "cache" in report["hint"]
    assert report["leverage_eligibility"] == "UNKNOWN" and report["order_authorized"] is False
    for term in ("12345678", "87654321", "etf-secret", "stock-key", "etf-key"):
        assert term not in process.stdout


@pytest.mark.parametrize("mode", ["mock", "paper", "live"])
def test_distinct_keyed_routes_work_without_aliases(stock, etf_env, mode):
    etf = load_etf_settings(stock, etf_env)
    keyed = {"runtime_mode": mode, "execution_position_account_scope": None,
             "account_drawdown_recovery_scope_secret": "k" * 32}
    first, second = stock.model_copy(update=keyed), etf.model_copy(update=keyed)
    require_distinct_accounts(first, second)
    with pytest.raises(ValueError):
        require_distinct_accounts(first, second.model_copy(update={"runtime_mode": "mock" if mode == "live" else "live"}))
    with pytest.raises(ValueError):
        require_distinct_accounts(first, second.model_copy(update={"kis_account_number": first.kis_account_number}))


class Response(BytesIO):
    status = 200
    headers: ClassVar = {"tr_cont": "D"}


@pytest.fixture
def inquiry(stock, etf_env, monkeypatch):
    token_path = _seed(load_etf_settings(stock, etf_env))
    original = token_path.read_bytes()
    calls, budget = [], []
    payloads = {
        kis.KIS_BALANCE_PATH: {"output1": [], "output2": [{"ord_psbl_cash": "10000000"}]},
        kis.KIS_OPEN_ORDERS_PATH: {"output1": []},
        kis.KIS_ASKING_PRICE_PATH: {"output1": {"bidp1": "35000", "askp1": "35005"}},
        kis.KIS_DOMESTIC_CASH_CAPACITY_PATH: {"output": {
            "ord_psbl_cash": "10000000", "nrcvb_buy_amt": "10000000",
            "nrcvb_buy_qty": "285", "psbl_qty_calc_unpr": "35005",
        }},
    }

    def send(request, **kwargs):
        assert request.get_method() == "GET"
        assert request.get_header("Authorization") == "Bearer etf-token"
        assert request.get_header("Appkey") == "etf-key"
        url = urlsplit(request.full_url)
        params = parse_qs(url.query)
        calls.append((url.path, params))
        if url.path != kis.KIS_ASKING_PRICE_PATH:
            assert params["CANO"] == ["87654321"] and params["ACNT_PRDT_CD"] == ["01"]
        payload = payloads[url.path]
        if isinstance(payload, Exception):
            raise payload
        if url.path == kis.KIS_ASKING_PRICE_PATH:
            payload["output1"].setdefault("aspr_acpt_hour", datetime.now(kis.KIS_TIMEZONE).strftime("%H%M%S"))
        return Response(json.dumps({"rt_cd": "0", **payload}).encode())

    monkeypatch.setattr(kis, "urlopen", send)
    monkeypatch.setattr(kis.KISRequestRateLimiter, "wait", lambda self, **kw: budget.append(kw["ledger_read"]))
    yield payloads, calls, budget
    assert token_path.read_bytes() == original


def test_cached_token_only_queries_conditional_capacity_at_each_ask(stock, etf_env, inquiry):
    _, calls, budget = inquiry
    result = check_etf_account(stock, etf_env, query=True)
    assert result["status"] == "observed"
    assert result["leverage_eligibility"] == "UNKNOWN" and result["order_authorized"] is False
    symbols = ["069500", "114260", "122630"]
    assert result["conditional_capacity"] == dict.fromkeys(symbols, "positive")
    assert [p["FID_INPUT_ISCD"][0] for path, p in calls if path == kis.KIS_ASKING_PRICE_PATH] == symbols
    assert [(p["PDNO"][0], p["ORD_UNPR"][0]) for path, p in calls if path == kis.KIS_DOMESTIC_CASH_CAPACITY_PATH] == [
        (symbol, "35005") for symbol in symbols
    ]
    assert budget == [True, True, False, True, False, True, False, True]
    for term in ("12345678", "87654321", "etf-secret", "etf-token", "etf-key"):
        assert term not in json.dumps(result)


@pytest.mark.parametrize("failure, expected", [
    ({"rt_cd": "1", "msg_cd": "OPSQ2000", "msg1": "INVALID_CHECK_ACNO 87654321"}, "INVALID_CHECK_ACNO"),
    ({"rt_cd": "0", "msg_cd": "OPSQ2000", "output1": [], "output2": [{"ord_psbl_cash": "0"}]}, "INVALID_CHECK_ACNO"),
    ({"rt_cd": "1", "msg_cd": "EGW00123"}, "etf_token_rejected"),
    ({"rt_cd": "1", "msg_cd": "OTHER", "msg1": "etf-secret"}, "broker_error"),
    (401, "etf_token_rejected"),
    (500, "INVALID_CHECK_ACNO"),
])
def test_account_errors_stop_immediately_and_leave_both_tokens_intact(stock, etf_env, inquiry, failure, expected):
    stock_token = _seed(stock, "stock-token")
    original = stock_token.read_bytes()
    payloads, calls, _ = inquiry
    if isinstance(failure, int):
        failure = HTTPError("https://example.invalid", failure, "failure", {}, BytesIO(b'{"msg_cd":"OPSQ2000"}'))
    payloads[kis.KIS_BALANCE_PATH] = failure
    result = check_etf_account(stock, etf_env, query=True)
    assert result["status"] == expected and result["order_authorized"] is False
    assert stock_token.read_bytes() == original
    assert len(calls) == 1 and "87654321" not in json.dumps(result) and "etf-secret" not in json.dumps(result)


@pytest.mark.parametrize("status, expected", [(200, "broker_error"), (401, "etf_token_rejected")])
def test_non_object_transport_payload_fails_closed(stock, etf_env, inquiry, monkeypatch, status, expected):
    response = kis.JsonHttpResponse(status_code=status, headers={}, payload=json.loads('["etf-secret"]'))
    monkeypatch.setattr(kis.UrllibJsonHttpClient, "get_json", lambda self, **kwargs: response)
    report = check_etf_account(stock, etf_env, query=True)
    assert report["status"] == expected and report["order_authorized"] is False
    assert "etf-secret" not in json.dumps(report)


@pytest.mark.parametrize("time", ["", "invalid", -15, 15])
def test_only_fresh_exchange_asks_can_be_probed(stock, etf_env, inquiry, time):
    payloads, calls, _ = inquiry
    if isinstance(time, int):
        time = (datetime.now(kis.KIS_TIMEZONE) + timedelta(seconds=time)).strftime("%H%M%S")
    payloads[kis.KIS_ASKING_PRICE_PATH]["output1"]["aspr_acpt_hour"] = time
    result = check_etf_account(stock, etf_env, query=True)
    assert result["status"] == "incomplete"
    assert all(path != kis.KIS_DOMESTIC_CASH_CAPACITY_PATH for path, _ in calls)


@pytest.mark.parametrize("balance,qty,expected", [
    ({"ord_psbl_cash": "0"}, "0", "cash_shortfall"),
    ({"ord_psbl_cash": "9999999"}, "1", "cash_shortfall"),
    ({"tot_evlu_amt": "20000000"}, "1", "cash_unknown"),
    ({"ord_psbl_cash": "10000000"}, "0", "insufficient_capacity"),
])
def test_funds_and_capacity_remain_distinct(stock, etf_env, inquiry, balance, qty, expected):
    payloads, _, _ = inquiry
    payloads[kis.KIS_BALANCE_PATH]["output2"] = [balance]
    payloads[kis.KIS_DOMESTIC_CASH_CAPACITY_PATH]["output"]["nrcvb_buy_qty"] = qty
    result = check_etf_account(stock, etf_env, query=True)
    assert result["status"] == expected
    assert result["leverage_eligibility"] == "UNKNOWN" and result["order_authorized"] is False


def test_mismatched_quote_cannot_supply_limit_price(stock, etf_env, inquiry):
    payloads, calls, _ = inquiry
    payloads[kis.KIS_ASKING_PRICE_PATH]["output1"]["stck_shrn_iscd"] = "005930"
    assert check_etf_account(stock, etf_env, query=True)["status"] == "incomplete"
    assert all(path != kis.KIS_DOMESTIC_CASH_CAPACITY_PATH for path, _ in calls)


def test_capacity_account_error_stops_remaining_probes(stock, etf_env, inquiry):
    payloads, calls, _ = inquiry
    payloads[kis.KIS_DOMESTIC_CASH_CAPACITY_PATH] = {"rt_cd": "1", "msg_cd": "OPSQ2000"}
    result = check_etf_account(stock, etf_env, query=True)
    assert result["status"] == "INVALID_CHECK_ACNO" and result["broker_code"] == "OPSQ2000"
    assert len(calls) == 4


def test_unusable_token_cache_blocks_without_any_get(stock, etf_env, inquiry):
    _, calls, _ = inquiry
    etf = load_etf_settings(stock, etf_env)
    store = build_kis_token_cache_store(etf)
    store.token_path.chmod(0o644)
    assert check_etf_account(stock, etf_env, query=True)["status"] == "token_cache_unsafe"
    store.token_path.chmod(0o600)
    store.save_failure(error_kind="http", status_code=503, retryable=True, failed_at=datetime.now(UTC),
                       cooldown_until=datetime.now(UTC) + timedelta(minutes=2))
    assert check_etf_account(stock, etf_env, query=True)["status"] == "etf_token_unavailable"
    assert not calls


def test_stock_revocation_tombstone_also_identifies_duplicate_token(stock, etf_env, inquiry):
    _, calls, _ = inquiry
    _seed(stock)
    assert build_kis_token_cache_store(stock).invalidate_if_matches_sync(access_token="etf-token")
    assert check_etf_account(stock, etf_env, query=True)["status"] == "shared_token"
    assert not calls
