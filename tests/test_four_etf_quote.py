"""Synthetic ETF responses only, using the adapter's in-memory HTTP seam."""

from datetime import datetime, timedelta
from unittest.mock import Mock

import pytest
from app.broker.kis import JsonHttpResponse, KisBrokerAdapter
from app.core.config import Settings
from app.services.four_account import four_account_scope
from app.services.four_etf_quote import read_etf_quote, validate_etf_identity

NOW = datetime.fromisoformat("2027-01-04T10:00:01+09:00")


def output(code="2001", name="KOSPI200"):
    return {
        "etf_trgt_nmix_bstp_code": code, "etf_rprs_bstp_kor_isnm": name,
        "bstp_kor_isnm": "ETF(실물복제/수익증권)",
        "nav": "50500.00", "prdy_last_nav": "50000.00", "nav_prdy_ctrt": "1.00",
        "stck_prpr": "50500", "stck_prdy_clpr": "50000", "prdy_ctrt": "1.00",
    }


@pytest.mark.parametrize("symbol, data", [
    ("005930", output()), ("114260", output()), ("069500", output("9201")),
    ("122630", output(name="KOSPI")), ("069500", dict(output(), stck_shrn_iscd="122630")),
    ("069500", dict(output(), bstp_kor_isnm="ETN")),
])
def test_unverified_benchmark_identity_fails_closed(symbol, data):
    with pytest.raises(ValueError):
        validate_etf_identity(symbol, data)


@pytest.fixture
def transport(monkeypatch, tmp_path):
    monkeypatch.delenv("KAI_EXEC_FOUR_ACCOUNT_KEY_PATH", raising=False)
    settings = Settings(
        runtime_mode="live", runtime_broker_provider="kis", kis_account_number="12345678",
        account_drawdown_recovery_scope_secret="synthetic-test-secret-longer-than-32-bytes",
        kis_app_key="synthetic", kis_app_secret="synthetic", kis_token_cache_directory=str(tmp_path),
        kis_request_timeout_seconds=2,
    )
    clock, client = Mock(), Mock()
    clock.now.side_effect = (NOW, NOW + timedelta(milliseconds=50))
    monkeypatch.setattr("app.services.four_etf_quote.datetime", clock)
    return KisBrokerAdapter(settings=settings, http_client=client), client, clock


@pytest.mark.parametrize("symbol, data", [
    ("069500", output()), ("122630", output()), ("114260", output("9201", "MKF 국고채지수(총수익)")),
])
def test_authenticated_query_binds_observation_to_account_and_exact_request(transport, symbol, data):
    adapter, client, _ = transport
    client.get_json.return_value = JsonHttpResponse(200, {}, {"rt_cd": "0", "output": data})
    proof = read_etf_quote(adapter, "synthetic", symbol)
    client.get_json.assert_called_once_with(
        url="https://openapi.koreainvestment.com:9443/uapi/etfetn/v1/quotations/inquire-price",
        headers=adapter.build_headers("synthetic", transaction_id="FHPST02400000"),
        params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": symbol},
        timeout_seconds=2,
    )
    client.post_json.assert_not_called()
    assert proof == {
        "provider": "kis", "account_scope": four_account_scope(adapter.settings), "symbol": symbol,
        "output": data, "started_at": NOW, "received_at": NOW + timedelta(milliseconds=50),
    }


@pytest.mark.parametrize("problem", ["symbol", "paper", "url", "token", "account"])
def test_unknown_symbol_or_unbound_transport_never_issues_a_get(transport, problem):
    adapter, client, _ = transport
    fields = {"paper": {"runtime_mode": "paper"}, "url": {"kis_base_url": "http://invalid.test"},
              "account": {"kis_account_number": None}}
    adapter.settings = adapter.settings.model_copy(update=fields.get(problem, {}))
    with pytest.raises(ValueError):
        read_etf_quote(adapter, "" if problem == "token" else "synthetic", "005930" if problem == "symbol" else "069500")
    client.get_json.assert_not_called()


@pytest.mark.parametrize("problem", ["slow", "reversed", "http", "business", "missing", "malformed"])
def test_stale_or_unsuccessful_get_cannot_produce_evidence(transport, problem):
    adapter, client, clock = transport
    if problem in ("slow", "reversed"):
        clock.now.side_effect = (NOW, NOW + timedelta(seconds=3 if problem == "slow" else -1))
    payload = {"rt_cd": "1" if problem == "business" else "0", "output": output()}
    if problem == "missing":
        del payload["output"]
    elif problem == "malformed":
        payload["output"] = [output()]
    client.get_json.return_value = JsonHttpResponse(503 if problem == "http" else 200, {}, payload)
    with pytest.raises(ValueError):
        read_etf_quote(adapter, "synthetic", "069500")
