"""Request-bound KIS ETF observations. The response has no exchange timestamp or symbol."""

from datetime import datetime, timedelta

from app.broker.kis import KIS_LIVE_API_BASE_URL, KisBrokerAdapter
from app.core.krx_hours import KST, is_regular
from app.services.execution_account_route import configured_kis_account_reference
from app.services.four_account import four_account_scope

KIS_ETF_INQUIRE_PRICE_PATH = "/uapi/etfetn/v1/quotations/inquire-price"
BENCHMARKS = {
    "069500": ("2001", "KOSPI200"),
    "114260": ("9201", "MKF 국고채지수(총수익)"),
    "122630": ("2001", "KOSPI200"),
}


def validate_etf_identity(symbol: str, output: object) -> None:
    if (not isinstance(symbol, str) or symbol not in BENCHMARKS or not isinstance(output, dict)
            or output.get("bstp_kor_isnm") != "ETF(실물복제/수익증권)"
            or (output.get("etf_trgt_nmix_bstp_code"), output.get("etf_rprs_bstp_kor_isnm")) != BENCHMARKS[symbol]
            or any(output.get(key, symbol) != symbol for key in ("stck_shrn_iscd", "symbol", "pdno"))):
        raise ValueError("unverified_etf_identity")


def read_etf_quote(adapter: KisBrokerAdapter, token: str, symbol: str) -> dict:
    """Keep local request bounds separate from the independently timestamped KRX order book."""
    settings = adapter.settings
    if (not isinstance(symbol, str) or symbol not in BENCHMARKS or not token
            or adapter.provider != "kis" or settings.runtime_broker_provider != "kis"
            or settings.runtime_mode != "live" or settings.kis_base_url != KIS_LIVE_API_BASE_URL
            or not adapter.describe().configured or not configured_kis_account_reference(settings)):
        raise ValueError("unverified_etf_quote_route")
    scope = four_account_scope(settings)
    timeout = min(settings.kis_request_timeout_seconds, 5)
    started = datetime.now(KST)
    if not is_regular(started):
        raise ValueError("outside_etf_session")
    response = adapter.http_client.get_json(
        url=KIS_LIVE_API_BASE_URL + KIS_ETF_INQUIRE_PRICE_PATH,
        headers=adapter.build_headers(token, transaction_id="FHPST02400000"),
        params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": symbol},
        timeout_seconds=timeout,
    )
    received = datetime.now(KST)
    if (received.date() != started.date() or not is_regular(received)
            or not timedelta(0) <= received - started < timedelta(seconds=timeout)
            or response.status_code != 200 or response.payload.get("rt_cd") != "0"):
        raise ValueError("unverified_etf_quote")
    output = response.payload.get("output")
    validate_etf_identity(symbol, output)
    return {
        "symbol": symbol, "provider": adapter.provider, "account_scope": scope, "output": output,
        "started_at": started, "received_at": received,
    }
