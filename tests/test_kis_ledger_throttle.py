from io import BytesIO
from urllib.error import HTTPError, URLError

import pytest
from app.broker import kis
from app.broker import kis_request_rate_limit as limits
from app.broker.base import BrokerAdapterError

pytestmark = pytest.mark.shared_kis_rest_rate_limit
BASE = "https://broker.invalid"
THROTTLE = b'{"error_code":"EGW00215","error_description":"private"}'


@pytest.fixture
def transport(tmp_path, monkeypatch):
    now = [10_000_000_000]

    def sleep(seconds):
        now[0] += round(seconds * 1e9)

    monkeypatch.setattr(limits.time, "monotonic_ns", lambda: now[0])
    monkeypatch.setattr(limits.time, "sleep", sleep)
    monkeypatch.setattr(limits, "_boot_identity", lambda: "test")
    limiter = limits.KISRequestRateLimiter(
        directory=str(tmp_path), environment="real", app_key="test", interval_seconds=0.1,
    )
    client = kis.UrllibJsonHttpClient(shared_rate_limiter=limiter, get_network_retry_attempts=3)
    return client, now, sleep


@pytest.mark.parametrize("path, params", [
    (kis.KIS_BALANCE_PATH, {"CTX_AREA_FK100": "page-two"}),
    (kis.KIS_OPEN_ORDERS_PATH, {"CCLD_DVSN": "02"}),
])
def test_throttled_account_get_reacquires_shared_admission_once(transport, monkeypatch, caplog, path, params):
    client, clock, _ = transport
    sends = []

    def send(request, **kwargs):
        sends.append((clock[0], request.full_url))
        if len(sends) == 1:
            raise HTTPError("test", 500, "server error", {}, BytesIO(THROTTLE))
        response = BytesIO(b'{"rt_cd":"0"}')
        response.status = 200
        response.headers = {}
        return response

    monkeypatch.setattr(kis, "urlopen", send)
    result = client.get_json(url=BASE + path, headers={}, params=params, timeout_seconds=3)
    assert result.status_code == 200
    assert len(sends) == 2 and sends[0][1] == sends[1][1]
    assert sends[1][0] - sends[0][0] >= limits.LEDGER_INTERVAL_NS
    assert "EGW00215" in caplog.text and "private" not in caplog.text
    assert "page-two" not in caplog.text


@pytest.mark.parametrize("path, status, body, headers", [
    (kis.KIS_DAILY_CCLD_PATH, 500, THROTTLE, {}),  # Fill history, not open orders.
    (kis.KIS_CURRENT_PRICE_PATH, 500, THROTTLE, {}),
    (kis.KIS_BALANCE_PATH, 500, THROTTLE, {"Retry-After": "5"}),
    (kis.KIS_BALANCE_PATH, 429, THROTTLE, {}),
    (kis.KIS_BALANCE_PATH, 503, THROTTLE, {}),
    (kis.KIS_BALANCE_PATH, 500, b'{"msg_cd":"EGW02007","code":"EGW00215"}', {}),
    (kis.KIS_BALANCE_PATH, 500, b'{"msg_cd":"EGW00201"}', {}),
    (kis.KIS_BALANCE_PATH, 500, b'{"msg1":"EGW00215"}', {}),
    (kis.KIS_ORDER_CASH_PATH, 500, THROTTLE, {}),
])
def test_ledger_exception_does_not_widen_other_retries(transport, monkeypatch, path, status, body, headers):
    client, _, _ = transport
    sends = []

    def fail(request, **kwargs):
        sends.append(request.get_method())
        raise HTTPError("test", status, "rejected", headers, BytesIO(body))

    monkeypatch.setattr(kis, "urlopen", fail)
    with pytest.raises(BrokerAdapterError):
        if path == kis.KIS_ORDER_CASH_PATH:
            client.post_json(url=BASE + path, headers={}, payload={}, timeout_seconds=3)
        else:
            client.get_json(url=BASE + path, headers={}, params={"CCLD_DVSN": "00"}, timeout_seconds=3)
    assert len(sends) == 1


@pytest.mark.parametrize("network_second", [False, True])
def test_account_retry_cannot_start_another_retry_chain(transport, monkeypatch, network_second):
    client, _, _ = transport
    attempts = []

    def fail(*args, **kwargs):
        attempts.append(True)
        if network_second and len(attempts) == 2:
            raise URLError("connection lost")
        raise HTTPError("test", 500, "rejected", {}, BytesIO(b'{"msg_cd":"EGW00215"}'))

    monkeypatch.setattr(kis, "urlopen", fail)
    with pytest.raises(BrokerAdapterError):
        client.get_json(url=BASE + kis.KIS_BALANCE_PATH, headers={}, params={}, timeout_seconds=3)
    assert len(attempts) == 2


def test_no_new_admission_window_when_first_grant_takes_most_of_budget(transport, monkeypatch):
    client, clock, sleep = transport
    attempts = []
    start = clock[0]

    def first_grant(*, ledger_read, deadline_ns):
        if clock[0] == start:
            sleep(4.8)
            return limits.KISRequestAdmission(0.0, clock[0] + 10_000_000)
        return limits.KISRequestAdmission(1.0)

    def fail(*args, **kwargs):
        attempts.append(True)
        raise HTTPError("test", 500, "rejected", {}, BytesIO(THROTTLE))

    monkeypatch.setattr(limits.KISRequestRateLimiter, "try_acquire_lease", staticmethod(first_grant))
    monkeypatch.setattr(kis, "urlopen", fail)
    with pytest.raises(BrokerAdapterError):
        client.get_json(url=BASE + kis.KIS_BALANCE_PATH, headers={}, params={}, timeout_seconds=3)
    assert len(attempts) == 1
    assert clock[0] - start <= 5_000_000_000


@pytest.mark.parametrize("shared", [True, False])
def test_account_throttle_needs_both_a_shared_gate_and_a_get_retry_budget(monkeypatch, tmp_path, shared):
    limiter = limits.KISRequestRateLimiter(
        directory=str(tmp_path), environment="real", app_key="test", interval_seconds=0.1,
    )
    client = kis.UrllibJsonHttpClient(
        shared_rate_limiter=limiter if shared else None,
        get_network_retry_attempts=0 if shared else 1,
    )
    sends = []

    def fail(*args, **kwargs):
        sends.append(True)
        raise HTTPError("test", 500, "rejected", {}, BytesIO(THROTTLE))

    monkeypatch.setattr(kis, "urlopen", fail)
    with pytest.raises(BrokerAdapterError):
        client.get_json(url=BASE + kis.KIS_BALANCE_PATH, headers={}, params={}, timeout_seconds=3)
    assert len(sends) == 1


@pytest.mark.parametrize("payload", [None, {"code": 215}, {"msg_cd": ["EGW00215"]}])
def test_non_string_payloads_do_not_prove_ledger_throttling(payload):
    assert not kis.kis_ledger_rate_limited(BrokerAdapterError("unknown", response_payload=payload))
