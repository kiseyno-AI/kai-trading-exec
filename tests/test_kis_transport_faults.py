import json
from http.client import IncompleteRead, RemoteDisconnected
from io import BytesIO
from urllib.error import HTTPError

import pytest

from app.broker import kis
from app.broker.base import BrokerAdapterError, BrokerErrorClassification
from app.services.broker_orders import _broker_error_has_rejection_acknowledgement
from test_kis_order_rejection_evidence import _reject


class Response(BytesIO):
    status = 200
    headers = {}


class BrokenBody(BytesIO):
    def read(self, *args):
        raise IncompleteRead(b"private")


@pytest.mark.parametrize(
    "failure",
    [
        RemoteDisconnected("private"),
        ConnectionResetError("private"),
        IncompleteRead(b"private"),
        HTTPError("http://127.0.0.1", 500, "private", {}, BrokenBody()),
    ],
)
@pytest.mark.parametrize("method", ["GET", "POST"])
def test_interrupted_response_is_retryable_only_on_reads(monkeypatch, failure, method):
    attempts = []

    def send(request, **kwargs):
        attempts.append(request.get_method())
        if len(attempts) == 1:
            raise failure
        return Response(b'{"rt_cd":"0"}')

    monkeypatch.setattr(kis, "urlopen", send)
    client = kis.UrllibJsonHttpClient(
        get_network_retry_attempts=1, get_network_retry_backoff_seconds=0
    )
    kwargs = dict(url="http://127.0.0.1/test", headers={}, timeout_seconds=1)
    if method == "POST":
        with pytest.raises(BrokerAdapterError) as caught:
            client.post_json(payload={}, **kwargs)
        assert caught.value.classification == BrokerErrorClassification.NETWORK
        assert not _broker_error_has_rejection_acknowledgement(caught.value)
        assert "private" not in str(caught.value)
        assert attempts == ["POST"]
    else:
        assert client.get_json(params={}, **kwargs).payload == {"rt_cd": "0"}
        assert attempts == ["GET", "GET"]


def test_invalid_utf8_is_an_unconfirmed_broker_response(monkeypatch):
    monkeypatch.setattr(kis, "urlopen", lambda *a, **kw: Response(b"\xff"))
    with pytest.raises(BrokerAdapterError) as caught:
        kis.UrllibJsonHttpClient().post_json(
            url="http://127.0.0.1/test", headers={}, payload={}, timeout_seconds=1
        )
    assert caught.value.status_code == 502
    assert not _broker_error_has_rejection_acknowledgement(caught.value)


@pytest.mark.parametrize("overseas", [False, True])
@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"rt_cd": "bad"},
        {"rt_cd": "0", "output": {}},
        {"rt_cd": "0", "output": {"ODNO": "  "}},
        {"rt_cd": "0", "output": {"ODNO": 123}},
        {"rt_cd": "0", "output": {"ODNO": "0000000000"}},
    ],
)
def test_incomplete_acknowledgement_does_not_prove_submission_or_rejection(payload, overseas):
    error = _reject(payload, overseas=overseas)
    assert error.status_code == 502
    assert not _broker_error_has_rejection_acknowledgement(error)
    assert error.request_metadata["method"] == "POST"


@pytest.mark.parametrize("status", [400, 500])
@pytest.mark.parametrize(
    ("payload", "rejected"),
    [
        *(({"rt_cd": code}, False) for code in ("bad", True, 1, {}, [], None, "0", "000", "-0")),
        ({"rt_cd": "7", "output": {"ODNO": "1234567890"}}, False),
        ({"rt_cd": "1", "output": [{"odno": "1234567890"}]}, False),
        ({"ODNO": "1234567890"}, False),
        ({"rt_cd": "7"}, True),
    ],
)
def test_http_error_requires_unambiguous_kis_rejection(monkeypatch, status, payload, rejected):
    def send(request, **kwargs):
        body = json.dumps({**payload, "msg_cd": "APBK1943"}).encode()
        raise HTTPError(request.full_url, status, "error", {}, BytesIO(body))

    monkeypatch.setattr(kis, "urlopen", send)
    with pytest.raises(BrokerAdapterError) as caught:
        kis.UrllibJsonHttpClient().post_json(
            url="http://127.0.0.1/test", headers={}, payload={}, timeout_seconds=1
        )
    assert _broker_error_has_rejection_acknowledgement(caught.value) is rejected


@pytest.mark.parametrize("stage", [
    "hashkey", "missing_hash", "empty_ack", "order", "bad_http", "conflicting_http", "conflicting_ok", "zero_ack",
])
def test_sell_failure_is_unsubmitted_only_before_the_order_boundary(tmp_path, monkeypatch, stage):
    from decimal import Decimal

    from fastapi.testclient import TestClient

    from app.broker.base import BrokerAccountHolding, BrokerAccountSnapshot
    from app.core.config import Settings
    from test_broker_auth import StubBrokerAdapter, build_test_app, build_token_grant

    settings = Settings(
        runtime_mode="paper", database_url=f"sqlite:///{tmp_path / 'hashkey.db'}",
        kis_mock_base_url="http://127.0.0.1:18765", kis_min_request_interval_seconds=0,
        kis_token_cache_directory=str(tmp_path), kis_app_key="test-key", kis_app_secret="test-secret",
        kis_account_number="12345678", domestic_order_session_routing_enabled=False,
    )
    broker = kis.KisBrokerAdapter(settings=settings)
    sender = StubBrokerAdapter(
        config=broker.describe(), token_grant=build_token_grant(),
        account_snapshot=BrokerAccountSnapshot(
            available_cash=Decimal("10000"), holdings=[
                BrokerAccountHolding(symbol="005930", quantity=4, sellable_quantity=4),
            ],
        ),
    )
    calls = []

    def send(request, **kwargs):
        calls.append(request.selector)
        if stage in {"missing_hash", "empty_ack"}:
            return Response(b'{}')
        if request.selector == kis.KIS_HASHKEY_PATH and stage != "hashkey":
            return Response(b'{"HASH":"test"}')
        if stage == "zero_ack":
            return Response(b'{"rt_cd":"0","output":{"ODNO":"0000000000"}}')
        if stage == "bad_http":
            raise HTTPError(request.full_url, 500, "error", {}, BytesIO(b'{"rt_cd":"bad"}'))
        body = b'{"rt_cd":"1","msg_cd":"APBK1943","output":{"ODNO":"1234567890"}}'
        if stage == "conflicting_http":
            raise HTTPError(request.full_url, 500, "error", {}, BytesIO(body))
        if stage == "conflicting_ok":
            return Response(body)
        raise RemoteDisconnected("private")

    monkeypatch.setattr(kis, "urlopen", send)
    legacy = stage in {"hashkey", "missing_hash"}

    def place(token, request):
        # Historical pre-send failures must remain distinguishable during recovery.
        # New KRX orders take the adapter path directly and never request a hash.
        if legacy:
            broker._issue_hashkey(token, {})
            pytest.fail("the legacy signer was expected to fail")
        return broker.place_order(token, request)

    monkeypatch.setattr(sender, "place_order", place)
    app, engine = build_test_app(settings=settings, broker_adapter=sender)
    client = TestClient(app)
    try:
        assert client.post(
            "/controls/resume", json={"actor": "ops", "source": "test", "reason": "test sell"},
        ).status_code == 200
        command = {
            "idempotency_key": "test-sell", "symbol": "005930", "side": "sell", "quantity": 2,
            "order_type": "limit", "limit_price": "14300", "time_in_force": "day", "exchange": "KRX",
        }
        response = client.post("/orders", json=command)
        assert response.status_code in {502, 503}, response.text
        unknown = not legacy
        if stage == "missing_hash":
            assert response.json()["order"]["status"] == "failed"
        assert response.json()["manual_reconciliation_required"] is unknown
        event = response.json()["order"]["events"][-1]
        assert event["event_type"] == (
            "submit_outcome_unknown" if unknown else "submit_failed_before_broker_call"
        )
        assert event["payload"]["broker_call_started"] is unknown
        assert event["payload"]["broker_rejection_acknowledged"] is False
        client.post("/orders", json=command)
        assert calls.count(kis.KIS_HASHKEY_PATH) == int(legacy)
        assert calls.count(kis.KIS_ORDER_CASH_PATH) == int(unknown)
    finally:
        engine.dispose()
