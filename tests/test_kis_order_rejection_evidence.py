from decimal import Decimal

import pytest
from app.broker.base import BrokerAdapterError, BrokerOrderPlacementRequest
from app.broker.error_safety import sanitize_broker_error_payload
from app.broker.kis import KisBrokerAdapter
from app.core.config import Settings
from app.models.runtime import BrokerOrder, BrokerOrderEvent
from sqlalchemy import select
from test_broker_auth import RecordingHttpClient
from test_broker_order_relative_liquidity import _core_watch_command, _place


def _reject(
    body: dict[str, object], *, side: str = "buy", overseas: bool = False
) -> BrokerAdapterError:
    client = RecordingHttpClient({"HASH": "test-hash", **body})
    adapter = KisBrokerAdapter(
        settings=Settings(
            runtime_mode="paper",
            kis_app_key="test-key",
            kis_app_secret="test-secret",
            kis_account_number="12345678",
            kis_us_preflight_buying_power_enabled=False,
        ),
        http_client=client,
    )
    request = BrokerOrderPlacementRequest(
        idempotency_key="test-order",
        side=side,
        quantity=1,
        order_type="limit",
        limit_price=Decimal(71000),
        time_in_force="day",
        symbol="AAPL" if overseas else "005930",
        exchange="NASD" if overseas else "KRX",
        asset_class="us_equity" if overseas else "stock",
    )
    with pytest.raises(BrokerAdapterError) as caught:
        adapter.place_order("test-token", request)
    assert sum("order" in str(call["url"]) for call in client.calls) == 1
    return caught.value


@pytest.mark.parametrize(
    ("message", "code"),
    [
        ("자전 거래 우려로 주문이 거절되었습니다.", "KIS_SELF_TRADE"),
        ("주문가능금액을 초과했습니다.", "KIS_INSUFFICIENT_BALANCE"),
        ("예수금이 부족합니다.", "KIS_INSUFFICIENT_BALANCE"),
        ("주문 가능 수량을 초과했습니다.", "KIS_INVALID_QUANTITY"),
        ("호가 단위가 맞지 않습니다.", "KIS_INVALID_PRICE_TICK"),
        ("매매거래 정지 종목입니다.", "KIS_TRADING_RESTRICTED"),
        ("주문을 처리할 수 없습니다.", "KIS_UNCLASSIFIED"),
        ("호가와 수량을 확인해주세요.", "KIS_UNCLASSIFIED"),
        ("거래정지 해제 후 예수금 확인", "KIS_UNCLASSIFIED"),
        ("자전거래 대상이 아닙니다.", "KIS_UNCLASSIFIED"),
        ("호가단위 오류 또는 주문수량 오류", "KIS_UNCLASSIFIED"),
    ],
)
def test_domestic_buy_rejection_evidence_is_local_and_redaction_safe(message, code):
    error = _reject(
        {
            "rt_cd": "7",
            "msg_cd": "APBK1943",
            "msg1": message + " 12345678 bearer-secret",
            "order_rejection": {"code": "INJECTED"},
            "CANO": "12345678",
            "appkey": "bearer-secret",
        }
    )
    assert error.response_metadata == {"order_rejection": {"code": code}}
    assert (
        sanitize_broker_error_payload(error.response_metadata)
        == error.response_metadata
    )
    persisted = str((error, error.response_metadata, error.response_payload))
    for private in (message, "12345678", "bearer-secret", "INJECTED"):
        assert private not in persisted
    assert error.code == "APBK1943"
    assert error.classification.value == (
        "validation" if "수량" in message else "broker_rejected"
    )
    assert error.normalized_status.value == "rejected"
    assert error.status_code == 422 and not error.retryable


def test_code_or_external_category_alone_cannot_assign_a_rejection_reason():
    error = _reject(
        {
            "rt_cd": "7",
            "msg_cd": "APBK1943",
            "order_rejection": {"code": "KIS_SELF_TRADE"},
        }
    )
    assert error.response_metadata == {"order_rejection": {"code": "KIS_UNCLASSIFIED"}}
    assert "order_rejection" not in error.response_payload


@pytest.mark.parametrize(("side", "overseas"), [("sell", False), ("buy", True)])
def test_other_orders_do_not_get_domestic_buy_diagnostics(side, overseas):
    error = _reject(
        {"rt_cd": "7", "msg_cd": "APBK1943", "msg1": "자전거래"},
        side=side,
        overseas=overseas,
    )
    assert error.response_metadata == {}


def test_missing_status_or_transient_error_does_not_gain_rejection_evidence():
    missing = _reject({"msg_cd": "APBK1943", "msg1": "자전거래"})
    assert missing.response_metadata == {}
    transient = _reject({"rt_cd": "1", "msg_cd": "KIOK0320", "msg1": "거래정지"})
    assert transient.response_metadata == {}
    assert transient.retryable and transient.normalized_status.value == "retry_pending"


def test_confirmed_watch_buy_rejection_persists_safe_order_and_event_evidence(
    tmp_path, monkeypatch
):
    message = "주문가능금액을 초과했습니다. 12345678 bearer-secret"

    def reject(*, app, adapter, http, command, **_):
        _core_watch_command(app=app, adapter=adapter, command=command)
        http.response = {
            "rt_cd": "7",
            "msg_cd": "APBK1943",
            "msg1": message,
            "order_rejection": {"code": "KIS_SELF_TRADE"},
        }
        sender = KisBrokerAdapter(settings=app.state.settings, http_client=http)
        monkeypatch.setattr(adapter, "place_order", sender.place_order)

    app, engine, _, http, result = _place(tmp_path, monkeypatch, before_call=reject)
    try:
        assert len(http.calls) == 1
        assert result.status_code == 422
        assert result.payload["manual_reconciliation_required"] is False
        with app.state.db_session_factory() as db:
            order = db.scalars(select(BrokerOrder)).one()
            assert order.status == "rejected" and order.broker_order_id is None
            assert order.last_error_code == "APBK1943"
            assert order.last_error_retryable is False
            evidence = {"code": "KIS_INSUFFICIENT_BALANCE"}
            assert order.response_metadata == {"order_rejection": evidence}
            event = db.scalars(
                select(BrokerOrderEvent).where(
                    BrokerOrderEvent.broker_order_pk == order.id,
                    BrokerOrderEvent.event_type == "submit_failed",
                )
            ).one()
            assert event.payload["broker_rejection_acknowledged"] is True
            assert event.payload["order_rejection"] == evidence
            persisted = str(
                (order.raw_broker_payload, event.response_payload, event.payload)
            )
            for private in (
                "주문가능금액",
                "12345678",
                "bearer-secret",
                "KIS_SELF_TRADE",
            ):
                assert private not in persisted
    finally:
        engine.dispose()
