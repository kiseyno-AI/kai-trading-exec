from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import cast

from app.api.schemas.execution import PlaceOrderRequest
from app.broker.base import BrokerAdapter
from app.core.config import Settings
from app.services.broker_orders import _domestic_equity_market_date_block


def _adapter(provider: str) -> BrokerAdapter:
    return cast(BrokerAdapter, SimpleNamespace(provider=provider))


def _command(**overrides: object) -> PlaceOrderRequest:
    payload: dict[str, object] = {
        "idempotency_key": "weekend-order-guard",
        "provider": "kis",
        "asset_class": "stock",
        "symbol": "003550",
        "side": "sell",
        "quantity": 2,
        "order_type": "market",
        "exchange": "KRX",
    }
    payload.update(overrides)
    return PlaceOrderRequest.model_validate(payload)


def test_domestic_equity_order_is_blocked_before_broker_submission_on_weekend() -> None:
    result = _domestic_equity_market_date_block(
        settings=Settings(runtime_mode="live", market_timezone="Asia/Seoul"),
        adapter=_adapter("kis"),
        command=_command(),
        now=datetime(2026, 8, 29, 0, 0, tzinfo=UTC),
    )

    assert result == {
        "reason": "domestic_equity_market_closed_weekend",
        "message": "domestic equity order deferred because the market date is a weekend",
        "market_date": "2026-08-29",
        "weekday": "saturday",
        "timezone": "Asia/Seoul",
        "provider": "kis",
        "exchange": "KRX",
    }


def test_domestic_equity_order_is_not_weekend_blocked_on_weekday() -> None:
    assert (
        _domestic_equity_market_date_block(
            settings=Settings(runtime_mode="live", market_timezone="Asia/Seoul"),
            adapter=_adapter("kis"),
            command=_command(),
            now=datetime(2026, 8, 31, 0, 0, tzinfo=UTC),
        )
        is None
    )


def test_weekend_guard_does_not_block_non_domestic_assets() -> None:
    weekend = datetime(2026, 8, 29, 0, 0, tzinfo=UTC)

    assert (
        _domestic_equity_market_date_block(
            settings=Settings(runtime_mode="live", market_timezone="Asia/Seoul"),
            adapter=_adapter("upbit"),
            command=_command(
                provider="upbit",
                asset_class="crypto",
                exchange="UPBIT",
                quantity=None,
                base_quantity=Decimal("0.01"),
            ),
            now=weekend,
        )
        is None
    )
    assert (
        _domestic_equity_market_date_block(
            settings=Settings(runtime_mode="live", market_timezone="Asia/Seoul"),
            adapter=_adapter("kis"),
            command=_command(
                asset_class="us_equity",
                symbol="AAPL",
                exchange="NASD",
                order_type="limit",
                limit_price=Decimal("200"),
            ),
            now=weekend,
        )
        is None
    )


def test_announced_krx_closures_and_delayed_open_also_gate_unrouted_live_orders() -> None:
    def block(stamp: datetime, exchange: str = "KRX"):
        return _domestic_equity_market_date_block(
            settings=Settings(runtime_mode="live", domestic_order_session_routing_enabled=False),
            adapter=_adapter("kis"),
            command=_command(exchange=exchange),
            now=stamp,
        )

    for stamp in (datetime(2026, 12, 31, 2, tzinfo=UTC), datetime(2027, 1, 1, 2, tzinfo=UTC)):
        assert block(stamp)["reason"] == "domestic_equity_market_closed_holiday"
    assert block(datetime(2027, 1, 4, 0, 59, tzinfo=UTC))["reason"] == "domestic_equity_delayed_open"
    assert block(datetime(2027, 1, 4, 1, tzinfo=UTC)) is None
    assert block(datetime(2027, 1, 4, 1, tzinfo=UTC), "NXT")["reason"] == "domestic_equity_delayed_open"
    assert block(datetime(2027, 1, 4, 1, 0, 30, tzinfo=UTC), "NXT") is None


def test_allow_krx_for_routed_sor_before_nxt_opens():
    from app.services.broker_orders import _resolve_route_decision

    settings = Settings(
        runtime_mode="live", domestic_order_session_routing_enabled=True,
        allow_krx_pre_open_offhours_orders=True,
        allow_nxt_main_orders=True, nxt_order_route_preference="sor",
    )
    for clock, expected in (
        ("09:05:00", None), ("09:30:00", "KRX"), ("09:50:00", "KRX"),
        ("10:00:00", "KRX"), ("10:00:29", "KRX"), ("10:00:30", "SOR"),
    ):
        now = datetime.fromisoformat(f"2027-01-04T{clock}+09:00")
        command = _command(
            exchange="SOR", order_type="limit", limit_price=Decimal("100"),
            metadata={"order_purpose": "protective_stop", "nxt_eligible": True, "route_now": "2027-01-04T11:00:00+09:00"},
        )
        block = _domestic_equity_market_date_block(
            settings=settings, adapter=_adapter("kis"), command=command, now=now,
        )
        if expected is None:
            assert block["reason"] == "domestic_equity_delayed_open"
            continue
        assert block is None, clock
        # A stale or future client timestamp cannot select NXT early.
        route = _resolve_route_decision(settings=settings, command=command, plan_item=None, observed_at=now)
        assert route.action == "submit"
        assert route.exchange == expected
