from copy import deepcopy
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest

from app.api.schemas.execution import PlaceOrderRequest
from app.broker.base import (
    BrokerAccountHolding,
    BrokerAccountOpenOrder,
    BrokerAccountSnapshot,
)
from app.core.config import Settings
from app.services import broker_orders
from app.services.market_regime_guardrails import MarketRegimeGuardrailResult
from app.services.live_market_context import market_regime_context_from_market_snapshot


CHECKED_AT = datetime(2026, 11, 5, 1, 0, tzinfo=UTC)
SOURCE_MARKET_DATE = date(2026, 11, 4)


def _settings() -> Settings:
    return Settings(
        runtime_mode="live",
        automation_enabled=True,
        market_context_enabled=True,
        market_regime_guard_enabled=True,
        market_context_base_url="http://core.test",
    )


def _command(*, quantity: int = 3) -> PlaceOrderRequest:
    return PlaceOrderRequest(
        idempotency_key="final-market-regime",
        provider="kis",
        asset_class="stock",
        symbol="005930",
        side="buy",
        quantity=quantity,
        order_type="limit",
        limit_price=Decimal("70000"),
        time_in_force="day",
        exchange="KRX",
    )


def _plan_item(*, include_stale_sector: bool = False) -> SimpleNamespace:
    risk_context: dict[str, object] = {"market": "KOSPI"}
    if include_stale_sector:
        risk_context["sector_context"] = {
            "sector_name": "persisted-plan-sector",
            "relative_return_pct": "99",
        }
    return SimpleNamespace(
        risk_context=risk_context,
        quantity_policy={},
        source_market_date=SOURCE_MARKET_DATE,
        intent="intraday_watch_buy",
    )


def _snapshot() -> BrokerAccountSnapshot:
    return BrokerAccountSnapshot(
        observed_at=CHECKED_AT,
        source="kis:account_snapshot",
        holdings=[BrokerAccountHolding(symbol="000660", quantity=2)],
        open_orders=[
            BrokerAccountOpenOrder(
                symbol="005930",
                side="buy",
                quantity=1,
                remaining_quantity=1,
            )
        ],
        holdings_complete=True,
        open_orders_complete=True,
    )


def _live_breadth() -> dict[str, object]:
    breadth = {
        "source": "kai-trading-core:/market/snapshot",
        "market": "KOSPI",
        "market_date": "2026-11-05",
        "observed_at": "2026-11-05T00:59:30+00:00",
        "up_count": 500,
        "down_count": 300,
    }
    return {
        "market_context_status": "ready",
        "market_regime_context": {"markets": {"KOSPI": breadth}},
    }


def _live_sector() -> dict[str, object]:
    sector = {
        "source": "kai-trading-core:/market/live-sector-projection",
        "symbol": "005930",
        "market": "KOSPI",
        "market_date": "2026-11-05",
        "source_market_date": "2026-11-04",
        "observed_at": "2026-11-05T00:59:40+00:00",
        "sector_name": "전기전자",
        "relative_return_pct": "1.2",
    }
    return {
        "sector_context_status": "ready",
        "sector_context": sector,
        "sector_identity": {
            "sector_name": "전기전자",
            "market": "KOSPI",
            "source_market_date": "2026-11-04",
        },
        "market_regime_context": {"sector_context": sector},
    }


@pytest.mark.parametrize("enabled", [False, True])
def test_caution_watch_opt_in_preserves_legacy_next_open_policy(monkeypatch, enabled):
    settings = _settings().model_copy(update={"watch_buy_live_breadth_caution_downsize_allowed": enabled})
    breadth = _live_breadth()
    breadth["market_regime_context"]["markets"]["KOSPI"].update(up_count=200, down_count=650)
    monkeypatch.setattr(broker_orders, "load_cached_live_market_regime_context", lambda **kw: breadth)
    monkeypatch.setattr(broker_orders, "load_cached_live_sector_regime_context", lambda **kw: _live_sector())
    monkeypatch.setattr(broker_orders, "enrich_account_context_with_live_sector_identity",
                        lambda **kw: {**kw["account_context"], "sector_mapping_complete": True})
    item = _plan_item()
    item.intent = "next_open_buy"
    item.quantity_policy = {"type": "core_sized", "target_quantity": 10}
    item.risk_context["monitoring_events"] = [{"market_regime_guardrail": {"original_quantity": 10}}]
    assert broker_orders._evaluate_final_market_regime_boundary(
        settings=settings, command=_command(quantity=1), plan_item=item,
        market_evidence=None, snapshot=_snapshot(), snapshot_error=None, evaluated_at=CHECKED_AT,
    ) is None


@pytest.mark.parametrize("identity", ["top", "nested", "conflicting", "unknown", "quantity_only"])
@pytest.mark.parametrize("fx_case", ["none", "stale", "cached", "severe"])
def test_final_broker_boundary_accepts_bounded_normal_and_rejects_expired_breadth(monkeypatch, identity, fx_case) -> None:
    observed_at = "2026-11-05T00:59:30+00:00"
    buckets = {
        "upper_limit_count": 0, "advancers": 200 if fx_case == "severe" else 650,
        "unchanged": 25, "decliners": 680 if fx_case == "severe" else 230,
        "lower_limit_count": 0,
    }
    payload = {
        "status": "ready", "as_of": observed_at, "missing_fields": [],
        "legs": {"index": {"status": "ready"}},
        "markets": {"kospi": {
            "label": "KOSPI", "provider_observed_at": observed_at,
            "provider_business_date": "2026-11-05", "provider_session_time": "09:59:30",
            "index_leg": {
                "status": "ready", "observation_source": "kis_index_intraday_bar",
                "provider_observed_at": observed_at,
            },
            **buckets, "breadth_raw_buckets": buckets,
            "breadth_completeness": {
                "status": "bounded", "expected_symbol_count": 935,
                "observed_symbol_count": 905, "unobserved_symbol_count": 30,
                "coverage_ratio": 0.967914, "risk_count_basis": "observed_only",
                "limit_bucket_semantics": "included_in_direction_counts",
                "verification_basis": "kis_directional_buckets_with_same_date_completed_master_upper_bound",
                "master_count_relation": "upper_bound",
                "expected_universe": {
                    "provider": "kis_master", "market_date": "2026-11-05",
                    "completed_at": "2026-11-05T08:00:00+09:00", "symbol_count": 935,
                    "relation_to_observed_count": "upper_bound", "membership_sha256": "a" * 64,
                },
            },
        }},
    }
    if fx_case != "none":
        payload.update({
            "status": "stale",
            "stale_reason": "koreaexim_date_fallback_applied",
            "usd_krw": {
                "status": "stale", "fallback_applied": True,
                "effective_date": "20261104", "rate": 1400,
            },
        })
        payload["legs"].update({
            "flow": {"status": "ready"},
            "fx": {"status": "cached" if fx_case == "cached" else "stale"},
        })
    if identity != "unknown":
        payload["markets"]["kosdaq"] = deepcopy(payload["markets"]["kospi"])
        payload["markets"]["kosdaq"]["label"] = "KOSDAQ"
        # Give the peer the opposite posture, keeping both markets valid.
        peer = payload["markets"]["kospi" if identity == "nested" else "kosdaq"]
        peer["advancers"] = peer["breadth_raw_buckets"]["advancers"] = 650 if fx_case == "severe" else 200
        peer["decliners"] = peer["breadth_raw_buckets"]["decliners"] = 230 if fx_case == "severe" else 680
    converted = market_regime_context_from_market_snapshot(payload, fetched_at=CHECKED_AT)
    monkeypatch.setattr(broker_orders, "load_cached_live_market_regime_context", lambda **_kwargs: converted)

    def current_sector(**kwargs):
        sector = _live_sector()
        sector["sector_context"]["observed_at"] = kwargs["now"].isoformat()
        if identity in {"nested", "conflicting"}:
            sector["sector_context"]["market"] = "KOSDAQ"
            sector["sector_identity"]["market"] = "KOSDAQ"
        return sector

    monkeypatch.setattr(broker_orders, "load_cached_live_sector_regime_context", current_sector)
    monkeypatch.setattr(
        broker_orders, "enrich_account_context_with_live_sector_identity",
        lambda **kwargs: {**kwargs["account_context"], "sector_mapping_complete": True},
    )
    item = _plan_item()
    if identity == "quantity_only":
        monkeypatch.setattr(broker_orders, "is_core_managed_live_krx_buy", lambda **_: True)
        item.risk_context = {"market": "KRX"}
        item.quantity_policy = {"market_regime_context": {"market": "KOSPI"}}
    elif identity != "top":
        item.risk_context = {
            "market": "KOSPI" if identity == "conflicting" else "KRX",
            "decider_handoff_context": {"market_regime_context": {
                "market": "unknown" if identity == "unknown" else "KOSDAQ",
            }},
        }
    original_risk = deepcopy(item.risk_context)
    common = {
        "settings": _settings(), "command": _command(), "plan_item": item,
        "market_evidence": None, "snapshot": _snapshot(), "snapshot_error": None,
    }
    result = broker_orders._evaluate_final_market_regime_boundary(
        **common, evaluated_at=CHECKED_AT,
    )
    assert item.risk_context == original_risk
    if identity in {"conflicting", "unknown", "quantity_only"}:
        assert result[0] == "market_regime_final_evidence_unavailable"
        assert result[1] == "final broker boundary cannot prove current breadth for the target KRX market"
        return
    if fx_case == "severe":
        assert result[0] == "market_regime_final_boundary_changed"
        assert result[2]["reason_code"] == "market_breadth_risk_off"
        assert result[2]["posture"] == "risk_off"
        assert result[2]["audit"]["market"] == ("KOSDAQ" if identity == "nested" else "KOSPI")
        assert result[2]["audit"]["breadth"]["market_symbol_count"] == 905
        assert result[2]["audit"]["breadth"]["down_count"] == 680
    else:
        assert result is None
    expired = broker_orders._evaluate_final_market_regime_boundary(
        **common, evaluated_at=CHECKED_AT + timedelta(seconds=361),
    )
    assert expired[0] == "market_regime_final_evidence_unavailable"
    assert expired[1] == "final broker boundary cannot prove current breadth for the target KRX market"


def test_warm_final_market_regime_sector_context_preloads_candidate_and_account(
    monkeypatch,
) -> None:
    breadth_calls: list[dict[str, object]] = []
    candidate_calls: list[dict[str, object]] = []
    account_calls: list[dict[str, object]] = []
    monkeypatch.setattr(
        broker_orders,
        "load_live_market_regime_context",
        lambda **kwargs: breadth_calls.append(kwargs) or _live_breadth(),
    )
    monkeypatch.setattr(
        broker_orders,
        "load_live_sector_regime_context",
        lambda **kwargs: candidate_calls.append(kwargs) or _live_sector(),
    )
    monkeypatch.setattr(
        broker_orders,
        "enrich_account_context_with_live_sector_identity",
        lambda **kwargs: account_calls.append(kwargs) or kwargs["account_context"],
    )

    broker_orders._warm_final_market_regime_sector_context(
        settings=_settings(),
        command=_command(),
        plan_item=_plan_item(),
        snapshot=_snapshot(),
        snapshot_error=None,
        evaluated_at=CHECKED_AT,
    )

    assert len(breadth_calls) == 1
    assert breadth_calls[0]["now"] == CHECKED_AT
    assert breadth_calls[0]["settings"].runtime_mode == "live"
    assert candidate_calls[0]["before_submission"] is True
    assert candidate_calls[0]["symbol"] == "005930"
    assert candidate_calls[0]["source_market_date"] == SOURCE_MARKET_DATE
    assert account_calls[0]["cached_only"] is False
    assert account_calls[0]["account_context"]["holdings_complete"] is True
    assert account_calls[0]["account_context"]["open_orders_complete"] is True


def test_final_market_regime_boundary_uses_current_sector_and_account_mapping(
    monkeypatch,
) -> None:
    captured: dict[str, object] = {}
    monkeypatch.setattr(
        broker_orders,
        "load_cached_live_market_regime_context",
        lambda **_kwargs: _live_breadth(),
    )
    monkeypatch.setattr(
        broker_orders,
        "load_cached_live_sector_regime_context",
        lambda **_kwargs: _live_sector(),
    )
    monkeypatch.setattr(
        broker_orders,
        "enrich_account_context_with_live_sector_identity",
        lambda **kwargs: {
            **kwargs["account_context"],
            "sector_mapping_complete": True,
            "sector_mapping_status": "ready",
        },
    )

    def evaluate(**kwargs):
        captured.update(kwargs)
        return MarketRegimeGuardrailResult(
            action="allow",
            posture="normal",
            reason_code="normal_market_regime",
            multiplier=Decimal("1"),
            cap_notional=None,
            audit={"adjusted_quantity": 3},
        )

    monkeypatch.setattr(broker_orders, "evaluate_market_regime_guardrail", evaluate)

    failure = broker_orders._evaluate_final_market_regime_boundary(
        settings=_settings(),
        command=_command(),
        plan_item=_plan_item(),
        market_evidence=None,
        snapshot=_snapshot(),
        snapshot_error=None,
        evaluated_at=CHECKED_AT,
    )

    assert failure is None
    assert captured["context"]["sector_context"]["sector_name"] == "전기전자"
    assert captured["account_context"]["sector_mapping_complete"] is True


def test_final_market_regime_boundary_rejects_ready_but_stale_sector(
    monkeypatch,
) -> None:
    stale_sector = _live_sector()
    stale_sector["sector_context"] = {
        **stale_sector["sector_context"],
        "observed_at": "2026-11-04T00:59:40+00:00",
        "market_date": "2026-11-04",
    }
    stale_sector["market_regime_context"] = {
        "sector_context": stale_sector["sector_context"]
    }
    monkeypatch.setattr(
        broker_orders,
        "load_cached_live_market_regime_context",
        lambda **_kwargs: _live_breadth(),
    )
    monkeypatch.setattr(
        broker_orders,
        "load_cached_live_sector_regime_context",
        lambda **_kwargs: stale_sector,
    )

    failure = broker_orders._evaluate_final_market_regime_boundary(
        settings=_settings(),
        command=_command(),
        plan_item=_plan_item(),
        market_evidence=None,
        snapshot=_snapshot(),
        snapshot_error=None,
        evaluated_at=CHECKED_AT,
    )

    assert failure is not None
    assert failure[0] == "market_regime_final_evidence_unavailable"


def test_final_market_regime_boundary_retries_when_live_sector_unavailable(
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        broker_orders,
        "load_cached_live_market_regime_context",
        lambda **_kwargs: _live_breadth(),
    )
    monkeypatch.setattr(
        broker_orders,
        "load_cached_live_sector_regime_context",
        lambda **_kwargs: {
            "sector_context_status": "unavailable",
            "sector_context_reason": "projection_missing",
            "market_regime_context": {},
        },
    )
    monkeypatch.setattr(
        broker_orders,
        "enrich_account_context_with_live_sector_identity",
        lambda **kwargs: {
            **kwargs["account_context"],
            "sector_mapping_complete": False,
            "sector_mapping_status": "incomplete",
        },
    )

    failure = broker_orders._evaluate_final_market_regime_boundary(
        settings=_settings(),
        command=_command(),
        plan_item=_plan_item(include_stale_sector=True),
        market_evidence=None,
        snapshot=_snapshot(),
        snapshot_error=None,
        evaluated_at=CHECKED_AT,
    )

    assert failure is not None
    assert failure[0] == "market_regime_final_evidence_unavailable"
    assert failure[2]["sector_context_status"] == "unavailable"


def test_final_market_regime_boundary_retries_when_account_sector_mapping_is_incomplete(
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        broker_orders,
        "load_cached_live_market_regime_context",
        lambda **_kwargs: _live_breadth(),
    )
    monkeypatch.setattr(
        broker_orders,
        "load_cached_live_sector_regime_context",
        lambda **_kwargs: _live_sector(),
    )
    monkeypatch.setattr(
        broker_orders,
        "enrich_account_context_with_live_sector_identity",
        lambda **kwargs: {
            **kwargs["account_context"],
            "sector_mapping_complete": False,
            "sector_mapping_status": "incomplete",
            "sector_mapping_missing_symbols": ["000660"],
        },
    )

    failure = broker_orders._evaluate_final_market_regime_boundary(
        settings=_settings(),
        command=_command(),
        plan_item=_plan_item(),
        market_evidence=None,
        snapshot=_snapshot(),
        snapshot_error=None,
        evaluated_at=CHECKED_AT,
    )

    assert failure is not None
    assert failure[0] == "market_regime_final_evidence_unavailable"
    assert failure[2]["sector_mapping_status"] == "incomplete"
    assert failure[2]["sector_mapping_missing_symbols"] == ["000660"]
