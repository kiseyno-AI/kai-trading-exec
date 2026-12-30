"""Synthetic funding policy only. No broker or operating account."""

import json
from datetime import datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest
from app.api.schemas.execution import PlaceOrderRequest
from app.core.config import Settings
from app.services.account_drawdown_recovery import recovery_account_fingerprint
from app.services.broker_orders import _evaluate_final_automated_buy_cash_boundary

CLOCK = datetime.fromisoformat("2027-01-04T10:01:00+09:00")
ENV = "KAI_EXEC_FOUR_FUNDING_MANIFEST"


@pytest.fixture
def settings():
    return Settings(
        runtime_mode="live",
        kis_account_number="12345678",
        account_drawdown_recovery_scope_secret="synthetic-funding-account-key-only-123",
    )


@pytest.fixture
def manifest(settings, tmp_path, monkeypatch):
    path = tmp_path / "allocation.json"
    path.write_text(
        json.dumps(
            {
                "schema_version": "four_funding.v1",
                "mode": "live",
                "account_scope": recovery_account_fingerprint(settings),
                "effective_session": "2027-01-04",
                "legacy_krw": 0,
            }
        )
    )
    path.chmod(0o600)
    monkeypatch.setenv(ENV, str(path))
    return path


def boundary(settings, *, side="buy", exchange="KRX", source="execution-job:a", now=CLOCK):
    command = PlaceOrderRequest(
        idempotency_key="i",
        symbol="005930",
        side=side,
        exchange=exchange,
        quantity=1,
        limit_price=Decimal(10000),
        metadata={"four_origin": {"approved": True}},
    )
    return _evaluate_final_automated_buy_cash_boundary(
        settings=settings,
        db=None,
        adapter=SimpleNamespace(provider="kis"),
        command=command,
        plan_item=None,
        request_source=source,
        execution_scope=None,
        snapshot=None,
        snapshot_error=None,
        exclude_order_id="current",
        observed_at=now,
        access_token="",
    )


@pytest.mark.parametrize(
    "source", ["monitoring:intraday_target_stop_monitor", "short-term-watcher:decision", "execution-job:a"]
)
@pytest.mark.parametrize("exchange", ["KRX", "NXT", "SOR"])
def test_zero_legacy_budget_reaches_every_domestic_auto_buy_even_without_a_watch_item(
    settings, manifest, source, exchange
):
    result = boundary(settings, source=source, exchange=exchange)
    assert not result.allowed and result.gate_name == "legacy_buy_budget_zero"
    assert result.sells_risk_reduction_allowed
    assert "12345678" not in str(result.payload)
    assert boundary(settings, source=source, exchange=exchange, side="sell") is None


def test_unconfigured_boundary_manual_and_non_domestic_unchanged(settings, manifest, monkeypatch):
    assert boundary(settings, exchange="NASD") is None
    assert boundary(settings, source="post:/orders") is None
    monkeypatch.delenv(ENV)
    assert boundary(settings) is None


@pytest.mark.parametrize(
    "corrupt",
    [
        "gone",
        "empty_path",
        "public",
        "symlink",
        "bad",
        "wrong_account",
        "extra",
        "false_zero",
        "duplicate",
        "present_but_missing_key",
    ],
)
def test_configured_unverifiable_policy_only_fences_automatic_entries(settings, manifest, monkeypatch, corrupt):
    policy = json.loads(manifest.read_text())
    if corrupt == "gone":
        manifest.unlink()
    elif corrupt == "empty_path":
        monkeypatch.setenv(ENV, "")
    elif corrupt == "public":
        manifest.chmod(0o644)
    elif corrupt == "symlink":
        target = manifest.rename(manifest.with_name("other"))
        manifest.symlink_to(target)
    elif corrupt == "bad":
        manifest.write_text("{")
    elif corrupt == "wrong_account":
        settings = settings.model_copy(update={"kis_account_number": "87654321"})
    elif corrupt == "extra":
        manifest.write_text(json.dumps({**policy, "deposit_confirmed": True}))
    elif corrupt == "false_zero":
        manifest.write_text(json.dumps({**policy, "legacy_krw": False}))
    elif corrupt == "duplicate":
        manifest.write_text('{"legacy_krw": 42,' + manifest.read_text()[1:])
    else:
        settings = settings.model_copy(update={"account_drawdown_recovery_scope_secret": None})
    assert boundary(settings).gate_name == "four_funding_policy_unavailable"
    assert boundary(settings, side="sell") is None
    assert boundary(settings, source="post:/orders") is None


def test_effective_date_is_kst_and_does_not_expire_the_next_day(settings, manifest):
    assert boundary(settings, now=CLOCK - timedelta(days=1)).gate_name == "four_funding_policy_unavailable"
    assert boundary(settings, now=CLOCK + timedelta(days=65)).gate_name == "legacy_buy_budget_zero"


def test_zero_budget_does_not_prove_existing_cash_or_an_additional_deposit(settings, manifest):
    from app.services.four_funding import read_four_funding

    plan = read_four_funding(settings, now=CLOCK)
    assert plan.legacy_krw == plan.plain_krw == plan.leveraged_krw == 0
    assert plan.stock_capital is None
    assert plan.short_krw == plan.signal_krw == 0


def test_previous_disposable_balance_and_settled_new_deposit_are_independent(settings, manifest):
    from app.services.four_funding import FundingEvidence, read_four_funding

    def read(**scope):
        return FundingEvidence(
            **scope, existing_disposable_krw=3_000_001, existing_digest="a" * 64, verified_at=CLOCK
        )

    plan = read_four_funding(settings, now=CLOCK, read_evidence=read)
    assert plan.stock_capital == 3_000_001
    assert plan.short_krw == plan.signal_krw == 1_500_000
    assert plan.plain_krw == plan.leveraged_krw == plan.legacy_krw == 0

    def full(**scope):
        return read(**scope).model_copy(update={"additional_deposit_krw": 10_000_000, "deposit_digest": "b" * 64})

    plan = read_four_funding(settings, now=CLOCK, read_evidence=full)
    assert plan.plain_krw == plan.leveraged_krw == 5_000_000
    assert plan.short_krw == plan.signal_krw == 1_500_000
    assert plan.legacy_krw == 0
    assert boundary(settings).gate_name == "legacy_buy_budget_zero"


@pytest.mark.parametrize(
    "change",
    [
        {"account_scope": "1" * 24},
        {"mode": "paper"},
        {"verified_at": CLOCK + timedelta(seconds=1)},
        {"verified_at": CLOCK - timedelta(days=1)},
        {"effective_session": (CLOCK - timedelta(days=1)).date()},
        {"existing_disposable_krw": True},
        {"additional_deposit_krw": 10_000_000},
        {"additional_deposit_krw": 10_000_000, "deposit_digest": "a" * 64},
        {"additional_deposit_krw": 9_999_999, "deposit_digest": "b" * 64},
    ],
)
def test_reused_mismatched_or_insufficient_cash_evidence_is_rejected(settings, manifest, change):
    from app.services.four_funding import FundingEvidence, read_four_funding

    def read(**scope):
        return FundingEvidence(
            **scope, verified_at=CLOCK, existing_disposable_krw=50, existing_digest="a" * 64
        ).model_copy(update=change)

    with pytest.raises(ValueError):
        read_four_funding(settings, now=CLOCK, read_evidence=read)


@pytest.mark.parametrize("configured", [False, True])
def test_full_paper_submission_stops_before_adapter_when_configured_policy_is_unavailable(
    configured, tmp_path, monkeypatch
):
    from app.models.runtime import ExecutionPlanItem
    from app.services.broker_orders import place_broker_order
    from test_two_track_broker_boundary import (
        MONITORING_SOURCE,
        _adapter,
        _persist_watch_plan,
        _resume,
        _settings,
        _watch_command,
        _watch_item,
        build_test_app,
    )

    monkeypatch.delenv(ENV, raising=False)
    if configured:
        monkeypatch.setenv(ENV, str(tmp_path / "missing.json"))
    cfg = _settings(tmp_path, "funding-boundary.db")
    adapter = _adapter()
    app, engine = build_test_app(settings=cfg, broker_adapter=adapter)
    try:
        _resume(app)
        item = _watch_item(
            settings=cfg,
            item_id="watch",
            lane="signal-decider",
            source_key="watch-source",
            price=Decimal(100000),
            quantity=1,
        )
        with app.state.db_session_factory() as db:
            _persist_watch_plan(session=db, items=[item], suffix="funding")
            command = _watch_command(db.get(ExecutionPlanItem, "watch"))
            result = place_broker_order(
                settings=cfg,
                adapter=adapter,
                db=db,
                command=command,
                request_source=MONITORING_SOURCE,
            )
            if configured:
                assert result.status_code == 409, result.payload
                assert result.payload["block_reason"] == "four_funding_policy_unavailable"
                assert not adapter.order_calls
            else:
                assert result.status_code == 201, result.payload
                assert len(adapter.order_calls) == 1
    finally:
        engine.dispose()
