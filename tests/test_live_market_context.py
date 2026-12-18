from copy import deepcopy
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from io import BytesIO
import json
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

import pytest

from app.core.config import Settings
from app.services import live_market_context
from app.services.trigger_time_exec_agent import evaluate_live_market_buy_authority_gate
from app.services.live_market_context import (
    enrich_account_context_with_live_sector_identity,
    load_cached_live_market_regime_context,
    load_cached_live_sector_regime_context,
    load_live_market_regime_context,
    load_live_sector_regime_context,
    market_regime_context_from_market_snapshot,
    merge_live_market_regime_context,
    merge_live_sector_regime_context,
)


def _ready_market(
    label: str,
    observed_at: str,
    **overrides: object,
) -> dict[str, object]:
    observed = datetime.fromisoformat(observed_at.replace("Z", "+00:00"))
    observed_local = observed.astimezone(ZoneInfo("Asia/Seoul"))
    row: dict[str, object] = {
        "label": label,
        "provider_business_date": observed_local.date().isoformat(),
        "provider_session_time": observed_local.strftime("%H:%M:%S"),
        "provider_observed_at": observed_at,
        "index_leg": {
            "status": "ready",
            "observation_source": "kis_index_intraday_bar",
            "provider_observed_at": observed_at,
        },
        "advancers": 500,
        "unchanged": 10,
        "decliners": 400,
        "upper_limit_count": 0,
        "lower_limit_count": 0,
    }
    row.update(overrides)
    raw_buckets = {
        "upper_limit_count": row["upper_limit_count"],
        "advancers": row["advancers"],
        "unchanged": row["unchanged"],
        "decliners": row["decliners"],
        "lower_limit_count": row["lower_limit_count"],
    }
    limit_buckets_are_disjoint = bool(
        raw_buckets["upper_limit_count"] or raw_buckets["lower_limit_count"]
    )
    observed_symbol_count = (
        sum(int(value) for value in raw_buckets.values())
        if limit_buckets_are_disjoint
        else int(raw_buckets["advancers"])
        + int(raw_buckets["unchanged"])
        + int(raw_buckets["decliners"])
    )
    row.setdefault("breadth_raw_buckets", raw_buckets)
    row.setdefault(
        "breadth_completeness",
        {
            "status": "verified",
            "reason": None,
            "expected_symbol_count": observed_symbol_count,
            "observed_symbol_count": observed_symbol_count,
            "limit_bucket_semantics": (
                "disjoint_from_direction_counts"
                if limit_buckets_are_disjoint
                else "included_in_direction_counts"
            ),
            "expected_universe": {
                "provider": "kis_master",
                "market_date": observed_local.date().isoformat(),
                "completed_at": observed_at,
                "symbol_count": observed_symbol_count,
                "membership_sha256": "0" * 64,
            },
        },
    )
    return row


def test_market_snapshot_converts_to_guardrail_breadth_context() -> None:
    context = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-20T13:38:49+09:00",
            "markets": {
                "kospi": _ready_market(
                    "KOSPI",
                    "2026-07-20T13:38:49+09:00",
                    change_percent=-3.46,
                    advancers=114,
                    unchanged=12,
                    decliners=787,
                    foreign_net_value=158312000000,
                    institution_net_value=-207487000000,
                ),
                "kosdaq": _ready_market(
                    "KOSDAQ",
                    "2026-07-20T13:38:49+09:00",
                    change_percent=-4.63,
                    advancers=190,
                    unchanged=36,
                    decliners=1513,
                ),
            },
        },
        fetched_at=datetime(2026, 7, 20, 4, 40, tzinfo=UTC),
    )

    breadth = context["market_regime_context"]["markets"]["KOSPI"]
    assert breadth["market"] == "KOSPI"
    assert breadth["up_count"] == 114
    assert breadth["down_count"] == 787
    assert breadth["up_ratio"] == "0.124863"
    assert breadth["advance_decline_ratio"] == "0.144854"
    assert breadth["index_change_percent"] == -3.46
    assert breadth["market_symbol_count"] == 913
    assert breadth["limit_bucket_semantics"] == "included_in_direction_counts"
    assert breadth["observed_at"] == "2026-07-20T13:38:49+09:00"
    assert breadth["market_date"] == "2026-07-20"


def _upper_bound_market(
    *,
    expected_count: int = 935,
    advancers: int = 650,
    unchanged: int = 25,
    decliners: int = 230,
    status: str = "verified",
) -> dict[str, object]:
    row = _ready_market(
        "KOSPI", "2026-07-20T13:38:49+09:00",
        advancers=advancers, unchanged=unchanged, decliners=decliners,
    )
    observed_count = advancers + unchanged + decliners
    completeness = row["breadth_completeness"]
    completeness.update({
        "status": status,
        "expected_symbol_count": expected_count,
        "coverage_ratio": round(observed_count / expected_count, 6),
        "verification_basis": "kis_directional_buckets_with_same_date_completed_master_upper_bound",
        "master_count_relation": "upper_bound",
    })
    completeness["expected_universe"].update({
        "symbol_count": expected_count,
        "completed_at": "2026-07-20T08:00:00+09:00",
        "relation_to_observed_count": "upper_bound",
    })
    if status == "bounded":
        completeness.update({
            "unobserved_symbol_count": expected_count - observed_count,
            "risk_count_basis": "observed_only",
        })
    return row


def _snapshot_with_market(row: dict[str, object]) -> dict[str, object]:
    return {
        "status": "ready",
        "missing_fields": [],
        "legs": {"index": {"status": "ready"}},
        "as_of": row["provider_observed_at"],
        "markets": {"kospi": row},
    }


def test_snapshot_uses_master_upper_bound_without_requiring_exact_membership() -> None:
    context = market_regime_context_from_market_snapshot(
        _snapshot_with_market(_upper_bound_market()),
        fetched_at=datetime(2026, 7, 20, 4, 40, tzinfo=UTC),
    )

    breadth = context["market_regime_context"]["markets"]["KOSPI"]
    assert breadth["market_symbol_count"] == 905
    assert breadth["expected_symbol_count"] == 935
    assert breadth["up_count"] == 650
    assert breadth["down_count"] == 230
    assert breadth["flat_count"] == 25
    assert breadth["raw_buckets"]["decliners"] == 230
    assert breadth["observed_symbol_count"] == 905
    assert breadth["unobserved_symbol_count"] == 30
    assert breadth["risk_count_basis"] == "observed_only"
    assert Decimal(breadth["up_ratio"]) == Decimal(650) / 905
    assert Decimal(breadth["advance_decline_ratio"]) == Decimal(650) / 230


def test_upper_bound_master_may_complete_between_provider_observation_and_fetch() -> None:
    row = _upper_bound_market(status="bounded")
    row["breadth_completeness"]["expected_universe"]["completed_at"] = "2026-07-20T13:39:00+09:00"
    context = market_regime_context_from_market_snapshot(
        _snapshot_with_market(row), fetched_at=datetime(2026, 7, 20, 4, 40, tzinfo=UTC),
    )
    assert context["market_regime_context"]["markets"]["KOSPI"]["down_count"] == 230


@pytest.mark.parametrize("disjoint", [False, True])
@pytest.mark.parametrize("completed_at", [
    "2026-07-19T08:00:00+09:00",
    "2026-07-20T13:40:01+09:00",
])
def test_legacy_exact_proofs_keep_existing_completion_timestamp_handling(
    disjoint: bool, completed_at: str,
) -> None:
    row = _ready_market(
        "KOSPI", "2026-07-20T13:38:49+09:00",
        upper_limit_count=2 if disjoint else 0,
        lower_limit_count=3 if disjoint else 0,
    )
    row["breadth_completeness"]["expected_universe"]["completed_at"] = completed_at
    context = market_regime_context_from_market_snapshot(
        _snapshot_with_market(row), fetched_at=datetime(2026, 7, 20, 4, 40, tzinfo=UTC),
    )
    breadth = context["market_regime_context"]["markets"]["KOSPI"]
    assert breadth["up_count"] == (502 if disjoint else 500)
    assert breadth["down_count"] == (403 if disjoint else 400)
    assert breadth["market_symbol_count"] == (915 if disjoint else 910)


@pytest.mark.parametrize("status", ["verified", "bounded"])
@pytest.mark.parametrize("completed_at", [
    "2026-07-19T08:00:00+09:00",
    "2026-07-20T13:40:01+09:00",
])
def test_upper_bound_completion_timestamp_is_verified_for_both_statuses(
    status: str, completed_at: str,
) -> None:
    row = _upper_bound_market(status=status)
    row["breadth_completeness"]["expected_universe"]["completed_at"] = completed_at
    context = market_regime_context_from_market_snapshot(
        _snapshot_with_market(row), fetched_at=datetime(2026, 7, 20, 4, 40, tzinfo=UTC),
    )
    assert context["market_regime_context"]["markets"] == {}


@pytest.mark.parametrize(
    ("advancers", "unchanged", "decliners", "expected_count", "expected_gate"),
    [
        (1000, 46, 700, 1838, "allowed"),
        (700, 46, 1000, 1838, "allowed"),  # A/D = 0.70, excluding 92 unknowns
        (500, 46, 1200, 1838, "blocked"),
        (350000, 250001, 400000, 1050000, "blocked"),
    ],
)
def test_bounded_breadth_reaches_actual_trigger_gate_without_weakening_risk_thresholds(
    advancers: int,
    unchanged: int,
    decliners: int,
    expected_count: int,
    expected_gate: str,
) -> None:
    evaluated_at = datetime(2026, 7, 20, 4, 40, tzinfo=UTC)
    context = market_regime_context_from_market_snapshot(
        _snapshot_with_market(_upper_bound_market(
            expected_count=expected_count, advancers=advancers,
            unchanged=unchanged, decliners=decliners, status="bounded",
        )),
        fetched_at=evaluated_at,
    )
    live_payload = merge_live_market_regime_context({"market": "KOSPI"}, context)
    item = SimpleNamespace(
        provider="kis", side="buy", asset_class="stock", symbol="005930",
        venue="KRX", risk_context={"market": "KOSPI"}, quantity_policy={},
    )
    gate, reason = evaluate_live_market_buy_authority_gate(
        settings=Settings(runtime_mode="live"), item=item,
        live_payload=live_payload, session_type="regular", evaluated_at=evaluated_at,
    )

    assert gate["status"] == expected_gate
    assert live_payload["market_breadth"]["risk_count_basis"] == "observed_only"
    if expected_gate == "blocked":
        assert gate["reason_code"] == "market_breadth_risk_off"
        assert reason == "fresh live market breadth is risk_off for trigger-time buy"
    else:
        assert reason is None
        breadth = live_payload["market_breadth"]
        assert breadth["observed_symbol_count"] == 1746
        assert breadth["unobserved_symbol_count"] == 92
        assert breadth["down_count"] == breadth["raw_buckets"]["decliners"] == decliners

    assert live_market_context.live_market_breadth_is_current(
        live_payload["market_breadth"], checked_at=evaluated_at,
    )
    stale_gate, stale_reason = evaluate_live_market_buy_authority_gate(
        settings=Settings(runtime_mode="live"), item=item,
        live_payload=live_payload, session_type="regular",
        evaluated_at=evaluated_at + timedelta(seconds=361),
    )
    assert stale_gate["reason_code"] == "live_market_breadth_unavailable"
    assert stale_reason == "fresh live market breadth is unavailable for trigger-time buy"
    assert not live_market_context.live_market_breadth_is_current(
        live_payload["market_breadth"], checked_at=evaluated_at + timedelta(seconds=361),
    )


def test_nested_only_accepted_market_selects_fresh_bounded_breadth_for_trigger_gate() -> None:
    evaluated_at = datetime(2026, 7, 20, 4, 40, tzinfo=UTC)
    kosdaq = _upper_bound_market(expected_count=1838, advancers=1000, unchanged=46,
                                 decliners=700, status="bounded")
    kosdaq["label"] = "KOSDAQ"
    snapshot = _snapshot_with_market(_upper_bound_market(status="bounded"))
    snapshot["markets"]["kosdaq"] = kosdaq
    live = market_regime_context_from_market_snapshot(snapshot, fetched_at=evaluated_at)
    base = {
        "market": "KRX", "market_breadth": {"up_ratio": "0.99"},
        "market_regime_context": {"posture": "opportunistic"},
        "decider_handoff_context": {"market_regime_context": {"market": "KOSDAQ"}},
    }
    original_base, original_live = deepcopy(base), deepcopy(live)
    merged = merge_live_market_regime_context(base, live)
    breadth = merged["market_breadth"]
    assert breadth["market"] == "KOSDAQ"
    assert breadth["risk_count_basis"] == "observed_only"
    assert breadth["observed_symbol_count"] == 1746
    assert breadth["down_count"] == 700
    assert live_market_context.market_regime_target_market(base) == "KOSDAQ"
    item = SimpleNamespace(provider="kis", side="buy", asset_class="stock", symbol="140430",
                           venue="KRX", risk_context=base, quantity_policy={})
    gate, reason = evaluate_live_market_buy_authority_gate(
        settings=Settings(runtime_mode="live"), item=item, live_payload=merged,
        session_type="regular", evaluated_at=evaluated_at,
    )
    assert gate["status"] == "allowed"
    assert reason is None
    assert base == original_base
    assert live == original_live


@pytest.mark.parametrize("live_markets", [("KOSPI",), ("KOSDAQ",), ("KOSPI", "KOSDAQ")])
@pytest.mark.parametrize("conflict_source", ["top", "accepted_breadth"])
def test_nested_market_conflict_stays_closed_even_with_one_live_market(live_markets, conflict_source) -> None:
    base = {"market": "KOSPI", "decider_handoff_context": {
        "market_regime_context": {"market": "KOSDAQ"},
    }}
    if conflict_source == "accepted_breadth":
        base["market"] = "KRX"
        base["decider_handoff_context"]["market_regime_context"]["market_breadth"] = {"market": "KOSPI"}
    live = {"market_context_status": "ready", "market_regime_context": {"markets": {
        market: {"market": market, "up_ratio": "0.80"} for market in live_markets
    }}}
    original_base, original_live = deepcopy(base), deepcopy(live)
    merged = merge_live_market_regime_context(base, live)
    assert "market_breadth" not in merged
    assert "market_breadth" not in merged["market_regime_context"]
    assert live_market_context.market_regime_target_market(base) is None
    assert base == original_base
    assert live == original_live


@pytest.mark.parametrize("identity", [None, "KRX", "unknown", [], {}])
@pytest.mark.parametrize("markets", [("KOSPI",), ("KOSDAQ",), ("KOSPI", "KOSDAQ")])
def test_unknown_nested_market_cannot_choose_live_market(identity, markets) -> None:
    base = {"market": "KRX", "decider_handoff_context": {
        "market_regime_context": {"market": identity},
    }}
    live = {"market_context_status": "ready", "market_regime_context": {"markets": {
        market: {"market": market, "up_ratio": "0.80"} for market in markets
    }}}
    merged = merge_live_market_regime_context(base, live)
    assert "market_breadth" not in merged
    assert live_market_context.market_regime_target_market(base) is None


@pytest.mark.parametrize("target", ["KOSDAQ", "KRX"])
def test_core_trigger_rejects_unproven_market_even_with_single_fresh_peer(monkeypatch, target) -> None:
    from app.services import core_buy_authority

    evaluated_at = datetime(2026, 7, 20, 4, 40, tzinfo=UTC)
    live = market_regime_context_from_market_snapshot(
        _snapshot_with_market(_ready_market("KOSPI", evaluated_at.isoformat())), fetched_at=evaluated_at,
    )
    payload = merge_live_market_regime_context({"market": "KOSPI"}, live)
    item = SimpleNamespace(provider="kis", side="buy", asset_class="stock", symbol="140430",
                           venue="KRX", risk_context={"market": target}, quantity_policy={})
    monkeypatch.setattr(core_buy_authority, "is_core_managed_live_krx_buy", lambda **_: True)
    gate, _ = evaluate_live_market_buy_authority_gate(
        settings=Settings(runtime_mode="live"), item=item, live_payload=payload,
        session_type="regular", evaluated_at=evaluated_at,
    )
    assert gate["reason_code"] == "live_market_breadth_unavailable"


def test_missing_live_target_never_reuses_decider_breadth_for_sizing() -> None:
    from app.services.market_regime_guardrails import evaluate_market_regime_guardrail

    now = datetime(2026, 7, 20, 4, 40, tzinfo=UTC)
    merged = merge_live_market_regime_context(
        {"market": "KRX", "decider_handoff_context": {"market_regime_context": {
            "market": "KOSDAQ", "market_breadth": {"market": "KOSDAQ", "up_ratio": "0.91"},
        }}},
        {"market_context_status": "partial", "market_regime_context": {
            "markets": {"KOSPI": {"market": "KOSPI", "up_ratio": "0.80"}},
        }},
    )
    decision = evaluate_market_regime_guardrail(
        settings=Settings(runtime_mode="live", automation_enabled=True), context=merged,
        market_date=now.date(), now=now, krx_core_watch=True,
    )
    assert "market_breadth_missing" in decision.audit["warnings"]


def test_nested_target_does_not_borrow_the_other_live_market() -> None:
    merged = merge_live_market_regime_context(
        {"market": "KRX", "decider_handoff_context": {"market_regime_context": {"market": "KOSDAQ"}}},
        {"market_context_status": "ready", "market_regime_context": {
            "markets": {"KOSPI": {"market": "KOSPI", "up_ratio": "0.80"}},
        }},
    )
    assert "market_breadth" not in merged


@pytest.mark.parametrize(
    "invalidity",
    [
        "bounded_without_gap", "verified_with_gap", "verified_missing_unobserved",
        "master_future", "master_previous_date", "master_wrong_date", "master_bad_digest",
        "master_wrong_relation", "wrong_basis", "missing_relation", "wrong_coverage",
        "wrong_semantics", "raw_scalar_mismatch", "limit_subset", "observed_sum",
        "above_master", "negative_count", "float_count", "bool_count",
        "forged_unobserved", "wrong_risk_basis", "malformed_risk_basis", "legacy_risk_basis",
        "missing_unobserved", "missing_risk_basis",
    ],
)
def test_upper_bound_breadth_requires_independent_consistent_evidence(invalidity: str) -> None:
    row = _upper_bound_market(
        status="bounded", expected_count=905 if invalidity in {"bounded_without_gap", "verified_missing_unobserved"} else 935,
    )
    proof = row["breadth_completeness"]
    universe = proof["expected_universe"]
    if invalidity == "bounded_without_gap":
        assert proof["unobserved_symbol_count"] == 0
    elif invalidity in {"verified_with_gap", "verified_missing_unobserved"}:
        proof["status"] = "verified"
        if invalidity == "verified_missing_unobserved":
            proof.pop("unobserved_symbol_count")
    elif invalidity == "master_future":
        universe["completed_at"] = "2026-07-20T13:40:01+09:00"
    elif invalidity == "master_previous_date":
        universe["completed_at"] = "2026-07-19T08:00:00+09:00"
    elif invalidity == "master_wrong_date":
        universe["market_date"] = "2026-07-19"
    elif invalidity == "master_bad_digest":
        universe["membership_sha256"] = "z" * 64
    elif invalidity == "master_wrong_relation":
        universe["relation_to_observed_count"] = "exact"
    elif invalidity == "wrong_basis":
        proof["verification_basis"] = "unverified_counts"
    elif invalidity == "missing_relation":
        proof.pop("master_count_relation")
    elif invalidity == "wrong_coverage":
        proof["coverage_ratio"] = 1.0
    elif invalidity == "wrong_semantics":
        proof["limit_bucket_semantics"] = "disjoint_from_direction_counts"
    elif invalidity == "raw_scalar_mismatch":
        row["breadth_raw_buckets"]["advancers"] = 649
    elif invalidity == "limit_subset":
        row["upper_limit_count"] = row["breadth_raw_buckets"]["upper_limit_count"] = 651
    elif invalidity == "observed_sum":
        proof["observed_symbol_count"] = 904
    elif invalidity == "above_master":
        proof["expected_symbol_count"] = universe["symbol_count"] = 900
    elif invalidity == "negative_count":
        row["decliners"] = row["breadth_raw_buckets"]["decliners"] = -1
    elif invalidity == "float_count":
        row["advancers"] = row["breadth_raw_buckets"]["advancers"] = 650.0
    elif invalidity == "bool_count":
        row["upper_limit_count"] = row["breadth_raw_buckets"]["upper_limit_count"] = False
    elif invalidity == "forged_unobserved":
        proof["unobserved_symbol_count"] = 0
    elif invalidity == "missing_unobserved":
        proof.pop("unobserved_symbol_count")
    elif invalidity == "missing_risk_basis":
        proof.pop("risk_count_basis")
    elif invalidity == "legacy_risk_basis":
        proof["risk_count_basis"] = "unobserved_as_decliners"
    elif invalidity == "malformed_risk_basis":
        proof["risk_count_basis"] = []
    else:
        proof["risk_count_basis"] = "unobserved_as_advancers"

    context = market_regime_context_from_market_snapshot(
        _snapshot_with_market(row), fetched_at=datetime(2026, 7, 20, 4, 40, tzinfo=UTC),
    )
    assert context["market_regime_context"]["markets"] == {}


def test_stale_core_snapshot_cannot_be_relabelled_fresh_by_transport_time() -> None:
    context = market_regime_context_from_market_snapshot(
        {
            "status": "stale",
            "as_of": "2026-07-20T09:00:00+09:00",
            "stale_reason": "provider snapshot exceeded max age",
            "markets": {
                "kospi": {
                    "label": "KOSPI",
                    "advancers": 800,
                    "unchanged": 10,
                    "decliners": 90,
                }
            },
        },
        fetched_at=datetime(2026, 7, 20, 5, 0, tzinfo=UTC),
    )

    assert context["market_context_status"] == "stale"
    assert context["market_context_fetched_at"] == "2026-07-20T05:00:00+00:00"
    assert "market_breadth" not in context
    assert context["market_regime_context"]["markets"] == {}


def test_market_snapshot_rejects_top_as_of_that_conflicts_with_provider_max() -> None:
    context = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-21T00:01:00+09:00",
            "markets": {
                "kosdaq": _ready_market(
                    "KOSDAQ",
                    "2026-07-20T14:59:00+09:00",
                    advancers=400,
                    unchanged=10,
                    decliners=500,
                )
            },
        },
        fetched_at=datetime(2026, 7, 20, 6, 0, tzinfo=UTC),
    )

    assert context["market_regime_context"]["markets"] == {}


@pytest.mark.parametrize(
    ("legs", "missing_fields"),
    [
        (None, []),
        ({"index": {"status": "unverified"}}, []),
        ({"index": {"status": "ready"}}, None),
        ({"index": {"status": "ready"}}, ["markets.investor_flow"]),
    ],
)
def test_ready_snapshot_requires_complete_top_index_contract(
    legs: object,
    missing_fields: object,
) -> None:
    context = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "as_of": "2026-07-20T14:59:00+09:00",
            "legs": legs,
            "missing_fields": missing_fields,
            "markets": {
                "kosdaq": _ready_market("KOSDAQ", "2026-07-20T14:59:00+09:00")
            },
        },
        fetched_at=datetime(2026, 7, 20, 6, 0, tzinfo=UTC),
    )

    assert context["market_regime_context"]["markets"] == {}


def test_market_snapshot_derives_market_date_in_krx_timezone() -> None:
    context = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-20T00:01:00+00:00",
            "markets": {
                "kospi": _ready_market(
                    "KOSPI",
                    "2026-07-20T00:01:00+00:00",
                    advancers=400,
                    unchanged=10,
                    decliners=500,
                )
            },
        },
        fetched_at=datetime(2026, 7, 20, 0, 2, tzinfo=UTC),
    )

    breadth = context["market_regime_context"]["markets"]["KOSPI"]
    assert breadth["observed_at"] == "2026-07-20T00:01:00+00:00"
    assert breadth["market_date"] == "2026-07-20"


def test_partial_snapshot_keeps_fresh_index_breadth_when_only_optional_legs_fail() -> None:
    context = market_regime_context_from_market_snapshot(
        {
            "status": "partial",
            "as_of": "2026-07-20T13:38:49+09:00",
            "stale_reason": "koreaexim_upstream_error",
            "missing_fields": ["markets.investor_flow", "usd_krw.rate"],
            "legs": {
                "index": {"status": "ready"},
                "flow": {"status": "unavailable"},
                "fx": {"status": "missing"},
            },
            "markets": {
                "kospi": _ready_market(
                    "KOSPI",
                    "2026-07-20T13:38:49+09:00",
                )
            },
        },
        fetched_at=datetime(2026, 7, 20, 4, 40, tzinfo=UTC),
    )

    assert context["market_regime_context"]["markets"]["KOSPI"]["up_count"] == 500
    assert context["market_context_component_stale_reason"] == "koreaexim_upstream_error"


def _fx_fallback_snapshot() -> dict[str, object]:
    observed_at = "2026-12-11T09:10:00+09:00"
    payload = {
        "status": "stale",
        "stale_reason": "koreaexim_date_fallback_applied",
        "as_of": observed_at,
        "missing_fields": [],
        "legs": {"index": {"status": "ready"}, "fx": {"status": "stale"}},
        "usd_krw": {"pair": "USD/KRW", "rate": 1450, "source": "live", "captured_at": observed_at,
                    "status": "stale", "fallback_applied": True, "effective_date": "2026-12-10"},
        "freshness": {"refresh_interval_seconds": 300, "last_refresh_status": "degraded",
                      "last_refresh_error": "koreaexim_date_fallback_applied"},
        "markets": {
            key: _ready_market(label, observed_at, advancers=650, unchanged=10, decliners=340,
                               index_code=code, value=2500, change=25, change_percent=1.0101,
                               open=2485, trading_value=3000000, trading_value_unit="million_krw")
            for key, label, code in (("kospi", "KOSPI", "0001"), ("kosdaq", "KOSDAQ", "1001"))
        },
    }
    for market in payload["markets"].values():
        market["breadth_completeness"].update({
            "coverage_ratio": 1.0, "unobserved_symbol_count": 0,
            "risk_count_basis": "observed_only",
            "verification_basis": "kis_directional_buckets_with_same_date_completed_master_upper_bound",
            "master_count_relation": "upper_bound",
        })
        market["breadth_completeness"]["expected_universe"]["relation_to_observed_count"] = "upper_bound"
    return payload


@pytest.mark.parametrize("market", ["KOSPI", "KOSDAQ"])
@pytest.mark.parametrize("status,fx_leg_status", [("stale", "stale"), ("stale", "cached"), ("partial", "stale"), ("ready", "stale")])
@pytest.mark.parametrize("previous_reason", [None, "koreaexim_date_fallback_applied"])
def test_previous_day_fx_preserves_fresh_breadth_at_the_actual_buy_authority_gate(market, status, fx_leg_status, previous_reason) -> None:
    snapshot = _fx_fallback_snapshot()
    snapshot["status"] = status
    snapshot["legs"]["fx"]["status"] = fx_leg_status
    original = deepcopy(snapshot)
    evaluated_at = datetime(2026, 12, 11, 0, 10, tzinfo=UTC)
    context = market_regime_context_from_market_snapshot(snapshot, fetched_at=evaluated_at)
    base = {"market": market}
    if previous_reason:
        base["market_context_stale_reason"] = previous_reason
    original_base = deepcopy(base)
    payload = merge_live_market_regime_context(base, context)
    item = SimpleNamespace(provider="kis", side="buy", asset_class="stock", symbol="005930",
                           venue="KRX", risk_context={"market": market}, quantity_policy={})
    gate, reason = evaluate_live_market_buy_authority_gate(
        settings=Settings(runtime_mode="live"), item=item, live_payload=payload,
        session_type="regular", evaluated_at=evaluated_at,
    )
    assert gate["status"] == "allowed"
    assert reason is None
    assert set(context["market_regime_context"]["markets"]) == {"KOSPI", "KOSDAQ"}
    assert context["market_context_status"] == "partial"
    assert context["market_context_component_stale_reason"] == "koreaexim_date_fallback_applied"
    assert "market_context_stale_reason" not in context
    assert snapshot == original
    assert base == original_base


@pytest.mark.parametrize("invalidity", [
    "expired", "prior_session", "future", "missing_index_leg", "unverified_market_index",
    "missing_provider_timestamp", "as_of_mismatch", "missing_master_proof", "wrong_master_date",
    "required_field_missing", "unrelated_stale_reason", "unavailable_snapshot",
])
def test_fx_fallback_does_not_waive_required_index_evidence(invalidity) -> None:
    snapshot = _fx_fallback_snapshot()
    market = snapshot["markets"]["kospi"]
    if invalidity in {"expired", "prior_session", "future"}:
        observed = {"expired": "2026-12-11T09:00:00+09:00", "prior_session": "2026-12-10T09:10:00+09:00",
                    "future": "2026-12-11T09:11:00+09:00"}[invalidity]
        snapshot["markets"] = {"kospi": _ready_market("KOSPI", observed)}
        snapshot["as_of"] = observed
    elif invalidity == "missing_index_leg":
        snapshot["legs"].pop("index")
    elif invalidity == "unverified_market_index":
        market["index_leg"]["status"] = "unverified"
    elif invalidity == "missing_provider_timestamp":
        market.pop("provider_observed_at")
    elif invalidity == "as_of_mismatch":
        snapshot["as_of"] = "2026-12-11T09:09:00+09:00"
    elif invalidity == "missing_master_proof":
        market.pop("breadth_completeness")
    elif invalidity == "wrong_master_date":
        market["breadth_completeness"]["expected_universe"]["market_date"] = "2026-12-10"
    elif invalidity == "required_field_missing":
        snapshot["missing_fields"] = ["markets.index"]
    elif invalidity == "unrelated_stale_reason":
        snapshot["stale_reason"] = "market_snapshot_observation_regressed"
    else:
        snapshot["status"] = "unavailable"
    checked = datetime(2026, 12, 11, 0, 10, tzinfo=UTC)
    context = market_regime_context_from_market_snapshot(snapshot, fetched_at=checked)
    payload = merge_live_market_regime_context({"market": "KOSPI"}, context)
    item = SimpleNamespace(provider="kis", side="buy", asset_class="stock", symbol="005930",
                           venue="KRX", risk_context={"market": "KOSPI"}, quantity_policy={})
    gate, _ = evaluate_live_market_buy_authority_gate(
        settings=Settings(runtime_mode="live"), item=item, live_payload=payload,
        session_type="regular", evaluated_at=checked,
    )
    assert gate["reason_code"] == "live_market_breadth_unavailable"
    assert gate["status"] == "blocked"


@pytest.mark.parametrize("market", ["KOSPI", "KOSDAQ"])
def test_fx_fallback_keeps_genuine_market_risk_off_blocked(market) -> None:
    snapshot = _fx_fallback_snapshot()
    snapshot["markets"][market.lower()] = _ready_market(
        market, "2026-12-11T09:10:00+09:00", advancers=200, unchanged=10, decliners=790,
    )
    checked = datetime(2026, 12, 11, 0, 10, tzinfo=UTC)
    context = market_regime_context_from_market_snapshot(snapshot, fetched_at=checked)
    payload = merge_live_market_regime_context({"market": market}, context)
    item = SimpleNamespace(provider="kis", side="buy", asset_class="stock", symbol="005930",
                           venue="KRX", risk_context={"market": market}, quantity_policy={})
    gate, _ = evaluate_live_market_buy_authority_gate(
        settings=Settings(runtime_mode="live"), item=item, live_payload=payload,
        session_type="regular", evaluated_at=checked,
    )
    assert gate["status"] == "blocked"
    assert gate["reason_code"] == "market_breadth_risk_off"


def test_partial_snapshot_rejects_breadth_when_index_leg_is_not_ready() -> None:
    context = market_regime_context_from_market_snapshot(
        {
            "status": "partial",
            "as_of": "2026-07-20T13:38:49+09:00",
            "missing_fields": ["markets.index"],
            "legs": {"index": {"status": "unverified"}},
            "markets": {
                "kospi": {
                    "label": "KOSPI",
                    "advancers": 800,
                    "unchanged": 10,
                    "decliners": 90,
                }
            },
        },
        fetched_at=datetime(2026, 7, 20, 5, 0, tzinfo=UTC),
    )

    assert context["market_regime_context"]["markets"] == {}


def test_partial_snapshot_keeps_each_ready_market_when_another_index_leg_is_unverified() -> None:
    unverified_kosdaq = _ready_market("KOSDAQ", "2026-07-20T13:38:49+09:00")
    unverified_kosdaq["index_leg"] = {
        "status": "unverified",
        "observation_source": "kis_index_intraday_bar",
        "provider_observed_at": "2026-07-20T13:38:49+09:00",
    }
    context = market_regime_context_from_market_snapshot(
        {
            "status": "partial",
            "as_of": "2026-07-20T13:38:49+09:00",
            "missing_fields": [],
            "legs": {"index": {"status": "partial"}},
            "markets": {
                "kospi": _ready_market("KOSPI", "2026-07-20T13:38:49+09:00"),
                "kosdaq": unverified_kosdaq,
            },
        },
        fetched_at=datetime(2026, 7, 20, 4, 40, tzinfo=UTC),
    )

    assert set(context["market_regime_context"]["markets"]) == {"KOSPI"}


def test_snapshot_discards_only_the_leg_with_a_conflicting_index_code() -> None:
    snapshot = _fx_fallback_snapshot()
    snapshot["markets"]["kosdaq"]["index_code"] = "0001"
    live = market_regime_context_from_market_snapshot(
        snapshot, fetched_at=datetime(2026, 12, 11, 0, 10, tzinfo=UTC),
    )
    assert set(live["market_regime_context"]["markets"]) == {"KOSPI"}


def test_snapshot_rejects_market_key_and_label_mismatch() -> None:
    context = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-20T13:38:49+09:00",
            "markets": {
                "kospi": {
                    "label": "KOSDAQ",
                    "advancers": 800,
                    "unchanged": 10,
                    "decliners": 90,
                }
            },
        },
        fetched_at=datetime(2026, 7, 20, 5, 0, tzinfo=UTC),
    )

    assert context["market_regime_context"]["markets"] == {}


def test_merge_selects_kosdaq_breadth_for_kosdaq_order_context() -> None:
    live = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-20T13:38:49+09:00",
            "markets": {
                "kospi": _ready_market(
                    "KOSPI",
                    "2026-07-20T13:38:49+09:00",
                    advancers=800,
                    unchanged=10,
                    decliners=90,
                ),
                "kosdaq": _ready_market(
                    "KOSDAQ",
                    "2026-07-20T13:38:49+09:00",
                    advancers=100,
                    unchanged=10,
                    decliners=800,
                ),
            },
        },
        fetched_at=datetime(2026, 7, 20, 4, 40, tzinfo=UTC),
    )

    merged = merge_live_market_regime_context(
        {"market": "KOSDAQ", "market_breadth": {"market": "KOSDAQ", "up_ratio": "0.90"}},
        live,
    )

    assert merged["market_breadth"]["market"] == "KOSDAQ"
    assert merged["market_breadth"]["up_ratio"] == "0.109890"


def test_merge_rejects_conflicting_base_market_identity() -> None:
    merged = merge_live_market_regime_context(
        {
            "market": "KOSPI",
            "market_breadth": {"market": "KOSDAQ", "up_ratio": "0.90"},
            "market_regime_context": {
                "market": "KOSDAQ",
                "market_breadth": {"market": "KOSDAQ", "up_ratio": "0.90"},
            },
        },
        {
            "market_context_status": "ready",
            "market_regime_context": {
                "source": "kai-trading-core:/market/snapshot",
                "markets": {
                    "KOSPI": {"market": "KOSPI", "up_ratio": "0.80"},
                    "KOSDAQ": {"market": "KOSDAQ", "up_ratio": "0.10"},
                },
            },
        },
    )

    assert "market_breadth" not in merged
    assert "market_breadth" not in merged["market_regime_context"]


def test_live_context_overrides_stale_breadth_and_drops_unrefreshed_sector_context() -> None:
    merged = merge_live_market_regime_context(
        {
            "market": "KOSPI",
            "market_regime_context": {
                "market_breadth": {"market": "KOSPI", "up_ratio": "0.80"},
                "sector_context": {"sector_name": "semiconductor", "relative_state": "weak"},
            }
        },
        {
            "market_breadth": {"market": "KOSPI", "up_ratio": "0.12"},
            "market_regime_context": {
                "market_breadth": {"market": "KOSPI", "up_ratio": "0.12"},
                "source": "kai-trading-core:/market/snapshot",
            },
        },
    )

    regime = merged["market_regime_context"]
    assert regime["market_breadth"]["up_ratio"] == "0.12"
    assert "sector_context" not in regime
    assert merged["market_breadth"]["up_ratio"] == "0.12"


@pytest.mark.parametrize("live_context", [
    {"market_context_status": "unavailable"},
    {"market_context_status": "stale", "market_context_stale_reason": "expired"},
    {"market_context_status": "ready"},
    {
        "market_context_status": "ready",
        "market_regime_context": {"markets": {
            "KOSPI": {"market": "KOSPI", "up_ratio": "0.65"},
        }},
    },
])
def test_live_market_merge_preserves_frozen_source_context(live_context: dict[str, object]) -> None:
    source = {
        "market": "KOSPI",
        "market_breadth": {"market": "KOSPI", "up_ratio": "0.75"},
        "market_regime_context": {
            "market_breadth": {"market": "KOSPI", "up_ratio": "0.75"},
            "sector_context": {"sector_name": "frozen-plan-sector"},
        },
    }
    original = deepcopy(source)
    original_live = deepcopy(live_context)

    merged = merge_live_market_regime_context(source, live_context)

    assert source == original
    assert live_context == original_live
    if live_context.get("market_regime_context"):
        assert merged["market_breadth"]["up_ratio"] == "0.65"
    else:
        assert "market_breadth" not in merged
        assert "market_breadth" not in merged["market_regime_context"]


def test_live_market_context_cache_isolated_by_endpoint_and_auth(monkeypatch) -> None:
    calls: list[tuple[str | None, str | None]] = []

    def fake_fetch(*, settings: Settings) -> dict[str, object]:
        calls.append((settings.market_context_base_url, settings.market_context_bearer_token))
        return {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-20T05:00:00+00:00",
            "markets": {
                "kospi": _ready_market(
                    "KOSPI",
                    "2026-07-20T05:00:00+00:00",
                    advancers=500 + len(calls),
                )
            },
        }

    monkeypatch.setattr(live_market_context, "_fetch_market_snapshot", fake_fetch)
    with live_market_context._CACHE_LOCK:
        live_market_context._CACHE.update(
            {"loaded_at": None, "context": None, "error": None, "identity": None}
        )

    checked_at = datetime(2026, 7, 20, 5, 0, 1, tzinfo=UTC)
    common = {
        "market_context_enabled": True,
        "market_context_cache_ttl_seconds": 60,
    }
    first = Settings(
        **common,
        market_context_base_url="http://core-a.test",
        market_context_bearer_token="token-a",
    )
    second_endpoint = first.model_copy(
        update={"market_context_base_url": "http://core-b.test"}
    )
    second_auth = second_endpoint.model_copy(
        update={"market_context_bearer_token": "token-b"}
    )

    load_live_market_regime_context(settings=first, now=checked_at)
    load_live_market_regime_context(settings=first, now=checked_at)
    load_live_market_regime_context(settings=second_endpoint, now=checked_at)
    load_live_market_regime_context(settings=second_auth, now=checked_at)

    assert calls == [
        ("http://core-a.test", "token-a"),
        ("http://core-b.test", "token-a"),
        ("http://core-b.test", "token-b"),
    ]


def test_live_market_context_cache_never_outlives_provider_observation(monkeypatch) -> None:
    calls = 0

    def fake_fetch(*, settings: Settings) -> dict[str, object]:
        nonlocal calls
        calls += 1
        return {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-20T14:00:00+09:00",
            "markets": {
                "kospi": _ready_market("KOSPI", "2026-07-20T14:00:00+09:00")
            },
        }

    monkeypatch.setattr(live_market_context, "_fetch_market_snapshot", fake_fetch)
    with live_market_context._CACHE_LOCK:
        live_market_context._CACHE.update(
            {"loaded_at": None, "context": None, "error": None, "identity": None}
        )
    settings = Settings(
        market_context_enabled=True,
        market_context_base_url="http://core.test",
        market_context_cache_ttl_seconds=3600,
    )

    first = load_live_market_regime_context(
        settings=settings,
        now=datetime(2026, 7, 20, 5, 5, tzinfo=UTC),
    )
    second = load_live_market_regime_context(
        settings=settings,
        now=datetime(2026, 7, 20, 5, 6, 1, tzinfo=UTC),
    )

    assert first["market_regime_context"]["markets"]["KOSPI"]["up_count"] == 500
    assert second["market_regime_context"]["markets"] == {}
    assert calls == 2


@pytest.mark.parametrize("fresh,expired", [("KOSPI", "KOSDAQ"), ("KOSDAQ", "KOSPI")])
def test_final_cached_breadth_expires_each_market_independently(monkeypatch, fresh, expired) -> None:
    now = datetime(2026, 7, 20, 5, 6, tzinfo=UTC)
    payload = _snapshot_with_market(_ready_market(fresh, now.isoformat()))
    payload["markets"] = {
        fresh.lower(): _ready_market(fresh, now.isoformat()),
        expired.lower(): _ready_market(expired, (now - timedelta(seconds=360)).isoformat()),
    }
    monkeypatch.setattr(live_market_context, "_fetch_market_snapshot", lambda **_: payload)
    settings = Settings(
        market_context_enabled=True,
        market_context_base_url=f"http://core.test/{fresh}",
        market_context_cache_ttl_seconds=60,
    )
    original = load_live_market_regime_context(settings=settings, now=now)
    cached = load_cached_live_market_regime_context(settings=settings, now=now + timedelta(seconds=1))

    assert set(cached["market_regime_context"]["markets"]) == {fresh}
    assert set(original["market_regime_context"]["markets"]) == {fresh, expired}
    assert "market_breadth" not in merge_live_market_regime_context({"market": expired}, cached)
    assert merge_live_market_regime_context({"market": fresh}, cached)["market_breadth"]["market"] == fresh


def test_snapshot_uses_each_markets_provider_observation_timestamp() -> None:
    context = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-20T14:04:50+09:00",
            "markets": {
                "kospi": _ready_market(
                    "KOSPI",
                    "2026-07-20T14:04:50+09:00",
                    advancers=700,
                    decliners=200,
                ),
                "kosdaq": _ready_market(
                    "KOSDAQ",
                    "2026-07-20T13:50:00+09:00",
                    advancers=100,
                    decliners=800,
                ),
            },
        },
        fetched_at=datetime(2026, 7, 20, 5, 5, tzinfo=UTC),
    )

    markets = context["market_regime_context"]["markets"]
    assert set(markets) == {"KOSPI"}
    assert markets["KOSPI"]["observed_at"] == "2026-07-20T14:04:50+09:00"


@pytest.mark.parametrize(
    "invalidity",
    [
        "missing_completeness",
        "unverified_completeness",
        "count_mismatch",
        "raw_bucket_mismatch",
    ],
)
def test_snapshot_excludes_only_market_without_verified_breadth_completeness(
    invalidity: str,
) -> None:
    invalid_kospi = _ready_market("KOSPI", "2026-07-20T14:04:50+09:00")
    if invalidity == "missing_completeness":
        invalid_kospi.pop("breadth_completeness")
    elif invalidity == "unverified_completeness":
        invalid_kospi["breadth_completeness"] = {
            **invalid_kospi["breadth_completeness"],
            "status": "unverified",
        }
    elif invalidity == "count_mismatch":
        invalid_kospi["breadth_completeness"] = {
            **invalid_kospi["breadth_completeness"],
            "observed_symbol_count": 909,
        }
    else:
        invalid_kospi["breadth_raw_buckets"] = {
            **invalid_kospi["breadth_raw_buckets"],
            "advancers": 499,
        }

    context = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-20T14:04:50+09:00",
            "markets": {
                "kospi": invalid_kospi,
                "kosdaq": _ready_market("KOSDAQ", "2026-07-20T14:04:50+09:00"),
            },
        },
        fetched_at=datetime(2026, 7, 20, 5, 5, tzinfo=UTC),
    )

    assert set(context["market_regime_context"]["markets"]) == {"KOSDAQ"}


@pytest.mark.parametrize('invalid_completeness', [None, [], ['verified'], 7, 'verified', False, {}])
def test_flag_off_loader_omits_malformed_completeness_and_keeps_legacy_breadth(
    monkeypatch, invalid_completeness,
) -> None:
    invalid_kospi = _ready_market('KOSPI', '2026-07-20T14:04:50+09:00')
    invalid_kospi['breadth_completeness'] = invalid_completeness
    payload = {
        'status': 'ready', 'missing_fields': [], 'legs': {'index': {'status': 'ready'}},
        'as_of': '2026-07-20T14:04:50+09:00',
        'markets': {'kospi': invalid_kospi, 'kosdaq': _ready_market('KOSDAQ', '2026-07-20T14:04:50+09:00')},
    }
    monkeypatch.setattr(live_market_context, '_fetch_market_snapshot', lambda **_kwargs: payload)
    settings = Settings(
        market_context_enabled=True, market_context_base_url=f'http://core.invalid/{invalid_completeness!r}',
        watch_buy_krx_market_recovery_enabled=False,
    )
    context = load_live_market_regime_context(settings=settings, now=datetime(2026, 7, 20, 5, 5, tzinfo=UTC))
    assert set(context['market_regime_context']['markets']) == {'KOSDAQ'}
    assert context['market_regime_context']['markets']['KOSDAQ']['up_count'] == 500


def test_snapshot_counts_disjoint_limit_buckets_in_market_breadth() -> None:
    context = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-20T14:04:50+09:00",
            "markets": {
                "kospi": _ready_market(
                    "KOSPI",
                    "2026-07-20T14:04:50+09:00",
                    upper_limit_count=2,
                    advancers=100,
                    unchanged=10,
                    decliners=80,
                    lower_limit_count=3,
                )
            },
        },
        fetched_at=datetime(2026, 7, 20, 5, 5, tzinfo=UTC),
    )

    breadth = context["market_regime_context"]["markets"]["KOSPI"]
    assert breadth["market_symbol_count"] == 195
    assert breadth["up_count"] == 102
    assert breadth["down_count"] == 83
    assert breadth["up_ratio"] == "0.523077"
    assert breadth["advance_decline_ratio"] == "1.228916"


@pytest.mark.parametrize(
    ("row_observed_at", "leg_observed_at"),
    [
        (None, "2026-07-20T14:04:50+09:00"),
        ("not-a-timestamp", "2026-07-20T14:04:50+09:00"),
        ("2026-07-20T14:04:50", "2026-07-20T14:04:50+09:00"),
        ("2026-07-20T14:04:50+09:00", None),
        ("2026-07-20T14:04:50+09:00", "2026-07-20T14:04:49+09:00"),
    ],
)
def test_snapshot_rejects_missing_invalid_or_conflicting_market_observation(
    row_observed_at: object,
    leg_observed_at: object,
) -> None:
    row = _ready_market("KOSPI", "2026-07-20T14:04:50+09:00")
    row["provider_observed_at"] = row_observed_at
    row["index_leg"] = {
        "status": "ready",
        "observation_source": "kis_index_intraday_bar",
        "provider_observed_at": leg_observed_at,
    }

    context = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-20T14:04:50+09:00",
            "markets": {"kospi": row},
        },
        fetched_at=datetime(2026, 7, 20, 5, 5, tzinfo=UTC),
    )

    assert context["market_regime_context"]["markets"] == {}


@pytest.mark.parametrize(
    "index_leg",
    [
        None,
        {},
        {"status": "unverified"},
        {
            "status": "ready",
            "observation_source": "untrusted_source",
            "provider_observed_at": "2026-07-20T14:04:50+09:00",
        },
    ],
)
def test_snapshot_requires_ready_provider_bound_index_leg(index_leg: object) -> None:
    row = _ready_market("KOSPI", "2026-07-20T14:04:50+09:00")
    row["index_leg"] = index_leg

    context = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-20T14:04:50+09:00",
            "markets": {"kospi": row},
        },
        fetched_at=datetime(2026, 7, 20, 5, 5, tzinfo=UTC),
    )

    assert context["market_regime_context"]["markets"] == {}


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("provider_business_date", None),
        ("provider_business_date", "2026-07-19"),
        ("provider_session_time", None),
        ("provider_session_time", "14:04:49"),
    ],
)
def test_snapshot_rejects_incoherent_provider_date_or_session_metadata(
    field: str,
    value: object,
) -> None:
    row = _ready_market("KOSPI", "2026-07-20T14:04:50+09:00")
    row[field] = value

    context = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-20T14:04:50+09:00",
            "markets": {"kospi": row},
        },
        fetched_at=datetime(2026, 7, 20, 5, 5, tzinfo=UTC),
    )

    assert context["market_regime_context"]["markets"] == {}


@pytest.mark.parametrize(
    ("observed_at", "fetched_at"),
    [
        (
            "2026-07-20T14:05:31+09:00",
            datetime(2026, 7, 20, 5, 5, tzinfo=UTC),
        ),
        (
            "2026-07-19T14:04:50+09:00",
            datetime(2026, 7, 20, 5, 5, tzinfo=UTC),
        ),
        (
            "2026-07-20T15:31:00+09:00",
            datetime(2026, 7, 20, 6, 31, 30, tzinfo=UTC),
        ),
        (
            "2026-07-20T13:58:59+09:00",
            datetime(2026, 7, 20, 5, 5, tzinfo=UTC),
        ),
        (
            "2026-07-18T10:00:00+09:00",
            datetime(2026, 7, 18, 1, 1, tzinfo=UTC),
        ),
    ],
)
def test_snapshot_rejects_future_wrong_date_out_of_session_stale_or_weekend_observations(
    observed_at: str,
    fetched_at: datetime,
) -> None:
    context = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": observed_at,
            "markets": {"kospi": _ready_market("KOSPI", observed_at)},
        },
        fetched_at=fetched_at,
    )

    assert context["market_regime_context"]["markets"] == {}


@pytest.mark.parametrize(
    ("market_key", "market_label"),
    [
        ("kospi200", "KOSPI"),
        ("kospi/kosdaq", "KOSDAQ"),
        ("kospi", "KOSPI composite"),
        ("unknown", "KOSPI"),
    ],
)
def test_snapshot_rejects_ambiguous_or_unknown_market_identifiers(
    market_key: str,
    market_label: str,
) -> None:
    context = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-20T14:04:50+09:00",
            "markets": {
                market_key: _ready_market(
                    market_label,
                    "2026-07-20T14:04:50+09:00",
                )
            },
        },
        fetched_at=datetime(2026, 7, 20, 5, 5, tzinfo=UTC),
    )

    assert context["market_regime_context"]["markets"] == {}


def test_snapshot_rejects_duplicate_keys_for_the_same_canonical_market() -> None:
    context = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-20T14:04:50+09:00",
            "markets": {
                "kospi": _ready_market("KOSPI", "2026-07-20T14:04:50+09:00"),
                "KOSPI": _ready_market("KOSPI", "2026-07-20T14:04:49+09:00"),
            },
        },
        fetched_at=datetime(2026, 7, 20, 5, 5, tzinfo=UTC),
    )

    assert context["market_regime_context"]["markets"] == {}


def test_snapshot_rejects_duplicate_canonical_key_even_when_one_row_is_invalid() -> None:
    invalid_duplicate = _ready_market("KOSPI", "2026-07-20T14:04:49+09:00")
    invalid_duplicate["index_leg"] = None
    context = market_regime_context_from_market_snapshot(
        {
            "status": "ready",
            "missing_fields": [],
            "legs": {"index": {"status": "ready"}},
            "as_of": "2026-07-20T14:04:50+09:00",
            "markets": {
                "kospi": _ready_market("KOSPI", "2026-07-20T14:04:50+09:00"),
                "KOSPI": invalid_duplicate,
            },
        },
        fetched_at=datetime(2026, 7, 20, 5, 5, tzinfo=UTC),
    )

    assert context["market_regime_context"]["markets"] == {}


def _live_sector_projection(
    *,
    status: str = "ready",
    symbol: str = "005930",
    observed_at: str | None = "2026-11-05T10:00:00+09:00",
    reason: str | None = None,
) -> dict[str, object]:
    identity = {
        "status": "available",
        "sector_name": "반도체",
        "market": "KOSPI",
        "mapping_date": "2026-11-04",
        "mapping_source": "pykrx",
        "captured_at": "2026-11-04T16:10:00+09:00",
        "universe_market_complete": True,
        "universe_reference_count": 900,
        "universe_reference_sha256": "a" * 64,
        "universe_reference_source": "pykrx_market_ticker_list",
    }
    projection_status = status
    ready = status == "ready"
    return {
        "schema_version": "live_sector_projection_v1",
        "status": status,
        "reason": reason,
        "symbol": symbol,
        "market": "KOSPI",
        "market_date": "2026-11-05",
        "source_market_date": "2026-11-04",
        "observed_at": observed_at if ready else None,
        "source": "core_verified_pykrx_sector_plus_kis_current_session",
        "sector_identity": identity,
        "cohort": {
            "membership_sha256": "b" * 64,
            "live_market_cap_coverage_ratio": 0.8 if ready else None,
        },
        "benchmark": None,
        "projection": {
            "status": projection_status,
            "sector_return_pct": 1.2 if ready else None,
            "benchmark_return_pct": 0.5 if ready else None,
            "relative_return_pct": 0.7 if ready else None,
            "live_market_cap_coverage_ratio": 0.8 if ready else None,
        },
        "missing_fields": [] if ready else ["current_session_quotes"],
        "served_from_cache": False,
    }


def _clear_sector_cache() -> None:
    with live_market_context._SECTOR_CACHE_LOCK:
        live_market_context._SECTOR_CACHE.clear()


def test_account_identity_reads_never_warm_or_replace_live_sector_authority(monkeypatch) -> None:
    _clear_sector_cache()
    queries = []

    def read(request, *, timeout):
        query = parse_qs(urlsplit(request.full_url).query)
        queries.append(query)
        payload = _live_sector_projection()
        if query.get("identity_only") == ["true"]:
            payload = _live_sector_projection(status="identity_only")
            payload["source"] = "core_verified_pykrx_sector_identity"
        return BytesIO(json.dumps(payload).encode())

    monkeypatch.setattr(live_market_context, "urlopen", read)
    common = dict(
        settings=Settings(market_context_enabled=True, market_context_base_url="http://core.test"),
        source_market_date="2026-11-04",
        now=datetime(2026, 11, 5, 1, 0, 10, tzinfo=UTC),
    )
    account = {
        "holdings_complete": True,
        "open_orders_complete": True,
        "holdings": [{"symbol": "005930", "quantity": 1}],
        "open_orders": [{"symbol": "005930", "remaining_quantity": 1, "side": "buy"}],
    }
    for locked in (False, True):
        mapped = enrich_account_context_with_live_sector_identity(**common, account_context=account, cached_only=locked)
        assert mapped["sector_mapping_complete"]
        assert mapped["open_orders"][0]["sector_name"] == "반도체"
    base_query = {"symbol": ["005930"], "source_market_date": ["2026-11-04"]}
    assert queries == [{**base_query, "identity_only": ["true"]}]
    assert "sector_context" not in load_cached_live_sector_regime_context(**common, symbol="005930")
    expired = {**common, "now": common["now"] + timedelta(seconds=common["settings"].market_context_cache_ttl_seconds)}
    assert not enrich_account_context_with_live_sector_identity(
        **expired, account_context=account, cached_only=True,
    )["sector_mapping_complete"]
    assert load_live_sector_regime_context(**common, symbol="005930")["sector_context_status"] == "ready"
    assert queries[-1] == base_query

    _clear_sector_cache()
    load_live_sector_regime_context(**common, symbol="005930")
    assert enrich_account_context_with_live_sector_identity(**common, account_context=account)["sector_mapping_complete"]
    assert len(queries) == 3


def test_account_identity_requires_current_verified_mapping_and_cannot_authorize_entry() -> None:
    payload = _live_sector_projection(status="identity_only")
    payload["source"] = "core_verified_pykrx_sector_identity"
    args = dict(symbol="005930", source_market_date=date(2026, 11, 4), fetched_at=datetime(2026, 11, 5, 1, tzinfo=UTC))
    parse = live_market_context.live_sector_regime_context_from_projection
    assert "sector_identity" not in parse(payload, **args)
    for patch in (
        {"market_date": "2026-11-04"},
        {"source": "other"},
        {"symbol": "000660"},
        {"sector_identity": {**payload["sector_identity"], "universe_market_complete": False}},
        {"sector_identity": {**payload["sector_identity"], "mapping_date": "2026-11-03"}},
    ):
        invalid = parse({**payload, **patch}, **args, identity_only=True)
        assert invalid["sector_context_status"] == "unavailable"
        assert "sector_identity" not in invalid


def test_live_sector_projection_ready_is_cached_and_final_boundary_readable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, date]] = []

    def fake_fetch(*, settings: Settings, symbol: str, source_market_date: date, identity_only: bool):
        assert not identity_only
        del settings
        calls.append((symbol, source_market_date))
        return _live_sector_projection(symbol=symbol)

    monkeypatch.setattr(live_market_context, "_fetch_live_sector_projection", fake_fetch)
    _clear_sector_cache()
    settings = Settings(
        market_context_enabled=True,
        market_context_base_url="http://core.test",
        market_context_cache_ttl_seconds=60,
    )
    checked_at = datetime(2026, 11, 5, 1, 0, 10, tzinfo=UTC)

    loaded = load_live_sector_regime_context(
        settings=settings,
        symbol="5930",
        source_market_date=date(2026, 11, 4),
        now=checked_at,
    )
    cached = load_cached_live_sector_regime_context(
        settings=settings,
        symbol="005930",
        source_market_date="2026-11-04",
        now=checked_at,
    )

    assert calls == [("005930", date(2026, 11, 4))]
    assert loaded["sector_context_status"] == "ready"
    assert loaded["sector_identity"]["sector_name"] == "반도체"
    assert loaded["sector_context"]["relative_return_pct"] == 0.7
    assert cached["sector_context"] == loaded["sector_context"]
    diagnostics: dict[str, object] = {}
    with_diagnostics = load_cached_live_sector_regime_context(
        settings=settings, symbol="005930", source_market_date="2026-11-04",
        now=checked_at, diagnostics=diagnostics,
    )
    assert with_diagnostics == cached
    assert diagnostics["sector_cache_loaded_at"] == checked_at.isoformat()
    assert diagnostics["sector_context_fetched_at"] == checked_at.isoformat()
    assert diagnostics["sector_observed_at"] == loaded["sector_context"]["observed_at"]
    assert calls == [("005930", date(2026, 11, 4))]


def test_pending_sector_projection_keeps_verified_identity_but_never_performance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        live_market_context,
        "_fetch_live_sector_projection",
        lambda **_kwargs: _live_sector_projection(
            status="pending_current_session",
            observed_at=None,
            reason="current_session_sector_performance_pending_market_open",
        ),
    )
    _clear_sector_cache()
    settings = Settings(
        market_context_enabled=True,
        market_context_base_url="http://core.test",
    )
    pending = load_live_sector_regime_context(
        settings=settings,
        symbol="005930",
        source_market_date="2026-11-04",
        now=datetime(2026, 11, 5, 0, 30, tzinfo=UTC),
    )
    merged = merge_live_sector_regime_context(
        {
            "market_breadth": {"market": "KOSPI", "up_ratio": "0.55"},
            "sector_context": {"sector_name": "old", "relative_return_pct": -9},
            "market_regime_context": {
                "market_breadth": {"market": "KOSPI", "up_ratio": "0.55"},
                "sector_context": {"sector_name": "old", "relative_return_pct": -9},
            },
        },
        pending,
    )

    assert pending["sector_context_status"] == "pending_current_session"
    assert pending["sector_identity"]["sector_name"] == "반도체"
    assert "sector_context" not in pending
    assert "sector_context" not in merged
    assert "sector_context" not in merged["market_regime_context"]
    assert merged["market_breadth"]["up_ratio"] == "0.55"


def test_stale_ready_sector_projection_is_not_cached_as_execution_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        live_market_context,
        "_fetch_live_sector_projection",
        lambda **_kwargs: _live_sector_projection(
            observed_at="2026-11-05T09:50:00+09:00"
        ),
    )
    _clear_sector_cache()
    settings = Settings(
        market_context_enabled=True,
        market_context_base_url="http://core.test",
        market_context_cache_ttl_seconds=60,
    )
    checked_at = datetime(2026, 11, 5, 1, 0, 10, tzinfo=UTC)
    loaded = load_live_sector_regime_context(
        settings=settings,
        symbol="005930",
        source_market_date="2026-11-04",
        now=checked_at,
    )
    cached = load_cached_live_sector_regime_context(
        settings=settings,
        symbol="005930",
        source_market_date="2026-11-04",
        now=checked_at,
    )

    assert loaded["sector_context_status"] == "unavailable"
    assert loaded["sector_context_reason"] == "live_sector_projection_observation_stale"
    assert "sector_context" not in loaded
    assert cached["sector_context_status"] == "unavailable"
    assert "sector_context" not in cached


def test_account_sector_enrichment_uses_pending_verified_identity_and_marks_gaps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_fetch(*, settings: Settings, symbol: str, source_market_date: date, identity_only: bool):
        assert identity_only
        del settings, source_market_date
        if symbol == "000660":
            payload = _live_sector_projection(
                status="pending_current_session",
                symbol=symbol,
                observed_at=None,
                reason="current_session_sector_performance_pending_market_open",
            )
            payload["sector_identity"] = {
                **payload["sector_identity"],
                "sector_name": "반도체",
            }
            return payload
        return {
            **_live_sector_projection(
                status="unavailable",
                symbol=symbol,
                observed_at=None,
                reason="verified_pykrx_sector_identity_missing",
            ),
            "sector_identity": None,
        }

    monkeypatch.setattr(live_market_context, "_fetch_live_sector_projection", fake_fetch)
    _clear_sector_cache()
    settings = Settings(
        market_context_enabled=True,
        market_context_base_url="http://core.test",
    )
    original = {
        "holdings_complete": True,
        "open_orders_complete": True,
        "holdings": [{"symbol": "000660", "quantity": 2}],
        "open_orders": [
            {"symbol": "005930", "side": "buy", "remaining_quantity": 1},
            {"symbol": "035420", "side": "sell", "remaining_quantity": 1},
        ],
    }

    enriched = enrich_account_context_with_live_sector_identity(
        settings=settings,
        account_context=original,
        source_market_date="2026-11-04",
        now=datetime(2026, 11, 5, 0, 30, tzinfo=UTC),
    )

    assert enriched["holdings"][0]["sector_name"] == "반도체"
    assert enriched["sector_mapping_complete"] is False
    assert enriched["sector_mapping_missing_symbols"] == ["005930"]
    assert enriched["sector_mapping_required_symbol_count"] == 2
    assert "sector_name" not in original["holdings"][0]


def test_account_sector_enrichment_requires_complete_account_truth(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        live_market_context,
        "_fetch_live_sector_projection",
        lambda **kwargs: _live_sector_projection(
            status="pending_current_session",
            symbol=kwargs["symbol"],
            observed_at=None,
        ),
    )
    _clear_sector_cache()
    enriched = enrich_account_context_with_live_sector_identity(
        settings=Settings(
            market_context_enabled=True,
            market_context_base_url="http://core.test",
        ),
        account_context={
            "holdings": [{"symbol": "005930", "quantity": 1}],
            "open_orders": [],
        },
        source_market_date="2026-11-04",
        now=datetime(2026, 11, 5, 0, 30, tzinfo=UTC),
    )

    assert enriched["sector_mapping_complete"] is False
    assert enriched["sector_mapping_missing_symbols"] == []
    assert enriched["holdings_complete"] is False
    assert enriched["open_orders_complete"] is False


@pytest.mark.parametrize("before_submission, retry_seconds", [(False, 10), (True, 5)])
@pytest.mark.parametrize("wrapped", [False, True])
def test_sector_timeout_can_recover_before_final_lock_without_retrying_inside_it(
    monkeypatch: pytest.MonkeyPatch, wrapped: bool, before_submission: bool, retry_seconds: int,
) -> None:
    calls = []

    def fetch(**kwargs):
        calls.append(kwargs["symbol"])
        if len(calls) == 1:
            if wrapped:
                raise live_market_context.URLError(TimeoutError())
            raise TimeoutError()
        return _live_sector_projection()

    monkeypatch.setattr(live_market_context, "_fetch_live_sector_projection", fetch)
    _clear_sector_cache()
    options = dict(
        settings=Settings(market_context_enabled=True, market_context_base_url="http://core.test",
                          market_context_cache_ttl_seconds=60),
        symbol="005930", source_market_date="2026-11-04",
    )
    start = datetime(2026, 11, 5, 1, 0, 10, tzinfo=UTC)
    for delay in (0, retry_seconds - 1):
        result = load_live_sector_regime_context(
            **options, now=start + timedelta(seconds=delay), before_submission=before_submission,
        )
        assert result["sector_context_reason"] == "live_sector_context_fetch_failed"
        assert "sector_context" not in result
    later = start + timedelta(seconds=retry_seconds)
    assert load_cached_live_sector_regime_context(**options, now=later)["sector_context_status"] == "unavailable"
    assert calls == ["005930"]
    recovered = load_live_sector_regime_context(**options, now=later, before_submission=before_submission)
    assert recovered["sector_context_status"] == "ready"
    assert load_cached_live_sector_regime_context(**options, now=later) == recovered
    assert load_live_sector_regime_context(**options, now=later + timedelta(seconds=15)) == recovered
    assert calls == ["005930", "005930"]


def test_invalid_sector_response_keeps_normal_failure_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []

    def fail(**kwargs):
        calls.append(kwargs["symbol"])
        raise ValueError("invalid projection")

    monkeypatch.setattr(live_market_context, "_fetch_live_sector_projection", fail)
    _clear_sector_cache()
    settings = Settings(market_context_enabled=True, market_context_base_url="http://core.test",
                        market_context_cache_ttl_seconds=60)
    for second in (10, 15, 25):
        result = load_live_sector_regime_context(
            settings=settings, symbol="005930", source_market_date="2026-11-04",
            now=datetime(2026, 11, 5, 1, 0, second, tzinfo=UTC), before_submission=second == 15,
        )
        assert result["sector_context_status"] == "unavailable"
    assert calls == ["005930"]


def test_repeated_sector_timeout_backs_off_after_one_early_recheck(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []

    def fail(**kwargs):
        calls.append(kwargs["symbol"])
        raise TimeoutError()

    monkeypatch.setattr(live_market_context, "_fetch_live_sector_projection", fail)
    _clear_sector_cache()
    settings = Settings(market_context_enabled=True, market_context_base_url="http://core.test",
                        market_context_cache_ttl_seconds=60)
    start = datetime(2026, 11, 5, 1, 0, tzinfo=UTC)
    for delay, count in ((0, 1), (9, 1), (10, 2), (20, 2), (69, 2), (70, 3), (80, 4)):
        result = load_live_sector_regime_context(
            settings=settings, symbol="005930", source_market_date="2026-11-04",
            now=start + timedelta(seconds=delay),
        )
        assert result["sector_context_status"] == "unavailable"
        assert len(calls) == count


def test_submission_and_regular_reads_share_one_sector_timeout_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    start = datetime(2026, 11, 5, 1, 0, tzinfo=UTC)
    options = dict(
        settings=Settings(market_context_enabled=True, market_context_base_url="http://core.test",
                          market_context_cache_ttl_seconds=60),
        symbol="005930", source_market_date="2026-11-04",
    )
    calls = []

    def fail(**kwargs):
        calls.append(kwargs["symbol"])
        if len(calls) == 2:
            # Another reader reaches the ten-second mark while the pre-submit fetch is in flight.
            load_live_sector_regime_context(**options, now=start + timedelta(seconds=10))
        raise TimeoutError()

    monkeypatch.setattr(live_market_context, "_fetch_live_sector_projection", fail)
    _clear_sector_cache()
    for delay in (0, 5, 11, 64):
        result = load_live_sector_regime_context(
            **options, now=start + timedelta(seconds=delay), before_submission=delay > 0,
        )
        assert result["sector_context_status"] == "unavailable"
    assert calls == ["005930", "005930"]


@pytest.mark.parametrize("offset", [0, 1])
def test_late_sector_timeout_keeps_ready_projection(monkeypatch: pytest.MonkeyPatch, offset: int) -> None:
    start = datetime(2026, 11, 5, 1, 0, tzinfo=UTC)
    options = dict(
        settings=Settings(market_context_enabled=True, market_context_base_url="http://core.test"),
        symbol="005930", source_market_date="2026-11-04",
    )
    calls = []

    def fetch(**kwargs):
        calls.append(kwargs["symbol"])
        if len(calls) == 1:
            load_live_sector_regime_context(**options, now=start + timedelta(seconds=offset))
            raise TimeoutError()
        return _live_sector_projection()

    monkeypatch.setattr(live_market_context, "_fetch_live_sector_projection", fetch)
    _clear_sector_cache()
    load_live_sector_regime_context(**options, now=start)
    result = load_cached_live_sector_regime_context(**options, now=start + timedelta(seconds=5))
    assert result["sector_context_status"] == "ready"
    assert calls == ["005930", "005930"]


def test_interrupted_early_sector_retry_waits_for_original_ttl(monkeypatch: pytest.MonkeyPatch) -> None:
    start = datetime(2026, 11, 5, 1, 0, tzinfo=UTC)
    settings = Settings(market_context_enabled=True, market_context_base_url="http://core.test",
                        market_context_cache_ttl_seconds=60)
    attempts = iter([TimeoutError(), RuntimeError(), _live_sector_projection()])

    def fetch(**kwargs):
        result = next(attempts)
        if isinstance(result, Exception):
            raise result
        return result

    def read(second):
        return load_live_sector_regime_context(
            settings=settings, symbol="005930", source_market_date="2026-11-04",
            now=start + timedelta(seconds=second), before_submission=True,
        )["sector_context_status"]

    monkeypatch.setattr(live_market_context, "_fetch_live_sector_projection", fetch)
    _clear_sector_cache()
    assert read(0) == "unavailable"
    with pytest.raises(RuntimeError):
        read(5)
    assert read(59) == "unavailable"
    assert read(60) == "ready"


def test_sector_prewarm_serves_touch_during_refresh_without_extending_failed_proof(monkeypatch):
    start = datetime(2026, 11, 5, 1, 0, tzinfo=UTC)
    settings = Settings(market_context_enabled=True, market_context_base_url="http://core.test")
    args = dict(settings=settings, symbol="005930", source_market_date="2026-11-04")
    _clear_sector_cache()
    calls = []

    def fetch(**kwargs):
        calls.append(1)
        if len(calls) == 2:
            touch = load_live_sector_regime_context(**args, now=start + timedelta(seconds=47))
            assert touch["sector_context_status"] == "ready"
            raise TimeoutError()
        return _live_sector_projection()

    monkeypatch.setattr(live_market_context, "_fetch_live_sector_projection", fetch)
    for seconds in (0, 12, 46):
        load_live_sector_regime_context(**args, now=start + timedelta(seconds=seconds), prewarm=True)
    assert len(calls) == 2
    assert load_cached_live_sector_regime_context(**args, now=start + timedelta(seconds=59))["sector_context_status"] == "ready"
    assert load_cached_live_sector_regime_context(**args, now=start + timedelta(seconds=60))["sector_context_status"] != "ready"


def test_market_prewarm_refreshes_before_expiry_but_cannot_discard_veto_on_error(monkeypatch):
    start = datetime(2026, 7, 20, 5, 6, tzinfo=UTC)
    settings = Settings(market_context_enabled=True, market_context_base_url="http://core.test/warm")
    calls = []

    def fetch(**kwargs):
        calls.append(1)
        if len(calls) > 1:
            raise TimeoutError()
        return _snapshot_with_market(_ready_market("KOSPI", start.isoformat()))

    monkeypatch.setattr(live_market_context, "_fetch_market_snapshot", fetch)
    for seconds in (0, 4, 15):
        load_live_market_regime_context(settings=settings, now=start + timedelta(seconds=seconds), prewarm=True)
    assert len(calls) == 2
    cached = load_cached_live_market_regime_context(settings=settings, now=start + timedelta(seconds=59))
    assert "KOSPI" in cached["market_regime_context"]["markets"]
    expired = load_cached_live_market_regime_context(settings=settings, now=start + timedelta(seconds=60))
    assert expired["market_context_status"] == "unavailable"


def test_prewarm_rechecks_transient_gaps_with_backoff_while_core_builds(monkeypatch):
    start = datetime(2026, 11, 5, 1, 0, tzinfo=UTC)
    settings = Settings(market_context_enabled=True, market_context_base_url="http://core.test")
    args = dict(settings=settings, symbol="005930", source_market_date="2026-11-04")
    _clear_sector_cache()
    calls = []

    def fetch(**kwargs):
        calls.append(second)
        if len(calls) == 1:
            return _live_sector_projection(
                status="unavailable", reason="current_session_sector_quote_coverage_below_threshold",
            )
        if len(calls) <= 3:
            raise TimeoutError()
        return _live_sector_projection()

    monkeypatch.setattr(live_market_context, "_fetch_live_sector_projection", fetch)
    for second in range(36):
        result = load_live_sector_regime_context(**args, now=start + timedelta(seconds=second), prewarm=True)
    assert calls == [0, 5, 15, 35]
    assert result["sector_context_status"] == "ready"


def test_background_and_touch_share_one_cold_fetch(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    start = datetime(2026, 11, 5, 1, 0, tzinfo=UTC)
    settings = Settings(market_context_enabled=True, market_context_base_url="http://core.test")
    args = dict(settings=settings, symbol="005930", source_market_date="2026-11-04", now=start)
    _clear_sector_cache()
    started, release = Event(), Event()
    calls = []

    def fetch(**kwargs):
        calls.append(1)
        started.set()
        assert release.wait(2)
        return _live_sector_projection()

    monkeypatch.setattr(live_market_context, "_fetch_live_sector_projection", fetch)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(load_live_sector_regime_context, **args, prewarm=True)
        try:
            assert started.wait(1)
            assert load_live_sector_regime_context(**args)["sector_context_status"] == "unavailable"
        finally:
            release.set()
        future.result()
    assert load_live_sector_regime_context(**args)["sector_context_status"] == "ready"
    assert calls == [1]


def test_slow_build_is_collected_inside_cores_thirty_second_cache_lifetime(monkeypatch):
    start = datetime(2026, 11, 5, 1, 0, tzinfo=UTC)
    settings = Settings(market_context_enabled=True, market_context_base_url="http://core.test")
    args = dict(settings=settings, symbol="005930", source_market_date="2026-11-04")
    _clear_sector_cache()
    calls = []

    def slow_build(**kwargs):
        calls.append(second)
        # A build finishes just after a timeout at 40s, then expires at 71s.
        if 41 <= second < 71:
            return _live_sector_projection()
        raise TimeoutError()

    monkeypatch.setattr(live_market_context, "_fetch_live_sector_projection", slow_build)
    for second in range(0, 71, 5):
        result = load_live_sector_regime_context(**args, now=start + timedelta(seconds=second), prewarm=True)
        if result["sector_context_status"] == "ready":
            break
    assert calls == [0, 5, 15, 35, 55]
    assert result["sector_context_status"] == "ready"
