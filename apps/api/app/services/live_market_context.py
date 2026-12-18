from __future__ import annotations

import copy
import hashlib
import json
import logging
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from time import monotonic
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from app.broker.base import BrokerAccountSnapshot
from app.api.schemas.buy_authority import market_breadth_material_fingerprint
from app.core.config import Settings
from app.services.krx_watch_market_context import KRX_MARKET_INDEX_CODES, validated_krx_intraday_context

LOGGER = logging.getLogger(__name__)

_CACHE_LOCK = threading.Lock()
_CACHE: dict[str, object] = {
    "loaded_at": None,
    "last_refresh_at": None,
    "context": None,
    "error": None,
    "identity": None,
}
_SECTOR_TIMEOUT_RECHECK = timedelta(seconds=10)
_SECTOR_SUBMISSION_TIMEOUT_RECHECK = timedelta(seconds=5)
# Keep a paced reader eligible before Core drops a completed 30-second projection.
_SECTOR_BUILD_RECHECK_CAP_SECONDS = 20
_SECTOR_CACHE_LOCK = threading.Lock()
_SECTOR_CACHE: dict[tuple[object, ...], dict[str, object]] = {}

_AUTHORITATIVE_MARKET_CONTEXT_STATUSES = frozenset({"ready", "partial"})
_MARKET_SNAPSHOT_MAX_FUTURE_SKEW_SECONDS = 30
_MARKET_PROVIDER_OBSERVATION_MAX_AGE_SECONDS = 360
_STRENGTH_INDEX_WINDOW = timedelta(seconds=60)
_INDEX_REFRESH_INTERVAL = timedelta(seconds=15)
_LIVE_SECTOR_PROJECTION_SCHEMA_VERSION = "live_sector_projection_v1"
_LIVE_SECTOR_PROJECTION_SOURCE = "core_verified_pykrx_sector_plus_kis_current_session"
_SECTOR_IDENTITY_SOURCE = "core_verified_pykrx_sector_identity"
_LIVE_SECTOR_CONTEXT_SOURCE = "kai-trading-core:/market/live-sector-projection"
_MARKET_INDEX_OBSERVATION_SOURCE = "kis_index_intraday_bar"
_MARKET_BREADTH_MIN_SYMBOL_COUNT = 20
_MARKET_BREADTH_BUCKET_NAMES = (
    "upper_limit_count",
    "advancers",
    "unchanged",
    "decliners",
    "lower_limit_count",
)
_MARKET_BREADTH_LIMIT_BUCKET_SEMANTICS = frozenset(
    {
        "included_in_direction_counts",
        "disjoint_from_direction_counts",
    }
)
_KRX_TIMEZONE = ZoneInfo("Asia/Seoul")
_KRX_REGULAR_SESSION_OPEN = time(9, 0)
_KRX_REGULAR_SESSION_CLOSE = time(15, 30)
_OPTIONAL_MARKET_CONTEXT_MISSING_FIELDS = frozenset(
    {
        "markets.investor_flow",
        "usd_krw.rate",
        "usd_krw.effective_date",
    }
)


def _market_legs(context: dict[str, object] | None) -> dict[str, Any]:
    regime = context.get("market_regime_context") if context else None
    legs = regime.get("markets") if isinstance(regime, dict) else None
    return legs if isinstance(legs, dict) else {}


def mark_market_correction(
    *, settings: Settings, now: datetime, market: str, observed_at: datetime, fingerprint: str,
) -> None:
    """Acknowledge without I/O. Keep the conflicting proof until a pre-lock read verifies it."""
    with _CACHE_LOCK:
        current = _read_market_cache(
            settings=settings, checked_at=now, cache_identity=_market_context_cache_identity(settings),
        )
        leg = _market_legs(current).get(market)
        if (
            isinstance(leg, dict) and _aware_datetime(leg.get("observed_at")) == observed_at
            and leg.get("breadth_fingerprint") != fingerprint
            and _CACHE.get(f"attempted_{market}") != (observed_at, fingerprint)
        ):
            _CACHE[f"attempted_{market}"] = (observed_at, fingerprint)
            _CACHE["correction_pending"] = True


def _preserves_market_proof(
    current: dict[str, object], replacement: dict[str, object], checked_at: datetime,
) -> bool:
    legs = _market_legs(replacement)
    for market, old in _market_legs(current).items():
        new = legs.get(market)
        if not isinstance(new, dict) or not live_market_breadth_is_current(new, checked_at=checked_at):
            return False
        old_time = _aware_datetime(old.get("observed_at"))
        new_time = _aware_datetime(new.get("observed_at"))
        if not old_time or not new_time or new_time < old_time or not new.get("breadth_fingerprint"):
            return False
    return True


_IN_FLIGHT: dict[tuple[object, ...], int] = {}
_FLIGHT_LOCK = threading.Lock()


@contextmanager
def _claim_read(key: tuple[object, ...]) -> Iterator[bool]:
    # Never queue a price touch behind a speculative read. The losing reader
    # can use only still-valid cache evidence, or re-evaluate on a new quote.
    owner = threading.get_ident()
    with _FLIGHT_LOCK:
        active = _IN_FLIGHT.get(key)
        if active is None:
            _IN_FLIGHT[key] = owner
    try:
        yield active is None or active == owner
    finally:
        if active is None:
            with _FLIGHT_LOCK:
                _IN_FLIGHT.pop(key, None)


def load_live_market_regime_context(
    *, settings: Settings, now: datetime | None = None, correction_only: bool = False,
    prewarm: bool = False,
) -> dict[str, object]:
    with _claim_read(_market_context_cache_identity(settings)) as claimed:
        if not claimed:
            return load_cached_live_market_regime_context(settings=settings, now=now)
        return _read_or_fetch_market(
            settings=settings, now=now, correction_only=correction_only, prewarm=prewarm,
        )


def _read_or_fetch_market(
    *, settings: Settings, now: datetime | None, correction_only: bool, prewarm: bool,
) -> dict[str, object]:
    if not settings.market_context_enabled or not settings.market_context_base_url:
        return {}

    checked_at = now or datetime.now(UTC)
    cache_identity = _market_context_cache_identity(settings)
    with _CACHE_LOCK:
        current = _read_market_cache(
            settings=settings, checked_at=checked_at, cache_identity=cache_identity, require_all=True,
        )
        correcting = _CACHE.get("identity") == cache_identity and _CACHE.pop("correction_pending", False)
        refreshed = _CACHE.get("last_refresh_at")
        proactive = prewarm and (
            not isinstance(refreshed, datetime) or checked_at - refreshed >= _INDEX_REFRESH_INTERVAL
        )
        if not correcting and not proactive and (current is not None or correction_only):
            return current or {}
        if (correcting or prewarm) and current is None:
            current = _read_market_cache(
                settings=settings, checked_at=checked_at, cache_identity=cache_identity,
            )
        before_fetch = _CACHE.get("context")

    started = monotonic()
    timed_out = False
    try:
        payload = _fetch_market_snapshot(settings=settings)
        context = market_regime_context_from_market_snapshot(payload, fetched_at=checked_at)
    except (HTTPError, URLError, TimeoutError, OSError, ValueError, json.JSONDecodeError) as exc:
        timed_out = isinstance(exc, TimeoutError) or (
            isinstance(exc, URLError) and isinstance(exc.reason, TimeoutError)
        )
        kind = "timeout" if timed_out else type(exc).__name__
        LOGGER.warning("live_market_context_fetch_failed kind=%s", kind)
        context = {
            "market_context_status": "unavailable",
            "market_context_stale_reason": "market_snapshot_timeout" if timed_out else "market_snapshot_fetch_failed",
            "market_context_error": kind,
        }

    with _CACHE_LOCK:
        if (correcting or prewarm) and current is not None:
            # A missing, failed or older replacement must never erase a veto or extend its TTL.
            if _CACHE.get("context") is not before_fetch or not _preserves_market_proof(current, context, checked_at):
                return _read_market_cache(
                    settings=settings, checked_at=checked_at + timedelta(seconds=monotonic() - started),
                    cache_identity=cache_identity,
                ) or {"market_context_status": "unavailable", "market_regime_context": {}}
        # Other readers can refresh the cache while this request waits for Core.
        loaded_at = _CACHE.get("loaded_at")
        if (
            _CACHE.get("context") is not before_fetch
            and isinstance(loaded_at, datetime)
            and loaded_at >= checked_at
        ):
            return context
        if timed_out:
            # Refreshing a lagging peer must not discard a still-current market.
            # Preserve the original transport deadline, including time spent on I/O.
            fallback = _read_market_cache(
                settings=settings, checked_at=checked_at + timedelta(seconds=monotonic() - started),
                cache_identity=cache_identity, strength_window=True,
            )
            if fallback is not None:
                fallback["market_context_status"] = "partial"
                fallback["market_context_error"] = "timeout"
                _CACHE["context"] = dict(fallback)
                _CACHE["error"] = "timeout"
                _CACHE["last_refresh_at"] = checked_at
                return fallback
        # The early read may return the same conflicting observation. It can
        # update the evidence but must never postpone the scheduled refresh.
        if not correcting or current is None:
            _CACHE["loaded_at"] = checked_at
            _CACHE["last_refresh_at"] = checked_at
        _CACHE["context"] = dict(context)
        _CACHE["error"] = context.get("market_context_error")
        _CACHE["identity"] = cache_identity
    return context


def load_cached_live_market_regime_context(
    *,
    settings: Settings,
    now: datetime | None = None,
) -> dict[str, object]:
    """Read current cached market authority without performing network I/O.

    The broker's serialized final boundary must not make another provider call
    after its account/order locks.  Monitoring has already populated this
    cache; if that proof has aged out while the locked checks run, return an
    explicit unavailable snapshot so stale plan-day breadth/sector fields are
    removed by the merge and the configured live fail-closed policy applies.
    """

    checked_at = now or datetime.now(UTC)
    cache_identity = _market_context_cache_identity(settings)
    with _CACHE_LOCK:
        current = _read_market_cache(settings=settings, checked_at=checked_at, cache_identity=cache_identity)
        if current is not None:
            return current
    return {
        "market_context_status": "unavailable",
        "market_context_stale_reason": "final_boundary_cached_evidence_unavailable",
        "market_regime_context": {},
    }


def load_live_sector_regime_context(
    *,
    settings: Settings,
    symbol: str,
    source_market_date: date | str | None,
    now: datetime | None = None,
    before_submission: bool = False,
    prewarm: bool = False,
    identity_only: bool = False,
) -> dict[str, object]:
    """Load current-session sector performance plus verified sector identity.

    The identity can be used for account-crowding classification before the
    market opens.  Performance is exposed as ``sector_context`` only when Core
    proves a current-session projection.  Pending or unavailable responses
    therefore remove stale plan-day sector performance without throwing away a
    verified mapping that is still useful for exposure counting.
    """

    checked_at = _aware_checked_at(now or datetime.now(UTC))
    normalized_symbol = _normalize_symbol(symbol)
    normalized_source_date = _date_value(source_market_date)
    if not settings.market_context_enabled or not settings.market_context_base_url:
        return _unavailable_sector_context(
            symbol=normalized_symbol,
            source_market_date=normalized_source_date,
            fetched_at=checked_at,
            reason="live_sector_context_disabled",
        )
    if not normalized_symbol or normalized_source_date is None:
        return _unavailable_sector_context(
            symbol=normalized_symbol,
            source_market_date=normalized_source_date,
            fetched_at=checked_at,
            reason="live_sector_context_identity_missing",
        )

    cache_key = _sector_context_cache_key(
        settings=settings,
        symbol=normalized_symbol,
        source_market_date=normalized_source_date,
        identity_only=identity_only,
    )
    with _claim_read(cache_key) as claimed:
        if not claimed:
            return load_cached_live_sector_regime_context(
                settings=settings, symbol=normalized_symbol,
                source_market_date=normalized_source_date, now=checked_at,
                identity_only=identity_only,
            )
        return _read_or_fetch_sector(
            settings=settings, normalized_symbol=normalized_symbol,
            normalized_source_date=normalized_source_date, checked_at=checked_at,
            cache_key=cache_key, before_submission=before_submission, prewarm=prewarm,
            identity_only=identity_only,
        )


def _read_or_fetch_sector(
    *, settings: Settings, normalized_symbol: str, normalized_source_date: date,
    checked_at: datetime, cache_key: tuple[object, ...], before_submission: bool, prewarm: bool,
    identity_only: bool,
) -> dict[str, object]:
    cached = _load_cached_sector_context(
        settings=settings,
        cache_key=cache_key,
        checked_at=checked_at,
        timeout_recheck_after=(
            _SECTOR_SUBMISSION_TIMEOUT_RECHECK if before_submission or prewarm else _SECTOR_TIMEOUT_RECHECK
        ),
        prewarm=prewarm,
    )
    if cached is not None:
        fetched = _aware_datetime(cached.get("sector_context_fetched_at"))
        if (
            not prewarm or cached.get("sector_context_status") != "ready" or fetched is None
            or checked_at - fetched < timedelta(seconds=settings.market_context_cache_ttl_seconds * 0.75)
        ):
            return cached

    transient_error = timed_out = False
    try:
        payload = _fetch_live_sector_projection(
            settings=settings,
            symbol=normalized_symbol,
            source_market_date=normalized_source_date,
            identity_only=identity_only,
        )
        context = live_sector_regime_context_from_projection(
            payload,
            symbol=normalized_symbol,
            source_market_date=normalized_source_date,
            fetched_at=checked_at,
            identity_only=identity_only,
        )
    except (HTTPError, URLError, TimeoutError, OSError, ValueError, json.JSONDecodeError) as exc:
        timed_out = isinstance(exc, TimeoutError) or (
            isinstance(exc, URLError) and isinstance(exc.reason, TimeoutError)
        )
        transient_error = (
            exc.code in {408, 429, 500, 502, 503, 504} if isinstance(exc, HTTPError)
            else isinstance(exc, (OSError, URLError))
        )
        LOGGER.warning("live_sector_context_fetch_failed kind=%s", "timeout" if timed_out else type(exc).__name__)
        context = _unavailable_sector_context(
            symbol=normalized_symbol,
            source_market_date=normalized_source_date,
            fetched_at=checked_at,
            reason="live_sector_context_fetch_failed",
            error=str(exc),
        )

    if cached is not None:
        old = cached.get("sector_context")
        new = context.get("sector_context")
        observed = _aware_datetime(new.get("observed_at")) if isinstance(new, dict) else None
        prior = _aware_datetime(old.get("observed_at")) if isinstance(old, dict) else None
        if observed is None or prior is None or observed < prior:
            # A speculative failure cannot erase a valid veto or renew its deadline.
            return cached
    with _SECTOR_CACHE_LOCK:
        previous = _SECTOR_CACHE.get(cache_key, {})
        previous_at = previous.get("loaded_at")
        previous_context = previous.get("context")
        if isinstance(previous_at, datetime) and (
            previous_at > checked_at
            or (
                previous_at == checked_at
                and isinstance(previous_context, dict)
                and previous_context.get("sector_context_status") == "ready"
            )
        ):
            # A slower request cannot replace a newer result or a same-cycle success.
            return context
        transient = transient_error or context.get("sector_context_reason") in {
            "current_session_market_benchmark_unavailable",
            "current_session_sector_quote_coverage_below_threshold",
            "market_state_unavailable",
        }
        failures = previous.get("failures")
        continuing = (
            transient and isinstance(failures, int) and isinstance(previous_at, datetime)
            and timedelta(0) <= checked_at - previous_at < timedelta(seconds=settings.market_context_cache_ttl_seconds)
        )
        attempts = min(5, failures + 1) if continuing and isinstance(failures, int) else int(transient)
        _SECTOR_CACHE[cache_key] = {
            # Foreground readers get one early retry. Only the paced worker may continue.
            "failures": attempts,
            "timed_out": timed_out,
            "timeout_retry": "available" if attempts == 1 else None,
            "loaded_at": checked_at,
            "context": dict(context),
        }
    return context


def load_cached_live_sector_regime_context(
    *,
    settings: Settings,
    symbol: str,
    source_market_date: date | str | None,
    now: datetime | None = None,
    diagnostics: dict[str, object] | None = None,
    identity_only: bool = False,
) -> dict[str, object]:
    """Read current authority; optional original-cache diagnostics never authorize it."""

    if diagnostics is not None:
        diagnostics.clear()
    checked_at = _aware_checked_at(now or datetime.now(UTC))
    normalized_symbol = _normalize_symbol(symbol)
    normalized_source_date = _date_value(source_market_date)
    if not normalized_symbol or normalized_source_date is None:
        return _unavailable_sector_context(
            symbol=normalized_symbol,
            source_market_date=normalized_source_date,
            fetched_at=checked_at,
            reason="final_boundary_cached_sector_identity_missing",
        )
    cache_key = _sector_context_cache_key(
        settings=settings,
        symbol=normalized_symbol,
        source_market_date=normalized_source_date,
        identity_only=identity_only,
    )
    cached = _load_cached_sector_context(
        settings=settings,
        cache_key=cache_key,
        checked_at=checked_at,
        diagnostics=diagnostics,
    )
    if cached is not None:
        return cached
    return _unavailable_sector_context(
        symbol=normalized_symbol,
        source_market_date=normalized_source_date,
        fetched_at=checked_at,
        reason="final_boundary_cached_sector_evidence_unavailable",
    )


def live_sector_regime_context_from_projection(
    payload: dict[str, Any],
    *,
    symbol: str,
    source_market_date: date,
    fetched_at: datetime | None = None,
    identity_only: bool = False,
) -> dict[str, object]:
    fetched = _aware_checked_at(fetched_at or datetime.now(UTC))
    normalized_symbol = _normalize_symbol(symbol)
    base = _unavailable_sector_context(
        symbol=normalized_symbol,
        source_market_date=source_market_date,
        fetched_at=fetched,
        reason="live_sector_projection_invalid",
    )
    if payload.get("schema_version") != _LIVE_SECTOR_PROJECTION_SCHEMA_VERSION:
        base["sector_context_reason"] = "live_sector_projection_schema_invalid"
        return base
    status = str(payload.get("status") or "").strip().lower()
    classification = identity_only and status == "identity_only"
    if not classification and status not in {"ready", "pending_current_session", "unavailable"}:
        base["sector_context_reason"] = "live_sector_projection_status_invalid"
        return base
    if payload.get("source") != (_SECTOR_IDENTITY_SOURCE if classification else _LIVE_SECTOR_PROJECTION_SOURCE):
        base["sector_context_reason"] = "live_sector_projection_source_invalid"
        return base
    if _normalize_symbol(payload.get("symbol")) != normalized_symbol:
        base["sector_context_reason"] = "live_sector_projection_symbol_mismatch"
        return base
    if _date_value(payload.get("source_market_date")) != source_market_date:
        base["sector_context_reason"] = "live_sector_projection_mapping_date_mismatch"
        return base

    market = _normalized_market(payload.get("market"))
    market_date = _date_value(payload.get("market_date"))
    if classification and (
        market_date != fetched.astimezone(_KRX_TIMEZONE).date() or source_market_date > market_date
    ):
        base["sector_context_reason"] = "live_sector_projection_market_date_invalid"
        return base
    identity = _verified_live_sector_identity(
        payload.get("sector_identity"),
        expected_market=market,
        source_market_date=source_market_date,
    )
    base.update(
        {
            "sector_context_status": status,
            "sector_context_reason": _nonempty_text(payload.get("reason")),
            "sector_context_market_date": (
                market_date.isoformat() if market_date is not None else None
            ),
            "sector_context_missing_fields": _string_list(payload.get("missing_fields")),
        }
    )
    if identity is not None:
        base["sector_identity"] = identity
    elif classification:
        base["sector_context_status"] = "unavailable"
        base["sector_context_reason"] = "live_sector_projection_identity_unverified"

    if status != "ready":
        return base
    if market is None or market_date != fetched.astimezone(_KRX_TIMEZONE).date():
        base["sector_context_status"] = "unavailable"
        base["sector_context_reason"] = "live_sector_projection_market_date_invalid"
        return base
    if identity is None:
        base["sector_context_status"] = "unavailable"
        base["sector_context_reason"] = "live_sector_projection_identity_unverified"
        return base
    observed_at = _aware_datetime(payload.get("observed_at"))
    if (
        observed_at is None
        or observed_at.astimezone(_KRX_TIMEZONE).date() != market_date
        or not _market_observation_is_current(observed_at, checked_at=fetched)
    ):
        base["sector_context_status"] = "unavailable"
        base["sector_context_reason"] = "live_sector_projection_observation_stale"
        return base
    projection = payload.get("projection")
    cohort = payload.get("cohort")
    if not isinstance(projection, dict) or projection.get("status") != "ready":
        base["sector_context_status"] = "unavailable"
        base["sector_context_reason"] = "live_sector_projection_payload_invalid"
        return base
    relative_return = _finite_number(projection.get("relative_return_pct"))
    sector_return = _finite_number(projection.get("sector_return_pct"))
    benchmark_return = _finite_number(projection.get("benchmark_return_pct"))
    live_coverage = _finite_number(projection.get("live_market_cap_coverage_ratio"))
    if any(
        value is None
        for value in (relative_return, sector_return, benchmark_return, live_coverage)
    ):
        base["sector_context_status"] = "unavailable"
        base["sector_context_reason"] = "live_sector_projection_metrics_invalid"
        return base
    membership_sha = (
        cohort.get("membership_sha256") if isinstance(cohort, dict) else None
    )
    if not _sha256_text(membership_sha):
        base["sector_context_status"] = "unavailable"
        base["sector_context_reason"] = "live_sector_projection_cohort_unverified"
        return base

    sector_context: dict[str, object] = {
        "schema_version": _LIVE_SECTOR_PROJECTION_SCHEMA_VERSION,
        "source": _LIVE_SECTOR_CONTEXT_SOURCE,
        "symbol": normalized_symbol,
        "market": market,
        "market_date": market_date.isoformat(),
        "source_market_date": source_market_date.isoformat(),
        "observed_at": observed_at.isoformat(),
        "sector_name": identity["sector_name"],
        "sector_return_pct": projection.get("sector_return_pct"),
        "benchmark_return_pct": projection.get("benchmark_return_pct"),
        "relative_return_pct": projection.get("relative_return_pct"),
        "live_market_cap_coverage_ratio": projection.get(
            "live_market_cap_coverage_ratio"
        ),
        "cohort_membership_sha256": membership_sha,
        "sector_identity": identity,
    }
    base["sector_context"] = sector_context
    base["market_regime_context"] = {"sector_context": sector_context}
    return base


def merge_live_sector_regime_context(
    base_context: dict[str, object] | None,
    live_sector_context: dict[str, object] | None,
) -> dict[str, object]:
    """Replace sector authority without disturbing independently loaded breadth."""

    merged = dict(base_context) if isinstance(base_context, dict) else {}
    if not isinstance(live_sector_context, dict) or not live_sector_context:
        return merged
    regime = merged.get("market_regime_context")
    combined = dict(regime) if isinstance(regime, dict) else {}
    for key in ("sector_context", "sector", "sector_peer_context", "sector_peers_context"):
        merged.pop(key, None)
        combined.pop(key, None)
    for key, value in live_sector_context.items():
        if key.startswith("sector_context_") or key == "sector_identity":
            merged[key] = value
    current = live_sector_context.get("sector_context")
    if isinstance(current, dict) and live_sector_context.get("sector_context_status") == "ready":
        current_copy = dict(current)
        merged["sector_context"] = current_copy
        combined["sector_context"] = current_copy
    merged["market_regime_context"] = combined
    return merged


def enrich_account_context_with_live_sector_identity(
    *,
    settings: Settings,
    account_context: dict[str, object] | None,
    source_market_date: date | str | None,
    now: datetime | None = None,
    cached_only: bool = False,
) -> dict[str, object]:
    """Attach verified sector names to held and open-buy symbols.

    Missing account coverage or one missing identity is represented explicitly;
    callers must not reinterpret an incomplete mapping as zero sector exposure.
    """

    checked_at = _aware_checked_at(now or datetime.now(UTC))
    normalized_source_date = _date_value(source_market_date)
    enriched = copy.deepcopy(account_context) if isinstance(account_context, dict) else {}
    holdings = _dict_rows(enriched.get("holdings"))
    open_orders = _dict_rows(enriched.get("open_orders"))
    enriched["holdings"] = holdings
    enriched["open_orders"] = open_orders
    holdings_complete = enriched.get("holdings_complete") is True
    open_orders_complete = enriched.get("open_orders_complete") is True

    required_symbols: set[str] = set()
    for row in holdings:
        symbol = _normalize_symbol(row.get("symbol"))
        quantity = _finite_number(row.get("quantity"))
        if symbol and (quantity is None or quantity > 0):
            required_symbols.add(symbol)
    for row in open_orders:
        symbol = _normalize_symbol(row.get("symbol"))
        side = str(row.get("side") or "").strip().lower()
        remaining = _finite_number(
            row.get("remaining_quantity", row.get("quantity"))
        )
        if symbol and side == "buy" and (remaining is None or remaining > 0):
            required_symbols.add(symbol)

    identities: dict[str, dict[str, object]] = {}
    missing_symbols: list[str] = []
    if normalized_source_date is None or not settings.market_context_enabled or not settings.market_context_base_url:
        missing_symbols = sorted(required_symbols)
    else:
        loader = (
            load_cached_live_sector_regime_context
            if cached_only
            else load_live_sector_regime_context
        )
        for symbol in sorted(required_symbols):
            # A full projection can prove identity, never the reverse.
            context = load_cached_live_sector_regime_context(
                settings=settings,
                symbol=symbol,
                source_market_date=normalized_source_date,
                now=checked_at,
            )
            if "sector_identity" not in context:
                context = loader(
                    settings=settings, symbol=symbol, source_market_date=normalized_source_date,
                    now=checked_at, identity_only=True,
                )
            identity = context.get("sector_identity")
            if isinstance(identity, dict) and _nonempty_text(identity.get("sector_name")):
                identities[symbol] = dict(identity)
            else:
                missing_symbols.append(symbol)

    def attach(rows: list[dict[str, object]]) -> list[dict[str, object]]:
        result: list[dict[str, object]] = []
        for row in rows:
            updated = dict(row)
            identity = identities.get(_normalize_symbol(row.get("symbol")))
            if identity is not None:
                updated["sector_name"] = identity["sector_name"]
                updated["sector_identity"] = identity
            else:
                updated.pop("sector_name", None)
                updated.pop("sector", None)
                updated.pop("sector_identity", None)
            result.append(updated)
        return result

    enriched["holdings"] = attach(holdings)
    enriched["open_orders"] = attach(open_orders)
    mapping_complete = bool(
        normalized_source_date is not None
        and holdings_complete
        and open_orders_complete
        and not missing_symbols
    )
    enriched.update(
        {
            "sector_mapping_complete": mapping_complete,
            "sector_mapping_status": "ready" if mapping_complete else "incomplete",
            "sector_mapping_source": _LIVE_SECTOR_CONTEXT_SOURCE,
            "sector_mapping_source_market_date": (
                normalized_source_date.isoformat()
                if normalized_source_date is not None
                else None
            ),
            "sector_mapping_checked_at": checked_at.isoformat(),
            "sector_mapping_missing_symbols": sorted(set(missing_symbols)),
            "sector_mapping_required_symbol_count": len(required_symbols),
            "sector_mapping_resolved_symbol_count": len(identities),
            "holdings_complete": holdings_complete,
            "open_orders_complete": open_orders_complete,
        }
    )
    return enriched


def market_regime_account_context_from_snapshot(
    snapshot: BrokerAccountSnapshot,
) -> dict[str, object]:
    """Project only current broker truth needed by sector-crowding filters."""

    holdings = [
        {
            "symbol": holding.symbol,
            "quantity": holding.quantity,
        }
        for holding in snapshot.holdings
        if holding.quantity > 0
    ]
    open_orders = []
    for order in snapshot.open_orders:
        remaining_quantity = (
            order.remaining_quantity
            if order.remaining_quantity is not None
            else order.quantity
        )
        if remaining_quantity is None or remaining_quantity <= 0:
            continue
        open_orders.append(
            {
                "symbol": order.symbol,
                "side": order.side,
                "quantity": order.quantity,
                "remaining_quantity": remaining_quantity,
                "status": order.status,
            }
        )
    return {
        "available": True,
        "observed_at": snapshot.observed_at.isoformat(),
        "holdings_complete": snapshot.holdings_complete,
        "open_orders_complete": snapshot.open_orders_complete,
        "holdings": holdings,
        "open_orders": open_orders,
    }


def live_sector_context_is_current(
    sector: dict[str, object],
    *,
    checked_at: datetime,
) -> bool:
    if sector.get("source") != _LIVE_SECTOR_CONTEXT_SOURCE:
        return False
    market = _normalized_market(sector.get("market"))
    observed_at = _aware_datetime(sector.get("observed_at"))
    market_date = _date_value(sector.get("market_date"))
    if market is None or observed_at is None or market_date is None:
        return False
    if market_date != checked_at.astimezone(_KRX_TIMEZONE).date():
        return False
    return _market_observation_is_current(observed_at, checked_at=checked_at)


def live_market_breadth_is_current(
    breadth: dict[str, object],
    *,
    checked_at: datetime,
) -> bool:
    """Recheck Core breadth at the execution boundary, independent of fetch/cache age."""
    if checked_at.tzinfo is None or checked_at.utcoffset() is None:
        return False
    if breadth.get("source") != "kai-trading-core:/market/snapshot":
        return False
    market = _normalized_market(breadth.get("market"))
    if market is None:
        return False
    observed_at = _aware_datetime(breadth.get("observed_at"))
    if observed_at is None:
        return False
    observed_date = observed_at.astimezone(_KRX_TIMEZONE).date()
    if breadth.get("market_date") != observed_date.isoformat():
        return False
    return _market_observation_is_current(observed_at, checked_at=checked_at)


def _market_context_cache_identity(settings: Settings) -> tuple[str, str | None]:
    base_url = str(settings.market_context_base_url or "").rstrip("/")
    token = settings.market_context_bearer_token
    token_fingerprint = hashlib.sha256(token.encode("utf-8")).hexdigest() if token else None
    return base_url, token_fingerprint


def market_regime_context_from_market_snapshot(
    payload: dict[str, Any],
    *,
    fetched_at: datetime | None = None,
) -> dict[str, object]:
    fetched = fetched_at or datetime.now(UTC)
    status = str(payload.get("status") or "unavailable").strip().lower()
    # Daily FX fallback does not determine the freshness of KIS index evidence.
    if status in {"ready", "stale"} and payload.get("stale_reason") == "koreaexim_date_fallback_applied":
        status = "partial"
    context: dict[str, object] = {
        "market_context_status": status,
        "market_context_as_of": payload.get("as_of"),
        "market_context_fetched_at": fetched.isoformat(),
        "market_regime_context": {
            "source": "kai-trading-core:/market/snapshot",
            "markets": {},
        },
    }
    snapshot_is_authoritative = _snapshot_index_is_authoritative(
        payload=payload,
        status=status,
    )
    if payload.get("stale_reason"):
        reason_key = (
            "market_context_component_stale_reason"
            if snapshot_is_authoritative and status == "partial"
            else "market_context_stale_reason"
        )
        context[reason_key] = str(payload.get("stale_reason"))

    markets = payload.get("markets")
    if (
        not isinstance(markets, dict)
        or status not in _AUTHORITATIVE_MARKET_CONTEXT_STATUSES
        or not snapshot_is_authoritative
    ):
        return context

    regime_context = context["market_regime_context"]
    assert isinstance(regime_context, dict)
    by_market = regime_context["markets"]
    assert isinstance(by_market, dict)

    seen_market_keys: set[str] = set()
    ambiguous_market_keys: set[str] = set()
    for key, raw_market in markets.items():
        key_market = _normalized_market(key)
        if key_market is None:
            continue
        if key_market in seen_market_keys:
            ambiguous_market_keys.add(key_market)
            by_market.pop(key_market, None)
            continue
        seen_market_keys.add(key_market)
        if not isinstance(raw_market, dict):
            continue
        label_market = _normalized_market(raw_market.get("label"))
        if label_market != key_market:
            continue
        if "index_code" in raw_market and raw_market["index_code"] != KRX_MARKET_INDEX_CODES[key_market]:
            continue
        observed_at = _authoritative_market_observed_at(
            raw_market,
            fetched_at=fetched,
        )
        if observed_at is None:
            continue
        breadth = _market_breadth_from_snapshot_market(
            raw_market,
            market=key_market,
            observed_at=observed_at,
            checked_at=fetched,
        )
        if breadth is not None and key_market not in ambiguous_market_keys:
            by_market[key_market] = breadth
    return context


def _snapshot_index_is_authoritative(
    *,
    payload: dict[str, Any],
    status: str,
) -> bool:
    if status not in _AUTHORITATIVE_MARKET_CONTEXT_STATUSES:
        return False
    legs = payload.get("legs")
    index_leg = legs.get("index") if isinstance(legs, dict) else None
    if not isinstance(index_leg, dict):
        return False
    index_status = str(index_leg.get("status") or "").strip().lower()
    missing_fields = payload.get("missing_fields")
    if not isinstance(missing_fields, list):
        return False
    if any(not isinstance(field, str) or not field.strip() for field in missing_fields):
        return False
    normalized_missing_fields = {
        field.strip()
        for field in missing_fields
    }
    if not _snapshot_as_of_matches_provider_observations(payload):
        return False
    if status == "ready":
        return (
            not payload.get("stale_reason")
            and index_status == "ready"
            and not normalized_missing_fields
        )
    return (
        index_status in {"ready", "partial"}
        and normalized_missing_fields <= _OPTIONAL_MARKET_CONTEXT_MISSING_FIELDS
    )


def _snapshot_as_of_matches_provider_observations(payload: dict[str, Any]) -> bool:
    snapshot_as_of = _aware_datetime(payload.get("as_of"))
    markets = payload.get("markets")
    if snapshot_as_of is None or not isinstance(markets, dict):
        return False
    provider_observations = [
        observed_at
        for raw_market in markets.values()
        if isinstance(raw_market, dict)
        and (
            observed_at := _aware_datetime(raw_market.get("provider_observed_at"))
        )
        is not None
    ]
    return bool(provider_observations) and snapshot_as_of == max(provider_observations)


def merge_live_market_regime_context(
    base_context: dict[str, object] | None,
    live_context: dict[str, object] | None,
) -> dict[str, object]:
    merged = copy.deepcopy(base_context) if isinstance(base_context, dict) else {}
    if not isinstance(live_context, dict) or not live_context:
        return merged

    live_status = str(live_context.get("market_context_status") or "").strip().lower()
    live_regime = live_context.get("market_regime_context")
    if isinstance(live_regime, dict):
        existing = merged.get("market_regime_context")
        combined = dict(existing) if isinstance(existing, dict) else {}
        # A fetched live snapshot replaces execution-time market authority.
        # Never carry a plan-day sector judgment through merely because the
        # current provider does not publish a sector update.
        for key in ("sector_context", "sector", "sector_peer_context", "sector_peers_context"):
            combined.pop(key, None)
        for key, value in live_regime.items():
            if key in {
                "markets",
                "source",
                "sector_context",
                "sector",
                "sector_peer_context",
                "sector_peers_context",
            }:
                combined[key] = value
            elif key == "market_breadth":
                continue
            else:
                combined.setdefault(key, value)
        merged["market_regime_context"] = combined

    for key in (
        "sector_context",
        "sector_peer_context",
        "sector_peers_context",
        "market_relative_context",
        "decider_flow_short_sector_context",
    ):
        merged.pop(key, None)
    merged.pop("market_context_error", None)
    for key, value in live_context.items():
        if key in {"market_regime_context", "market_breadth"}:
            continue
        if key.startswith("market_context_") or key in {
            "sector_context",
            "sector_peer_context",
            "sector_peers_context",
            "market_relative_context",
            "decider_flow_short_sector_context",
        }:
            merged[key] = value
        else:
            merged.setdefault(key, value)

    combined_regime = merged.get("market_regime_context")
    if not isinstance(combined_regime, dict):
        combined_regime = {}
        merged["market_regime_context"] = combined_regime

    status_is_authoritative = (
        not live_status
        or live_status in _AUTHORITATIVE_MARKET_CONTEXT_STATUSES
    )
    if not status_is_authoritative or live_context.get("market_context_stale_reason"):
        merged.pop("market_breadth", None)
        combined_regime.pop("market_breadth", None)
        return merged

    if live_status in _AUTHORITATIVE_MARKET_CONTEXT_STATUSES:
        merged.pop("market_context_stale_reason", None)
    selected_breadth = _select_market_breadth(
        base_context=merged,
        live_context=live_context,
    )
    if selected_breadth is None:
        merged.pop("market_breadth", None)
        combined_regime.pop("market_breadth", None)
        if live_context.get("market_context_error") == "timeout":
            merged["market_context_stale_reason"] = "market_snapshot_timeout"
    else:
        merged["market_breadth"] = selected_breadth
        combined_regime["market_breadth"] = selected_breadth
    return merged


def _fetch_market_snapshot(*, settings: Settings) -> dict[str, Any]:
    base_url = str(settings.market_context_base_url or "").rstrip("/")
    if not base_url:
        raise ValueError("market_context_base_url is required")
    request = Request(
        f"{base_url}/market/snapshot",
        headers=_request_headers(settings),
        method="GET",
    )
    with urlopen(request, timeout=float(settings.market_context_timeout_seconds)) as response:
        body = response.read()
    decoded = json.loads(body.decode("utf-8"))
    if not isinstance(decoded, dict):
        raise ValueError("market snapshot response must be a JSON object")
    return decoded


def _fetch_live_sector_projection(
    *,
    settings: Settings,
    symbol: str,
    source_market_date: date,
    identity_only: bool = False,
) -> dict[str, Any]:
    base_url = str(settings.market_context_base_url or "").rstrip("/")
    if not base_url:
        raise ValueError("market_context_base_url is required")
    params = {"symbol": symbol, "source_market_date": source_market_date.isoformat()}
    if identity_only:
        params["identity_only"] = "true"
    query = urlencode(params)
    request = Request(
        f"{base_url}/market/live-sector-projection?{query}",
        headers=_request_headers(settings),
        method="GET",
    )
    with urlopen(request, timeout=float(settings.market_context_timeout_seconds)) as response:
        body = response.read()
    decoded = json.loads(body.decode("utf-8"))
    if not isinstance(decoded, dict):
        raise ValueError("live sector projection response must be a JSON object")
    return decoded


def _sector_context_cache_key(
    *,
    settings: Settings,
    symbol: str,
    source_market_date: date,
    identity_only: bool,
) -> tuple[object, ...]:
    return (
        *_market_context_cache_identity(settings),
        symbol,
        source_market_date.isoformat(),
        identity_only,
    )


def _load_cached_sector_context(
    *,
    settings: Settings,
    cache_key: tuple[object, ...],
    checked_at: datetime,
    diagnostics: dict[str, object] | None = None,
    timeout_recheck_after: timedelta | None = None,
    prewarm: bool = False,
) -> dict[str, object] | None:
    with _SECTOR_CACHE_LOCK:
        entry = _SECTOR_CACHE.get(cache_key)
        if not isinstance(entry, dict):
            return None
        loaded_at = entry.get("loaded_at")
        context = entry.get("context")
        if diagnostics is not None:
            try:
                raw_context = context if isinstance(context, dict) else {}
                raw_sector = raw_context.get("sector_context")
                raw_sector = raw_sector if isinstance(raw_sector, dict) else {}
                # fetched_at/loaded_at retain the original pre-HTTP checked_at,
                # not a post-response wire receipt or this read's clock.
                fields = {
                    "sector_context_fetched_at": raw_context.get("sector_context_fetched_at"),
                    "sector_cache_loaded_at": loaded_at,
                    "sector_cached_context_status": raw_context.get("sector_context_status"),
                    "sector_observed_at": raw_sector.get("observed_at"),
                    "sector_source": raw_sector.get("source"),
                    "sector_market_date": raw_sector.get("market_date"),
                }
                diagnostics.update({
                    key: value.isoformat() if isinstance(value, datetime) else value if isinstance(value, str) else None
                    for key, value in fields.items()
                })
            except Exception:
                diagnostics["sector_cache_diagnostics_error"] = True
        if not isinstance(loaded_at, datetime) or not isinstance(context, dict):
            return None
        age = checked_at - loaded_at
        ttl = timedelta(seconds=int(settings.market_context_cache_ttl_seconds))
        if diagnostics is not None:
            try:
                diagnostics.update({
                    "sector_cache_age_seconds": age.total_seconds(),
                    "sector_cache_max_age_seconds": ttl.total_seconds(),
                })
            except Exception:
                diagnostics["sector_cache_diagnostics_error"] = True
        if age < timedelta(0) or age >= ttl:
            return None
        failures = entry.get("failures")
        if prewarm and isinstance(failures, int) and failures >= 2:
            cap = _SECTOR_BUILD_RECHECK_CAP_SECONDS if entry.get("timed_out") else 60
            if age >= timedelta(seconds=min(cap, 5 * 2 ** (failures - 1))):
                return None
        # Core can finish a projection after our HTTP timeout. Let a later pre-lock
        # read join that work or pick up its cache. Locked reads remain cache-only.
        if (
            timeout_recheck_after is not None
            and entry.get("timeout_retry") == "available"
            and age >= timeout_recheck_after
        ):
            # Ordinary reads and pre-submit checks share one attempt across concurrent callers.
            entry["timeout_retry"] = "claimed"
            return None
        status = str(context.get("sector_context_status") or "").strip().lower()
        if status == "ready":
            sector = context.get("sector_context")
            if not isinstance(sector, dict) or not live_sector_context_is_current(
                sector,
                checked_at=checked_at,
            ):
                return None
        else:
            market_date = _date_value(context.get("sector_context_market_date"))
            if (
                market_date is not None
                and market_date != checked_at.astimezone(_KRX_TIMEZONE).date()
            ):
                return None
        return copy.deepcopy(context)


def _unavailable_sector_context(
    *,
    symbol: str,
    source_market_date: date | None,
    fetched_at: datetime,
    reason: str,
    error: str | None = None,
) -> dict[str, object]:
    context: dict[str, object] = {
        "sector_context_status": "unavailable",
        "sector_context_reason": reason,
        "sector_context_symbol": symbol or None,
        "sector_context_source_market_date": (
            source_market_date.isoformat() if source_market_date is not None else None
        ),
        "sector_context_market_date": None,
        "sector_context_fetched_at": fetched_at.isoformat(),
        "sector_context_missing_fields": [],
        "market_regime_context": {},
    }
    if error:
        context["sector_context_error"] = error
    return context


def _verified_live_sector_identity(
    value: object,
    *,
    expected_market: str | None,
    source_market_date: date,
) -> dict[str, object] | None:
    if not isinstance(value, dict) or expected_market is None:
        return None
    sector_name = _nonempty_text(value.get("sector_name"))
    if (
        value.get("status") != "available"
        or not sector_name
        or _normalized_market(value.get("market")) != expected_market
        or _date_value(value.get("mapping_date")) != source_market_date
        or value.get("mapping_source") != "pykrx"
        or value.get("universe_market_complete") is not True
        or _nonnegative_int(value.get("universe_reference_count")) in {None, 0}
        or not _sha256_text(value.get("universe_reference_sha256"))
        or value.get("universe_reference_source") != "pykrx_market_ticker_list"
    ):
        return None
    return copy.deepcopy(value)


def _aware_checked_at(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    return value.astimezone(UTC)


def _date_value(value: object) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str) and value.strip():
        try:
            return date.fromisoformat(value.strip()[:10])
        except ValueError:
            return None
    return None


def _normalize_symbol(value: object) -> str:
    text = str(value or "").strip().upper()
    return text.zfill(6) if text.isdigit() else text


def _nonempty_text(value: object) -> str | None:
    text = str(value or "").strip()
    return text or None


def _sha256_text(value: object) -> bool:
    return bool(
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _finite_number(value: object) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return parsed if parsed.is_finite() else None


def _string_list(value: object) -> list[str]:
    if not isinstance(value, list):
        return []
    return [item.strip() for item in value if isinstance(item, str) and item.strip()]


def _dict_rows(value: object) -> list[dict[str, object]]:
    if not isinstance(value, list):
        return []
    return [dict(row) for row in value if isinstance(row, dict)]


def _request_headers(settings: Settings) -> dict[str, str]:
    headers = {"Accept": "application/json"}
    token = settings.market_context_bearer_token
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


def _market_breadth_from_snapshot_market(
    raw_market: dict[str, Any],
    *,
    market: str,
    observed_at: datetime,
    checked_at: datetime,
) -> dict[str, object] | None:
    verified_counts = _verified_market_breadth_counts(
        raw_market,
        observed_at=observed_at,
        checked_at=checked_at,
    )
    if verified_counts is None:
        return None
    up_count, down_count, unchanged, total, raw_buckets, semantics, count_proof = verified_counts
    breadth: dict[str, object] = {
        "market": market,
        "market_date": observed_at.astimezone(_KRX_TIMEZONE).date().isoformat(),
        "observed_at": observed_at.isoformat(),
        "source": "kai-trading-core:/market/snapshot",
        "up_count": up_count,
        "down_count": down_count,
        "flat_count": unchanged,
        "market_symbol_count": total,
        "raw_buckets": raw_buckets,
        "limit_bucket_semantics": semantics,
        "index_change_percent": raw_market.get("change_percent"),
        "foreign_net_value": raw_market.get("foreign_net_value"),
        "institution_net_value": raw_market.get("institution_net_value"),
        **count_proof,
    }
    if count_proof:
        breadth["up_ratio"] = str(Decimal(up_count) / Decimal(total))
        if down_count > 0:
            breadth["advance_decline_ratio"] = str(Decimal(up_count) / Decimal(down_count))
    else:
        breadth["up_ratio"] = f"{up_count / total:.6f}"
        if down_count > 0:
            breadth["advance_decline_ratio"] = f"{up_count / down_count:.6f}"
    raw_intraday = raw_market.get('intraday_context')
    completeness = raw_market.get('breadth_completeness')
    if isinstance(raw_intraday, dict) and isinstance(completeness, dict):
        # Use the exact observed count fraction for the optional trend contract.
        validation_breadth = {**breadth, 'up_ratio': str(Decimal(up_count) / Decimal(total))}
        validation_breadth.setdefault('expected_universe', completeness.get('expected_universe'))
        intraday = validated_krx_intraday_context(
            raw_intraday, breadth=validation_breadth,
            index_value=raw_market.get('value'), checked_at=checked_at,
        )
        if intraday is not None:
            breadth['intraday_context'] = intraday
    breadth['breadth_fingerprint'] = market_breadth_material_fingerprint(
        market=str(breadth.get('market')), observed_at=observed_at, breadth=breadth,
    )
    return breadth


def _verified_market_breadth_counts(
    raw_market: dict[str, Any],
    *,
    observed_at: datetime,
    checked_at: datetime,
) -> tuple[int, int, int, int, dict[str, int], str, dict[str, object]] | None:
    raw_payload = raw_market.get("breadth_raw_buckets")
    completeness = raw_market.get("breadth_completeness")
    if not isinstance(raw_payload, dict) or not isinstance(completeness, dict):
        return None
    status = str(completeness.get("status") or "").strip().lower()
    if status not in {"verified", "bounded"}:
        return None

    raw_buckets: dict[str, int] = {}
    for name in _MARKET_BREADTH_BUCKET_NAMES:
        market_value = _nonnegative_int(raw_market.get(name))
        raw_value = _nonnegative_int(raw_payload.get(name))
        if market_value is None or raw_value is None or market_value != raw_value:
            return None
        raw_buckets[name] = market_value

    expected_count = _nonnegative_int(completeness.get("expected_symbol_count"))
    observed_count = _nonnegative_int(completeness.get("observed_symbol_count"))
    semantics = str(completeness.get("limit_bucket_semantics") or "").strip().lower()
    if (
        expected_count is None
        or expected_count < _MARKET_BREADTH_MIN_SYMBOL_COUNT
        or observed_count is None
        or observed_count < _MARKET_BREADTH_MIN_SYMBOL_COUNT
        or observed_count > expected_count
        or semantics not in _MARKET_BREADTH_LIMIT_BUCKET_SEMANTICS
    ):
        return None

    directional_count = (
        raw_buckets["advancers"]
        + raw_buckets["unchanged"]
        + raw_buckets["decliners"]
    )
    five_bucket_count = sum(raw_buckets.values())
    calculated_count = (
        directional_count
        if semantics == "included_in_direction_counts"
        else five_bucket_count
    )
    if calculated_count != observed_count:
        return None

    expected_universe = completeness.get("expected_universe")
    if not _expected_universe_is_verified(
        expected_universe,
        expected_count=expected_count,
        observed_at=observed_at,
    ):
        return None

    count_proof: dict[str, object] = {}
    if (
        status == "bounded"
        or completeness.get("risk_count_basis") is not None
        or completeness.get("master_count_relation") is not None
        or completeness.get("verification_basis") is not None
    ):
        completed_at = _aware_datetime(expected_universe.get("completed_at"))
        if (
            completed_at is None
            or completed_at.astimezone(_KRX_TIMEZONE).date()
            != observed_at.astimezone(_KRX_TIMEZONE).date()
            or completed_at > checked_at
            or completeness.get("verification_basis")
            != "kis_directional_buckets_with_same_date_completed_master_upper_bound"
            or completeness.get("master_count_relation") != "upper_bound"
            or expected_universe.get("relation_to_observed_count") != "upper_bound"
            or semantics != "included_in_direction_counts"
            or raw_buckets["upper_limit_count"] > raw_buckets["advancers"]
            or raw_buckets["lower_limit_count"] > raw_buckets["decliners"]
            or any(
                type(value) is not int
                for value in (
                    completeness.get("expected_symbol_count"),
                    completeness.get("observed_symbol_count"),
                    expected_universe.get("symbol_count"),
                    *(raw_payload.get(name) for name in _MARKET_BREADTH_BUCKET_NAMES),
                    *(raw_market.get(name) for name in _MARKET_BREADTH_BUCKET_NAMES),
                )
            )
        ):
            return None
        coverage_ratio = completeness.get("coverage_ratio")
        if (
            isinstance(coverage_ratio, bool)
            or not isinstance(coverage_ratio, (int, float))
            or coverage_ratio != round(observed_count / expected_count, 6)
        ):
            return None
        unobserved_count = expected_count - observed_count
        unobserved_proof = completeness.get("unobserved_symbol_count")
        risk_count_basis = completeness.get("risk_count_basis")
        if status == "bounded" and (unobserved_count == 0 or risk_count_basis is None):
            return None
        if risk_count_basis is not None and (
            risk_count_basis != "observed_only"
            or unobserved_proof is None
            or (status == "verified" and unobserved_count != 0)
        ):
            return None
        if unobserved_proof is not None and (
            type(unobserved_proof) is not int or unobserved_proof != unobserved_count
        ):
            return None
        count_proof = {
            "breadth_completeness_status": status,
            "expected_symbol_count": expected_count,
            "observed_symbol_count": observed_count,
            "unobserved_symbol_count": unobserved_count,
            "coverage_ratio": coverage_ratio,
            "verification_basis": completeness["verification_basis"],
            "master_count_relation": "upper_bound",
            "expected_universe": dict(expected_universe),
            "risk_count_basis": "observed_only",
        }
    elif observed_count != expected_count:
        return None

    if semantics == "disjoint_from_direction_counts":
        up_count = raw_buckets["upper_limit_count"] + raw_buckets["advancers"]
        down_count = raw_buckets["decliners"] + raw_buckets["lower_limit_count"]
    else:
        up_count = raw_buckets["advancers"]
        down_count = raw_buckets["decliners"]
    # Master coverage is audit evidence. Only observed directions contribute to risk.
    return (
        up_count,
        down_count,
        raw_buckets["unchanged"],
        observed_count,
        raw_buckets,
        semantics,
        count_proof,
    )


def _expected_universe_is_verified(
    value: object,
    *,
    expected_count: int,
    observed_at: datetime,
) -> bool:
    if not isinstance(value, dict) or value.get("provider") != "kis_master":
        return False
    if value.get("market_date") != observed_at.astimezone(_KRX_TIMEZONE).date().isoformat():
        return False
    if _nonnegative_int(value.get("symbol_count")) != expected_count:
        return False
    completed_at = _aware_datetime(value.get("completed_at"))
    if completed_at is None:
        return False
    membership_sha256 = value.get("membership_sha256")
    return bool(
        isinstance(membership_sha256, str)
        and len(membership_sha256) == 64
        and all(character in "0123456789abcdef" for character in membership_sha256)
    )


def _aware_datetime(value: object) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed


def _authoritative_market_observed_at(
    raw_market: dict[str, Any],
    *,
    fetched_at: datetime,
) -> datetime | None:
    if fetched_at.tzinfo is None or fetched_at.utcoffset() is None:
        return None

    index_leg = raw_market.get("index_leg")
    if not isinstance(index_leg, dict):
        return None
    if str(index_leg.get("status") or "").strip().lower() != "ready":
        return None
    if index_leg.get("observation_source") != _MARKET_INDEX_OBSERVATION_SOURCE:
        return None

    observed_at = _aware_datetime(raw_market.get("provider_observed_at"))
    index_observed_at = _aware_datetime(index_leg.get("provider_observed_at"))
    if observed_at is None or index_observed_at is None or observed_at != index_observed_at:
        return None

    observed_local = observed_at.astimezone(_KRX_TIMEZONE)
    observed_date = observed_local.date()
    observed_time = observed_local.time().replace(tzinfo=None)
    if raw_market.get("provider_business_date") != observed_date.isoformat():
        return None
    if raw_market.get("provider_session_time") != observed_time.strftime("%H:%M:%S"):
        return None
    if not _market_observation_is_current(observed_at, checked_at=fetched_at):
        return None
    return observed_at


def _read_market_cache(
    *,
    settings: Settings,
    cache_identity: tuple[str, str | None],
    checked_at: datetime,
    require_all: bool = False,
    strength_window: bool = False,
) -> dict[str, object] | None:
    """Refresh expired legs on normal reads, retain fresh peers at the no-I/O boundary."""
    loaded_at = _CACHE.get("loaded_at")
    context = _CACHE.get("context")
    if (
        not settings.market_context_enabled
        or not settings.market_context_base_url
        or _CACHE.get("identity") != cache_identity
        or not isinstance(loaded_at, datetime)
        or not isinstance(context, dict)
    ):
        return None
    age = checked_at - loaded_at
    if not timedelta(0) <= age < timedelta(seconds=settings.market_context_cache_ttl_seconds):
        return None
    regime = context.get("market_regime_context")
    if not isinstance(regime, dict):
        return None
    markets = regime.get("markets")
    if not isinstance(markets, dict) or not markets:
        return None
    # An exchange minute bar can already be nearly a minute old when received.
    refreshed = _CACHE.get("last_refresh_at")
    if (
        require_all
        and settings.watch_buy_krx_stock_strength_enabled
        and isinstance(refreshed, datetime)
        and checked_at - refreshed >= _INDEX_REFRESH_INTERVAL
    ):
        if not KRX_MARKET_INDEX_CODES.keys() <= markets.keys():
            return None
        strength_window = True
    if context.get("market_context_error") == "timeout":
        strength_window = True
    current = {
        market: breadth
        for market, breadth in markets.items()
        if isinstance(breadth, dict)
        and breadth.get("market") == market
        and live_market_breadth_is_current(breadth, checked_at=checked_at)
        and (
            not strength_window
            or (
                (observed := _aware_datetime(breadth.get("observed_at"))) is not None
                and checked_at - observed <= _STRENGTH_INDEX_WINDOW
            )
        )
    }
    if not current or (require_all and len(current) != len(markets)):
        return None
    return {**context, "market_regime_context": {**regime, "markets": current}}


def _market_observation_is_current(
    observed_at: datetime,
    *,
    checked_at: datetime,
) -> bool:
    if checked_at.tzinfo is None or checked_at.utcoffset() is None:
        return False
    observed_local = observed_at.astimezone(_KRX_TIMEZONE)
    checked_local = checked_at.astimezone(_KRX_TIMEZONE)
    observed_date = observed_local.date()
    observed_time = observed_local.time().replace(tzinfo=None)
    if observed_date != checked_local.date() or observed_date.weekday() >= 5:
        return False
    if not _KRX_REGULAR_SESSION_OPEN <= observed_time <= _KRX_REGULAR_SESSION_CLOSE:
        return False
    age_seconds = (checked_at.astimezone(UTC) - observed_at.astimezone(UTC)).total_seconds()
    return (
        age_seconds >= -_MARKET_SNAPSHOT_MAX_FUTURE_SKEW_SECONDS
        and age_seconds <= _MARKET_PROVIDER_OBSERVATION_MAX_AGE_SECONDS
    )


def _select_market_breadth(
    *,
    base_context: dict[str, object],
    live_context: dict[str, object],
) -> dict[str, object] | None:
    live_regime = live_context.get("market_regime_context")
    markets = live_regime.get("markets") if isinstance(live_regime, dict) else None
    normalized_markets = {
        str(key).strip().upper(): value
        for key, value in markets.items()
        if isinstance(value, dict)
    } if isinstance(markets, dict) else {}
    target_markets = _target_markets(base_context)
    if len(target_markets) > 1:
        return None
    target_market = next(iter(target_markets), None)
    if target_market is not None:
        selected = normalized_markets.get(target_market)
        if isinstance(selected, dict):
            return dict(selected)
        fallback = live_context.get("market_breadth")
        if isinstance(fallback, dict) and _normalized_market(fallback.get("market")) == target_market:
            return dict(fallback)
        return None
    if "decider_handoff_context" in base_context or live_context.get("market_context_error") == "timeout":
        return None
    if len(normalized_markets) == 1:
        return dict(next(iter(normalized_markets.values())))
    fallback = live_context.get("market_breadth")
    return dict(fallback) if isinstance(fallback, dict) else None


def _target_market(context: dict[str, object]) -> str | None:
    markets = _target_markets(context)
    return next(iter(markets)) if len(markets) == 1 else None


def market_regime_target_market(
    context: dict[str, object] | None,
) -> str | None:
    """Return one unambiguous KOSPI/KOSDAQ identity from persisted context."""

    return _target_market(context) if isinstance(context, dict) else None


def _target_markets(context: dict[str, object]) -> set[str]:
    candidates: list[object] = [context.get("market")]
    breadth = context.get("market_breadth")
    if isinstance(breadth, dict):
        candidates.append(breadth.get("market"))
    regime = context.get("market_regime_context")
    if isinstance(regime, dict):
        candidates.append(regime.get("market"))
        regime_breadth = regime.get("market_breadth")
        if isinstance(regime_breadth, dict):
            candidates.append(regime_breadth.get("market"))
    handoff = context.get("decider_handoff_context")
    handoff_regime = handoff.get("market_regime_context") if isinstance(handoff, dict) else None
    if isinstance(handoff_regime, dict):
        candidates.append(handoff_regime.get("market"))
        handoff_breadth = handoff_regime.get("market_breadth")
        if isinstance(handoff_breadth, dict):
            candidates.append(handoff_breadth.get("market"))
    return {
        normalized
        for candidate in candidates
        if (normalized := _normalized_market(candidate)) is not None
    }


def _normalized_market(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    market = value.strip().upper()
    return market if market in KRX_MARKET_INDEX_CODES else None


def _nonnegative_int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value
