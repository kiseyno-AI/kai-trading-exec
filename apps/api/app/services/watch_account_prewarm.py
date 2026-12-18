"""One-use domestic account evidence for watch sizing, never for submission."""

from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from threading import Condition
from time import monotonic
from typing import Iterator
from weakref import ref

from app.broker.base import BrokerAccountSnapshot, BrokerAdapter, BrokerAdapterError
from app.broker.kis import KIS_TIMEZONE, KisBrokerAdapter
from app.broker.kis_token_cache import KISTokenCacheError
from app.broker.kis_token_coordinator import build_kis_token_cache_store, read_shared_kis_token_status
from app.core.config import Settings


@dataclass
class _State:
    # App and guarded adapters share one frozen Settings. Labels can survive account changes.
    owner: ref[Settings] | None = None
    mutations: int = 0
    loading: bool = False
    started: float = 0.0
    next_try: float = 0.0
    interval: float = 10.0
    prepared: tuple[str, BrokerAccountSnapshot] | None = field(default=None, repr=False)


_state = _State()
_changed = Condition()


def invalidate_watch_account() -> None:
    with _changed:
        _state.owner = None
        _state.prepared = None
        _changed.notify_all()


@contextmanager
def changing_watch_account() -> Iterator[None]:
    """Discard evidence spanning any domestic POST, including an ambiguous result."""
    with _changed:
        _state.mutations += 1
        invalidate_watch_account()
    try:
        yield
    finally:
        with _changed:
            _state.mutations -= 1


def _eligible(settings: Settings, adapter: BrokerAdapter) -> bool:
    return bool(
        settings.runtime_mode == "live" and settings.runtime_broker_provider == "kis"
        and settings.watch_buy_liquidity_policy == "order_relative_v1"
        and settings.kis_account_number and settings.kis_account_product_code
        and isinstance(adapter, KisBrokerAdapter) and adapter.settings is settings
    )


def _fresh(settings: Settings, snapshot: BrokerAccountSnapshot) -> bool:
    now = datetime.now(UTC)
    at = snapshot.observed_at  # KIS timestamps this before the first page.
    limit = min(10, settings.exec_agent_max_account_snapshot_age_seconds)
    return bool(
        0 <= monotonic() - _state.started <= limit
        and at is not None and at.tzinfo is not None and at.utcoffset() is not None
        and timedelta(0) <= now - at <= timedelta(seconds=limit)
        and now.astimezone(KIS_TIMEZONE).date() == at.astimezone(KIS_TIMEZONE).date()
        and snapshot.holdings_complete and snapshot.open_orders_complete
        and snapshot.payload.get("open_orders_error") is None
        and snapshot.available_cash is not None and snapshot.available_cash.is_finite()
        and snapshot.buying_power is not None and snapshot.buying_power.is_finite()
    )


def prewarm_watch_account(*, settings: Settings, adapter: BrokerAdapter) -> bool:
    """Use an active shared token only. Never authenticate or reserve an order."""
    if not _eligible(settings, adapter):
        return False
    with _changed:
        started = monotonic()
        if _state.loading or _state.mutations or started < _state.next_try:
            return False
        _state.started = started
        _state.owner = ref(settings)
        _state.prepared = None
        _state.loading = True
    succeeded = False
    try:
        token = build_kis_token_cache_store(settings).load_token()
        if token is None:
            return False
        status = read_shared_kis_token_status(settings)
        if status.status != "active" or token.generation != status.generation:
            return False
        with _changed:
            if _state.owner is None:
                return False
        snapshot = adapter.get_account_snapshot(token.access_token, exchange="KRX")
        with _changed:
            if _state.owner is not None and _fresh(settings, snapshot):
                _state.prepared = (token.generation, snapshot)
                succeeded = True
        return succeeded
    except (BrokerAdapterError, KISTokenCacheError, OSError):
        return False
    finally:
        with _changed:
            _state.loading = False
            if succeeded or _state.owner is None:
                _state.interval = 10.0
                _state.next_try = started + _state.interval
            else:
                _state.next_try = monotonic() + _state.interval
                _state.interval = min(60.0, _state.interval * 2)
            _changed.notify_all()


def take_watch_account(*, settings: Settings, adapter: BrokerAdapter) -> BrokerAccountSnapshot | None:
    if not _eligible(settings, adapter):
        return None
    with _changed:
        if _state.owner is None or _state.owner() is not settings:
            return None
        # One ledger interval plus network slack. Never queue behind a stalled refresh.
        if not _changed.wait_for(lambda: not _state.loading or _state.owner is None, timeout=1.3):
            invalidate_watch_account()
            return None
        prepared = _state.prepared
        started = _state.started
        if prepared is None or _state.owner is None or _state.owner() is not settings:
            return None
        _state.prepared = None
    try:
        status = read_shared_kis_token_status(settings)
    except (BrokerAdapterError, OSError):
        return None
    with _changed:
        if (
            _state.owner is None or started != _state.started
            or status.status != "active" or status.generation != prepared[0]
        ):
            return None
        return prepared[1] if _fresh(settings, prepared[1]) else None
