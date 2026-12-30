"""Read-only diagnostics for the separate live KIS ETF account."""

import os
import re
import stat
from datetime import UTC, datetime
from pathlib import Path

from app.broker import kis
from app.broker.base import BrokerAdapterError
from app.broker.kis_token_cache import CachedKISTokenRevocation, KISTokenCacheError
from app.broker.kis_token_coordinator import (
    build_kis_token_cache_store,
    read_shared_kis_token_status,
)
from app.core.config import Settings
from app.services.position_identity import (
    PositionIdentityConflictError,
    build_position_identity,
)


class _Blocked(ValueError):
    """Only fixed, non-sensitive reason codes may reach the operator."""


_FIELDS = {
    "KAI_EXEC_KIS_APP_KEY": "kis_app_key",
    "KAI_EXEC_KIS_APP_SECRET": "kis_app_secret",
    "KAI_EXEC_KIS_ACCOUNT_NUMBER": "kis_account_number",
    "KAI_EXEC_KIS_ACCOUNT_PRODUCT_CODE": "kis_account_product_code",
    "KAI_EXEC_EXECUTION_POSITION_ACCOUNT_SCOPE": "execution_position_account_scope",
}


def _private_values(path: Path) -> dict[str, str]:
    if not path.is_absolute() or ".." in path.parts:
        raise _Blocked("etf_env_unsafe")
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    directory = os.open(path.anchor, flags | os.O_DIRECTORY)
    try:
        for name in path.parent.parts[1:]:
            child = os.open(name, flags | os.O_DIRECTORY, dir_fd=directory)
            os.close(directory)
            directory = child
        parent = os.fstat(directory)
        if parent.st_uid != os.getuid() or parent.st_mode & 0o077:
            raise _Blocked("etf_env_unsafe")
        with os.fdopen(os.open(path.name, flags, dir_fd=directory), "rb") as stream:
            info = os.fstat(stream.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                    or info.st_uid != os.getuid() or info.st_mode & 0o077):
                raise _Blocked("etf_env_unsafe")
            raw = stream.read(4097)
    finally:
        os.close(directory)
    if len(raw) > 4096:
        raise _Blocked("etf_env_invalid")
    values = {}
    for line in raw.decode("ascii").splitlines():
        if not line or line.startswith("#"):
            continue
        key, _, value = line.partition("=")
        field = _FIELDS.get(key)
        if not field or field in values or not re.fullmatch(r"[\w./+~=-]+", value, re.ASCII):
            raise _Blocked("etf_env_invalid")
        values[field] = value
    for field in _FIELDS.values():
        if field not in values:
            raise _Blocked(f"etf_{field.removeprefix('kis_')}_missing")
    return values


def load_etf_settings(stock: Settings, etf_env: Path) -> Settings:
    """No shell expansion, process environment merge or stock credential fallback."""
    try:
        values = _private_values(etf_env)
    except (OSError, UnicodeError) as exc:
        raise _Blocked("etf_env_unavailable") from exc
    etf = Settings(
        runtime_mode="live",
        kis_app_key=values["kis_app_key"],
        kis_app_secret=values["kis_app_secret"],
        kis_account_number=values["kis_account_number"],
        kis_account_product_code=values["kis_account_product_code"],
        execution_position_account_scope=values["execution_position_account_scope"],
        kis_token_request_timeout_seconds=stock.kis_token_request_timeout_seconds,
        kis_token_cache_directory=stock.kis_token_cache_directory,
        kis_token_min_issue_interval_seconds=stock.kis_token_min_issue_interval_seconds,
        kis_token_issuance_lease_seconds=stock.kis_token_issuance_lease_seconds,
        kis_min_request_interval_seconds=stock.kis_min_request_interval_seconds,
        kis_shared_rest_real_interval_seconds=stock.kis_shared_rest_real_interval_seconds,
        kis_request_timeout_seconds=stock.kis_request_timeout_seconds,
    )
    require_distinct_accounts(stock, etf)
    return etf


def require_distinct_accounts(stock: Settings, etf: Settings) -> None:
    if stock.runtime_mode != etf.runtime_mode:
        raise _Blocked("runtime_mode_mismatch")
    for label, route in (("stock", stock), ("etf", etf)):
        if (route.runtime_broker_provider != "kis" or not re.fullmatch("[0-9]{8}", route.kis_account_number or "")
                or route.kis_account_number == "00000000" or route.kis_account_product_code != "01"):
            raise _Blocked(f"{label}_account_invalid")
        if not (route.kis_app_key or "").strip() or not (route.kis_app_secret or "").strip():
            raise _Blocked(f"{label}_credentials_missing")
    if stock.kis_account_number == etf.kis_account_number:
        raise _Blocked("same_account")
    if ((stock.kis_app_key or "").strip() == (etf.kis_app_key or "").strip()
            or (stock.kis_app_secret or "").strip() == (etf.kis_app_secret or "").strip()):
        raise _Blocked("shared_credentials")
    try:
        identities = {build_position_identity(settings=s, provider="kis", exchange="KRX") for s in (stock, etf)}
    except PositionIdentityConflictError as exc:
        raise _Blocked("account_scope_missing") from exc
    alias = (stock.execution_position_account_scope or "").strip()
    if len(identities) < 2 or (alias and alias == (etf.execution_position_account_scope or "").strip()):
        raise _Blocked("shared_scope")


def _cached_token(stock: Settings, etf: Settings) -> str:
    try:
        primary, other = (build_kis_token_cache_store(s) for s in (stock, etf))
        status = read_shared_kis_token_status(etf)
        if status.status == "uninitialized":
            raise _Blocked("etf_token_missing")
        token = other.load_token()
        if status.status != "active" or not token or token.generation != status.generation:
            raise _Blocked("etf_token_unavailable")
        existing = primary.load_cache_state()
        if isinstance(existing, CachedKISTokenRevocation):
            if primary.revocation_matches(generation=existing.revoked_generation, access_token=token.access_token):
                raise _Blocked("shared_token")
        elif existing and (token.access_token == existing.access_token or token.generation == existing.generation):
            raise _Blocked("shared_token")
        if primary.cache_key == other.cache_key:
            raise _Blocked("shared_token")
        return token.access_token
    except (BrokerAdapterError, KISTokenCacheError) as exc:
        raise _Blocked("token_cache_unsafe") from exc


class _ReadOnlyClient(kis.UrllibJsonHttpClient):
    def post_json(self, **kwargs) -> kis.JsonHttpResponse:
        raise _Blocked("post_forbidden")

    def get_json(self, **kwargs) -> kis.JsonHttpResponse:
        # Intercept auth errors before the regular adapter invalidates shared credentials.
        try:
            response = super().get_json(**kwargs)
        except BrokerAdapterError as exc:
            if exc.response_metadata.get("status_code") == 401:
                raise _Blocked("etf_token_rejected") from exc
            raise
        if response.status_code == 401:
            raise _Blocked("etf_token_rejected")
        if not isinstance(response.payload, dict):
            raise _Blocked("broker_error")
        if response.payload.get("msg_cd") == "EGW00123":
            raise _Blocked("etf_token_rejected")
        if response.payload.get("msg_cd") == "OPSQ2000":
            raise BrokerAdapterError("INVALID_CHECK_ACNO", code="OPSQ2000")
        if response.status_code != 200:
            raise _Blocked("broker_error")
        return response


def _query(etf: Settings, token: str, report: dict) -> None:
    assert etf.kis_app_key  # Validated by require_distinct_accounts.
    interval = etf.kis_min_request_interval_seconds
    client = _ReadOnlyClient(
        min_request_interval_seconds=interval,
        shared_rate_limiter=kis.KISRequestRateLimiter(
            directory=etf.kis_token_cache_directory, environment="real", app_key=etf.kis_app_key,
            interval_seconds=max(interval, etf.kis_shared_rest_real_interval_seconds),
        ),
    )
    broker = kis.KisBrokerAdapter(settings=etf, http_client=client)
    snapshot = broker.get_account_snapshot(token)
    if not snapshot.holdings_complete or not snapshot.open_orders_complete:
        raise _Blocked("account_incomplete")
    cash = snapshot.available_cash
    report["reported_cash_at_least_10m_krw"] = None if cash is None else cash >= 10_000_000
    if cash is None:
        report["status"] = "cash_unknown"
    else:
        report["status"] = "observed" if cash >= 10_000_000 else "cash_shortfall"
    capacity = report["conditional_capacity"] = {}
    for symbol in ("069500", "114260", "122630"):
        quote = broker.get_live_market_context(token, symbol=symbol)
        if (not quote or quote.freshness_source != "kis_exchange_orderbook_time"
                or quote.payload["output"].get("stck_shrn_iscd", symbol) != symbol
                or not 0 <= (datetime.now(UTC) - quote.observed_at).total_seconds() < 5
                or not quote.ask or quote.ask <= 0 or quote.ask % 5):
            capacity[symbol] = "fresh_ask_missing"
            report["status"] = "incomplete"
            continue
        observation = broker.get_domestic_cash_capacity(access_token=token, symbol=symbol, limit_price=quote.ask)
        positive = (observation.no_misu_buying_quantity > 0 and observation.orderable_cash_krw >= quote.ask
                    and observation.no_misu_buying_amount_krw >= quote.ask)
        capacity[symbol] = "positive" if positive else "insufficient"
        if not positive and report["status"] == "observed":
            report["status"] = "insufficient_capacity"


def check_etf_account(stock: Settings, etf_env: Path, *, query: bool = False) -> dict:
    """Return only sanitized observations. No result permits an order."""
    report = {"order_authorized": False, "leverage_eligibility": "UNKNOWN"}
    try:
        etf = load_etf_settings(stock, etf_env)
        token = _cached_token(stock, etf)
        if query:
            _query(etf, token, report)
        else:
            report["status"] = "offline_checked"
    except BrokerAdapterError as exc:
        if exc.code == "OPSQ2000":
            report.update(status="INVALID_CHECK_ACNO", broker_code="OPSQ2000")
        else:
            report["status"] = "broker_error"
    except _Blocked as exc:
        report["status"] = str(exc)
        if report["status"] in {"etf_token_missing", "etf_token_unavailable"}:
            report["hint"] = "Provision an active ETF token in the shared KIS cache through the authorized token manager."
    return report
