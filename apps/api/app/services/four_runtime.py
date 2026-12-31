"""Optional account-specific consumers for the regular Exec lifespan."""

import asyncio
import logging
import os
from pathlib import Path
from time import monotonic

from app.services.four_authority import FourAuthority, _directory
from app.services.four_gateway import FourGateway, _cycle_snapshot
from app.services.four_issuer import FourIssuer
from app.services.four_preflight import load_etf_settings
from app.services.four_routes import AccountBook, SplitAccounts
from app.services.four_runner import FourRunner

_LOG = logging.getLogger(__name__)


def _runner(root, family, stock, session_factory):
    folder = root / family
    for parent in (root, folder, folder / "inbox", folder / "records"):
        if parent.resolve(strict=True) != parent:
            raise ValueError("invalid_worker_location")
        with _directory(parent):
            pass
    route = stock
    if family == "etf":
        # Preserve the existing risk policy, never the primary account or its credentials.
        etf = load_etf_settings(stock.settings, folder / "etf.env")
        settings = stock.settings.model_copy(update={k: getattr(etf, k) for k in (
            "kis_app_key", "kis_app_secret", "kis_account_number", "kis_account_product_code",
            "execution_position_account_scope",
        )})
        route = AccountBook(settings, folder / "funding.json.sqlite")
    if not route.path.is_file() or route.path.is_symlink():
        raise ValueError("missing_enrolled_account")
    authority = FourAuthority(route.settings, folder / "records", root / "approval.key")
    issuer = FourIssuer(authority, route.path, folder / "policy.json")
    routes = SplitAccounts(stock, route if family == "etf" else None)
    return FourRunner(gateway=FourGateway(routes, issuer), inbox=folder / "inbox",
                      session_factory=session_factory, enabled=True)


def configured_runners(settings, session_factory) -> dict[str, FourRunner]:
    name = os.environ.get("KAI_EXEC_FOUR_WORKER_ROOT")
    if (not name or settings.runtime_mode != "live" or settings.runtime_broker_provider != "kis"
            or not settings.automation_enabled):
        return {}
    root = Path(name)
    if (not root.is_absolute() or ".." in root.parts
            or os.environ.get("KAI_EXEC_FOUR_FUNDING_MANIFEST") != str(root / "funding.json")):
        _LOG.error("four_worker_invalid_root")
        return {}
    stock = AccountBook(settings, root / "funding.json.sqlite")
    runners = {}
    for family in ("stock", "etf"):
        try:
            runners[family] = _runner(root, family, stock, session_factory)
        except Exception as exc:  # noqa: BLE001 - enrollment is optional and isolated by account
            _LOG.warning("four_worker_not_enrolled family=%s category=%s", family, type(exc).__name__)
    return runners


def _publish(family, runner):
    if family == "stock":
        from app.services.four_stock_feed import tick

        return tick(runner.gateway, inbox=runner.inbox, session_factory=runner.session_factory)
    elif family == "etf":
        from app.services.four_etf_feed import tick
    else:
        raise ValueError("unknown_family")
    return tick(runner.gateway, inbox=runner.inbox)


def _cycle(family, runner, publish):
    marker = _cycle_snapshot.set(())
    try:
        if publish:
            try:
                _publish(family, runner)
            except Exception as exc:
                _LOG.warning("four_producer_unavailable family=%s category=%s", family, type(exc).__name__)
        return runner.tick()
    finally:
        _cycle_snapshot.reset(marker)


async def run_family(family, runner, stop: asyncio.Event):
    """Prioritize fresh inbox work. Never regenerate a decision during reconciliation."""
    if isinstance(runner, FourRunner):
        issuer = runner.gateway.issuer
        account = AccountBook(issuer.authority.settings, issuer.ledger_path)
        _LOG.info("four_worker_registered family=%s", family)
        while not stop.is_set():
            try:
                start = await asyncio.to_thread(account.ledger.effective_session, family)
                if start is None or start <= runner.gateway._now().date():
                    break
            except Exception as exc:
                _LOG.warning("four_enrollment_unavailable family=%s category=%s", family, type(exc).__name__)
            try:
                await asyncio.wait_for(stop.wait(), timeout=60)
            except TimeoutError:
                pass
    previous = None
    due = publish_due = 0.0
    while not stop.is_set():
        try:
            stamp = runner.inbox.stat().st_mtime_ns
            now = monotonic()
            publish = now >= publish_due and bool(os.environ.get(
                f"KAI_EXEC_FOUR_{family.upper()}_ISSUER_SHA256"
            ))
            if stamp != previous or now >= due or publish:
                previous = stamp
                due = now + 15
                if publish:
                    publish_due = now + (15 if family == "stock" else 3)
                counts = await asyncio.to_thread(_cycle, family, runner, publish)
                if any(counts.values()):
                    _LOG.info("four_worker_tick family=%s counts=%s", family, counts)
        except Exception as exc:
            _LOG.warning("four_worker_unavailable family=%s category=%s", family, type(exc).__name__)
            due = monotonic() + 15
        try:
            await asyncio.wait_for(stop.wait(), timeout=0.25 if previous is not None else 15)
        except TimeoutError:
            pass
