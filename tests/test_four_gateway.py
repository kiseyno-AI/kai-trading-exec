"""The same order gateway must enforce transport isolation before calling KIS."""
import os
from pathlib import Path

import pytest
import test_kis_local_server
from app.services.four_gateway import FourGateway
from app.services.four_routes import SplitAccounts
from sqlalchemy.orm import Session
from test_four_execution import NOW
from test_four_issuer import issuer_for, stock_case
from test_four_routes import account, database

lab = test_kis_local_server.lab


@pytest.mark.parametrize("url", ["https://openapi.koreainvestment.com:9443", "http://127.0.0.1:8071@x", None])
def test_bad_transport_never_spends_a_claim(tmp_path: Path, monkeypatch, url):
    route = account(tmp_path, "stock")
    args = stock_case(route)
    issuer = issuer_for(tmp_path, monkeypatch, route, NOW, ["short"])
    with Session(database(tmp_path)) as db, pytest.raises(ValueError, match="mock_transport_required"):
        gateway = FourGateway(routes=SplitAccounts(route), issuer=issuer, clock=lambda: NOW,
                              lab_url=url, lab_token="kis-lab-token")
        gateway.execute(db=db, strategy="short", **args)
    assert route.ledger.order(args["key"])["state"] == "reserved"


@pytest.mark.skipif(not os.getenv("KIS_LAB_PORT"), reason="needs local KIS lab")
@pytest.mark.parametrize("fault", ["revoked", "revoked_during_admission", "revoked_policy", "revoked_review", "revoked_lease", "disconnect", "stale_book"])
def test_last_check_rejects_revocation_and_never_resends_an_uncertain_order(
    tmp_path, monkeypatch, fault, lab,
):
    from datetime import UTC, datetime
    from unittest.mock import patch

    from app.broker import kis
    from app.models.runtime import BrokerOrder
    from app.services import four_gateway
    from sqlalchemy import select
    from test_four_kis_roundtrip import _tick
    from test_kis_local_server import TOKEN, _counts

    template, control = lab
    route = account(tmp_path, "stock")
    from hashlib import sha256

    from test_four_stock_feed import approve
    review = tmp_path / "review.key"
    review.write_bytes(b"r" * 32)
    review.chmod(0o600)
    issuer = issuer_for(tmp_path, monkeypatch, route, NOW, ["short"],
                        model_key_sha256=sha256(b"m" * 32).hexdigest(),
                        review_key_sha256=sha256(review.read_bytes()).hexdigest())
    (tmp_path / "model.key").write_bytes(b"m" * 32)
    (tmp_path / "model.key").chmod(0o600)
    args = stock_case(route)
    gateway = FourGateway(routes=SplitAccounts(route), issuer=issuer, lab_url=template.settings.kis_base_url,
                          lab_token=TOKEN, clock=lambda: NOW)
    approve(gateway)
    proof, policy, *_ = issuer._prepare(args["key"], args["packet"], args["inputs"], None, 0)
    args["signature"] = issuer._model_signature(policy, proof.evidence_digest)
    _tick(control, NOW)
    rules = [{"path": kis.KIS_ASKING_PRICE_PATH, "delay_ms": 1, "payload": {"rt_cd": "0", "output1": {
        "stck_shrn_iscd": "005930", "askp1": "10000", "bidp1": "9990", "askp_rsqn1": "100",
        "bidp_rsqn1": "100", "aspr_acpt_hour": "100700" if fault == "stale_book" else "100800",
    }}}]
    if fault == "disconnect":
        rules.append({"path": kis.KIS_ORDER_CASH_PATH, "outcome": "accepted_disconnect", "delay_ms": 1})
    if fault == "revoked":
        original = four_gateway.record_submission

        def revoke_after_journal(**kwargs):
            pk = original(**kwargs)
            issuer.authority.revoke(args["key"])
            return pk

        monkeypatch.setattr(four_gateway, "record_submission", revoke_after_journal)
    if fault in {"revoked_during_admission", "revoked_policy", "revoked_review", "revoked_lease"}:
        original_request = kis.UrllibJsonHttpClient._request_json

        def revoke_in_transport(self, **kwargs):
            if kwargs["request"].selector == kis.KIS_ORDER_CASH_PATH:
                if fault == "revoked_review":
                    approve(gateway, hold=True)
                elif fault == "revoked_lease":
                    from unittest.mock import Mock

                    from app.broker.kis_request_rate_limit import KISRequestAdmission
                    self._shared_rate_limiter = Mock()
                    self._shared_rate_limiter.wait.return_value = KISRequestAdmission(0, 0)
                elif fault == "revoked_policy":
                    issuer.policy_path.write_bytes(b"{}")
                else:
                    issuer.authority.revoke(args["key"])
            return original_request(self, **kwargs)

        monkeypatch.setattr(kis.UrllibJsonHttpClient, "_request_json", revoke_in_transport)
    control.post("/__lab/scenarios", json={"rules": rules}).raise_for_status()
    engine = database(tmp_path)
    with patch("app.broker.kis.datetime", wraps=datetime) as clock:
        clock.now.return_value = NOW.astimezone(UTC)
        for _ in range(2):
            with Session(engine) as db, pytest.raises((ValueError, kis.BrokerAdapterError)):
                gateway.execute(db=db, strategy="short", **args)
    assert _counts(control).get(kis.KIS_ORDER_CASH_PATH, 0) == (fault == "disconnect")
    row = route.ledger.order(args["key"])
    with Session(engine) as db:
        order = db.scalar(select(BrokerOrder))
        if fault == "disconnect":
            assert row["state"] == "unknown" and order.status == "manual_review_required"
        elif fault.startswith("revoked"):
            assert row["state"] == "rejected" and order.status == "failed"
            assert any(e.event_type == "four_aborted_before_send" for e in order.events)
        else:
            assert not order and row["state"] != "unknown"


@pytest.mark.skipif(not os.getenv("KIS_LAB_PORT"), reason="needs local KIS lab")
def test_loopback_corroborates_both_benchmarks_with_three_fund_quotes(lab, monkeypatch):
    from datetime import datetime
    from unittest.mock import patch

    from app.services import four_etf_quote, four_etf_risk
    from app.services.four_account import four_account_scope

    template, control = lab
    origin = f"http://127.0.0.1:{os.environ['KIS_LAB_PORT']}"
    assert template.settings.kis_base_url == origin
    monkeypatch.delenv("KAI_EXEC_FOUR_ACCOUNT_KEY_PATH", raising=False)
    monkeypatch.setattr(four_etf_quote, "KIS_LIVE_API_BASE_URL", origin)
    adapter = type(template)(settings=template.settings.model_copy(update={
        "account_drawdown_recovery_scope_secret": "synthetic-random-scope-for-loopback-only",
    }))
    scope = four_account_scope(adapter.settings)
    with patch.object(four_etf_quote, "datetime", wraps=datetime) as clock:
        clock.now.return_value = NOW
        for symbol in four_etf_quote.BENCHMARKS:
            proof = four_etf_quote.read_etf_quote(adapter, test_kis_local_server.TOKEN, symbol)
            assert four_etf_risk._tracking(adapter.settings, symbol, proof, scope, NOW)
    assert test_kis_local_server._counts(control)[four_etf_quote.KIS_ETF_INQUIRE_PRICE_PATH] == 3
