import json
from datetime import timedelta
from hashlib import sha256

import pytest
from app.services.four_account import four_account_scope
from app.services.four_authority import FourAuthority
from app.services.four_execution import reserve_entry, reserve_etf, reserve_exit
from app.services.four_issuer import FourIssuer
from app.services.four_origin import build_four_origin
from test_four_execution import NOW, book, stock
from test_four_routes import account


def issuer_for(root, monkeypatch, route, now, strategies, **extra):
    family = "stock" if strategies[0] in ("short", "signal") else "etf"
    records, key = root / "records", root / "approval.key"
    records.mkdir(mode=0o700, exist_ok=True)
    key.write_bytes(b"k" * 32)
    key.chmod(0o600)
    authority = FourAuthority(route.settings, records, key, clock=lambda: now)
    policy = root / f"{family}.json"
    policy.write_text(json.dumps({
        "schema_version": "four_issuer.v1", "account_scope": four_account_scope(route.settings),
        "session": str(now.date()), "mode": "mock", "strategies": strategies,
        "capital_krw": route.ledger.require_family(family, session=now.date())["capital_krw"],
        **extra,
    }))
    policy.chmod(0o600)
    monkeypatch.setenv(f"KAI_EXEC_FOUR_{family.upper()}_ISSUER_SHA256", sha256(policy.read_bytes()).hexdigest())
    return FourIssuer(authority, route.path, policy)


def digest(data):
    return sha256(json.dumps(data, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def stock_case(route):
    candidate = dict(stock(), amendment_checked_at=NOW.isoformat())
    identity = {k: candidate[k] for k in ("session", "symbol", "strategy", "review_digest", "watch_digest")}
    request = dict(
        identity, mode="mock", account_scope=four_account_scope(route.settings), book=book(9990),
        hold=False, review_status="approved", disclosure_started_at=NOW.isoformat(),
        disclosure_checked_at=NOW.isoformat(), disclosure_page={"list": []},
        limits={"lane_cash_krw": 100500, "account_equity_krw": 2000000,
                "risk_left_krw": 2500, "symbol_room_krw": 100500},
    )
    packet = {
        "status": "candidate", "executable": False, "mode": "mock", "account_scope": request["account_scope"],
        "candidate": candidate, "sessions": ["2027-01-04", "2027-01-05", "2027-01-06"],
        "request_digest": digest(request), "bars_digest": "f" * 64,
    }
    packet["evidence_digest"] = digest(packet)
    row = reserve_entry(route.ledger, candidate, request["book"], now=NOW)
    return dict(key=row["key"], packet=packet, inputs=request)


def test_issuer_supplies_the_origin_reader_with_one_exact_stock_candidate(tmp_path, monkeypatch):
    route = account(tmp_path, "stock")
    issuer = issuer_for(tmp_path, monkeypatch, route, NOW, ["short"])
    args = stock_case(route)
    issuer.issue(**args)
    origin = build_four_origin(settings=route.settings, ledger_path=route.path, key=args["key"],
                               now=NOW, read_approval=issuer.authority.read_approval)
    assert origin.plan.items[0].status == "contract_quarantined"
    assert origin.command.quantity == 10
    with pytest.raises(ValueError, match="already_decided"):
        issuer.issue(**args)


@pytest.mark.parametrize("problem", ["session", "mode", "lane", "capital", "pin", "cost", "request", "candidate",
                                     "evidence", "stale", "private", "held"])
def test_wrong_scope_or_altered_stock_proof_cannot_issue(tmp_path, monkeypatch, problem):
    route = account(tmp_path, "stock")
    policy = {"session": {"session": "2027-01-05"}, "mode": {"mode": "paper"}, "capital": {"capital_krw": 1}}
    lanes = ["signal"] if problem == "lane" else ["short"]
    issuer = issuer_for(tmp_path, monkeypatch, route, NOW, lanes, **policy.get(problem, {}))
    args = stock_case(route)
    packet, inputs = args["packet"], args["inputs"]
    if problem == "pin":
        issuer.policy_path.write_text(issuer.policy_path.read_text() + " ")
    elif problem == "cost":
        packet["candidate"].update(cost_per_share_krw=51, risk_per_share_krw=251)
    elif problem == "candidate":
        packet["candidate"]["symbol"] = "000660"
    elif problem == "request":
        inputs["book"]["ask_size"] = 500
    elif problem in ("held", "stale"):
        inputs["hold"] = problem == "held"
        if problem == "stale":
            inputs["disclosure_started_at"] = (NOW - timedelta(seconds=5)).isoformat()
        packet["request_digest"] = digest(inputs)
    elif problem == "private":
        issuer.policy_path.chmod(0o644)
    del packet["evidence_digest"]
    packet["evidence_digest"] = "a" * 64 if problem == "evidence" else digest(packet)
    with pytest.raises(ValueError):
        issuer.issue(**args)
    assert not list(issuer.authority.directory.iterdir())
    assert len(route.ledger.orders()) == 1


def test_protective_exit_requires_a_matching_fresh_book_and_parent(tmp_path, monkeypatch):
    route = account(tmp_path, "stock")
    issuer = issuer_for(tmp_path, monkeypatch, route, NOW, ["short"])
    key = stock_case(route)["key"]
    route.ledger.bind(key, "20270104:KRX:123")
    route.ledger.apply(key, "20270104:KRX:123", filled_qty=10, filled_value=100000, fees=20)
    quote = book(9700)
    sale = reserve_exit(route.ledger, key, quote, now=NOW)
    with pytest.raises(ValueError):
        issuer.issue(key=sale["key"], packet={}, inputs=book(9790))
    issuer.issue(key=sale["key"], packet={}, inputs=quote)
    approval = issuer.authority.read_approval(mode="mock", account_scope=four_account_scope(route.settings),
                                              key=sale["key"])
    assert approval.inventory_digest


def etf_case(route, strategy="plain", cap=0.5, fee=100, quantity=2):
    now = NOW.replace(minute=0, second=1)
    inventory = route.ledger.etf_inventory(now=now, first_session=now.date())
    frozen = {"session": str(now.date()), "first_session": str(now.date()), "leverage_cap": cap, "executable": False}
    quotes = {code: {"as_of": now.isoformat(), "ask": 50000, "bid": 50000} for code in ("069500", "122630", "114260")}
    inputs = {"inventory": json.dumps(inventory).encode(), "frozen": json.dumps(frozen).encode(), "quotes": quotes}
    order = {"strategy": strategy, "lot": 0, "side": "buy", "symbol": "069500", "quantity": quantity,
             "limit_price": 50000}
    packet = {"session": str(now.date()), "window": "open", "executable": False, "orders": [order],
              "frozen_sha256": sha256(inputs["frozen"]).hexdigest(), "checked_at": now.isoformat(),
              "inventory_sha256": sha256(inputs["inventory"]).hexdigest()}
    row = reserve_etf(route.ledger, order, session=packet["session"], window="open", quotes=quotes, now=now,
                      fee_buffer=fee)
    return now, dict(key=row["key"], packet=packet, inputs=inputs)


@pytest.mark.parametrize("strategy", ["plain", "leveraged"])
def test_only_funded_half_cap_deltas_and_independent_leverage_proof(tmp_path, monkeypatch, strategy):
    route = account(tmp_path, "etf")
    now, args = etf_case(route, strategy)
    issuer = issuer_for(tmp_path, monkeypatch, route, now, [strategy], etf_fee_bps=10,
                        frozen_sha256=args["packet"]["frozen_sha256"], leverage_digest="f" * 64)
    if strategy == "leveraged":
        monkeypatch.delenv("KAI_EXEC_FOUR_LEVERAGE_SHA256", raising=False)
        with pytest.raises(ValueError, match="leverage"):
            issuer.issue(**args)
        monkeypatch.setenv("KAI_EXEC_FOUR_LEVERAGE_SHA256", "f" * 64)
    issuer.issue(**args)
    proof = issuer.authority.read_approval(mode="mock", account_scope=four_account_scope(route.settings),
                                           key=args["key"])
    assert proof.capital_digest
    assert proof.leverage_digest == ("f" * 64 if strategy == "leveraged" else None)


@pytest.mark.parametrize("problem", ["cap", "fee", "plan", "inventory", "changed_lot", "stale", "order", "duplicate"])
def test_reject_other_allocations_costs_or_changed_snapshot(tmp_path, monkeypatch, problem):
    route = account(tmp_path, "etf")
    now, args = etf_case(route, cap=0.75 if problem == "cap" else 0.5, fee=90 if problem == "fee" else 100)
    packet, inputs = args["packet"], args["inputs"]
    issuer = issuer_for(tmp_path, monkeypatch, route, now, ["plain"], etf_fee_bps=10,
                        frozen_sha256=packet["frozen_sha256"])
    if problem == "plan":
        inputs["frozen"] += b" "
        packet["frozen_sha256"] = sha256(inputs["frozen"]).hexdigest()
    elif problem == "inventory":
        inputs["inventory"] += b" "
    elif problem == "changed_lot":
        wrong = json.loads(inputs["inventory"])
        wrong["inventory"]["plain"][4]["available"] += 1
        inputs["inventory"] = json.dumps(wrong).encode()
        packet["inventory_sha256"] = sha256(inputs["inventory"]).hexdigest()
    elif problem == "stale":
        packet["checked_at"] = (now - timedelta(seconds=10)).isoformat()
    elif problem == "order":
        packet["orders"][0]["quantity"] = 1
    elif problem == "duplicate":
        packet["orders"] *= 2
    with pytest.raises(ValueError):
        issuer.issue(**args)
    assert not list(issuer.authority.directory.iterdir())


def test_independent_signature_binds_policy_reservation_and_model(tmp_path, monkeypatch):
    import hmac
    from app.services.four_origin import four_reservation_digest

    route = account(tmp_path, "stock")
    model = tmp_path / "model.key"
    model.write_bytes(b"m" * 32)
    model.chmod(0o600)
    issuer = issuer_for(tmp_path, monkeypatch, route, NOW, ["short"],
                        model_key_sha256=sha256(model.read_bytes()).hexdigest())
    args = stock_case(route)
    row = route.ledger.order(args["key"])
    payload = {
        "policy_sha256": sha256(issuer.policy_path.read_bytes()).hexdigest(),
        "reservation_digest": four_reservation_digest(row), "packet": args["packet"], "inputs": args["inputs"],
    }
    evidence = sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    signature = hmac.digest(model.read_bytes(), b"kai:four-model:v1\0" + evidence.encode(), "sha256").hex()
    with pytest.raises(ValueError, match="model"):
        issuer.issue(**args)
    with pytest.raises(ValueError, match="model"):
        issuer.issue(**args, signature="f" * 64)
    original = args["packet"]
    changed = {k: v for k, v in original.items() if k != "evidence_digest"}
    changed["bars_digest"] = "a" * 64
    changed["evidence_digest"] = digest(changed)
    with pytest.raises(ValueError, match="model"):
        issuer.issue(**{**args, "packet": changed}, signature=signature)
    issuer.issue(**args, signature=signature)
    proof = issuer.authority.read_approval(mode="mock", account_scope=four_account_scope(route.settings),
                                           key=args["key"])
    assert proof.evidence_digest == evidence


def test_reserve_and_issue_authenticates_before_changing_cash(tmp_path, monkeypatch):
    import hmac
    from app.services.four_origin import four_reservation_digest

    route = account(tmp_path, "stock")
    scratch = tmp_path / "planner"
    scratch.mkdir(mode=0o700)
    planner = account(scratch, "stock")
    args = stock_case(planner)
    key = args.pop("key")
    model = tmp_path / "model.key"
    model.write_bytes(b"m" * 32)
    model.chmod(0o600)
    issuer = issuer_for(tmp_path, monkeypatch, route, NOW, ["short"],
                        model_key_sha256=sha256(model.read_bytes()).hexdigest())
    payload = {"policy_sha256": sha256(issuer.policy_path.read_bytes()).hexdigest(),
               "reservation_digest": four_reservation_digest(planner.ledger.order(key)), **args}
    evidence = sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    signature = hmac.digest(model.read_bytes(), b"kai:four-model:v1\0" + evidence.encode(), "sha256").hex()
    with pytest.raises(ValueError, match="model"):
        issuer.reserve_and_issue(**args, signature="f" * 64)
    assert not route.ledger.orders()
    assert issuer.reserve_and_issue(**args, signature=signature) == key
    assert route.ledger.snapshot("short")["reserved"] == 100500
    with pytest.raises(ValueError):
        issuer.reserve_and_issue(**args, signature=signature)
    assert len(route.ledger.orders()) == 1


def test_reserve_exit_from_held_parent_and_new_quote(tmp_path, monkeypatch):
    route = account(tmp_path, "stock")
    issuer = issuer_for(tmp_path, monkeypatch, route, NOW, ["short"])
    key = stock_case(route)["key"]
    route.ledger.bind(key, "20270104:KRX:123")
    route.ledger.apply(key, "20270104:KRX:123", filled_qty=10, filled_value=100000, fees=20)
    with pytest.raises(ValueError):
        issuer.reserve_and_issue(parent=key, packet={}, inputs=book(9950))
    assert len(route.ledger.orders()) == 1
    sale = issuer.reserve_and_issue(parent=key, packet={}, inputs=book(9700))
    assert route.ledger.order(sale)["metadata"]["reason"] == "stop"


def test_reserve_an_etf_delta_from_exact_current_snapshot(tmp_path, monkeypatch):
    route = account(tmp_path, "etf")
    scratch = tmp_path / "planner"
    scratch.mkdir(mode=0o700)
    now, args = etf_case(account(scratch, "etf"))
    key = args.pop("key")
    issuer = issuer_for(tmp_path, monkeypatch, route, now, ["plain"], etf_fee_bps=10,
                        frozen_sha256=args["packet"]["frozen_sha256"])
    with pytest.raises(ValueError):
        issuer.reserve_and_issue(**args, leg_index=2)
    assert not route.ledger.orders()
    assert issuer.reserve_and_issue(**args) == key
    assert route.ledger.snapshot("plain")["reserved"] == 100100


@pytest.mark.parametrize("case", ["revoked", "bad_limit", "wrong_symbol", "extra_claim", "no_history", "already_written"])
def test_bad_or_replayed_proposal_does_not_consume_cash(tmp_path, monkeypatch, case):
    planner = tmp_path / "planner"
    planner.mkdir(mode=0o700)
    args = stock_case(account(planner, "stock"))
    key = args.pop("key")
    route = account(tmp_path, "stock")
    issuer = issuer_for(tmp_path, monkeypatch, route, NOW, ["short"])
    request, packet = args["inputs"], args["packet"]
    if case == "revoked":
        issuer.authority.revoke(key)
    elif case == "bad_limit":
        request["limits"]["risk_left_krw"] = 0
    elif case == "wrong_symbol":
        request["book"]["symbol"] = request["symbol"] = packet["candidate"]["symbol"] = "ABCDEF"
    elif case == "extra_claim":
        request["authorized"] = True
    elif case == "no_history":
        del packet["bars_digest"]
    else:
        issuer.authority.revoke(key)
        marker, = issuer.authority.directory.iterdir()
        marker.rename(marker.with_suffix(""))
    packet["request_digest"] = digest(request)
    del packet["evidence_digest"]
    packet["evidence_digest"] = digest(packet)
    with pytest.raises(ValueError):
        issuer.reserve_and_issue(**args)
    assert not route.ledger.orders()
