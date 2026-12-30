"""Durable KRW subaccounts. No broker, order submission or trading authority.

One private file belongs to exactly one runtime and opaque account scope. Only
confirmed fills recorded here own shares. Never import the account's aggregate
position, which can include legacy holdings and other strategies.
"""

import json
import os
import sqlite3
import stat
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING, Any

from app.core.krx_hours import KST, is_regular

if TYPE_CHECKING:
    from app.core.config import Settings

# Both allocations can hold the ordinary index and the bond ETF. Only the
# conditional allocation may additionally own the 2x fund.
_ETF = {"plain": {"069500", "114260"}, "leveraged": {"069500", "114260", "122630"}}
_FUND_SYMBOLS = set().union(*_ETF.values())
_STOCK = {"short", "signal"}
_ACTIVE = {"reserved", "bound", "partial", "unknown"}
_ETF_LOTS = 5
_MAX_INT = 2**63 - 1

_LATEST_VIEW = """CREATE VIEW latest AS
        SELECT i.*, r.state, r.filled_qty, r.filled_value, r.fees, r.unsent_evidence, r.fees_provisional
        FROM intents i JOIN receipts r ON r.id=(
            SELECT max(id) FROM receipts WHERE key=i.key
        )"""

_SCHEMA = (
    """CREATE TABLE funding (
        id INTEGER PRIMARY KEY CHECK (id=1), mode TEXT NOT NULL,
        scope TEXT NOT NULL, stock_capital INTEGER NOT NULL
    )""",
    """CREATE TABLE intents (
        key TEXT PRIMARY KEY NOT NULL, strategy TEXT NOT NULL, lot INTEGER NOT NULL,
        symbol TEXT NOT NULL, side TEXT NOT NULL, quantity INTEGER NOT NULL,
        limit_price INTEGER NOT NULL, fee_buffer INTEGER NOT NULL, metadata TEXT NOT NULL,
        broker_id TEXT UNIQUE
    )""",
    """CREATE TABLE receipts (
        id INTEGER PRIMARY KEY, key TEXT NOT NULL REFERENCES intents(key),
        at_utc TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
        state TEXT NOT NULL, filled_qty INTEGER NOT NULL, filled_value INTEGER NOT NULL,
        fees INTEGER NOT NULL, unsent_evidence TEXT,
        fees_provisional INTEGER NOT NULL DEFAULT 0 CHECK(fees_provisional IN (0,1))
    )""",
    "CREATE INDEX by_intent ON receipts(key, id)",
    _LATEST_VIEW,
)


def _amount(value: int, minimum: int = 0) -> int:
    if type(value) is not int or not minimum <= value <= _MAX_INT:
        raise ValueError("expected integer KRW or whole shares")
    return value


def _identity(value: str) -> str:
    if not isinstance(value, str) or not value or value.strip() != value or not value.isprintable():
        raise ValueError("missing or invalid identity")
    return value


def _family_capital(family: str, stock: int, deposited: bool) -> int:
    if family == "stock" and _amount(stock) > 0 and not deposited:
        return stock
    if family == "etf" and _amount(stock) == 0 and deposited:
        return 10_000_000
    raise ValueError("opening capital does not match ledger family")


def _book(db: sqlite3.Connection, strategy: str, lot: int, *, session: str | None = None) -> dict:
    if _identity(strategy) not in _ETF.keys() | _STOCK or _amount(lot) >= (_ETF_LOTS if strategy in _ETF else 1):
        raise ValueError("invalid strategy or lot")
    funding = dict(db.execute("SELECT * FROM funding WHERE id=1").fetchone())
    if "family" in funding and funding["family"] != ("stock" if strategy in _STOCK else "etf"):
        raise ValueError("strategy outside ledger family")
    # An odd stock won remains unallocated. Only settled ETF funds back the ten lots.
    cash = funding["stock_capital"] // 2
    if strategy in _ETF:
        settled = funding["mode"] != "live" or db.execute("SELECT deposit_digest FROM live_funding WHERE id=1").fetchone()[0]
        cash = 1_000_000 if settled else 0
    reserved = 0
    provisional = False
    withheld_sales = 0
    holdings: dict[str, int] = {}
    sales: dict[str, int] = {}
    for order in db.execute("SELECT * FROM latest WHERE strategy=? AND lot=?", (strategy, lot)):
        symbol = order["symbol"]
        sign = 1 if order["side"] == "buy" else -1
        pending = dict(order).get("fees_provisional", False)
        if pending:
            provisional = True
            if session is not None:
                meta = json.loads(order["metadata"])
                window = meta.get("window") if isinstance(meta, dict) else None
                prefix = session.replace("-", "") + ":KRX:"
                number = (order["broker_id"] or "").removeprefix(prefix)
                if (window not in ("open", "close") or meta.get("session") != session
                        or order["key"] != f"{session}:{window}:{strategy}:{lot}:{symbol}:{order['side']}"
                        or order["broker_id"] != prefix + number or not number.isascii()
                        or not number.isdigit() or not number.strip("0") or order["filled_qty"] <= 0):
                    raise ValueError("unverified provisional ETF inventory")
                if sign < 0:
                    withheld_sales += order["filled_value"] - order["fees"]
        if not pending or sign == 1:
            cash -= sign * order["filled_value"] + order["fees"]
        holdings[symbol] = holdings.get(symbol, 0) + sign * order["filled_qty"]
        if order["state"] in _ACTIVE:
            if session is not None:
                meta = json.loads(order["metadata"])
                if order["state"] == "unknown" or not isinstance(meta, dict) or meta.get("session") != session:
                    raise ValueError("unreconciled ETF order")
            left = order["quantity"] - order["filled_qty"]
            if sign == 1:
                reserved += left * order["limit_price"] + max(0, order["fee_buffer"] - order["fees"])
            else:
                sales[symbol] = sales.get(symbol, 0) + left
    if any(holdings.get(s, 0) < sales.get(s, 0) for s in holdings.keys() | sales.keys()):
        raise ValueError("unreconciled strategy balance")
    if session is not None:
        if cash < reserved:
            raise ValueError("quarantined ETF inventory")
        if provisional:
            # Core only prices reductions against already frozen targets here.
            # A flat lot needs a positive funding balance, all of it locked.
            if not any(holdings.values()):
                reserved = cash + withheld_sales
            cash = reserved
    return {
        "cash": cash, "reserved": reserved, "available": 0 if provisional else max(0, cash - reserved),
        "quarantined": provisional or cash < reserved,
        "holdings": {s: n for s, n in holdings.items() if n}, "reserved_sales": sales,
    }


class FourLedger:
    def __init__(self, path: Path | str, *, account_scope: str = "offline", mode: str = "mock"):
        if _identity(mode) not in {"mock", "paper", "live"} or (mode != "mock" and account_scope == "offline"):
            raise ValueError("explicit account scope required")
        self._path = Path(path).absolute()
        self._scope = _identity(account_scope)
        self._mode = mode

    @contextmanager
    def _transaction(
        self, *, write: bool = False, initial: int | None = None, live_settings: "Settings | None" = None,
        family: str | None = None,
    ) -> Iterator[sqlite3.Connection]:
        evidence = None
        if live_settings is not None:
            from app.services.four_funding import live_funding_evidence

            evidence = live_funding_evidence(live_settings, self._path)
            if self._mode != "live" or self._scope != evidence.account_scope:
                raise ValueError("funding account mismatch")
            initial = evidence.existing_disposable_krw
            if family is not None:
                _family_capital(family, initial, bool(evidence.additional_deposit_krw))
        directory = self._path.parent.lstat()
        if not stat.S_ISDIR(directory.st_mode) or directory.st_uid != os.getuid() or directory.st_mode & 0o077:
            raise ValueError("private ledger directory required")
        if initial is not None:
            if self._mode == "live" and not evidence:
                raise ValueError("live funding evidence required")
            try:
                self._path.touch(mode=0o600, exist_ok=False)
            except FileExistsError:
                pass
        info = self._path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or info.st_mode & 0o077 or info.st_nlink != 1):
            raise ValueError("private regular ledger file required")
        with closing(sqlite3.connect(self._path.as_uri() + "?mode=rw", uri=True)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("PRAGMA trusted_schema=OFF")
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            if initial is not None and not db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone():
                for stmt in _SCHEMA:
                    db.execute(stmt)
                db.execute("INSERT INTO funding VALUES (1,?,?,?)", (self._mode, self._scope, initial))
                if evidence:
                    # A missing ledger must not silently bootstrap a second time.
                    # An interrupted first enrollment needs explicit recovery.
                    try:
                        Path(f"{self._path}.enrolled").touch(mode=0o600, exist_ok=False)
                    except FileExistsError as exc:
                        raise ValueError("restore the enrolled ledger before proceeding") from exc
                    db.execute("""CREATE TABLE live_funding (
                        id INTEGER PRIMARY KEY CHECK (id=1), effective_session TEXT NOT NULL,
                        existing_digest TEXT NOT NULL, deposit_digest TEXT, verified_at TEXT NOT NULL,
                        path_digest BLOB NOT NULL
                    )""")
                    db.execute(
                        "INSERT INTO live_funding VALUES (1,?,?,?,?,?)",
                        (evidence.effective_session.isoformat(), evidence.existing_digest,
                         evidence.deposit_digest, evidence.verified_at.isoformat(), sha256(os.fsencode(self._path)).digest()),
                    )
            seed = db.execute("SELECT * FROM funding WHERE id=1").fetchone()
            if (not seed or seed["mode"] != self._mode or seed["scope"] != self._scope
                    or (initial is not None and seed["stock_capital"] != initial)):
                raise ValueError("ledger funding or account mismatch")
            if self._mode == "live":
                try:
                    enrolled = db.execute("SELECT * FROM live_funding WHERE id=1").fetchone()
                except sqlite3.OperationalError as exc:
                    raise ValueError("live funding evidence required") from exc
                if not enrolled or enrolled["path_digest"] != sha256(os.fsencode(self._path)).digest():
                    raise ValueError("live funding evidence required")
                if evidence:
                    if (enrolled["effective_session"] != evidence.effective_session.isoformat()
                            or enrolled["existing_digest"] != evidence.existing_digest
                            or (enrolled["deposit_digest"] and enrolled["deposit_digest"] != evidence.deposit_digest)):
                        raise ValueError("live funding identity mismatch")
                    if evidence.deposit_digest and not enrolled["deposit_digest"]:
                        if "family" in seed.keys():
                            raise ValueError("split ledger cannot accept later funding")
                        db.execute(
                            "UPDATE live_funding SET deposit_digest=?, verified_at=? WHERE id=1 AND deposit_digest IS NULL",
                            (evidence.deposit_digest, evidence.verified_at.isoformat()),
                        )
            if family is not None:
                self._family(db, family, pin=True)
            yield db

    def _family(self, db: sqlite3.Connection, family: str, *, pin: bool = False) -> dict:
        seed = dict(db.execute("SELECT * FROM funding WHERE id=1").fetchone())
        start = None
        deposited = family == "etf"
        if self._mode == "live":
            enrolled = db.execute("SELECT * FROM live_funding WHERE id=1").fetchone()
            deposited = bool(enrolled["deposit_digest"])
            start = date.fromisoformat(enrolled["effective_session"])
        capital = _family_capital(family, seed["stock_capital"], deposited)
        if pin and "family" not in seed:
            allowed = _STOCK if family == "stock" else _ETF.keys()
            if any(row[0] not in allowed for row in db.execute("SELECT DISTINCT strategy FROM intents")):
                raise ValueError("existing orders outside ledger family")
            db.execute(
                "ALTER TABLE funding ADD COLUMN family TEXT NOT NULL DEFAULT 'stock' CHECK(family='stock')"
                if family == "stock" else
                "ALTER TABLE funding ADD COLUMN family TEXT NOT NULL DEFAULT 'etf' CHECK(family='etf')"
            )
            # A rolled-back v1 writer cannot see the pin. Seal both intent paths in SQLite.
            lanes = ",".join(f"'{lane}'" for lane in sorted(allowed))
            for event in ("INSERT", "UPDATE"):
                db.execute(f"""CREATE TRIGGER enforce_family_{event} BEFORE {event} ON intents
                               WHEN NEW.strategy NOT IN ({lanes})
                               BEGIN SELECT RAISE(ABORT, 'strategy outside ledger family'); END""")
            if self._mode == "live":
                db.execute("""CREATE TRIGGER seal_deposit BEFORE UPDATE OF deposit_digest ON live_funding
                              BEGIN SELECT RAISE(ABORT, 'split ledger funding is sealed'); END""")
        elif seed.get("family") != family:
            raise ValueError("ledger family not pinned or mismatched")
        return {"family": family, "account_scope": self._scope, "capital_krw": capital, "effective_session": start}

    def pin_live_family(self, family: str) -> None:
        """Permanently restrict an already verified enrollment without reseeding it."""
        if self._mode != "live":
            raise ValueError("live ledger required")
        with self._transaction(write=True) as db:
            self._family(db, family, pin=True)

    def effective_session(self, family: str) -> date | None:
        """Read a verified enrollment date for scheduling. Never grants permission."""
        with self._transaction() as db:
            return self._family(db, family)["effective_session"]

    def require_family(self, family: str, *, session: date) -> dict:
        """Verify the pinned account's opening allocation for the requested KRX session."""
        with self._transaction() as db:
            status = self._family(db, family)
            start = status["effective_session"]
            if type(session) is not date or (start is not None and session < start):
                raise ValueError("ledger funding not effective")
            return status

    def initialize_live(self, settings: "Settings", *, family: str | None = None) -> None:
        """Enroll verified capital. A split ledger may never unlock the other family's funds."""
        with self._transaction(write=True, live_settings=settings, family=family):
            pass

    def initialize(self, stock_capital: int, *, family: str | None = None) -> None:
        """Fund a mock or paper book. Live books must use initialize_live."""
        with self._transaction(write=True, initial=_amount(stock_capital), family=family):
            pass

    def snapshot(self, strategy: str, lot: int = 0) -> dict:
        with self._transaction() as db:
            return _book(db, strategy, lot)

    def etf_inventory(self, *, first_session: date | None = None, now: datetime | None = None) -> dict:
        """Read ten ETF lots from one SQLite snapshot without exposing account or order identities."""
        if self._mode == "live":
            if now is not None or first_session is not None:
                raise ValueError("live ETF inventory requires the enrolled date and system clock")
            stamp = datetime.now(KST)
        elif self._mode == "mock" and isinstance(now, datetime) and now.utcoffset() is not None:
            stamp = now.astimezone(KST)
        else:
            raise ValueError("invalid ETF inventory clock")
        session = stamp.date().isoformat()
        with self._transaction() as db:
            funding = self._family(db, "etf")
            if self._mode == "live":
                first_session = funding["effective_session"]
            if type(first_session) is not date or first_session > stamp.date():
                raise ValueError("ETF funding not effective")
            inventory = {
                lane: [_book(db, lane, lot, session=session) for lot in range(_ETF_LOTS)] for lane in _ETF
            }
            # Never freeze new targets using a restricted cash view.
            if not is_regular(stamp) and any(lot["quarantined"] for lots in inventory.values() for lot in lots):
                raise ValueError("quarantined ETF inventory")
        if self._mode == "live":
            end = datetime.now(KST)
            if end.date() != stamp.date() or not timedelta(0) <= end - stamp <= timedelta(seconds=5):
                raise ValueError("stale ETF inventory")
        return {
            "session": session, "first_session": first_session.isoformat(),
            "as_of": stamp.isoformat(), "inventory": inventory,
        }

    @staticmethod
    def _decode(row: sqlite3.Row) -> dict:
        return {**row, "metadata": json.loads(row["metadata"]),
                "fees_provisional": bool(dict(row).get("fees_provisional", False))}

    @classmethod
    def _find(cls, db: sqlite3.Connection, key: str) -> dict | None:
        row = db.execute("SELECT * FROM latest WHERE key=?", (_identity(key),)).fetchone()
        return cls._decode(row) if row else None

    def order(self, key: str) -> dict | None:
        with self._transaction() as db:
            return self._find(db, key)

    def orders(self) -> list[dict]:
        with self._transaction() as db:
            return [self._decode(row) for row in db.execute(
                "SELECT l.* FROM intents i JOIN latest l USING(key) ORDER BY i.rowid"
            )]

    def active(self) -> list[dict]:
        return [row for row in self.orders() if row["state"] in _ACTIVE]

    @staticmethod
    def _record(db: sqlite3.Connection, row: dict, state: str) -> dict:
        # Upgrade existing rehearsal files only inside their first write transaction.
        if not any(c[1] == "fees_provisional" for c in db.execute("PRAGMA table_info(receipts)")):
            db.execute("ALTER TABLE receipts ADD COLUMN fees_provisional INTEGER NOT NULL DEFAULT 0 "
                       "CHECK(fees_provisional IN (0,1))")
            db.execute("DROP VIEW latest")
            db.execute(_LATEST_VIEW)
        saved = {"fees_provisional": False, **row, "state": state}
        db.execute(
            """INSERT INTO receipts (key,state,filled_qty,filled_value,fees,unsent_evidence,fees_provisional)
               VALUES (:key,:state,:filled_qty,:filled_value,:fees,:unsent_evidence,:fees_provisional)""",
            saved,
        )
        return saved

    def reserve(
        self, key: str, strategy: str, symbol: str, side: str, quantity: int, limit_price: int, *,
        lot: int = 0, fee_buffer: int = 0, metadata: dict[str, Any] | None = None, exclusive_entry: bool = False,
        etf_pair: tuple[int, int] | None = None,
    ) -> dict:
        """Only a newly created reservation may trigger a single broker attempt."""
        if (side not in ("buy", "sell") or len(_identity(symbol)) != 6 or not symbol.isascii()
                or not symbol.isalnum() or symbol != symbol.upper()):
            raise ValueError("invalid side or KRX symbol")
        if (_identity(strategy) in _ETF and symbol not in _ETF[strategy]) or (
            strategy in _STOCK and symbol in _FUND_SYMBOLS
        ):
            raise ValueError("wrong strategy instrument")
        if metadata is not None and not isinstance(metadata, dict):
            raise ValueError("expected metadata object")
        try:
            payload = json.dumps(metadata or {}, allow_nan=False, sort_keys=True)
            decoded = json.loads(payload)
        except (TypeError, RecursionError) as exc:
            raise ValueError("invalid order metadata") from exc
        if decoded != (metadata or {}):
            raise ValueError("metadata cannot round-trip as JSON")
        total = _amount(_amount(quantity, 1) * _amount(limit_price, 1) + _amount(fee_buffer))
        intent = {
            "key": _identity(key), "strategy": strategy, "lot": _amount(lot), "symbol": symbol,
            "side": side, "quantity": quantity, "limit_price": limit_price, "fee_buffer": fee_buffer,
        }
        with self._transaction(write=True) as db:
            previous = self._find(db, key)
            if previous:
                if (any(previous[k] != v for k, v in intent.items())
                        or json.dumps(previous["metadata"], sort_keys=True) != payload):
                    raise ValueError("intent key reused with different terms")
                return {**previous, "created": False}
            if db.execute("SELECT 1 FROM latest WHERE state='unknown' LIMIT 1").fetchone():
                raise ValueError("unconfirmed broker order")
            funds_state = _book(db, strategy, lot)
            if strategy == "leveraged" and (symbol, side) in (("122630", "buy"), ("069500", "sell")):
                # Lock ownership and both pending legs in the reservation transaction.
                # Pending 2x sales cannot fund an ordinary reduction before settlement.
                if etf_pair is None:
                    raise ValueError("backing quotes required")
                bid, ask = (_amount(n, 1) for n in etf_pair)
                units = funds_state["holdings"]
                ordinary = units.get("069500", 0) - funds_state["reserved_sales"].get("069500", 0)
                leveraged = units.get("122630", 0)
                if side == "buy":
                    leveraged += quantity
                else:
                    ordinary -= quantity
                if limit_price != (ask if side == "buy" else bid):
                    raise ValueError("ETF limit differs from executable quote")
                if funds_state["reserved"] or leveraged * ask > ordinary * bid:
                    raise ValueError("leverage requires settled backing")
                # Price drift in another lot must count against the portfolio cap.
                # Charge pending 2x buys in full. Give no credit for pending sales.
                for slot in range(_ETF_LOTS):
                    if slot != lot:
                        other = _book(db, strategy, slot)
                        ordinary += other["holdings"].get("069500", 0) - other["reserved_sales"].get("069500", 0)
                        leveraged += other["holdings"].get("122630", 0)
                leveraged += db.execute(
                    "SELECT COALESCE(SUM(quantity - filled_qty), 0) FROM latest "
                    "WHERE strategy='leveraged' AND symbol='122630' AND side='buy' "
                    "AND state IN ('reserved','bound','partial','unknown')"
                ).fetchone()[0]
                if leveraged * ask > ordinary * bid:
                    raise ValueError("insufficient combined backing")
            if exclusive_entry and (
                strategy not in _STOCK or side != "buy" or funds_state["holdings"].get(symbol)
                or db.execute(
                    "SELECT 1 FROM latest WHERE strategy=? AND symbol=? "
                    "AND state IN ('reserved','bound','partial','unknown') LIMIT 1",
                    (strategy, symbol),
                ).fetchone()
            ):
                raise ValueError("already held or outstanding")
            if side == "buy" and total > funds_state["available"]:
                raise ValueError("insufficient strategy cash")
            if (side == "sell" and quantity + funds_state["reserved_sales"].get(symbol, 0)
                    > funds_state["holdings"].get(symbol, 0)):
                raise ValueError("insufficient strategy holdings")
            db.execute(
                """INSERT INTO intents (key,strategy,lot,symbol,side,quantity,limit_price,fee_buffer,metadata)
                   VALUES (:key,:strategy,:lot,:symbol,:side,:quantity,:limit_price,:fee_buffer,:metadata)""",
                {**intent, "metadata": payload},
            )
            row = {**intent, "metadata": decoded, "broker_id": None, "unsent_evidence": None,
                   "filled_qty": 0, "filled_value": 0, "fees": 0}
            return {**self._record(db, row, "reserved"), "created": True}

    @classmethod
    def _require(cls, db: sqlite3.Connection, key: str) -> dict:
        row = cls._find(db, key)
        if not row:
            raise ValueError("unknown intent")
        return row

    def claim_submission(self, key: str, *, now: datetime | None = None) -> dict | None:
        """Persist uncertainty *before* the broker boundary. Only the winner may send.

        Late retries must read order(key). A prior send attempt is never released
        merely because a quote expired. Live uses the clock under the write lock.
        """
        with self._transaction(write=True) as db:
            row = self._require(db, key)
            if row["state"] != "reserved":
                return None
            meta = row["metadata"]
            stamp = datetime.now(KST) if now is None or self._mode == "live" else now
            expires = datetime.fromisoformat(meta["expires_at"])
            if stamp.utcoffset() is None or expires.utcoffset() is None:
                raise ValueError("unverified reservation time")
            local = stamp.astimezone(KST)
            if local >= expires:
                self._record(db, {**row, "unsent_evidence": "expired_before_first_claim"}, "rejected")
                return None
            if (not is_regular(local) or local.date().isoformat() != meta["session"]
                    or (expires - local).total_seconds() > (5 if row["strategy"] in _ETF else 3)):
                raise ValueError("outside authorized reservation")
            if db.execute("SELECT 1 FROM latest WHERE state='unknown' LIMIT 1").fetchone():
                raise ValueError("unconfirmed broker order")
            return self._record(db, row, "unknown")

    def bind(self, key: str, broker_id: str) -> dict:
        """Attach a confirmed broker identity including trading session and route."""
        _identity(broker_id)
        with self._transaction(write=True) as db:
            row = self._require(db, key)
            if row["broker_id"] == broker_id:
                return row
            if row["broker_id"] is not None or row["state"] not in {"reserved", "unknown"}:
                raise ValueError("cannot rebind order")
            try:
                db.execute("UPDATE intents SET broker_id=? WHERE key=?", (broker_id, key))
            except sqlite3.IntegrityError as exc:
                raise ValueError("broker identity already bound") from exc
            return self._record(db, {**row, "broker_id": broker_id}, "bound")

    def mark_unknown(self, key: str) -> dict:
        """Keep all reservations in place until independent broker evidence arrives."""
        with self._transaction(write=True) as db:
            row = self._require(db, key)
            if row["state"] not in _ACTIVE:
                raise ValueError("order already final")
            return row if row["state"] == "unknown" else self._record(db, row, "unknown")

    def reject(self, key: str, *, unsent_evidence: str | None = None) -> dict:
        """Release a proven pre-send failure. A timeout alone is never sufficient.

        To resolve an unbound unknown the caller must independently establish
        non-submission and supply its durable audit reference here.
        """
        if unsent_evidence is not None:
            _identity(unsent_evidence)
        with self._transaction(write=True) as db:
            row = self._require(db, key)
            if row["state"] == "rejected":
                return row
            can_resolve = row["state"] == "unknown" and unsent_evidence is not None
            if (row["state"] != "reserved" and not can_resolve) or row["broker_id"] is not None:
                raise ValueError("not a pre-send rejection")
            return self._record(db, {**row, "unsent_evidence": unsent_evidence}, "rejected")

    def apply(
        self, key: str, broker_id: str, *, filled_qty: int, filled_value: int,
        fees: int | None = None, cancelled: bool = False,
    ) -> dict:
        """Apply cumulative confirmed shares, gross KRW and charges including tax.

        None means confirmed quantity and gross but charges are not yet proven.
        The shares remain sellable and cash cannot fund a purchase in this lot.
        Confirmed cancellation releases just the remaining order. Never call with
        estimated fees, an inferred cancellation, or an averaged trade price.
        Replays must repeat the cancellation flag. An unchanged share count
        cannot resolve an uncertain order without confirmed cancellation.
        """
        _identity(broker_id)
        _amount(filled_qty)
        _amount(filled_value)
        if fees is not None:
            _amount(fees)
        if type(cancelled) is not bool or (fees is not None and fees > filled_value):
            raise ValueError("invalid broker totals")
        with self._transaction(write=True) as db:
            row = self._require(db, key)
            if row["broker_id"] != broker_id:
                raise ValueError("unmatched broker identity")
            delta = filled_qty - row["filled_qty"]
            provisional = fees is None and (delta > 0 or row["fees_provisional"])
            if fees is None:
                fees = row["fees"]
            gross = filled_value - row["filled_value"]
            limit = delta * row["limit_price"]
            if (delta < 0 or filled_qty > row["quantity"] or gross < delta
                    or (not delta and gross) or fees < row["fees"]
                    or (row["side"] == "buy" and gross > limit)
                    or (row["side"] == "sell" and gross < limit)):
                raise ValueError("inconsistent cumulative evidence")
            if filled_qty == row["quantity"]:
                state = "filled"
            elif cancelled:
                state = "cancelled"
            elif row["state"] == "unknown" and not delta:
                state = "unknown"
            else:
                state = "partial" if filled_qty else "bound"
            updated = {**row, "state": state, "filled_qty": filled_qty, "filled_value": filled_value,
                       "fees": fees, "fees_provisional": provisional}
            if updated == row:
                return row
            settlement_only = (
                row["fees_provisional"] and not provisional and not delta and not gross
                and state == row["state"] and state in {"filled", "cancelled"}
            )
            if row["state"] not in _ACTIVE and not settlement_only:
                raise ValueError("order already final")
            # Confirmed fills are facts even if charges exhausted the buffer.
            # New purchases see zero available until the shortfall clears.
            return self._record(db, updated, state)
