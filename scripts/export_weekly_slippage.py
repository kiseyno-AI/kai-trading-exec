#!/usr/bin/env python3
"""Export aggregate KRX slippage from KAI_EXEC_DATABASE_URL, without broker calls."""
from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from datetime import date, datetime, time, timedelta
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine, make_url
from sqlalchemy.orm import Session

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "apps" / "api"))

from app.services.weekly_slippage import KST, weekly_slippage


def _engine() -> Engine:
    url = make_url(os.environ["KAI_EXEC_DATABASE_URL"])
    if url.get_backend_name() == "postgresql":
        return create_engine(url, connect_args={"connect_timeout": 5}, hide_parameters=True)
    if url.get_backend_name() == "sqlite" and url.database:
        path = Path(url.database).resolve(strict=True)
        return create_engine(f"sqlite:///{path.as_uri()}?mode=ro&uri=true")
    raise ValueError("expected PostgreSQL or local SQLite")


def _export(week: date, directory: Path) -> str:
    engine = _engine()
    try:
        with Session(engine, autoflush=False) as db:
            if engine.dialect.name == "postgresql":
                db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
                db.execute(text("SET LOCAL statement_timeout='15s'"))
                db.execute(text("SET LOCAL lock_timeout='1s'"))
            else:
                db.execute(text("PRAGMA query_only=ON"))
                db.execute(text("BEGIN"))
            result = weekly_slippage(db, week_start=week)
    finally:
        engine.dispose()
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    target = directory / f"{week.isoformat()}.slippage.json"
    body = json.dumps(result, sort_keys=True, allow_nan=False).encode("utf-8")
    with tempfile.NamedTemporaryFile(dir=directory) as output:
        output.write(body)
        output.flush()
        os.fsync(output.fileno())
        try:
            os.link(output.name, target)
        except FileExistsError:
            if target.is_symlink() or target.read_bytes() != body:
                raise
            return "reused"
    return "saved"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--week-start", type=date.fromisoformat, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    try:
        friday = datetime.combine(args.week_start + timedelta(days=4), time(18), KST)
        if args.week_start.weekday() or friday > datetime.now(KST):
            parser.error("expected Monday of a completed trading week (after Friday 18:00 KST)")
        status = _export(args.week_start, args.output_dir)
    except FileExistsError:
        parser.exit(1, "refusing to replace an existing slippage snapshot\n")
    except Exception as exc:  # noqa: BLE001 - redact all database details
        # Never include database URLs, row contents, or driver messages.
        parser.exit(1, f"slippage export failed ({type(exc).__name__})\n")
    print(json.dumps({"status": status, "week_start": args.week_start.isoformat()}))


if __name__ == "__main__":
    main()
