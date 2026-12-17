"""Apply only reviewed, fully matched legacy KIS fills. No network or broker adapter."""

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "apps/api"))
from app.services.legacy_kis_fill_prices import reconcile_prices


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", required=True, type=Path)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    try:
        path = args.plan
        if path.is_symlink() or not path.is_file() or path.stat().st_mode & 0o077:
            raise ValueError("Private before-image required")
        raw = path.read_bytes()
        if hashlib.sha256(raw).hexdigest() != args.sha256:
            raise ValueError("Changed plan")
        rows = json.loads(raw)["rows"]
        engine = create_engine(
            os.environ["KAI_EXEC_DATABASE_URL"], hide_parameters=True
        )
        if engine.dialect.name != "postgresql":
            raise ValueError("Requires PostgreSQL")
        with Session(engine) as db, db.begin():
            db.execute(text("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"))
            if not args.apply:
                db.execute(text("SET TRANSACTION READ ONLY"))
            db.execute(text("SET LOCAL lock_timeout = '1s'"))
            db.execute(text("SET LOCAL statement_timeout = '10s'"))
            count = reconcile_prices(db, rows, apply=args.apply, plan_sha256=args.sha256)
            if args.apply:
                db.expire_all()
                if reconcile_prices(db, rows, apply=False):
                    raise ValueError("Incomplete repair")
        print(
            json.dumps(
                {"selected": len(rows), "affected": count, "applied": args.apply}
            )
        )
    except Exception as exc:  # noqa: BLE001 - redact database and source details
        parser.exit(1, f"Legacy price verification failed ({type(exc).__name__}).\n")


if __name__ == "__main__":
    main()
