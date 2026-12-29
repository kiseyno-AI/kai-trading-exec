"""Review one unsent KIS stop. Quiesce Exec dispatch before applying the reviewed correction."""

import argparse
import json
import sys
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "apps/api"))
from app.core.config import load_settings
from app.services.unsent_protective_stop import (
    StopEvidenceError,
    retire_unsent_protective_stop,
)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--order-id", required=True)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--dispatch-stopped", action="store_true")
    args = parser.parse_args()
    if args.apply and not args.dispatch_stopped:
        parser.error("Stop Exec dispatch before applying the correction")
    try:
        settings = load_settings()
        engine = create_engine(settings.database_url, hide_parameters=True)
        if engine.dialect.name != "postgresql":
            raise ValueError("PostgreSQL required")
        with Session(engine, autoflush=False) as db, db.begin():
            db.execute(text("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"))
            if not args.apply:
                db.execute(text("SET TRANSACTION READ ONLY"))
            db.execute(text("SET LOCAL lock_timeout = '1s'"))
            db.execute(text("SET LOCAL statement_timeout = '10s'"))
            result = retire_unsent_protective_stop(
                settings=settings, db=db, order_id=args.order_id,
                symbol=args.symbol, apply=args.apply,
            )
        print(json.dumps({"eligible": result["eligible"], "applied": result["applied"]}))
    except StopEvidenceError as exc:
        parser.exit(1, f"Protective stop verification refused ({exc}).\n")
    except Exception as exc:  # noqa: BLE001 - never print account or database details
        parser.exit(1, f"Protective stop verification failed ({type(exc).__name__}).\n")


if __name__ == "__main__":
    main()
