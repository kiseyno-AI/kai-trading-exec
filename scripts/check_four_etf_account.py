"""Check separate ETF account credentials and cached token offline. --query adds KIS GETs only."""

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "apps/api"))
from app.core.config import load_settings
from app.services.four_preflight import check_etf_account


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--etf-env", type=Path, required=True, help="Absolute path to the private ETF settings file")
    parser.add_argument("--query", action="store_true", help="Query live ETF balance, quotes and conditional capacity")
    args = parser.parse_args()
    try:
        report = check_etf_account(load_settings(), args.etf_env, query=args.query)
    except Exception:  # noqa: BLE001 - Never print settings validation errors or broker details.
        report = {"status": "preflight_failed", "order_authorized": False, "leverage_eligibility": "UNKNOWN"}
    print(json.dumps(report, sort_keys=True))
    return 0 if report["status"] in {"offline_checked", "observed"} else 1


if __name__ == "__main__":
    sys.exit(main())
