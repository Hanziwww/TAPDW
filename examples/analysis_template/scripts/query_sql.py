from __future__ import annotations

import argparse
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from tapdw_analysis.db import execute_sql_file  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Run a read-only SQL file against TAPDW")
    parser.add_argument("sql_file", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    result = execute_sql_file(args.sql_file)
    print(result.head(20).to_string(index=False))
    print(f"Rows returned: {len(result):,}")
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        if args.output.suffix.lower() == ".parquet":
            result.to_parquet(args.output, index=False)
        else:
            result.to_csv(args.output, index=False, encoding="utf-8-sig")
        print(f"Saved: {args.output.resolve()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
