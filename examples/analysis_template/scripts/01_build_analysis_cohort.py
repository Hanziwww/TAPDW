from __future__ import annotations

import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from tapdw_analysis.cohort import build_core_cohort, export_core_cohort  # noqa: E402


def main() -> int:
    cohort = build_core_cohort()
    csv_path, parquet_path = export_core_cohort()
    print(f"Core cohort: {len(cohort):,} encounters / {cohort['patient_id'].nunique():,} patients")
    print(f"CSV: {csv_path}")
    print(f"Parquet: {parquet_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
