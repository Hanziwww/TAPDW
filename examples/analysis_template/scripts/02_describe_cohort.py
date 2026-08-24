from __future__ import annotations

import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from tapdw_analysis.cohort import build_core_cohort  # noqa: E402
from tapdw_analysis.reporting import write_descriptive_outputs  # noqa: E402


def main() -> int:
    cohort = build_core_cohort()
    artifacts = write_descriptive_outputs(cohort)
    for name, path in artifacts.items():
        print(f"{name}: {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
