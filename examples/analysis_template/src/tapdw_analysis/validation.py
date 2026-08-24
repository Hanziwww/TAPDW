from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from typing import Any

from .config import DATABASE_PATH, LOG_OUTPUT_DIR, METADATA_DIR, ensure_output_directories
from .db import connect_database


FORBIDDEN_EXTERNAL_COLUMNS = {
    "date_shift_days",
    "hospital_number",
    "patient_name",
    "staff_name",
    "real_surgery_date",
    "source_path",
    "api_key",
}


def sha256_file(path: Path, chunk_size: int = 8 * 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest().upper()


def _check(name: str, passed: bool, observed: Any, expected: Any = None) -> dict[str, Any]:
    return {"check": name, "passed": bool(passed), "observed": observed, "expected": expected}


def validate_dataset(*, check_checksum: bool = True) -> dict[str, Any]:
    ensure_output_directories()
    manifest_path = METADATA_DIR / "dataset_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    expected = manifest["expected_counts"]
    checks: list[dict[str, Any]] = []

    checks.append(_check("database_exists", DATABASE_PATH.is_file(), str(DATABASE_PATH), True))
    if not DATABASE_PATH.is_file():
        report = {"passed": False, "checks": checks}
        (LOG_OUTPUT_DIR / "data_validation.json").write_text(
            json.dumps(report, indent=2) + "\n", encoding="utf-8"
        )
        return report

    checks.append(_check("database_bytes", DATABASE_PATH.stat().st_size == manifest["database_bytes"], DATABASE_PATH.stat().st_size, manifest["database_bytes"]))
    if check_checksum:
        observed_hash = sha256_file(DATABASE_PATH)
        checks.append(_check("database_sha256", observed_hash == manifest["database_sha256"], observed_hash, manifest["database_sha256"]))

    connection = connect_database()
    try:
        tables = [row[0] for row in connection.execute("SHOW TABLES").fetchall()]
        checks.append(_check("table_count", len(tables) == expected["tables"], len(tables), expected["tables"]))
        for table in ("patients", "encounters", "encounter_features", "vitals_long"):
            observed = connection.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0]
            checks.append(_check(f"row_count_{table}", observed == expected[table], observed, expected[table]))

        monitor_timepoints = connection.execute(
            "SELECT count(*) FROM (SELECT DISTINCT encounter_id, time_local FROM vitals_long)"
        ).fetchone()[0]
        checks.append(_check("monitor_timepoints", monitor_timepoints == expected["monitor_timepoints"], monitor_timepoints, expected["monitor_timepoints"]))

        duplicate_encounters = connection.execute(
            "SELECT count(*) FROM (SELECT encounter_id FROM encounters GROUP BY encounter_id HAVING count(*) > 1)"
        ).fetchone()[0]
        duplicate_features = connection.execute(
            "SELECT count(*) FROM (SELECT encounter_id FROM encounter_features GROUP BY encounter_id HAVING count(*) > 1)"
        ).fetchone()[0]
        orphan_encounters = connection.execute(
            "SELECT count(*) FROM encounters e LEFT JOIN patients p USING (patient_id) WHERE p.patient_id IS NULL"
        ).fetchone()[0]
        checks.extend([
            _check("unique_encounters", duplicate_encounters == 0, duplicate_encounters, 0),
            _check("unique_encounter_features", duplicate_features == 0, duplicate_features, 0),
            _check("patient_foreign_keys", orphan_encounters == 0, orphan_encounters, 0),
        ])

        columns = connection.execute(
            "SELECT lower(column_name) FROM information_schema.columns"
        ).fetchall()
        forbidden_found = sorted({row[0] for row in columns} & FORBIDDEN_EXTERNAL_COLUMNS)
        checks.append(_check("forbidden_external_columns_absent", not forbidden_found, forbidden_found, []))
    finally:
        connection.close()

    report = {
        "dataset": "TAPDW 1.0",
        "database": str(DATABASE_PATH),
        "passed": all(item["passed"] for item in checks),
        "checks": checks,
    }
    (LOG_OUTPUT_DIR / "data_validation.json").write_text(
        json.dumps(report, indent=2) + "\n", encoding="utf-8"
    )
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate the bundled TAPDW database")
    parser.add_argument("--skip-checksum", action="store_true")
    args = parser.parse_args()
    report = validate_dataset(check_checksum=not args.skip_checksum)
    for item in report["checks"]:
        marker = "PASS" if item["passed"] else "FAIL"
        print(f"[{marker}] {item['check']}: {item['observed']}")
    print(f"Validation report: {LOG_OUTPUT_DIR / 'data_validation.json'}")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
