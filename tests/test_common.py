from __future__ import annotations

from datetime import date

from scripts.periop_pipeline import common


def test_shifted_date_handles_date_and_datetime(monkeypatch):
    monkeypatch.setattr(common, "date_shift_days", lambda patient_id: 3)
    assert common.shifted_date(date(2024, 1, 1), "PATIENT") == "2024-01-04"
    assert common.shifted_date("2024-01-01T12:30:00", "PATIENT") == "2024-01-04T12:30:00"


def test_source_writes_are_rejected():
    candidate = common.DATA_ROOT / "forbidden.csv"
    try:
        common.ensure_not_source(candidate)
    except RuntimeError as exc:
        assert "immutable source" in str(exc)
    else:
        raise AssertionError("source write was not rejected")
