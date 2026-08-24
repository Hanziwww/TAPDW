from __future__ import annotations

from datetime import date

from scripts.periop_pipeline.supplement import (
    _category,
    _circular_delta,
    _is_missing,
    _normalize_hospital_number,
    _shifted_temporal_values,
    _split_staff,
)


def test_placeholder_62_is_context_sensitive() -> None:
    assert not _is_missing("62", "age_years")
    assert _is_missing("62", "anesthesia_start")
    assert _is_missing("62", "surgeon")


def test_hospital_number_and_english_categories() -> None:
    assert _normalize_hospital_number("001234.0") == "1234"
    assert _category("surgery_urgency", "择期") == "elective"
    assert _category("asa_class", "Ⅲ级") == "III"


def test_time_delta_wraps_across_midnight() -> None:
    assert _circular_delta("23:58", "00:02") == 4


def test_cross_midnight_sequence_uses_shifted_date() -> None:
    record = {
        "real_surgery_date": date(2025, 1, 1).isoformat(),
        "values": {
            "operating_room_entry": "23:30",
            "anesthesia_start": "23:45",
            "procedure_start": "23:55",
            "procedure_end": "01:00",
            "anesthesia_end": "01:10",
            "operating_room_exit": "01:20",
        },
    }
    values, crossed, issues = _shifted_temporal_values(record, 10)
    assert crossed
    assert not issues
    assert values["operating_room_entry"].startswith("2025-01-11")
    assert values["procedure_end"].startswith("2025-01-12")


def test_staff_split_discards_placeholders() -> None:
    assert _split_staff("张三、李四 62 同学2人") == ["张三", "李四"]
