from scripts.periop_pipeline.repair import (
    _boolean,
    _number,
    _shift_partial_temporal,
    _unit_from_value,
)


def test_repair_numeric_and_unit_parsing():
    assert _number("14.244ug") == 14.244
    assert _number("10 ml/h") == 10.0
    assert _unit_from_value("14.244ug") == "ug"
    assert _unit_from_value("10 ml/h") == "ml/h"


def test_repair_boolean_parsing():
    assert _boolean(True) is True
    assert _boolean("yes") is True
    assert _boolean("0") is False
    assert _boolean("unknown") is None


def test_partial_dates_use_existing_patient_offset():
    context = {"source_year": 2025, "date_shift_days": 2}
    assert _shift_partial_temporal("03-18 10:35", "event_time", context) == "2025-03-20 10:35:00"
    assert _shift_partial_temporal("2025-03-18", "handover_date", context) == "2025-03-18"
