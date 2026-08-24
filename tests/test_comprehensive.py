from scripts.periop_pipeline.comprehensive import (
    classify_anesthesia_event,
    classify_clinical_event,
    classify_fluid,
    classify_procedure,
    _interval_minutes,
    normalize_position,
    normalize_route,
    normalize_unit,
)


def test_landmark_and_clinical_event_classification():
    assert classify_anesthesia_event("Anesthesia start") == "anesthesia_start"
    assert classify_anesthesia_event("Surgery end") == "procedure_end"
    assert classify_anesthesia_event("Endotracheal intubation") == "airway"
    assert classify_clinical_event("PACU admission") == "recovery"
    assert classify_clinical_event("Arterial line catheterization") == "vascular_access"


def test_procedure_and_fluid_classification():
    assert classify_procedure("Right upper lobectomy") == "lung_resection"
    assert classify_procedure("Mediastinal mass resection") == "mediastinal_procedure"
    assert classify_fluid("Urine output") == "urine_output"
    assert classify_fluid("Ringer solution") == "crystalloid"


def test_unit_route_and_position_normalization():
    assert normalize_unit("ml/hr") == "mL/h"
    assert normalize_unit("ug/kg/min") == "µg/kg/min"
    assert normalize_route("IVGTT") == "intravenous_infusion"
    assert normalize_position("Left lateral position") == "left_lateral_decubitus"


def test_temporal_interval_validation_handles_dates_and_midnight():
    assert _interval_minutes("2025-01-01 10:00:00", "2025-01-01 12:30:00") == 150
    assert _interval_minutes("23:30", "00:15") == 45
    assert _interval_minutes("2025-01-01 12:00:00", "2025-01-01 10:00:00") == -120
