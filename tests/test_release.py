from scripts.periop_pipeline.release import _coerce_release_value


def test_release_schema_coercion_handles_mixed_clean_numeric_values():
    assert _coerce_release_value("encounters", "age_years_clean", 70) == 70.0
    assert _coerce_release_value("encounters", "age_years_clean", 70.0) == 70.0
    assert _coerce_release_value("encounters", "age_years_clean", "70") == 70.0
    assert _coerce_release_value("encounters", "age_years_clean", "70 years") is None


def test_release_schema_coercion_preserves_text_columns():
    assert _coerce_release_value("encounters", "encounter_id", 123) == "123"
