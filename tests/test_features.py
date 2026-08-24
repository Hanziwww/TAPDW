from datetime import datetime, timedelta

import pytest

from scripts.periop_pipeline.features import (
    _minutes_between,
    _segment_metrics,
    _threshold_summary,
)


def point(minute: int, value: float, evidence: str):
    return datetime(2025, 1, 1) + timedelta(minutes=minute), value, evidence


def test_linear_threshold_crossing_and_auc():
    result = _threshold_summary(
        [point(0, 70, "V1"), point(10, 60, "V2"), point(20, 60, "V3")],
        operator="<", threshold=65, window_minutes=20,
    )
    assert result["any"] is True
    assert result["minutes"] == pytest.approx(15.0)
    assert result["auc"] == pytest.approx(62.5)
    assert result["coverage_fraction"] == pytest.approx(1.0)


def test_exact_threshold_respects_strict_operator():
    strict = _threshold_summary(
        [point(0, 65, "V1"), point(10, 65, "V2"), point(20, 65, "V3")],
        operator="<", threshold=65, window_minutes=20,
    )
    inclusive = _threshold_summary(
        [point(0, 85, "V1"), point(10, 90, "V2"), point(20, 90, "V3")],
        operator="<=", threshold=85, window_minutes=20,
    )
    assert strict["any"] is False
    assert strict["minutes"] == 0
    assert inclusive["any"] is True


def test_gap_above_ten_minutes_is_not_interpolated():
    result = _threshold_summary(
        [point(0, 70, "V1"), point(5, 70, "V2"), point(20, 60, "V3")],
        operator="<", threshold=65, window_minutes=20,
    )
    assert result["any"] is True
    assert result["observed_minutes"] == pytest.approx(5.0)
    assert result["minutes"] == pytest.approx(0.0)
    assert result["quality_flag"] == "partial_observation"


def test_incomplete_negative_remains_null():
    result = _threshold_summary(
        [point(0, 70, "V1"), point(5, 70, "V2"), point(20, 70, "V3")],
        operator="<", threshold=65, window_minutes=20,
    )
    assert result["any"] is None
    assert result["minutes"] is None


def test_complete_negative_is_false():
    result = _threshold_summary(
        [point(0, 70, "V1"), point(10, 70, "V2"), point(20, 70, "V3")],
        operator="<", threshold=65, window_minutes=20,
    )
    assert result["any"] is False
    assert result["event_count"] == 0


def test_segment_crossing_direction_is_symmetric():
    downward = _segment_metrics(70, 60, 10, "<", 65)
    upward = _segment_metrics(60, 70, 10, "<", 65)
    assert downward == pytest.approx(upward)
    assert downward == pytest.approx((5.0, 12.5))


def test_cross_midnight_duration_and_invalid_long_duration():
    valid, error = _minutes_between("2025-01-01T23:50:00", "2025-01-01T00:10:00")
    invalid, invalid_error = _minutes_between(
        "2025-01-01T00:00:00", "2025-01-03T00:01:00"
    )
    assert valid == pytest.approx(20.0)
    assert error is None
    assert invalid is None
    assert invalid_error == "invalid_temporal_order_or_duration"
