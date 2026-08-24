from __future__ import annotations

from scripts.periop_pipeline.xls_extract import _clean_value, _demographics


def test_chinese_demographic_labels_are_not_mojibake():
    values = ("姓名", "张三", "性别", "男", "年龄", 51, "体重", 67, "身高", 170, None)
    parsed = _demographics(values)
    assert parsed == {"姓名": "张三", "性别": "男", "年龄": "51", "体重": "67", "身高": "170"}


def test_zero_and_raw_value_are_distinguished():
    cleaned = _clean_value("40", 0)
    assert cleaned["value_numeric"] == 0
    assert cleaned["is_zero"] is True
    assert cleaned["value_clean"] is None
    assert cleaned["quality_flag"] == "possible_not_measured_zero"
