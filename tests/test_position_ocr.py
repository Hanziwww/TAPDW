from scripts.periop_pipeline.position_ocr import normalize_position_text


def test_chinese_surgical_position_normalization():
    assert normalize_position_text("手术体位 左侧卧位") == "left_lateral_decubitus"
    assert normalize_position_text("手术体位：右侧卧位") == "right_lateral_decubitus"
    assert normalize_position_text("手术体位 仰卧位") == "supine"
    assert normalize_position_text("无关文本") is None
