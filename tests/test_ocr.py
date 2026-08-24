from __future__ import annotations

from pathlib import Path

from PIL import Image

from scripts.periop_pipeline.ocr import OCRProcessor, RawOCRBlock


class FakeAdapter:
    engine_name = "fake"
    model_name = "fake-chinese"
    device = "gpu"

    def start(self, *, warmup=True):
        return {"device": self.device, "warmup": warmup}

    def recognize(self, image_path: Path):
        return [RawOCRBlock("姓名", ((10, 10), (70, 10), (70, 30), (10, 30)), 0.99)]

    def recover_after_failure(self):
        return None


def test_ocr_cache_keeps_text_geometry_and_no_curve_digitization(tmp_path):
    image_path = tmp_path / "case_1_image.jpg"
    Image.new("RGB", (200, 100), "white").save(image_path)
    processor = OCRProcessor(cache_dir=tmp_path / "cache", adapter=FakeAdapter())
    result = processor.process_image(image_path, source_file_id="source-1")
    assert result["status"] == "success"
    assert result["processor"]["chart_curve_digitization"] is False
    assert result["blocks"][0]["text"] == "姓名"
    assert result["blocks"][0]["normalized_bbox"] == [0.05, 0.1, 0.35, 0.3]
    assert processor.load_cached(image_path, source_file_id="source-1") == result
