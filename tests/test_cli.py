from __future__ import annotations

from scripts.periop_pipeline.cli import build_parser


def test_documented_commands_are_available():
    parser = build_parser()
    commands = parser._subparsers._group_actions[0].choices
    expected = {
        "inventory", "extract-xls", "audit-pdf", "ocr-images", "structure",
        "extract-positions", "compile-release", "repair-release", "translate-release",
        "comprehensive-repair", "validate-release", "serve-review",
        "derive-features", "validate-features", "apply-features",
        "audit-clinical-corrections", "derive-clinical-corrections",
        "validate-clinical-corrections", "apply-clinical-corrections",
        "export-clinical-review", "import-clinical-review", "apply-clinical-review",
        "prepare-publication-release", "export-publication-source-data",
        "build-publication-figures", "build-data-descriptor", "validate-submission-package",
    }
    assert expected <= set(commands)


def test_gpu_and_concurrency_defaults():
    parser = build_parser()
    ocr = parser.parse_args(["ocr-images"])
    structure = parser.parse_args(["structure"])
    features = parser.parse_args(["derive-features"])
    corrections = parser.parse_args(["derive-clinical-corrections"])
    publication = parser.parse_args(["prepare-publication-release"])
    assert ocr.device == "gpu"
    assert structure.concurrency == 15
    assert structure.model == "deepseek-v4-flash"
    assert features.concurrency == 15
    assert features.model == "deepseek-v4-flash"
    assert features.feature_set == "tapdw-features-v1"
    assert corrections.concurrency == 15
    assert corrections.model == "deepseek-v4-flash"
    assert publication.base == "TAPDW-1.0"
    assert publication.build_revision == 5
