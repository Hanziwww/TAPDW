from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
from collections import Counter
from pathlib import Path
from typing import Any

from .common import (
    DATA_ROOT,
    RESTRICTED_ROOT,
    SILVER_ROOT,
    atomic_write_json,
    ensure_layout,
)
from .llm import DEFAULT_PROMPT_VERSION


def _emit(value: Any) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, default=str))


def _inventory(args: argparse.Namespace) -> None:
    from .inventory import build_inventory

    _emit(build_inventory(freeze=args.freeze))


def _extract_xls(args: argparse.Namespace) -> None:
    from .xls_extract import extract_all_xls

    _emit(extract_all_xls(resume=args.resume, year=args.year))


def _audit_pdf(args: argparse.Namespace) -> None:
    from .pdf_audit import audit_all_pdfs

    _emit(audit_all_pdfs(year=args.year))


def _ocr_images(args: argparse.Namespace) -> None:
    from .inventory import load_source_map
    from .ocr import OCRProcessor

    sources = [
        row
        for row in load_source_map()
        if row["extension"] in {".jpg", ".jpeg", ".png"} and (not args.year or row["year"] == args.year)
    ]
    if args.limit is not None:
        sources = sources[: args.limit]
    paths = [DATA_ROOT / Path(row["relative_path"]) for row in sources]
    source_ids: dict[str, str] = {}
    for row, path in zip(sources, paths):
        source_ids[str(path)] = row["source_file_id"]
        source_ids[str(path.resolve())] = row["source_file_id"]
    processor = OCRProcessor(
        device=args.device,
        max_retries=args.max_retries,
        score_threshold=args.score_threshold,
    )
    results = processor.process_batch(
        paths,
        source_file_ids=source_ids,
        resume=args.resume,
        retry_failed=args.retry_failed,
        workers=args.workers,
    )
    counts = Counter(str(item.get("status", "unknown")) for item in results)
    summary = {
        "selected_images": len(sources),
        "status_counts": dict(sorted(counts.items())),
        "device": processor.device,
        "startup": dict(processor.start()),
    }
    atomic_write_json(SILVER_ROOT / "ocr_run_summary.json", summary)
    _emit(summary)


def _build_evidence(args: argparse.Namespace) -> None:
    from .evidence import build_evidence_bundles

    _emit(build_evidence_bundles(year=args.year))


def _extract_positions(args: argparse.Namespace) -> None:
    from .position_ocr import extract_positions

    _emit(extract_positions(
        device=args.device,
        resume=args.resume,
        year=args.year,
        limit=args.limit,
    ))


async def _structure_async(args: argparse.Namespace) -> dict[str, Any]:
    from .evidence import build_evidence_bundles
    from .llm import DeepSeekStructurer, load_deepseek_api_key

    build_summary = build_evidence_bundles(year=args.year)
    # Validate configuration before workers are launched.  The key is never printed.
    load_deepseek_api_key()
    bundle_root = RESTRICTED_ROOT / "evidence_bundles"
    result_root = RESTRICTED_ROOT / "llm_results"
    error_root = RESTRICTED_ROOT / "llm_errors"
    result_root.mkdir(parents=True, exist_ok=True)
    error_root.mkdir(parents=True, exist_ok=True)
    bundles = sorted(bundle_root.glob("*.json"))
    if args.encounter_id:
        bundles = [path for path in bundles if path.stem == args.encounter_id]
        if not bundles:
            raise RuntimeError(f"Evidence bundle not found for encounter: {args.encounter_id}")
    if args.year:
        selected: list[Path] = []
        for path in bundles:
            payload = json.loads(path.read_text(encoding="utf-8"))
            if payload.get("candidate_encounter", {}).get("acquisition_year") == args.year:
                selected.append(path)
        bundles = selected
    if args.limit is not None:
        bundles = bundles[: args.limit]

    pending: list[Path] = []
    resumed = 0
    for path in bundles:
        target = result_root / path.name
        if args.resume and target.exists():
            resumed += 1
        else:
            pending.append(path)

    queue: asyncio.Queue[Path | None] = asyncio.Queue()
    for path in pending:
        queue.put_nowait(path)
    worker_count = min(max(1, args.concurrency), max(1, len(pending)))
    for _ in range(worker_count):
        queue.put_nowait(None)
    counts: Counter[str] = Counter()
    write_lock = asyncio.Lock()

    async with DeepSeekStructurer(
        model=args.model,
        concurrency=args.concurrency,
        prompt_version=args.prompt_version,
    ) as structurer:
        async def worker() -> None:
            while True:
                path = await queue.get()
                try:
                    if path is None:
                        return
                    packet = json.loads(path.read_text(encoding="utf-8"))
                    encounter_id = str(packet["encounter_id"])
                    try:
                        result = await structurer.structure_encounter(packet, encounter_id=encounter_id)
                        atomic_write_json(result_root / f"{encounter_id}.json", result)
                        (error_root / f"{encounter_id}.json").unlink(missing_ok=True)
                        async with write_lock:
                            counts["completed"] += 1
                    except Exception as exc:
                        safe_message = re.sub(
                            r"sk-[A-Za-z0-9_-]{8,}", "[REDACTED_API_KEY]", str(exc)
                        )
                        atomic_write_json(error_root / f"{encounter_id}.json", {
                            "encounter_id": encounter_id,
                            "status": "failed",
                            "error_type": type(exc).__name__,
                            "error_message": safe_message[:1000],
                        })
                        async with write_lock:
                            counts["failed"] += 1
                finally:
                    queue.task_done()

        workers = [asyncio.create_task(worker()) for _ in range(worker_count)]
        await queue.join()
        await asyncio.gather(*workers)
    return {
        "evidence": build_summary,
        "selected_encounters": len(bundles),
        "resumed": resumed,
        "processed_now": len(pending),
        "status_counts": dict(sorted(counts.items())),
        "model": args.model,
        "global_concurrency": args.concurrency,
    }


def _structure(args: argparse.Namespace) -> None:
    _emit(asyncio.run(_structure_async(args)))


def _compile_release(args: argparse.Namespace) -> None:
    from .release import compile_release

    _emit(compile_release(args.release_id, force=args.force))


def _repair_release(args: argparse.Namespace) -> None:
    from .repair import repair_release

    _emit(repair_release(args.source_release_id, args.release_id, force=args.force))


def _translate_release(args: argparse.Namespace) -> None:
    from .english import translate_release

    _emit(translate_release(
        args.source_release_id,
        args.release_id,
        model=args.model,
        concurrency=args.concurrency,
        batch_size=args.batch_size,
        force=args.force,
    ))


def _comprehensive_repair(args: argparse.Namespace) -> None:
    from .comprehensive import comprehensive_repair_release

    _emit(comprehensive_repair_release(
        args.source_release_id,
        args.release_id,
        force=args.force,
    ))


def _validate_release(args: argparse.Namespace) -> None:
    if args.release_id == "TAPDW-1.0":
        from .clinical_corrections import validate_clinical_corrections

        _emit(validate_clinical_corrections(strict=args.strict))
        return
    from .release import validate_release

    _emit(validate_release(args.release_id, strict=args.strict))


def _audit_supplement(args: argparse.Namespace) -> None:
    from .supplement import audit_supplement

    _emit(audit_supplement(dry_run=args.dry_run))


def _match_supplement(args: argparse.Namespace) -> None:
    from .supplement import match_supplement

    _emit(asyncio.run(match_supplement(
        model=args.model,
        concurrency=args.concurrency,
        resume=args.resume,
    )))


def _apply_supplement(args: argparse.Namespace) -> None:
    from .supplement import apply_supplement

    _emit(apply_supplement(base=args.base, overwrite=args.overwrite))


def _validate_supplement(args: argparse.Namespace) -> None:
    from .supplement import validate_supplement

    _emit(validate_supplement(strict=args.strict))


def _derive_features(args: argparse.Namespace) -> None:
    from .features import derive_features

    _emit(asyncio.run(derive_features(
        base=args.base,
        feature_set=args.feature_set,
        model=args.model,
        concurrency=args.concurrency,
        resume=args.resume,
    )))


def _validate_features(args: argparse.Namespace) -> None:
    from .features import validate_features

    _emit(validate_features(strict=args.strict))


def _apply_features(args: argparse.Namespace) -> None:
    from .features import apply_features

    _emit(apply_features(base=args.base, overwrite=args.overwrite))


def _audit_clinical_corrections(args: argparse.Namespace) -> None:
    from .clinical_corrections import audit_clinical_corrections

    _emit(audit_clinical_corrections(dry_run=args.dry_run))


def _derive_clinical_corrections(args: argparse.Namespace) -> None:
    from .clinical_corrections import derive_clinical_corrections

    _emit(asyncio.run(derive_clinical_corrections(
        base=args.base, model=args.model, concurrency=args.concurrency, resume=args.resume,
    )))


def _validate_clinical_corrections(args: argparse.Namespace) -> None:
    from .clinical_corrections import validate_clinical_corrections

    _emit(validate_clinical_corrections(strict=args.strict))


def _apply_clinical_corrections(args: argparse.Namespace) -> None:
    from .clinical_corrections import apply_clinical_corrections

    _emit(apply_clinical_corrections(base=args.base, overwrite=args.overwrite))


def _export_clinical_review(args: argparse.Namespace) -> None:
    from .clinical_corrections import export_clinical_review

    _emit(export_clinical_review(release_id=args.release_id))


def _import_clinical_review(args: argparse.Namespace) -> None:
    from .clinical_corrections import import_clinical_review

    _emit(import_clinical_review(workbook=Path(args.workbook), dry_run=args.dry_run))


def _apply_clinical_review(args: argparse.Namespace) -> None:
    from .clinical_corrections import apply_clinical_review

    _emit(apply_clinical_review(base=args.base, overwrite=args.overwrite))


def _prepare_publication_release(args: argparse.Namespace) -> None:
    from .publication import prepare_publication_release

    _emit(prepare_publication_release(base=args.base, build_revision=args.build_revision))


def _export_publication_source_data(args: argparse.Namespace) -> None:
    from .publication import export_publication_source_data

    _emit(export_publication_source_data(release=args.release))


def _build_publication_figures(args: argparse.Namespace) -> None:
    from .publication_figures import build_publication_figures

    _emit(build_publication_figures(build_all=args.all, backend=args.backend))


def _build_data_descriptor(args: argparse.Namespace) -> None:
    from .publication_manuscript import build_data_descriptor

    _emit(build_data_descriptor())


def _validate_submission_package(args: argparse.Namespace) -> None:
    from .publication import validate_submission_package

    _emit(validate_submission_package(strict=args.strict))


def _serve_review(args: argparse.Namespace) -> None:
    from .review import serve_review

    if args.host not in {"127.0.0.1", "localhost", "::1"}:
        raise RuntimeError("Review server is restricted to loopback addresses")
    serve_review(host=args.host, port=args.port, release_id=args.release_id)


def _status(_: argparse.Namespace) -> None:
    from .common import BRONZE_ROOT, RELEASE_ROOT

    values = {
        "inventory_frozen": (RESTRICTED_ROOT / "source_baseline.json").exists(),
        "source_registry": (BRONZE_ROOT / "source_files.parquet").exists(),
        "xls_encounter_candidates": len(list((SILVER_ROOT / "encounter_candidates").glob("*.json"))),
        "vitals_parts": len(list((SILVER_ROOT / "vitals_long").glob("**/*.parquet"))),
        "pdf_audit": (SILVER_ROOT / "pdf_audit.parquet").exists(),
        "ocr_cache_records": len(list((RESTRICTED_ROOT / "ocr_cache").glob("**/*.json"))),
        "evidence_bundles": len(list((RESTRICTED_ROOT / "evidence_bundles").glob("*.json"))),
        "llm_results": len(list((RESTRICTED_ROOT / "llm_results").glob("*.json"))),
        "releases": sorted(path.name for path in RELEASE_ROOT.iterdir()) if RELEASE_ROOT.exists() else [],
    }
    _emit(values)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="structured-pipeline",
        description="Resumable Bronze-Silver-Gold extraction for thoracic anesthesia records.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    inventory = subparsers.add_parser("inventory", help="Freeze the immutable source registry")
    inventory.add_argument("--freeze", action=argparse.BooleanOptionalAction, default=True)
    inventory.set_defaults(func=_inventory)

    xls = subparsers.add_parser("extract-xls", help="Parse XLS monitoring data")
    xls.add_argument("--resume", action=argparse.BooleanOptionalAction, default=True)
    xls.add_argument("--year")
    xls.set_defaults(func=_extract_xls)

    pdf = subparsers.add_parser("audit-pdf", help="Pair PDFs to XLS and audit duplicated values")
    pdf.add_argument("--resume", action=argparse.BooleanOptionalAction, default=True)
    pdf.add_argument("--year")
    pdf.set_defaults(func=_audit_pdf)

    ocr = subparsers.add_parser("ocr-images", help="Run local OCR with strict GPU default")
    ocr.add_argument("--device", default="gpu", choices=("gpu", "windows"))
    ocr.add_argument("--workers", default="auto")
    ocr.add_argument("--resume", action=argparse.BooleanOptionalAction, default=True)
    ocr.add_argument("--retry-failed", action="store_true")
    ocr.add_argument("--max-retries", type=int, default=2)
    ocr.add_argument("--score-threshold", type=float, default=0.0)
    ocr.add_argument("--year")
    ocr.add_argument("--limit", type=int)
    ocr.set_defaults(func=_ocr_images)

    evidence = subparsers.add_parser("build-evidence", help="Build per-encounter evidence packets")
    evidence.add_argument("--year")
    evidence.set_defaults(func=_build_evidence)

    positions = subparsers.add_parser(
        "extract-positions", help="Extract surgical position from primary-chart footer regions"
    )
    positions.add_argument("--device", default="gpu", choices=("gpu",))
    positions.add_argument("--resume", action=argparse.BooleanOptionalAction, default=True)
    positions.add_argument("--year")
    positions.add_argument("--limit", type=int)
    positions.set_defaults(func=_extract_positions)

    structure = subparsers.add_parser("structure", help="Run extractor, blind reviewer, and judge")
    structure.add_argument("--model", default="deepseek-v4-flash")
    structure.add_argument("--concurrency", type=int, default=15)
    structure.add_argument("--prompt-version", default=DEFAULT_PROMPT_VERSION)
    structure.add_argument("--resume", action=argparse.BooleanOptionalAction, default=True)
    structure.add_argument("--year")
    structure.add_argument("--encounter-id")
    structure.add_argument("--limit", type=int)
    structure.set_defaults(func=_structure)

    compile_command = subparsers.add_parser("compile-release", help="Compile DuckDB, Parquet and CSV")
    compile_command.add_argument("--release-id", required=True)
    compile_command.add_argument("--force", action="store_true")
    compile_command.set_defaults(func=_compile_release)

    repair_command = subparsers.add_parser(
        "repair-release", help="Rebuild analysis tables from retained structured values"
    )
    repair_command.add_argument("--source-release-id", required=True)
    repair_command.add_argument("--release-id", required=True)
    repair_command.add_argument("--force", action="store_true")
    repair_command.set_defaults(func=_repair_release)

    translate_command = subparsers.add_parser(
        "translate-release", help="Create an English-only release with Excel-compatible CSV files"
    )
    translate_command.add_argument("--source-release-id", required=True)
    translate_command.add_argument("--release-id", required=True)
    translate_command.add_argument("--model", default="deepseek-v4-flash")
    translate_command.add_argument("--concurrency", type=int, default=15)
    translate_command.add_argument("--batch-size", type=int, default=30)
    translate_command.add_argument("--force", action="store_true")
    translate_command.set_defaults(func=_translate_release)

    comprehensive_command = subparsers.add_parser(
        "comprehensive-repair",
        help="Apply evidence-grounded demographic, time, category, unit, and position repairs",
    )
    comprehensive_command.add_argument("--source-release-id", required=True)
    comprehensive_command.add_argument("--release-id", required=True)
    comprehensive_command.add_argument("--force", action="store_true")
    comprehensive_command.set_defaults(func=_comprehensive_repair)

    validate = subparsers.add_parser("validate-release", help="Validate completeness and consistency")
    validate.add_argument("--release-id", required=True)
    validate.add_argument("--strict", action="store_true")
    validate.set_defaults(func=_validate_release)

    supplement_audit = subparsers.add_parser(
        "audit-supplement", help="Freeze and audit supplemental surgical registries"
    )
    supplement_audit.add_argument("--dry-run", action="store_true")
    supplement_audit.set_defaults(func=_audit_supplement)

    supplement_match = subparsers.add_parser(
        "match-supplement", help="Match supplemental rows to existing encounters"
    )
    supplement_match.add_argument("--model", default="deepseek-v4-flash")
    supplement_match.add_argument("--concurrency", type=int, default=15)
    supplement_match.add_argument("--resume", action=argparse.BooleanOptionalAction, default=True)
    supplement_match.set_defaults(func=_match_supplement)

    supplement_apply = subparsers.add_parser(
        "apply-supplement", help="Build and atomically apply the TAPDW 1.0 supplement"
    )
    supplement_apply.add_argument("--base", default="TAPDW-1.0")
    supplement_apply.add_argument("--overwrite", action="store_true")
    supplement_apply.set_defaults(func=_apply_supplement)

    supplement_validate = subparsers.add_parser(
        "validate-supplement", help="Strictly validate the supplemented TAPDW 1.0 release"
    )
    supplement_validate.add_argument("--strict", action="store_true")
    supplement_validate.set_defaults(func=_validate_supplement)

    feature_derive = subparsers.add_parser(
        "derive-features", help="Derive the versioned TAPDW research feature layer"
    )
    feature_derive.add_argument("--base", default="TAPDW-1.0")
    feature_derive.add_argument("--feature-set", default="tapdw-features-v1")
    feature_derive.add_argument("--model", default="deepseek-v4-flash")
    feature_derive.add_argument("--concurrency", type=int, default=15)
    feature_derive.add_argument("--resume", action=argparse.BooleanOptionalAction, default=True)
    feature_derive.set_defaults(func=_derive_features)

    feature_validate = subparsers.add_parser(
        "validate-features", help="Strictly validate the TAPDW research feature layer"
    )
    feature_validate.add_argument("--strict", action="store_true")
    feature_validate.set_defaults(func=_validate_features)

    feature_apply = subparsers.add_parser(
        "apply-features", help="Atomically publish TAPDW 1.0 build revision 3"
    )
    feature_apply.add_argument("--base", default="TAPDW-1.0")
    feature_apply.add_argument("--overwrite", action="store_true")
    feature_apply.set_defaults(func=_apply_features)

    corrections_audit = subparsers.add_parser(
        "audit-clinical-corrections", help="Audit medication, OLV, and registry-chart time conflicts"
    )
    corrections_audit.add_argument("--dry-run", action="store_true")
    corrections_audit.set_defaults(func=_audit_clinical_corrections)

    corrections_derive = subparsers.add_parser(
        "derive-clinical-corrections", help="Build canonical medications, OLV, and the review queue"
    )
    corrections_derive.add_argument("--base", default="TAPDW-1.0")
    corrections_derive.add_argument("--model", default="deepseek-v4-flash")
    corrections_derive.add_argument("--concurrency", type=int, default=15)
    corrections_derive.add_argument("--resume", action=argparse.BooleanOptionalAction, default=True)
    corrections_derive.set_defaults(func=_derive_clinical_corrections)

    corrections_validate = subparsers.add_parser(
        "validate-clinical-corrections", help="Strictly validate TAPDW build revision 4"
    )
    corrections_validate.add_argument("--strict", action="store_true")
    corrections_validate.set_defaults(func=_validate_clinical_corrections)

    corrections_apply = subparsers.add_parser(
        "apply-clinical-corrections", help="Atomically publish TAPDW 1.0 build revision 4"
    )
    corrections_apply.add_argument("--base", default="TAPDW-1.0")
    corrections_apply.add_argument("--overwrite", action="store_true")
    corrections_apply.set_defaults(func=_apply_clinical_corrections)

    clinical_review_export = subparsers.add_parser(
        "export-clinical-review", help="Create the restricted revision-4 clinical review workbook"
    )
    clinical_review_export.add_argument("--release-id", default="TAPDW-1.0")
    clinical_review_export.set_defaults(func=_export_clinical_review)

    clinical_review_import = subparsers.add_parser(
        "import-clinical-review", help="Validate and import restricted clinical review decisions"
    )
    clinical_review_import.add_argument("--workbook", required=True)
    clinical_review_import.add_argument("--dry-run", action="store_true")
    clinical_review_import.set_defaults(func=_import_clinical_review)

    clinical_review_apply = subparsers.add_parser(
        "apply-clinical-review", help="Atomically publish TAPDW 1.0 build revision 5"
    )
    clinical_review_apply.add_argument("--base", default="TAPDW-1.0")
    clinical_review_apply.add_argument("--overwrite", action="store_true")
    clinical_review_apply.set_defaults(func=_apply_clinical_review)

    publication_prepare = subparsers.add_parser(
        "prepare-publication-release",
        help="Build the privacy-repaired controlled candidate and publication metadata",
    )
    publication_prepare.add_argument("--base", default="TAPDW-1.0")
    publication_prepare.add_argument("--build-revision", type=int, default=5)
    publication_prepare.set_defaults(func=_prepare_publication_release)

    publication_source_data = subparsers.add_parser(
        "export-publication-source-data",
        help="Export versioned manuscript statistics and panel-level source data",
    )
    publication_source_data.add_argument("--release", default="TAPDW-1.0")
    publication_source_data.set_defaults(func=_export_publication_source_data)

    publication_figures = subparsers.add_parser(
        "build-publication-figures",
        help="Render independent Python panels and assemble publication figures",
    )
    publication_figures.add_argument("--all", action="store_true")
    publication_figures.add_argument("--backend", default="python", choices=("python",))
    publication_figures.set_defaults(func=_build_publication_figures)

    publication_manuscript = subparsers.add_parser(
        "build-data-descriptor",
        help="Compile the authoritative LaTeX Data Descriptor and review PDF",
    )
    publication_manuscript.set_defaults(func=_build_data_descriptor)

    publication_validate = subparsers.add_parser(
        "validate-submission-package",
        help="Validate manuscript, figures, source data, privacy, and readiness blockers",
    )
    publication_validate.add_argument("--strict", action="store_true")
    publication_validate.set_defaults(func=_validate_submission_package)

    review = subparsers.add_parser("serve-review", help="Serve a local deidentified review summary")
    review.add_argument("--host", default="127.0.0.1")
    review.add_argument("--port", type=int, default=8765)
    review.add_argument("--release-id")
    review.set_defaults(func=_serve_review)

    status = subparsers.add_parser("status", help="Show checkpoint counts")
    status.set_defaults(func=_status)
    return parser


def main(argv: list[str] | None = None) -> int:
    ensure_layout()
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        args.func(args)
    except KeyboardInterrupt:
        return 130
    except Exception as exc:
        print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
