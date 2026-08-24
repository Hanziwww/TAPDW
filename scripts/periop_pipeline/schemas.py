"""Canonical schemas and clinical cleaning metadata for the perioperative pipeline.

This module is deliberately dependency free.  It is the single source of truth
for column order, DuckDB storage types, relational metadata, model output shape,
and monitor-channel cleaning.  Raw values are never discarded: cleaning helpers
return a separate ``value_clean`` and an explicit quality flag.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from typing import Any, Mapping


# DuckDB accepts these type names directly.  Dict insertion order is the contract
# used by CSV, Parquet and DuckDB writers.
TABLE_SCHEMAS: dict[str, dict[str, str]] = {
    "source_files": {
        "source_file_id": "VARCHAR",
        "year": "SMALLINT",
        "acquisition_batch": "VARCHAR",
        "batch_date": "DATE",
        "packet_id": "VARCHAR",
        "patient_id": "VARCHAR",
        "source_case_id_raw": "VARCHAR",
        "relative_path": "VARCHAR",
        "role": "VARCHAR",
        "role_suffix_raw": "VARCHAR",
        "sequence_raw": "VARCHAR",
        "laterality_raw": "VARCHAR",
        "timepoint_raw": "VARCHAR",
        "extension": "VARCHAR",
        "mime_type": "VARCHAR",
        "size_bytes": "BIGINT",
        "sha256": "VARCHAR",
        "duplicate_group_id": "VARCHAR",
        "duplicate_count": "INTEGER",
        "disposition": "VARCHAR",
        "clinical_state": "VARCHAR",
        "image_width": "INTEGER",
        "image_height": "INTEGER",
        "pdf_pages": "INTEGER",
        "parse_status": "VARCHAR",
        "parse_error": "VARCHAR",
        "frozen_at": "TIMESTAMPTZ",
    },
    "case_packets": {
        "packet_id": "VARCHAR",
        "patient_id": "VARCHAR",
        "source_case_id_raw": "VARCHAR",
        "year": "SMALLINT",
        "acquisition_batch": "VARCHAR",
        "batch_date": "DATE",
        "source_count": "INTEGER",
        "xls_count": "INTEGER",
        "pdf_count": "INTEGER",
        "image_count": "INTEGER",
        "roles_json": "JSON",
        "date_candidates_json": "JSON",
        "packet_status": "VARCHAR",
        "review_status": "VARCHAR",
        "created_at": "TIMESTAMPTZ",
    },
    "patients": {
        "patient_id": "VARCHAR",
        "source_case_id_raw": "VARCHAR",
        "linkage_basis": "VARCHAR",
        "linkage_status": "VARCHAR",
        "sex_raw": "VARCHAR",
        "sex_clean": "VARCHAR",
        "birth_date_raw": "VARCHAR",
        "birth_date_clean": "DATE",
        "birth_date_precision": "VARCHAR",
        "date_shift_days": "SMALLINT",
        "review_status": "VARCHAR",
        "created_at": "TIMESTAMPTZ",
        "updated_at": "TIMESTAMPTZ",
    },
    "encounters": {
        "encounter_id": "VARCHAR",
        "patient_id": "VARCHAR",
        "packet_id": "VARCHAR",
        "candidate_xls_source_file_id": "VARCHAR",
        "encounter_date_raw": "VARCHAR",
        "encounter_date_clean": "DATE",
        "encounter_date_shifted": "DATE",
        "date_precision": "VARCHAR",
        "date_is_inferred": "BOOLEAN",
        "date_confidence": "DOUBLE",
        "date_alternatives_json": "JSON",
        "date_inference_basis": "VARCHAR",
        "date_conflict": "BOOLEAN",
        "age_raw": "VARCHAR",
        "age_years_clean": "DOUBLE",
        "sex_raw": "VARCHAR",
        "sex_clean": "VARCHAR",
        "weight_raw": "VARCHAR",
        "weight_kg_clean": "DOUBLE",
        "height_raw": "VARCHAR",
        "height_cm_clean": "DOUBLE",
        "bmi_clean": "DOUBLE",
        "asa_class_raw": "VARCHAR",
        "asa_class_clean": "VARCHAR",
        "blood_type_raw": "VARCHAR",
        "blood_type_clean": "VARCHAR",
        "location_raw": "VARCHAR",
        "location_clean": "VARCHAR",
        "anesthesia_type_raw": "VARCHAR",
        "anesthesia_type_clean": "VARCHAR",
        "anesthesia_start_raw": "VARCHAR",
        "anesthesia_start_clean": "TIMESTAMP",
        "anesthesia_end_raw": "VARCHAR",
        "anesthesia_end_clean": "TIMESTAMP",
        "procedure_start_raw": "VARCHAR",
        "procedure_start_clean": "TIMESTAMP",
        "procedure_end_raw": "VARCHAR",
        "procedure_end_clean": "TIMESTAMP",
        "primary_evidence_id": "VARCHAR",
        "structure_status": "VARCHAR",
        "review_status": "VARCHAR",
        "created_at": "TIMESTAMPTZ",
        "updated_at": "TIMESTAMPTZ",
    },
    "source_encounter_assignments": {
        "assignment_id": "VARCHAR",
        "source_file_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "packet_id": "VARCHAR",
        "assignment_method": "VARCHAR",
        "assignment_basis_json": "JSON",
        "assignment_confidence": "DOUBLE",
        "is_primary": "BOOLEAN",
        "review_status": "VARCHAR",
        "created_at": "TIMESTAMPTZ",
    },
    "image_index": {
        "image_id": "VARCHAR",
        "source_file_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "image_role_raw": "VARCHAR",
        "image_role_clean": "VARCHAR",
        "page_index": "INTEGER",
        "width_px": "INTEGER",
        "height_px": "INTEGER",
        "orientation_degrees": "SMALLINT",
        "template_family": "VARCHAR",
        "anchor_status": "VARCHAR",
        "normalized_regions_json": "JSON",
        "curve_region_json": "JSON",
        "ocr_status": "VARCHAR",
        "ocr_attempts": "SMALLINT",
        "ocr_error": "VARCHAR",
        "created_at": "TIMESTAMPTZ",
        "updated_at": "TIMESTAMPTZ",
    },
    "ocr_blocks": {
        "ocr_block_id": "VARCHAR",
        "image_id": "VARCHAR",
        "source_file_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "page_index": "INTEGER",
        "block_index": "INTEGER",
        "region_type": "VARCHAR",
        "reading_order": "INTEGER",
        "text_raw": "VARCHAR",
        "text_clean": "VARCHAR",
        "confidence": "DOUBLE",
        "bbox_json": "JSON",
        "bbox_normalized_json": "JSON",
        "ocr_engine": "VARCHAR",
        "ocr_model": "VARCHAR",
        "ocr_device": "VARCHAR",
        "ocr_version": "VARCHAR",
        "created_at": "TIMESTAMPTZ",
    },
    "monitor_codebook": {
        "monitor_code": "VARCHAR",
        "label_raw_canonical": "VARCHAR",
        "concept_candidate": "VARCHAR",
        "concept_label_zh": "VARCHAR",
        "unit_candidate": "VARCHAR",
        "mapping_confidence": "DOUBLE",
        "mapping_basis": "VARCHAR",
        "expected_min": "DOUBLE",
        "expected_max": "DOUBLE",
        "zero_policy": "VARCHAR",
        "out_of_range_policy": "VARCHAR",
        "observed_file_count": "INTEGER",
        "observed_value_count": "BIGINT",
        "status": "VARCHAR",
        "review_status": "VARCHAR",
        "updated_at": "TIMESTAMPTZ",
    },
    "vitals_long": {
        "vital_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "source_file_id": "VARCHAR",
        "monitor_code": "VARCHAR",
        "source_sheet": "VARCHAR",
        "source_row": "INTEGER",
        "source_column": "INTEGER",
        "sequence_number": "INTEGER",
        "label_raw": "VARCHAR",
        "concept_clean": "VARCHAR",
        "unit_raw": "VARCHAR",
        "unit_clean": "VARCHAR",
        "time_raw": "VARCHAR",
        "time_local": "TIME",
        "day_offset": "SMALLINT",
        "measurement_datetime": "TIMESTAMP",
        "datetime_is_inferred": "BOOLEAN",
        "value_raw": "VARCHAR",
        "value_numeric": "DOUBLE",
        "is_blank": "BOOLEAN",
        "is_zero": "BOOLEAN",
        "value_clean": "DOUBLE",
        "quality_flag": "VARCHAR",
        "range_flag": "VARCHAR",
        "primary_evidence_id": "VARCHAR",
        "review_status": "VARCHAR",
        "created_at": "TIMESTAMPTZ",
    },
    "diagnoses": {
        "diagnosis_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "diagnosis_type_raw": "VARCHAR",
        "diagnosis_type_clean": "VARCHAR",
        "text_raw": "VARCHAR",
        "text_clean": "VARCHAR",
        "icd10_candidate": "VARCHAR",
        "coding_version": "VARCHAR",
        "coding_confidence": "DOUBLE",
        "negation_status": "VARCHAR",
        "uncertainty_status": "VARCHAR",
        "source_file_id": "VARCHAR",
        "source_locator_json": "JSON",
        "primary_evidence_id": "VARCHAR",
        "review_status": "VARCHAR",
    },
    "procedures": {
        "procedure_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "text_raw": "VARCHAR",
        "text_clean": "VARCHAR",
        "laterality_raw": "VARCHAR",
        "laterality_clean": "VARCHAR",
        "icd10pcs_candidate": "VARCHAR",
        "coding_version": "VARCHAR",
        "coding_confidence": "DOUBLE",
        "start_datetime_raw": "VARCHAR",
        "start_datetime_clean": "TIMESTAMP",
        "end_datetime_raw": "VARCHAR",
        "end_datetime_clean": "TIMESTAMP",
        "source_file_id": "VARCHAR",
        "source_locator_json": "JSON",
        "primary_evidence_id": "VARCHAR",
        "review_status": "VARCHAR",
    },
    "anesthesia_timeline": {
        "timeline_event_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "event_type_raw": "VARCHAR",
        "event_type_clean": "VARCHAR",
        "event_text_raw": "VARCHAR",
        "event_text_clean": "VARCHAR",
        "start_datetime_raw": "VARCHAR",
        "start_datetime_clean": "TIMESTAMP",
        "end_datetime_raw": "VARCHAR",
        "end_datetime_clean": "TIMESTAMP",
        "time_is_inferred": "BOOLEAN",
        "source_file_id": "VARCHAR",
        "source_locator_json": "JSON",
        "primary_evidence_id": "VARCHAR",
        "review_status": "VARCHAR",
    },
    "medication_administrations": {
        "medication_administration_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "category_raw": "VARCHAR",
        "category_clean": "VARCHAR",
        "name_raw": "VARCHAR",
        "generic_name_clean": "VARCHAR",
        "ingredient_clean": "VARCHAR",
        "atc_candidate": "VARCHAR",
        "atc_version": "VARCHAR",
        "atc_confidence": "DOUBLE",
        "route_raw": "VARCHAR",
        "route_clean": "VARCHAR",
        "concentration_raw": "VARCHAR",
        "concentration_value_clean": "DOUBLE",
        "concentration_unit_clean": "VARCHAR",
        "dose_raw": "VARCHAR",
        "dose_value_clean": "DOUBLE",
        "dose_unit_clean": "VARCHAR",
        "rate_raw": "VARCHAR",
        "rate_value_clean": "DOUBLE",
        "rate_unit_clean": "VARCHAR",
        "start_datetime_raw": "VARCHAR",
        "start_datetime_clean": "TIMESTAMP",
        "end_datetime_raw": "VARCHAR",
        "end_datetime_clean": "TIMESTAMP",
        "source_file_id": "VARCHAR",
        "source_locator_json": "JSON",
        "primary_evidence_id": "VARCHAR",
        "review_status": "VARCHAR",
    },
    "fluids_outputs": {
        "fluid_output_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "category_raw": "VARCHAR",
        "category_clean": "VARCHAR",
        "name_raw": "VARCHAR",
        "name_clean": "VARCHAR",
        "amount_raw": "VARCHAR",
        "amount_value_clean": "DOUBLE",
        "amount_unit_clean": "VARCHAR",
        "start_datetime_raw": "VARCHAR",
        "start_datetime_clean": "TIMESTAMP",
        "end_datetime_raw": "VARCHAR",
        "end_datetime_clean": "TIMESTAMP",
        "source_file_id": "VARCHAR",
        "source_locator_json": "JSON",
        "primary_evidence_id": "VARCHAR",
        "review_status": "VARCHAR",
    },
    "clinical_events": {
        "clinical_event_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "category_raw": "VARCHAR",
        "category_clean": "VARCHAR",
        "text_raw": "VARCHAR",
        "text_clean": "VARCHAR",
        "start_datetime_raw": "VARCHAR",
        "start_datetime_clean": "TIMESTAMP",
        "end_datetime_raw": "VARCHAR",
        "end_datetime_clean": "TIMESTAMP",
        "source_file_id": "VARCHAR",
        "source_locator_json": "JSON",
        "primary_evidence_id": "VARCHAR",
        "review_status": "VARCHAR",
    },
    "recovery_outcomes": {
        "recovery_outcome_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "outcome_name_raw": "VARCHAR",
        "outcome_name_clean": "VARCHAR",
        "value_raw": "VARCHAR",
        "value_numeric_clean": "DOUBLE",
        "value_text_clean": "VARCHAR",
        "unit_raw": "VARCHAR",
        "unit_clean": "VARCHAR",
        "measurement_datetime_raw": "VARCHAR",
        "measurement_datetime_clean": "TIMESTAMP",
        "source_file_id": "VARCHAR",
        "source_locator_json": "JSON",
        "primary_evidence_id": "VARCHAR",
        "review_status": "VARCHAR",
    },
    "staff_assignments": {
        "staff_assignment_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "staff_id": "VARCHAR",
        "staff_name_raw": "VARCHAR",
        "role_raw": "VARCHAR",
        "role_clean": "VARCHAR",
        "start_datetime_raw": "VARCHAR",
        "start_datetime_clean": "TIMESTAMP",
        "end_datetime_raw": "VARCHAR",
        "end_datetime_clean": "TIMESTAMP",
        "source_file_id": "VARCHAR",
        "source_locator_json": "JSON",
        "primary_evidence_id": "VARCHAR",
        "review_status": "VARCHAR",
    },
    "field_evidence": {
        "evidence_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "table_name": "VARCHAR",
        "record_id": "VARCHAR",
        "field_name": "VARCHAR",
        "value_raw": "VARCHAR",
        "value_selected": "VARCHAR",
        "value_alternatives_json": "JSON",
        "source_file_id": "VARCHAR",
        "image_id": "VARCHAR",
        "ocr_block_id": "VARCHAR",
        "source_sheet": "VARCHAR",
        "source_row": "INTEGER",
        "source_column": "INTEGER",
        "page_index": "INTEGER",
        "bbox_json": "JSON",
        "source_locator_json": "JSON",
        "extraction_method": "VARCHAR",
        "confidence": "DOUBLE",
        "is_inferred": "BOOLEAN",
        "llm_run_id": "VARCHAR",
        "review_status": "VARCHAR",
        "created_at": "TIMESTAMPTZ",
    },
    "llm_runs": {
        "llm_run_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "role": "VARCHAR",
        "model": "VARCHAR",
        "reasoning_mode": "VARCHAR",
        "prompt_version": "VARCHAR",
        "schema_version": "VARCHAR",
        "evidence_hash": "VARCHAR",
        "request_hash": "VARCHAR",
        "cache_key": "VARCHAR",
        "request_json_restricted": "JSON",
        "response_json_restricted": "JSON",
        "response_text_sha256": "VARCHAR",
        "status": "VARCHAR",
        "attempt_count": "SMALLINT",
        "format_repair_count": "SMALLINT",
        "http_status": "SMALLINT",
        "error_type": "VARCHAR",
        "error_message": "VARCHAR",
        "prompt_tokens": "BIGINT",
        "completion_tokens": "BIGINT",
        "reasoning_tokens": "BIGINT",
        "total_tokens": "BIGINT",
        "started_at": "TIMESTAMPTZ",
        "finished_at": "TIMESTAMPTZ",
        "latency_ms": "BIGINT",
    },
    "review_decisions": {
        "review_decision_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "table_name": "VARCHAR",
        "record_key": "VARCHAR",
        "field_name": "VARCHAR",
        "extractor_run_id": "VARCHAR",
        "reviewer_run_id": "VARCHAR",
        "judge_run_id": "VARCHAR",
        "extractor_value_json": "JSON",
        "reviewer_value_json": "JSON",
        "selected_value_json": "JSON",
        "decision": "VARCHAR",
        "evidence_ids_json": "JSON",
        "confidence": "DOUBLE",
        "reason_restricted": "VARCHAR",
        "is_unresolved": "BOOLEAN",
        "created_at": "TIMESTAMPTZ",
    },
    "quality_issues": {
        "issue_id": "VARCHAR",
        "year": "SMALLINT",
        "packet_id": "VARCHAR",
        "encounter_id": "VARCHAR",
        "source_file_id": "VARCHAR",
        "image_id": "VARCHAR",
        "table_name": "VARCHAR",
        "record_id": "VARCHAR",
        "field_name": "VARCHAR",
        "issue_type": "VARCHAR",
        "severity": "VARCHAR",
        "observed_value_raw": "VARCHAR",
        "details_json": "JSON",
        "resolution": "VARCHAR",
        "resolution_note": "VARCHAR",
        "review_status": "VARCHAR",
        "created_at": "TIMESTAMPTZ",
        "resolved_at": "TIMESTAMPTZ",
    },
    "release_manifest": {
        "manifest_item_id": "VARCHAR",
        "release_id": "VARCHAR",
        "release_status": "VARCHAR",
        "table_name": "VARCHAR",
        "artifact_format": "VARCHAR",
        "relative_path": "VARCHAR",
        "partition_json": "JSON",
        "row_count": "BIGINT",
        "size_bytes": "BIGINT",
        "sha256": "VARCHAR",
        "schema_hash": "VARCHAR",
        "source_registry_digest": "VARCHAR",
        "contains_restricted_data": "BOOLEAN",
        "validation_status": "VARCHAR",
        "validation_report_json": "JSON",
        "created_at": "TIMESTAMPTZ",
    },
}

SCHEMA_VERSION = "1.0.0"
TABLE_ORDER: tuple[str, ...] = tuple(TABLE_SCHEMAS)
TABLE_COLUMNS: dict[str, tuple[str, ...]] = {
    table: tuple(columns) for table, columns in TABLE_SCHEMAS.items()
}
DUCKDB_TYPES = TABLE_SCHEMAS

PRIMARY_KEYS: dict[str, tuple[str, ...]] = {
    "source_files": ("source_file_id",),
    "case_packets": ("packet_id",),
    "patients": ("patient_id",),
    "encounters": ("encounter_id",),
    "source_encounter_assignments": ("assignment_id",),
    "image_index": ("image_id",),
    "ocr_blocks": ("ocr_block_id",),
    "monitor_codebook": ("monitor_code",),
    "vitals_long": ("vital_id",),
    "diagnoses": ("diagnosis_id",),
    "procedures": ("procedure_id",),
    "anesthesia_timeline": ("timeline_event_id",),
    "medication_administrations": ("medication_administration_id",),
    "fluids_outputs": ("fluid_output_id",),
    "clinical_events": ("clinical_event_id",),
    "recovery_outcomes": ("recovery_outcome_id",),
    "staff_assignments": ("staff_assignment_id",),
    "field_evidence": ("evidence_id",),
    "llm_runs": ("llm_run_id",),
    "review_decisions": ("review_decision_id",),
    "quality_issues": ("issue_id",),
    "release_manifest": ("manifest_item_id",),
}


@dataclass(frozen=True)
class ForeignKey:
    table: str
    columns: tuple[str, ...]
    reference_table: str
    reference_columns: tuple[str, ...]
    on_delete: str = "NO ACTION"


FOREIGN_KEYS: tuple[ForeignKey, ...] = (
    ForeignKey("source_files", ("packet_id",), "case_packets", ("packet_id",)),
    ForeignKey("source_files", ("patient_id",), "patients", ("patient_id",)),
    ForeignKey("case_packets", ("patient_id",), "patients", ("patient_id",)),
    ForeignKey("encounters", ("patient_id",), "patients", ("patient_id",)),
    ForeignKey("encounters", ("packet_id",), "case_packets", ("packet_id",)),
    ForeignKey("encounters", ("candidate_xls_source_file_id",), "source_files", ("source_file_id",)),
    ForeignKey("source_encounter_assignments", ("source_file_id",), "source_files", ("source_file_id",)),
    ForeignKey("source_encounter_assignments", ("encounter_id",), "encounters", ("encounter_id",)),
    ForeignKey("image_index", ("source_file_id",), "source_files", ("source_file_id",)),
    ForeignKey("image_index", ("encounter_id",), "encounters", ("encounter_id",)),
    ForeignKey("ocr_blocks", ("image_id",), "image_index", ("image_id",)),
    ForeignKey("ocr_blocks", ("source_file_id",), "source_files", ("source_file_id",)),
    ForeignKey("ocr_blocks", ("encounter_id",), "encounters", ("encounter_id",)),
    ForeignKey("vitals_long", ("encounter_id",), "encounters", ("encounter_id",)),
    ForeignKey("vitals_long", ("source_file_id",), "source_files", ("source_file_id",)),
    ForeignKey("vitals_long", ("monitor_code",), "monitor_codebook", ("monitor_code",)),
    *tuple(ForeignKey(table, ("encounter_id",), "encounters", ("encounter_id",)) for table in (
        "diagnoses", "procedures", "anesthesia_timeline", "medication_administrations",
        "fluids_outputs", "clinical_events", "recovery_outcomes", "staff_assignments",
        "field_evidence", "llm_runs", "review_decisions",
    )),
    *tuple(ForeignKey(table, ("source_file_id",), "source_files", ("source_file_id",)) for table in (
        "diagnoses", "procedures", "anesthesia_timeline", "medication_administrations",
        "fluids_outputs", "clinical_events", "recovery_outcomes", "staff_assignments",
        "field_evidence", "quality_issues",
    )),
    ForeignKey("field_evidence", ("image_id",), "image_index", ("image_id",)),
    ForeignKey("field_evidence", ("ocr_block_id",), "ocr_blocks", ("ocr_block_id",)),
    ForeignKey("field_evidence", ("llm_run_id",), "llm_runs", ("llm_run_id",)),
    ForeignKey("review_decisions", ("extractor_run_id",), "llm_runs", ("llm_run_id",)),
    ForeignKey("review_decisions", ("reviewer_run_id",), "llm_runs", ("llm_run_id",)),
    ForeignKey("review_decisions", ("judge_run_id",), "llm_runs", ("llm_run_id",)),
    ForeignKey("quality_issues", ("packet_id",), "case_packets", ("packet_id",)),
    ForeignKey("quality_issues", ("encounter_id",), "encounters", ("encounter_id",)),
    ForeignKey("quality_issues", ("image_id",), "image_index", ("image_id",)),
    *tuple(ForeignKey(table, ("primary_evidence_id",), "field_evidence", ("evidence_id",)) for table in (
        "encounters", "vitals_long", "diagnoses", "procedures", "anesthesia_timeline",
        "medication_administrations", "fluids_outputs", "clinical_events",
        "recovery_outcomes", "staff_assignments",
    )),
)

FOREIGN_KEYS_BY_TABLE: dict[str, tuple[ForeignKey, ...]] = {
    table: tuple(fk for fk in FOREIGN_KEYS if fk.table == table) for table in TABLE_SCHEMAS
}

NOT_NULL_COLUMNS: dict[str, tuple[str, ...]] = {
    table: PRIMARY_KEYS[table] for table in TABLE_SCHEMAS
}

# Fields excluded from de-identified release exports.  They remain available in
# the restricted warehouse for audit and deterministic reprocessing.
RESTRICTED_COLUMNS: dict[str, tuple[str, ...]] = {
    "source_files": ("source_case_id_raw", "relative_path", "batch_date"),
    "case_packets": ("source_case_id_raw", "batch_date"),
    "patients": ("source_case_id_raw", "birth_date_raw", "birth_date_clean", "date_shift_days"),
    "encounters": ("encounter_date_raw", "encounter_date_clean"),
    "ocr_blocks": ("text_raw", "text_clean"),
    "diagnoses": ("text_raw",),
    "procedures": ("text_raw",),
    "anesthesia_timeline": ("event_text_raw",),
    "medication_administrations": ("name_raw",),
    "clinical_events": ("text_raw",),
    "staff_assignments": ("staff_name_raw",),
    "field_evidence": ("value_raw", "value_selected", "value_alternatives_json"),
    "llm_runs": ("request_json_restricted", "response_json_restricted", "error_message"),
    "review_decisions": ("reason_restricted",),
}


ENUMS: dict[str, tuple[str, ...]] = {
    "disposition": ("assigned", "duplicate_candidate", "nonclinical", "unresolved"),
    "packet_status": ("candidate", "ready", "partial", "unresolved", "excluded"),
    "linkage_status": ("machine_linked", "reviewed", "split_required", "unresolved"),
    "sex_clean": ("female", "male", "other", "unknown"),
    "date_precision": ("datetime", "date", "month_day", "year", "unknown"),
    "structure_status": ("pending", "extracting", "reviewing", "judging", "complete", "failed"),
    "review_status": ("pending", "pending_machine_review", "machine_reviewed", "human_reviewed", "accepted", "rejected", "unresolved"),
    "assignment_method": ("xls_seed", "case_id", "date_time_match", "packet_context", "manual"),
    "image_role": ("primary_chart", "medication_table", "event_table", "recovery", "demographics", "other", "unknown"),
    "ocr_status": ("pending", "running", "retry_pending", "complete", "failed", "excluded_curve_only"),
    "ocr_device": ("gpu", "windows_ocr"),
    "zero_policy": ("null_if_zero", "retain", "retain_and_flag", "not_assessed"),
    "out_of_range_policy": ("retain_and_flag", "not_assessed"),
    "mapping_status": ("candidate", "confirmed", "unknown", "conflict"),
    "extraction_method": ("xls_cell", "pdf_audit", "local_ocr", "deepseek_extractor", "deepseek_reviewer", "deepseek_judge", "deterministic_rule", "human"),
    "llm_role": ("extractor", "blind_reviewer", "judge"),
    "llm_status": ("pending", "running", "success", "cached", "retryable_error", "failed", "schema_invalid"),
    "reasoning_mode": ("off", "high"),
    "review_decision": ("agreement", "extractor_selected", "reviewer_selected", "judge_rewrite", "null_unresolved"),
    "severity": ("info", "warning", "error", "critical"),
    "resolution": ("open", "accepted_as_is", "corrected", "excluded", "not_resolvable"),
    "release_status": ("building", "validated", "failed", "published"),
    "artifact_format": ("duckdb", "parquet", "csv", "csv_gzip", "json"),
    "validation_status": ("pending", "passed", "failed"),
}

ENUM_COLUMNS: dict[str, str] = {
    "source_files.disposition": "disposition",
    "case_packets.packet_status": "packet_status",
    "case_packets.review_status": "review_status",
    "patients.linkage_status": "linkage_status",
    "patients.sex_clean": "sex_clean",
    "patients.birth_date_precision": "date_precision",
    "patients.review_status": "review_status",
    "encounters.date_precision": "date_precision",
    "encounters.sex_clean": "sex_clean",
    "encounters.structure_status": "structure_status",
    "encounters.review_status": "review_status",
    "source_encounter_assignments.assignment_method": "assignment_method",
    "source_encounter_assignments.review_status": "review_status",
    "image_index.image_role_clean": "image_role",
    "image_index.ocr_status": "ocr_status",
    "ocr_blocks.ocr_device": "ocr_device",
    "monitor_codebook.zero_policy": "zero_policy",
    "monitor_codebook.out_of_range_policy": "out_of_range_policy",
    "monitor_codebook.status": "mapping_status",
    "field_evidence.extraction_method": "extraction_method",
    "llm_runs.role": "llm_role",
    "llm_runs.status": "llm_status",
    "llm_runs.reasoning_mode": "reasoning_mode",
    "review_decisions.decision": "review_decision",
    "quality_issues.severity": "severity",
    "quality_issues.resolution": "resolution",
    "release_manifest.release_status": "release_status",
    "release_manifest.artifact_format": "artifact_format",
    "release_manifest.validation_status": "validation_status",
}


# Mapping was audited against all 1,775 XLS headers.  In particular, 71 is CVP,
# 92 is respiration and 67 is the first invasive arterial mean pressure.  Codes
# 49/50/51 form the second invasive-pressure triplet.
def _monitor(
    label: str,
    concept: str,
    unit: str | None,
    confidence: float,
    *,
    aliases: tuple[str, ...] = (),
) -> dict[str, Any]:
    return {
        "label_raw_canonical": label,
        "concept_label_zh": label,
        "concept_candidate": concept,
        "concept": concept,
        "unit_candidate": unit,
        "unit": unit,
        "mapping_confidence": confidence,
        "aliases": aliases,
        "mapping_basis": "audited_xls_header",
    }


MONITOR_CODE_CANDIDATES: dict[str, dict[str, Any]] = {
    "40": _monitor("心率", "heart_rate", "beats/min", 1.00, aliases=("HR",)),
    "44": _monitor("PULSE", "pulse_rate", "beats/min", 1.00),
    "49": _monitor("有创收缩压", "invasive_pressure_2_systolic", "mmHg", 0.99),
    "50": _monitor("有创舒张压", "invasive_pressure_2_diastolic", "mmHg", 0.99),
    "51": _monitor("平均压", "invasive_pressure_2_mean", "mmHg", 0.99),
    "65": _monitor("有创收缩压", "arterial_pressure_systolic", "mmHg", 1.00),
    "66": _monitor("有创舒张压", "arterial_pressure_diastolic", "mmHg", 1.00),
    "67": _monitor("动脉平均压", "arterial_pressure_mean", "mmHg", 1.00),
    "69": _monitor("收缩压", "pressure_3_systolic", "mmHg", 0.70),
    "70": _monitor("舒张压", "pressure_3_diastolic", "mmHg", 0.70),
    "71": _monitor("中心静脉压", "central_venous_pressure", "mmHg", 1.00, aliases=("CVP",)),
    "77": _monitor("有创收缩压", "pulmonary_artery_pressure_systolic", "mmHg", 0.80),
    "78": _monitor("有创舒张压", "pulmonary_artery_pressure_diastolic", "mmHg", 0.80),
    "79": _monitor("肺动脉平均压", "pulmonary_artery_pressure_mean", "mmHg", 0.95),
    "83": _monitor("颅内平均压", "intracranial_pressure_mean", "mmHg", 0.95),
    "89": _monitor("无创收缩压", "noninvasive_pressure_systolic", "mmHg", 1.00, aliases=("NIBP-S",)),
    "90": _monitor("无创舒张压", "noninvasive_pressure_diastolic", "mmHg", 1.00, aliases=("NIBP-D",)),
    "91": _monitor("平均压", "noninvasive_pressure_mean", "mmHg", 0.95, aliases=("NIBP-M",)),
    "92": _monitor("呼吸", "respiratory_rate", "breaths/min", 1.00, aliases=("RESP", "RR")),
    "100": _monitor("体温", "temperature_1", "degC", 1.00),
    "104": _monitor("体温", "temperature_2", "degC", 0.98),
    "112": _monitor("ETCO2", "end_tidal_carbon_dioxide", "mmHg", 1.00),
    "115": _monitor("InCO2%", "inspired_carbon_dioxide_fraction", "%", 0.95),
    "128": _monitor("PAWP", "pulmonary_artery_wedge_pressure", "mmHg", 0.95),
    "148": _monitor("FIO2", "inspired_oxygen_fraction", "%", 1.00),
    "167": _monitor("右房平均压", "right_atrial_pressure_mean", "mmHg", 0.95),
    "188": _monitor("SpO2", "oxygen_saturation", "%", 1.00),
    "192": _monitor("SvO2", "mixed_venous_oxygen_saturation", "%", 0.98),
    "196": _monitor("ST2", "st_segment_channel_2", "mV", 0.90),
    "202": _monitor("f", "ventilator_respiratory_rate", "breaths/min", 0.98),
    "208": _monitor("Ppeak", "peak_airway_pressure", "cmH2O", 1.00),
    "209": _monitor("Pplat", "plateau_airway_pressure", "cmH2O", 0.99),
    "210": _monitor("Pmean", "mean_airway_pressure", "cmH2O", 1.00),
    "211": _monitor("PEEP", "positive_end_expiratory_pressure", "cmH2O", 0.99),
    "212": _monitor("TVE", "exhaled_tidal_volume", "mL", 1.00),
    "215": _monitor("CompL", "dynamic_lung_compliance", "mL/cmH2O", 0.95),
    "324": _monitor("VE", "minute_ventilation", "L/min", 1.00),
    "434": _monitor("脑电意识深度监测", "anesthesia_depth_index", None, 1.00, aliases=("BIS",)),
    "436": _monitor("UrNaEx", "urnaex_monitor_channel", None, 0.40),
    "437": _monitor("437", "unknown_monitor_channel_437", None, 0.00),
    "439": _monitor("439", "unknown_monitor_channel_439", None, 0.00),
    "1184": _monitor("etN2O", "end_tidal_nitrous_oxide_fraction", "%", 0.95),
    "1188": _monitor("inN2O", "inspired_nitrous_oxide_fraction", "%", 0.95),
    "1192": _monitor("etO2", "end_tidal_oxygen_fraction", "%", 0.98),
    "1196": _monitor("inO2", "inspired_oxygen_fraction_gas_module", "%", 0.98),
}


@dataclass(frozen=True)
class MonitorCleaningRule:
    expected_min: float | None
    expected_max: float | None
    zero_policy: str
    out_of_range_policy: str = "retain_and_flag"


def _rule(low: float | None, high: float | None, zero: str) -> MonitorCleaningRule:
    return MonitorCleaningRule(low, high, zero)


MONITOR_CLEANING_RULES: dict[str, MonitorCleaningRule] = {
    "heart_rate": _rule(20, 250, "null_if_zero"),
    "pulse_rate": _rule(20, 250, "null_if_zero"),
    "invasive_pressure_2_systolic": _rule(20, 350, "null_if_zero"),
    "invasive_pressure_2_diastolic": _rule(5, 250, "null_if_zero"),
    "invasive_pressure_2_mean": _rule(10, 300, "null_if_zero"),
    "arterial_pressure_systolic": _rule(20, 350, "null_if_zero"),
    "arterial_pressure_diastolic": _rule(5, 250, "null_if_zero"),
    "arterial_pressure_mean": _rule(10, 300, "null_if_zero"),
    "pressure_3_systolic": _rule(0, 350, "null_if_zero"),
    "pressure_3_diastolic": _rule(0, 250, "null_if_zero"),
    "central_venous_pressure": _rule(-20, 50, "retain"),
    "pulmonary_artery_pressure_systolic": _rule(5, 150, "null_if_zero"),
    "pulmonary_artery_pressure_diastolic": _rule(0, 100, "retain_and_flag"),
    "pulmonary_artery_pressure_mean": _rule(0, 120, "retain_and_flag"),
    "intracranial_pressure_mean": _rule(-10, 100, "retain_and_flag"),
    "noninvasive_pressure_systolic": _rule(20, 350, "null_if_zero"),
    "noninvasive_pressure_diastolic": _rule(5, 250, "null_if_zero"),
    "noninvasive_pressure_mean": _rule(10, 300, "null_if_zero"),
    "respiratory_rate": _rule(1, 100, "retain_and_flag"),
    "temperature_1": _rule(25, 45, "null_if_zero"),
    "temperature_2": _rule(25, 45, "null_if_zero"),
    "end_tidal_carbon_dioxide": _rule(0, 100, "retain_and_flag"),
    "inspired_carbon_dioxide_fraction": _rule(0, 20, "retain"),
    "pulmonary_artery_wedge_pressure": _rule(-10, 60, "retain_and_flag"),
    "inspired_oxygen_fraction": _rule(15, 100, "null_if_zero"),
    "right_atrial_pressure_mean": _rule(-20, 50, "retain"),
    "oxygen_saturation": _rule(50, 100, "null_if_zero"),
    "mixed_venous_oxygen_saturation": _rule(20, 100, "null_if_zero"),
    "st_segment_channel_2": _rule(-10, 10, "retain"),
    "ventilator_respiratory_rate": _rule(0, 100, "retain_and_flag"),
    "peak_airway_pressure": _rule(0, 100, "retain_and_flag"),
    "plateau_airway_pressure": _rule(0, 80, "retain_and_flag"),
    "mean_airway_pressure": _rule(-5, 60, "retain_and_flag"),
    "positive_end_expiratory_pressure": _rule(0, 40, "retain"),
    "exhaled_tidal_volume": _rule(0, 3000, "retain_and_flag"),
    "dynamic_lung_compliance": _rule(0, 300, "retain_and_flag"),
    "minute_ventilation": _rule(0, 40, "retain_and_flag"),
    "anesthesia_depth_index": _rule(0, 100, "retain_and_flag"),
    "end_tidal_nitrous_oxide_fraction": _rule(0, 100, "retain"),
    "inspired_nitrous_oxide_fraction": _rule(0, 100, "retain"),
    "end_tidal_oxygen_fraction": _rule(0, 100, "retain_and_flag"),
    "inspired_oxygen_fraction_gas_module": _rule(15, 100, "null_if_zero"),
}

# Code-indexed, JSON-friendly policy view consumed by the XLS stream parser.
# ``MONITOR_CLEANING_RULES`` remains the normalized-concept source of truth.
ZERO_RANGE_RULES: dict[str, dict[str, Any]] = {}
for _code, _candidate in MONITOR_CODE_CANDIDATES.items():
    _cleaning_rule = MONITOR_CLEANING_RULES.get(_candidate["concept_candidate"])
    ZERO_RANGE_RULES[_code] = {
        "min": _cleaning_rule.expected_min if _cleaning_rule else None,
        "max": _cleaning_rule.expected_max if _cleaning_rule else None,
        "zero_is_missing": bool(_cleaning_rule and _cleaning_rule.zero_policy == "null_if_zero"),
        "zero_policy": _cleaning_rule.zero_policy if _cleaning_rule else "not_assessed",
        "out_of_range_policy": _cleaning_rule.out_of_range_policy if _cleaning_rule else "not_assessed",
    }


_NUMBER_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$")


def normalize_monitor_code(value: Any) -> str:
    """Normalize spreadsheet numeric codes without interpreting unknown values."""
    text = "" if value is None else str(value).strip()
    return text[:-2] if text.endswith(".0") and text[:-2].isdigit() else text


def monitor_candidate_for(code: Any, label_raw: str | None = None) -> dict[str, Any]:
    """Return a serializable candidate; unknown codes remain explicit and reviewable."""
    normalized = normalize_monitor_code(code)
    candidate = MONITOR_CODE_CANDIDATES.get(normalized)
    if candidate is not None:
        return {"monitor_code": normalized, **candidate}
    label = (label_raw or "").strip()
    return {
        "monitor_code": normalized,
        "label_raw_canonical": label,
        "concept_label_zh": label,
        "concept_candidate": f"unknown_monitor_channel_{normalized}" if normalized else "unknown_monitor_channel",
        "concept": f"unknown_monitor_channel_{normalized}" if normalized else "unknown_monitor_channel",
        "unit_candidate": None,
        "unit": None,
        "mapping_confidence": 0.0,
        "aliases": (),
        "mapping_basis": "unmapped_preserved_raw",
    }


def clean_monitor_value(raw_value: Any, code: Any, label_raw: str | None = None) -> dict[str, Any]:
    """Apply code-specific zero/range policy while retaining the unmodified raw value.

    Out-of-range numeric observations are retained in ``value_clean`` and flagged;
    only an explicitly configured ``null_if_zero`` channel converts zero to NULL.
    """
    candidate = monitor_candidate_for(code, label_raw)
    concept = candidate["concept_candidate"]
    rule = MONITOR_CLEANING_RULES.get(concept)
    is_blank = raw_value is None or (isinstance(raw_value, str) and not raw_value.strip())
    result: dict[str, Any] = {
        "value_raw": raw_value,
        "value_numeric": None,
        "is_blank": is_blank,
        "is_zero": False,
        "value_clean": None,
        "quality_flag": "blank" if is_blank else "not_assessed",
        "range_flag": "not_assessed",
        "monitor_code": candidate["monitor_code"],
        "concept_clean": concept,
        "unit_clean": candidate["unit_candidate"],
    }
    if is_blank:
        return result
    if isinstance(raw_value, bool):
        result["quality_flag"] = "non_numeric"
        return result
    text = str(raw_value).strip().replace(",", "")
    if not _NUMBER_RE.fullmatch(text):
        result["quality_flag"] = "non_numeric"
        return result
    number = float(text)
    if not math.isfinite(number):
        result["quality_flag"] = "non_finite"
        return result
    result["value_numeric"] = number
    result["is_zero"] = number == 0
    result["value_clean"] = number
    if rule is None:
        result["quality_flag"] = "unknown_code_numeric_preserved"
        return result
    if number == 0:
        if rule.zero_policy == "null_if_zero":
            result["value_clean"] = None
            result["quality_flag"] = "zero_as_missing"
            result["range_flag"] = "zero_policy"
            return result
        if rule.zero_policy == "retain_and_flag":
            result["quality_flag"] = "zero_review"
        else:
            result["quality_flag"] = "valid_zero"
    else:
        result["quality_flag"] = "recorded"
    if rule.expected_min is not None and number < rule.expected_min:
        result["range_flag"] = "below_expected_range"
        result["quality_flag"] = "outside_expected_range_preserved"
    elif rule.expected_max is not None and number > rule.expected_max:
        result["range_flag"] = "above_expected_range"
        result["quality_flag"] = "outside_expected_range_preserved"
    else:
        result["range_flag"] = "within_expected_range"
    return result


ENCOUNTER_JSON_SCHEMA_VERSION = SCHEMA_VERSION


def _evidence_scalar(value_type: str) -> dict[str, Any]:
    return {
        "type": "object",
        "additionalProperties": False,
        "required": ["value", "raw_value", "evidence_ids", "confidence"],
        "properties": {
            "value": {"type": [value_type, "null"]},
            "raw_value": {"type": ["string", "null"]},
            "evidence_ids": {"type": "array", "items": {"type": "string"}, "uniqueItems": True},
            "confidence": {"type": "number", "minimum": 0, "maximum": 1},
        },
        "allOf": [{
            "if": {"properties": {"value": {"type": value_type}}, "required": ["value"]},
            "then": {"properties": {"evidence_ids": {"minItems": 1}}},
        }],
    }


def _clinical_item(properties: Mapping[str, Any], required: tuple[str, ...]) -> dict[str, Any]:
    return {
        "type": "object",
        "additionalProperties": False,
        "required": [*required, "evidence_ids", "confidence"],
        "properties": {
            **properties,
            "evidence_ids": {"type": "array", "items": {"type": "string"}, "minItems": 1, "uniqueItems": True},
            "confidence": {"type": "number", "minimum": 0, "maximum": 1},
        },
    }


_DATE_TIME = {"type": ["string", "null"], "format": "date-time"}
_TEXT_NULL = {"type": ["string", "null"]}
_NUMBER_NULL = {"type": ["number", "null"]}


DEEPSEEK_ENCOUNTER_JSON_SCHEMA: dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://local.periop/schemas/deepseek-encounter-1.0.0.json",
    "title": "Evidence-grounded perioperative encounter extraction",
    "type": "object",
    "additionalProperties": False,
    "required": [
        "schema_version", "encounter_id", "role", "patient_fields", "encounter_fields",
        "diagnoses", "procedures", "anesthesia_timeline", "medication_administrations",
        "fluids_outputs", "clinical_events", "recovery_outcomes", "staff_assignments",
        "unresolved_fields",
    ],
    "properties": {
        "schema_version": {"const": ENCOUNTER_JSON_SCHEMA_VERSION},
        "encounter_id": {"type": "string", "minLength": 1},
        "role": {"enum": list(ENUMS["llm_role"])},
        "patient_fields": {
            "type": "object",
            "additionalProperties": False,
            "required": ["sex", "birth_date", "age_years"],
            "properties": {
                "sex": {"$ref": "#/$defs/evidence_string"},
                "birth_date": {"$ref": "#/$defs/evidence_string"},
                "age_years": {"$ref": "#/$defs/evidence_number"},
            },
        },
        "encounter_fields": {
            "type": "object",
            "additionalProperties": False,
            "required": [
                "encounter_date", "weight_kg", "height_cm", "bmi", "asa_class",
                "blood_type", "location", "anesthesia_type", "anesthesia_start",
                "anesthesia_end", "procedure_start", "procedure_end",
            ],
            "properties": {
                "encounter_date": {"$ref": "#/$defs/evidence_string"},
                "weight_kg": {"$ref": "#/$defs/evidence_number"},
                "height_cm": {"$ref": "#/$defs/evidence_number"},
                "bmi": {"$ref": "#/$defs/evidence_number"},
                "asa_class": {"$ref": "#/$defs/evidence_string"},
                "blood_type": {"$ref": "#/$defs/evidence_string"},
                "location": {"$ref": "#/$defs/evidence_string"},
                "anesthesia_type": {"$ref": "#/$defs/evidence_string"},
                "anesthesia_start": {"$ref": "#/$defs/evidence_string"},
                "anesthesia_end": {"$ref": "#/$defs/evidence_string"},
                "procedure_start": {"$ref": "#/$defs/evidence_string"},
                "procedure_end": {"$ref": "#/$defs/evidence_string"},
            },
        },
        "diagnoses": {"type": "array", "items": {"$ref": "#/$defs/diagnosis"}},
        "procedures": {"type": "array", "items": {"$ref": "#/$defs/procedure"}},
        "anesthesia_timeline": {"type": "array", "items": {"$ref": "#/$defs/timeline_event"}},
        "medication_administrations": {"type": "array", "items": {"$ref": "#/$defs/medication"}},
        "fluids_outputs": {"type": "array", "items": {"$ref": "#/$defs/fluid_output"}},
        "clinical_events": {"type": "array", "items": {"$ref": "#/$defs/clinical_event"}},
        "recovery_outcomes": {"type": "array", "items": {"$ref": "#/$defs/recovery_outcome"}},
        "staff_assignments": {"type": "array", "items": {"$ref": "#/$defs/staff_assignment"}},
        "unresolved_fields": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["json_pointer", "reason", "candidate_evidence_ids"],
                "properties": {
                    "json_pointer": {"type": "string"},
                    "reason": {"type": "string"},
                    "candidate_evidence_ids": {"type": "array", "items": {"type": "string"}, "uniqueItems": True},
                },
            },
        },
    },
    "$defs": {
        "evidence_string": _evidence_scalar("string"),
        "evidence_number": _evidence_scalar("number"),
        "diagnosis": _clinical_item({
            "diagnosis_type_raw": _TEXT_NULL, "diagnosis_type_clean": _TEXT_NULL,
            "text_raw": {"type": "string"}, "text_clean": _TEXT_NULL,
            "negation_status": _TEXT_NULL, "uncertainty_status": _TEXT_NULL,
        }, ("diagnosis_type_raw", "diagnosis_type_clean", "text_raw", "text_clean", "negation_status", "uncertainty_status")),
        "procedure": _clinical_item({
            "text_raw": {"type": "string"}, "text_clean": _TEXT_NULL,
            "laterality_raw": _TEXT_NULL, "laterality_clean": _TEXT_NULL,
            "start_datetime": _DATE_TIME, "end_datetime": _DATE_TIME,
        }, ("text_raw", "text_clean", "laterality_raw", "laterality_clean", "start_datetime", "end_datetime")),
        "timeline_event": _clinical_item({
            "event_type_raw": _TEXT_NULL, "event_type_clean": _TEXT_NULL,
            "event_text_raw": {"type": "string"}, "event_text_clean": _TEXT_NULL,
            "start_datetime": _DATE_TIME, "end_datetime": _DATE_TIME,
        }, ("event_type_raw", "event_type_clean", "event_text_raw", "event_text_clean", "start_datetime", "end_datetime")),
        "medication": _clinical_item({
            "category_raw": _TEXT_NULL, "category_clean": _TEXT_NULL,
            "name_raw": {"type": "string"}, "generic_name_clean": _TEXT_NULL,
            "route_raw": _TEXT_NULL, "route_clean": _TEXT_NULL,
            "concentration_raw": _TEXT_NULL, "dose_raw": _TEXT_NULL, "rate_raw": _TEXT_NULL,
            "start_datetime": _DATE_TIME, "end_datetime": _DATE_TIME,
        }, ("category_raw", "category_clean", "name_raw", "generic_name_clean", "route_raw", "route_clean", "concentration_raw", "dose_raw", "rate_raw", "start_datetime", "end_datetime")),
        "fluid_output": _clinical_item({
            "category_raw": _TEXT_NULL, "category_clean": _TEXT_NULL,
            "name_raw": {"type": "string"}, "name_clean": _TEXT_NULL,
            "amount_raw": _TEXT_NULL, "amount_value": _NUMBER_NULL, "amount_unit": _TEXT_NULL,
            "start_datetime": _DATE_TIME, "end_datetime": _DATE_TIME,
        }, ("category_raw", "category_clean", "name_raw", "name_clean", "amount_raw", "amount_value", "amount_unit", "start_datetime", "end_datetime")),
        "clinical_event": _clinical_item({
            "category_raw": _TEXT_NULL, "category_clean": _TEXT_NULL,
            "text_raw": {"type": "string"}, "text_clean": _TEXT_NULL,
            "start_datetime": _DATE_TIME, "end_datetime": _DATE_TIME,
        }, ("category_raw", "category_clean", "text_raw", "text_clean", "start_datetime", "end_datetime")),
        "recovery_outcome": _clinical_item({
            "outcome_name_raw": {"type": "string"}, "outcome_name_clean": _TEXT_NULL,
            "value_raw": _TEXT_NULL, "value_numeric": _NUMBER_NULL,
            "value_text": _TEXT_NULL, "unit": _TEXT_NULL, "measurement_datetime": _DATE_TIME,
        }, ("outcome_name_raw", "outcome_name_clean", "value_raw", "value_numeric", "value_text", "unit", "measurement_datetime")),
        "staff_assignment": _clinical_item({
            "staff_name_raw": {"type": "string"}, "role_raw": _TEXT_NULL,
            "role_clean": _TEXT_NULL, "start_datetime": _DATE_TIME, "end_datetime": _DATE_TIME,
        }, ("staff_name_raw", "role_raw", "role_clean", "start_datetime", "end_datetime")),
    },
}

# Short aliases used by command modules and tests.
ENCOUNTER_JSON_SCHEMA = DEEPSEEK_ENCOUNTER_JSON_SCHEMA
TABLES = TABLE_SCHEMAS


def create_table_sql(table: str, *, include_foreign_keys: bool = False) -> str:
    """Return deterministic DuckDB DDL for one canonical table."""
    if table not in TABLE_SCHEMAS:
        raise KeyError(f"Unknown table: {table}")
    not_null = set(NOT_NULL_COLUMNS.get(table, ()))
    definitions = [
        f'  "{name}" {duck_type}' + (" NOT NULL" if name in not_null else "")
        for name, duck_type in TABLE_SCHEMAS[table].items()
    ]
    pk = PRIMARY_KEYS.get(table, ())
    if pk:
        definitions.append("  PRIMARY KEY (" + ", ".join(f'\"{column}\"' for column in pk) + ")")
    if include_foreign_keys:
        for fk in FOREIGN_KEYS_BY_TABLE.get(table, ()):
            local = ", ".join(f'\"{column}\"' for column in fk.columns)
            remote = ", ".join(f'\"{column}\"' for column in fk.reference_columns)
            definitions.append(
                f'  FOREIGN KEY ({local}) REFERENCES "{fk.reference_table}" ({remote})'
            )
    return f'CREATE TABLE IF NOT EXISTS "{table}" (\n' + ",\n".join(definitions) + "\n);"


def validate_schema_metadata() -> None:
    """Fail fast if schema, PK/FK, enum, or monitor metadata drifts internally."""
    if set(TABLE_SCHEMAS) != set(PRIMARY_KEYS):
        raise ValueError("Every canonical table must define a primary key")
    for table, keys in PRIMARY_KEYS.items():
        missing = set(keys) - set(TABLE_SCHEMAS[table])
        if missing:
            raise ValueError(f"Missing PK columns in {table}: {sorted(missing)}")
    for fk in FOREIGN_KEYS:
        if fk.table not in TABLE_SCHEMAS or fk.reference_table not in TABLE_SCHEMAS:
            raise ValueError(f"Foreign key references unknown table: {fk}")
        if set(fk.columns) - set(TABLE_SCHEMAS[fk.table]):
            raise ValueError(f"Foreign key has missing local columns: {fk}")
        if set(fk.reference_columns) - set(TABLE_SCHEMAS[fk.reference_table]):
            raise ValueError(f"Foreign key has missing remote columns: {fk}")
    for qualified_column, enum_name in ENUM_COLUMNS.items():
        table, column = qualified_column.split(".", 1)
        if table not in TABLE_SCHEMAS or column not in TABLE_SCHEMAS[table]:
            raise ValueError(f"Enum column does not exist: {qualified_column}")
        if enum_name not in ENUMS:
            raise ValueError(f"Enum does not exist: {enum_name}")
    valid_zero_policies = set(ENUMS["zero_policy"])
    for concept, rule in MONITOR_CLEANING_RULES.items():
        if rule.zero_policy not in valid_zero_policies:
            raise ValueError(f"Invalid zero policy for {concept}: {rule.zero_policy}")
        if rule.expected_min is not None and rule.expected_max is not None and rule.expected_min > rule.expected_max:
            raise ValueError(f"Invalid range for {concept}")


validate_schema_metadata()


__all__ = [
    "SCHEMA_VERSION", "TABLE_ORDER", "TABLE_SCHEMAS", "TABLE_COLUMNS", "DUCKDB_TYPES", "TABLES", "PRIMARY_KEYS",
    "FOREIGN_KEYS", "FOREIGN_KEYS_BY_TABLE", "NOT_NULL_COLUMNS", "RESTRICTED_COLUMNS",
    "ENUMS", "ENUM_COLUMNS", "MONITOR_CODE_CANDIDATES", "MonitorCleaningRule",
    "MONITOR_CLEANING_RULES", "ZERO_RANGE_RULES", "normalize_monitor_code",
    "monitor_candidate_for", "clean_monitor_value", "ENCOUNTER_JSON_SCHEMA_VERSION",
    "DEEPSEEK_ENCOUNTER_JSON_SCHEMA", "ENCOUNTER_JSON_SCHEMA", "create_table_sql",
    "validate_schema_metadata",
]
