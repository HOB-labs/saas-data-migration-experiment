"""Stage-specific AI+HITL recovery policy and evidence evaluation."""
from __future__ import annotations

import re
from typing import Any

STAGE_THRESHOLDS: dict[str, dict[str, Any]] = {
    "stage1": {
        "name": "Discovery & Profiling",
        "requirements": ["source connection succeeds", "at least one source record is profiled", "source fields are recorded"],
        "minimum_documents": 1,
        "minimum_fields": 1,
    },
    "stage2": {
        "name": "Schema Mapping",
        "requirements": ["all selected methods produce metrics", "each Accuracy, Precision, Recall, and F1-score meets its configured minimum", "critical mapping errors are zero"],
        "minimum_metrics": {"Accuracy": 0.85, "Precision": 0.85, "Recall": 0.85, "F1-score": 0.85},
        "maximum_critical_field_errors": 0,
    },
    "stage3": {
        "name": "Transformation",
        "requirements": ["transformation completes", "zero transformation errors", "target columns are emitted without source-name leakage"],
        "minimum_rows_transformed": 1,
        "maximum_transform_errors": 0,
    },
    "stage4": {
        "name": "Cloud Load",
        "requirements": ["target load succeeds", "at least one row is loaded", "loaded row count matches the stage-3 row count or configured pipeline cap"],
        "minimum_rows_loaded": 1,
        "require_load_success": True,
        "row_match_tolerance": 0.99,
    },
    "stage5": {
        "name": "Validation & Smoke Tests",
        "requirements": ["validation status is PASSED", "all mandatory checks pass", "no disallowed warnings remain", "all smoke tests pass"],
        "required_validation_status": "PASSED",
        "minimum_smoke_pass_rate": 1.0,
        "allow_warnings": False,
    },
}

HITL_RECOVERY_STAGES = frozenset({"stage1", "stage2", "stage3", "stage4"})


def normalize_stage(value: str | None) -> str | None:
    if not value:
        return None
    text = str(value).lower().replace(" ", "")
    if text in {"stage1", "1", "1/5"}:
        return "stage1"
    if text in {"stage2", "2", "2/5"}:
        return "stage2"
    if text in {"stage3", "stage3/4", "stage3/5", "3", "3/4", "3/5"}:
        return "stage3"
    if text in {"stage4", "4", "4/5"}:
        return "stage4"
    if text in {"stage5", "5", "5/5"}:
        return "stage5"
    return None


def detect_failed_stage(output: str, validation: dict[str, Any] | None = None) -> str | None:
    """Choose the earliest failed stage from current-attempt evidence."""
    text = output or ""
    patterns = [
        ("stage1", r"stage\s*1(?:/\d+)?[^\n]*(?:\bfailed\b|\berror\s*:)"),
        ("stage2", r"stage\s*2(?:/\d+)?[^\n]*(?:\bfailed\b|\berror\s*:)"),
        ("stage3", r"stage\s*3(?:/\d+)?[^\n]*(?:\bfailed\b|\berror\s*:)"),
        ("stage4", r"stage\s*4(?:/\d+)?[^\n]*(?:\bfailed\b|\berror\s*:)"),
        ("stage5", r"stage\s*5(?:/\d+)?[^\n]*(?:\bfailed\b|\berror\s*:|\bwarning\b)"),
    ]
    for stage, pattern in patterns:
        if re.search(pattern, text, re.IGNORECASE):
            return stage
    validation = validation or {}
    status = str(validation.get("status", "")).upper()
    if status in {"FAILED", "WARNING", "ERROR"}:
        return "stage5"
    return None


def stage_threshold(stage: str | None, policy: dict[str, Any] | None = None) -> dict[str, Any]:
    stage = normalize_stage(stage) or "stage5"
    configured = (policy or {}).get("stage_thresholds", {}).get(stage, {})
    result = dict(STAGE_THRESHOLDS[stage])
    result.update(configured)
    return result


def is_hitl_recovery_stage(stage: str | None) -> bool:
    """Return whether a failed stage may open the human-approved repair loop."""
    return (normalize_stage(stage) or "stage5") in HITL_RECOVERY_STAGES


def evaluate_stage(stage: str | None, output: str, validation: dict[str, Any] | None, policy: dict[str, Any] | None = None) -> dict[str, Any]:
    stage = normalize_stage(stage) or "stage5"
    threshold = stage_threshold(stage, policy)
    validation = validation or {}
    text = output or ""
    failed_marker = bool(re.search(rf"stage\s*{stage[-1]}(?:/\d+)?[^\n]*failed", text, re.IGNORECASE))
    reasons: list[str] = []
    observed: dict[str, Any] = {}
    if stage == "stage1":
        source = validation.get("sources", [{}])[0] if validation.get("sources") else {}
        source_records = source.get("source_records", source.get("rows_loaded"))
        source_fields = source.get("source_fields", source.get("fields"))
        # A retry may legitimately reuse a previously validated Stage 1 profile.
        # The adapter emits REUSED rather than COMPLETE in that path; both mean
        # that the discovery/profile gate has been satisfied for this attempt.
        completion = bool(re.search(r"stage\s*1[^\n]*(?:complete|reused)", text, re.I))
        observed = {"source_records": source_records, "source_fields": source_fields, "output_contains_completion": completion}
        passed = not failed_marker and completion and (source_records or 0) >= threshold.get("minimum_documents", 1) and (source_fields or 0) >= threshold.get("minimum_fields", 1)
    elif stage == "stage2":
        quality = validation.get("schema_matching_quality", {})
        observed = quality
        passed = bool(quality.get("passed"))
    elif stage == "stage3":
        completion = bool(re.search(r"stage\s*3(?:/\d+)?[^\n]*complete", text, re.I))
        error_match = re.search(r"stage\s*3(?:/\d+)?[^\n]*?(\d+)\s+errors?", text, re.I)
        row_match = re.search(r"(\d[\d,]*)\s+rows?\s+transformed", text, re.I)
        transform_errors = int(error_match.group(1)) if error_match else None
        rows_transformed = int(row_match.group(1).replace(",", "")) if row_match else None
        source = validation.get("sources", [{}])[0] if validation.get("sources") else {}
        details = source.get("details", {}) if isinstance(source, dict) else {}
        consistency = details.get("mapping_transformation_consistency", {}) if isinstance(details, dict) else {}
        leaked = consistency.get("source_field_names_in_output", []) if isinstance(consistency, dict) else []
        transform_errors = source.get("transform_errors", transform_errors) if isinstance(source, dict) else transform_errors
        rows_transformed = source.get("transformed_rows", rows_transformed) if isinstance(source, dict) else rows_transformed
        observed = {"output_contains_completion": completion, "transform_errors": transform_errors, "rows_transformed": rows_transformed, "source_field_names_in_output": leaked}
        passed = not failed_marker and completion and transform_errors == 0 and (rows_transformed or 0) >= threshold.get("minimum_rows_transformed", 1) and not leaked
    elif stage == "stage4":
        records = validation.get("sources", [])
        loads = [r for r in records if isinstance(r, dict) and r.get("load_success") is not None]
        row_tolerance = float(threshold.get("row_match_tolerance", 0.99))
        row_preservation = [
            min(float(r.get("rows_loaded")) / float(r.get("expected_rows") or r.get("transformed_rows")), 1.0)
            if isinstance(r.get("rows_loaded"), (int, float)) and isinstance(r.get("expected_rows") or r.get("transformed_rows"), (int, float)) and (r.get("expected_rows") or r.get("transformed_rows")) > 0 else 0.0
            for r in loads
        ]
        observed = {"load_success": [r.get("load_success") for r in loads], "rows_loaded": [r.get("rows_loaded") for r in loads], "expected_rows": [r.get("expected_rows", r.get("transformed_rows")) for r in loads], "row_preservation": row_preservation}
        passed = not failed_marker and any(r.get("load_success") is True and (r.get("rows_loaded") or 0) >= threshold.get("minimum_rows_loaded", 1) and preservation >= row_tolerance for r, preservation in zip(loads, row_preservation))
    else:
        observed = {"validation_status": validation.get("status"), "warnings": [r for r in validation.get("sources", []) if r.get("status") == "WARNING"]}
        passed = validation.get("status") == threshold.get("required_validation_status", "PASSED")
    if failed_marker:
        reasons.append("current attempt contains an explicit stage failure marker")
    if not passed and not reasons:
        reasons.append(f"stage-specific threshold for {stage} was not met")
    return {"stage": stage, "name": threshold["name"], "passed": bool(passed), "threshold": threshold, "observed": observed, "reasons": reasons}


__all__ = ["STAGE_THRESHOLDS", "HITL_RECOVERY_STAGES", "normalize_stage", "detect_failed_stage", "stage_threshold", "is_hitl_recovery_stage", "evaluate_stage"]
