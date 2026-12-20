#!/usr/bin/env python3
"""Interactive entry point for the single controlled migration experiment.

The user selects a dataset, target warehouse, schema-matching method(s),
condition, and repetition count. Dataset family is inferred automatically; the
runner then selects the compatible target adapter(s) and persists one experiment
manifest and summary.
"""
from __future__ import annotations

import argparse
import importlib.util
import hashlib
import json
import os
import re
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from hitl_review_ui import review as review_in_local_ui
from openai_hitl import analyze_current_attempt, last_analysis_status
from hitl_stage_policy import detect_failed_stage, evaluate_stage, is_hitl_recovery_stage, normalize_stage, stage_threshold

ROOT = Path(__file__).resolve().parent
ADAPTERS = {
    "nosql-bigquery": {"family": "NoSQL", "target": "BigQuery", "project": ROOT / "adapters" / "nosql" / "bigquery", "script": "nosql_to_bigquery_semantic.py"},
    "nosql-snowflake": {"family": "NoSQL", "target": "Snowflake", "project": ROOT / "adapters" / "nosql" / "snowflake", "script": "nosql_to_snowflake_semantic.py"},
    "sql-bigquery": {"family": "SQL", "target": "BigQuery", "project": ROOT / "adapters" / "sql" / "bigquery", "script": "run_pipeline.py"},
    "sql-snowflake": {"family": "SQL", "target": "Snowflake", "project": ROOT / "adapters" / "sql" / "snowflake", "script": "run_pipeline.py"},
}
DATASETS = [
    {"name": "sales", "family": "NoSQL", "description": "Sales documents"},
    {"name": "movies", "family": "NoSQL", "description": "Movie documents"},
    {"name": "uk_fsa_food_hygiene", "family": "NoSQL", "description": "UK food-hygiene records"},
    {"name": "uk_land_registry", "family": "NoSQL", "description": "UK land-registry records"},
    {"name": "chicago_taxi", "family": "SQL", "description": "Chicago taxi trips"},
    {"name": "stats19", "family": "SQL", "description": "STATS19 road collisions"},
    {"name": "nhs_pca", "family": "SQL", "description": "NHS primary-care data"},
    {"name": "companies_house", "family": "SQL", "description": "Companies House data"},
]
SCHEMA_METHODS = [
    {"label": "MiniLM", "adapter_name": "MiniLM"},
    {"label": "TF-IDF", "adapter_name": "TF-IDF"},
    {"label": "Edit Distance", "adapter_name": "EditDistance"},
]
SCHEMA_METHOD_NAMES = [item["adapter_name"] for item in SCHEMA_METHODS]
POLICY_PATH = ROOT / "experiment_policy.json"


def _load_json(path: Path, default: Any):
    try:
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else default
    except Exception:
        return default


def _new_id() -> str:
    return datetime.now(timezone.utc).strftime("exp_%Y%m%dT%H%M%SZ_") + uuid.uuid4().hex[:8]


def _ask_choice(prompt: str, options: list[str], default: int | None = None) -> int:
    while True:
        suffix = f" [{default}]" if default is not None else ""
        answer = input(f"{prompt}{suffix}: ").strip()
        if not answer and default is not None:
            return default - 1
        if answer.isdigit() and 1 <= int(answer) <= len(options):
            return int(answer) - 1
        print(f"  Enter a number from 1 to {len(options)}.")


def _ask_repetitions() -> int:
    while True:
        answer = input("Number of repetitions [1]: ").strip() or "1"
        try:
            repetitions = int(answer)
            if repetitions >= 1:
                return repetitions
        except ValueError:
            pass
        print("  Enter a whole number greater than or equal to 1.")


def select_run() -> tuple[dict[str, Any], str, list[str], str, int]:
    print("\n" + "=" * 72)
    print("  CONTROLLED MIGRATION EXPERIMENT")
    print("=" * 72)
    print("Select a dataset. Its NoSQL/SQL family is detected automatically.\n")
    for index, dataset in enumerate(DATASETS, 1):
        print(f"  {index}. {dataset['name']:<22} [{dataset['family']}] — {dataset['description']}")
    dataset = DATASETS[_ask_choice("Dataset", [item["name"] for item in DATASETS])]
    family = dataset["family"]
    print(f"\n  Detected source family: {family}")

    print("\nTarget warehouse:")
    warehouse_options = ["BigQuery", "Snowflake", "Both"]
    for index, option in enumerate(warehouse_options, 1):
        print(f"  {index}. {option}")
    warehouse = warehouse_options[_ask_choice("Warehouse", warehouse_options)]
    print(f"  Selected warehouse(s): {warehouse}")

    print("\nSchema matching method:")
    for index, method in enumerate(SCHEMA_METHODS, 1):
        print(f"  {index}. {method['label']}")
    print("  4. All three")
    method_choice = _ask_choice("Method", [item["label"] for item in SCHEMA_METHODS] + ["All three"])
    schema_methods = SCHEMA_METHOD_NAMES if method_choice == 3 else [SCHEMA_METHODS[method_choice]["adapter_name"]]
    print(f"  Selected method(s): {', '.join(schema_methods)}")

    print("\nCondition:")
    print("  1. AI-only  — one autonomous attempt; record evidence and outcome")
    print("  2. AI+HITL  — open local evidence UI and retry within the budget")
    condition = "ai-only" if _ask_choice("Condition", ["AI-only", "AI+HITL"]) == 0 else "ai-hitl"
    repetitions = _ask_repetitions()
    print(f"\n  Selection confirmed: {dataset['name']} | {family} | {warehouse} | {', '.join(schema_methods)} | {condition} | {repetitions} repetition(s)")
    return dataset, warehouse.lower(), schema_methods, condition, repetitions


def _select_adapters(family: str, warehouse: str) -> list[dict[str, Any]]:
    """Return adapters for the detected source family and requested warehouse."""
    normalised = warehouse.lower()
    if normalised not in {"bigquery", "snowflake", "both"}:
        raise ValueError(f"Unsupported warehouse: {warehouse}")
    return [
        adapter
        for adapter in ADAPTERS.values()
        if adapter["family"] == family
        and (normalised == "both" or adapter["target"].lower() == normalised)
    ]


def _adapter_command(adapter: dict[str, Any], dataset: str, schema_methods: list[str]) -> list[str]:
    return [
        sys.executable,
        adapter["script"],
        "--dataset",
        dataset,
        "--models",
        *schema_methods,
        "--repetitions",
        "1",
    ]


def _stage_plan(adapter: dict[str, Any]) -> list[tuple[str, str]]:
    """Return the visible pipeline stages for the selected source family."""
    if adapter["family"] == "NoSQL":
        return [
            ("1/5", "Discovery & Profiling"),
            ("2/5", "Schema Mapping"),
            ("3/5", "Transformation"),
            ("4/5", f"{adapter['target']} Load"),
            ("5/5", "Validation & Smoke Tests"),
        ]
    return [
        ("1", "Discover & Profile"),
        ("2", "Map & Design"),
        ("3/4", "ELT & Validation"),
        ("5", "Cutover & Report"),
    ]


def _stage_event(line: str) -> str | None:
    """Normalize an adapter stage marker for consistent parent-terminal output."""
    text = line.strip()
    match = re.search(
        r"\[?(?:STAGE|Stage)\s+([1-5](?:\s*[&–-]\s*[1-5])?(?:/[1-5])?)\b(.*)",
        text,
        re.IGNORECASE,
    )
    if not match:
        return None
    stage = re.sub(r"\s+", "", match.group(1))
    details = match.group(2).strip()
    details = details.lstrip(" ]—:-").strip()
    details = re.sub(
        r"^(?:STARTING|STARTED|RUNNING|COMPLETE|COMPLETED|FAILED|SKIPPED)\b[\]—: -]*",
        "",
        details,
        flags=re.IGNORECASE,
    ).strip()
    details = details.replace("]", "").strip()
    upper = text.upper()
    if "FAILED" in upper:
        status = "FAILED"
    elif "SKIPPED" in upper:
        status = "SKIPPED"
    elif "COMPLETE" in upper:
        status = "COMPLETE"
    elif "START" in upper or "RUNNING" in upper:
        status = "STARTED"
    else:
        return None
    return f"Stage {stage}: {status}" + (f" — {details}" if details else "")


def _load_json_file(path: Path) -> dict[str, Any] | None:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else None
    except (OSError, json.JSONDecodeError):
        return None


def _resolve_adapter_path(adapter: dict[str, Any], raw_path: str) -> Path:
    path = Path(raw_path.strip("`'\" ,:;()"))
    if path.is_absolute():
        return path
    for base in (adapter["project"], ROOT):
        candidate = base / path
        if candidate.exists():
            return candidate
    return adapter["project"] / path


def _structured_profile_counts(document: dict[str, Any], result_path: Path) -> dict[str, Any]:
    """Extract source rows/fields from the current adapter's structured profile."""
    stages = document.get("stages", {}) if isinstance(document.get("stages"), dict) else {}
    discovery = stages.get("discovery", {}) if isinstance(stages.get("discovery"), dict) else {}
    stage1 = stages.get("stage1", {}) if isinstance(stages.get("stage1"), dict) else {}
    source_records = discovery.get("total_docs", discovery.get("source_records"))
    source_fields = discovery.get("total_fields", discovery.get("source_fields"))
    if source_fields is None and isinstance(discovery.get("fields"), list):
        source_fields = len(discovery["fields"])
    if source_records is None:
        source_records = stage1.get("total_rows_scanned")

    profile_paths = [result_path.parent / "source_profile.json", result_path.parent / "profiling_summary.json"]
    for profile_path in profile_paths:
        profile = _load_json_file(profile_path)
        if not profile:
            continue
        payload = profile.get("payload", profile)
        if not isinstance(payload, dict):
            continue
        tables = []
        if isinstance(payload.get("table"), dict):
            tables = [payload]
        elif all(isinstance(value, dict) and isinstance(value.get("table"), dict) for value in payload.values()):
            tables = list(payload.values())
        if tables:
            if source_records is None:
                source_records = sum(int(item["table"].get("rows", 0) or 0) for item in tables)
            if source_fields is None:
                source_fields = sum(int(item["table"].get("columns", 0) or 0) for item in tables)
            break
        columns = payload.get("columns")
        table = payload.get("table")
        if source_fields is None and isinstance(columns, dict):
            source_fields = len(columns)
        if source_records is None and isinstance(table, dict):
            source_records = table.get("rows")

    return {
        "source_records": source_records,
        "source_fields": source_fields,
        "source_profile_path": str(next((path for path in profile_paths if path.exists()), "")),
    }


def _sql_target_schema_metadata(adapter: dict[str, Any], result_path: Path) -> tuple[list[str], dict[str, str]]:
    """Load the SQL adapter's version-controlled target names and types for HITL."""
    if adapter.get("family") != "SQL":
        return [], {}
    project = Path(adapter.get("project", ""))
    config_path = project / "config.py"
    if not config_path.exists():
        return [], {}
    dataset = result_path.parent.parent.name
    try:
        module_name = f"_hitl_sql_config_{abs(hash(str(config_path.resolve())))}"
        spec = importlib.util.spec_from_file_location(module_name, config_path)
        if spec is None or spec.loader is None:
            return [], {}
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        get_dataset_config = getattr(module, "get_dataset_config", None)
        config = get_dataset_config(dataset) if callable(get_dataset_config) else getattr(module, "DATASETS", {}).get(dataset, {})
    except Exception:
        return [], {}
    if not isinstance(config, dict):
        return [], {}

    names: list[str] = []
    types: dict[str, str] = {}

    def add_name(value: Any) -> None:
        field = str(value or "").strip()
        if field and field not in names:
            names.append(field)

    for target_fields in config.get("ai_matching_targets", {}).values():
        if isinstance(target_fields, list):
            for field in target_fields:
                add_name(field)
    for source_fields in config.get("schema_map", {}).values():
        if not isinstance(source_fields, dict):
            continue
        for target_spec in source_fields.values():
            if not isinstance(target_spec, (list, tuple)) or len(target_spec) < 2:
                continue
            target_name = str(target_spec[0] or "").strip()
            target_type = str(target_spec[1] or "").strip()
            add_name(target_name)
            if target_name and target_type:
                types[target_name] = target_type
    return names, types


def _validation_summary(adapter: dict[str, Any], output: str) -> dict[str, Any]:
    """Read adapter-persisted validation and data-quality results for one cycle."""
    result_paths: list[Path] = []
    saved_directories: list[Path] = []
    for line in output.splitlines():
        if "sql_migration_results.json" in line:
            for token in line.split():
                if token.rstrip("`'\" ,:;() ").endswith("sql_migration_results.json"):
                    result_paths.append(_resolve_adapter_path(adapter, token))
        if "Saved" in line and "evidence package:" in line:
            saved_directories.append(_resolve_adapter_path(adapter, line.split("evidence package:", 1)[1].strip()))
    for directory in saved_directories:
        if directory.is_dir():
            result_paths.extend(sorted(directory.glob("*_semantic_migration_results.json")))

    unique_paths = []
    for path in result_paths:
        if path not in unique_paths:
            unique_paths.append(path)

    records: list[dict[str, Any]] = []
    mapping_candidate_sources: list[dict[str, Any]] = []
    schema_mapping: dict[str, Any] = {}
    sql_target_field_names: list[str] = []
    sql_target_field_types: dict[str, str] = {}
    for path in unique_paths:
        document = _load_json_file(path)
        if not document:
            continue
        if path.name == "sql_migration_results.json":
            names, types = _sql_target_schema_metadata(adapter, path)
            for field_name in names:
                if field_name not in sql_target_field_names:
                    sql_target_field_names.append(field_name)
            sql_target_field_types.update(types)
            stages = document.get("stages", {})
            profile_counts = _structured_profile_counts(document, path)
            stage34 = stages.get("stage3_4", {}) if isinstance(stages.get("stage3_4"), dict) else {}
            etl = stage34.get("etl", {}) if isinstance(stage34.get("etl"), dict) else {}
            structured_stage = {
                **profile_counts,
                "transformed_rows": etl.get("total_rows_migrated"),
                "expected_rows": etl.get("total_rows_migrated"),
                "rows_loaded": etl.get("total_rows_migrated"),
                "load_success": bool(etl.get("total_rows_migrated", 0)),
            }
            for stage_name in ("stage3_4", "stage5"):
                stage = stages.get(stage_name, {})
                if isinstance(stage, dict):
                    validation = stage.get("validation", stage)
                    if isinstance(validation, dict) and validation.get("validation_status"):
                        records.append({
                            "source": f"{path}:stages.{stage_name}",
                            "stage": stage_name,
                            "status": validation["validation_status"],
                            "checks": validation.get("checks", []),
                            "details": validation,
                            **structured_stage,
                        })
            schema_mapping = stages.get("stage2", {}) if isinstance(stages.get("stage2", {}), dict) else {}
            for model, model_metrics in schema_mapping.items():
                report_path = path.parent / "stage2" / str(model) / "ai_matching_report.json"
                report = _load_json_file(report_path)
                candidates = []
                for rows in report.values() if isinstance(report, dict) else []:
                    if not isinstance(rows, list):
                        continue
                    for row in rows:
                        if not isinstance(row, dict):
                            continue
                        candidates.append({
                            "source_field": row.get("source_column") or row.get("source_field"),
                            "current_target": row.get("ai_suggested_target"),
                            "candidate_targets": [
                                item.get("target") for item in row.get("candidates", [])
                                if isinstance(item, dict) and item.get("target")
                            ],
                        })
                if candidates:
                    mapping_candidate_sources.append({
                        "source": str(report_path),
                        "stage": "stage2",
                        "model": model,
                        "mapping_candidates": candidates,
                    })
        else:
            validation_status = document.get("validation_status")
            stages = document.get("stages", {}) if isinstance(document.get("stages"), dict) else {}
            discovery = stages.get("discovery", {}) if isinstance(stages.get("discovery"), dict) else {}
            transformation = stages.get("transformation", {}) if isinstance(stages.get("transformation"), dict) else {}
            load = stages.get("load", {}) if isinstance(stages.get("load"), dict) else {}
            profile_counts = _structured_profile_counts(document, path)
            mapping_document = _load_json_file(path.parent / "governance_source_mapping.json")
            target_schema_document = _load_json_file(path.parent / "target_schema.json")
            target_schema_payload = target_schema_document.get("payload", target_schema_document) if isinstance(target_schema_document, dict) else {}
            target_schema_definition = target_schema_payload.get("definition", target_schema_payload) if isinstance(target_schema_payload, dict) else {}
            target_field_names = [
                str(field.get("name")).strip()
                for field in target_schema_definition.get("fields", [])
                if isinstance(field, dict) and str(field.get("name") or "").strip()
            ]
            target_field_types = {
                str(field.get("name")).strip(): str(field.get("type")).strip()
                for field in target_schema_definition.get("fields", [])
                if isinstance(field, dict)
                and str(field.get("name") or "").strip()
                and str(field.get("type") or "").strip()
            }
            mapping_candidates = []
            for source_field, prediction in (mapping_document.get("mapping", {}) if isinstance(mapping_document, dict) else {}).items():
                if not isinstance(prediction, dict):
                    continue
                mapping_candidates.append({
                    "source_field": source_field,
                    "current_target": prediction.get("target_col"),
                    "candidate_targets": [
                        candidate.get("target")
                        for candidate in prediction.get("candidates", [])[:3]
                        if isinstance(candidate, dict) and candidate.get("target")
                    ],
                })
            if validation_status:
                records.append({
                    "source": str(path),
                    "stage": "validation",
                    "model": document.get("model"),
                    "status": validation_status,
                    "overall_pass": document.get("overall_pass"),
                    "execution_status": document.get("execution_status"),
                    "rows_loaded": load.get("rows_loaded"),
                    "load_success": load.get("success"),
                    "source_records": profile_counts.get("source_records", discovery.get("total_docs")),
                    "source_fields": profile_counts.get("source_fields", discovery.get("total_fields")),
                    "transformed_rows": transformation.get("rows_transformed", transformation.get("transformed_rows")),
                    "transform_errors": transformation.get("errors", transformation.get("transform_errors", transformation.get("error_count"))),
                    "expected_rows": document.get("stages", {}).get("validation", {}).get("row_count", {}).get("pipeline_cap"),
                    "checks": stages.get("validation", {}).get("checks", []),
                    "details": stages.get("validation", {}),
                    "mapping_candidates": mapping_candidates,
                    "target_field_names": target_field_names,
                    "target_field_types": target_field_types,
                })
            model = document.get("model")
            mapping = document.get("stages", {}).get("schema_mapping", {})
            if model and isinstance(mapping, dict):
                schema_mapping[model] = {
                    key: mapping[key]
                    for key in ("Accuracy", "Precision", "Recall", "F1-score", "elapsed_s")
                    if key in mapping
                }

    required_stages = {"stage3_4", "stage5"} if adapter["family"] == "SQL" else set()
    observed_stages = {record.get("stage") for record in records}
    available = bool(records) and required_stages.issubset(observed_stages)
    statuses = [str(record["status"]).upper() for record in records]
    if not available:
        status = "NOT_AVAILABLE"
    elif any(value == "ERROR" for value in statuses):
        status = "ERROR"
    elif any(value == "FAILED" for value in statuses):
        status = "FAILED"
    elif any(value == "WARNING" for value in statuses):
        status = "WARNING"
    else:
        status = "PASSED"
    validation_units_passed = sum(value == "PASSED" for value in statuses)
    target_field_names = []
    target_field_types: dict[str, str] = {}
    for record in records:
        for field_name in record.get("target_field_names", []):
            if field_name not in target_field_names:
                target_field_names.append(field_name)
        for field_name, field_type in record.get("target_field_types", {}).items():
            if field_name and field_type:
                target_field_types[str(field_name)] = str(field_type)
    for field_name in sql_target_field_names:
        if field_name not in target_field_names:
            target_field_names.append(field_name)
    for field_name, field_type in sql_target_field_types.items():
        if field_name and field_type:
            target_field_types[str(field_name)] = str(field_type)
    return {
        "available": available,
        "status": status,
        "sources": records,
        "mapping_candidate_sources": mapping_candidate_sources,
        "target_field_names": target_field_names,
        "target_field_types": target_field_types,
        "schema_mapping": schema_mapping,
        "root_case_measurement": {
            "measurement_unit": "root_experiment_case",
            "validation_status": status,
            "validation_units": len(records),
            "validation_units_passed": validation_units_passed,
            "validation_units_not_passed": len(records) - validation_units_passed,
            "all_required_validations_passed": available and status == "PASSED",
        },
    }


def _schema_matching_quality(validation: dict[str, Any], schema_methods: list[str], policy: dict[str, Any]) -> dict[str, Any]:
    """Evaluate the research-quality gate for every selected matching method."""
    gate = policy.get("pass_definition", {}).get("schema_matching_quality_gate", {})
    stage_gate = policy.get("stage_thresholds", {}).get("stage2", {})
    thresholds = stage_gate.get("minimum_metrics", gate.get("minimum_metrics", {"Accuracy": 0.85, "Precision": 0.85, "Recall": 0.85, "F1-score": 0.85}))
    maximum_critical_errors = int(stage_gate.get("maximum_critical_field_errors", gate.get("maximum_critical_field_errors", 0)))
    raw = validation.get("schema_mapping", {})
    by_method: dict[str, dict[str, Any]] = {}
    if isinstance(raw, dict):
        if any(key in raw for key in thresholds):
            by_method[schema_methods[0] if len(schema_methods) == 1 else "__single__"] = raw
        else:
            by_method = {str(key): value for key, value in raw.items() if isinstance(value, dict)}
    method_results: dict[str, dict[str, Any]] = {}
    for method in schema_methods:
        metrics = by_method.get(method) or (by_method.get("__single__") if len(schema_methods) == 1 else None)
        metrics = metrics if isinstance(metrics, dict) else {}
        metric_failures = []
        for name, minimum in thresholds.items():
            value = metrics.get(name)
            if not isinstance(value, (int, float)) or float(value) < float(minimum):
                metric_failures.append({"metric": name, "observed": value, "minimum": minimum})
        critical_errors = metrics.get("critical_field_errors", metrics.get("critical_errors", []))
        if isinstance(critical_errors, int):
            critical_error_count = critical_errors
        elif isinstance(critical_errors, list):
            critical_error_count = len(critical_errors)
        else:
            critical_error_count = 0
        method_results[method] = {
            "passed": not metric_failures and critical_error_count <= maximum_critical_errors,
            "metrics": {name: metrics.get(name) for name in thresholds},
            "minimum_metrics": thresholds,
            "metric_failures": metric_failures,
            "critical_field_error_count": critical_error_count,
            "maximum_critical_field_errors": maximum_critical_errors,
        }
    return {
        "passed": bool(method_results) and all(item["passed"] for item in method_results.values()),
        "methods": method_results,
        "minimum_metrics": thresholds,
        "maximum_critical_field_errors": maximum_critical_errors,
    }


def _method_measurements(
    validation: dict[str, Any],
    schema_methods: list[str],
    dataset: str,
    warehouse: str,
    repetition: int,
    experiment_id: str,
    final_status: str,
    attempt_count: int,
    assurance: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Flatten one root case into one final measurement per selected method."""
    by_method = {
        record.get("model"): record
        for record in validation.get("sources", [])
        if record.get("model")
    }
    has_method_records = bool(by_method)
    assurance = assurance or {}
    method_scores = assurance.get("method_scores", {})
    root_case_id = f"{experiment_id}:{dataset}:{warehouse}:repetition_{repetition:02d}"
    measurements = []
    for method in schema_methods:
        record = by_method.get(method)
        quality_record = validation.get("schema_matching_quality", {}).get("methods", {}).get(method, {})
        if record:
            validation_status = str(record.get("status", "NOT_AVAILABLE")).upper()
        elif not has_method_records:
            validation_status = str(validation.get("status", "NOT_AVAILABLE")).upper()
        else:
            validation_status = "NOT_AVAILABLE"
        method_score = method_scores.get(method, {})
        stage2_observed = method_score.get("stage_scores", {}).get("stage2", {}).get("observed", {}).get("methods", {}).get(method, {}) if isinstance(method_score, dict) else {}
        method_passed = bool(method_score.get("passed")) if method_score else (bool(quality_record.get("passed")) and bool(record or not has_method_records) and validation_status == "PASSED")
        method_status = "PASSED" if method_passed else final_status if final_status in {"ESCALATED", "RETRY_EXHAUSTED"} else "FAILED"
        measurements.append({
            "measurement_id": f"{root_case_id}:{method}",
            "measurement_unit": "dataset_warehouse_repetition_method",
            "dataset": dataset,
            "warehouse": warehouse,
            "repetition": repetition,
            "method": method,
            "status": method_status,
            "validation_status": validation_status,
            "schema_matching_quality": quality_record,
            "research_score": method_score.get("score"),
            "research_threshold": method_score.get("threshold", assurance.get("threshold")),
            "raw_schema_metrics": stage2_observed.get("raw_metrics", {}) if isinstance(stage2_observed, dict) else {},
            "normalized_schema_metric_scores": stage2_observed.get("normalized_metric_scores", {}) if isinstance(stage2_observed, dict) else {},
            "stage_scores": method_score.get("stage_scores", {}),
            "score_measurement_unit": "dataset_warehouse_repetition_method",
            "overall_pass": record.get("overall_pass") if record else False,
            "execution_status": record.get("execution_status") if record else None,
            "rows_loaded": record.get("rows_loaded") if record else None,
            "load_success": record.get("load_success") if record else False,
            "root_case_id": root_case_id,
            "attempt_count": attempt_count,
            "diagnostic_source": record.get("source") if record else None,
        })
    return measurements


def _bounded_ratio(value: Any, minimum: Any) -> float:
    if not isinstance(value, (int, float)) or not isinstance(minimum, (int, float)):
        return 0.0
    if float(minimum) <= 0:
        return 1.0 if float(value) >= 0 else 0.0
    return max(0.0, min(1.0, float(value) / float(minimum)))


def _method_validation_record(validation: dict[str, Any], method: str | None) -> dict[str, Any]:
    if method:
        for record in validation.get("sources", []):
            if isinstance(record, dict) and record.get("model") == method:
                return record
    records = [record for record in validation.get("sources", []) if isinstance(record, dict)]
    return records[0] if len(records) == 1 else {}


def _stage_score_components(stage: str, output: str, validation: dict[str, Any], policy: dict[str, Any], method: str | None = None) -> dict[str, Any]:
    """Calculate a 0–1 score from the measurable requirements of one stage."""
    threshold = stage_threshold(stage, policy)
    components: dict[str, float] = {}
    observed: dict[str, Any] = {}
    text = output or ""
    if stage == "stage1":
        # Retries reuse a validated discovery/profile artifact and emit REUSED
        # rather than COMPLETE.  REUSED is a successful Stage 1 outcome, not a
        # missing source connection.
        completion = bool(re.search(r"stage\s*1(?:/\d+)?[^\n]*(?:complete|reused)", text, re.IGNORECASE))
        record = _method_validation_record(validation, method)
        records = record.get("source_records", record.get("rows_loaded")) if isinstance(record, dict) else None
        field_match = re.search(r"stage\s*1[^\n]*(\d[\d,]*)\s+fields", text, re.IGNORECASE)
        fields = record.get("fields", record.get("source_fields")) if isinstance(record, dict) else None
        fields = fields if isinstance(fields, (int, float)) else (int(field_match.group(1).replace(",", "")) if field_match else None)
        components = {
            "source_connection_and_completion": 1.0 if completion else 0.0,
            "profiled_source_records": _bounded_ratio(records, threshold.get("minimum_documents", 1)),
            "profiled_source_fields": _bounded_ratio(fields, threshold.get("minimum_fields", 1)),
        }
        observed = {"completion": completion, "source_records": records, "source_fields": fields}
    elif stage == "stage2":
        quality = validation.get("schema_matching_quality", {})
        minimums = quality.get("minimum_metrics", threshold.get("minimum_metrics", {}))
        methods = quality.get("methods", {})
        if method:
            methods = {method: methods.get(method, {})}
        method_scores: dict[str, Any] = {}
        for method, details in methods.items():
            metrics = details.get("metrics", {}) if isinstance(details, dict) else {}
            metric_scores = {name: _bounded_ratio(metrics.get(name), minimum) for name, minimum in minimums.items()}
            critical = details.get("critical_field_error_count", 0) if isinstance(details, dict) else 0
            critical_score = 1.0 if critical <= threshold.get("maximum_critical_field_errors", 0) else 0.0
            method_scores[method] = {
                "raw_metrics": {name: metrics.get(name) for name in minimums},
                "normalized_metric_scores": metric_scores,
                "critical_field_error_count": critical,
                "critical_field_error_score": critical_score,
            }
        flat = [value for details in method_scores.values() for value in details["normalized_metric_scores"].values()]
        flat.extend(details["critical_field_error_score"] for details in method_scores.values())
        components = {"schema_quality_metrics": sum(flat) / len(flat) if flat else 0.0}
        observed = {"methods": method_scores}
    elif stage == "stage3":
        completion = bool(re.search(r"stage\s*3(?:/\d+)?[^\n]*complete", text, re.IGNORECASE))
        error_match = re.search(r"stage\s*3(?:/\d+)?[^\n]*?(\d+)\s+errors?", text, re.IGNORECASE)
        row_match = re.search(r"(\d[\d,]*)\s+rows?\s+transformed", text, re.IGNORECASE)
        record = _method_validation_record(validation, method)
        details = record.get("details", {}) if isinstance(record, dict) else {}
        errors = record.get("transform_errors") if isinstance(record, dict) else None
        rows = record.get("transformed_rows") if isinstance(record, dict) else None
        errors = errors if isinstance(errors, (int, float)) else (int(error_match.group(1)) if error_match else None)
        rows = rows if isinstance(rows, (int, float)) else (int(row_match.group(1).replace(",", "")) if row_match else None)
        consistency = details.get("mapping_transformation_consistency", {}) if isinstance(details, dict) else {}
        leaked = consistency.get("source_field_names_in_output", []) if isinstance(consistency, dict) else []
        if not leaked and isinstance(record, dict):
            leaked = [
                check.get("id", check.get("check", "source_name_leakage"))
                for check in record.get("checks", [])
                if isinstance(check, dict)
                and "source_name" in str(check.get("id", check.get("check", ""))).lower()
                and check.get("passed") is False
            ]
        target_output_pass = not leaked
        components = {
            "transformation_completion": 1.0 if completion else 0.0,
            "transformed_rows": _bounded_ratio(rows, threshold.get("minimum_rows_transformed", 1)),
            "transformation_errors": 1.0 if errors == threshold.get("maximum_transform_errors", 0) else 0.0,
            "target_schema_output": 1.0 if target_output_pass else 0.0,
        }
        observed = {"completion": completion, "transformed_rows": rows, "transformation_errors": errors, "source_field_names_in_output": leaked}
    elif stage == "stage4":
        record = _method_validation_record(validation, method)
        records = [record] if record else []
        successes = [record.get("load_success") is True for record in records]
        loaded = [record.get("rows_loaded") for record in records]
        expected = [record.get("expected_rows") or record.get("transformed_rows") for record in records]
        preservation = [min(float(rows) / float(target), 1.0) if isinstance(rows, (int, float)) and isinstance(target, (int, float)) and target > 0 else 0.0 for rows, target in zip(loaded, expected)]
        components = {
            "load_success": sum(successes) / len(successes) if successes else 0.0,
            "non_empty_load": sum(isinstance(rows, (int, float)) and rows >= threshold.get("minimum_rows_loaded", 1) for rows in loaded) / len(loaded) if loaded else 0.0,
            "row_preservation": sum(preservation) / len(preservation) if preservation else 0.0,
        }
        observed = {"load_success": successes, "rows_loaded": loaded, "expected_rows": expected, "row_preservation": preservation}
    else:
        record = _method_validation_record(validation, method)
        records = [record] if record else []
        checks = [check for record in records for check in record.get("checks", []) if isinstance(check, dict) and check.get("applicable", True)]
        mandatory = [check for check in checks if check.get("mandatory", True) and str(check.get("effect", "FAILED")).upper() != "WARNING"]
        warnings = [check for check in checks if str(check.get("effect", "")).upper() == "WARNING" and check.get("passed") is False]
        mandatory_pass_rate = sum(check.get("passed") is True for check in mandatory) / len(mandatory) if mandatory else (1.0 if validation.get("status") == "PASSED" else 0.0)
        warning_free = 1.0 if not warnings else 0.0
        smoke_rates = [record.get("details", {}).get("smoke_pass_rate") for record in records if isinstance(record.get("details"), dict) and isinstance(record.get("details", {}).get("smoke_pass_rate"), (int, float))]
        components = {
            "validation_status": 1.0 if (str(record.get("status", validation.get("status", ""))).upper() == threshold.get("required_validation_status", "PASSED")) else 0.0,
            "mandatory_check_pass_rate": mandatory_pass_rate,
            "warning_free": warning_free,
            "smoke_test_pass_rate": sum(smoke_rates) / len(smoke_rates) if smoke_rates else (1.0 if validation.get("status") == "PASSED" else 0.0),
        }
        observed = {"validation_status": record.get("status", validation.get("status")), "check_count": len(checks), "mandatory_check_count": len(mandatory), "warning_count": len(warnings), "smoke_pass_rates": smoke_rates}
    return {"stage": stage, "name": threshold.get("name", stage), "components": components, "observed": observed, "score": sum(components.values()) / len(components) if components else 0.0}


def _strict_stage_gate_passed(stage: str, item: dict[str, Any], policy: dict[str, Any]) -> bool:
    """Evaluate the substantive gate for one stage without using the weighted score."""
    threshold = stage_threshold(stage, policy)
    observed = item.get("observed", {}) if isinstance(item, dict) else {}
    components = item.get("components", {}) if isinstance(item, dict) else {}
    if stage == "stage1":
        return bool(observed.get("completion")) and (observed.get("source_records") or 0) >= threshold.get("minimum_documents", 1) and (observed.get("source_fields") or 0) >= threshold.get("minimum_fields", 1)
    if stage == "stage2":
        methods = observed.get("methods", {})
        minimums = threshold.get("minimum_metrics", {})
        if not methods:
            return False
        for details in methods.values():
            raw = details.get("raw_metrics", {}) if isinstance(details, dict) else {}
            if any(not isinstance(raw.get(name), (int, float)) or float(raw.get(name)) < float(minimum) for name, minimum in minimums.items()):
                return False
            if details.get("critical_field_error_count", 0) > threshold.get("maximum_critical_field_errors", 0):
                return False
        return True
    if stage == "stage3":
        return bool(observed.get("completion")) and (observed.get("transformed_rows") or 0) >= threshold.get("minimum_rows_transformed", 1) and observed.get("transformation_errors") == threshold.get("maximum_transform_errors", 0) and not observed.get("source_field_names_in_output")
    if stage == "stage4":
        loads = observed.get("load_success", [])
        rows = observed.get("rows_loaded", [])
        expected = observed.get("expected_rows", [])
        preservation = observed.get("row_preservation", [])
        tolerance = float(threshold.get("row_match_tolerance", 0.99))
        return bool(loads) and all(value is True for value in loads) and all(isinstance(value, (int, float)) and value >= threshold.get("minimum_rows_loaded", 1) for value in rows) and all(isinstance(value, (int, float)) and value >= tolerance for value in preservation) and len(rows) == len(expected)
    return str(observed.get("validation_status", "")).upper() == threshold.get("required_validation_status", "PASSED") and components.get("mandatory_check_pass_rate", 0.0) >= 1.0 and components.get("warning_free", 0.0) >= 1.0 and components.get("smoke_test_pass_rate", 0.0) >= float(threshold.get("minimum_smoke_pass_rate", 1.0))


def _overall_research_score(output: str, validation: dict[str, Any], policy: dict[str, Any], schema_methods: list[str]) -> dict[str, Any]:
    """Calculate one weighted five-stage score independently for each method."""
    configured = policy.get("score_aggregation", {}).get("stage_weights", {})
    stages = ["stage1", "stage2", "stage3", "stage4", "stage5"]
    weights = {stage: float(configured.get(stage, 1.0)) for stage in stages}
    total_weight = sum(weights.values()) or float(len(stages))
    normalized_weights = {stage: weights[stage] / total_weight for stage in stages}
    methods = schema_methods or list(validation.get("schema_matching_quality", {}).get("methods", {})) or ["__single__"]
    method_scores = {}
    for method in methods:
        stage_scores = {}
        for stage in stages:
            item = _stage_score_components(stage, output, validation, policy, None if method == "__single__" else method)
            item["weight"] = normalized_weights[stage]
            item["strict_gate_passed"] = _strict_stage_gate_passed(stage, item, policy)
            stage_scores[stage] = item
        score = sum(item["score"] * item["weight"] for item in stage_scores.values())
        record = _method_validation_record(validation, None if method == "__single__" else method)
        method_quality = validation.get("schema_matching_quality", {}).get("methods", {}).get(method, {})
        method_status = str(record.get("status", validation.get("status", "NOT_AVAILABLE"))).upper()
        strict_stage_gates = {stage: bool(item.get("strict_gate_passed")) for stage, item in stage_scores.items()}
        method_passed = bool(method_quality.get("passed")) and method_status == "PASSED" and all(strict_stage_gates.values())
        method_scores[method] = {
            "method": method,
            "score": round(score, 6),
            "threshold": float(policy.get("threshold", 0.85)),
            "passed": method_passed,
            "strict_stage_gates": strict_stage_gates,
            "validation_status": method_status,
            "stage_scores": stage_scores,
            "weights": normalized_weights,
        }
    return {
        "method": "weighted_mean_of_stage_metric_scores_per_method",
        "measurement_unit": "dataset_warehouse_repetition_method",
        "method_scores": method_scores,
        "score": min((item["score"] for item in method_scores.values()), default=0.0),
        "score_scope": "attempt summary uses the minimum individual method score; final measurements use each method score",
        "weights": normalized_weights,
    }


def _assess_attempt(returncode: int, output: str, policy: dict[str, Any], validation: dict[str, Any] | None = None, schema_methods: list[str] | None = None) -> dict[str, Any]:
    markers = sorted(set(re.findall(r"\[(?:STAGE )?\d+(?:/\d+)?\s+FAILED\]|Traceback \(most recent call last\)|ERROR:", output, re.IGNORECASE)))
    validation = validation or {"available": False, "status": "NOT_AVAILABLE"}
    process_passed = returncode == 0 and not markers
    failed_stage = detect_failed_stage(output, validation)
    stage_gate = evaluate_stage(failed_stage or "stage5", output, validation, policy)
    migration_integrity_passed = validation.get("available") and validation.get("status") == "PASSED"
    schema_matching_quality_passed = validation.get("schema_matching_quality", {}).get("passed") is True
    schema_methods = schema_methods or list(validation.get("schema_matching_quality", {}).get("methods", {}))
    score_details = _overall_research_score(output, validation, policy, schema_methods)
    threshold = float(policy.get("threshold", 0.85))
    method_scores = score_details.get("method_scores", {})
    for method, item in method_scores.items():
        record = _method_validation_record(validation, None if method == "__single__" else method)
        method_status = str(record.get("status", validation.get("status", "NOT_AVAILABLE"))).upper()
        method_quality_passed = validation.get("schema_matching_quality", {}).get("methods", {}).get(method, {}).get("passed") is True
        item["process_passed"] = process_passed
        item["migration_integrity_passed"] = method_status == "PASSED"
        item["schema_matching_quality_passed"] = method_quality_passed
        item["strict_stage_gates_passed"] = all(item.get("strict_stage_gates", {}).values())
        item["passed"] = process_passed and method_status == "PASSED" and method_quality_passed and item["strict_stage_gates_passed"]
    passed = process_passed and migration_integrity_passed and schema_matching_quality_passed and all(item.get("passed") is True for item in method_scores.values())
    failed_criteria = []
    if not process_passed:
        failed_criteria.append("adapter_execution")
    if not validation.get("available"):
        failed_criteria.append("data_quality_validation_unavailable")
    elif not migration_integrity_passed:
        failed_criteria.append("data_quality_validation")
    if not schema_matching_quality_passed:
        failed_criteria.append("schema_matching_quality")
    return {
        "passed": passed,
        "score": score_details["score"],
        "threshold": threshold,
        "score_aggregation": score_details,
        "method_scores": method_scores,
        "failed_stage": failed_stage,
        "stage_gate": stage_gate,
        "execution_completed": process_passed,
        "validation_status": validation.get("status"),
        "migration_integrity_passed": bool(migration_integrity_passed),
        "schema_matching_quality_passed": bool(schema_matching_quality_passed),
        "failure_markers": markers,
        "failed_criteria": failed_criteria,
    }


def _failure_excerpt(output: str, limit: int = 20) -> list[str]:
    """Keep the actionable error lines without copying the full adapter log."""
    lines = [
        line.strip()
        for line in output.splitlines()
        if re.search(r"FAILED|ERROR|Traceback|Exception|OperationalError|missing|invalid", line, re.IGNORECASE)
    ]
    return lines[-limit:]


def _failed_validation_checks(validation: dict[str, Any]) -> list[dict[str, Any]]:
    """Extract failed persisted checks while preserving their observed details."""
    failed: list[dict[str, Any]] = []

    def visit(value: Any, path: str = "validation") -> None:
        if isinstance(value, dict):
            flag = value.get("pass") if "pass" in value else value.get("passed")
            has_check_flag = "pass" in value or "passed" in value
            effect = str(value.get("effect", "")).upper()
            blocking = bool(value.get("mandatory", True)) or effect == "FAILED"
            if (flag is False and blocking) or (not has_check_flag and str(value.get("status", "")).upper() in {"FAILED", "ERROR", "NOT_EXECUTED"} and path.endswith(".checks")):
                failed.append({"check": path, "check_id": value.get("id", path.rsplit("[", 1)[-1].rstrip("]")), "observed": value})
            for key, child in value.items():
                if key not in {"pass", "passed", "status"}:
                    visit(child, f"{path}.{key}")
        elif isinstance(value, list):
            for index, child in enumerate(value):
                visit(child, f"{path}[{index}]")

    for source in validation.get("sources", []):
        visit(source.get("checks", []), str(source.get("source", "validation_checks")))
    return failed


def _validation_warnings(validation: dict[str, Any]) -> list[dict[str, Any]]:
    """Extract non-mandatory warnings separately from blocking failures."""
    warnings: list[dict[str, Any]] = []
    for source in validation.get("sources", []):
        for index, check in enumerate(source.get("checks", [])):
            if not isinstance(check, dict):
                continue
            if check.get("passed") is False and not check.get("mandatory", True) and str(check.get("effect", "")).upper() == "WARNING":
                warnings.append({
                    "check": f"{source.get('source', 'validation_checks')}[{index}]",
                    "observed": check,
                })
    return warnings


def _stage2_mapping_repairs_from_evidence(validation: dict[str, Any], limit: int = 5) -> list[dict[str, Any]]:
    """Select bounded one-to-one mapping repairs from this attempt's candidate table."""
    repairs: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    candidate_sources = list(validation.get("mapping_candidate_sources", [])) + list(validation.get("sources", []))
    candidates_by_source: dict[str, dict[str, Any]] = {}
    for source in candidate_sources:
        if not isinstance(source, dict):
            continue
        for candidate in source.get("mapping_candidates", []):
            if not isinstance(candidate, dict):
                continue
            source_field = str(candidate.get("source_field") or "").strip()
            if source_field and source_field not in candidates_by_source:
                candidates_by_source[source_field] = candidate
    used_targets: set[str] = set()
    target_types = {
        str(name).strip(): str(value).strip()
        for name, value in validation.get("target_field_types", {}).items()
        if str(name).strip() and str(value).strip()
    }
    for source_field in sorted(candidates_by_source):
        candidate = candidates_by_source[source_field]
        current_target = str(candidate.get("current_target") or "").strip()
        targets = [str(value).strip() for value in candidate.get("candidate_targets", []) if str(value).strip()]
        target_field = next((target for target in targets if target != current_target and target not in used_targets), "")
        if not target_field:
            continue
        key = (source_field, target_field)
        if key in seen:
            continue
        seen.add(key)
        used_targets.add(target_field)
        action = {
            "action": "repair_target_field_mapping",
            "stage": "stage2",
            "issue_id": "schema_mapping_quality_failure",
            "reason": f"The current attempt's constrained candidate table ranked {target_field} as the first unused alternative for {source_field}; the current mapping was {current_target}.",
            "target_field": target_field,
            "source_field": source_field,
        }
        if target_field in target_types:
            action["target_type"] = target_types[target_field]
        repairs.append(action)
        if len(repairs) >= limit:
            break
    return repairs


def _proposal_matches_current_evidence(proposal: dict[str, Any], validation: dict[str, Any], failed_stage: str) -> bool:
    """Fail closed when a proposal names a mapping not supported by this attempt."""
    if proposal.get("action") != "apply_evidence_based_corrections_and_retry" or failed_stage not in {"stage2", "stage4"}:
        return True
    if failed_stage == "stage4":
        supported_actions = {
            "recoerce_target_types_before_load",
            "enforce_target_schema_output",
            "rebuild_transform_and_load",
            "repair_target_field_mapping",
        }
        actions = proposal.get("repair_actions", [])
        if not isinstance(actions, list) or not actions or any(not isinstance(item, dict) for item in actions):
            return False
        if any(item.get("action") not in supported_actions for item in actions):
            return False
        if any(item.get("human_approved_action") is not True for item in actions):
            return False
        if any(str(item.get("stage") or "").lower().replace("/", "") not in {"stage4", "4", "stage34", "34"} for item in actions):
            return False
        mapping_actions = [item for item in actions if item.get("action") == "repair_target_field_mapping"]
        if mapping_actions:
            if not _proposal_matches_current_evidence(
                {**proposal, "repair_actions": mapping_actions}, validation, "stage2"
            ):
                return False
        return True
    candidate_sources = list(validation.get("mapping_candidate_sources", [])) + list(validation.get("sources", []))
    evidence_pairs: set[tuple[str, str]] = set()
    current_targets: dict[str, str] = {}
    for source in candidate_sources:
        if not isinstance(source, dict):
            continue
        for item in source.get("mapping_candidates", []):
            if not isinstance(item, dict):
                continue
            source_field = str(item.get("source_field") or "").strip()
            current_target = str(item.get("current_target") or "").strip()
            if source_field and current_target:
                current_targets[source_field] = current_target
            evidence_pairs.update(
                (source_field, str(target).strip())
                for target in item.get("candidate_targets", [])
                if source_field and str(target).strip() and str(target).strip() != current_target
            )
    evidence_sources = {
        str(item.get("source_field") or "").strip()
        for source in candidate_sources
        if isinstance(source, dict)
        for item in source.get("mapping_candidates", [])
        if isinstance(item, dict) and str(item.get("source_field") or "").strip()
    }
    target_field_names = {
        str(field_name).strip()
        for field_name in validation.get("target_field_names", [])
        if str(field_name).strip()
    }
    target_field_types = {
        str(field_name).strip(): str(field_type).strip()
        for field_name, field_type in validation.get("target_field_types", {}).items()
        if str(field_name).strip() and str(field_type).strip()
    }
    allow_human_target_suggestions = isinstance(proposal.get("human_selected_mapping_repairs"), list)
    actions = proposal.get("repair_actions", [])
    if not isinstance(actions, list) or not actions or any(not isinstance(item, dict) for item in actions):
        return False
    sources = [str(item.get("source_field") or "").strip() for item in actions]
    targets = [str(item.get("target_field") or "").strip() for item in actions]
    if not all(sources) or not all(targets) or len(sources) != len(set(sources)) or len(targets) != len(set(targets)):
        return False
    return bool(actions) and all(
        item.get("action") == "repair_target_field_mapping"
        and (
            not allow_human_target_suggestions
            or (
                item.get("human_approved_match") is True
                and item.get("human_approval_decision") == "approve_source_target_match"
            )
        )
        and str(item.get("source_field") or "").strip() in evidence_sources
        and str(item.get("target_field") or "").strip() != current_targets.get(str(item.get("source_field") or "").strip())
        and (
            (str(item.get("source_field") or "").strip(), str(item.get("target_field") or "").strip()) in evidence_pairs
            or (
                allow_human_target_suggestions
                and str(item.get("target_field") or "").strip() in target_field_names
                and str(item.get("target_type") or "").strip().upper()
                == target_field_types.get(str(item.get("target_field") or "").strip(), "").upper()
            )
        )
        for item in actions if isinstance(item, dict)
    )


def _build_rule_based_proposal(
    assurance: dict[str, Any],
    validation: dict[str, Any],
    failure_excerpt: list[str],
    schema_methods: list[str],
) -> dict[str, Any]:
    """Produce a corrective proposal tied to the evidence, not a generic retry."""
    issues: list[dict[str, Any]] = []
    changes: list[str] = []
    repair_actions: list[dict[str, Any]] = []
    markers = assurance.get("failure_markers", [])
    failed_criteria = assurance.get("failed_criteria", [])
    failed_checks = _failed_validation_checks(validation)
    warning_checks = _validation_warnings(validation)
    observed_error = failure_excerpt[-1] if failure_excerpt else "No detailed adapter error was persisted."
    failed_stage = detect_failed_stage("\n".join(failure_excerpt + markers), validation) or "stage5"
    stage_requirements = stage_threshold(failed_stage)

    if "adapter_execution" in failed_criteria:
        issues.append({
            "issue_id": "adapter_execution",
            "severity": "blocking",
            "observed": failure_excerpt or markers or ["Adapter exited unsuccessfully."],
            "evidence_source": "adapter_output.log and attempt_result.json",
        })
        stage_text = " ".join(failure_excerpt + markers).lower()
        explicit_stage_1 = bool(re.search(r"stage\s*1(?:\b|/)", stage_text))
        explicit_stage_2 = bool(re.search(r"stage\s*2(?:\b|/)", stage_text))
        explicit_stage_3_4 = bool(re.search(r"stage\s*(?:3/4|3/5|4/5|3\b|4\b)", stage_text))
        explicit_stage_5 = bool(re.search(r"stage\s*5(?:\b|/)", stage_text))
        if explicit_stage_1 or (not (explicit_stage_2 or explicit_stage_3_4 or explicit_stage_5) and ("discover" in stage_text or "profile" in stage_text)):
            changes.append("Fix the Stage 1 source connection, database, table, or profiling error identified in the evidence, then regenerate the source profile before continuing.")
            repair_actions.append({"action": "refresh_source_profile", "stage": "stage1", "reason": "The approved retry must rebuild the source profile from the current source."})
        elif explicit_stage_2 or (not (explicit_stage_3_4 or explicit_stage_5) and ("mapping" in stage_text or "schema" in stage_text)):
            changes.append("Apply only source-to-target mapping corrections supported by the current attempt's candidate list, then recompute Stage 2 metrics before continuing.")
            repair_actions.extend(_stage2_mapping_repairs_from_evidence(validation))
        elif explicit_stage_3_4 or (not explicit_stage_5 and ("transform" in stage_text or "load" in stage_text)):
            changes.append("Correct the transformation or target-load failure identified in the evidence, then rerun the affected load from the newly generated transformation output.")
            repair_actions.append({"action": "rebuild_transform_and_load", "stage": failed_stage if failed_stage == "stage4" else "stage3_4", "reason": "The approved retry must rebuild transformation output and reload the target."})
        elif explicit_stage_5:
            changes.append("Stage 5 is validation-only. Preserve the failed validation evidence and stop; no HITL repair or Stage 5 retry is permitted.")
        else:
            changes.append(f"Resolve the adapter execution error identified by the latest evidence ({observed_error}), then rerun the affected stages from fresh source data.")
            repair_actions.append({"action": "rebuild_transform_and_load", "stage": "stage3_4", "reason": "The approved retry must execute the affected pipeline stages from fresh source data."})

    if "data_quality_validation_unavailable" in failed_criteria:
        issues.append({
            "issue_id": "data_quality_validation_unavailable",
            "severity": "blocking",
            "observed": "Required persisted validation records were not found for this attempt.",
            "evidence_source": "adapter result files discovered for the current attempt",
        })
        changes.append("Make the current attempt persist all required validation result files. Because this is a Stage 5 evidence failure, stop and escalate rather than retrying validation.")
        if is_hitl_recovery_stage(failed_stage):
            repair_actions.append({"action": "persist_current_validation_evidence", "stage": failed_stage, "reason": "The approved retry must create fresh validation evidence for this attempt."})

    if "data_quality_validation" in failed_criteria:
        issues.append({
            "issue_id": "data_quality_validation",
            "severity": "blocking",
            "observed": failed_checks or [{"status": validation.get("status", "FAILED")}],
            "evidence_source": "current attempt validation results",
        })
        if failed_checks:
            names = ", ".join(item["check"] for item in failed_checks[:5])
            changes.append(f"Correct the failed data-quality checks ({names}), then rerun transformation, loading, and validation against the new target state.")
            action_by_check = {
                "source_name_leakage": ("enforce_target_schema_output", "stage3", "Remove source-name leakage and emit only independent target-schema fields."),
                "schema_completeness": ("enforce_target_schema_output", "stage3", "Add missing target-schema fields and emit the exact target column set."),
                "type_compatibility": ("recoerce_target_types_before_load", "stage3", "Reapply target-schema type coercion before loading."),
                "row_preservation": ("rebuild_transform_and_load", "stage3_4", "Rebuild the transformed rows and reload the target."),
                "smoke_tests": ("rerun_target_validation", "stage5", "Rerun target smoke tests after the corrected load."),
            }
            for failed_check in failed_checks:
                check_id = failed_check.get("check_id")
                if check_id in action_by_check:
                    action, stage, reason = action_by_check[check_id]
                    if failed_stage == "stage4" and action != "rerun_target_validation":
                        stage = "stage4"
                    if is_hitl_recovery_stage(stage) and not any(item.get("action") == action for item in repair_actions):
                        repair_actions.append({"action": action, "stage": stage, "issue_id": check_id, "reason": reason})
                    elif not is_hitl_recovery_stage(stage):
                        changes.append(f"The {check_id} check is Stage 5 validation evidence; preserve it and escalate instead of retrying Stage 5.")
        elif warning_checks:
            for warning in warning_checks:
                observed = warning.get("observed", {}) if isinstance(warning, dict) else {}
                changes.append(f"Resolve the specific Stage 5 warning recorded at {warning.get('check', 'validation check')}: {observed}.")
            changes.append("No executable repair is proposed because the current evidence does not prove a safe source-to-target correction; stop and escalate rather than repeat unchanged work.")
        else:
            changes.append("The current evidence does not identify a safe executable correction for the failed validation. Stop and escalate instead of repeating the unchanged pipeline.")
        if validation.get("status") == "WARNING":
            changes.append("Resolve every recorded validation warning before accepting the research measurement; this two-gate policy does not allow warnings in a final pass.")

    if not failed_checks and warning_checks and not failed_criteria and validation.get("status") == "WARNING":
        issues.append({
            "issue_id": "non_blocking_validation_warning",
            "severity": "warning",
            "observed": warning_checks,
            "evidence_source": "current attempt validation results",
        })
        changes.append("No automatic retry is required: preserve this non-mandatory warning for review and do not treat it as a migration error.")

    if "schema_matching_quality" in failed_criteria:
        quality = validation.get("schema_matching_quality", {})
        failed_methods = {
            method: details
            for method, details in quality.get("methods", {}).items()
            if not details.get("passed")
        }
        issues.append({
            "issue_id": "schema_matching_quality",
            "severity": "blocking",
            "observed": failed_methods or quality,
            "evidence_source": "current attempt schema-matching metrics",
        })
        changes.append(f"Improve the selected method's mapping quality until every configured metric meets {stage_requirements.get('minimum_metrics', {})} and critical mapping errors are zero, then recompute Stage 2 from the approved field-level repairs.")
        if failed_stage == "stage2":
            existing = {(item.get("source_field"), item.get("target_field")) for item in repair_actions}
            repair_actions.extend(
                item for item in _stage2_mapping_repairs_from_evidence(validation)
                if (item.get("source_field"), item.get("target_field")) not in existing
            )

    if not issues:
        issues.append({
            "issue_id": "unclassified_failure",
            "severity": "blocking",
            "observed": failure_excerpt or ["The assurance gate did not pass."],
            "evidence_source": "current attempt evidence package",
        })
        changes.append("The current attempt evidence is insufficient to name a safe executable correction. Stop and escalate for a human-led diagnosis.")

    first_observed = issues[0].get("observed") if issues else observed_error
    if warning_checks and not failed_checks:
        first_observed = warning_checks[0].get("observed", first_observed)
    if isinstance(first_observed, list):
        first_observed = first_observed[0] if first_observed else observed_error
    return {
        "action": "apply_evidence_based_corrections_and_retry" if repair_actions else "stop_and_escalate",
        "failed_stage": failed_stage,
        "root_cause": str(first_observed),
        "evidence_chain": [
            f"failed_stage={failed_stage}",
            f"failed_criteria={list(failed_criteria)}",
            f"failed_checks={failed_checks[:5]}",
            f"warnings={warning_checks[:5]}",
            f"failure_excerpt={failure_excerpt[:5]}",
        ],
        "issue_diagnosis": issues,
        "proposed_changes": changes,
        "repair_actions": repair_actions,
        "validation": "Use only the new attempt's persisted execution and data-quality results; require every previously failed check to pass.",
        "rollback": "Do not promote the attempt if any diagnosed issue remains; preserve both attempts and escalate.",
        "evidence_basis": {
            "failed_criteria": list(failed_criteria),
            "failure_markers": list(markers),
            "failed_validation_check_count": len(failed_checks),
            "warning_check_count": len(warning_checks),
            "failure_excerpt": list(failure_excerpt),
        },
    }


def _build_ai_proposal(
    assurance: dict[str, Any],
    validation: dict[str, Any],
    failure_excerpt: list[str],
    schema_methods: list[str],
    prior_evidence: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Ask OpenAI to diagnose the current evidence; keep retry execution local."""
    failed_stage = detect_failed_stage("\n".join(failure_excerpt + assurance.get("failure_markers", [])), validation) or "stage5"
    if not is_hitl_recovery_stage(failed_stage):
        proposal = _build_rule_based_proposal(assurance, validation, failure_excerpt, schema_methods)
        proposal["action"] = "stop_and_escalate"
        proposal["repair_actions"] = []
        proposal["proposed_changes"] = list(proposal.get("proposed_changes", [])) + [
            "Stage 5 is validation-only: do not open an executable HITL retry loop for this failure."
        ]
        proposal["provider"] = "stage_policy_guard"
        proposal["model"] = None
        proposal["openai_analysis_status"] = {"status": "not_invoked", "reason": "stage5_validation_only"}
        return proposal
    print(f"  [HITL] OpenAI analysis requested for {failed_stage} using current-attempt evidence.", flush=True)
    proposal = analyze_current_attempt(
        assurance=assurance,
        validation=validation,
        failure_excerpt=failure_excerpt,
        schema_methods=schema_methods,
        failed_stage=failed_stage,
        stage_threshold=stage_threshold(failed_stage),
        prior_evidence=prior_evidence,
    )
    analysis_status = last_analysis_status()
    fallback = _build_rule_based_proposal(assurance, validation, failure_excerpt, schema_methods)
    fallback["provider"] = "deterministic_fallback"
    fallback["model"] = None
    fallback["openai_analysis_status"] = analysis_status or {"status": "fallback", "reason": "analysis_unavailable"}
    base = dict(proposal) if proposal is not None else fallback
    base["openai_analysis_status"] = analysis_status or base.get("openai_analysis_status", {})
    base.setdefault("failed_stage", failed_stage)

    if failed_stage == "stage2":
        deterministic_repairs = _stage2_mapping_repairs_from_evidence(validation)
        base["openai_proposed_repair_actions"] = list(base.get("repair_actions", []))
        base["repair_source"] = "deterministic_candidate_solver"
        base["openai_diagnosis_only"] = True
        if deterministic_repairs:
            for action in deterministic_repairs:
                action["stage"] = failed_stage
            base["action"] = "apply_evidence_based_corrections_and_retry"
            base["repair_actions"] = deterministic_repairs
            base["proposed_changes"] = list(base.get("proposed_changes", [])) + [
                "Executable mapping repairs are selected locally from the current candidate table with one source-to-one target constraints; OpenAI diagnosis is advisory only."
            ]
            return base
        base["action"] = "stop_and_escalate"
        base["repair_actions"] = []
        base["root_cause"] = str(base.get("root_cause") or "No safe one-to-one candidate mapping was available in the current attempt evidence.")
        base["proposed_changes"] = list(base.get("proposed_changes", [])) + [
            "No executable mapping is proposed because the current candidate table did not provide a safe one-to-one repair."
        ]
        return base

    if proposal is not None:
        proposal["openai_analysis_status"] = analysis_status
        proposal.setdefault("failed_stage", failed_stage)
        if proposal.get("failed_stage") != failed_stage:
            proposal["action"] = "stop_and_escalate"
            proposal["repair_actions"] = []
        return proposal
    return fallback


def _write_json(path: Path, value: Any) -> None:
    path.write_text(json.dumps(value, indent=2, default=str), encoding="utf-8")


def _review_in_terminal(evidence: dict[str, Any]) -> dict[str, Any]:
    """Fallback for environments that prevent binding a local browser port."""
    print("\n" + "-" * 72)
    print("  LOCAL HITL UI UNAVAILABLE — TERMINAL REVIEW FALLBACK")
    print("-" * 72)
    print(f"  Configuration : {evidence['run_configuration']}")
    print(f"  Dataset       : {evidence['dataset']}")
    print(f"  Attempt       : {evidence['attempt']}")
    print(f"  Assurance     : {evidence['assurance']['score']:.2f} / {evidence['assurance']['threshold']:.2f}")
    print(f"  Data quality  : {evidence.get('validation', {}).get('status', 'NOT_AVAILABLE')}")
    print(f"  Failed        : {', '.join(evidence['assurance']['failed_criteria'])}")
    proposal = evidence.get("ai_proposal") or {}
    retry_allowed = proposal.get("action") == "apply_evidence_based_corrections_and_retry" and bool(proposal.get("repair_actions"))
    selected_stage4_repairs: list[dict[str, Any]] = []
    stage4_action_decisions: list[dict[str, Any]] = []
    if retry_allowed and proposal.get("failed_stage") == "stage4":
        print("\n  Review each Stage 4 suggestion individually:")
        for index, item in enumerate(proposal.get("repair_actions", [])):
            print(f"\n  Suggestion {index + 1}: {item.get('action')} — {item.get('reason', 'No reason recorded')}")
            choice = _ask_choice("  Decision", ["Approve AI suggestion", "Reject suggestion", "Provide alternative"], default=1)
            record = {"action_index": index, "ai_action": item.get("action"), "decision": ["approve", "reject", "alternative"][choice]}
            if choice == 0:
                approved = dict(item)
                approved.update({"human_approved_action": True, "human_decision": "approve_ai_suggestion", "action_index": index})
                selected_stage4_repairs.append(approved)
                record["implementation_status"] = "pending_stage4_retry"
            elif choice == 2:
                alternative_action = input("  Alternative executable action: ").strip()
                alternative_reason = input("  Human solution: ").strip()
                if alternative_action and alternative_reason:
                    alternative = dict(item)
                    alternative.update({"action": alternative_action, "stage": "stage4", "reason": alternative_reason, "human_approved_action": True, "human_decision": "approve_human_alternative", "original_ai_action": item.get("action"), "human_alternative": True, "action_index": index})
                    selected_stage4_repairs.append(alternative)
                    record.update({"implementation_status": "pending_stage4_retry", "selected_action": alternative_action, "human_alternative_reason": alternative_reason})
                else:
                    record["implementation_status"] = "rejected_invalid_alternative"
            else:
                record["implementation_status"] = "rejected_by_human"
            stage4_action_decisions.append(record)
        action = "retry" if selected_stage4_repairs else "stop"
    elif retry_allowed:
        print("\n  1. Approve the proposed repair for the failed stage")
        print("  2. Stop and escalate; preserve evidence")
        action = "retry" if _ask_choice("Decision", ["Approve stage repair", "Stop/escalate"]) == 0 else "stop"
    else:
        print("\n  No executable repair for the failed stage was proposed; retry is disabled.")
        action = "stop"
    rationale = input("  Decision rationale (optional): ").strip()
    return {
        "decision_id": str(uuid.uuid4()),
        "action": action,
        "rationale": rationale,
        "source": "terminal_hitl_fallback",
        "evidence_pack": evidence["evidence_path"],
        "selected_stage4_repairs": selected_stage4_repairs,
        "stage4_action_decisions": stage4_action_decisions,
    }


def _review_in_local_ui(evidence: dict[str, Any]) -> dict[str, Any]:
    """Open the local evidence UI and wait for the human decision."""
    try:
        return review_in_local_ui(evidence)
    except OSError as exc:
        print(f"\n  Could not start the local HITL UI ({exc}).", flush=True)
        print("  Falling back to the terminal review so the run remains controllable.", flush=True)
        return _review_in_terminal(evidence)


def _run_attempt(
    adapter: dict[str, Any],
    dataset: str,
    schema_methods: list[str],
    condition: str,
    experiment_id: str,
    repetition: int,
    attempt: int,
    run_dir: Path,
    decision: dict[str, Any] | None,
    policy: dict[str, Any],
    retry_context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    run_dir.mkdir(parents=True, exist_ok=True)
    retry_context_path = run_dir / "retry_context.json" if retry_context else None
    if retry_context_path:
        _write_json(retry_context_path, retry_context)
    command = _adapter_command(adapter, dataset, schema_methods)
    env = {
        **os.environ,
        "PYTHONUNBUFFERED": "1",
        "EXPERIMENT_ID": experiment_id,
        "EXPERIMENT_CONDITION": condition,
        "EXPERIMENT_RUN_CONFIGURATION": adapter["target"].lower(),
        "EXPERIMENT_DATASET": dataset,
        "EXPERIMENT_REPETITION": str(repetition),
        "EXPERIMENT_ATTEMPT": str(attempt),
    }
    if decision:
        env["HITL_DECISION_FILE"] = decision.get("decision_file", "")
        env["HITL_RECOVERY_RATIONALE"] = decision.get("rationale", "")
    if retry_context and retry_context_path:
        env["HITL_RETRY_CONTEXT_FILE"] = str(retry_context_path)
        env["HITL_PRIOR_EVIDENCE_PACK"] = str(retry_context["prior_evidence_path"])
        env["HITL_CURRENT_ATTEMPT_DIR"] = str(run_dir)
        env["HITL_STAGE_TO_RERUN"] = str(retry_context.get("failed_stage", "stage5"))
        env["HITL_STAGE_THRESHOLD_JSON"] = json.dumps(retry_context.get("stage_threshold", {}), default=str)
        if retry_context.get("prior_adapter_result_dir"):
            env["HITL_PRIOR_ADAPTER_RESULT_DIR"] = str(retry_context["prior_adapter_result_dir"])
    started = datetime.now(timezone.utc).isoformat()
    print("  Pipeline stages:", flush=True)
    for stage_number, stage_name in _stage_plan(adapter):
        print(f"    [pending] Stage {stage_number} — {stage_name}", flush=True)
    print(f"  Live output from {adapter['target']} ({adapter['script']}):", flush=True)
    process = subprocess.Popen(
        command,
        cwd=adapter["project"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    output_lines = []
    assert process.stdout is not None
    for line in process.stdout:
        output_lines.append(line)
        event = _stage_event(line)
        if event:
            print(f"    [stage-progress] {event}", flush=True)
        else:
            print(f"    {line.rstrip()}", flush=True)
    process.stdout.close()
    returncode = process.wait()
    output = "".join(output_lines)
    (run_dir / "adapter_output.log").write_text(output, encoding="utf-8")
    validation = _validation_summary(adapter, output)
    validation["schema_matching_quality"] = _schema_matching_quality(validation, schema_methods, policy)
    validation["two_gate_passed"] = validation.get("status") == "PASSED" and validation["schema_matching_quality"].get("passed") is True
    failure_excerpt = _failure_excerpt(output)
    case_measurement = validation["root_case_measurement"]
    case_measurement.update({
        "root_case_count": 1,
        "selected_method_count": len(schema_methods),
        "selected_methods": list(schema_methods),
        "migration_integrity_gate": validation.get("status") == "PASSED",
        "schema_matching_quality_gate": validation.get("schema_matching_quality", {}).get("passed") is True,
        "two_gate_passed": validation.get("two_gate_passed") is True,
    })
    print(
        f"  Root experiment case measure: {validation['status']} "
        f"(1 root case; {len(schema_methods)} method evaluation(s) inside the case)"
        + (" (adapter result files found)" if validation["available"] else " (result files unavailable)"),
        flush=True,
    )
    assurance = _assess_attempt(returncode, output, policy, validation, schema_methods)
    method_score_values = [item.get("score", 0.0) for item in assurance.get("method_scores", {}).values()]
    method_score_text = ", ".join(f"{method}={details.get('score', 0.0):.3f}" for method, details in assurance.get("method_scores", {}).items()) or "none"
    print(
        f"  Attempt {attempt} complete: {'PASSED' if assurance['passed'] else 'FAILED'} "
        f"(method scores [{method_score_text}], minimum {min(method_score_values, default=0.0):.3f}/{assurance['threshold']:.2f}; "
        f"migration-integrity {validation['status']}; schema-quality "
        f"{'PASSED' if validation['schema_matching_quality'].get('passed') else 'FAILED'}; "
        f"failed stage {assurance.get('failed_stage') or 'none'}; stage-gate "
        f"{'PASSED' if assurance.get('stage_gate', {}).get('passed') else 'FAILED'}; exit code {returncode})",
        flush=True,
    )
    result = {
        "experiment_id": experiment_id,
        "condition": condition,
        "run_configuration": adapter["target"],
        "source_family": adapter["family"],
        "dataset": dataset,
        "repetition": repetition,
        "attempt": attempt,
        "started_at": started,
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "command": command,
        "returncode": returncode,
        "assurance": assurance,
        "validation": validation,
        "failure_excerpt": failure_excerpt,
        "decision_used": decision,
        "evidence_path": str(run_dir / "evidence_pack.json"),
        "retry_context_path": str(retry_context_path) if retry_context_path else None,
        "evidence_lineage": {
            "prior_evidence_path": retry_context.get("prior_evidence_path") if retry_context else None,
            "current_attempt_evidence_path": str(run_dir / "evidence_pack.json"),
            "final_measurement_source": "current_attempt_only",
        },
    }
    _write_json(run_dir / "attempt_result.json", result)
    return result


def _build_retry_context(
    decision: dict[str, Any],
    prior_attempt: dict[str, Any],
    prior_evidence: dict[str, Any],
    next_attempt: int,
    next_attempt_dir: Path,
) -> dict[str, Any]:
    """Create an immutable, explicit input contract for a HITL retry."""
    failed_stage = prior_attempt.get("assurance", {}).get("failed_stage") or detect_failed_stage(
        "\n".join(prior_attempt.get("failure_excerpt", [])), prior_attempt.get("validation", {})
    ) or "stage5"
    prior_sources = prior_attempt.get("validation", {}).get("sources", [])
    prior_adapter_result_dir = None
    if prior_sources and isinstance(prior_sources[0], dict):
        source = prior_sources[0].get("source")
        if source:
            prior_adapter_result_dir = str(Path(source).parent)
    return {
        "schema_version": "hitl-retry-context-v1",
        "retry_attempt": next_attempt,
        "decision": decision,
        "approved_proposal": decision.get("approved_proposal") or prior_evidence.get("ai_proposal", {}),
        "failed_stage": failed_stage,
        "stage_threshold": stage_threshold(failed_stage),
        "only_rerun_failed_stage_then_continue": True,
        "prior_adapter_result_dir": prior_adapter_result_dir,
        "prior_attempt": {
            "attempt": prior_attempt.get("attempt"),
            "attempt_result_path": prior_attempt.get("evidence_path", "").replace("evidence_pack.json", "attempt_result.json"),
            "evidence_pack_path": prior_evidence.get("evidence_path"),
            "adapter_output_log_path": prior_evidence.get("adapter_output_log"),
            "assurance": prior_attempt.get("assurance", {}),
            "validation": prior_attempt.get("validation", {}),
        },
        "prior_evidence_path": prior_evidence.get("evidence_path"),
        "current_attempt_dir": str(next_attempt_dir),
        "evidence_policy": {
            "use_approved_proposal": True,
            "recompute_from_current_source": True,
            "final_validation_must_use_current_attempt": True,
            "never_reuse_prior_attempt_as_final_evidence": True,
        },
    }


def _quality_improvement(attempts: list[dict[str, Any]], schema_methods: list[str]) -> dict[str, Any]:
    """Compare the initial attempt with the final fresh attempt for research reporting."""
    initial = attempts[0] if attempts else {}
    final = attempts[-1] if attempts else {}
    initial_assurance = initial.get("assurance", {})
    final_assurance = final.get("assurance", {})
    initial_validation = initial.get("validation", {})
    final_validation = final.get("validation", {})

    def rows_loaded(validation: dict[str, Any]) -> int | None:
        values = [record.get("rows_loaded") for record in validation.get("sources", []) if isinstance(record, dict)]
        numeric = [int(value) for value in values if isinstance(value, (int, float))]
        return sum(numeric) if numeric else None

    initial_criteria = set(initial_assurance.get("failed_criteria", []))
    final_criteria = set(final_assurance.get("failed_criteria", []))
    metric_comparison: dict[str, Any] = {}
    for method in schema_methods:
        before = initial_validation.get("schema_matching_quality", {}).get("methods", {}).get(method, {})
        after = final_validation.get("schema_matching_quality", {}).get("methods", {}).get(method, {})
        before_metrics = before.get("metrics", {}) if isinstance(before, dict) else {}
        after_metrics = after.get("metrics", {}) if isinstance(after, dict) else {}
        metric_comparison[method] = {
            metric: {
                "before": before_metrics.get(metric),
                "after": after_metrics.get(metric),
                "delta": round(float(after_metrics[metric]) - float(before_metrics[metric]), 6)
                if isinstance(before_metrics.get(metric), (int, float)) and isinstance(after_metrics.get(metric), (int, float))
                else None,
            }
            for metric in ("Accuracy", "Precision", "Recall", "F1-score")
        }
    before_rows = rows_loaded(initial_validation)
    after_rows = rows_loaded(final_validation)
    return {
        "measurement_unit": "root_experiment_case_initial_to_final_attempt",
        "initial_attempt": initial.get("attempt"),
        "final_attempt": final.get("attempt"),
        "retry_performed": len(attempts) > 1,
        "initial_status": initial_assurance.get("validation_status"),
        "final_status": final_assurance.get("validation_status"),
        "initial_two_gate_passed": bool(initial_validation.get("two_gate_passed")),
        "final_two_gate_passed": bool(final_validation.get("two_gate_passed")),
        "initial_assurance_passed": bool(initial_assurance.get("passed")),
        "final_assurance_passed": bool(final_assurance.get("passed")),
        "quality_improved": bool(final_assurance.get("passed")) and not bool(initial_assurance.get("passed")),
        "resolved_failed_criteria": sorted(initial_criteria - final_criteria),
        "remaining_failed_criteria": sorted(final_criteria),
        "rows_loaded": {
            "before": before_rows,
            "after": after_rows,
            "delta": after_rows - before_rows if before_rows is not None and after_rows is not None else None,
        },
        "schema_matching_metrics": metric_comparison,
        "baseline_evidence_path": initial.get("evidence_path"),
        "final_evidence_path": final.get("evidence_path"),
        "final_evidence_rule": "current_attempt_only",
    }


def _run_case(adapter: dict[str, Any], dataset: str, schema_methods: list[str], condition: str, experiment_id: str, repetition: int, results_root: Path, policy: dict[str, Any]) -> dict[str, Any]:
    case_dir = results_root / "runs" / condition / dataset / adapter["target"].lower() / f"repetition_{repetition:02d}"
    attempts = []
    decision = None
    previous_evidence = None
    escalated = False
    max_attempts = 1 if condition == "ai-only" else int(policy["max_attempts_hitl"])
    for attempt in range(1, max_attempts + 1):
        attempt_dir = case_dir / f"attempt_{attempt:02d}"
        retry_context = None
        if decision and attempts and previous_evidence:
            retry_context = _build_retry_context(
                decision,
                attempts[-1],
                previous_evidence,
                attempt,
                attempt_dir,
            )
        result = _run_attempt(
            adapter,
            dataset,
            schema_methods,
            condition,
            experiment_id,
            repetition,
            attempt,
            attempt_dir,
            decision,
            policy,
            retry_context,
        )
        failed_stage = result["assurance"].get("failed_stage")
        hitl_stage_eligible = is_hitl_recovery_stage(failed_stage)
        ai_proposal = None
        openai_analysis_status = {"status": "not_invoked", "reason": "attempt_passed_or_condition_not_ai_hitl"}
        if condition == "ai-hitl" and not result["assurance"]["passed"] and hitl_stage_eligible:
            ai_proposal = _build_ai_proposal(
                result["assurance"],
                result.get("validation", {}),
                result.get("failure_excerpt", []),
                schema_methods,
                previous_evidence,
            )
            ai_proposal["analysis_attempt"] = attempt
            ai_proposal["analysis_evidence_path"] = str(attempt_dir / "evidence_pack.json")
            ai_proposal["analysis_evidence_fingerprint"] = hashlib.sha256(
                json.dumps(result.get("validation", {}), sort_keys=True, default=str).encode("utf-8")
            ).hexdigest()
            openai_analysis_status = ai_proposal.get("openai_analysis_status", last_analysis_status())
        elif condition == "ai-hitl" and not result["assurance"]["passed"]:
            openai_analysis_status = {
                "status": "not_invoked",
                "reason": "stage5_validation_only" if failed_stage == "stage5" else "no_recoverable_failed_stage",
            }
        evidence = {
            "schema_version": "evidence-pack-v1",
            "experiment_id": experiment_id,
            "condition": condition,
            "run_configuration": adapter["target"],
            "dataset": dataset,
            "repetition": repetition,
            "attempt": attempt,
            "assurance": result["assurance"],
            "validation": result.get("validation", {}),
            "adapter_output_log": str(case_dir / f"attempt_{attempt:02d}" / "adapter_output.log"),
            "evidence_path": str(case_dir / f"attempt_{attempt:02d}" / "evidence_pack.json"),
            "retry_context_path": str(attempt_dir / "retry_context.json" if (retry_context_path := (attempt_dir / "retry_context.json" if retry_context else None)) else None),
            "evidence_lineage": result.get("evidence_lineage", {}),
            "hitl_recovery_eligible": hitl_stage_eligible,
            "hitl_skipped_reason": "stage5_validation_only" if condition == "ai-hitl" and not hitl_stage_eligible else None,
            "openai_analysis_status": openai_analysis_status,
            "prior_attempts": [{"attempt": item["attempt"], "score": item["assurance"]["score"], "passed": item["assurance"]["passed"]} for item in attempts],
            "ai_proposal": ai_proposal,
        }
        _write_json(case_dir / f"attempt_{attempt:02d}" / "evidence_pack.json", evidence)
        result["evidence_path"] = evidence["evidence_path"]
        attempts.append(result)
        previous_evidence = evidence
        if condition == "ai-hitl" and not result["assurance"]["passed"] and not hitl_stage_eligible:
            print(
                f"  Stage {failed_stage or '5'} is validation-only; HITL is not triggered. "
                "The case remains failed and the validation evidence is preserved.",
                flush=True,
            )
            break
        if result["assurance"]["passed"] or condition == "ai-only" or attempt == max_attempts:
            break
        decision = _review_in_local_ui(evidence)
        decision["reviewed_evidence_path"] = evidence["evidence_path"]
        decision["approved_proposal"] = None
        if decision["action"] == "retry" and isinstance(evidence.get("ai_proposal"), dict):
            approved_proposal = dict(evidence["ai_proposal"])
            if approved_proposal.get("failed_stage") == "stage2":
                selected_repairs = decision.get("selected_mapping_repairs")
                selected_proposal = dict(approved_proposal)
                selected_proposal["repair_actions"] = selected_repairs if isinstance(selected_repairs, list) else []
                selected_proposal["human_selected_mapping_repairs"] = list(selected_proposal["repair_actions"])
                if _proposal_matches_current_evidence(selected_proposal, evidence.get("validation", {}), "stage2"):
                    approved_proposal = selected_proposal
            elif approved_proposal.get("failed_stage") == "stage4":
                selected_repairs = decision.get("selected_stage4_repairs")
                selected_proposal = dict(approved_proposal)
                selected_proposal["repair_actions"] = selected_repairs if isinstance(selected_repairs, list) else []
                selected_proposal["human_selected_stage4_repairs"] = list(selected_proposal["repair_actions"])
                selected_proposal["repair_source"] = "human_individual_action_decisions"
                if _proposal_matches_current_evidence(selected_proposal, evidence.get("validation", {}), "stage4"):
                    approved_proposal = selected_proposal
            decision["approved_proposal"] = approved_proposal
        if decision["action"] == "retry" and not (
            isinstance(decision.get("approved_proposal"), dict)
            and decision["approved_proposal"].get("action") == "apply_evidence_based_corrections_and_retry"
            and decision["approved_proposal"].get("repair_actions")
            and decision["approved_proposal"].get("analysis_attempt") == attempt
            and decision["approved_proposal"].get("analysis_evidence_path") == evidence["evidence_path"]
        ):
            decision["action"] = "stop"
            decision["approved_proposal"] = None
            decision["rationale"] = (decision.get("rationale", "") + " Retry rejected because the approved proposal was missing a current-attempt executable repair or was stale.").strip()
        decision["decision_file"] = str(case_dir / f"attempt_{attempt:02d}" / "human_decision.json")
        _write_json(case_dir / f"attempt_{attempt:02d}" / "human_decision.json", decision)
        if decision["action"] == "stop":
            escalated = True
            break
    final = attempts[-1]
    if final["assurance"]["passed"]:
        final_status = "PASSED"
    elif escalated:
        final_status = "ESCALATED"
    elif condition == "ai-hitl" and len(attempts) >= max_attempts:
        final_status = "RETRY_EXHAUSTED"
    else:
        final_status = "FAILED"
    quality_improvement = _quality_improvement(attempts, schema_methods)
    method_measurements = _method_measurements(
        final.get("validation", {}),
        schema_methods,
        dataset,
        adapter["target"],
        repetition,
        experiment_id,
        final_status,
        len(attempts),
        final.get("assurance", {}),
    )
    root_case_measurement = dict(final.get("validation", {}).get("root_case_measurement", {}))
    root_case_measurement.update({
        "dataset": dataset,
        "warehouse": adapter["target"],
        "repetition": repetition,
        "outcome_status": final_status,
        "attempt_count": len(attempts),
    })
    return {
        "experiment_id": experiment_id,
        "condition": condition,
        "run_configuration": adapter["target"],
        "source_family": adapter["family"],
        "dataset": dataset,
        "repetition": repetition,
        "attempt_count": len(attempts),
        "initial_assurance": attempts[0]["assurance"],
        "final_assurance": final["assurance"],
        "final_status": final_status,
        "method_measurements": method_measurements,
        "root_case_measurement": root_case_measurement,
        "quality_improvement": quality_improvement,
        "evidence_directory": str(case_dir),
        "attempts": attempts,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--non-interactive", action="store_true", help="Reserved for scripted runs; requires explicit dataset, condition, and repetitions.")
    parser.add_argument("--dataset", choices=[item["name"] for item in DATASETS])
    parser.add_argument("--warehouse", choices=["bigquery", "snowflake", "both"], default="both", help="Target warehouse to run (default: both).")
    parser.add_argument("--models", nargs="+", choices=SCHEMA_METHOD_NAMES, help="Schema-matching methods to run (default: all three allowed methods).")
    parser.add_argument("--condition", choices=["ai-only", "ai-hitl"])
    parser.add_argument("--repetitions", type=int)
    parser.add_argument("--plan-only", action="store_true", help="Create the manifest and structure without running adapters.")
    args = parser.parse_args()
    if args.non_interactive:
        if not (args.dataset and args.condition and args.repetitions and args.repetitions >= 1):
            parser.error("--non-interactive requires --dataset, --condition, and --repetitions >= 1")
        dataset = next(item for item in DATASETS if item["name"] == args.dataset)
        warehouse, schema_methods, condition, repetitions = args.warehouse, args.models or SCHEMA_METHOD_NAMES, args.condition, args.repetitions
    else:
        if any(value is not None for value in (args.dataset, args.models, args.condition, args.repetitions)) or args.warehouse != "both":
            parser.error("Use either the interactive interface or --non-interactive with all selectors.")
        dataset, warehouse, schema_methods, condition, repetitions = select_run()

    policy = _load_json(POLICY_PATH, {"threshold": 0.85, "max_attempts_hitl": 5})
    experiment_id = _new_id()
    results_root = ROOT / "results" / "experiment" / experiment_id
    results_root.mkdir(parents=True, exist_ok=True)
    adapters = _select_adapters(dataset["family"], warehouse)
    manifest = {
        "schema_version": "single-experiment-v3",
        "experiment_id": experiment_id,
        "dataset": dataset,
        "detected_source_family": dataset["family"],
        "selected_warehouse": warehouse,
        "schema_matching_methods": schema_methods,
        "condition": condition,
        "repetitions": repetitions,
        "automatically_selected_configurations": [{"target": adapter["target"], "project": str(adapter["project"])} for adapter in adapters],
        "policy": policy,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    _write_json(results_root / "experiment_manifest.json", manifest)
    if args.plan_only:
        _write_json(results_root / "experiment_summary.json", {**manifest, "status": "PLANNED", "result_root": str(results_root)})
        print(f"\nPlan created. Results: {results_root}")
        return 0
    all_cases = []
    print(f"\nExperiment ID: {experiment_id}")
    print(f"Detected: {dataset['family']} | Warehouse(s): {', '.join(adapter['target'] for adapter in adapters)} | Methods: {', '.join(schema_methods)}")
    total_cases = repetitions * len(adapters)
    completed_cases = 0
    for repetition in range(1, repetitions + 1):
        for adapter in adapters:
            print(f"\nRunning repetition {repetition}/{repetitions}: {adapter['family']} → {adapter['target']} ({dataset['name']})", flush=True)
            case = _run_case(adapter, dataset["name"], schema_methods, condition, experiment_id, repetition, results_root, policy)
            all_cases.append(case)
            completed_cases += 1
            for measurement in case["method_measurements"]:
                print(
                    f"  Final measurement [{measurement['method']}]: {measurement['status']} "
                    f"(validation {measurement['validation_status']})",
                    flush=True,
                )
            print(
                f"Progress: {completed_cases}/{total_cases} target case(s) complete — "
                f"{adapter['target']}: root case {case['final_status']} "
                f"({len(case['method_measurements'])} final method measurement(s))",
                flush=True,
            )
            improvement = case.get("quality_improvement", {})
            if improvement.get("retry_performed"):
                print(
                    f"  HITL quality comparison: {improvement.get('initial_status')} → {improvement.get('final_status')} "
                    f"| improved={improvement.get('quality_improved')} "
                    f"| resolved={', '.join(improvement.get('resolved_failed_criteria', [])) or 'none'}",
                    flush=True,
                )
    measurements = [measurement for case in all_cases for measurement in case["method_measurements"]]
    root_case_counts = {
        "passed": sum(case["final_status"] == "PASSED" for case in all_cases),
        "failed": sum(case["final_status"] == "FAILED" for case in all_cases),
        "escalated": sum(case["final_status"] == "ESCALATED" for case in all_cases),
        "retry_exhausted": sum(case["final_status"] == "RETRY_EXHAUSTED" for case in all_cases),
    }
    measurement_counts = {
        "passed": sum(measurement["status"] == "PASSED" for measurement in measurements),
        "failed": sum(measurement["status"] == "FAILED" for measurement in measurements),
        "escalated": sum(measurement["status"] == "ESCALATED" for measurement in measurements),
        "retry_exhausted": sum(measurement["status"] == "RETRY_EXHAUSTED" for measurement in measurements),
    }
    improved_cases = [case for case in all_cases if case.get("quality_improvement", {}).get("quality_improved")]
    summary = {
        "schema_version": "single-experiment-v3",
        "experiment_id": experiment_id,
        "dataset": dataset,
        "detected_source_family": dataset["family"],
        "selected_warehouse": warehouse,
        "schema_matching_methods": schema_methods,
        "condition": condition,
        "repetitions": repetitions,
        "root_case_count": len(all_cases),
        "measurement_count": len(measurements),
        "measurement_unit": "dataset_warehouse_repetition_method",
        "root_case_measurements": [case["root_case_measurement"] for case in all_cases],
        "quality_improvement": {
            "measurement_unit": "root_experiment_case_initial_to_final_attempt",
            "cases_with_retry": sum(case.get("quality_improvement", {}).get("retry_performed", False) for case in all_cases),
            "cases_improved": len(improved_cases),
            "method_measurements_in_improved_cases": sum(len(case["method_measurements"]) for case in improved_cases),
            "comparison_rule": "compare initial attempt with final fresh attempt; prior evidence is reference-only",
        },
        "cases": all_cases,
        "measurements": measurements,
        "root_case_counts": root_case_counts,
        "passed_measurements": measurement_counts["passed"],
        "failed_measurements": measurement_counts["failed"],
        "escalated_measurements": measurement_counts["escalated"],
        "retry_exhausted_measurements": measurement_counts["retry_exhausted"],
        "non_passed_measurements": len(measurements) - measurement_counts["passed"],
        "result_root": str(results_root),
    }
    _write_json(results_root / "experiment_summary.json", summary)
    print(
        f"\nExperiment complete. Final method measurements: PASSED={summary['passed_measurements']} "
        f"FAILED={summary['failed_measurements']} ESCALATED={summary['escalated_measurements']} "
        f"RETRY_EXHAUSTED={summary['retry_exhausted_measurements']} "
        f"(total={summary['measurement_count']}; root cases={summary['root_case_count']})"
    )
    print(f"Results: {results_root}")
    return 0 if summary["non_passed_measurements"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
