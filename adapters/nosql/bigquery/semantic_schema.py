"""Independent target-schema and evaluation-only semantic-ground-truth support.

This module deliberately separates Stage 2 candidate loading from post-prediction
evaluation.  Matchers receive only source fields and target-schema field names;
they never receive semantic-ground-truth mappings.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pandas as pd


class SemanticSchemaError(ValueError):
    """Raised when a semantic experiment violates input provenance safeguards."""


def _read_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise SemanticSchemaError(f"Could not load semantic experiment input {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise SemanticSchemaError(f"Semantic experiment input {path} must contain a JSON object.")
    return value


def _hash_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _slug(platform: str) -> str:
    normalised = platform.casefold().replace(" ", "")
    if normalised == "bigquery":
        return "bq"
    if normalised == "snowflake":
        return "snowflake"
    raise SemanticSchemaError(f"Unsupported target platform for semantic schema matching: {platform!r}.")


def _field_names(schema: dict[str, Any]) -> list[str]:
    fields = schema.get("fields")
    if not isinstance(fields, list) or not fields:
        raise SemanticSchemaError("An independent target schema must contain a non-empty fields list.")
    names: list[str] = []
    for field in fields:
        if not isinstance(field, dict) or not isinstance(field.get("name"), str) or not field["name"].strip():
            raise SemanticSchemaError("Every target-schema field must define a non-empty name.")
        if not isinstance(field.get("type"), str) or not field["type"].strip():
            raise SemanticSchemaError(f"Target-schema field {field.get('name')!r} has no target type.")
        names.append(field["name"].strip())
    if len(names) != len(set(names)):
        raise SemanticSchemaError("Independent target-schema field names must be unique.")
    return names


def load_target_schema(repository_root: str | Path, dataset: str, target_platform: str) -> dict[str, Any]:
    """Load a static, independently authored target schema as an experiment input."""
    root = Path(repository_root)
    platform_slug = _slug(target_platform)
    path = root / "target_schemas" / f"{dataset}_{platform_slug}.json"
    schema = _read_json(path)
    if schema.get("dataset") != dataset:
        raise SemanticSchemaError(f"Target schema {path} is not for dataset {dataset!r}.")
    if str(schema.get("target_platform", "")).casefold() != target_platform.casefold():
        raise SemanticSchemaError(f"Target schema {path} targets {schema.get('target_platform')!r}, not {target_platform!r}.")
    if schema.get("schema_source") != "independent":
        raise SemanticSchemaError("Semantic matching requires schema_source='independent'.")
    if not schema.get("schema_version") or not schema.get("schema_id"):
        raise SemanticSchemaError("An independent target schema must declare schema_id and schema_version.")
    forbidden_keys = {"mappings", "ground_truth", "source_fields", "source_to_target"}
    if forbidden_keys.intersection(schema):
        raise SemanticSchemaError("Target-schema artefacts must not embed source correspondences or ground truth.")
    names = _field_names(schema)
    schema = dict(schema)
    schema["field_names"] = names
    schema["artifact_path"] = str(path.relative_to(root))
    schema["content_hash"] = _hash_file(path)
    return schema


def assert_independent_candidate_pool(source_fields: list[str], target_schema: dict[str, Any]) -> list[str]:
    """Return target candidates while failing closed on source-derived candidate pools."""
    if target_schema.get("schema_source") != "independent":
        raise SemanticSchemaError("Semantic target candidates must originate from an independent target schema.")
    candidates = list(target_schema.get("field_names") or _field_names(target_schema))
    source_set = {str(field).strip().upper() for field in source_fields}
    candidate_set = {str(field).strip().upper() for field in candidates}
    if not candidate_set:
        raise SemanticSchemaError("The independently defined target candidate pool is empty.")
    if source_set == candidate_set or candidate_set.issubset(source_set):
        raise SemanticSchemaError(
            "Refusing semantic experiment: the target candidate pool matches or is derived from source field names."
        )
    # A near-complete overlap is also inconsistent with the independently named
    # target artefacts supplied by this experiment.
    overlap_ratio = len(source_set.intersection(candidate_set)) / max(len(candidate_set), 1)
    if overlap_ratio >= 0.80:
        raise SemanticSchemaError(
            "Refusing semantic experiment: target candidates have excessive source-name overlap."
        )
    return candidates


def load_semantic_ground_truth(repository_root: str | Path, dataset: str, target_platform: str) -> dict[str, Any]:
    """Load semantic labels for evaluation only, after a matcher has predicted."""
    root = Path(repository_root)
    platform_slug = _slug(target_platform)
    path = root / "semantic_ground_truth" / f"{dataset}_{platform_slug}_v1.json"
    truth = _read_json(path)
    if truth.get("dataset") != dataset:
        raise SemanticSchemaError(f"Semantic ground truth {path} is not for dataset {dataset!r}.")
    if str(truth.get("target_platform", "")).casefold() != target_platform.casefold():
        raise SemanticSchemaError(f"Semantic ground truth {path} is for the wrong target platform.")
    if truth.get("mapping_type") != "semantic" or truth.get("matcher_visibility") != "evaluation_only":
        raise SemanticSchemaError("Semantic ground truth must be explicitly marked semantic and evaluation_only.")
    if not truth.get("ground_truth_id") or not truth.get("target_schema_version"):
        raise SemanticSchemaError("Semantic ground truth must identify itself and its target-schema version.")
    mappings = truth.get("mappings")
    if not isinstance(mappings, dict) or not mappings:
        raise SemanticSchemaError("Semantic ground truth must contain non-empty mappings for evaluation.")
    truth = dict(truth)
    truth["artifact_path"] = str(path.relative_to(root))
    truth["content_hash"] = _hash_file(path)
    return truth


def semantic_input_references(target_schema: dict[str, Any], ground_truth: dict[str, Any]) -> dict[str, Any]:
    """Produce provenance metadata without copying ground-truth mappings into run inputs."""
    return {
        "experiment_variant": "independent_semantic",
        "target_schema": {
            "artefact_path": target_schema["artifact_path"],
            "content_hash": target_schema["content_hash"],
            "schema_id": target_schema["schema_id"],
            "schema_version": target_schema["schema_version"],
            "schema_source": target_schema["schema_source"],
            "target_platform": target_schema["target_platform"],
            "candidate_field_count": len(target_schema["field_names"]),
            "candidate_order_hash": hashlib.sha256("|".join(target_schema["field_names"]).encode("utf-8")).hexdigest(),
            "definition": {key: value for key, value in target_schema.items() if key not in {"artifact_path", "content_hash", "field_names"}},
        },
        "semantic_ground_truth": {
            "artefact_path": ground_truth["artifact_path"],
            "content_hash": ground_truth["content_hash"],
            "ground_truth_id": ground_truth["ground_truth_id"],
            "target_schema_version": ground_truth["target_schema_version"],
            "mapping_type": ground_truth["mapping_type"],
            "matcher_visibility": ground_truth["matcher_visibility"],
        },
    }


def evaluate_semantic_predictions(
    source_fields: list[str], mapping: dict[str, dict[str, Any]], target_schema: dict[str, Any], ground_truth: dict[str, Any], evaluate_fn,
) -> dict[str, Any]:
    """Compare already-created predictions with independent semantic labels."""
    if ground_truth.get("target_schema_version") != target_schema.get("schema_version"):
        raise SemanticSchemaError("Semantic ground truth and target-schema versions do not match.")
    target_names = set(target_schema["field_names"])
    labels = ground_truth["mappings"]
    missing_labels = sorted(set(source_fields) - set(labels))
    extra_labels = sorted(set(labels) - set(source_fields))
    unknown_label_targets = sorted(set(labels.values()) - target_names)
    if missing_labels or extra_labels or unknown_label_targets:
        raise SemanticSchemaError(
            "Semantic ground truth is incompatible with the discovered source schema or independent target schema: "
            f"missing_labels={missing_labels}, extra_labels={extra_labels}, unknown_label_targets={unknown_label_targets}."
        )
    missing_predictions = sorted(set(source_fields) - set(mapping))
    if missing_predictions:
        raise SemanticSchemaError(f"Matcher did not return predictions for source fields: {missing_predictions}.")
    y_true = [labels[field] for field in source_fields]
    y_pred = [mapping[field]["target_col"] for field in source_fields]
    metrics = evaluate_fn(y_true, y_pred)
    return {
        **metrics,
        "evaluation_input": "independent_semantic_ground_truth",
        "ground_truth_id": ground_truth["ground_truth_id"],
        "ground_truth_version": ground_truth["target_schema_version"],
        "ground_truth_interpretation": "Independent semantic ground truth evaluated only after predictions were generated.",
        "labels_evaluated": len(y_true),
    }


def coerce_to_target_type(value: Any, target_type: str) -> Any:
    """Apply the target schema type at transformation time; preserve unparseable values for auditability."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    kind = target_type.upper().split("(", 1)[0]
    try:
        if kind in {"INT64", "INTEGER", "NUMBER"}:
            return int(float(value))
        if kind in {"FLOAT64", "FLOAT", "DOUBLE"}:
            return float(value)
        if kind in {"BOOLEAN", "BOOL"}:
            if isinstance(value, bool):
                return value
            text = str(value).strip().casefold()
            if text in {"true", "1", "yes", "y"}:
                return True
            if text in {"false", "0", "no", "n"}:
                return False
            raise ValueError(f"not a boolean: {value!r}")
        if kind == "DATE":
            return pd.to_datetime(value, errors="raise").date()
        if kind.startswith("TIMESTAMP") or kind in {"DATETIME"}:
            # MongoDB date values may arrive after flattening as epoch seconds,
            # milliseconds, microseconds, or nanoseconds encoded as integers or
            # digit-only strings. Pandas otherwise treats digit strings as date
            # text, and BigQuery/Arrow cannot serialise values such as
            # ``1408343149739`` as a timestamp.
            epoch_value = None
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                if not pd.isna(value):
                    epoch_value = int(value)
            elif isinstance(value, str):
                candidate = value.strip()
                if candidate.lstrip("+-").isdigit():
                    epoch_value = int(candidate)
            if epoch_value is not None and len(str(abs(epoch_value))) >= 10:
                digits = len(str(abs(epoch_value)))
                unit = "ns" if digits >= 19 else ("us" if digits >= 16 else ("ms" if digits >= 13 else "s"))
                return pd.to_datetime(epoch_value, unit=unit, utc=True, errors="raise")
            return pd.to_datetime(value, utc=True, errors="raise")
        return str(value)
    except (TypeError, ValueError, OverflowError):
        return str(value)


def compatible_target_type(expected: str, observed: str | None) -> bool:
    """Compare target types across BigQuery/Snowflake spelling differences."""
    if not observed:
        return False
    aliases = {
        "INT64": {"INT64", "INTEGER", "NUMBER", "NUMBER(38,0)"},
        "INTEGER": {"INT64", "INTEGER", "NUMBER", "NUMBER(38,0)"},
        "NUMBER": {"INT64", "INTEGER", "NUMBER", "NUMBER(38,0)"},
        "FLOAT64": {"FLOAT64", "FLOAT", "DOUBLE", "DOUBLE PRECISION"},
        "FLOAT": {"FLOAT64", "FLOAT", "DOUBLE", "DOUBLE PRECISION"},
        "BOOLEAN": {"BOOLEAN", "BOOL"},
        "STRING": {"STRING", "VARCHAR", "TEXT"},
        "VARCHAR": {"STRING", "VARCHAR", "TEXT"},
        "DATE": {"DATE"},
        "TIMESTAMP": {"TIMESTAMP", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP_TZ", "DATETIME"},
        "TIMESTAMP_NTZ": {"TIMESTAMP", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP_TZ", "DATETIME"},
    }
    expected_key = expected.upper()
    observed_key = observed.upper()
    return observed_key in aliases.get(expected_key, {expected_key})


__all__ = [
    "SemanticSchemaError", "assert_independent_candidate_pool", "coerce_to_target_type", "compatible_target_type",
    "evaluate_semantic_predictions", "load_semantic_ground_truth", "load_target_schema", "semantic_input_references",
]


def run_independent_semantic_matching(
    *,
    repository_root: str | Path,
    dataset: str,
    target_platform: str,
    profile: dict[str, Any],
    model_info: dict[str, Any],
    matcher,
    normalize_fn,
    detect_pii_fn,
    infer_sql_type_fn,
    evaluate_fn,
    allow_incomplete_predictions: bool = False,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """Run Stage 2 with independent candidates, then evaluate as a separate step.

    ``matcher`` receives no ground-truth argument.  The semantic-ground-truth
    file is loaded only after that function returns its predictions.
    """
    source_fields = list(profile.get("fields", []))
    if not source_fields:
        raise SemanticSchemaError("Stage 2 requires discovered source fields.")
    target_schema = load_target_schema(repository_root, dataset, target_platform)
    candidates = assert_independent_candidate_pool(source_fields, target_schema)
    normalised_source = [normalize_fn(field) for field in source_fields]
    normalised_target = [normalize_fn(field) for field in candidates]

    # Deliberately do not load or pass semantic ground truth before this call.
    mapping, runtime, memory_usage = matcher(
        source_fields, candidates, normalised_source, normalised_target, model_info,
        profile.get("field_samples", {}), detect_pii_fn, infer_sql_type_fn,
    )
    target_fields = {field["name"]: field for field in target_schema["fields"]}
    for source_field, prediction in mapping.items():
        target_name = prediction.get("target_col")
        if target_name not in target_fields:
            raise SemanticSchemaError(
                f"Matcher predicted {target_name!r} for {source_field!r}, which is not in the independent target schema."
            )
        prediction["target_type"] = target_fields[target_name]["type"]
        prediction["target_schema_field"] = target_name
        prediction["candidate_schema_source"] = "independent"

    # On an approved retry, retain incomplete matcher output so approved repairs
    # can fill missing fields before the Stage 2 threshold is evaluated.
    ground_truth = load_semantic_ground_truth(repository_root, dataset, target_platform)
    missing_predictions = sorted(set(source_fields) - set(mapping))
    if missing_predictions and not allow_incomplete_predictions:
        raise SemanticSchemaError(f"Matcher did not return predictions for source fields: {missing_predictions}.")
    metrics = {} if missing_predictions else evaluate_semantic_predictions(source_fields, mapping, target_schema, ground_truth, evaluate_fn)
    result = {
        "mapping": mapping,
        "total_fields": len(mapping),
        "pii_fields": [field for field, value in mapping.items() if value.get("pii")],
        "avg_confidence": round(
            sum(float(value.get("confidence", 0.0)) for value in mapping.values()) / max(len(mapping), 1), 4
        ),
        "Runtime_s": runtime,
        "Memory_MB": memory_usage,
        "candidate_schema_source": "independent",
        "target_schema_id": target_schema["schema_id"],
        "target_schema_version": target_schema["schema_version"],
        "target_candidate_count": len(candidates),
        "matcher_input_contract": "source_fields_plus_independent_target_candidates_only",
        "missing_predictions": missing_predictions,
        **metrics,
    }
    return result, target_schema, ground_truth


def apply_approved_stage2_repairs(
    schema_map: dict[str, Any],
    target_schema: dict[str, Any],
    source_fields: list[str],
    ground_truth: dict[str, Any],
    evaluate_fn,
    repair_actions: list[dict[str, Any]],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Apply approved Stage 2 mapping repairs before threshold evaluation."""
    mapping = schema_map.get("mapping", {}) if isinstance(schema_map, dict) else {}
    if not isinstance(mapping, dict):
        raise SemanticSchemaError("Stage 2 repair requires a mapping dictionary.")
    repaired, applied = apply_approved_mapping_repairs(
        {"mapping": mapping}, target_schema, source_fields, repair_actions
    )
    if not applied:
        raise SemanticSchemaError(
            "Approved Stage 2 retry contains no concrete source-to-target mapping repair."
        )
    refreshed = dict(schema_map)
    refreshed["mapping"] = repaired["mapping"]
    refreshed.update(evaluate_semantic_predictions(
        source_fields, refreshed["mapping"], target_schema, ground_truth, evaluate_fn
    ))
    refreshed["approved_stage2_repairs_applied"] = applied
    refreshed["stage2_repair_evaluation"] = "recomputed_after_approved_mapping_repairs"
    return refreshed, applied


__all__.append("run_independent_semantic_matching")
__all__.append("apply_approved_stage2_repairs")


def transform_flattened_documents(
    flattened_documents: list[dict[str, Any]], schema_map: dict[str, Any], target_schema: dict[str, Any],
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Materialise flattened source records under independently defined target names."""
    mapping = schema_map.get("mapping", schema_map) if isinstance(schema_map, dict) else {}
    if not isinstance(mapping, dict):
        raise SemanticSchemaError("Stage 3 requires a field-to-prediction mapping dictionary.")
    target_fields = {field["name"]: field for field in target_schema.get("fields", [])}
    if not target_fields:
        raise SemanticSchemaError("Stage 3 requires an independent target schema with fields.")
    predicted_targets = [entry.get("target_col") for entry in mapping.values() if isinstance(entry, dict)]
    invalid_targets = sorted({target for target in predicted_targets if target not in target_fields})
    if invalid_targets:
        raise SemanticSchemaError(f"Stage 3 mapping contains targets absent from the independent schema: {invalid_targets}.")
    collisions = sorted({target for target in predicted_targets if target is not None and predicted_targets.count(target) > 1})
    rows: list[dict[str, Any]] = []
    for flattened in flattened_documents:
        row = {target_name: None for target_name in target_fields}
        for source_name, prediction in mapping.items():
            if not isinstance(prediction, dict):
                continue
            target_name = prediction["target_col"]
            row[target_name] = coerce_to_target_type(flattened.get(source_name), target_fields[target_name]["type"])
        rows.append(row)
    return pd.DataFrame(rows, columns=list(target_fields)), {
        "mapped_target_fields": sorted(set(predicted_targets)),
        "unmapped_target_fields": sorted(set(target_fields) - set(predicted_targets)),
        "colliding_target_fields": collisions,
    }


def apply_approved_mapping_repairs(
    schema_map: dict[str, Any],
    target_schema: dict[str, Any],
    source_fields: list[str],
    repair_actions: list[dict[str, Any]],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Apply approved source-to-target mapping corrections before Stage 3."""
    repaired = dict(schema_map)
    mapping = dict(repaired.get("mapping", {}))
    repaired["mapping"] = mapping
    target_fields = {field["name"]: field for field in target_schema.get("fields", [])}
    target_names = set(target_fields)
    source_names = set(source_fields)
    applied: list[dict[str, Any]] = []
    for item in repair_actions:
        if not isinstance(item, dict) or item.get("action") != "repair_target_field_mapping":
            continue
        target_field = item.get("target_field")
        source_field = item.get("source_field")
        if target_field not in target_names or source_field not in source_names:
            raise SemanticSchemaError(f"Mapping repair requires an existing target and source field: {source_field!r} -> {target_field!r}.")
        requested_type = str(item.get("target_type") or "").strip()
        expected_type = str(target_fields[target_field].get("type") or "").strip()
        if requested_type and requested_type.upper() != expected_type.upper():
            raise SemanticSchemaError(f"Mapping repair type does not match the independent target schema: {target_field!r} requires {expected_type!r}, received {requested_type!r}.")
        for existing_source, prediction in list(mapping.items()):
            if isinstance(prediction, dict) and prediction.get("target_col") == target_field and existing_source != source_field:
                del mapping[existing_source]
        prediction = dict(mapping.get(source_field, {}))
        prediction.update({"target_col": target_field, "target_schema_field": target_field, "target_type": target_fields[target_field]["type"], "repair_applied": True})
        mapping[source_field] = prediction
        applied.append({"action": "repair_target_field_mapping", "status": "APPLIED", "source_field": source_field, "target_field": target_field, "target_type": expected_type, "human_approved_match": item.get("human_approved_match") is True, "execution": "mapping_rewritten_before_stage3"})
    return repaired, applied


def apply_approved_repairs(
    dataframe: pd.DataFrame,
    target_schema: dict[str, Any],
    repair_actions: list[dict[str, Any]],
) -> tuple[pd.DataFrame, list[dict[str, Any]]]:
    """Execute approved machine-readable HITL repairs and return an audit ledger."""
    prepared = dataframe.copy()
    target_fields = list(target_schema.get("fields", []))
    target_names = [field["name"] for field in target_fields]
    applied: list[dict[str, Any]] = []
    supported = {
        "refresh_source_profile", "rerun_schema_matching", "rebuild_transform_and_load",
        "persist_current_validation_evidence", "rerun_target_validation",
        "enforce_target_schema_output", "recoerce_target_types_before_load", "repair_target_field_mapping",
    }
    for item in repair_actions:
        if not isinstance(item, dict) or item.get("action") not in supported:
            raise SemanticSchemaError(f"Approved retry contains an unsupported repair action: {item!r}")
        action = item["action"]
        if action == "repair_target_field_mapping":
            applied.append({"action": action, "status": "DEFERRED_TO_MAPPING_STAGE", "execution": "mapping_rewritten_before_stage3"})
        elif action == "enforce_target_schema_output":
            missing = [name for name in target_names if name not in prepared.columns]
            extra = [name for name in prepared.columns if name not in target_names]
            for name in missing:
                prepared[name] = None
            prepared = prepared.reindex(columns=target_names)
            applied.append({"action": action, "status": "APPLIED", "missing_columns_added": missing, "extra_columns_removed": extra, "human_approved_action": item.get("human_approved_action") is True, "human_decision": item.get("human_decision")})
        elif action == "recoerce_target_types_before_load":
            nullified_invalid_values: dict[str, int] = {}
            for field in target_fields:
                name = field["name"]
                if name in prepared.columns:
                    target_kind = str(field["type"]).upper().split("(", 1)[0]
                    strict_kinds = {"INT64", "INTEGER", "NUMBER", "FLOAT64", "FLOAT", "DOUBLE", "BOOLEAN", "BOOL", "DATE", "TIMESTAMP", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP_TZ", "DATETIME"}
                    invalid_count = 0
                    def coerce_for_load(value):
                        nonlocal invalid_count
                        coerced = coerce_to_target_type(value, field["type"])
                        if target_kind in strict_kinds and isinstance(coerced, str) and not (value is None or (isinstance(value, float) and pd.isna(value))):
                            invalid_count += 1
                            return None
                        return coerced
                    prepared[name] = prepared[name].map(coerce_for_load)
                    if invalid_count:
                        nullified_invalid_values[name] = invalid_count
            applied.append({"action": action, "status": "APPLIED", "target_schema_version": target_schema.get("schema_version"), "nullified_invalid_values": nullified_invalid_values, "human_approved_action": item.get("human_approved_action") is True, "human_decision": item.get("human_decision")})
        else:
            applied.append({"action": action, "status": "APPLIED", "execution": "fresh_pipeline_stage_reexecuted", "human_approved_action": item.get("human_approved_action") is True, "human_decision": item.get("human_decision")})
    return prepared, applied


def validate_target_schema_output(
    dataframe: pd.DataFrame, schema_map: dict[str, Any], target_schema: dict[str, Any], observed_target_types: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Perform database-independent Stage 5 checks against target schema names and types."""
    mapping = schema_map.get("mapping", schema_map) if isinstance(schema_map, dict) else {}
    expected_types = {field["name"]: field["type"] for field in target_schema.get("fields", [])}
    expected_names = set(expected_types)
    actual_names = set(dataframe.columns)
    mapping_sources = set(mapping) if isinstance(mapping, dict) else set()
    mapping_targets = [entry.get("target_col") for entry in mapping.values() if isinstance(entry, dict)] if isinstance(mapping, dict) else []
    observed_target_types = observed_target_types or {}
    type_checks = [
        {"field": name, "expected": expected, "observed": observed_target_types.get(name), "compatible": compatible_target_type(expected, observed_target_types.get(name))}
        for name, expected in expected_types.items()
    ]
    return {
        "expected_target_fields": len(expected_names),
        "actual_output_fields": len(actual_names),
        "missing_target_fields": sorted(expected_names - actual_names),
        "unexpected_source_field_names": sorted(mapping_sources.intersection(actual_names)),
        "invalid_mapping_targets": sorted({target for target in mapping_targets if target not in expected_names}),
        "target_type_checks": type_checks,
        "target_types_compatible": bool(observed_target_types) and all(check["compatible"] for check in type_checks),
    }


__all__.extend(["apply_approved_mapping_repairs", "apply_approved_repairs", "transform_flattened_documents", "validate_target_schema_output"])
