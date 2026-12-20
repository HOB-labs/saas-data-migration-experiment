#!/usr/bin/env python
"""Independent semantic MongoDB-to-Snowflake migration experiment.

This runner is intentionally separate from ``nosql_to_snowflake.py``.  The
existing runner remains the source-derived structural baseline.  Here Stage 2
loads static independent Snowflake candidates, predicts mappings, and only then
loads semantic ground truth for evaluation.
"""
from __future__ import annotations
from data_migration_governance.validation_status import VALIDATION_STATUS_RULE, calculate_validation_status

import argparse
import json
import os
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path

import pandas as pd
import pymongo

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
import nosql_to_snowflake as baseline
from data_migration_governance.integration import prepare_automated_run
from data_migration_governance.selection import choose_datasets
from framework_evidence import failure_record
from semantic_schema import (
    SemanticSchemaError,
    apply_approved_stage2_repairs,
    apply_approved_mapping_repairs,
    apply_approved_repairs,
    coerce_to_target_type,
    compatible_target_type,
    run_independent_semantic_matching,
    semantic_input_references,
    transform_flattened_documents,
    validate_target_schema_output,
)
from shared_models import MODELS, get_model_choice, get_model_results_dir
from hitl_stage_policy import normalize_stage

HERE = Path(__file__).resolve().parent
RESULTS_DIR = Path("results")
SEMANTIC_RESULTS_DIR = RESULTS_DIR / "NoSQL_semantic"
TARGET_PLATFORM = "Snowflake"


def _load_hitl_retry_context() -> dict | None:
    path = os.getenv("HITL_RETRY_CONTEXT_FILE")
    if not path:
        return None
    context_path = Path(path)
    if not context_path.exists():
        raise RuntimeError(f"HITL retry context is missing: {path}")
    context = json.loads(context_path.read_text(encoding="utf-8"))
    if not isinstance(context, dict):
        raise RuntimeError(f"HITL retry context is invalid: {path}")
    context["context_path"] = str(context_path.resolve())
    return context


def _artifact_payload(value: dict) -> dict:
    payload = value.get("payload") if isinstance(value, dict) else None
    return payload if isinstance(payload, dict) else value


def _restore_target_schema_artifact(value: dict) -> dict:
    """Restore the runtime schema shape from a persisted evidence artifact."""
    payload = _artifact_payload(value)
    if not isinstance(payload, dict):
        return {}
    restored = dict(payload)
    definition = payload.get("definition")
    if isinstance(definition, dict):
        for key, item in definition.items():
            restored.setdefault(key, item)
    if "artifact_path" not in restored and restored.get("artefact_path"):
        restored["artifact_path"] = restored["artefact_path"]
    if "field_names" not in restored and isinstance(restored.get("fields"), list):
        restored["field_names"] = [field["name"] for field in restored["fields"] if isinstance(field, dict) and field.get("name")]
    return restored


def _restore_ground_truth_artifact(value: dict) -> dict:
    """Restore internal artifact-path spelling from a persisted reference."""
    payload = _artifact_payload(value)
    if not isinstance(payload, dict):
        return {}
    restored = dict(payload)
    if "artifact_path" not in restored and restored.get("artefact_path"):
        restored["artifact_path"] = restored["artefact_path"]
    return restored


def _prior_dir(context: dict | None) -> Path | None:
    raw = context.get("prior_adapter_result_dir") if isinstance(context, dict) else None
    path = Path(raw) if raw else None
    return path if path and path.exists() else None


def _load_prior_json(context: dict | None, name: str) -> dict:
    directory = _prior_dir(context)
    if not directory:
        return {}
    try:
        value = json.loads((directory / name).read_text(encoding="utf-8"))
        return _artifact_payload(value) if isinstance(value, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def _load_prior_result(context: dict | None) -> dict:
    directory = _prior_dir(context)
    if not directory:
        return {}
    matches = list(directory.glob("*_semantic_migration_results.json"))
    try:
        return json.loads(matches[0].read_text(encoding="utf-8")) if matches else {}
    except (OSError, json.JSONDecodeError):
        return {}


def _stage2_threshold_passes(schema_map: dict) -> bool:
    minimums = {"Accuracy": 0.85, "Precision": 0.85, "Recall": 0.85, "F1-score": 0.85}
    return all(isinstance(schema_map.get(name), (int, float)) and float(schema_map[name]) >= minimum for name, minimum in minimums.items())


def stage2_schema_mapping(profile: dict, model_info: dict, repair_actions: list[dict] | None = None) -> tuple[dict, dict, dict, list[dict]]:
    """Predict against independent candidates; ground truth is loaded afterward."""
    started = time.time()
    schema_map, target_schema, ground_truth = run_independent_semantic_matching(
        repository_root=HERE,
        dataset=profile["collection"],
        target_platform=TARGET_PLATFORM,
        profile=profile,
        model_info=model_info,
        matcher=baseline.run_bert_schema_mapping_with_metrics,
        normalize_fn=baseline.normalize_name,
        detect_pii_fn=baseline.detect_pii,
        infer_sql_type_fn=baseline.infer_sql_type,
        evaluate_fn=baseline.evaluate_matches,
        allow_incomplete_predictions=bool(repair_actions),
    )
    applied: list[dict] = []
    if repair_actions:
        schema_map, applied = apply_approved_stage2_repairs(
            schema_map, target_schema, list(profile.get("fields", [])), ground_truth,
            baseline.evaluate_matches, repair_actions,
        )
    schema_map["elapsed_s"] = round(time.time() - started, 2)
    return schema_map, target_schema, ground_truth, applied


def stage3_transform(collection_name: str, schema_map: dict, target_schema: dict) -> dict:
    """Transform MongoDB documents directly into the independently defined target schema."""
    started = time.time()
    client = pymongo.MongoClient(baseline.MONGO_URI)
    collection = client[baseline.MONGO_DB][collection_name]
    source_docs = collection.count_documents({})
    cap = min(source_docs, baseline.PIPELINE_CAP)
    flattened_documents: list[dict] = []
    errors = 0
    for document in collection.find({}).limit(cap):
        try:
            flattened_documents.append(baseline.flatten_doc(document))
        except Exception:
            errors += 1
    client.close()
    dataframe, transformation_metadata = transform_flattened_documents(flattened_documents, schema_map, target_schema)
    return {
        "dataframe": dataframe,
        "source_docs": source_docs,
        "rows_transformed": len(dataframe),
        "transform_errors": errors,
        "target_schema_version": target_schema["schema_version"],
        **transformation_metadata,
        "elapsed_s": round(time.time() - started, 2),
    }


def apply_retry_repairs(dataframe: pd.DataFrame, target_schema: dict, retry_context: dict, run_dir: Path, prior_applied: list[dict] | None = None) -> tuple[pd.DataFrame, list[dict]]:
    proposal = retry_context.get("approved_proposal", {})
    actions = proposal.get("repair_actions", []) if isinstance(proposal, dict) else []
    if not isinstance(actions, list) or not actions:
        raise RuntimeError("Approved HITL retry has no executable repair_actions; refusing to repeat the unchanged pipeline.")
    if str(retry_context.get("failed_stage") or "").lower() == "stage4" and any(item.get("human_approved_action") is not True for item in actions if isinstance(item, dict)):
        raise RuntimeError("Stage 4 retry contains an action that was not individually approved by the human.")
    dataframe_actions = [item for item in actions if item.get("action") != "repair_target_field_mapping"]
    repaired, applied = apply_approved_repairs(dataframe, target_schema, dataframe_actions) if dataframe_actions else (dataframe, [])
    applied = list(prior_applied or []) + applied
    audit = {"context_path": retry_context.get("context_path"), "approved_proposal": proposal, "human_mapping_decisions": retry_context.get("decision", {}).get("mapping_decisions", []), "stage4_action_decisions": retry_context.get("decision", {}).get("stage4_action_decisions", []), "repair_actions": applied, "source": "current_retry_attempt"}
    (run_dir / "approved_repairs_applied.json").write_text(json.dumps(audit, indent=2, default=str), encoding="utf-8")
    print(f"  [HITL] Applied {len(applied)} approved repair action(s) before Snowflake load.", flush=True)
    return repaired, applied

def normalise_dataframe_for_snowflake(dataframe: pd.DataFrame, target_schema: dict) -> pd.DataFrame:
    """Prepare pandas values for the explicit Snowflake target types.

    ``write_pandas`` serialises timezone-aware timestamps through Arrow as numeric
    epoch values in some connector/version combinations. Snowflake target columns
    defined as ``TIMESTAMP_NTZ`` require timezone-naive datetime values instead.
    """
    prepared = dataframe.copy()
    for field in target_schema["fields"]:
        name = field["name"]
        target_type = field["type"].upper()
        if name not in prepared.columns:
            continue
        if target_type == "TIMESTAMP_NTZ":
            timestamps = pd.to_datetime(prepared[name], errors="coerce", utc=True)
            prepared[name] = timestamps.dt.tz_localize(None)
        elif target_type == "DATE":
            prepared[name] = pd.to_datetime(prepared[name], errors="coerce").dt.date
    return prepared


def stage4_load(dataframe: pd.DataFrame, table_name: str, target_schema: dict) -> dict:
    """Create and load an explicitly typed Snowflake table from the target schema."""
    started = time.time()
    connection = None
    try:
        import snowflake.connector
        from snowflake.connector import options as connector_options
        if not connector_options.installed_pandas:
            raise RuntimeError(
                "Snowflake dataframe support is unavailable in this Python environment. "
                "Activate the project virtual environment and run: "
                "python3 -m pip install --upgrade 'snowflake-connector-python[pandas]'"
            )
        from snowflake.connector.pandas_tools import write_pandas

        baseline.validate_snowflake_configuration()
        connection = snowflake.connector.connect(**baseline.snowflake_connection_parameters())
        cursor = connection.cursor()
        cursor.execute(f"USE DATABASE {baseline.SF_DATABASE}")
        cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {baseline.SF_DATABASE}.{baseline.SF_SCHEMA}")
        cursor.execute(f"USE SCHEMA {baseline.SF_DATABASE}.{baseline.SF_SCHEMA}")
        target_table = table_name.upper()
        table_id = f"{baseline.SF_DATABASE}.{baseline.SF_SCHEMA}.{target_table}"
        column_ddl = ", ".join(f'\"{field["name"]}\" {field["type"]}' for field in target_schema["fields"])
        cursor.execute(f'CREATE OR REPLACE TABLE "{baseline.SF_DATABASE}"."{baseline.SF_SCHEMA}"."{target_table}" ({column_ddl})')
        load_dataframe = normalise_dataframe_for_snowflake(dataframe, target_schema)
        success, _, rows_loaded, _ = write_pandas(
            connection, load_dataframe, target_table, database=baseline.SF_DATABASE, schema=baseline.SF_SCHEMA,
            auto_create_table=False, overwrite=True, use_logical_type=True,
        )
        cursor.execute(f'DESC TABLE "{baseline.SF_DATABASE}"."{baseline.SF_SCHEMA}"."{target_table}"')
        observed_types = {str(row[0]): str(row[1]) for row in cursor.fetchall()}
        return {
            "success": bool(success), "rows_loaded": int(rows_loaded), "elapsed_s": round(time.time() - started, 2),
            "error": None if success else "Snowflake write_pandas reported failure", "table_id": table_id,
            "target_schema_applied": bool(success), "observed_target_types": observed_types,
        }
    except Exception as exc:
        return {
            "success": False, "rows_loaded": 0, "elapsed_s": round(time.time() - started, 2), "error": str(exc),
            "target_schema_applied": False, "observed_target_types": {},
        }
    finally:
        if connection is not None:
            connection.close()


SEMANTIC_SMOKE_TESTS = {
    "sales": [
        ("Order-channel target field is available", lambda df: "ORDER_CHANNEL" in df.columns),
    ],
    "movies": [
        ("No negative duration-minute values", lambda df: (pd.to_numeric(df["DURATION_MINUTES"], errors="coerce").dropna() >= 0).all()),
    ],
    "uk_fsa_food_hygiene": [
        ("Establishment name is populated in more than 95% of transformed rows", lambda df: df["ESTABLISHMENT_NAME"].notna().mean() > 0.95),
        ("Food-hygiene score target field is available", lambda df: "FOOD_HYGIENE_SCORE" in df.columns),
    ],
    "uk_land_registry": [
        ("No zero or negative sale-consideration values", lambda df: (pd.to_numeric(df["SALE_CONSIDERATION_AMOUNT"], errors="coerce").dropna() > 0).all()),
        ("Completion date is populated in more than 99% of transformed rows", lambda df: df["COMPLETION_DATE"].notna().mean() > 0.99),
    ],
}


def stage5_validate(dataframe: pd.DataFrame, load_result: dict, schema_map: dict, target_schema: dict, source_docs: int, dataset: str) -> dict:
    """Validate the independently defined target schema, not source field names."""
    started = time.time()
    schema_validation = validate_target_schema_output(
        dataframe, schema_map, target_schema, load_result.get("observed_target_types", {}),
    )
    missing = schema_validation["missing_target_fields"]
    unexpected_source_names = schema_validation["unexpected_source_field_names"]
    type_checks = schema_validation["target_type_checks"]
    type_pass = bool(load_result.get("success")) and schema_validation["target_types_compatible"]
    invalid_mapping_targets = schema_validation["invalid_mapping_targets"]
    expected_names = {field["name"] for field in target_schema["fields"]}
    actual_names = set(dataframe.columns)
    row_count_pass = load_result.get("rows_loaded", 0) >= min(source_docs, baseline.PIPELINE_CAP) * 0.99
    null_issues = [
        {"column": name, "null_rate": round(dataframe[name].isna().mean(), 4)}
        for name in dataframe.columns if dataframe[name].isna().mean() > 0.50
    ]
    # These checks inspect the in-memory transformed dataframe. They are useful
    # pre-load observations, but they are not target-platform smoke tests unless
    # the Snowflake load actually succeeded.
    transformation_smoke_observations = []
    for description, check in SEMANTIC_SMOKE_TESTS.get(dataset, []):
        try:
            passed = bool(check(dataframe))
        except Exception:
            passed = False
        transformation_smoke_observations.append({"desc": description, "pass": passed})

    execution_succeeded = bool(load_result.get("success"))
    if execution_succeeded:
        smoke_results = [{**item, "status": "EXECUTED"} for item in transformation_smoke_observations]
        smoke_pass_rate = (sum(item["pass"] for item in smoke_results) / len(smoke_results)) if smoke_results else 1.0
        smoke_test_status = "EXECUTED"
    else:
        smoke_results = [{
            "desc": item["desc"], "pass": False, "status": "NOT_EXECUTED",
            "reason": "Target smoke test was not executed because the Snowflake load failed.",
        } for item in transformation_smoke_observations]
        smoke_pass_rate = None
        smoke_test_status = "NOT_EXECUTED"
    components = [row_count_pass, not missing, type_pass, not invalid_mapping_targets, not unexpected_source_names]
    return {
        "validation_pass_rate": round(sum(components) / len(components), 4),
        "row_count": {"source_docs": source_docs, "pipeline_cap": min(source_docs, baseline.PIPELINE_CAP), "loaded_rows": load_result.get("rows_loaded", 0), "pass": row_count_pass},
        "target_schema_completeness": {"expected": len(expected_names), "actual": len(actual_names), "missing": missing, "pass": not missing},
        "target_type_compatibility": {"checks": type_checks, "pass": type_pass},
        "mapping_transformation_consistency": {"invalid_mapping_targets": invalid_mapping_targets, "source_field_names_in_output": unexpected_source_names, "pass": not invalid_mapping_targets and not unexpected_source_names},
        "null_checks": {"high_null_columns": len(null_issues), "issues": null_issues, "pass": not null_issues},
        "smoke_tests": smoke_results,
        "smoke_test_status": smoke_test_status,
        "smoke_pass_rate": round(smoke_pass_rate, 4) if smoke_pass_rate is not None else None,
        "transformation_smoke_observations": transformation_smoke_observations,
        "target_data_availability": {"table_id": load_result.get("table_id"), "available": execution_succeeded},
        "elapsed_s": round(time.time() - started, 2),
    }


def run_migration(dataset_key: str, model_info: dict, repetition: int = 1, run_id_override: str | None = None) -> dict:
    run_id = run_id_override or (datetime.now().strftime("%Y%m%d_%H%M%S_") + uuid.uuid4().hex[:8])
    collection, display_name = baseline.DATASETS[dataset_key]
    table_name = f"{collection}_semantic_snowflake"
    run_dir = get_model_results_dir(SEMANTIC_RESULTS_DIR / dataset_key, model_info) / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    hitl_retry_context = _load_hitl_retry_context()
    recovery_stage = normalize_stage(hitl_retry_context.get("failed_stage") if hitl_retry_context else None) or "stage1"
    prior_result = _load_prior_result(hitl_retry_context)
    retry_used = None
    if hitl_retry_context:
        retry_used = {
            "context_path": hitl_retry_context["context_path"],
            "prior_evidence_path": hitl_retry_context.get("prior_evidence_path"),
            "approved_proposal": hitl_retry_context.get("approved_proposal", {}),
            "current_run_id": run_id,
            "final_validation_source": "current_nosql_attempt_only",
        }
        (run_dir / "retry_context_used.json").write_text(json.dumps(retry_used, indent=2, default=str), encoding="utf-8")
        print("  [HITL] Applying the approved retry proposal and recomputing from fresh source evidence; prior evidence is reference-only.", flush=True)
    configuration = {
        "experiment_variant": "independent_semantic", "repetition": repetition, "pipeline_cap": baseline.PIPELINE_CAP,
        "sample_size": baseline.SAMPLE_SIZE, "source_adapter": {"mongo_database": baseline.MONGO_DB, "mongo_uri": baseline.MONGO_URI},
        "target_adapter": "snowflake", "execution_policy": "automated_evidence_and_validation",
    }
    if retry_used:
        configuration["hitl_retry_context"] = retry_used
    failures: list[dict] = []
    profile: dict = {}
    schema_map: dict = {"mapping": {}, "pii_fields": []}
    target_schema: dict = {}
    ground_truth: dict = {}
    tx: dict = {"source_docs": 0, "rows_transformed": 0, "transform_errors": 0}
    load_result: dict = {"success": False, "rows_loaded": 0, "error": "Not executed"}
    validation: dict = {"status": "NOT_EXECUTED"}

    print(f"\n{'=' * 70}\n  Dataset : {display_name}\n  Model   : {model_info['name']} ({model_info['id']})\n  Variant : INDEPENDENT SEMANTIC | Target: SNOWFLAKE | Run: {run_id}\n{'=' * 70}", flush=True)
    if recovery_stage != "stage1":
        profile = _artifact_payload(_load_prior_json(hitl_retry_context, "source_profile.json"))
        print(f"  [Stage 1/5 REUSED] Prior profile reused; recovery starts at {recovery_stage}.", flush=True)
    else:
        print("  [Stage 1/5 — Discovery & Profiling] Starting...", flush=True)
        try:
            profile = baseline.stage1_discovery(collection)
            profile["source_system_identity"] = "MongoDB"
            profile["dataset_collection_identity"] = collection
            profile["inferred_schema"] = [{"field_name": field, "inferred_type": baseline.infer_sql_type(profile.get("field_samples", {}).get(field, [])), "nullable_in_sample": len(profile.get("field_samples", {}).get(field, [])) < baseline.SAMPLE_SIZE, "nested_path": field if "_" in field else None} for field in profile.get("fields", [])]
            profile["sample_statistics"] = {"sample_size": min(baseline.SAMPLE_SIZE, profile.get("total_docs", 0))}
            print(f"    [Stage 1/5 COMPLETE] {profile['total_docs']:,} documents | {profile['total_fields']} fields | {profile.get('elapsed_s', 0.0):.2f}s", flush=True)
        except Exception as exc:
            print(f"    [Stage 1/5 FAILED] {exc}", flush=True)
            failures.append(failure_record(run_id, "recover_discover", exc, configuration, dataset_key, "snowflake"))

    if recovery_stage not in {"stage1", "stage2"}:
        schema_map = _load_prior_json(hitl_retry_context, "governance_source_mapping.json")
        target_schema = _restore_target_schema_artifact(_load_prior_json(hitl_retry_context, "target_schema.json"))
        ground_truth = _restore_ground_truth_artifact(_load_prior_json(hitl_retry_context, "semantic_ground_truth_reference.json"))
        print(f"  [Stage 2/5 REUSED] Prior mapping reused; recovery starts at {recovery_stage}.", flush=True)
    elif not failures:
        print(f"  [Stage 2/5 — Independent Semantic Mapping] Starting with {model_info['name']}...", flush=True)
        try:
            stage2_actions = []
            if retry_used and recovery_stage == "stage2":
                proposal = hitl_retry_context.get("approved_proposal", {})
                stage2_actions = proposal.get("repair_actions", []) if isinstance(proposal, dict) else []
            schema_map, target_schema, ground_truth, stage2_repairs = stage2_schema_mapping(profile, model_info, stage2_actions)
            if stage2_repairs:
                audit = {
                    "context_path": hitl_retry_context.get("context_path") if hitl_retry_context else None,
                    "approved_proposal": hitl_retry_context.get("approved_proposal", {}) if hitl_retry_context else {},
                    "human_mapping_decisions": hitl_retry_context.get("decision", {}).get("mapping_decisions", []) if hitl_retry_context else [],
                    "repair_actions": stage2_repairs,
                    "source": "current_retry_attempt_stage2",
                    "threshold_evaluated_after_repairs": True,
                }
                (run_dir / "approved_repairs_applied.json").write_text(json.dumps(audit, indent=2, default=str), encoding="utf-8")
                print(f"  [HITL] Applied {len(stage2_repairs)} approved Stage 2 mapping repair(s) before threshold evaluation.", flush=True)
            print(f"    [Stage 2/5 COMPLETE] {schema_map.get('total_fields', 0)} fields mapped | accuracy {schema_map.get('Accuracy', 0.0):.4f} | F1 {schema_map.get('F1-score', 0.0):.4f} | {schema_map.get('elapsed_s', 0.0):.2f}s", flush=True)
        except Exception as exc:
            print(f"    [Stage 2/5 FAILED] {exc}", flush=True)
            failures.append(failure_record(run_id, "analyse_recommend", exc, configuration, dataset_key, "snowflake"))

    if not failures and not _stage2_threshold_passes(schema_map):
        print("    [Stage 2/5 FAILED] Stage-specific schema-quality threshold was not met; Stages 3–5 skipped.", flush=True)
        failures.append(failure_record(run_id, "analyse_recommend", "Stage 2 schema-quality threshold was not met.", configuration, dataset_key, "snowflake"))

    experiment_context = semantic_input_references(target_schema, ground_truth) if target_schema and ground_truth else {"experiment_variant": "independent_semantic"}
    if retry_used:
        experiment_context["hitl_retry_context"] = retry_used
    configuration.update(experiment_context)
    gate = prepare_automated_run(
        run_directory=run_dir, run_id=run_id, source_system="MongoDB", target_platform="Snowflake", dataset=dataset_key,
        analytical_configuration=model_info, source_profile=profile, analysis_results=schema_map, mapping=schema_map,
        experiment_context=experiment_context,
    )
    if not failures:
        mapping_repairs = []
        if retry_used and recovery_stage in {"stage3", "stage4"}:
            proposal = hitl_retry_context.get("approved_proposal", {})
            repair_actions = proposal.get("repair_actions", []) if isinstance(proposal, dict) else []
            if recovery_stage == "stage4" and any(item.get("human_approved_action") is not True for item in repair_actions if isinstance(item, dict)):
                raise RuntimeError("Stage 4 retry contains an action that was not individually approved by the human.")
            mapping_actions = [item for item in repair_actions if isinstance(item, dict) and item.get("action") == "repair_target_field_mapping"]
            if mapping_actions:
                schema_map, mapping_repairs = apply_approved_mapping_repairs(
                    schema_map, target_schema, list(profile.get("fields", [])), mapping_actions
                )
                schema_map["approved_stage4_mapping_repairs_applied"] = mapping_repairs
                print(f"  [HITL] Applied {len(mapping_repairs)} approved {recovery_stage.upper()} mapping repair(s) before rebuilding Stage 3.", flush=True)
        rebuild_transformation = recovery_stage in {"stage1", "stage2", "stage3"} or bool(mapping_repairs)
        if rebuild_transformation:
            print(f"  [Stage 3/5 — Transformation] Starting; reading up to {min(profile.get('total_docs', 0), baseline.PIPELINE_CAP):,} documents...", flush=True)
            try:
                tx = stage3_transform(collection, schema_map, target_schema)
                if retry_used:
                    prior_mapping_repairs = stage2_repairs if 'stage2_repairs' in locals() else mapping_repairs
                    tx["dataframe"], tx["approved_repairs_applied"] = apply_retry_repairs(tx["dataframe"], target_schema, hitl_retry_context, run_dir, prior_mapping_repairs)
                tx["target_sample"] = json.loads(tx["dataframe"].head(20).to_json(orient="records", date_format="iso"))
                tx["dataframe"].to_csv(run_dir / "transformed_data.csv", index=False)
                print(f"    [Stage 3/5 COMPLETE] {tx['rows_transformed']:,} rows transformed | {tx['transform_errors']} errors | {tx.get('elapsed_s', 0.0):.2f}s", flush=True)
                if tx.get("transform_errors", 0) != 0 or tx.get("rows_transformed", 0) < 1:
                    failures.append(failure_record(run_id, "transform", "Stage 3 threshold was not met: transformation errors were present or no rows were transformed.", configuration, dataset_key, "snowflake"))
            except Exception as exc:
                print(f"    [Stage 3/5 FAILED] {exc}", flush=True)
                failures.append(failure_record(run_id, "transform", exc, configuration, dataset_key, "snowflake"))
        else:
            prior_dir = _prior_dir(hitl_retry_context)
            transformed = prior_dir / "transformed_data.csv" if prior_dir else None
            if transformed and transformed.exists():
                tx = dict(prior_result.get("stages", {}).get("transformation", {}))
                tx["dataframe"] = pd.read_csv(transformed)
                print(f"  [Stage 3/5 REUSED] Prior transformed output reused; recovery starts at {recovery_stage}.", flush=True)
            else:
                failures.append(failure_record(run_id, "transform", "Prior transformed_data.csv is missing for stage recovery.", configuration, dataset_key, "snowflake"))

        if not failures and recovery_stage in {"stage1", "stage2", "stage3", "stage4"}:
            print(f"  [Stage 4/5 — Snowflake Load] Starting: {table_name.lower()}...", flush=True)
            try:
                load_result = stage4_load(tx["dataframe"], table_name, target_schema)
                if load_result["success"]:
                    print(f"    [Stage 4/5 COMPLETE] {load_result.get('rows_loaded', 0):,} rows loaded | {load_result.get('elapsed_s', 0.0):.2f}s", flush=True)
                    if load_result.get("rows_loaded", 0) < 1:
                        failures.append(failure_record(run_id, "execute", "Stage 4 threshold was not met: no rows were loaded.", configuration, dataset_key, "snowflake"))
                else:
                    print(f"    [Stage 4/5 FAILED] {load_result.get('error', 'Target load failed')}", flush=True)
                    failures.append(failure_record(run_id, "execute", load_result["error"], configuration, dataset_key, "snowflake"))
            except Exception as exc:
                print(f"    [Stage 4/5 FAILED] {exc}", flush=True)
                failures.append(failure_record(run_id, "execute", exc, configuration, dataset_key, "snowflake"))
        elif not failures and recovery_stage == "stage5":
            load_result = prior_result.get("stages", {}).get("load", {"success": False, "rows_loaded": 0, "error": "Prior load evidence missing"})
            print("  [Stage 4/5 REUSED] Prior cloud-load result reused; recovery starts at Stage 5.", flush=True)

        if not failures:
            print("  [Stage 5/5 — Target Validation & Smoke Tests] Starting...", flush=True)
            try:
                validation = stage5_validate(tx["dataframe"], load_result, schema_map, target_schema, profile.get("total_docs", 0), dataset_key)
                smoke_rate = validation.get("smoke_pass_rate")
                validation_aggregation = calculate_validation_status(validation, execution_succeeded=bool(load_result.get("success")))
                validation.update(validation_aggregation)
                validation_result = validation_aggregation["status"]
                smoke_display = f"{smoke_rate:.0%}" if smoke_rate is not None else "not executed"
                print(f"    [Stage 5/5 COMPLETE — {validation_result}] row count: {'PASS' if validation.get('row_count', {}).get('pass') else 'FAIL'} | smoke tests: {smoke_display} | {validation.get('elapsed_s', 0.0):.2f}s", flush=True)
            except Exception as exc:
                print(f"    [Stage 5/5 FAILED] {exc}", flush=True)
                failures.append(failure_record(run_id, "validate", exc, configuration, dataset_key, "snowflake"))
        if tx:
            gate.record_execution({key: value for key, value in tx.items() if key != "dataframe"}, load_result, validation)
    else:
        print("  [Stages 3–5 SKIPPED] A prerequisite discovery or mapping stage failed; inspect the persisted failure evidence.", flush=True)

    execution_status = "EXECUTED" if load_result.get("success") else ("FAILED" if failures else "NOT_EXECUTED")
    validation_aggregation = calculate_validation_status(
        validation, execution_succeeded=execution_status == "EXECUTED"
    )
    validation.update(validation_aggregation)
    validation_status = validation_aggregation["status"]
    result = {
        "run_id": run_id, "dataset": dataset_key, "display_name": display_name, "model": model_info["name"], "model_id": model_info["id"],
        "target": "snowflake", "experiment_variant": "independent_semantic", "timestamp": datetime.utcnow().isoformat(),
        "workflow_status": "FAILED" if failures else "OPERATIONALISED", "governance_status": gate.governance_status,
        "execution_status": execution_status, "validation_status": validation_status, "validation_status_rule": VALIDATION_STATUS_RULE, "overall_pass": validation_status == "PASSED",
        "stages": {"discovery": {key: value for key, value in profile.items() if key != "field_samples"}, "schema_mapping": {key: value for key, value in schema_map.items() if key != "mapping"}, "transformation": {key: value for key, value in tx.items() if key != "dataframe"}, "load": load_result, "validation": validation},
        "evidence_package": {"directory": str(run_dir)}, "failures": failures,
        "hitl_retry_context": retry_used,
    }
    (run_dir / "snowflake_nosql_semantic_migration_results.json").write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    print(f"  Saved independent semantic evidence package: {run_dir}")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Independent semantic MongoDB-to-Snowflake migration experiment")
    parser.add_argument("--dataset", choices=list(baseline.DATASETS), default=None)
    parser.add_argument("--all-datasets", action="store_true")
    parser.add_argument("--run-id", default=None, help="Override run ID only for one dataset, one model, one repetition.")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--all-configurations", action="store_true", help="Run all three allowed schema-matching methods without prompting.")
    parser.add_argument("--models", nargs="+", choices=[model["name"] for model in MODELS.values()], help="Run selected schema-matching methods without prompting.")
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("--repetitions must be at least 1")
    if args.run_id and (not args.dataset or args.repetitions != 1 or args.all_configurations):
        parser.error("--run-id requires --dataset, --repetitions 1, and a single selected model.")
    datasets = [args.dataset] if args.dataset else (list(baseline.DATASETS) if args.all_datasets else choose_datasets(baseline.DATASETS))
    if args.models and args.all_configurations:
        parser.error("Use either --models or --all-configurations, not both.")
    model_lookup = {model["name"]: model for model in MODELS.values()}
    models = (
        [model_lookup[name] for name in args.models]
        if args.models
        else list(MODELS.values()) if args.all_configurations else get_model_choice()
    )
    results = [run_migration(dataset, model, repetition, args.run_id) for model in models for dataset in datasets for repetition in range(1, args.repetitions + 1)]
    summary_dir = SEMANTIC_RESULTS_DIR / "framework_summaries"
    summary_dir.mkdir(parents=True, exist_ok=True)
    (summary_dir / "latest_nosql_snowflake_semantic_invocation.json").write_text(json.dumps(results, indent=2, default=str), encoding="utf-8")


if __name__ == "__main__":
    main()
