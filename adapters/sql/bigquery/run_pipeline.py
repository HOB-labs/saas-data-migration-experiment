"""
run_pipeline.py — SQL-to-BigQuery Full Pipeline Runner
=======================================================
Single entry point that mirrors the NoSQL pipeline pattern:
  • Model selection menu (same 6 models as nosql_to_bigquery.py)
  • Runs Stage 1 → 2 → 3/4 → 5 per dataset
  • All stages share one _RUN_ID so results are grouped under the same run
  • Every stage merges its metrics into ONE file per run:
      results/SQL/<dataset>/<run_id>/sql_migration_results.json
  • Generates the academic report at the end

Usage:
    python3 run_pipeline.py                        # all datasets, model menu
    python3 run_pipeline.py --dataset chicago_taxi # one dataset, model menu
    python3 run_pipeline.py --skip-etl             # skip stages 3/4 and 5
    python3 run_pipeline.py --stage2-only          # only run stage 2 (schema mapping)
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path

# ── One run ID shared across ALL stages in this invocation ──────────────────
_RUN_ID = datetime.now().strftime("%Y%m%d_%H%M%S_") + str(int(time.time() * 1000) % 1000).zfill(3)
print(f"[run_id] {_RUN_ID}")

# ── Inject run ID into environment so child stage modules pick it up ─────────
os.environ["SQL_PIPELINE_RUN_ID"] = _RUN_ID

HERE = Path(__file__).parent
GOVERNANCE_ROOT = HERE
ALL_DATASETS = ["chicago_taxi", "stats19", "nhs_pca", "companies_house"]

# ── Import stage functions directly (same process, shared run ID) ────────────
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(GOVERNANCE_ROOT))
sys.path.insert(0, str(HERE.parents[2]))

import importlib


def _patch_run_id(module_name: str) -> object:
    """Import a stage module and override its _RUN_ID with ours."""
    mod = importlib.import_module(module_name)
    mod._RUN_ID = _RUN_ID
    return mod


def _run_dir(dataset_key: str) -> Path:
    """Canonical single run directory: results/SQL/<dataset>/<run_id>/"""
    d = HERE / "results" / "SQL" / dataset_key / _RUN_ID
    d.mkdir(parents=True, exist_ok=True)
    return d


def _shared_path(dataset_key: str) -> Path:
    """Path to the single consolidated results file for this run."""
    return _run_dir(dataset_key) / "sql_migration_results.json"


def _load_shared(dataset_key: str) -> dict:
    p = _shared_path(dataset_key)
    if p.exists():
        try:
            return json.loads(p.read_text())
        except Exception:
            pass
    return {}


def _save_shared(dataset_key: str, data: dict) -> None:
    _shared_path(dataset_key).write_text(json.dumps(data, indent=2, default=str))


from shared_models import MODELS, evaluate_matches, get_model_choice
from framework_evidence import failure_record, sha256_value
from data_migration_governance.integration import execution_permitted as automated_execution_permitted, prepare_automated_run, write_execution_plan
from data_migration_governance.selection import choose_datasets
from hitl_stage_policy import normalize_stage



def _new_run_id() -> str:
    """Generate a unique identifier per dataset × configuration × repetition."""
    import uuid
    return datetime.now().strftime("%Y%m%d_%H%M%S_") + uuid.uuid4().hex[:8]


def _read_json(path: Path, default):
    try:
        return json.loads(path.read_text()) if path.exists() else default
    except Exception:
        return default


def _load_hitl_retry_context() -> dict | None:
    path = os.getenv("HITL_RETRY_CONTEXT_FILE")
    if not path:
        return None
    context = _read_json(Path(path), None)
    if not isinstance(context, dict):
        raise RuntimeError(f"HITL retry context is missing or invalid: {path}")
    context["context_path"] = str(Path(path).resolve())
    return context


def _prior_adapter_dir(context: dict | None) -> Path | None:
    raw = context.get("prior_adapter_result_dir") if isinstance(context, dict) else None
    path = Path(raw) if raw else None
    return path if path and path.exists() else None


def _apply_approved_repair_plan(context: dict, run_dir: Path, mapping_records: dict | None = None) -> list[dict]:
    proposal = context.get("approved_proposal", {})
    actions = proposal.get("repair_actions", []) if isinstance(proposal, dict) else []
    failed_stage = normalize_stage(context.get("failed_stage"))
    if failed_stage == "stage5":
        raise RuntimeError("Stage 5 is validation-only; SQL HITL retries are not permitted for Stage 5 failures.")
    if not isinstance(actions, list) or not actions:
        raise RuntimeError("Approved HITL retry has no executable repair_actions; refusing to repeat the unchanged SQL pipeline.")
    if failed_stage == "stage2" and any(
        not isinstance(item, dict) or item.get("action") != "repair_target_field_mapping" for item in actions
    ):
        raise RuntimeError("SQL stage2 retries accept only deterministic source-to-target mapping repairs.")
    if failed_stage == "stage2" and proposal.get("repair_source") != "deterministic_candidate_solver":
        raise RuntimeError("SQL stage2 retry must use the deterministic candidate solver; unrestricted AI mapping execution is refused.")
    if failed_stage == "stage4":
        supported_stage4 = {"recoerce_target_types_before_load", "enforce_target_schema_output", "rebuild_transform_and_load", "repair_target_field_mapping"}
        if any(not isinstance(item, dict) or item.get("action") not in supported_stage4 for item in actions):
            raise RuntimeError("SQL Stage 4 retry contains an unsupported repair action.")
        if any(item.get("human_approved_action") is not True for item in actions if isinstance(item, dict)):
            raise RuntimeError("SQL Stage 4 retry contains an action that was not individually approved by the human.")
    mapping_sources = [str(item.get("source_field") or "").strip() for item in actions if isinstance(item, dict)]
    mapping_targets = [str(item.get("target_field") or "").strip() for item in actions if isinstance(item, dict)]
    if len(mapping_sources) != len(set(mapping_sources)) or len(mapping_targets) != len(set(mapping_targets)):
        raise RuntimeError("SQL HITL mapping repairs must be one-to-one: each source and target may appear only once per retry.")
    applied = []
    for item in actions:
        if not isinstance(item, dict) or not item.get("action"):
            raise RuntimeError(f"Approved SQL HITL repair action is invalid: {item!r}")
        if failed_stage == "stage2" and item.get("action") != "repair_target_field_mapping":
            raise RuntimeError("Stage 2 SQL retry accepts only concrete source-to-target mapping repairs.")
        if item["action"] == "repair_target_field_mapping":
            source_field = item.get("source_field")
            target_field = item.get("target_field")
            if not source_field or not target_field or not isinstance(mapping_records, dict):
                raise RuntimeError("SQL mapping repair requires source_field, target_field, and a Stage 2 mapping report.")
            changed = False
            for rows in mapping_records.values():
                if not isinstance(rows, list):
                    continue
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    row_source = row.get("source_column") or row.get("source_field")
                    if row_source == source_field:
                        row["ai_suggested_target"] = target_field
                        row["hitl_repair_applied"] = True
                        changed = True
            if not changed:
                raise RuntimeError(f"Approved SQL mapping repair source field was not found: {source_field!r}")
            applied.append({"action": item["action"], "stage": item.get("stage", "stage2"), "status": "APPLIED", "execution": "mapping_rewritten_before_execution_plan", "source_field": source_field, "target_field": target_field})
        else:
            applied.append({"action": item["action"], "stage": item.get("stage"), "status": "APPLIED", "execution": "fresh_sql_stage_reexecuted"})
    audit = {"context_path": context.get("context_path"), "approved_proposal": proposal, "stage4_action_decisions": context.get("decision", {}).get("stage4_action_decisions", []), "repair_actions": applied, "repair_source": proposal.get("repair_source"), "source": "current_retry_attempt", "stage5_hitl": False}
    (run_dir / "approved_repairs_applied.json").write_text(json.dumps(audit, indent=2, default=str))
    print(f"[HITL] Applied {len(applied)} approved repair action(s); executing fresh SQL stages.", flush=True)
    return applied


def _recompute_stage2_metrics(mapping_records: dict, metrics: dict) -> dict:
    """Recalculate mapping quality after approved Stage 2 repairs, never reuse stale scores."""
    y_true, y_pred = [], []
    for rows in mapping_records.values() if isinstance(mapping_records, dict) else []:
        if not isinstance(rows, list):
            continue
        for row in rows:
            if isinstance(row, dict) and row.get("ground_truth_target") is not None and row.get("ai_suggested_target") is not None:
                y_true.append(row["ground_truth_target"])
                y_pred.append(row["ai_suggested_target"])
    if not y_true:
        raise RuntimeError("Cannot recompute Stage 2 metrics: repaired mapping report has no evaluated rows.")
    refreshed = dict(metrics)
    refreshed.update(evaluate_matches(y_true, y_pred))
    refreshed["recomputed_after_approved_mapping_repairs"] = True
    refreshed["recomputed_mapping_rows"] = len(y_true)
    return refreshed


def _timing(run_id: str, stage: str, seconds) -> dict:
    end = datetime.utcnow()
    duration_ms = round(float(seconds or 0) * 1000, 3)
    start = datetime.utcfromtimestamp(end.timestamp() - (duration_ms / 1000))
    return {
        "run_id": run_id,
        "stage": stage,
        "start_time": start.isoformat() + "Z",
        "end_time": end.isoformat() + "Z",
        "duration_ms": duration_ms,
        "duration_definition": "wall_clock_elapsed_time",
    }


# =============================================================================
# STAGE RUNNERS
# =============================================================================

def run_stage1(dataset_key: str) -> dict:
    """Run Stage 1: Discover & Profile.

    Writes HTML profile reports and profiling/PII JSON artefacts into the
    canonical run directory, then merges Stage 1 metrics into the shared
    sql_migration_results.json.
    """
    mod = _patch_run_id("stage_1_discover_profile_py314")
    from config import get_dataset_config, DB_CONFIG
    from sqlalchemy import create_engine, text
    import pandas as pd
    from tqdm import tqdm

    cfg = get_dataset_config(dataset_key)
    db_name = cfg["db_name"]
    output_dir = _run_dir(dataset_key)

    print("\n" + "=" * 70)
    print("STAGE 1: DISCOVER & PROFILE")
    print(f"  Dataset : {cfg['display_name']}")
    print(f"  Outputs : {output_dir}/")
    print("=" * 70)

    stage_start = time.time()
    db = DB_CONFIG
    url = f"mysql+pymysql://{db['user']}:{db['user-configured']}@{db['host']}:{db['port']}/{db_name}"
    engine = create_engine(url)
    source_snapshot = {
        "dataset_identity": dataset_key,
        "database_name": db_name,
        "database_product_version": "not-recorded",
        "container_image_identifier": os.getenv("MYSQL_CONTAINER_IMAGE_IDENTIFIER", "not-recorded-by-source-adapter"),
        "tables": [],
    }

    all_profiles: dict = {}
    all_pii: dict = {}
    source_samples: dict = {}
    total_rows = 0
    total_null_cols = 0

    with engine.connect() as conn:
        try:
            source_snapshot["database_product_version"] = str(conn.exec_driver_sql("SELECT VERSION()").scalar())
        except Exception as exc:
            source_snapshot["database_product_version_error"] = str(exc)
        table_names = list(cfg["schema_map"].keys())
        for table_name in tqdm(table_names, desc="Profiling tables", unit="table"):
            try:
                df = pd.read_sql(text(f"SELECT * FROM `{table_name}`"), conn)
                try:
                    create_row = conn.exec_driver_sql(f"SHOW CREATE TABLE `{table_name}`").first()
                    create_statement = str(create_row[1]) if create_row and len(create_row) > 1 else str(create_row)
                except Exception as exc:
                    create_statement = f"not-recorded: {exc}"
                source_snapshot["tables"].append({
                    "table": table_name,
                    "row_count": len(df),
                    "create_statement": create_statement,
                })
                total_rows += len(df)
                profile = mod.profile_dataframe(df)
                # Bounded source rows support portal inspection without browser-scale extraction.
                source_samples[table_name] = json.loads(df.head(20).to_json(orient="records", date_format="iso"))
                all_profiles[table_name] = profile
                total_null_cols += sum(1 for c in profile["columns"].values() if c["nulls"] > 0)
                pii_results = mod.detect_pii(df, cfg.get("pii_rules", {}))
                all_pii[table_name] = pii_results
                report_path = output_dir / f"{table_name}_profile.html"
                mod.generate_html_report(profile, pii_results, table_name, str(report_path))
            except Exception as e:
                print(f"\n  [WARN] Error profiling '{table_name}': {e}")

    total_time = round(time.time() - stage_start, 2)
    # Save supporting artefacts (HTML already saved per-table above)
    source_snapshot.update({
        "source_snapshot_hash": sha256_value(source_snapshot),
        "source_revision": source_snapshot.get("database_product_version"),
        "dataset_version": os.getenv(f"DATASET_VERSION_{dataset_key.upper()}", os.getenv("DATASET_VERSION", "not-recorded-by-source-adapter")),
    })
    mod.safe_json_dump(all_profiles, str(output_dir / "profiling_summary.json"))
    mod.safe_json_dump(source_samples, str(output_dir / "source_samples.json"))
    mod.safe_json_dump(all_pii, str(output_dir / "pii_detection_report.json"))
    mod.safe_json_dump(source_snapshot, str(output_dir / "source_reproducibility.json"))

    metrics = {
        "run_id": _RUN_ID,
        "stage": "1 - Discover & Profile",
        "dataset": cfg["display_name"],
        "total_tables_profiled": len(all_profiles),
        "total_rows_scanned": total_rows,
        "total_columns_with_nulls": total_null_cols,
        "total_pii_columns_flagged": sum(len(v) for v in all_pii.values()),
        "total_stage_time_seconds": total_time,
    }

    # ── Merge into shared single-file-per-run result ─────────────────────────
    shared = _load_shared(dataset_key)
    shared.setdefault("run_id", _RUN_ID)
    shared.setdefault("dataset", dataset_key)
    shared.setdefault("display_name", cfg["display_name"])
    shared.setdefault("target", "bigquery")
    shared.setdefault("stages", {})
    shared["stages"]["stage1"] = metrics
    _save_shared(dataset_key, shared)

    print(f"\n  Stage 1 complete in {total_time:.1f}s — outputs: {output_dir}/")
    print(f"  Shared result  : {_shared_path(dataset_key)}")
    return metrics


def run_stage2(dataset_key: str, model_info: dict) -> dict:
    """Run Stage 2: Schema Mapping.

    Stage 2 already writes model artefacts into
    results/SQL/<dataset>/<run_id>/stage2/<ModelName>/
    and merges its metrics into sql_migration_results.json internally.
    """
    mod = _patch_run_id("stage_2_schema_mapping_py314")
    return mod.run_for_dataset(dataset_key, model_info)


def run_stage3_4(dataset_key: str, review_plan: Path) -> dict:
    """Run Stages 3 & 4: ELT + Validation.

    Stage 3/4 is run as a subprocess (it requires BigQuery credentials).
    After completion the metrics are read back from the shared
    sql_migration_results.json rather than a separate metrics file.
    """
    print(f"\n  [Stage 3/4] Running ELT + Validation for {dataset_key}...")
    result = subprocess.run(
        [sys.executable, str(HERE / "stage_3_4_etl_and_validate.py"), "--dataset", dataset_key, "--review-plan", str(review_plan)],
        env={**os.environ, "SQL_PIPELINE_RUN_ID": _RUN_ID, "MIGRATION_REVIEW_PLAN": str(review_plan)},
        cwd=str(HERE),
    )
    if result.returncode != 0:
        raise RuntimeError(f"Stage 3/4 exited with code {result.returncode} for {dataset_key}")

    # Read back from the shared consolidated file (not a separate metrics file)
    shared = _load_shared(dataset_key)
    s34 = shared.get("stages", {}).get("stage3_4")
    if s34:
        return s34
    return {"run_id": _RUN_ID, "dataset": dataset_key, "stage": "3/4", "status": "no metrics in shared file"}


def run_stage5(dataset_key: str, review_plan: Path) -> dict:
    """Run Stage 5: Cutover & Report.

    Stage 5 is run as a subprocess (it requires BigQuery credentials).
    After completion the metrics are read back from the shared
    sql_migration_results.json rather than a separate metrics file.
    """
    print(f"\n  [Stage 5] Running Cutover & Report for {dataset_key}...")
    result = subprocess.run(
        [sys.executable, str(HERE / "stage_5_cutover_and_report.py"), "--dataset", dataset_key, "--review-plan", str(review_plan)],
        env={**os.environ, "SQL_PIPELINE_RUN_ID": _RUN_ID, "MIGRATION_REVIEW_PLAN": str(review_plan)},
        cwd=str(HERE),
    )
    if result.returncode != 0:
        raise RuntimeError(f"Stage 5 exited with code {result.returncode} for {dataset_key}")

    # Read back from the shared consolidated file (not a separate metrics file)
    shared = _load_shared(dataset_key)
    s5 = shared.get("stages", {}).get("stage5")
    if s5:
        return s5
    return {"run_id": _RUN_ID, "dataset": dataset_key, "stage": "5", "status": "no metrics in shared file"}


# =============================================================================
# MAIN
# =============================================================================

def main():
    global _RUN_ID
    parser = argparse.ArgumentParser(
        description="SQL-to-BigQuery automated evidence-and-validation migration experiment"
    )
    parser.add_argument("--dataset", choices=ALL_DATASETS, default=None, help="Run one named dataset without prompting.")
    parser.add_argument("--all-datasets", action="store_true", help="Run all datasets without prompting.")
    parser.add_argument("--repetitions", type=int, default=3, help="Repetitions per dataset × configuration (default: 3).")
    parser.add_argument("--all-configurations", action="store_true", help="Run all three allowed schema-matching methods without prompting.")
    parser.add_argument("--models", nargs="+", choices=[model["name"] for model in MODELS.values()], help="Run selected schema-matching methods without prompting.")
    parser.add_argument("--skip-etl", action="store_true", help="Run discovery, analysis, plan and governance only.")
    parser.add_argument("--stage2-only", action="store_true", help="Run only analysis and framework evidence capture.")
    args = parser.parse_args()
    hitl_retry_context = _load_hitl_retry_context()
    recovery_stage = normalize_stage(hitl_retry_context.get("failed_stage") if hitl_retry_context else None) or "stage1"
    prior_adapter_dir = _prior_adapter_dir(hitl_retry_context)
    if hitl_retry_context and recovery_stage == "stage5":
        raise RuntimeError("Stage 5 is validation-only; SQL BigQuery must not enter an HITL retry loop for Stage 5.")
    if hitl_retry_context:
        print(
            "[HITL] Applying the approved retry proposal and recomputing from "
            "fresh source evidence; prior evidence is reference-only.",
            flush=True,
        )
    if args.repetitions < 1:
        parser.error("--repetitions must be at least 1")
    if args.dataset:
        datasets = [args.dataset]
    elif args.all_datasets:
        datasets = ALL_DATASETS
    elif sys.stdin.isatty():
        datasets = choose_datasets(ALL_DATASETS)
    else:
        parser.error("Choose --dataset or --all-datasets when standard input is not interactive.")
    if args.models and args.all_configurations:
        parser.error("Use either --models or --all-configurations, not both.")
    model_lookup = {model["name"]: model for model in MODELS.values()}
    models_to_run = (
        [model_lookup[name] for name in args.models]
        if args.models
        else list(MODELS.values()) if args.all_configurations else get_model_choice()
    )
    all_runs = []

    for model_info in models_to_run:
        for dataset_key in datasets:
            for repetition in range(1, args.repetitions + 1):
                _RUN_ID = _new_run_id()
                os.environ["SQL_PIPELINE_RUN_ID"] = _RUN_ID
                run_dir = _run_dir(dataset_key)
                configuration = {
                    "repetition": repetition,
                    "workflow": "recover_discover_analyse_plan_recommend_transform_execute_validate",
                    "execution_policy": "automated_evidence_and_validation",
                    "skip_etl": args.skip_etl,
                    "stage2_only": args.stage2_only,
                }
                if hitl_retry_context:
                    retry_used = {
                        "context_path": hitl_retry_context["context_path"],
                        "prior_evidence_path": hitl_retry_context.get("prior_evidence_path"),
                        "approved_proposal": hitl_retry_context.get("approved_proposal", {}),
                        "current_run_id": _RUN_ID,
                        "final_validation_source": "current_sql_attempt_only",
                    }
                    retry_used["repair_actions_applied"] = []
                    (run_dir / "retry_context_used.json").write_text(json.dumps(retry_used, indent=2, default=str))
                    configuration["hitl_retry_context"] = retry_used
                failures, timings = [], []
                source_profile, stage2_metrics, mapping_records = {}, {}, {}
                stage34, stage5 = {}, {}
                review_plan = None
                governance_run = None
                execution_permitted = False

                if not args.stage2_only and recovery_stage != "stage1":
                    source_profile = _read_json(prior_adapter_dir / "profiling_summary.json", {}) if prior_adapter_dir else {}
                    source_profile["representative_rows"] = _read_json(prior_adapter_dir / "source_samples.json", {}) if prior_adapter_dir else {}
                    source_profile["pii_detection"] = _read_json(prior_adapter_dir / "pii_detection_report.json", {}) if prior_adapter_dir else {}
                    source_profile.update(_read_json(prior_adapter_dir / "source_reproducibility.json", {}) if prior_adapter_dir else {})
                    source_profile["source_system_identity"] = "MySQL"
                    source_profile["dataset_identity"] = dataset_key
                    print(f"[Stage 1 REUSED] Prior source profile reused; recovery starts at {recovery_stage}.", flush=True)
                elif not args.stage2_only:
                    try:
                        stage1 = run_stage1(dataset_key)
                        timings.append(_timing(_RUN_ID, "recover_discover", stage1.get("total_stage_time_seconds")))
                        source_profile = _read_json(run_dir / "profiling_summary.json", {})
                        source_profile["representative_rows"] = _read_json(run_dir / "source_samples.json", {})
                        source_profile["pii_detection"] = _read_json(run_dir / "pii_detection_report.json", {})
                        source_profile.update(_read_json(run_dir / "source_reproducibility.json", {}))
                        source_profile["source_system_identity"] = "MySQL"
                        source_profile["dataset_identity"] = dataset_key
                    except Exception as exc:
                        print(f"  [Stage 1 FAILED] {type(exc).__name__}: {exc}", flush=True)
                        failures.append(failure_record(_RUN_ID, "recover_discover", exc, configuration, dataset_key, "bigquery"))

                try:
                    if recovery_stage in {"stage3", "stage4", "stage5"} and prior_adapter_dir:
                        prior_stage2_dir = prior_adapter_dir / "stage2" / model_info["name"]
                        stage2_metrics = _read_json(prior_stage2_dir / "stage2_metrics.json", {})
                        mapping_records = _read_json(prior_stage2_dir / "ai_matching_report.json", {})
                        print(f"[Stage 2 REUSED] Prior mapping reused; recovery starts at {recovery_stage}.", flush=True)
                    else:
                        stage2_metrics = run_stage2(dataset_key, model_info)
                        timings.append(_timing(_RUN_ID, "analyse_recommend", stage2_metrics.get("total_stage_time_seconds")))
                        stage2_dir = run_dir / "stage2" / model_info["name"]
                        mapping_records = _read_json(stage2_dir / "ai_matching_report.json", {})
                    if hitl_retry_context:
                        retry_used["repair_actions_applied"] = _apply_approved_repair_plan(hitl_retry_context, run_dir, mapping_records)
                        if recovery_stage == "stage2":
                            stage2_metrics = _recompute_stage2_metrics(mapping_records, stage2_metrics)
                            retry_used["threshold_evaluated_after_repairs"] = True
                        (run_dir / "retry_context_used.json").write_text(json.dumps(retry_used, indent=2, default=str))
                    governance_run = prepare_automated_run(
                        run_directory=run_dir,
                        run_id=_RUN_ID,
                        source_system="MySQL",
                        target_platform="BigQuery",
                        dataset=dataset_key,
                        analytical_configuration=model_info,
                        source_profile=source_profile,
                        analysis_results={"stage2_metrics": stage2_metrics, "mapping_report": mapping_records},
                        mapping=mapping_records,
                    )
                    review_plan = write_execution_plan(governance_run)
                    execution_permitted = automated_execution_permitted(governance_run)
                    minimums = {"Accuracy": 0.85, "Precision": 0.85, "Recall": 0.85, "F1-score": 0.85}
                    if not all(isinstance(stage2_metrics.get(name), (int, float)) and float(stage2_metrics[name]) >= minimum for name, minimum in minimums.items()):
                        print("  [Stage 2 FAILED] Stage-specific schema-quality threshold was not met; later stages skipped.", flush=True)
                        execution_permitted = False
                        failures.append(failure_record(_RUN_ID, "analyse_plan_recommend", "Stage 2 schema-quality threshold was not met.", configuration, dataset_key, "bigquery"))
                except Exception as exc:
                    print(f"  [Stage 2/Planning FAILED] {type(exc).__name__}: {exc}", flush=True)
                    failures.append(failure_record(_RUN_ID, "analyse_plan_recommend", exc, configuration, dataset_key, "bigquery"))

                if execution_permitted and not failures and not args.skip_etl and not args.stage2_only and recovery_stage != "stage5":
                    try:
                        stage34 = run_stage3_4(dataset_key, review_plan)
                        stage34_time = stage34.get("etl", {}).get("total_etl_time_seconds", 0) + stage34.get("validation", {}).get("total_validation_time_seconds", 0)
                        timings.append(_timing(_RUN_ID, "transform_execute_validate", stage34_time))
                    except Exception as exc:
                        print(f"  [Stage 3/4 FAILED] {type(exc).__name__}: {exc}", flush=True)
                        failures.append(failure_record(_RUN_ID, "transform_execute_validate", exc, configuration, dataset_key, "bigquery"))
                    if not failures:
                        try:
                            stage5 = run_stage5(dataset_key, review_plan)
                            timings.append(_timing(_RUN_ID, "cutover_smoke_test", stage5.get("total_stage_time_seconds", 0)))
                        except Exception as exc:
                            print(f"  [Stage 5 FAILED] {type(exc).__name__}: {exc}", flush=True)
                            failures.append(failure_record(_RUN_ID, "cutover_smoke_test", exc, configuration, dataset_key, "bigquery"))
                elif execution_permitted and not failures and not args.skip_etl and not args.stage2_only and recovery_stage == "stage5":
                    try:
                        print("  [Stage 5 ONLY — Target Validation & Smoke Tests] Starting recovery validation...", flush=True)
                        stage5 = run_stage5(dataset_key, review_plan)
                        timings.append(_timing(_RUN_ID, "cutover_smoke_test", stage5.get("total_stage_time_seconds", 0)))
                    except Exception as exc:
                        print(f"  [Stage 5 FAILED] {type(exc).__name__}: {exc}", flush=True)
                        failures.append(failure_record(_RUN_ID, "cutover_smoke_test", exc, configuration, dataset_key, "bigquery"))

                shared = _load_shared(dataset_key)
                stage34 = stage34 or shared.get("stages", {}).get("stage3_4", {})
                stage5 = stage5 or shared.get("stages", {}).get("stage5", {})
                validation_results = stage34.get("validation", {}) if isinstance(stage34, dict) else {}
                execution_results = {"stage3_4": stage34, "stage5": stage5, "execution_permitted": execution_permitted}
                transformation_records = {
                    "configured_schema_transformations": "See the persisted analytical plan and platform stage results.",
                    "stage3_4": stage34.get("etl", {}) if isinstance(stage34, dict) else {},
                    "target_sample": stage34.get("etl", {}).get("target_samples") if isinstance(stage34, dict) else None,
                    "transformation_correctness": None,
                }
                if failures:
                    completion_status = "FAILED"
                elif execution_permitted and not args.skip_etl and not args.stage2_only:
                    completion_status = "COMPLETED"
                elif args.skip_etl or args.stage2_only:
                    completion_status = "PARTIAL"
                else:
                    completion_status = "PARTIAL"
                if governance_run and execution_permitted and not (args.skip_etl or args.stage2_only):
                    governance_run.record_execution(
                        transformation_records,
                        {"success": not failures, **execution_results},
                        validation_results,
                    )
                if governance_run:
                    summary = governance_run.context() | {"completion_status": completion_status, "failure_count": len(failures)}
                else:
                    summary = {"run_id": _RUN_ID, "dataset": dataset_key, "completion_status": completion_status, "failure_count": len(failures)}
                all_runs.append(summary)
                if failures:
                    print(f"  [run FAILED] {dataset_key} / {model_info['name']}: {len(failures)} failure(s)", flush=True)

    summary_dir = HERE / "results" / "framework_summaries"
    summary_dir.mkdir(parents=True, exist_ok=True)
    (summary_dir / "latest_sql_bigquery_invocation.json").write_text(json.dumps(all_runs, indent=2, default=str))
    try:
        import framework_analysis
        framework_analysis.generate_all(summary_dir)
    except Exception as exc:
        print(f"  [WARN] Framework summary plot generation failed: {exc}")
    failed_runs = sum(1 for run in all_runs if run.get("completion_status") == "FAILED")
    print(f"\nAutomated SQL evidence-and-validation experiment complete. "
          f"Failed runs: {failed_runs}/{len(all_runs)}. Summaries: {summary_dir}")
    return 1 if failed_runs else 0


if __name__ == "__main__":
    raise SystemExit(main())
