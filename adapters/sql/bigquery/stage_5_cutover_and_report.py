"""
=============================================================================
STAGE 5: CUTOVER & REPORT
=============================================================================
Framework Layer  : Tactical (Process Framework)
Framework Stage  : Stage 5 — Cutover & Report

Description      : Simulates the final cutover by running post-migration
                   smoke tests against the live BigQuery tables. Aggregates
                   all metrics from Stages 1-4 into a final academic
                   report in Markdown format. Progress bars are shown for
                   all smoke tests.
=============================================================================
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from datetime import datetime as _dt

from google.cloud import bigquery

# One run ID per invocation — generated at module load time.
# When invoked via run_pipeline.py the SQL_PIPELINE_RUN_ID env var overrides this
# so all stages share the same run ID and write to the same results file.
_RUN_ID = os.environ.get(
    "SQL_PIPELINE_RUN_ID",
    _dt.now().strftime("%Y%m%d_%H%M%S_") + str(int(__import__("time").time() * 1000) % 1000).zfill(3)
)
print(f"[run_id] {_RUN_ID}")

sys.path.insert(0, str(Path(__file__).resolve().parent))
from data_migration_governance.validation_status import VALIDATION_STATUS_RULE, calculate_validation_status
from config import (
    get_dataset_config, GCP_PROJECT_ID, BQ_LOCATION,
    validate_gcp_config,
)

try:
    from tqdm import tqdm
except ImportError:
    print("\nERROR: tqdm is not installed. Please install it with: pip install tqdm")
    class tqdm:
        def __init__(self, iterable, *args, **kwargs):
            self.iterable = iterable
        def __iter__(self):
            return iter(self.iterable)

# ─────────────────────────────────────────────────────────────────────────────
# SMOKE TESTS
# ─────────────────────────────────────────────────────────────────────────────
def run_smoke_tests(bq_client, cfg):
    bq_dataset = cfg["bq_dataset"]
    smoke_tests = cfg["smoke_tests"]
    results = []

    for test in smoke_tests:
        table_name = test["table"]
        bq_table_id = "{}.{}.{}".format(GCP_PROJECT_ID, bq_dataset, table_name)
        sql = test["sql"].format(bq_table=bq_table_id)
        try:
            query_job = bq_client.query(sql)
            rows = list(query_job.result())
            count = rows[0][0] if rows and len(rows[0]) > 0 else 0
            passed = (count > 0) if test["expect_gt_zero"] else (count == 0)
            status = "PASS" if passed else "FAIL"
            detail = "count={:,}".format(count)
            print("  [{:4s}] {:<50s} {}".format(status, test["description"][:50], detail))
            results.append({
                "test": test["description"],
                "table": table_name,
                "bq_table_id": bq_table_id,
                "sql": sql,
                "passed": passed,
                "detail": detail,
            })
        except Exception as e:
            print("  [FAIL] {:<50s} ERROR: {}".format(test["description"][:50], str(e)[:80]))
            results.append({
                "test": test["description"],
                "table": table_name,
                "bq_table_id": bq_table_id,
                "sql": sql,
                "passed": False,
                "detail": "ERROR: {}".format(e),
            })
    return results

# ─────────────────────────────────────────────────────────────────────────────
# REPORT GENERATOR
# ─────────────────────────────────────────────────────────────────────────────
# All 6 models in the order they appear in the Stage 2 menu
_ALL_MODELS = [
    ("MiniLM",       "all-MiniLM-L6-v2"),
    ("MPNet",        "all-mpnet-base-v2"),
    ("BGE",          "BAAI/bge-small-en-v1.5"),
    ("TF-IDF",       "tfidf-char-wb"),
    ("EditDistance", "levenshtein"),
    ("Jaccard",      "jaccard-token"),
]


def _load_shared_result(dataset_key: str, run_id: str = None) -> dict:
    """Load the shared sql_migration_results.json for the given run.
    If run_id is None, returns the most recently modified one."""
    import glob as _glob
    base = os.path.join("results", "SQL", dataset_key)
    if run_id:
        p = os.path.join(base, run_id, "sql_migration_results.json")
        if os.path.exists(p):
            try:
                return json.load(open(p))
            except Exception:
                pass
        return {}
    # Find most recent
    candidates = sorted(
        _glob.glob(os.path.join(base, "*", "sql_migration_results.json")),
        key=os.path.getmtime, reverse=True
    )
    for p in candidates:
        try:
            return json.load(open(p))
        except Exception:
            pass
    return {}


def _load_all_s2_metrics(dataset_key: str, run_id: str = None) -> list:
    """Return list of (model_name, model_id, metrics_dict) for all 6 models.
    Reads from the consolidated sql_migration_results.json (NoSQL pattern)."""
    shared = _load_shared_result(dataset_key, run_id)
    stage2 = shared.get("stages", {}).get("stage2", {})
    rows = []
    for name, mid in _ALL_MODELS:
        m = stage2.get(name, {})
        rows.append((name, mid, m))
    return rows


def _find_s2_metrics(dataset_key: str, run_id: str = None) -> dict:
    """Return the most recently run model's metrics (backwards compat)."""
    rows = _load_all_s2_metrics(dataset_key, run_id)
    for _, _, m in rows:
        if m:
            return m
    return {}


def generate_final_report(dataset_key, cfg, smoke_test_results, stage5_metrics):
    run_id      = stage5_metrics.get("run_id", _RUN_ID)
    output_dir  = os.path.join("results", "SQL", dataset_key, run_id)
    report_path = os.path.join(output_dir, "FINAL_ACADEMIC_REPORT.md")

    display_name = cfg["display_name"]
    db_name = cfg["db_name"]
    bq_dataset = cfg["bq_dataset"]

    # Load from consolidated single-file-per-run result (NoSQL pattern)
    shared       = _load_shared_result(dataset_key, run_id)
    stages       = shared.get("stages", {})
    s1_metrics   = stages.get("stage1", {})
    s3_4_metrics = stages.get("stage3_4", {})

    # Stage 2 metrics — all 6 models (from consolidated file)
    s2_all = _load_all_s2_metrics(dataset_key, run_id)
    s2_any = any(m for _, _, m in s2_all)
    # Best single-model metrics for the executive summary (first model with data)
    s2_best = next((m for _, _, m in s2_all if m), {})

    etl = s3_4_metrics.get("etl", {})
    val = s3_4_metrics.get("validation", {})

    smoke_table_rows = ""
    for r in smoke_test_results:
        status = "PASS" if r["passed"] else "FAIL"
        smoke_table_rows += "\n| {} | {} | {} |".format(r["test"], status, r["detail"])

    # Build Stage 2 comparison table
    s2_table_rows = ""
    for name, mid, m in s2_all:
        if not m:
            s2_table_rows += "\n| {} | {} | — | — | — | — | — | — |".format(name, mid)
            continue
        acc = m.get("Accuracy",  m.get("accuracy",  m.get("ai_matching_accuracy_pct", "—")))
        pre = m.get("Precision", m.get("precision", "—"))
        rec = m.get("Recall",    m.get("recall",    "—"))
        f1  = m.get("F1-score",  m.get("f1_score",  "—"))
        rt  = m.get("Runtime_s", m.get("runtime_seconds", "—"))
        mem = m.get("Memory_MB", m.get("memory_delta_mb", "—"))
        s2_table_rows += "\n| {} | {} | {} | {} | {} | {} | {} | {} |".format(
            name, mid, acc, pre, rec, f1, rt, mem)

    s2_section = ""
    if s2_any:
        s2_section = (
            "| Model | Model ID | Accuracy | Precision | Recall | F1-score "
            "| Runtime (s) | Memory (MB) |\n"
            "|---|---|---|---|---|---|---|---|{}"
        ).format(s2_table_rows)
    else:
        s2_section = "_Stage 2 metrics not found. Run `stage_2_schema_mapping_py314.py` first._"

    models_run = sum(1 for _, _, m in s2_all if m)

    report = """# Automated Data Migration Framework: Final Report

**Generated:** {generated}

---

## 1. Executive Summary

This report details the execution of the automated data migration framework for the **{display_name}** dataset. The five-stage pipeline demonstrates the framework's ability to discover, map, migrate, and validate a legacy MySQL database to a modern cloud data warehouse (Google BigQuery).

| Metric | Value |
|---|---|
| **Dataset** | {display_name} |
| **Source Schema** | `{db_name}` on MySQL 8.0 |
| **Target Schema** | `{bq_dataset}` on Google BigQuery |
| **Total Rows Migrated** | `{total_rows}` |
| **Models Evaluated (Stage 2)** | {models_run} |
| **Validation Pass Rate** | `{val_pass_rate}%` |
| **Smoke Test Pass Rate** | `{smoke_pass_rate}%` |

---

## 2. Stage-by-Stage Metrics

### Stage 1: Discover & Profile
- **Tables Profiled:** `{s1_tables}`
- **Rows Scanned:** `{s1_rows}`
- **PII Columns Flagged:** `{s1_pii}`
- **Time Taken:** `{s1_time}` seconds

### Stage 2: Map & Design — All Model Comparison

{s2_section}

### Stage 3 & 4: ELT Pipeline & Validation
- **Tables Processed:** `{etl_tables}`
- **Total Rows Migrated:** `{total_rows}`
- **ELT Time:** `{etl_time}` seconds
- **Validation Checks Run:** `{val_checks}`
- **Checks Passed:** `{val_passed}`
- **Pass Rate:** `{val_pass_rate}%`

### Stage 5: Cutover & Report
- **Smoke Tests Run:** `{smoke_total}`
- **Tests Passed:** `{smoke_passed}`
- **Pass Rate:** `{smoke_pass_rate}%`
- **Time Taken:** `{s5_time}` seconds

---

## 3. Post-Migration Smoke Test Results

| Test Description | Status | Detail |
|---|---|---|{smoke_rows}

---

*This report was automatically generated by the Stage 5 module of the framework.*
""".format(
        generated=datetime.now().strftime("%Y-%m-%d %H:%M:%S UTC"),
        display_name=display_name,
        db_name=db_name,
        bq_dataset=bq_dataset,
        total_rows="{:,}".format(etl.get("total_rows_migrated", 0)),
        models_run=models_run,
        val_pass_rate=val.get("pass_rate_pct", "N/A"),
        smoke_pass_rate=stage5_metrics["smoke_test_pass_rate_pct"],
        s1_tables=s1_metrics.get("total_tables_profiled", "N/A"),
        s1_rows=s1_metrics.get("total_rows_scanned", "N/A"),
        s1_pii=s1_metrics.get("total_pii_columns_flagged", "N/A"),
        s1_time=s1_metrics.get("total_stage_time_seconds", "N/A"),
        s2_section=s2_section,
        etl_tables=etl.get("tables_processed", "N/A"),
        etl_time=etl.get("total_etl_time_seconds", "N/A"),
        val_checks=val.get("total_checks_run", "N/A"),
        val_passed=val.get("checks_passed", "N/A"),
        s5_time=stage5_metrics["total_stage_time_seconds"],
        smoke_total=stage5_metrics["total_smoke_tests"],
        smoke_passed=stage5_metrics["smoke_tests_passed"],
        smoke_rows=smoke_table_rows,
    )

    with open(report_path, "w", encoding="utf-8") as f:
        f.write(report)
    return report_path

# ─────────────────────────────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="Stage 5: Cutover & Report")
    parser.add_argument(
        "--dataset", required=True,
        choices=["chicago_taxi", "stats19", "nhs_pca", "companies_house"],
        help="Dataset to finalize.",
    )
    parser.add_argument("--review-plan", default=os.environ.get("MIGRATION_REVIEW_PLAN"), help="Optional persisted analytical plan for run traceability.")
    args = parser.parse_args()

    validate_gcp_config()
    cfg = get_dataset_config(args.dataset)
    display_name = cfg["display_name"]
    bq_dataset = cfg["bq_dataset"]
    output_dir = os.path.join("results", "SQL", args.dataset, _RUN_ID)
    os.makedirs(output_dir, exist_ok=True)

    print("=" * 70)
    print("STAGE 5: CUTOVER & REPORT")
    print("  Dataset : {}".format(display_name))
    print("  Target  : BigQuery -> {}.{}".format(GCP_PROJECT_ID, bq_dataset))
    print("  Outputs : ./{}".format(output_dir))
    print("=" * 70)

    stage_start = time.time()
    bq_client = bigquery.Client(project=GCP_PROJECT_ID, location=BQ_LOCATION)

    print("\n[1/2] Running post-migration smoke tests...")
    smoke_test_results = run_smoke_tests(bq_client, cfg)
    total_smoke_tests = len(smoke_test_results)
    smoke_tests_passed = sum(1 for r in smoke_test_results if r["passed"])
    smoke_pass_rate = round((smoke_tests_passed / total_smoke_tests) * 100, 1) if total_smoke_tests > 0 else 0.0

    total_time = round(time.time() - stage_start, 2)

    stage5_aggregation = calculate_validation_status(
        [{"id": "smoke: {}".format(result.get("description", result.get("test", "smoke test"))), "passed": result["passed"], "mandatory": True, "effect": "FAILED", "detail": result.get("detail", "")} for result in smoke_test_results],
        execution_succeeded=True,
    )
    stage5_metrics = {
        "run_id": _RUN_ID,
        "stage": "5 - Cutover & Report",
        "dataset": display_name,
        "total_smoke_tests": total_smoke_tests,
        "smoke_tests_passed": smoke_tests_passed,
        "smoke_test_pass_rate_pct": smoke_pass_rate,
        "total_stage_time_seconds": total_time,
        "smoke_test_results": smoke_test_results,
        "validation_status": stage5_aggregation["status"],
        "validation_status_rule": VALIDATION_STATUS_RULE,
        "checks": stage5_aggregation["checks"],
    }

    # ── Merge into shared single-file-per-run result ───────────────────────────
    # One file per run: results/SQL/<dataset>/<run_id>/sql_migration_results.json
    shared_path = os.path.join(output_dir, "sql_migration_results.json")
    try:
        shared = json.loads(open(shared_path).read()) if os.path.exists(shared_path) else {}
    except Exception:
        shared = {}
    shared.setdefault("run_id", _RUN_ID)
    shared.setdefault("dataset", args.dataset)
    shared.setdefault("display_name", display_name)
    shared.setdefault("target", "bigquery")
    shared.setdefault("stages", {})
    shared["stages"]["stage5"] = stage5_metrics
    with open(shared_path, "w") as f:
        json.dump(shared, f, indent=2)
    print("  Shared result  : {}".format(shared_path))

    print("\n[2/2] Generating final academic report...")
    report_path = generate_final_report(args.dataset, cfg, smoke_test_results, stage5_metrics)

    print("\n" + "=" * 70)
    print("STAGE 5 COMPLETE")
    print("  Smoke Test Pass Rate: {}% ({}/{} passed)".format(
        smoke_pass_rate, smoke_tests_passed, total_smoke_tests))
    print("  Total time: {:.1f} seconds".format(total_time))
    print("  Results file: {}  (all stages for this run)".format(shared_path))
    print("\n  Final report saved to: {}".format(report_path))
    print("=" * 70)


if __name__ == "__main__":
    main()