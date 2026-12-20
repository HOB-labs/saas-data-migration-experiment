from data_migration_governance.validation_status import VALIDATION_STATUS_RULE, calculate_validation_status
"""
=============================================================================
STAGE 5: CUTOVER & FINAL REPORT  — MySQL → Snowflake
=============================================================================
Usage:
    python3 stage_5_cutover_and_report.py --dataset chicago_taxi
    python3 stage_5_cutover_and_report.py --dataset stats19
    python3 stage_5_cutover_and_report.py --dataset nhs_pca
    python3 stage_5_cutover_and_report.py --dataset companies_house
=============================================================================
"""

import argparse
import glob
import json
import os
import sys
import time
from datetime import datetime, datetime as _dt, timezone
from pathlib import Path

import snowflake.connector

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, str(Path(__file__).resolve().parent))

# One run ID per invocation — generated at module load time.
# When invoked via run_pipeline.py the SQL_PIPELINE_RUN_ID env var overrides this
# so all stages share the same run ID and write to the same results file.
_RUN_ID = os.environ.get(
    "SQL_PIPELINE_RUN_ID",
    _dt.now().strftime("%Y%m%d_%H%M%S_") + str(int(__import__("time").time() * 1000) % 1000).zfill(3)
)
print(f"[run_id] {_RUN_ID}")

from config import (
    get_dataset_config, validate_sf_config, snowflake_connection_parameters,
    SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD,
    SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE, SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA,
)


# =============================================================================
# CONSTANTS
# =============================================================================

# All six similarity models supported by Stage 2 — used when building the
# academic report table so every model row appears even if not yet run.
_ALL_MODELS = [
    ("MiniLM",       "all-MiniLM-L6-v2"),
    ("MPNet",        "all-mpnet-base-v2"),
    ("BGE",          "BAAI/bge-small-en-v1.5"),
    ("TF-IDF",       "tfidf-char-wb"),
    ("EditDistance", "levenshtein"),
    ("Jaccard",      "jaccard-token"),
]


# =============================================================================
# HELPERS
# =============================================================================

def _load_shared_result(dataset_key: str, run_id: str = None) -> dict:
    """Load the shared sql_migration_results.json for the given run.
    If run_id is None, returns the most recently modified one."""
    base = Path("results") / "SQL" / dataset_key
    if run_id:
        p = base / run_id / "sql_migration_results.json"
        if p.exists():
            try:
                return json.loads(p.read_text())
            except Exception:
                pass
        return {}
    # Find most recent
    candidates = sorted(
        base.glob("*/sql_migration_results.json"),
        key=lambda p: p.stat().st_mtime, reverse=True
    )
    for p in candidates:
        try:
            return json.loads(p.read_text())
        except Exception:
            pass
    return {}


def _load_all_s2_metrics(dataset_key: str, run_id: str = None) -> list:
    """Return a list of (model_name, model_id, metrics_dict) for every model.
    Reads from the consolidated sql_migration_results.json (NoSQL pattern)."""
    shared = _load_shared_result(dataset_key, run_id)
    stage2 = shared.get("stages", {}).get("stage2", {})
    rows = []
    for name, mid in _ALL_MODELS:
        m = stage2.get(name, {})
        rows.append((name, mid, m))
    return rows


def generate_final_report(dataset_key: str, cfg: dict,
                           smoke_results: list, stage5_metrics: dict,
                           output_dir: Path) -> Path:
    """Generate a Markdown academic report summarising all 5 stages."""
    run_id      = stage5_metrics.get("run_id", _RUN_ID)
    shared      = _load_shared_result(dataset_key, run_id)
    stages      = shared.get("stages", {})
    s34_metrics = stages.get("stage3_4", {})
    s2_all      = _load_all_s2_metrics(dataset_key, run_id)

    # Determine whether any Stage 2 results exist
    s2_any = any(m for _, _, m in s2_all)

    total_smoke = len(smoke_results)
    passed_smoke = sum(1 for r in smoke_results if r["passed"])
    smoke_rate = round((passed_smoke / total_smoke) * 100, 1) if total_smoke else 0.0

    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    lines = [
        "# Migration Report — {}".format(cfg.get("display_name", dataset_key)),
        "",
        "> **Generated:** {}  ".format(now),
        "> **Source:** MySQL (`{}`)  ".format(cfg.get("db_name", "")),
        "> **Target:** Snowflake (`{}.{}.{}_*`)".format(
            SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA, dataset_key.upper()),
        "",
        "---",
        "",
        "## Stage 2 — AI Schema Mapping",
        "",
    ]

    if s2_any:
        lines += [
            "| Model | Model ID | Accuracy | Precision | Recall | F1-score "
            "| Runtime (s) | Memory (MB) |",
            "|---|---|---|---|---|---|---|---|",
        ]
        for name, mid, m in s2_all:
            if not m:
                lines.append("| {} | {} | — | — | — | — | — | — |".format(name, mid))
                continue
            acc = m.get("Accuracy",      m.get("accuracy",      m.get("ai_matching_accuracy_pct", "—")))
            pre = m.get("Precision",     m.get("precision",     "—"))
            rec = m.get("Recall",        m.get("recall",        "—"))
            f1  = m.get("F1-score",      m.get("f1_score",      "—"))
            rt  = m.get("Runtime_s",     m.get("runtime_seconds", "—"))
            mem = m.get("Memory_MB",     m.get("memory_delta_mb", "—"))
            lines.append("| {} | {} | {} | {} | {} | {} | {} | {} |".format(
                name, mid, acc, pre, rec, f1, rt, mem))
        lines.append("")
    else:
        lines += [
            "_Stage 2 metrics not found. Run `stage_2_schema_mapping_py314.py` first._",
            "",
        ]

    lines += [
        "## Stage 3 & 4 — ELT Pipeline + Validation",
        "",
    ]

    if s34_metrics:
        etl = s34_metrics.get("etl", {})
        val = s34_metrics.get("validation", {})
        lines += [
            "| Metric | Value |",
            "|---|---|",
            "| Tables processed | {} |".format(etl.get("tables_processed", "N/A")),
            "| Total rows migrated | {:,} |".format(etl.get("total_rows_migrated", 0)),
            "| ELT time (s) | {} |".format(etl.get("total_etl_time_seconds", "N/A")),
            "| Validation checks | {} |".format(val.get("total_checks_run", "N/A")),
            "| Checks passed | {} |".format(val.get("checks_passed", "N/A")),
            "| Pass rate | {}% |".format(val.get("pass_rate_pct", "N/A")),
            "",
        ]
    else:
        lines += [
            "_Stage 3 & 4 metrics not found. Run `stage_3_4_etl_and_validate.py` first._",
            "",
        ]

    lines += [
        "## Stage 5 — Smoke Tests",
        "",
        "**Pass Rate: {}% ({}/{} passed)**".format(smoke_rate, passed_smoke, total_smoke),
        "",
        "| Test | Result | Detail |",
        "|---|---|---|",
    ]
    for r in smoke_results:
        icon = "PASS" if r["passed"] else "FAIL"
        lines.append("| {} | {} | {} |".format(
            r["description"], icon, r["detail"]))

    lines += [
        "",
        "---",
        "",
        "## Summary",
        "",
        "| Stage | Status |",
        "|---|---|",
        "| Stage 1 — Discovery & Profiling | Complete |",
        "| Stage 2 — AI Schema Mapping | {} |".format(
            "Complete ({} model(s) run)".format(sum(1 for _, _, m in s2_all if m))
            if s2_any else "Not run"),
        "| Stage 3 & 4 — ELT + Validation | {} |".format(
            "Complete" if s34_metrics else "Not run"),
        "| Stage 5 — Smoke Tests | {}% pass rate |".format(smoke_rate),
        "",
        "_Report generated by the Unified Schema Migration Pipeline._",
    ]

    report_path = output_dir / "FINAL_ACADEMIC_REPORT.md"
    report_path.write_text("\n".join(lines))
    return report_path


# =============================================================================
# HELPERS — Snowflake connection & smoke tests
# =============================================================================

def _sf_connect():
    """Open and return a Snowflake connection using settings from config."""
    return snowflake.connector.connect(**snowflake_connection_parameters())


def run_smoke_tests(sf_conn, cfg: dict, dataset_key: str) -> list:
    """Execute the smoke tests defined in cfg['smoke_tests'] against Snowflake.

    Returns a list of result dicts with keys: description, passed, detail.
    """
    smoke_tests = cfg.get("smoke_tests", [])
    results = []
    for test in smoke_tests:
        sf_table = "{}.{}.{}_{}".format(
            SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA,
            dataset_key.upper(), test["table"].upper()
        )
        sql = test["sql"].replace("{sf_table}", sf_table)
        desc = test["description"]
        try:
            with sf_conn.cursor() as cur:
                cur.execute(sql)
                res = cur.fetchone()[0]
            if test.get("expect_gt_zero"):
                passed = res > 0
            else:
                passed = res == 0
            results.append({"description": desc, "passed": passed,
                             "detail": "Result: {:,}".format(res)})
        except Exception as exc:
            results.append({"description": desc, "passed": False,
                             "detail": "ERROR: {}".format(str(exc)[:120])})
    return results


# =============================================================================
# MAIN
# =============================================================================

def main():
    parser = argparse.ArgumentParser(
        description="Stage 5: Cutover & Final Report (MySQL → Snowflake)")
    parser.add_argument("--dataset", required=True,
        choices=["chicago_taxi", "stats19", "nhs_pca", "companies_house"])
    parser.add_argument("--review-plan", default=os.environ.get("MIGRATION_REVIEW_PLAN"), help="Optional persisted analytical plan for run traceability.")
    args = parser.parse_args()

    validate_sf_config()
    cfg = get_dataset_config(args.dataset)
    dataset_key  = args.dataset
    display_name = cfg["display_name"]

    output_dir = Path("results") / "SQL" / dataset_key / _RUN_ID
    output_dir.mkdir(parents=True, exist_ok=True)

    print("\n" + "=" * 70)
    print("STAGE 5: CUTOVER & REPORT")
    print("  Dataset : {}".format(display_name))
    print("  Target  : Snowflake -> {}.{}.{}_*".format(
        SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA, dataset_key.upper()))
    print("  Outputs : ./{}".format(output_dir))
    print("=" * 70)

    t0 = time.time()

    # ── Connect to Snowflake ───────────────────────────────────────────────
    sf_conn = _sf_connect()

    # ── Smoke tests ────────────────────────────────────────────────────────
    print("\n[1/2] Running post-migration smoke tests...")
    smoke_results = run_smoke_tests(sf_conn, cfg, dataset_key)
    for r in smoke_results:
        status = "PASS" if r["passed"] else "FAIL"
        print("  [{}] {:<50s} {}".format(status, r["description"][:50], r["detail"]))

    sf_conn.close()

    total_smoke  = len(smoke_results)
    passed_smoke = sum(1 for r in smoke_results if r["passed"])
    smoke_rate   = round((passed_smoke / total_smoke) * 100, 1) if total_smoke else 0.0

    # ── Merge into shared single-file-per-run result ───────────────────────────
    # One file per run: results/SQL/<dataset>/<run_id>/sql_migration_results.json
    shared_path = output_dir / "sql_migration_results.json"
    try:
        shared = json.loads(shared_path.read_text()) if shared_path.exists() else {}
    except Exception:
        shared = {}
    shared.setdefault("run_id", _RUN_ID)
    shared.setdefault("dataset", dataset_key)
    shared.setdefault("display_name", display_name)
    shared.setdefault("target", "snowflake")
    shared.setdefault("stages", {})
    stage5_aggregation = calculate_validation_status(
        [{"id": "smoke: {}".format(result["description"]), "passed": result["passed"], "mandatory": True, "effect": "FAILED", "detail": result.get("detail", "")} for result in smoke_results],
        execution_succeeded=True,
    )
    stage5_metrics_full = {
        "run_id": _RUN_ID,
        "smoke_pass_rate_pct": smoke_rate,
        "smoke_passed": passed_smoke,
        "smoke_total": total_smoke,
        "smoke_test_results": smoke_results,
        "validation_status": stage5_aggregation["status"],
        "validation_status_rule": VALIDATION_STATUS_RULE,
        "checks": stage5_aggregation["checks"],
    }
    shared["stages"]["stage5"] = stage5_metrics_full
    with open(shared_path, "w") as f:
        json.dump(shared, f, indent=2)
    print("  Shared result  : {}".format(shared_path))

    # ── Generate report ────────────────────────────────────────────────────
    print("\n[2/2] Generating final academic report...")
    stage5_metrics = {"run_id": _RUN_ID,
                      "smoke_pass_rate_pct": smoke_rate,
                      "smoke_passed": passed_smoke,
                      "smoke_total": total_smoke}
    report_path = generate_final_report(
        dataset_key, cfg, smoke_results, stage5_metrics, output_dir)

    elapsed = round(time.time() - t0, 2)
    print("\n" + "=" * 70)
    print("STAGE 5 COMPLETE")
    print("  Smoke Test Pass Rate: {}% ({}/{} passed)".format(
        smoke_rate, passed_smoke, total_smoke))
    print("  Total time: {}s".format(elapsed))
    print("  Results file: {}  (all stages for this run)".format(shared_path))
    print("\n  Final report saved to: {}".format(report_path))
    print("=" * 70)


if __name__ == "__main__":
    main()
