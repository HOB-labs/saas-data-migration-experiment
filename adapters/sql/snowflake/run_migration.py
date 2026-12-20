"""
=============================================================================
SNOWFLAKE MIGRATION — Unified Multi-Model Pipeline
=============================================================================
Description: A complete 5-stage automated data migration framework from
             MySQL to Snowflake.

Stages:
  1. Discover & Profile
  2. AI Schema Matching — MiniLM / MPNet / BGE (user-selectable)
  3. ELT Pipeline (Extract, Transform, Load via write_pandas)
  4. Validation (Data Quality Checks)
  5. Cutover & Report

Model Selection
---------------
  At runtime the user is presented with a numbered menu:
    1. MiniLM  — all-MiniLM-L6-v2
    2. MPNet   — all-mpnet-base-v2
    3. BGE     — BAAI/bge-small-en-v1.5
    4. Run All Models

All models use the same:
  - Cosine similarity (sentence_transformers util.cos_sim)
  - Ground truth from config.py
  - Datasets, pipeline, and thresholds

Results are saved under:
  results/<ModelName>/SQL/<dataset>_snowflake_migration_results.md
  results/<ModelName>/SQL/<dataset>_stage2_metrics.json
=============================================================================
"""

import argparse
import json
import os
import re
import sys
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine
import snowflake.connector
snowflake.connector.paramstyle = "qmark"  # Use ? placeholders; avoids % in data values being misinterpreted

# Add shared module path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import (
    get_dataset_config, validate_sf_config, snowflake_connection_parameters, DB_CONFIG,
    SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD,
    SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE, SNOWFLAKE_DATABASE,
)
from shared_models import (
    get_model_choice,
    run_bert_schema_mapping_with_metrics,
    evaluate_matches,
    get_model_results_dir,
)

RESULTS_DIR = Path("results")
RESULTS_DIR.mkdir(exist_ok=True)


# ─────────────────────────────────────────────────────────────────────────────
# Name normalisation (identical to SQL-to-BigQuery and shared_models)
# ─────────────────────────────────────────────────────────────────────────────
STOP_WORDS = ["of", "the", "at", "in", "on", "a", "an", "and", "or", "for", "to", "from", "with", "by"]

def normalize_name(name: str) -> str:
    name = name.lower()
    name = name.replace("_", " ").replace("-", " ")
    name = re.sub(r"[^a-z0-9 ]", "", name)
    words = [w for w in name.split() if w not in STOP_WORDS]
    return " ".join(words)


# ─────────────────────────────────────────────────────────────────────────────
# STAGE 1: DISCOVER & PROFILE
# ─────────────────────────────────────────────────────────────────────────────
def _detect_pii(df, pii_rules):
    flagged = []
    for col in df.columns:
        col_lower = col.lower()
        for rule_name, rule_def in pii_rules.items():
            if any(kw in col_lower for kw in rule_def.get("keywords", [])):
                flagged.append({"column": col, "rule": rule_name, "type": "keyword"})
                continue
            if "regex" in rule_def:
                sample = df[col].dropna().astype(str).head(100)
                if any(sample.str.contains(rule_def["regex"], regex=True)):
                    flagged.append({"column": col, "rule": rule_name, "type": "regex"})
    return flagged


def run_stage_1(mysql_engine, cfg):
    print("\n" + "=" * 70)
    print("STAGE 1: DISCOVER & PROFILE")
    print("=" * 70)
    start_time = time.time()

    schema_map = cfg["schema_map"]
    pii_rules  = cfg.get("pii_rules", {})

    metrics = {
        "total_tables_profiled":     len(schema_map),
        "total_rows_scanned":        0,
        "total_pii_columns_flagged": 0,
        "tables":                    {},
    }

    for table_name in schema_map.keys():
        print(f"Profiling table: {table_name}...")
        query = f"SELECT * FROM `{table_name}` LIMIT 10000"
        try:
            df = pd.read_sql(query, mysql_engine)
        except Exception as e:
            print(f"  Error reading {table_name}: {e}")
            continue

        row_count = pd.read_sql(
            f"SELECT COUNT(*) as cnt FROM `{table_name}`", mysql_engine
        ).iloc[0]["cnt"]
        metrics["total_rows_scanned"] += row_count

        pii_flags = _detect_pii(df, pii_rules)
        metrics["total_pii_columns_flagged"] += len(pii_flags)

        metrics["tables"][table_name] = {
            "row_count":    int(row_count),
            "column_count": len(df.columns),
            "pii_flags":    pii_flags,
        }
        print(f"  Rows: {row_count:,} | Columns: {len(df.columns)} | PII Flags: {len(pii_flags)}")

    metrics["total_stage_time_seconds"] = round(time.time() - start_time, 2)
    return metrics


# ─────────────────────────────────────────────────────────────────────────────
# STAGE 2: AI SCHEMA MATCHING — model-aware
# ─────────────────────────────────────────────────────────────────────────────
def run_stage_2(cfg, model_info: dict) -> dict:
    print("\n" + "=" * 70)
    print(f"STAGE 2: AI SCHEMA MATCHING — {model_info['name']} ({model_info['id']})")
    print("=" * 70)
    start_time = time.time()

    schema_map = cfg["schema_map"]
    ai_targets = cfg.get("ai_matching_targets", {})

    metrics = {
        "model":                    model_info["name"],
        "model_id":                 model_info["id"],
        "total_columns_matched":    0,
        "ai_correct_suggestions":   0,
        "ai_matching_accuracy_pct": 0.0,
        "matches":                  {},
    }

    total_runtime = 0.0
    total_memory  = 0.0
    y_true_all    = []
    y_pred_all    = []

    for table_name, mapping in schema_map.items():
        targets = ai_targets.get(table_name, [])
        if not targets:
            continue

        src_cols      = list(mapping.keys())
        norm_src_cols = [normalize_name(c) for c in src_cols]
        norm_tgt_cols = [normalize_name(c) for c in targets]

        # ── Unified cosine similarity via shared_models ──────────────────────
        mapped, runtime, memory_usage = run_bert_schema_mapping_with_metrics(
            src_cols, targets, norm_src_cols, norm_tgt_cols, model_info
        )
        total_runtime += runtime
        total_memory  += memory_usage

        table_matches = []
        for src_col in src_cols:
            tgt_col    = mapping[src_col][0]   # ground truth
            best_match = mapped[src_col]["target_col"]
            confidence = mapped[src_col]["confidence"]

            metrics["total_columns_matched"] += 1
            is_correct = (best_match == tgt_col)
            if is_correct:
                metrics["ai_correct_suggestions"] += 1

            y_true_all.append(tgt_col)
            y_pred_all.append(best_match)

            table_matches.append({
                "source_column":   src_col,
                "suggested_target": best_match,
                "actual_target":   tgt_col,
                "is_correct":      is_correct,
                "confidence":      round(confidence * 100, 2),
            })

        metrics["matches"][table_name] = table_matches

    if metrics["total_columns_matched"] > 0:
        metrics["ai_matching_accuracy_pct"] = round(
            (metrics["ai_correct_suggestions"] / metrics["total_columns_matched"]) * 100, 1
        )

    # ── Evaluation metrics ───────────────────────────────────────────────────
    eval_metrics = evaluate_matches(y_true_all, y_pred_all)
    metrics.update({
        "Accuracy":  eval_metrics["Accuracy"],
        "Precision": eval_metrics["Precision"],
        "Recall":    eval_metrics["Recall"],
        "F1-score":  eval_metrics["F1-score"],
        "Runtime_s": round(total_runtime, 4),
        "Memory_MB": round(total_memory, 2),
    })

    print(f"  Columns Matched  : {metrics['total_columns_matched']}")
    print(f"  Correct          : {metrics['ai_correct_suggestions']}")
    print(f"  Accuracy         : {metrics['ai_matching_accuracy_pct']}%")
    print(f"  Precision        : {metrics['Precision']}")
    print(f"  Recall           : {metrics['Recall']}")
    print(f"  F1-score         : {metrics['F1-score']}")
    print(f"  Runtime          : {metrics['Runtime_s']}s")
    print(f"  Memory           : {metrics['Memory_MB']} MB")

    metrics["total_stage_time_seconds"] = round(time.time() - start_time, 2)
    return metrics


# ─────────────────────────────────────────────────────────────────────────────
# STAGE 3: ELT PIPELINE
# ─────────────────────────────────────────────────────────────────────────────
def _apply_transform(series, transform_fn):
    if transform_fn == "identity":
        return series
    elif transform_fn == "upper_case":
        return series.astype(str).str.upper()
    elif transform_fn == "to_int":
        return pd.to_numeric(series, errors="coerce").fillna(0).astype(int)
    elif transform_fn == "to_float":
        return pd.to_numeric(series, errors="coerce").fillna(0.0).astype(float)
    elif transform_fn == "parse_date":
        return pd.to_datetime(series, dayfirst=True, errors="coerce").dt.strftime("%Y-%m-%d")
    elif transform_fn == "parse_datetime":
        return pd.to_datetime(series, dayfirst=True, errors="coerce").dt.strftime("%Y-%m-%d %H:%M:%S")
    return series


def run_stage_3(mysql_engine, sf_conn, cfg):
    print("\n" + "=" * 70)
    print("STAGE 3: ELT PIPELINE (MySQL -> Snowflake)")
    print("=" * 70)
    start_time = time.time()

    schema_map   = cfg["schema_map"]
    sf_schema    = cfg["sf_schema"]

    with sf_conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {sf_schema}")
        cur.execute(f"USE SCHEMA {sf_schema}")

    metrics    = {"total_rows_migrated": 0, "tables": {}}
    CHUNK_SIZE = 100_000

    SF_TYPE_MAP = {
        "STRING":    "VARCHAR",
        "INTEGER":   "NUMBER(38,0)",
        "FLOAT":     "FLOAT",
        "DATE":      "VARCHAR(10)",
        "TIMESTAMP": "VARCHAR(26)",
    }

    for table_name, mapping in schema_map.items():
        print(f"Migrating table: {table_name}...")
        table_start      = time.time()
        sf_table_name    = table_name.upper()
        sf_schema_upper  = sf_schema.upper()
        full_table       = f"{sf_schema_upper}.{sf_table_name}"

        col_defs = ", ".join(
            f"{tgt_col} {SF_TYPE_MAP.get(tgt_type, 'VARCHAR')}"
            for src_col, (tgt_col, tgt_type, _) in mapping.items()
        )
        with sf_conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {full_table}")
            cur.execute(f"CREATE TABLE {full_table} ({col_defs})")

        tgt_cols  = [tgt_col for _, (tgt_col, _, _) in mapping.items()]
        col_list  = ", ".join(tgt_cols)
        # Use ? (qmark) placeholders — paramstyle is set to 'qmark' globally above.
        # This avoids % characters in data values (e.g. SIC descriptions) being
        # misinterpreted as pyformat specifiers, causing 'not enough arguments'.
        placeholders = ", ".join(["?"] * len(tgt_cols))
        insert_sql   = f"INSERT INTO {full_table} ({col_list}) VALUES ({placeholders})"

        total_rows = pd.read_sql(
            f"SELECT COUNT(*) as cnt FROM `{table_name}`", mysql_engine
        ).iloc[0]["cnt"]

        chunks        = pd.read_sql(f"SELECT * FROM `{table_name}`", mysql_engine, chunksize=CHUNK_SIZE)
        rows_migrated = 0

        for chunk in chunks:
            df_transformed = pd.DataFrame()
            for src_col, (tgt_col, tgt_type, transform_fn) in mapping.items():
                if src_col in chunk.columns:
                    df_transformed[tgt_col] = _apply_transform(chunk[src_col], transform_fn)

            rows = [
                tuple(None if (v != v or v is pd.NaT) else v for v in row)
                for row in df_transformed.itertuples(index=False, name=None)
            ]
            with sf_conn.cursor() as cur:
                cur.executemany(insert_sql, rows)

            rows_migrated += len(rows)
            print(f"  Loaded {rows_migrated:,} / {total_rows:,} rows...")

        metrics["tables"][table_name] = {
            "rows_migrated": rows_migrated,
            "time_seconds":  round(time.time() - table_start, 2),
        }
        metrics["total_rows_migrated"] += rows_migrated
        print(f"  Completed {table_name}: {rows_migrated:,} rows in "
              f"{metrics['tables'][table_name]['time_seconds']}s")

    metrics["total_etl_time_seconds"] = round(time.time() - start_time, 2)
    return metrics


# ─────────────────────────────────────────────────────────────────────────────
# STAGE 4: VALIDATION
# ─────────────────────────────────────────────────────────────────────────────
def run_stage_4(sf_conn, cfg):
    print("\n" + "=" * 70)
    print("STAGE 4: VALIDATION")
    print("=" * 70)
    start_time = time.time()

    sf_schema      = cfg["sf_schema"].upper()
    pks            = cfg.get("primary_keys", {})
    not_nulls      = cfg.get("not_null_checks", {})
    business_rules = cfg.get("business_rules", [])

    metrics = {
        "total_checks_run": 0,
        "checks_passed":    0,
        "pass_rate_pct":    0.0,
        "results":          [],
    }

    def _run_check(desc, sql, expect_zero):
        metrics["total_checks_run"] += 1
        try:
            with sf_conn.cursor() as cur:
                cur.execute(sql)
                res = cur.fetchone()[0]
            passed = (res == 0) if expect_zero else (res > 0)
            status = "PASS" if passed else "FAIL"
            if passed:
                metrics["checks_passed"] += 1
            metrics["results"].append({"check": desc, "status": status, "violations": res})
            print(f"  [{status}] {desc} (Violations/Count: {res})")
        except Exception as e:
            metrics["results"].append({"check": desc, "status": "ERROR", "error": str(e)})
            print(f"  [ERROR] {desc}: {e}")

    for table, pk in pks.items():
        if pk:
            sf_table = f"{sf_schema}.{table.upper()}"
            _run_check(
                f"PK Uniqueness: {table}.{pk}",
                f"SELECT COUNT(*) FROM (SELECT {pk} FROM {sf_table} GROUP BY {pk} HAVING COUNT(*) > 1)",
                expect_zero=True,
            )

    for table, cols in not_nulls.items():
        sf_table = f"{sf_schema}.{table.upper()}"
        for col in cols:
            _run_check(
                f"Not Null: {table}.{col}",
                f"SELECT COUNT(*) FROM {sf_table} WHERE {col} IS NULL",
                expect_zero=True,
            )

    for rule in business_rules:
        sf_table = f"{sf_schema}.{rule['table'].upper()}"
        _run_check(
            f"Business Rule: {rule['description']}",
            rule["sql"].format(sf_table=sf_table),
            expect_zero=rule["expect_zero"],
        )

    if metrics["total_checks_run"] > 0:
        metrics["pass_rate_pct"] = round(
            (metrics["checks_passed"] / metrics["total_checks_run"]) * 100, 1
        )

    metrics["total_validation_time_seconds"] = round(time.time() - start_time, 2)
    return metrics


# ─────────────────────────────────────────────────────────────────────────────
# STAGE 5: CUTOVER & REPORT
# ─────────────────────────────────────────────────────────────────────────────
def run_stage_5(sf_conn, cfg, s1, s2, s3, s4, model_info: dict, output_dir: Path):
    print("\n" + "=" * 70)
    print("STAGE 5: CUTOVER & REPORT")
    print("=" * 70)
    start_time = time.time()

    sf_schema   = cfg["sf_schema"].upper()
    smoke_tests = cfg.get("smoke_tests", [])

    metrics = {
        "total_smoke_tests":       len(smoke_tests),
        "smoke_tests_passed":      0,
        "smoke_test_pass_rate_pct": 0.0,
        "results":                 [],
    }

    print("Running Smoke Tests...")
    for test in smoke_tests:
        sf_table = f"{sf_schema}.{test['table'].upper()}"
        desc     = test["description"]
        sql      = test["sql"].format(sf_table=sf_table)

        try:
            with sf_conn.cursor() as cur:
                cur.execute(sql)
                res = cur.fetchone()[0]
            passed = (res > 0) if test["expect_gt_zero"] else (res == 0)
            status = "PASS" if passed else "FAIL"
            if passed:
                metrics["smoke_tests_passed"] += 1
            metrics["results"].append({"test": desc, "status": status, "result": res})
            print(f"  [{status}] {desc} (Result: {res})")
        except Exception as e:
            metrics["results"].append({"test": desc, "status": "ERROR", "error": str(e)})
            print(f"  [ERROR] {desc}: {e}")

    if metrics["total_smoke_tests"] > 0:
        metrics["smoke_test_pass_rate_pct"] = round(
            (metrics["smoke_tests_passed"] / metrics["total_smoke_tests"]) * 100, 1
        )

    metrics["total_stage_time_seconds"] = round(time.time() - start_time, 2)

    total_time = (
        s1["total_stage_time_seconds"]
        + s2["total_stage_time_seconds"]
        + s3["total_etl_time_seconds"]
        + s4["total_validation_time_seconds"]
        + metrics["total_stage_time_seconds"]
    )

    smoke_rows = "".join(
        f"\n| {r['test']} | {r['status']} | {r.get('result', r.get('error'))} |"
        for r in metrics["results"]
    )

    report = f"""# Automated Data Migration Framework: Final Report (Snowflake)

**Generated:** {datetime.now().strftime("%Y-%m-%d %H:%M:%S UTC")}
**Model:** {model_info['name']} ({model_info['id']})

---

## 1. Executive Summary

| Metric | Value |
|---|---|
| **Dataset** | {cfg['display_name']} |
| **Model** | {model_info['name']} ({model_info['id']}) |
| **Source Schema** | `{cfg['db_name']}` on MySQL |
| **Target Schema** | `{sf_schema}` on Snowflake |
| **Total Rows Migrated** | `{s3['total_rows_migrated']:,}` |
| **Total Migration Time** | `{total_time:.2f}` seconds |
| **AI Schema Matching Accuracy** | `{s2['ai_matching_accuracy_pct']}%` |
| **Validation Pass Rate** | `{s4['pass_rate_pct']}%` |
| **Smoke Test Pass Rate** | `{metrics['smoke_test_pass_rate_pct']}%` |

---

## 2. Stage 2 — AI Schema Matching Metrics

| Metric | Value |
|---|---|
| **Accuracy** | `{s2.get('Accuracy', 'N/A')}` |
| **Precision** | `{s2.get('Precision', 'N/A')}` |
| **Recall** | `{s2.get('Recall', 'N/A')}` |
| **F1-score** | `{s2.get('F1-score', 'N/A')}` |
| **Runtime** | `{s2.get('Runtime_s', 'N/A')}` s |
| **Memory Usage** | `{s2.get('Memory_MB', 'N/A')}` MB |

---

## 3. Stage-by-Stage Metrics

### Stage 1: Discover & Profile
- **Time:** `{s1['total_stage_time_seconds']:.2f}` s | **Tables:** `{s1['total_tables_profiled']}` | **Rows:** `{s1['total_rows_scanned']:,}` | **PII Flags:** `{s1['total_pii_columns_flagged']}`

### Stage 2: Map & Design (AI Schema Matching)
- **Time:** `{s2['total_stage_time_seconds']:.2f}` s | **Columns:** `{s2['total_columns_matched']}` | **Correct:** `{s2['ai_correct_suggestions']}` | **Accuracy:** `{s2['ai_matching_accuracy_pct']}%`

### Stage 3: ELT Pipeline
- **Time:** `{s3['total_etl_time_seconds']:.2f}` s | **Rows Migrated:** `{s3['total_rows_migrated']:,}`

### Stage 4: Validation
- **Time:** `{s4['total_validation_time_seconds']:.2f}` s | **Checks:** `{s4['total_checks_run']}` | **Passed:** `{s4['checks_passed']}` | **Pass Rate:** `{s4['pass_rate_pct']}%`

### Stage 5: Cutover & Report
- **Time:** `{metrics['total_stage_time_seconds']:.2f}` s | **Smoke Tests:** `{metrics['total_smoke_tests']}` | **Passed:** `{metrics['smoke_tests_passed']}` | **Pass Rate:** `{metrics['smoke_test_pass_rate_pct']}%`

---

## 4. Post-Migration Smoke Test Results

| Test Description | Status | Detail |
|---|---|---|{smoke_rows}

---
*Generated by the Snowflake Migration Framework — {model_info['name']} model.*
"""

    report_path = output_dir / f"{cfg['db_name']}_snowflake_migration_results.md"
    report_path.write_text(report, encoding="utf-8")
    print(f"  Report saved: {report_path}")

    # Save stage 2 metrics JSON — named by dataset for clarity
    s2_path = output_dir / "stage2_metrics.json"
    with open(s2_path, "w") as f:
        json.dump(s2, f, indent=2)

    # Save full pipeline metrics JSON
    full_metrics = {
        "dataset":     cfg.get("db_name", ""),
        "model":       model_info["name"],
        "model_id":    model_info["id"],
        "stage1":      s1,
        "stage2":      s2,
        "stage3":      s3,
        "stage4":      s4,
        "stage5":      metrics,
    }
    full_path = output_dir / "full_pipeline_metrics.json"
    with open(full_path, "w") as f:
        json.dump(full_metrics, f, indent=2, default=str)

    return metrics


# ─────────────────────────────────────────────────────────────────────────────
# MAIN ENTRY POINT
# ─────────────────────────────────────────────────────────────────────────────
ALL_DATASETS = ["chicago_taxi", "stats19", "nhs_pca", "companies_house"]


def main():
    parser = argparse.ArgumentParser(
        description="SQL-to-Snowflake Migration — MiniLM / MPNet / BGE"
    )
    parser.add_argument(
        "--dataset",
        choices=ALL_DATASETS,
        default=None,
        help="Dataset to migrate (default: all datasets).",
    )
    args = parser.parse_args()

    datasets_to_run = [args.dataset] if args.dataset else ALL_DATASETS

    validate_sf_config()

    # ── Model selection ────────────────────────────────────────────────────────
    models_to_run = get_model_choice()

    # ── Database connections (shared across all datasets and models) ───────────────
    db = DB_CONFIG

    sf_conn = snowflake.connector.connect(**snowflake_connection_parameters())

    for dataset_key in datasets_to_run:
        cfg = get_dataset_config(dataset_key)
        url = (f"mysql+pymysql://{db['user']}:{db['user-configured']}"
               f"@{db['host']}:{db['port']}/{cfg['db_name']}")
        mysql_engine = create_engine(url)

        # Stage 1 runs once per dataset (same data regardless of model)
        s1 = run_stage_1(mysql_engine, cfg)

        for model_info in models_to_run:
            print(f"\n{'=' * 70}")
            print(f"  Dataset : {cfg['display_name']}")
            print(f"  Model   : {model_info['name']}")
            print(f"{'=' * 70}")

            # results/<ModelName>/SQL/<dataset>/
            output_dir = get_model_results_dir(
                RESULTS_DIR / "SQL" / dataset_key, model_info
            )

            s2 = run_stage_2(cfg, model_info)
            s3 = run_stage_3(mysql_engine, sf_conn, cfg)
            s4 = run_stage_4(sf_conn, cfg)
            run_stage_5(sf_conn, cfg, s1, s2, s3, s4, model_info, output_dir)

            print(f"\n  {dataset_key} + {model_info['name']} complete.")
            print(f"  Results saved to: {output_dir}")

    sf_conn.close()
    print("\nAll dataset/model runs complete.")


if __name__ == "__main__":
    main()
