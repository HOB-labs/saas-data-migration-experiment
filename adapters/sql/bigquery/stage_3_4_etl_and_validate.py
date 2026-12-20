"""
=============================================================================
STAGE 3 & 4: ELT PIPELINE + AUTOMATED VALIDATION
=============================================================================
Framework Layer  : Tactical (Process Framework)
Framework Stages : Stage 3 — Extract, Load & Transform
                   Stage 4 — Validate & Reconcile

Description      : Reads from MySQL in chunks, transforms data, uploads
                   Parquet files to GCS in chunks (avoids timeout on large
                   tables), loads into BigQuery with an explicit schema, then
                   runs a full validation suite.
                   Progress bars are shown for all long-running operations.

=============================================================================
"""

import argparse
import io
import json
import os
import sys
import time
from pathlib import Path
import warnings
warnings.filterwarnings("ignore")
from datetime import datetime as _dt

import pandas as pd
from sqlalchemy import create_engine, text
from google.cloud import storage, bigquery

from google.cloud.bigquery import SchemaField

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
    get_dataset_config, DB_CONFIG,
    GCP_PROJECT_ID, GCS_BUCKET_NAME, BQ_LOCATION,
    validate_gcp_config,
)

try:
    from tqdm import tqdm
except ImportError:
    print("\nERROR: tqdm is not installed. Please install it with: pip install tqdm")
    class tqdm:
        def __init__(self, iterable=None, *args, **kwargs):
            self.iterable = iterable or []
            self.total = kwargs.get("total", None)
        def __iter__(self):
            return iter(self.iterable)
        def update(self, n=1):
            pass
        def close(self):
            pass
        def set_postfix_str(self, s):
            pass
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass

# ─────────────────────────────────────────────────────────────────────────────
# CHUNK SIZE — tune for memory vs speed
# ─────────────────────────────────────────────────────────────────────────────
CHUNK_ROWS = 200_000   # rows per chunk read from MySQL
BQ_LOAD_CHUNK = 50_000 # rows per BigQuery streaming insert chunk

# ─────────────────────────────────────────────────────────────────────────────
# TRANSFORM FUNCTIONS
# ─────────────────────────────────────────────────────────────────────────────
def apply_transform(series, fn_name):
    if fn_name == "identity":
        return series
    if fn_name == "to_int":
        return pd.to_numeric(series, errors="coerce").astype("Int64")
    if fn_name == "to_float":
        return pd.to_numeric(series, errors="coerce").astype("float64")
    if fn_name == "to_bool":
        return series.map(lambda x: bool(x) if pd.notna(x) else None)
    if fn_name == "upper_case":
        return series.str.upper().str.strip()
    if fn_name == "parse_datetime":
        return pd.to_datetime(series, errors="coerce", utc=True)
    if fn_name == "parse_date":
        # Try ISO YYYY-MM-DD first; if >50% null, retry with UK DD/MM/YYYY
        parsed = pd.to_datetime(series, errors="coerce", dayfirst=False)
        if parsed.isna().mean() > 0.5:
            parsed = pd.to_datetime(series, errors="coerce", dayfirst=True)
        return parsed.dt.date
    return series


def transform_dataframe(df, table_map):
    new_df = pd.DataFrame()
    for src_col, (tgt_col, _, fn_name) in table_map.items():
        if src_col in df.columns:
            new_df[tgt_col] = apply_transform(df[src_col], fn_name)
        else:
            new_df[tgt_col] = None
    return new_df


# ─────────────────────────────────────────────────────────────────────────────
# BUILD EXPLICIT BIGQUERY SCHEMA FROM CONFIG
# ─────────────────────────────────────────────────────────────────────────────
BQ_TYPE_MAP = {
    "STRING":    "STRING",
    "INTEGER":   "INT64",
    "FLOAT":     "FLOAT64",
    "BOOLEAN":   "BOOL",
    "DATE":      "DATE",
    "DATETIME":  "DATETIME",
    "TIMESTAMP": "TIMESTAMP",
}

def build_bq_schema(table_map):
    """Build a list of BigQuery SchemaField objects from the config table_map."""
    fields = []
    for src_col, (tgt_col, bq_type, _) in table_map.items():
        bq_native = BQ_TYPE_MAP.get(bq_type.upper(), "STRING")
        fields.append(SchemaField(tgt_col, bq_native, mode="NULLABLE"))
    return fields


# ─────────────────────────────────────────────────────────────────────────────
# MIGRATE ONE TABLE — chunked read + chunked BQ load
# ─────────────────────────────────────────────────────────────────────────────
def migrate_table(engine, gcs_client, bq_client, table_name, table_map,
                  dataset_key, bq_dataset):
    """
    Read a MySQL table in CHUNK_ROWS chunks, transform each chunk,
    upload Parquet shards to GCS, and load into BigQuery using
    load_table_from_dataframe in BQ_LOAD_CHUNK batches.
    Returns a result dict.
    """
    bq_table_id = "{}.{}.{}".format(GCP_PROJECT_ID, bq_dataset, table_name)
    bq_schema = build_bq_schema(table_map)

    # ── Count source rows ──────────────────────────────────────────────────
    with engine.connect() as conn:
        src_rows = conn.execute(
            text("SELECT COUNT(*) FROM `{}`".format(table_name))
        ).scalar()

    total_chunks = (src_rows // CHUNK_ROWS) + 1
    print("    Table '{}': {:,} rows → {} chunk(s) of {:,}".format(
        table_name, src_rows, total_chunks, CHUNK_ROWS))

    # ── First chunk uses WRITE_TRUNCATE; subsequent use WRITE_APPEND ──────
    first_chunk = True
    total_loaded = 0
    parquet_blobs = []
    target_sample = []

    chunk_bar = tqdm(
        total=src_rows, desc="    Loading '{}'".format(table_name),
        unit="row", unit_scale=True, leave=True
    )

    offset = 0
    while offset < src_rows:
        # Read chunk from MySQL
        sql = "SELECT * FROM `{}` LIMIT {} OFFSET {}".format(
            table_name, CHUNK_ROWS, offset)
        with engine.connect() as conn:
            df_raw = pd.read_sql(text(sql), conn)

        if df_raw.empty:
            break

        # Transform
        df_t = transform_dataframe(df_raw, table_map)

        # Preserve at most 20 transformed rows as actual UI evidence; never stream full data to the portal.
        if len(target_sample) < 20:
            remaining = 20 - len(target_sample)
            target_sample.extend(json.loads(df_t.head(remaining).to_json(orient="records", date_format="iso")))

        # ── Upload Parquet shard to GCS ────────────────────────────────────
        shard_idx = offset // CHUNK_ROWS
        blob_name = "migration/{}/{}/shard_{:04d}.parquet".format(
            dataset_key, table_name, shard_idx)
        buf = io.BytesIO()
        df_raw.to_parquet(buf, index=False, engine="pyarrow")
        buf.seek(0)
        blob = gcs_client.bucket(GCS_BUCKET_NAME).blob(blob_name)
        blob.upload_from_file(buf, content_type="application/octet-stream",
                              timeout=300)
        parquet_blobs.append("gs://{}/{}".format(GCS_BUCKET_NAME, blob_name))

        # ── Load transformed chunk into BigQuery ───────────────────────────
        write_disp = (bigquery.WriteDisposition.WRITE_TRUNCATE
                      if first_chunk
                      else bigquery.WriteDisposition.WRITE_APPEND)
        job_config = bigquery.LoadJobConfig(
            schema=bq_schema,
            write_disposition=write_disp,
        )
        job = bq_client.load_table_from_dataframe(
            df_t, bq_table_id, job_config=job_config
        )
        job.result()  # wait for this chunk

        rows_in_chunk = len(df_t)
        total_loaded += rows_in_chunk
        first_chunk = False
        offset += CHUNK_ROWS
        chunk_bar.update(rows_in_chunk)

    chunk_bar.close()

    # ── Verify final row count via direct COUNT(*) ─────────────────────────
    count_q = "SELECT COUNT(*) AS bq_count FROM `{}`".format(bq_table_id)
    bq_rows = list(bq_client.query(count_q).result())[0]["bq_count"]

    return {
        "table": table_name,
        "source_rows": src_rows,
        "bq_rows_loaded": bq_rows,
        "parquet_shards": len(parquet_blobs),
        "target_sample": target_sample,
        "status": "SUCCESS",
    }


# ─────────────────────────────────────────────────────────────────────────────
# VALIDATION SUITE
# ─────────────────────────────────────────────────────────────────────────────
def run_validation_suite(bq_client, etl_results, cfg):
    bq_dataset = cfg["bq_dataset"]
    primary_keys = cfg.get("primary_keys", {})
    not_null_checks = cfg.get("not_null_checks", {})
    business_rules = cfg.get("business_rules", [])
    validation_results = []

    successful = [r for r in etl_results if r.get("status") == "SUCCESS"]

    structural_bar = tqdm(
        successful, desc="  - Structural checks", unit="table", leave=False)
    for etl_row in structural_bar:
        table_name = etl_row["table"]
        bq_table_id = "{}.{}.{}".format(GCP_PROJECT_ID, bq_dataset, table_name)

        # ── Row count reconciliation ───────────────────────────────────────
        source_rows = etl_row["source_rows"]
        bq_rows = etl_row["bq_rows_loaded"]
        row_match = (source_rows == bq_rows)
        try:
            bq_client.get_table(bq_table_id)
            validation_results.append({
                "table": table_name,
                "check": "Target Exists",
                "passed": True,
                "detail": "BigQuery target table is available.",
            })
        except Exception as e:
            validation_results.append({
                "table": table_name,
                "check": "Target Exists",
                "passed": False,
                "detail": "ERROR: {}".format(e),
            })

        validation_results.append({
            "table": table_name,
            "check": "Row Count",
            "passed": row_match,
            "detail": "Source: {:,} | BQ: {:,}".format(source_rows, bq_rows),
        })

        # ── Primary key uniqueness ─────────────────────────────────────────
        pk_col = primary_keys.get(table_name)
        if pk_col:
            try:
                q = ("SELECT COUNT(*) - COUNT(DISTINCT `{}`) AS duplicates "
                     "FROM `{}`").format(pk_col, bq_table_id)
                duplicates = list(bq_client.query(q).result())[0]["duplicates"]
                pk_ok = (duplicates == 0)
                validation_results.append({
                    "table": table_name,
                    "check": "PK Uniqueness ({})".format(pk_col),
                    "passed": pk_ok,
                    "detail": "Duplicates: {}".format(duplicates),
                })
            except Exception as e:
                validation_results.append({
                    "table": table_name,
                    "check": "PK Uniqueness ({})".format(pk_col),
                    "passed": False,
                    "detail": "ERROR: {}".format(e),
                })

        # ── Not-null constraints ───────────────────────────────────────────
        for col in not_null_checks.get(table_name, []):
            try:
                q = ("SELECT COUNT(*) AS null_count FROM `{}` "
                     "WHERE `{}` IS NULL").format(bq_table_id, col)
                null_count = list(bq_client.query(q).result())[0]["null_count"]
                nn_ok = (null_count == 0)
                validation_results.append({
                    "table": table_name,
                    "check": "Not-Null ({})".format(col),
                    "passed": nn_ok,
                    "detail": "Nulls: {:,}".format(null_count),
                })
            except Exception as e:
                validation_results.append({
                    "table": table_name,
                    "check": "Not-Null ({})".format(col),
                    "passed": False,
                    "detail": "ERROR: {}".format(e),
                })

    # ── Business rules ─────────────────────────────────────────────────────
    rule_bar = tqdm(
        business_rules, desc="  - Business rules", unit="rule", leave=False)
    for rule in rule_bar:
        table_name = rule["table"]
        bq_table_id = "{}.{}.{}".format(GCP_PROJECT_ID, bq_dataset, table_name)
        sql = rule["sql"].format(bq_table=bq_table_id)
        expect_zero = rule.get("expect_zero", True)
        try:
            violations = list(bq_client.query(sql).result())[0]["violations"]
            if expect_zero:
                passed = (violations == 0)
            else:
                # Rule is informational — always pass, just log the count
                passed = True
            validation_results.append({
                "table": table_name,
                "check": "Business Rule: {}".format(rule["description"]),
                "passed": passed,
                "detail": "Violations: {:,}".format(violations),
            })
        except Exception as e:
            validation_results.append({
                "table": table_name,
                "check": "Business Rule: {}".format(rule["description"]),
                "passed": False,
                "detail": "ERROR: {}".format(e),
            })

    return validation_results



def apply_reviewed_schema_plan(default_schema_map: dict, review_plan_path: str) -> dict:
    """Apply the persisted analytical mapping plan in the automated experiment."""
    with open(review_plan_path, encoding="utf-8") as handle:
        plan_document = json.load(handle)
    records = plan_document.get("records", plan_document) if isinstance(plan_document, dict) else plan_document
    reviewed = {}
    for item in records:
        if item.get("approval_status") not in {"APPROVED", "AUTOMATED_INSPECTION"}:
            continue
        reviewed[(item.get("source_entity"), item.get("source_field"))] = item.get("target_field")
    expected = {(table, source) for table, columns in default_schema_map.items() for source in columns}
    missing = sorted(expected - set(reviewed))
    if missing:
        raise ValueError(
            "Persisted analytical plan does not contain every configured mapping. "
            f"Missing approvals: {missing[:5]}{'...' if len(missing) > 5 else ''}"
        )
    reviewed_map = {}
    for table, columns in default_schema_map.items():
        reviewed_map[table] = {}
        for source, target_spec in columns.items():
            target_name, target_type, transform = target_spec
            reviewed_map[table][source] = (reviewed[(table, source)] or target_name, target_type, transform)
    return reviewed_map


# ─────────────────────────────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="Stage 3 & 4: ELT + Validation")
    parser.add_argument(
        "--dataset", required=True,
        choices=["chicago_taxi", "stats19", "nhs_pca", "companies_house"],
        help="Dataset to migrate.",
    )
    parser.add_argument(
        "--review-plan", default=os.environ.get("MIGRATION_REVIEW_PLAN"),
        help="Path to migration_plan.json containing APPROVE/EDIT decisions for every mapping.",
    )
    args = parser.parse_args()

    validate_gcp_config()
    cfg = get_dataset_config(args.dataset)
    display_name = cfg["display_name"]
    db_name = cfg["db_name"]
    bq_dataset = cfg["bq_dataset"]
    schema_map = cfg["schema_map"]
    if args.review_plan:
        schema_map = apply_reviewed_schema_plan(schema_map, args.review_plan)
        cfg = dict(cfg)
        cfg["schema_map"] = schema_map
    output_dir = os.path.join("results", "SQL", args.dataset, _RUN_ID)
    os.makedirs(output_dir, exist_ok=True)

    print("=" * 70)
    print("STAGE 3 & 4: ELT PIPELINE + AUTOMATED VALIDATION")
    print("  Dataset : {}".format(display_name))
    print("  Source  : MySQL -> {}".format(db_name))
    print("  Target  : BigQuery -> {}.{}".format(GCP_PROJECT_ID, bq_dataset))
    print("  Staging : GCS -> gs://{}/migration/{}/".format(
        GCS_BUCKET_NAME, args.dataset))
    print("  Outputs : ./{}/".format(output_dir))
    print("=" * 70)

    # ── GCP clients ────────────────────────────────────────────────────────
    print("\n[1/4] Initialising GCP clients...")
    gcs_client = storage.Client(project=GCP_PROJECT_ID)
    bq_client = bigquery.Client(project=GCP_PROJECT_ID, location=BQ_LOCATION)
    dataset_ref = bigquery.Dataset("{}.{}".format(GCP_PROJECT_ID, bq_dataset))
    dataset_ref.location = BQ_LOCATION
    bq_client.create_dataset(dataset_ref, exists_ok=True)
    print("  BigQuery dataset '{}' is ready.".format(bq_dataset))

    # ── MySQL connection ───────────────────────────────────────────────────
    print("\n[2/4] Connecting to source MySQL database...")
    db_cfg = DB_CONFIG
    engine = create_engine(
        "mysql+pymysql://{}:{}@{}:{}/{}?connect_timeout=30".format(
            db_cfg["user"], db_cfg["user-configured"],
            db_cfg["host"], db_cfg["port"], db_name,
        ),
        pool_pre_ping=True,
        pool_recycle=3600,
    )

    # ── ELT pipeline ───────────────────────────────────────────────────────
    print("\n[3/4] Running ELT pipeline...")
    etl_start = time.time()
    etl_results = []

    table_bar = tqdm(
        schema_map.items(), desc="  Migrating tables",
        unit="table", leave=True
    )
    for table_name, table_map in table_bar:
        table_bar.set_postfix_str(table_name)
        try:
            result = migrate_table(
                engine, gcs_client, bq_client,
                table_name, table_map, args.dataset, bq_dataset,
            )
            etl_results.append(result)
            table_bar.set_postfix_str(
                "{} ✓ {:,} rows".format(table_name, result["bq_rows_loaded"]))
        except Exception as e:
            etl_results.append({
                "table": table_name,
                "status": "FAILED",
                "error": str(e),
            })
            table_bar.set_postfix_str("{} FAILED".format(table_name))

    etl_total_time = round(time.time() - etl_start, 2)

    # ── Validation suite ─────────────────────────────────────────────
    print("\n[4/4] Running automated validation suite...")
    val_start = time.time()
    validation_results = run_validation_suite(bq_client, etl_results, cfg)
    val_total_time = round(time.time() - val_start, 2)

    total_checks = len(validation_results)
    passed_checks = sum(1 for r in validation_results if r["passed"])
    pass_rate = (round((passed_checks / total_checks) * 100, 1)
                 if total_checks > 0 else 0.0)
    validation_aggregation = calculate_validation_status(
        [{"id": result["check"], "passed": result["passed"], "mandatory": True, "effect": "FAILED", "detail": result.get("detail", "")} for result in validation_results],
        execution_succeeded=not any(result.get("status") == "FAILED" for result in etl_results),
    )

    combined_metrics = {
        "run_id": _RUN_ID,
        "stage": "3 & 4 — ELT Pipeline + Validation",
        "dataset": display_name,
        "etl": {
            "tables_processed": len(etl_results),
            "total_rows_migrated": sum(
                r.get("bq_rows_loaded", 0) for r in etl_results),
            "total_etl_time_seconds": etl_total_time,
            "target_samples": {r.get("table"): r.get("target_sample", []) for r in etl_results if r.get("status") == "SUCCESS"},
        },
        "validation": {
            "total_checks_run": total_checks,
            "checks_passed": passed_checks,
            "checks_failed": total_checks - passed_checks,
            "pass_rate_pct": pass_rate,
            "validation_pass_rate": round(pass_rate / 100, 4),
            "total_validation_time_seconds": val_total_time,
            "validation_status": validation_aggregation["status"],
            "validation_status_rule": VALIDATION_STATUS_RULE,
            "checks": validation_aggregation["checks"],
        },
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
    shared["stages"]["stage3_4"] = combined_metrics
    with open(shared_path, "w") as f:
        json.dump(shared, f, indent=2)
    print("  Shared result  : {}".format(shared_path))

    # ── Print validation detail ────────────────────────────────────────────
    print("\n  Validation Results:")
    for r in validation_results:
        status = "PASS" if r["passed"] else "FAIL"
        print("  [{:4s}] {:<45s} {}".format(
            status, r["check"][:45], r["detail"]))

    print("\n" + "=" * 70)
    print("STAGE 3 & 4 COMPLETE")
    print("  ELT time    : {:.1f}s".format(etl_total_time))
    print("  Val time    : {:.1f}s".format(val_total_time))
    print("  Pass Rate   : {}% ({}/{} passed)".format(
        pass_rate, passed_checks, total_checks))
    print("  Outputs     : ./{}".format(output_dir))
    print("  Results file: {}  (all stages for this run)".format(shared_path))
    print("=" * 70)


if __name__ == "__main__":
    main()