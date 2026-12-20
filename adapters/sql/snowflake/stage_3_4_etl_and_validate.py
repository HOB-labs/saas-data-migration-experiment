from data_migration_governance.validation_status import VALIDATION_STATUS_RULE, calculate_validation_status
"""
=============================================================================
STAGE 3 & 4: ELT PIPELINE + AUTOMATED VALIDATION  — MySQL → Snowflake
=============================================================================
Usage:
    python3 stage_3_4_etl_and_validate.py --dataset chicago_taxi
    python3 stage_3_4_etl_and_validate.py --dataset stats19
    python3 stage_3_4_etl_and_validate.py --dataset nhs_pca
    python3 stage_3_4_etl_and_validate.py --dataset companies_house
=============================================================================
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime as _dt
from pathlib import Path

import numpy as np
import pandas as pd
from sqlalchemy import create_engine, text
from tqdm import tqdm
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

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
    get_dataset_config, validate_sf_config, snowflake_connection_parameters, DB_CONFIG,
    SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD,
    SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE, SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA,
)

CHUNK_SIZE = 200_000

SF_TYPE_MAP = {
    "STRING":    "VARCHAR",
    "INTEGER":   "NUMBER(38,0)",
    "INT64":     "NUMBER(38,0)",
    "FLOAT":     "FLOAT",
    "FLOAT64":   "FLOAT",
    "NUMERIC":   "NUMBER(38,9)",
    "BOOLEAN":   "BOOLEAN",
    "BOOL":      "BOOLEAN",
    "TIMESTAMP": "TIMESTAMP_NTZ",
    "DATE":      "DATE",
    "TIME":      "TIME",
    "BYTES":     "BINARY",
}


def _apply_transforms(df, table_map, required_target_columns=None):
    """Map source fields to target fields and tolerate absent optional columns.

    Source releases can omit non-essential fields. Those fields remain nullable
    in Snowflake; primary-key and configured not-null target fields still fail
    preflight if their source counterpart is absent.
    """
    required_target_columns = set(required_target_columns or [])
    actual_columns = {str(column).casefold(): column for column in df.columns}
    rename = {}
    missing_sources = []
    target_columns = []

    for source, (target, _, __) in table_map.items():
        candidates = (source, source.replace(".", "_"))
        actual_source = next(
            (actual_columns.get(candidate.casefold()) for candidate in candidates
             if candidate.casefold() in actual_columns),
            None,
        )
        if actual_source is None:
            missing_sources.append((source, target))
            continue
        rename[actual_source] = target
        target_columns.append(target)

    required_missing = [
        source for source, target in missing_sources
        if target in required_target_columns
    ]
    if required_missing:
        raise ValueError(
            "Source table is missing required mapped column(s): "
            + ", ".join(required_missing)
        )
    optional_missing = [source for source, _ in missing_sources]
    if optional_missing:
        print(
            "    [WARN] Optional source column(s) absent; loading nullable target fields: "
            + ", ".join(optional_missing)
        )

    df = df.rename(columns=rename)
    duplicate_targets = sorted({name for name in target_columns if target_columns.count(name) > 1})
    if duplicate_targets:
        raise ValueError(
            "Curated schema map has duplicate target column(s): " + ", ".join(duplicate_targets)
        )
    df = df.loc[:, target_columns]

    for _, (target, _, transform) in table_map.items():
        if target not in df.columns:
            continue
        try:
            if transform == "parse_datetime":
                df[target] = pd.to_datetime(df[target], errors="coerce")
            elif transform == "parse_date":
                df[target] = pd.to_datetime(df[target], errors="coerce", dayfirst=True).dt.date
            elif transform == "to_int":
                df[target] = pd.to_numeric(df[target], errors="coerce").astype("Int64")
            elif transform == "to_float":
                df[target] = pd.to_numeric(df[target], errors="coerce")
            elif transform == "to_str":
                df[target] = df[target].astype(str).where(df[target].notna(), None)
            elif transform == "to_bool":
                df[target] = df[target].astype(bool)
        except Exception:
            pass

    df.columns = [str(column).upper() for column in df.columns]
    return df

def _safe_float_cols(df):
    """Replace NaN in float columns with None to avoid PyArrow errors."""
    for col in df.select_dtypes(include=["float64", "float32"]).columns:
        df[col] = df[col].where(df[col].notna(), other=None)
    return df


def _safe_int_cols(df):
    """Convert pandas nullable integer columns (Int8/16/32/64, UInt*) to
    object dtype with None for nulls so PyArrow can serialise them.
    write_pandas cannot handle pandas ExtensionArray integer types directly."""
    for col in df.columns:
        if pd.api.types.is_extension_array_dtype(df[col].dtype):
            # Covers Int8, Int16, Int32, Int64, UInt* and StringDtype
            df[col] = df[col].astype(object).where(df[col].notna(), other=None)
    return df


def _safe_datetime_cols(df):
    """Convert datetime64 columns to Python datetime objects so PyArrow
    does not choke on timezone-naive Timestamps during write_pandas.

    Newer pandas (>= 2.0) may produce datetime64[us] or datetime64[ms]
    columns instead of the legacy datetime64[ns].  The Snowflake
    write_pandas helper requires plain Python datetime objects, so we
    cast every datetime-like column regardless of its exact resolution.
    """
    for col in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[col]):
            # Normalise to datetime64[ns] first to avoid the
            # "too specific frequency" error, then use np.array to
            # convert to Python datetime objects (suppresses FutureWarning).
            try:
                df[col] = np.array(
                    df[col].astype("datetime64[ns]").dt.to_pydatetime(),
                    dtype=object
                )
            except Exception:
                # Fallback: convert directly via object dtype
                df[col] = df[col].astype(object).where(df[col].notna(), other=None)
    return df


def migrate_table(engine, sf_conn, table_name, table_map, dataset_key, required_target_columns=None):
    t0 = time.time()
    with engine.connect() as conn:
        total_rows = conn.execute(
            text("SELECT COUNT(*) FROM `{}`".format(table_name))
        ).scalar()

    if total_rows == 0:
        tqdm.write("    [WARN] Table '{}': 0 rows in source — skipping load (table will not exist in Snowflake).".format(table_name))
        return {"table": table_name, "status": "SKIPPED",
                "source_rows": 0, "sf_rows_loaded": 0, "elapsed_seconds": 0}

    n_chunks = max(1, -(-total_rows // CHUNK_SIZE))
    tqdm.write("    Table '{}': {:,} rows → {} chunk(s) of {:,}".format(
        table_name, total_rows, n_chunks, CHUNK_SIZE))

    sf_table = "{}_{}".format(dataset_key.upper(), table_name.upper())
    cur = sf_conn.cursor()

    col_ddl = ", ".join(
        '"{}" {}'.format(tgt_col.upper(), SF_TYPE_MAP.get(tgt_type, "VARCHAR"))
        for _, (tgt_col, tgt_type, _) in table_map.items()
    )
    cur.execute('CREATE OR REPLACE TABLE "{}"."{}"."{}_{}" ({})'.format(
        SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA,
        dataset_key.upper(), table_name.upper(), col_ddl))
    cur.close()

    sf_rows_loaded = 0
    first_chunk = True
    target_sample = []

    with tqdm(total=total_rows, desc="    Loading '{}'".format(table_name),
              unit="row", leave=False) as pbar:
        for chunk_df in pd.read_sql_table(table_name, engine, chunksize=CHUNK_SIZE):
            chunk_df = _apply_transforms(chunk_df, table_map, required_target_columns)
            chunk_df = _safe_float_cols(chunk_df)
            chunk_df = _safe_int_cols(chunk_df)
            chunk_df = _safe_datetime_cols(chunk_df)
            if len(target_sample) < 20:
                remaining = 20 - len(target_sample)
                target_sample.extend(json.loads(chunk_df.head(remaining).to_json(orient="records", date_format="iso")))
            success, _, n_rows, _ = write_pandas(
                sf_conn, chunk_df, sf_table,
                database=SNOWFLAKE_DATABASE,
                schema=SNOWFLAKE_SCHEMA,
                overwrite=first_chunk,
                auto_create_table=False,
                quote_identifiers=True,
            )
            first_chunk = False
            sf_rows_loaded += n_rows
            pbar.update(len(chunk_df))

    return {"table": table_name, "status": "OK",
            "source_rows": total_rows, "sf_rows_loaded": sf_rows_loaded,
            "target_sample": target_sample,
            "elapsed_seconds": round(time.time() - t0, 2)}


def run_validation_suite(sf_conn, etl_results, cfg):
    dataset_key = cfg["db_name"].replace("_legacy", "")
    primary_keys = cfg.get("primary_keys", {})
    not_null_checks = cfg.get("not_null_checks", {})
    business_rules = cfg.get("business_rules", [])
    results = []
    cur = sf_conn.cursor()
    etl_map = {r["table"]: r for r in etl_results}

    for table_name in cfg["schema_map"]:
        sf_table = '{}.{}.{}_{}'.format(
            SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA,
            dataset_key.upper(), table_name.upper())
        etl_row = etl_map.get(table_name, {})
        source_rows = etl_row.get("source_rows", 0)
        sf_rows = etl_row.get("sf_rows_loaded", 0)

        try:
            cur.execute("SELECT 1 FROM {} LIMIT 1".format(sf_table))
            cur.fetchone()
            results.append({
                "check": "Target Exists", "table": table_name,
                "passed": True, "detail": "Target table query succeeded.",
            })
        except Exception as e:
            results.append({
                "check": "Target Exists", "table": table_name,
                "passed": False, "detail": "ERROR: {}".format(str(e)[:80]),
            })

        results.append({
            "check": "Row Count", "table": table_name,
            "passed": source_rows == sf_rows,
            "detail": "Source: {:,} | SF: {:,}".format(source_rows, sf_rows),
        })

        pk_val = primary_keys.get(table_name)
        pk_list = [pk_val] if isinstance(pk_val, str) else (pk_val or [])
        for pk_col in pk_list:
            try:
                cur.execute('SELECT COUNT(*) - COUNT(DISTINCT "{}") FROM {}'.format(
                    pk_col.upper(), sf_table))
                dupes = cur.fetchone()[0]
                results.append({
                    "check": "PK Uniqueness ({})".format(pk_col), "table": table_name,
                    "passed": dupes == 0, "detail": "Duplicates: {:,}".format(dupes),
                })
            except Exception as e:
                results.append({"check": "PK Uniqueness ({})".format(pk_col),
                                 "table": table_name, "passed": False,
                                 "detail": "ERROR: {}".format(str(e)[:80])})

        for col in not_null_checks.get(table_name, []):
            try:
                cur.execute('SELECT COUNT(*) FROM {} WHERE "{}" IS NULL'.format(
                    sf_table, col.upper()))
                nulls = cur.fetchone()[0]
                results.append({
                    "check": "Not-Null ({})".format(col), "table": table_name,
                    "passed": nulls == 0, "detail": "Nulls: {:,}".format(nulls),
                })
            except Exception as e:
                results.append({"check": "Not-Null ({})".format(col),
                                 "table": table_name, "passed": False,
                                 "detail": "ERROR: {}".format(str(e)[:80])})

    for rule in business_rules:
        tbl = rule.get("table", "")
        sf_table_id = '{}.{}.{}_{}'.format(
            SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA,
            dataset_key.upper(), tbl.upper())
        try:
            sql = rule["sql"].replace("{sf_table}", sf_table_id).replace("{bq_table}", sf_table_id)
            cur.execute(sql)
            violations = cur.fetchone()[0]
            results.append({
                "check": "Business Rule: {}".format(rule.get("name", rule.get("description","?"))),
                "table": tbl, "passed": violations == 0,
                "detail": "Violations: {:,}".format(violations),
            })
        except Exception as e:
            results.append({
                "check": "Business Rule: {}".format(rule.get("name", rule.get("description","?"))),
                "table": tbl, "passed": False,
                "detail": "ERROR: {}".format(str(e)[:80]),
            })

    cur.close()
    return results


def apply_reviewed_schema_plan(default_schema_map: dict, review_plan_path: str) -> dict:
    """Validate analytical-plan coverage while retaining the curated execution map.

    The plan is analytical evidence. The source-to-target mapping in config.py is
    the authoritative execution mapping, which prevents low-confidence AI matches
    from creating duplicate target columns in Snowflake DDL.
    """
    document = json.loads(Path(review_plan_path).read_text(encoding="utf-8"))
    records = document.get("records", document) if isinstance(document, dict) else document
    approved = {
        (item.get("source_entity"), item.get("source_field"))
        for item in records
        if isinstance(item, dict) and item.get("approval_status") in {"APPROVED", "AUTOMATED_INSPECTION"}
    }
    expected = {
        (table, source)
        for table, columns in default_schema_map.items()
        for source in columns
    }
    missing = sorted(expected - approved)
    if missing:
        raise ValueError("Persisted analytical plan does not contain every configured mapping.")

    for table, columns in default_schema_map.items():
        target_columns = [specification[0].upper() for specification in columns.values()]
        duplicates = sorted({name for name in target_columns if target_columns.count(name) > 1})
        if duplicates:
            raise ValueError(
                f"Curated schema map for {table} has duplicate target columns: {', '.join(duplicates)}"
            )
    return {table: dict(columns) for table, columns in default_schema_map.items()}

def main():
    parser = argparse.ArgumentParser(
        description="Stage 3 & 4: ELT Pipeline + Validation (MySQL → Snowflake)")
    parser.add_argument("--dataset", required=True,
        choices=["chicago_taxi", "stats19", "nhs_pca", "companies_house"])
    parser.add_argument("--review-plan", default=os.environ.get("MIGRATION_REVIEW_PLAN"))
    args = parser.parse_args()

    if args.review_plan:
        try:
            approved_schema_map = apply_reviewed_schema_plan(get_dataset_config(args.dataset)["schema_map"], args.review_plan)
        except ValueError as exc:
            parser.error(str(exc))
    else:
        approved_schema_map = None

    validate_sf_config()
    cfg = get_dataset_config(args.dataset)
    display_name = cfg["display_name"]
    db_name      = cfg["db_name"]
    schema_map   = approved_schema_map or cfg["schema_map"]
    dataset_key  = args.dataset

    output_dir = Path("results") / "SQL" / dataset_key / _RUN_ID
    output_dir.mkdir(parents=True, exist_ok=True)

    print("\n" + "=" * 70)
    print("STAGE 3 & 4: ELT PIPELINE + AUTOMATED VALIDATION")
    print("  Dataset : {}".format(display_name))
    print("  Source  : MySQL -> {}".format(db_name))
    print("  Target  : Snowflake -> {}.{}.{}_*".format(
        SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA, dataset_key.upper()))
    print("  Outputs : ./{}".format(output_dir))
    print("=" * 70)

    print("\n[1/4] Connecting to Snowflake...")
    sf_conn = snowflake.connector.connect(**snowflake_connection_parameters())
    cur = sf_conn.cursor()
    cur.execute("CREATE SCHEMA IF NOT EXISTS {}.{}".format(
        SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA))
    cur.close()
    print("  Snowflake schema '{}.{}' is ready.".format(
        SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA))

    print("\n[2/4] Connecting to source MySQL database...")
    engine = create_engine(
        "mysql+pymysql://{}:{}@{}:{}/{}?connect_timeout=30".format(
            DB_CONFIG["user"], DB_CONFIG["user-configured"],
            DB_CONFIG["host"], DB_CONFIG["port"], db_name),
        pool_pre_ping=True, pool_recycle=3600,
    )

    print("\n[3/4] Running ELT pipeline...")
    etl_start = time.time()
    etl_results = []
    table_bar = tqdm(schema_map.items(), desc="  Migrating tables",
                     unit="table", leave=True)
    for table_name, table_map in table_bar:
        table_bar.set_postfix_str(table_name)
        try:
            pk_value = cfg.get("primary_keys", {}).get(table_name, [])
            pk_columns = [pk_value] if isinstance(pk_value, str) else list(pk_value or [])
            required_target_columns = set(cfg.get("not_null_checks", {}).get(table_name, [])) | set(pk_columns)

            result = migrate_table(engine, sf_conn, table_name, table_map, dataset_key, required_target_columns)
            etl_results.append(result)
            table_bar.set_postfix_str("{} ✓ {:,} rows".format(
                table_name, result["sf_rows_loaded"]))
        except Exception as e:
            err_msg = str(e)
            etl_results.append({"table": table_name, "status": "FAILED", "error": err_msg})
            table_bar.set_postfix_str("{} FAILED".format(table_name))
            tqdm.write("    [ERROR] Table '{}' failed: {}".format(table_name, err_msg[:200]))
    etl_total_time = round(time.time() - etl_start, 2)

    print("\n[4/4] Running automated validation suite...")
    val_start = time.time()
    validation_results = run_validation_suite(sf_conn, etl_results, cfg)
    val_total_time = round(time.time() - val_start, 2)

    sf_conn.close()

    total_checks  = len(validation_results)
    passed_checks = sum(1 for r in validation_results if r["passed"])
    pass_rate = round((passed_checks / total_checks) * 100, 1) if total_checks else 0.0
    validation_aggregation = calculate_validation_status(
        [{"id": result["check"], "passed": result["passed"], "mandatory": True, "effect": "FAILED", "detail": result.get("detail", "")} for result in validation_results],
        execution_succeeded=not any(result.get("status") == "FAILED" for result in etl_results),
    )

    combined_metrics = {
        "run_id":            _RUN_ID,
        "stage": "3 & 4 — ELT Pipeline + Validation", "dataset": display_name,
        "target": "Snowflake",
        "etl": {"tables_processed": len(etl_results),
                "total_rows_migrated": sum(r.get("sf_rows_loaded", 0) for r in etl_results),
                "total_etl_time_seconds": etl_total_time,
                "target_samples": {r.get("table"): r.get("target_sample", []) for r in etl_results if r.get("status") == "OK"}},
        "validation": {"total_checks_run": total_checks, "checks_passed": passed_checks,
                       "checks_failed": total_checks - passed_checks,
                       "pass_rate_pct": pass_rate,
                       "total_validation_time_seconds": val_total_time,
                       "validation_status": validation_aggregation["status"],
                       "validation_status_rule": VALIDATION_STATUS_RULE,
                       "checks": validation_aggregation["checks"]},
    }
    # ── Merge into shared single-file-per-run result ───────────────────────────
    # One file per run: results/SQL/<dataset>/<run_id>/sql_migration_results.json
    shared_path = output_dir / "sql_migration_results.json"
    try:
        shared = json.loads(shared_path.read_text()) if shared_path.exists() else {}
    except Exception:
        shared = {}
    shared.setdefault("run_id", _RUN_ID)
    shared.setdefault("dataset", args.dataset)
    shared.setdefault("display_name", display_name)
    shared.setdefault("target", "snowflake")
    shared.setdefault("stages", {})
    shared["stages"]["stage3_4"] = combined_metrics
    with open(shared_path, "w") as f:
        json.dump(shared, f, indent=2)
    print("  Shared result  : {}".format(shared_path))

    print("\n  Validation Results:")
    for r in validation_results:
        status = "PASS" if r["passed"] else "FAIL"
        print("  [{:4s}] {:<45s} {}".format(status, r["check"][:45], r["detail"]))

    # ── ELT table summary ────────────────────────────────────────────────────
    ok_tables      = [r["table"] for r in etl_results if r.get("status") == "OK"]
    skipped_tables = [r["table"] for r in etl_results if r.get("status") == "SKIPPED"]
    failed_tables  = [r["table"] for r in etl_results if r.get("status") == "FAILED"]

    print("\n" + "=" * 70)
    print("STAGE 3 & 4 COMPLETE")
    print("  ELT time    : {:.1f}s".format(etl_total_time))
    print("  Val time    : {:.1f}s".format(val_total_time))
    print("  Pass Rate   : {}% ({}/{} passed)".format(pass_rate, passed_checks, total_checks))
    print("  Outputs     : ./{}".format(output_dir))
    print("  Results file: {}  (all stages for this run)".format(shared_path))
    print("")
    print("  Table Load Summary:")
    if ok_tables:
        print("    OK      : {}".format(", ".join(ok_tables)))
    if skipped_tables:
        print("    SKIPPED : {} (source had 0 rows — check MySQL connection/data)".format(", ".join(skipped_tables)))
    if failed_tables:
        print("    FAILED  : {}".format(", ".join(failed_tables)))
        for r in etl_results:
            if r.get("status") == "FAILED":
                print("      {} error: {}".format(r["table"], r.get("error", "")[:200]))
    print("=" * 70)


if __name__ == "__main__":
    main()
