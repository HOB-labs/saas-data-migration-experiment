#!/usr/bin/env python
# -*- coding: utf-8 -*-
from data_migration_governance.validation_status import VALIDATION_STATUS_RULE, calculate_validation_status
"""
=============================================================================
NoSQL Migration Pipeline — MongoDB → Snowflake
=============================================================================
Framework Layer : Tactical (Process Framework)
Framework Stage : All Five Stages (unified script)

Description
-----------
Five-stage automated migration pipeline for MongoDB NoSQL document collections
to Snowflake. Stage 2 uses a user-selectable sentence-transformer model for
semantic schema mapping.

Model Selection
---------------
  At runtime the user is presented with a numbered menu:
    1. MiniLM        — all-MiniLM-L6-v2
    2. MPNet         — all-mpnet-base-v2
    3. BGE           — BAAI/bge-small-en-v1.5
    4. TF-IDF        — Char n-gram Cosine
    5. EditDistance  — Levenshtein Similarity
    6. Jaccard       — Token Jaccard Sim
    7. Run All Models

All models use the same:
  - Cosine similarity (sentence_transformers util.cos_sim)
  - Datasets, pipeline, and thresholds
  - Ground truth (sanitised column names from MongoDB field names)

Results are saved under:
  results/<ModelName>/NoSQL/<dataset>_snowflake_nosql_migration_results.json

Stages
------
  1. Discovery & Profiling  — Schema inference from sampled MongoDB documents
  2. Schema Mapping         — Sentence-transformer maps fields to clean SQL names
  3. Transformation         — Recursive document flattening and type coercion
  4. Load                   — Bulk insert to Snowflake
  5. Validation             — Row count, null rates, PII detection, smoke tests

Datasets Supported
------------------
  sales                MongoDB Sample Sales          (~5,000 docs)
  movies               MongoDB Sample Movies         (~23,539 docs)
  uk_fsa_food_hygiene  UK FSA Food Hygiene Ratings   (~602,831 docs)
  uk_land_registry     UK Land Registry Price Paid   (~1.93M docs)
=============================================================================
"""

import argparse
import json
import logging
import os
import re
import sys
import time
import warnings
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import pymongo

warnings.filterwarnings("ignore")
logging.basicConfig(level=logging.WARNING)

# Add experiment and reusable governance component paths.
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE))

from shared_models import (
    MODELS,
    get_model_choice,
    run_bert_schema_mapping_with_metrics,
    evaluate_matches,
    get_model_results_dir,
)
from framework_evidence import (
    failure_record,
    write_ground_truth_snapshot,
    load_ground_truth,
    sha256_value,
)
from data_migration_governance.integration import prepare_automated_run
from data_migration_governance.selection import choose_datasets

# =============================================================================
# CONFIGURATION — edit these values before running
# =============================================================================

MONGO_URI    = os.getenv('MONGO_URI', 'mongodb://127.0.0.1:27017/')
MONGO_DB     = "nosql_migration_db"

# ─────────────────────────────────────────────────────────────────────────────
# SNOWFLAKE AUTHENTICATION — configure before running
# Current account browser SSO returned error 390190; use user-configured mode until SAML configuration is fixed.
# Use `externalbrowser` only after an account administrator confirms the SAML IdP is configured for client SSO.
# ─────────────────────────────────────────────────────────────────────────────
SF_ACCOUNT = os.getenv('SNOWFLAKE_ACCOUNT', '')
SF_USER = os.getenv('SNOWFLAKE_USER', '')
SF_AUTHENTICATOR = "keypair"  # Requires the public key to be registered before testing.
SF_PRIVATE_KEY_FILE = os.getenv('SNOWFLAKE_PRIVATE_KEY_FILE', '')
SF_PRIVATE_KEY_FILE_PWD = os.getenv('SNOWFLAKE_PRIVATE_KEY_FILE_PWD', '')
SF_PASSWORD = os.getenv('SNOWFLAKE_PASSWORD', '')  # Not used for key-pair authentication.
SF_ROLE = os.getenv('SNOWFLAKE_ROLE', '')
SF_WAREHOUSE = os.getenv('SNOWFLAKE_WAREHOUSE', '')
SF_DATABASE = os.getenv('SNOWFLAKE_DATABASE', '')
SF_SCHEMA = "RAW"
SF_LOGIN_TIMEOUT = int(os.getenv("SNOWFLAKE_LOGIN_TIMEOUT", "30"))
SF_NETWORK_TIMEOUT = int(os.getenv("SNOWFLAKE_NETWORK_TIMEOUT", "60"))
SF_SOCKET_TIMEOUT = int(os.getenv("SNOWFLAKE_SOCKET_TIMEOUT", "30"))

def validate_snowflake_configuration() -> None:
    """Stop before target execution if a Snowflake setting is invalid or blank."""
    if SF_AUTHENTICATOR not in {"externalbrowser", "user-configured", "keypair"}:
        raise ValueError(
            "SF_AUTHENTICATOR must be 'externalbrowser', 'user-configured', or 'keypair'."
        )

    required = {
        "SF_ACCOUNT": SF_ACCOUNT,
        "SF_USER": SF_USER,
        "SF_ROLE": SF_ROLE,
        "SF_WAREHOUSE": SF_WAREHOUSE,
        "SF_DATABASE": SF_DATABASE,
        "SF_SCHEMA": SF_SCHEMA,
    }
    if SF_AUTHENTICATOR == "keypair":
        required["SF_PRIVATE_KEY_FILE"] = SF_PRIVATE_KEY_FILE
    elif SF_AUTHENTICATOR == "user-configured":
        required["SF_PASSWORD"] = SF_PASSWORD

    missing = [name for name, value in required.items() if not value]
    if missing:
        raise ValueError(
            "Fill in the missing Snowflake setting(s) in the configuration block: "
            + ", ".join(missing)
        )
    if SF_AUTHENTICATOR == "keypair" and not Path(SF_PRIVATE_KEY_FILE).expanduser().is_file():
        raise ValueError(f"Snowflake private-key file was not found: {Path(SF_PRIVATE_KEY_FILE).expanduser()}")

def snowflake_connection_parameters() -> dict[str, str]:
    """Build connector parameters for the selected Snowflake authenticator."""
    validate_snowflake_configuration()
    parameters = {
        "account": SF_ACCOUNT,
        "user": SF_USER,
        "role": SF_ROLE,
        "warehouse": SF_WAREHOUSE,
        "database": SF_DATABASE,
        "schema": SF_SCHEMA,
        "login_timeout": SF_LOGIN_TIMEOUT,
        "network_timeout": SF_NETWORK_TIMEOUT,
        "socket_timeout": SF_SOCKET_TIMEOUT,
    }
    if SF_AUTHENTICATOR == "externalbrowser":
        parameters["authenticator"] = "externalbrowser"
    elif SF_AUTHENTICATOR == "keypair":
        parameters["private_key_file"] = SF_PRIVATE_KEY_FILE
        if SF_PRIVATE_KEY_FILE_PWD:
            parameters["private_key_file_pwd"] = SF_PRIVATE_KEY_FILE_PWD
    else:
        parameters["user-configured"] = SF_PASSWORD
    return parameters

PIPELINE_CAP = 500_000
SAMPLE_SIZE  = 200
RESULTS_DIR  = Path("results")
RESULTS_DIR.mkdir(exist_ok=True)

# One run ID per invocation — shared across all datasets and models in this run
_RUN_ID = datetime.now().strftime("%Y%m%d_%H%M%S_") + str(int(__import__("time").time() * 1000) % 1000).zfill(3)
print(f"[run_id] {_RUN_ID}")

# =============================================================================
# SCHEMA MAPPING HELPERS
# =============================================================================

STOP_WORDS = [
    "of", "the", "at", "in", "on", "a", "an", "and", "or",
    "for", "to", "from", "with", "by", "is", "are", "was",
]

ABBREVIATIONS = {
    "id": "identifier", "num": "number", "ref": "reference",
    "desc": "description", "addr": "address", "auth": "authority",
    "dist": "district", "loc": "location", "lat": "latitude",
    "lng": "longitude", "lon": "longitude", "dt": "date",
    "ts": "timestamp", "qty": "quantity", "amt": "amount",
    "val": "value", "pct": "percent", "avg": "average",
    "imdb": "internet movie database",
    "tomatoes": "rotten tomatoes",
    "fhrs": "food hygiene rating scheme",
    "fsa": "food standards agency",
    "lr": "land registry", "ppd": "price paid data",
    "paon": "primary addressable object name",
    "saon": "secondary addressable object name",
    "lsoa": "lower layer super output area",
}

PII_KEYWORDS = {
    "name", "email", "phone", "address", "postcode", "zip", "dob",
    "birth", "ssn", "passport", "national_id", "ip", "gender",
    "salary", "account", "card", "iban", "sort_code",
    "latitude", "longitude", "lat", "lng", "lon",
}


def normalize_name(name: str) -> str:
    name = re.sub(r"([a-z])([A-Z])", r"\1 \2", name)
    name = name.lower()
    name = name.replace("_", " ").replace("-", " ").replace(".", " ")
    name = re.sub(r"[^a-z0-9 ]", "", name)
    words = [ABBREVIATIONS.get(w, w) for w in name.split()]
    words = [w for w in words if w not in STOP_WORDS]
    return " ".join(words)


def sanitise_col(name: str) -> str:
    name = re.sub(r"([a-z])([A-Z])", r"\1_\2", str(name))
    name = re.sub(r"[^a-zA-Z0-9_]", "_", name)
    name = re.sub(r"_+", "_", name).strip("_")
    return name.upper()[:128]


def detect_pii(field_name: str) -> bool:
    lower = field_name.lower()
    return any(kw in lower for kw in PII_KEYWORDS)


def infer_sql_type(values: list) -> str:
    non_null = [v for v in values if v is not None and v != ""]
    if not non_null:
        return "STRING"
    sample = non_null[:50]
    if all(isinstance(v, bool) for v in sample):
        return "BOOLEAN"
    if all(isinstance(v, int) for v in sample):
        return "INTEGER"
    if all(isinstance(v, float) for v in sample):
        return "FLOAT"
    date_patterns = [
        r"^\d{4}-\d{2}-\d{2}$",
        r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}",
        r"^\d{2}/\d{2}/\d{4}$",
    ]
    str_sample = [str(v) for v in sample[:20]]
    for pat in date_patterns:
        if all(re.match(pat, s) for s in str_sample if s):
            return "TIMESTAMP"
    return "STRING"


# =============================================================================
# DOCUMENT FLATTENING
# =============================================================================

def flatten_doc(doc: dict, prefix: str = "", sep: str = "_") -> dict:
    result = {}
    for k, v in doc.items():
        col = "MONGO_ID" if k == "_id" else sanitise_col(
            f"{prefix}{sep}{k}" if prefix else k
        )
        if isinstance(v, dict):
            result.update(flatten_doc(v, prefix=col, sep=sep))
        elif isinstance(v, list):
            result[col] = (
                json.dumps(v, default=str) if v and isinstance(v[0], dict)
                else (", ".join(str(i) for i in v) if v else None)
            )
        else:
            result[col] = v
    return result


# =============================================================================
# STAGE 1: DISCOVERY & PROFILING
# =============================================================================

def stage1_discovery(collection_name: str) -> dict:
    t0     = time.time()
    client = pymongo.MongoClient(MONGO_URI)
    db     = client[MONGO_DB]
    col    = db[collection_name]

    total_docs = col.count_documents({})
    sample     = list(col.find({}).limit(SAMPLE_SIZE))
    try:
        mongo_server_info = client.server_info()
    except Exception as exc:
        mongo_server_info = {"version": "not-recorded", "error": str(exc)}
    client.close()

    all_flat     = [flatten_doc(doc) for doc in sample]
    field_names  = set()
    for flat in all_flat:
        field_names.update(flat.keys())

    field_samples: dict = {f: [] for f in field_names}
    for flat in all_flat:
        for f in field_names:
            if f in flat and flat[f] is not None:
                field_samples[f].append(flat[f])

    nested_fields = [
        sanitise_col(k) for k, v in (sample[0].items() if sample else [])
        if isinstance(v, dict)
    ]

    return {
        "collection":    collection_name,
        "total_docs":    total_docs,
        "total_fields":  len(field_names),
        "fields":        sorted(field_names),
        "field_samples": {k: v[:10] for k, v in field_samples.items()},
        "sample_documents": sample[:20],
        "nested_fields": nested_fields,
        "dataset_version": os.getenv(f"DATASET_VERSION_{collection_name.upper()}", os.getenv("DATASET_VERSION", "not-recorded-by-source-adapter")),
        "source_revision": mongo_server_info.get("version", "not-recorded"),
        "database_product_version": mongo_server_info.get("version", "not-recorded"),
        "container_image_identifier": os.getenv("MONGODB_CONTAINER_IMAGE_IDENTIFIER", "not-recorded-by-source-adapter"),
        "source_snapshot_hash": sha256_value({
            "collection": collection_name,
            "document_count": total_docs,
            "mongo_version": mongo_server_info.get("version", "not-recorded"),
            "discovery_sample": all_flat,
        }),
        "elapsed_s":     round(time.time() - t0, 2),
    }


# =============================================================================
# STAGE 2: SCHEMA MAPPING — model-aware
# =============================================================================

def stage2_schema_mapping(profile: dict, model_info: dict) -> dict:
    """
    Maps MongoDB field names to clean SQL column names using the selected
    sentence-transformer model and cosine similarity.

    The ground truth for NoSQL is the sanitised column name (sanitise_col),
    which is deterministic and identical across all model runs.
    """
    t0            = time.time()
    src_fields    = profile["fields"]
    field_samples = profile["field_samples"]

    candidates = [sanitise_col(f) for f in src_fields]
    norm_src   = [normalize_name(f) for f in src_fields]
    norm_tgt   = [normalize_name(c) for c in candidates]

    # ── Unified cosine similarity via shared_models ──────────────────────────
    mapping, runtime, memory_usage = run_bert_schema_mapping_with_metrics(
        src_fields, candidates, norm_src, norm_tgt, model_info,
        field_samples, detect_pii, infer_sql_type,
    )

    # ── Evaluation baseline is the persisted, versioned structural mapping. ─
    ground_truth_document = load_ground_truth(Path(__file__).resolve().parent, profile["collection"]) or {}
    ground_truth_mapping = ground_truth_document.get("mappings", {})
    y_true = [ground_truth_mapping.get(f, sanitise_col(f)) for f in src_fields]
    y_pred = [mapping[f]["target_col"] for f in src_fields]
    eval_metrics = evaluate_matches(y_true, y_pred)

    elapsed = round(time.time() - t0, 2)

    return {
        "mapping":        mapping,
        "total_fields":   len(mapping),
        "pii_fields":     [k for k, v in mapping.items() if v["pii"]],
        "avg_confidence": round(
            sum(v["confidence"] for v in mapping.values()) / max(len(mapping), 1), 4
        ),
        "elapsed_s":   elapsed,
        "Runtime_s":   runtime,
        "Memory_MB":   memory_usage,
        "Accuracy":    eval_metrics["Accuracy"],
        "Precision":   eval_metrics["Precision"],
        "Recall":      eval_metrics["Recall"],
        "F1-score":    eval_metrics["F1-score"],
        "ground_truth_version": ground_truth_document.get("version", "source-derived-structural-baseline"),
        "ground_truth_interpretation": "Source-derived structural baseline; not evidence of difficult semantic matching.",
    }


# =============================================================================
# STAGE 3: TRANSFORMATION
# =============================================================================

def stage3_transform(collection_name: str, schema_map: dict, run_directory: str | Path | None = None) -> dict:
    # Automated transformation retains the analytical plan as inspectable evidence.
    t0     = time.time()
    client = pymongo.MongoClient(MONGO_URI)
    db     = client[MONGO_DB]
    col    = db[collection_name]

    total_docs = col.count_documents({})
    cap        = min(total_docs, PIPELINE_CAP)
    mapping    = schema_map["mapping"]

    rows, errors = [], 0
    for doc in col.find({}).limit(cap):
        try:
            flat = flatten_doc(doc)
            row  = {}
            for src_col, meta in mapping.items():
                val   = flat.get(src_col)
                sql_t = meta["sql_type"]
                try:
                    if val is None:
                        row[meta["target_col"]] = None
                    elif sql_t == "INTEGER":
                        row[meta["target_col"]] = int(float(val))
                    elif sql_t == "FLOAT":
                        row[meta["target_col"]] = float(val)
                    elif sql_t == "BOOLEAN":
                        row[meta["target_col"]] = bool(val)
                    else:
                        row[meta["target_col"]] = str(val)
                except (ValueError, TypeError):
                    row[meta["target_col"]] = str(val) if val is not None else None
            rows.append(row)
        except Exception:
            errors += 1

    client.close()
    df = pd.DataFrame(rows)
    return {
        "dataframe":        df,
        "source_docs":      total_docs,
        "rows_transformed": len(df),
        "transform_errors": errors,
        "elapsed_s":        round(time.time() - t0, 2),
    }


# =============================================================================
# STAGE 4: LOAD TO SNOWFLAKE
# =============================================================================

def stage4_load(df: pd.DataFrame, table_name: str, run_directory: str | Path | None = None) -> dict:
    # Existing target load executes as part of the automated experiment lifecycle.
    validate_snowflake_configuration()
    t0 = time.time()
    try:
        import snowflake.connector
        from snowflake.connector.pandas_tools import write_pandas

        conn = snowflake.connector.connect(**snowflake_connection_parameters())
        cur = conn.cursor()

        cur.execute(f"USE DATABASE {SF_DATABASE}")
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {SF_DATABASE}.{SF_SCHEMA}")
        cur.execute(f"USE SCHEMA {SF_DATABASE}.{SF_SCHEMA}")

        tbl      = table_name.upper()
        cols_ddl = ", ".join(f'"{c}" VARCHAR' for c in df.columns)
        cur.execute(
            f'CREATE OR REPLACE TABLE "{SF_DATABASE}"."{SF_SCHEMA}"."{tbl}" ({cols_ddl})'
        )

        df_load = df.copy().astype(str)
        df_load.replace({"None": None, "nan": None, "<NA>": None}, inplace=True)

        success, _, nrows, _ = write_pandas(
            conn, df_load, tbl,
            database=SF_DATABASE, schema=SF_SCHEMA,
            auto_create_table=False, overwrite=True,
        )
        conn.close()
        return {"success": success, "rows_loaded": nrows,
                "elapsed_s": round(time.time() - t0, 2), "error": None}

    except Exception as e:
        return {"success": False, "rows_loaded": 0,
                "elapsed_s": round(time.time() - t0, 2), "error": str(e)}


# =============================================================================
# STAGE 5: VALIDATION & SMOKE TESTS
# =============================================================================

SMOKE_TESTS = {
    "sales": [
        {"desc": "Total rows loaded > 0",
         "check": lambda df: len(df) > 0},
        {"desc": "No null purchase method values",
         "check": lambda df: (
             df["PURCHASE_METHOD"].isna().sum() == 0
             if "PURCHASE_METHOD" in df.columns else True)},
    ],
    "movies": [
        {"desc": "Total rows loaded > 0",
         "check": lambda df: len(df) > 0},
        {"desc": "No negative runtime values",
         "check": lambda df: (
             (pd.to_numeric(df["RUNTIME"], errors="coerce").fillna(0) >= 0).all()
             if "RUNTIME" in df.columns else True)},
    ],
    "uk_fsa_food_hygiene": [
        {"desc": "Total rows loaded > 0",
         "check": lambda df: len(df) > 0},
        {"desc": "BusinessName populated in > 95% of rows",
         "check": lambda df: (
             df["BUSINESSNAME"].notna().mean() > 0.95
             if "BUSINESSNAME" in df.columns else True)},
        {"desc": "RatingValue field present",
         "check": lambda df: (
             df["RATINGVALUE"].notna().sum() > 0
             if "RATINGVALUE" in df.columns else True)},
    ],
    "uk_land_registry": [
        {"desc": "Total rows loaded > 0",
         "check": lambda df: len(df) > 0},
        {"desc": "No zero or negative price values",
         "check": lambda df: (
             (pd.to_numeric(df["PRICE"], errors="coerce").fillna(1) > 0).all()
             if "PRICE" in df.columns else True)},
        {"desc": "Deed date populated in > 99% of rows",
         "check": lambda df: (
             df["DEED_DATE"].notna().mean() > 0.99
             if "DEED_DATE" in df.columns else True)},
    ],
}


def stage5_validate(df: pd.DataFrame, load_result: dict,
                    schema_map: dict, source_docs: int,
                    dataset_key: str, run_directory: str | Path | None = None) -> dict:
    # Existing validation records real Level 2 evidence after automated execution.
    t0           = time.time()
    pipeline_cap = min(source_docs, PIPELINE_CAP)
    rc_pass      = load_result["rows_loaded"] >= pipeline_cap * 0.99

    null_issues = [
        {"col": c, "null_rate": round(df[c].isna().mean(), 4)}
        for c in df.columns if df[c].isna().mean() > 0.50
    ]

    expected_targets = {v["target_col"] for v in schema_map["mapping"].values()}
    missing_cols     = sorted(expected_targets - set(df.columns))

    smoke_results = []
    for st in SMOKE_TESTS.get(dataset_key, []):
        try:
            passed = st["check"](df)
        except Exception:
            passed = False
        smoke_results.append({"desc": st["desc"], "pass": bool(passed)})

    smoke_pass_rate = (
        sum(1 for r in smoke_results if r["pass"]) / len(smoke_results)
        if smoke_results else 1.0
    )

    validation_component_passes = [rc_pass, len(null_issues) == 0, len(missing_cols) == 0]
    validation_pass_rate = round(sum(validation_component_passes) / len(validation_component_passes), 4)

    return {
        "validation_pass_rate": validation_pass_rate,
        "row_count": {
            "source_docs": source_docs, "pipeline_cap": pipeline_cap,
            "loaded_rows": load_result["rows_loaded"], "pass": rc_pass,
        },
        "target_data_availability": {
            "target_id": load_result.get("table_id", load_result.get("table")),
            "available": bool(load_result.get("success")),
            "pass": bool(load_result.get("success")),
        },
        "null_checks": {
            "columns_checked":   len(df.columns),
            "high_null_columns": len(null_issues),
            "issues":            null_issues,
            "pass":              len(null_issues) == 0,
        },
        "pii_detection": {
            "pii_fields_detected": len(schema_map["pii_fields"]),
            "fields":              schema_map["pii_fields"],
        },
        "schema_completeness": {
            "expected": len(expected_targets),
            "actual":   len(df.columns),
            "missing":  missing_cols,
            "pass":     len(missing_cols) == 0,
        },
        "smoke_tests":     smoke_results,
        "smoke_pass_rate": round(smoke_pass_rate, 4),
        "elapsed_s":       round(time.time() - t0, 2),
    }


# =============================================================================
# ORCHESTRATOR
# =============================================================================

DATASETS = {
    "sales":               ("sales",               "MongoDB Sample Sales"),
    "movies":              ("movies",              "MongoDB Sample Movies (Mflix)"),
    "uk_fsa_food_hygiene": ("uk_fsa_food_hygiene", "UK FSA Food Hygiene Ratings"),
    "uk_land_registry":    ("uk_land_registry",    "UK Land Registry Price Paid"),
}


def run_migration(dataset_key: str, model_info: dict, repetition: int = 1) -> dict:
    """Execute one automated MongoDB migration run with inspectable evidence."""
    import uuid

    run_id = datetime.now().strftime("%Y%m%d_%H%M%S_") + uuid.uuid4().hex[:8]
    collection, display_name = DATASETS[dataset_key]
    table_name = f"{collection}_snowflake"
    run_dir = get_model_results_dir(RESULTS_DIR / "NoSQL" / dataset_key, model_info) / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    failures = []
    timings = []
    configuration = {
        "repetition": repetition,
        "pipeline_cap": PIPELINE_CAP,
        "sample_size": SAMPLE_SIZE,
        "source_adapter": {"mongo_database": MONGO_DB, "mongo_uri": MONGO_URI},
        "target_adapter": "snowflake",
        "execution_policy": "automated_evidence_and_validation",
    }

    def record_timing(stage: str, elapsed_s: float | None) -> None:
        duration_ms = round(float(elapsed_s or 0) * 1000, 3)
        end = datetime.utcnow()
        start = end.timestamp() - (duration_ms / 1000)
        timings.append({
            "run_id": run_id, "stage": stage,
            "start_time": datetime.utcfromtimestamp(start).isoformat() + "Z",
            "end_time": end.isoformat() + "Z", "duration_ms": duration_ms,
            "duration_definition": "wall_clock_elapsed_time",
        })

    print("\n" + "=" * 70)
    print(f"  Dataset : {display_name}")
    print(f"  Model   : {model_info['name']} ({model_info['id']})")
    print(f"  Target  : SNOWFLAKE | Run: {run_id} | Repetition: {repetition}")
    print("=" * 70)

    profile = {}
    schema_map = {"mapping": {}, "pii_fields": []}
    tx = {"source_docs": 0, "rows_transformed": 0, "transform_errors": 0, "elapsed_s": 0.0}
    load_result = {"success": False, "rows_loaded": 0, "elapsed_s": 0.0, "error": "Not executed"}
    val = {"status": "NOT_EXECUTED", "reason": "No review decision available."}
    try:
        print("  [Recover / Discover] Discovery & Profiling...")
        profile = stage1_discovery(collection)
        profile["source_system_identity"] = "MongoDB"
        profile["dataset_collection_identity"] = collection
        profile["inferred_schema"] = [{
            "field_name": field,
            "inferred_type": infer_sql_type(profile.get("field_samples", {}).get(field, [])),
            "nullable_in_sample": len(profile.get("field_samples", {}).get(field, [])) < SAMPLE_SIZE,
            "nested_path": field if "_" in field else None,
        } for field in profile.get("fields", [])]
        profile["sample_statistics"] = {"sample_size": min(SAMPLE_SIZE, profile.get("total_docs", 0))}
        record_timing("recover_discover", profile.get("elapsed_s"))
        print(f"    {profile['total_docs']:,} docs | {profile['total_fields']} fields")
    except Exception as exc:
        failures.append(failure_record(run_id, "recover_discover", exc, configuration, dataset_key, "snowflake"))

    ground_truth_path = None
    try:
        ground_truth_mappings = {field: sanitise_col(field) for field in profile.get("fields", [])}
        ground_truth_path = write_ground_truth_snapshot(
            Path(__file__).resolve().parent, dataset_key, ground_truth_mappings,
            "Generated target column names from the source structure; this is a structural baseline, not evidence of difficult semantic matching.",
        )
        print(f"  [Analyse / Recommend] Schema mapping ({model_info['name']})...")
        schema_map = stage2_schema_mapping(profile, model_info)
        schema_map["ground_truth_interpretation"] = (
            "Target labels were generated from source structure. Matching accuracy must not be interpreted as difficult semantic matching performance."
        )
        record_timing("analyse_recommend", schema_map.get("elapsed_s"))
    except Exception as exc:
        failures.append(failure_record(run_id, "analyse_recommend", exc, configuration, dataset_key, "snowflake"))

    # Persist source, profile, analysis, mapping, and plan evidence before automated execution.
    gate = prepare_automated_run(
        run_directory=run_dir,
        run_id=run_id,
        source_system="MongoDB",
        target_platform="Snowflake",
        dataset=dataset_key,
        analytical_configuration=model_info,
        source_profile=profile,
        analysis_results=schema_map,
        mapping=schema_map,
    )
    governance_status = gate.governance_status
    execution_schema_map = schema_map

    if not failures:
        try:
            print("  [Plan / Transform] Applying the persisted analytical mapping plan...")
            tx = stage3_transform(collection, execution_schema_map, run_directory=run_dir)
            # Persist only a bounded transformed sample for UI comparison; full data remains in the pipeline.
            tx["target_sample"] = json.loads(tx["dataframe"].head(20).to_json(orient="records", date_format="iso"))
            record_timing("plan_transform", tx.get("elapsed_s"))
            print(f"    {tx['rows_transformed']:,} rows | {tx['transform_errors']} transformation errors")
        except Exception as exc:
            failures.append(failure_record(run_id, "plan_transform", exc, configuration, dataset_key, "snowflake"))
        try:
            print("  [Execute] Loading to target platform...")
            load_result = stage4_load(tx.get("dataframe"), table_name, run_directory=run_dir)
            record_timing("execute", load_result.get("elapsed_s"))
            if not load_result.get("success"):
                failures.append(failure_record(run_id, "execute", load_result.get("error", "Target load failed"), configuration, dataset_key, "snowflake"))
        except Exception as exc:
            failures.append(failure_record(run_id, "execute", exc, configuration, dataset_key, "snowflake"))
        try:
            print("  [Validate] Validation & smoke tests...")
            val = stage5_validate(tx.get("dataframe"), load_result, execution_schema_map, profile.get("total_docs", 0), dataset_key, run_directory=run_dir)
            record_timing("validate", val.get("elapsed_s"))
        except Exception as exc:
            failures.append(failure_record(run_id, "validate", exc, configuration, dataset_key, "snowflake"))
        gate.record_execution({k: v for k, v in tx.items() if k != "dataframe"}, load_result, val)
    execution_status = "EXECUTED" if load_result.get("success") else ("FAILED" if failures else "NOT_EXECUTED")
    validation_aggregation = calculate_validation_status(
        val, execution_succeeded=execution_status == "EXECUTED"
    )
    val.update(validation_aggregation)
    validation_status = validation_aggregation["status"]
    workflow_status = "FAILED" if failures else "OPERATIONALISED"
    result = {
        "run_id": run_id, "dataset": dataset_key, "display_name": display_name,
        "model": model_info["name"], "model_id": model_info["id"], "target": "snowflake",
        "timestamp": datetime.utcnow().isoformat(), "completion_status": workflow_status,
        "workflow_status": workflow_status, "governance_status": governance_status,
        "execution_status": execution_status, "validation_status": validation_status, "validation_status_rule": VALIDATION_STATUS_RULE,
        "overall_pass": validation_status == "PASSED",
        "stages": {
            "discovery": {k: v for k, v in profile.items() if k != "field_samples"},
            "schema_mapping": {k: v for k, v in schema_map.items() if k != "mapping"},
            "transformation": {k: v for k, v in tx.items() if k != "dataframe"},
            "load": load_result, "validation": val,
        },
        "evidence_package": {"directory": str(run_dir)},
    }
    out = run_dir / "snowflake_nosql_migration_results.json"
    out.write_text(json.dumps(result, indent=2, default=str))
    print(f"  Saved evidence package: {run_dir}")
    return result


# =============================================================================
# MAIN
# =============================================================================

def main():
    parser = argparse.ArgumentParser(
        description="NoSQL to Snowflake governed migration experiment (six analytical configurations)"
    )
    parser.add_argument("--dataset", choices=list(DATASETS.keys()), default=None, help="Run one named dataset without prompting.")
    parser.add_argument("--all-datasets", action="store_true", help="Run all datasets without prompting.")
    parser.add_argument("--repetitions", type=int, default=3, help="Repetitions per dataset × analytical configuration (default: 3).")
    parser.add_argument("--all-configurations", action="store_true", help="Run all six analytical configurations without prompting.")
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("--repetitions must be at least 1")
    if args.dataset:
        datasets = [args.dataset]
    elif args.all_datasets:
        datasets = list(DATASETS.keys())
    elif sys.stdin.isatty():
        datasets = choose_datasets(DATASETS)
    else:
        parser.error("Choose --dataset or --all-datasets when standard input is not interactive.")
    models_to_run = list(MODELS.values()) if args.all_configurations else get_model_choice()
    all_results = []
    for model_info in models_to_run:
        for dataset in datasets:
            for repetition in range(1, args.repetitions + 1):
                all_results.append(run_migration(dataset, model_info, repetition))
    summary_dir = RESULTS_DIR / "framework_summaries"
    summary_dir.mkdir(parents=True, exist_ok=True)
    (summary_dir / "latest_nosql_snowflake_invocation.json").write_text(json.dumps(all_results, indent=2, default=str))
    try:
        import framework_analysis
        framework_analysis.generate_all(summary_dir)
    except Exception as exc:
        print(f"  [WARN] Framework summary plot generation failed: {exc}")
    print(f"\nAutomated evidence-and-validation experiment invocation complete. Summary: {summary_dir}")


if __name__ == "__main__":
    main()
