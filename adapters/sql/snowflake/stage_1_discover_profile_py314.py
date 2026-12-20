#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
=============================================================================
STAGE 1: DISCOVER & PROFILE (Python 3.14+ Compatible)
=============================================================================
Framework Layer  : Tactical (Process Framework)
Framework Stage  : Stage 1 — Discover & Profile

Description      : Connects to the source MySQL database, profiles each
                   table using a custom pandas-based profiler, and flags
                   potential PII columns using a regex/keyword detector.
                   Generates an HTML report per table and JSON metrics for
                   the academic paper.

                   NOTE: This version is fully compatible with Python 3.14+.
                   It does NOT require ydata-profiling or spaCy.
=============================================================================
"""

import argparse
import json
import math
import os
import re
import time
import warnings
warnings.filterwarnings("ignore")

import pandas as pd
from datetime import datetime as _dt
from sqlalchemy import create_engine, text

from config import get_dataset_config, DB_CONFIG

# One run ID per invocation — generated at module load time
_RUN_ID = _dt.now().strftime("%Y%m%d_%H%M%S_") + str(int(__import__("time").time() * 1000) % 1000).zfill(3)
print(f"[run_id] {_RUN_ID}")

try:
    from tqdm import tqdm
except ImportError:
    print("\nERROR: tqdm is not installed. Please install it with: pip install tqdm")
    # Create a dummy tqdm class if not installed so the script doesn't crash
    class tqdm:
        def __init__(self, iterable, *args, **kwargs):
            self.iterable = iterable
        def __iter__(self):
            return iter(self.iterable)
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass
        def update(self, n=1):
            pass

# ─────────────────────────────────────────────────────────────────────────────
# Custom JSON encoder — converts all NumPy / pandas types to plain Python types
# ─────────────────────────────────────────────────────────────────────────────
class SafeJSONEncoder(json.JSONEncoder):
    def default(self, obj):
        try:
            import numpy as np
            if isinstance(obj, (np.integer,)): return int(obj)
            if isinstance(obj, (np.floating,)): return float(obj) if not (math.isnan(obj) or math.isinf(obj)) else None
            if isinstance(obj, (np.bool_,)): return bool(obj)
            if isinstance(obj, (np.ndarray,)): return obj.tolist()
        except ImportError: pass
        if isinstance(obj, float): return obj if not (math.isnan(obj) or math.isinf(obj)) else None
        try:
            import pandas as pd
            if isinstance(obj, pd.Timestamp): return str(obj)
            if obj is pd.NaT: return None
        except ImportError: pass
        return super().default(obj)

def safe_json_dump(data, filepath, indent=2):
    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=indent, cls=SafeJSONEncoder)

# ─────────────────────────────────────────────────────────────────────────────
# Core profiling function
# ─────────────────────────────────────────────────────────────────────────────
def profile_dataframe(df: pd.DataFrame) -> dict:
    profile = {"table": {}, "columns": {}}
    profile["table"] = {
        "rows": int(len(df)),
        "columns": int(len(df.columns)),
        "memory_usage_mb": round(float(df.memory_usage(deep=True).sum()) / 1024**2, 2),
    }
    for col in tqdm(df.columns, desc="  - Profiling columns", leave=False, unit="col"):
        series = df[col]
        stats = {
            "dtype": str(series.dtype),
            "nulls": int(series.isnull().sum()),
            "null_pct": round(float(series.isnull().mean()) * 100, 2),
            "unique": int(series.nunique()),
        }
        if pd.api.types.is_numeric_dtype(series):
            non_null = series.dropna()
            stats["min"] = float(non_null.min()) if len(non_null) > 0 else None
            stats["max"] = float(non_null.max()) if len(non_null) > 0 else None
            stats["mean"] = float(non_null.mean()) if len(non_null) > 0 else None
            stats["std"] = float(non_null.std()) if len(non_null) > 0 else None
            for k in ("min", "max", "mean", "std"): # Replace NaN/Inf
                v = stats[k]
                if v is not None and (math.isnan(v) or math.isinf(v)): stats[k] = None
        elif pd.api.types.is_datetime64_any_dtype(series):
            stats["min"] = str(series.min())
            stats["max"] = str(series.max())
        else:
            top5 = series.value_counts().nlargest(5)
            stats["top_5_values"] = {str(k): int(v) for k, v in top5.to_dict().items()}
        profile["columns"][col] = stats
    return profile

# ─────────────────────────────────────────────────────────────────────────────
# PII detection using regex + keyword rules from config.py
# ─────────────────────────────────────────────────────────────────────────────
def detect_pii(df: pd.DataFrame, pii_rules: dict) -> list:
    pii_report = []
    pii_columns_found = set()
    for col in tqdm(df.columns, desc="  - Scanning for PII", leave=False, unit="col"):
        col_lower = col.lower()
        for rule_name, rule_def in pii_rules.items():
            if col in pii_columns_found: break
            if any(kw in col_lower for kw in rule_def.get("keywords", [])):
                pii_report.append({"column": col, "reason": f"Column name keyword match: \'{rule_name}\'"})
                pii_columns_found.add(col)
                break
            if "regex" in rule_def:
                sample = df[col].dropna().astype(str).head(100)
                try:
                    if any(re.search(rule_def["regex"], val) for val in sample):
                        pii_report.append({"column": col, "reason": f"Data value regex match: \'{rule_name}\'"})
                        pii_columns_found.add(col)
                        break
                except re.error: pass
    return pii_report

# ─────────────────────────────────────────────────────────────────────────────
# HTML report generator
# ─────────────────────────────────────────────────────────────────────────────
def generate_html_report(profile: dict, pii_results: list, table_name: str, output_path: str):
    pii_cols = {r["column"] for r in pii_results}
    pii_section = ""
    if pii_results:
        rows = "".join("<tr><td><code>" + r["column"] + "</code></td><td>" + r["reason"] + "</td></tr>" for r in pii_results)
        pii_section = f"<h2>PII Detection Results</h2><p><strong>{len(pii_results)}</strong> potential PII column(s) detected.</p><table><tr><th>Column</th><th>Reason</th></tr>{rows}</table>"
    else:
        pii_section = "<h2>PII Detection Results</h2><p>No PII columns detected.</p>"
    col_rows = ""
    for col_name, stats in profile["columns"].items():
        pii_class = ' class="pii"' if col_name in pii_cols else ""
        stat_items = ""
        for key, val in stats.items():
            if key == "top_5_values":
                inner = "".join(f"<li><code>{k}</code>: {v:,}</li>" for k, v in val.items())
                stat_items += f"<li><strong>top_5_values:</strong><ul>{inner}</ul></li>"
            else:
                display = f"{val:,}" if isinstance(val, int) and key not in ("null_pct",) else val
                stat_items += f"<li><strong>{key}:</strong> {display}</li>"
        col_rows += f"<tr{pii_class}><td><code>{col_name}</code></td><td><ul>{stat_items}</ul></td></tr>"
    html = f"""<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"UTF-8\"><title>Profile: {table_name}</title><style>body{{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;margin:2em;color:#333;background:#fafafa}}h1{{color:#1a1a2e;border-bottom:3px solid #4a90d9;padding-bottom:8px}}h2{{color:#2c3e50;border-bottom:1px solid #ddd;padding-bottom:4px;margin-top:2em}}table{{border-collapse:collapse;width:100%;margin-bottom:1.5em;box-shadow:0 1px 4px rgba(0,0,0,0.1);background:#fff}}th,td{{border:1px solid #ddd;padding:10px 14px;text-align:left;vertical-align:top}}th{{background:#4a90d9;color:#fff;font-weight:600}}tr:nth-child(even){{background:#f7f9fc}}code{{background:#eef2f7;padding:2px 6px;border-radius:4px;font-size:0.9em}}.pii{{background:#fff0f0 !important}}.pii td:first-child code{{color:#c0392b;font-weight:bold}}ul{{margin:0;padding-left:1.2em}}li{{margin:2px 0}}</style></head><body><h1>Profile: <code>{table_name}</code></h1><h2>Table Summary</h2><table><tr><th>Metric</th><th>Value</th></tr><tr><td>Rows</td><td>{profile['table']['rows']:,}</td></tr><tr><td>Columns</td><td>{profile['table']['columns']}</td></tr><tr><td>Memory Usage</td><td>{profile['table']['memory_usage_mb']} MB</td></tr><tr><td>PII Flagged</td><td>{len(pii_results)}</td></tr></table>{pii_section}<h2>Column Statistics</h2><p>Columns in <span style=\"background:#fff0f0;padding:2px 6px;\">red</span> have potential PII.</p><table><tr><th>Column</th><th>Statistics</th></tr>{col_rows}</table></body></html>"""
    with open(output_path, "w", encoding="utf-8") as f:
        f.write(html)

# ─────────────────────────────────────────────────────────────────────────────
# Main entry point
# ─────────────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="Stage 1: Discover & Profile (Python 3.14+)")
    parser.add_argument("--dataset", required=True, choices=["chicago_taxi", "stats19", "nhs_pca", "companies_house"], help="Dataset to profile.")
    args = parser.parse_args()

    # Honour a run ID injected by run_pipeline.py so all stages share one ID.
    global _RUN_ID
    _RUN_ID = os.environ.get("SQL_PIPELINE_RUN_ID", _RUN_ID)

    cfg = get_dataset_config(args.dataset)
    db_name = cfg["db_name"]
    # Canonical single run directory — all stages write here.
    output_dir = os.path.join("results", "SQL", args.dataset, _RUN_ID)
    os.makedirs(output_dir, exist_ok=True)

    print("=" * 70)
    print("STAGE 1: DISCOVER & PROFILE (Python 3.14+ Compatible)")
    print(f"  Dataset : {cfg['display_name']}")
    print(f"  Outputs : ./{output_dir}/")
    print("=" * 70)

    stage_start = time.time()
    db = DB_CONFIG
    url = f"mysql+pymysql://{db['user']}:{db['user-configured']}@{db['host']}:{db['port']}/{db_name}"
    engine = create_engine(url)

    all_profiles = {}
    all_pii = {}
    total_rows = 0
    total_null_cols = 0

    with engine.connect() as conn:
        table_names = list(cfg["schema_map"].keys())
        for table_name in tqdm(table_names, desc="Processing tables", unit="table"):
            try:
                df = pd.read_sql(text(f"SELECT * FROM `{table_name}`"), conn)
                total_rows += len(df)
                profile = profile_dataframe(df)
                all_profiles[table_name] = profile
                total_null_cols += sum(1 for c in profile["columns"].values() if c["nulls"] > 0)
                pii_results = detect_pii(df, cfg.get("pii_rules", {}))
                all_pii[table_name] = pii_results
                report_path = os.path.join(output_dir, f"{table_name}_profile.html")
                generate_html_report(profile, pii_results, table_name, report_path)
            except Exception as e:
                print(f"\nERROR processing table \'{table_name}\': {e}")
                raise

    total_time = round(time.time() - stage_start, 2)
    safe_json_dump(all_profiles, os.path.join(output_dir, "profiling_summary.json"))
    safe_json_dump(all_pii, os.path.join(output_dir, "pii_detection_report.json"))

    stage1_metrics = {
        "run_id": _RUN_ID,
        "stage": "1 - Discover & Profile",
        "dataset": cfg["display_name"],
        "total_tables_profiled": len(all_profiles),
        "total_rows_scanned": total_rows,
        "total_columns_with_nulls": total_null_cols,
        "total_pii_columns_flagged": sum(len(v) for v in all_pii.values()),
        "total_stage_time_seconds": total_time,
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
    shared.setdefault("display_name", cfg["display_name"])
    shared.setdefault("target", "snowflake")
    shared.setdefault("stages", {})
    shared["stages"]["stage1"] = stage1_metrics
    safe_json_dump(shared, shared_path)

    print("\n" + "=" * 70)
    print("STAGE 1 COMPLETE")
    print(f"  Total time: {total_time:.1f} seconds")
    print(f"  Outputs saved to: ./{output_dir}/")
    print(f"  Shared result  : {shared_path}  (all stages for this run)")
    print("=" * 70)

if __name__ == "__main__":
    main()
