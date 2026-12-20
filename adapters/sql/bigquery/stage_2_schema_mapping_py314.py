#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
=============================================================================
STAGE 2: MAP & DESIGN — AI-Powered Schema Matching (Python 3.14+ Compatible)
=============================================================================
Framework Layer  : Tactical (Process Framework)
Framework Stage  : Stage 2 — Map & Design

Description      : Uses a combination of heuristics and an AI/similarity
                   model to automatically suggest mappings between source and
                   target column names. Supports six selectable models:

                     1. MiniLM        — all-MiniLM-L6-v2       (fast)
                     2. MPNet         — all-mpnet-base-v2      (accurate)
                     3. BGE           — BAAI/bge-small-en-v1.5 (multilingual)
                     4. TF-IDF        — Char n-gram Cosine
                     5. EditDistance  — Levenshtein Similarity
                     6. Jaccard       — Token Jaccard Sim
                     7. Run All Models

                   All models use the same:
                     - Cosine similarity (sentence_transformers util.cos_sim)
                     - Normalisation pipeline
                     - Ground truth from config.py
                     - Output directory structure:
                         results/SQL/<dataset>/<run_id>/stage2/<ModelName>/
                     - All stage metrics merged into the single consolidated
                         results/SQL/<dataset>/<run_id>/sql_migration_results.json

Metrics Recorded : Accuracy, Precision, Recall, F1-score, Runtime, Memory usage
=============================================================================
"""

import argparse
import json
import os
import re
import sys
import time
import warnings
warnings.filterwarnings("ignore")

# Add shared module path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import get_dataset_config
from shared_models import (
    get_model_choice,
    run_bert_schema_mapping_with_metrics,
    evaluate_matches,
)
from framework_evidence import load_ground_truth, write_ground_truth_snapshot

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
# Run ID — generated once per invocation so all datasets in this run share it
# ─────────────────────────────────────────────────────────────────────────────
from datetime import datetime as _dt
_RUN_ID = _dt.now().strftime("%Y%m%d_%H%M%S_") + str(int(__import__("time").time() * 1000) % 1000).zfill(3)

# ─────────────────────────────────────────────────────────────────────────────
# Name normalisation (shared logic — same as shared_models normalise pipeline)
# ─────────────────────────────────────────────────────────────────────────────
STOP_WORDS = ["of", "the", "at", "in", "on", "a", "an", "and", "or", "for", "to", "from", "with", "by"]
ABBREVIATIONS = {
    "acc": "accident", "veh": "vehicle", "cas": "casualty",
    "ped": "pedestrian", "loc": "location", "ref": "reference",
    "man": "manoeuvre", "num": "number", "auth": "authority",
    "dist": "district", "osgr": "ordnance survey grid reference",
    "lsoa": "lower layer super output area",
    "imd": "index of multiple deprivation", "maint": "maintenance",
}


def normalize_name(name: str) -> str:
    """Cleans and standardises a column name for semantic matching."""
    name = name.lower()
    name = name.replace("_", " ").replace("-", " ")
    name = re.sub(r"[^a-z0-9 ]", "", name)
    words = name.split()
    words = [ABBREVIATIONS.get(word, word) for word in words]
    words = [word for word in words if word not in STOP_WORDS]
    return " ".join(words)


# ─────────────────────────────────────────────────────────────────────────────
# Core matching function — uses shared_models for model loading and scoring
# ─────────────────────────────────────────────────────────────────────────────
def run_ai_schema_matching(schema_map: dict, ai_targets: dict, model_info: dict, ground_truth_map: dict | None = None) -> tuple:
    """
    Runs heuristic + AI schema matching for all tables in the dataset.

    Returns
    -------
    results      : dict of per-table match details
    accuracy_pct : float, overall accuracy percentage
    correct      : int, number of correct suggestions
    total        : int, total columns matched
    metrics_ext  : dict with Accuracy, Precision, Recall, F1, Runtime, Memory
    """
    results      = {}
    correct      = 0
    total        = 0
    total_runtime = 0.0
    total_memory  = 0.0
    y_true_all   = []
    y_pred_all   = []

    table_iterator = tqdm(ai_targets.items(), desc="Matching tables", unit="table")

    for table, tgt_cols in table_iterator:
        src_map  = schema_map.get(table, {})
        src_cols = list(src_map.keys())
        if not src_cols or not tgt_cols:
            continue

        norm_src_cols = [normalize_name(c) for c in src_cols]
        norm_tgt_cols = [normalize_name(c) for c in tgt_cols]

        # ── Heuristic pass: exact matches on normalised names ────────────────
        heuristic_matches   = {}
        unmatched_src_indices = list(range(len(src_cols)))

        for i in range(len(src_cols)):
            try:
                match_idx = norm_tgt_cols.index(norm_src_cols[i])
                heuristic_matches[i] = (match_idx, 1.0, [{"target": tgt_cols[match_idx], "similarity": 1.0, "rank": 1}])
                unmatched_src_indices.remove(i)
            except ValueError:
                continue

        # ── AI pass: embedding + cosine similarity for remaining columns ─────
        ai_matches = {}
        if unmatched_src_indices:
            unmatched_src_cols  = [src_cols[i]      for i in unmatched_src_indices]
            norm_unmatched_src  = [norm_src_cols[i] for i in unmatched_src_indices]

            mapping, runtime, memory_usage = run_bert_schema_mapping_with_metrics(
                unmatched_src_cols, tgt_cols,
                norm_unmatched_src, norm_tgt_cols,
                model_info,
            )
            total_runtime += runtime
            total_memory  += memory_usage

            for i, src_idx in enumerate(unmatched_src_indices):
                src_col    = src_cols[src_idx]
                target_col = mapping[src_col]["target_col"]
                confidence = mapping[src_col]["confidence"]
                # Map back to index in tgt_cols
                try:
                    best_tgt_idx = tgt_cols.index(target_col)
                except ValueError:
                    best_tgt_idx = 0
                ai_matches[src_idx] = (best_tgt_idx, confidence, mapping[src_col].get("candidates", []))

        # ── Combine and evaluate ─────────────────────────────────────────────
        table_results = []
        for i, src_col in enumerate(src_cols):
            if i in heuristic_matches:
                best_idx, confidence, candidates = heuristic_matches[i]
            elif i in ai_matches:
                best_idx, confidence, candidates = ai_matches[i]
            else:
                continue

            best_match   = tgt_cols[best_idx]
            ground_truth = (ground_truth_map or {}).get(table, {}).get(src_col, src_map[src_col][0])
            is_correct   = (best_match == ground_truth)

            y_true_all.append(ground_truth)
            y_pred_all.append(best_match)

            if is_correct:
                correct += 1
            total += 1

            table_results.append({
                "source_column":       src_col,
                "ai_suggested_target": best_match,
                "confidence_score":    confidence,
                "ground_truth_target": ground_truth,
                "correct":             is_correct,
                "candidates":          candidates,
                "analytical_method":   model_info["name"],
                "analytical_method_id": model_info["id"],
                "advisory_only":       model_info.get("type") == "embedding",
            })
        results[table] = table_results

    # ── Compute evaluation metrics ───────────────────────────────────────────
    eval_metrics = evaluate_matches(y_true_all, y_pred_all)

    metrics_ext = {
        "Accuracy":     eval_metrics["Accuracy"],
        "Precision":    eval_metrics["Precision"],
        "Recall":       eval_metrics["Recall"],
        "F1-score":     eval_metrics["F1-score"],
        "Runtime_s":    round(total_runtime, 4),
        "Memory_MB":    round(total_memory, 2),
    }

    accuracy_pct = round((correct / total) * 100, 1) if total > 0 else 0.0
    return results, accuracy_pct, correct, total, metrics_ext


# ─────────────────────────────────────────────────────────────────────────────
# Main entry point
# ─────────────────────────────────────────────────────────────────────────────
ALL_DATASETS = ["chicago_taxi", "stats19", "nhs_pca", "companies_house"]


def run_for_dataset(dataset_key: str, model_info: dict) -> dict:
    """Run Stage 2 for a single dataset + model and save results."""
    from pathlib import Path

    cfg          = get_dataset_config(dataset_key)
    schema_map   = cfg["schema_map"]
    ai_targets   = cfg["ai_matching_targets"]
    display_name = cfg["display_name"]
    repository_root = Path(__file__).resolve().parent
    configured_ground_truth = {
        table: {source_column: target_spec[0] for source_column, target_spec in columns.items()}
        for table, columns in schema_map.items()
    }
    ground_truth_path = write_ground_truth_snapshot(
        repository_root, dataset_key, configured_ground_truth,
        "Existing version-controlled config.py schema_map mappings.",
    )
    ground_truth_document = load_ground_truth(repository_root, dataset_key) or {}
    ground_truth_map = ground_truth_document.get("mappings", configured_ground_truth)

    # results/SQL/<dataset>/<run_id>/stage2/<ModelName>/
    output_dir = Path("results") / "SQL" / dataset_key / _RUN_ID / "stage2" / model_info["name"]
    output_dir.mkdir(parents=True, exist_ok=True)

    print("\n" + "=" * 70)
    print(f"STAGE 2: MAP & DESIGN — AI Schema Matching ({model_info['name']})")
    print(f"  Dataset : {display_name}")
    print(f"  Model   : {model_info['id']}")
    print(f"  Outputs : {output_dir}/")
    print("=" * 70)

    stage_start = time.time()

    matching_results, accuracy_pct, correct, total, metrics_ext = run_ai_schema_matching(
        schema_map, ai_targets, model_info, ground_truth_map
    )

    total_time = round(time.time() - stage_start, 2)

    # ── Save matching report ─────────────────────────────────────────────────
    report_path = output_dir / "ai_matching_report.json"
    with open(report_path, "w") as f:
        json.dump(matching_results, f, indent=2)

    # ── Save metrics ─────────────────────────────────────────────────────────
    metrics = {
        "run_id":                   _RUN_ID,
        "stage":                    "2 - Map & Design",
        "model":                    model_info["name"],
        "model_id":                 model_info["id"],
        "dataset":                  dataset_key,
        "display_name":             display_name,
        "total_columns_matched":    total,
        "ai_correct_suggestions":   correct,
        "ai_matching_accuracy_pct": accuracy_pct,
        "Accuracy":                 metrics_ext["Accuracy"],
        "Precision":                metrics_ext["Precision"],
        "Recall":                   metrics_ext["Recall"],
        "F1-score":                 metrics_ext["F1-score"],
        "Runtime_s":                metrics_ext["Runtime_s"],
        "Memory_MB":                metrics_ext["Memory_MB"],
        "total_stage_time_seconds": total_time,
        "ground_truth_path": str(ground_truth_path),
        "ground_truth_version": ground_truth_document.get("version", "existing-config-v1"),
    }
    metrics_path = output_dir / "stage2_metrics.json"
    with open(metrics_path, "w") as f:
        json.dump(metrics, f, indent=2)

    # ── Merge into shared single-file-per-run result (NoSQL pattern) ──────────
    shared_path = Path("results") / "SQL" / dataset_key / _RUN_ID / "sql_migration_results.json"
    try:
        shared = json.loads(shared_path.read_text()) if shared_path.exists() else {}
    except Exception:
        shared = {}
    shared.setdefault("run_id", _RUN_ID)
    shared.setdefault("dataset", dataset_key)
    shared.setdefault("display_name", display_name)
    shared.setdefault("target", "bigquery")
    shared.setdefault("stages", {})
    shared["stages"].setdefault("stage2", {})
    shared["stages"]["stage2"][model_info["name"]] = metrics
    with open(shared_path, "w") as f:
        json.dump(shared, f, indent=2)

    print("\n" + "=" * 70)
    print(f"STAGE 2 COMPLETE — {model_info['name']} | {display_name}")
    print(f"  Accuracy  : {accuracy_pct}%  ({correct}/{total} correct)")
    print(f"  Precision : {metrics_ext['Precision']}")
    print(f"  Recall    : {metrics_ext['Recall']}")
    print(f"  F1-score  : {metrics_ext['F1-score']}")
    print(f"  Runtime   : {metrics_ext['Runtime_s']}s")
    print(f"  Memory    : {metrics_ext['Memory_MB']} MB")
    print(f"  Total time: {total_time:.1f}s")
    print(f"  Saved to  : {output_dir}/")
    print(f"  Shared    : {shared_path}")
    print("=" * 70)
    return metrics


def main():
    parser = argparse.ArgumentParser(
        description="Stage 2: AI Schema Matching — MiniLM / MPNet / BGE / TF-IDF / EditDist / Jaccard"
    )
    parser.add_argument(
        "--dataset",
        choices=ALL_DATASETS,
        default=None,
        help="Dataset to run (default: all datasets).",
    )
    args = parser.parse_args()

    # Honour a run ID injected by run_pipeline.py so all stages share one ID.
    global _RUN_ID
    _RUN_ID = os.environ.get("SQL_PIPELINE_RUN_ID", _RUN_ID)

    datasets_to_run = [args.dataset] if args.dataset else ALL_DATASETS

    # ── Model selection menu ──────────────────────────────────────────
    models_to_run = get_model_choice()

    for model_info in models_to_run:
        print(f"\n{'=' * 70}")
        print(f"  Model: {model_info['name']} — running {len(datasets_to_run)} dataset(s)")
        print(f"{'=' * 70}")
        for dataset_key in datasets_to_run:
            run_for_dataset(dataset_key, model_info)

    print("\nAll runs complete.")


if __name__ == "__main__":
    main()
