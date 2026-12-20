#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
=============================================================================
SHARED MODELS MODULE — Unified Embedding Model Selection & Evaluation
=============================================================================
Description : Central module used by all 4 migration repositories.
              Provides:
                - Numbered model selection menu (MiniLM, TF-IDF, Edit Distance, or All three)
                - Unified BERT/sentence-transformer schema matching with
                  cosine similarity (identical across all repos)
                - Alternative similarity metrics: TF-IDF and Edit Distance
                - Evaluation metrics: Accuracy, Precision, Recall, F1-score
                - Runtime and Memory usage tracking
                - Per-model result directory management

Models Supported
----------------
  1. MiniLM  — all-MiniLM-L6-v2   (fast, ~90MB)
  2. TF-IDF  — Character n-gram TF-IDF Cosine Similarity
  3. EditDist— Levenshtein Edit Distance Similarity

Usage
-----
  from shared_models import get_model_choice, run_bert_schema_mapping_with_metrics, evaluate_matches

Design Principles
-----------------
  - Same similarity matching structure for embeddings and alternative metrics
  - Same normalisation pipeline (lowercase, remove stop words)
  - Same ground truth comparison logic across all repos
  - Results saved under results/<ModelName>/ per repo
=============================================================================
"""

import os
import sys
import time
import psutil

# ─────────────────────────────────────────────────────────────────────────────
# COSINE SIMILARITY THRESHOLD (shared across all repos)
# ─────────────────────────────────────────────────────────────────────────────
COSINE_THRESHOLD = 0.0  # Accept best match regardless of score (argmax strategy)

# ─────────────────────────────────────────────────────────────────────────────
# MODEL REGISTRY
# ─────────────────────────────────────────────────────────────────────────────
MODELS = {
    "1": {"name": "MiniLM", "id": "all-MiniLM-L6-v2", "type": "embedding"},
    "2": {"name": "TF-IDF", "id": "tfidf-char-wb", "type": "tfidf"},
    "3": {"name": "EditDistance", "id": "levenshtein", "type": "edit_distance"},
}


# ─────────────────────────────────────────────────────────────────────────────
# MODEL SELECTION MENU
# ─────────────────────────────────────────────────────────────────────────────
def get_model_choice() -> list:
    """
    Displays a numbered menu and returns a list of model dicts.
    Option 4 returns all three allowed models.
    """
    print("\n" + "=" * 60)
    print("  SELECT EMBEDDING/SIMILARITY MODEL FOR SCHEMA MATCHING")
    print("=" * 60)
    print("  1. MiniLM        — all-MiniLM-L6-v2        (~90 MB, fast)")
    print("  2. TF-IDF        — Char n-gram Cosine      (fast, statistical)")
    print("  3. Edit Distance — Levenshtein Similarity  (string distance)")
    print("  4. Run All Three")
    print("=" * 60)

    choice = input("  Enter choice (1-4): ").strip()

    if choice == "4":
        print("  Running all 3 allowed methods...\n")
        return list(MODELS.values())
    elif choice in MODELS:
        selected = MODELS[choice]
        print(f"  Selected: {selected['name']} ({selected['id']})\n")
        return [selected]
    else:
        print("  Invalid choice — defaulting to MiniLM.\n")
        return [MODELS["1"]]


# ─────────────────────────────────────────────────────────────────────────────
# HELPER METRICS
# ─────────────────────────────────────────────────────────────────────────────
def levenshtein_distance(s1, s2):
    if len(s1) < len(s2):
        return levenshtein_distance(s2, s1)
    if len(s2) == 0:
        return len(s1)
    previous_row = range(len(s2) + 1)
    for i, c1 in enumerate(s1):
        current_row = [i + 1]
        for j, c2 in enumerate(s2):
            insertions = previous_row[j + 1] + 1
            deletions = current_row[j] + 1
            substitutions = previous_row[j] + (c1 != c2)
            current_row.append(min(insertions, deletions, substitutions))
        previous_row = current_row
    return previous_row[-1]

def jaccard_similarity(s1, s2):
    set1 = set(s1.split()) if ' ' in s1 else set(s1)
    set2 = set(s2.split()) if ' ' in s2 else set(s2)
    intersection = len(set1.intersection(set2))
    union = len(set1.union(set2))
    return float(intersection) / union if union > 0 else 0.0


# ─────────────────────────────────────────────────────────────────────────────
# UNIFIED SCHEMA MATCHING ENGINE
# ─────────────────────────────────────────────────────────────────────────────
def run_bert_schema_mapping_with_metrics(
    src_fields: list,
    candidates: list,
    norm_src: list,
    norm_tgt: list,
    model_info: dict,
    field_samples: dict = None,
    detect_pii_fn=None,
    infer_sql_type_fn=None,
) -> tuple:
    """
    Runs schema matching based on the selected model type.

    Parameters
    ----------
    src_fields    : list of source column/field names
    candidates    : list of target column/field names (ground truth pool)
    norm_src      : normalised source names (same order as src_fields)
    norm_tgt      : normalised target names (same order as candidates)
    model_info    : dict with keys 'name', 'id', and 'type'
    field_samples : (NoSQL only) dict of {field: [sample_values]}
    detect_pii_fn : (NoSQL only) callable(field_name) -> bool
    infer_sql_type_fn : (NoSQL only) callable(values) -> str

    Returns
    -------
    mapping       : dict {src_field: {"target_col", "confidence", ...}}
    runtime_s     : float, seconds taken for encode + match
    memory_mb     : float, MB of RSS increase during encode + match
    """
    print(f"  [Stage 2] Loading {model_info['name']} ({model_info['id']})...")

    process    = psutil.Process(os.getpid())
    mem_before = process.memory_info().rss / (1024 ** 2)
    t0         = time.time()

    model_type = model_info.get("type", "embedding")
    
    # ── Calculate Scores based on Model Type ─────────────────────────────────
    import numpy as np
    scores = np.zeros((len(norm_src), len(norm_tgt)))
    
    if model_type == "embedding":
        try:
            from sentence_transformers import SentenceTransformer, util
        except ImportError:
            raise ImportError(
                "sentence-transformers is not installed.\n"
                "Run: pip install sentence-transformers"
            )
        model = SentenceTransformer(model_info["id"])
        src_emb = model.encode(norm_src, convert_to_tensor=True, show_progress_bar=False)
        tgt_emb = model.encode(norm_tgt, convert_to_tensor=True, show_progress_bar=False)
        # util.cos_sim returns a torch tensor, convert to numpy for uniform handling
        scores = util.cos_sim(src_emb, tgt_emb).cpu().numpy()
        
    elif model_type == "tfidf":
        from sklearn.feature_extraction.text import TfidfVectorizer
        from sklearn.metrics.pairwise import cosine_similarity
        tfidf_vectorizer = TfidfVectorizer(analyzer='char_wb', ngram_range=(2, 4))
        all_texts = norm_src + norm_tgt
        tfidf_vectorizer.fit(all_texts)
        src_tfidf = tfidf_vectorizer.transform(norm_src)
        tgt_tfidf = tfidf_vectorizer.transform(norm_tgt)
        scores = cosine_similarity(src_tfidf, tgt_tfidf)
        
    elif model_type == "edit_distance":
        for i, s1 in enumerate(norm_src):
            for j, s2 in enumerate(norm_tgt):
                dist = levenshtein_distance(s1, s2)
                max_len = max(len(s1), len(s2))
                sim = 1.0 - (dist / max_len) if max_len > 0 else 1.0
                scores[i, j] = sim
                
    elif model_type == "jaccard":
        for i, s1 in enumerate(norm_src):
            for j, s2 in enumerate(norm_tgt):
                scores[i, j] = jaccard_similarity(s1, s2)

    runtime_s  = round(time.time() - t0, 4)
    mem_after  = process.memory_info().rss / (1024 ** 2)
    memory_mb  = round(mem_after - mem_before, 2)

    mapping      = {}
    used_targets = {}

    for i, src_field in enumerate(src_fields):
        best_idx   = int(scores[i].argmax())
        confidence = round(float(scores[i][best_idx]), 4)
        target_col = candidates[best_idx]

        # Deduplicate target columns
        if target_col in used_targets and used_targets[target_col] != src_field:
            suffix  = 2
            new_tgt = f"{target_col}_{suffix}"
            while new_tgt in used_targets:
                suffix += 1
                new_tgt = f"{target_col}_{suffix}"
            target_col = new_tgt

        used_targets[target_col] = src_field

        ranked_indices = sorted(
            range(len(candidates)), key=lambda idx: float(scores[i][idx]), reverse=True
        )[: min(3, len(candidates))]
        ranked_candidates = [
            {
                "target": candidates[idx],
                "similarity": round(float(scores[i][idx]), 4),
                "rank": rank,
            }
            for rank, idx in enumerate(ranked_indices, start=1)
        ]
        entry = {
            "target_col": target_col,
            "confidence": confidence,
            "candidates": ranked_candidates,
            "analytical_method": model_info.get("name"),
            "analytical_method_id": model_info.get("id"),
            "analytical_configuration_type": model_type,
            "advisory_only": True,
            "review_required": True,
        }

        # NoSQL-specific fields
        if field_samples is not None and detect_pii_fn and infer_sql_type_fn:
            entry["sql_type"] = infer_sql_type_fn(field_samples.get(src_field, []))
            entry["pii"]      = detect_pii_fn(src_field)

        mapping[src_field] = entry

    print(f"  [Stage 2] {model_info['name']} done — "
          f"{runtime_s}s | Δmem {memory_mb:+.1f} MB")

    return mapping, runtime_s, memory_mb


# ─────────────────────────────────────────────────────────────────────────────
# EVALUATION METRICS
# ─────────────────────────────────────────────────────────────────────────────
def evaluate_matches(y_true: list, y_pred: list) -> dict:
    """
    Computes Accuracy, Precision (macro), Recall (macro), F1-score (macro).

    Parameters
    ----------
    y_true : list of ground-truth target column names
    y_pred : list of model-predicted target column names

    Returns
    -------
    dict with keys: Accuracy, Precision, Recall, F1-score
    """
    try:
        from sklearn.metrics import (
            accuracy_score, precision_score, recall_score, f1_score
        )
    except ImportError:
        raise ImportError(
            "scikit-learn is not installed.\n"
            "Run: pip install scikit-learn"
        )

    if not y_true:
        return {"Accuracy": 0.0, "Precision": 0.0, "Recall": 0.0, "F1-score": 0.0}

    accuracy  = round(float(accuracy_score(y_true, y_pred)), 4)
    precision = round(float(precision_score(y_true, y_pred, average="macro", zero_division=0)), 4)
    recall    = round(float(recall_score(y_true, y_pred, average="macro", zero_division=0)), 4)
    f1        = round(float(f1_score(y_true, y_pred, average="macro", zero_division=0)), 4)

    return {
        "Accuracy":  accuracy,
        "Precision": precision,
        "Recall":    recall,
        "F1-score":  f1,
    }


# ─────────────────────────────────────────────────────────────────────────────
# RESULT DIRECTORY HELPER
# ─────────────────────────────────────────────────────────────────────────────
def get_model_results_dir(base_dir, model_info: dict):
    """
    Returns a Path object for results/<ModelName>/ and creates it if needed.
    """
    from pathlib import Path
    model_dir = Path(base_dir) / model_info["name"]
    model_dir.mkdir(parents=True, exist_ok=True)
    return model_dir
