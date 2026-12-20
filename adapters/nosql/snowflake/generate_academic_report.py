# -*- coding: utf-8 -*-
"""
Comprehensive Academic Report Generator — NoSQL-to-Snowflake
=============================================================

Reads every individual NoSQL migration record beneath:
    results/NoSQL/<dataset>/<model>/<run_id>/
        snowflake_nosql_migration_results.json

The report treats each stored record as an independent run. This avoids the
previous generator's cross-dataset/model fallback behavior, which could attach
the most recent unrelated record to a run identifier with no matching result.

Usage:
    python3 generate_academic_report.py
    python3 generate_academic_report.py --nosql-dir /path/to/project
"""

from __future__ import annotations

import argparse
import json
import math
import subprocess
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any


# ── Configuration ──────────────────────────────────────────────────────────
_parser = argparse.ArgumentParser(add_help=False)
_parser.add_argument("--nosql-dir", type=Path, default=None)
_args, _ = _parser.parse_known_args()

HERE = Path(__file__).resolve().parent
NOSQL_DIR = HERE if _args.nosql_dir is None else _args.nosql_dir.resolve()
OUT_MD = NOSQL_DIR / "FINAL_ACADEMIC_REPORT.md"
OUT_PDF = NOSQL_DIR / "FINAL_ACADEMIC_REPORT.pdf"

MODEL_ORDER = ["MiniLM", "MPNet", "BGE", "TF-IDF", "EditDistance", "Jaccard"]
MODEL_IDS = {
    "MiniLM": "all-MiniLM-L6-v2",
    "MPNet": "all-mpnet-base-v2",
    "BGE": "BAAI/bge-small-en-v1.5",
    "TF-IDF": "tfidf-char-wb",
    "EditDistance": "levenshtein",
    "Jaccard": "jaccard-token",
}


# ── General helpers ────────────────────────────────────────────────────────
def jload(path: Path) -> dict[str, Any]:
    """Read one JSON object; return an empty object if the file is invalid."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, json.JSONDecodeError):
        return {}
    return data if isinstance(data, dict) else {}


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _as_list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else []


def _get(data: Any, *keys: str, default: Any = "-") -> Any:
    current = data
    for key in keys:
        if not isinstance(current, dict) or current.get(key) is None:
            return default
        current = current[key]
    return current


def _display(value: Any, decimals: int | None = None) -> str:
    if value is None or value == "":
        return "-"
    if isinstance(value, bool):
        return "Passed" if value else "Failed"
    if isinstance(value, float) and decimals is not None:
        return str(round(value, decimals))
    return str(value)


def _cell(value: Any) -> str:
    return _display(value).replace("|", r"\|").replace("\n", "<br>")


def row(*cells: Any) -> str:
    return "| " + " | ".join(_cell(cell) for cell in cells) + " |"


def hdr(*columns: str) -> str:
    return row(*columns) + "\n" + "|" + "|".join("---" for _ in columns) + "|"


def _safe_len(value: Any) -> int:
    return len(value) if isinstance(value, (list, dict, tuple, set)) else 0


def _format_timestamp(value: Any) -> str:
    if value in (None, ""):
        return "-"
    text = str(value)
    try:
        return datetime.strptime(text[:15], "%Y%m%d_%H%M%S").strftime("%Y-%m-%d %H:%M:%S")
    except ValueError:
        return text


def _float_values(values: list[Any]) -> list[float]:
    converted = []
    for value in values:
        try:
            number = float(value)
        except (TypeError, ValueError):
            continue
        if not math.isnan(number):
            converted.append(number)
    return converted


def _mean_sd(values: list[Any], decimals: int = 4) -> str:
    numbers = _float_values(values)
    if not numbers:
        return "-"
    mean = sum(numbers) / len(numbers)
    if len(numbers) == 1:
        return str(round(mean, decimals))
    variance = sum((number - mean) ** 2 for number in numbers) / (len(numbers) - 1)
    return f"{round(mean, decimals)} ± {round(math.sqrt(variance), decimals)}"


def _run_sort_key(record: dict[str, Any]) -> tuple[str, str, str]:
    return (
        str(record.get("run_id", "")),
        str(record.get("dataset", "")),
        str(record.get("model", "")),
    )


# ── Source loading ─────────────────────────────────────────────────────────
def load_records() -> list[dict[str, Any]]:
    """Load all individual full migration records, once each, in stable order."""
    base = NOSQL_DIR / "results" / "NoSQL"
    if not base.exists():
        return []

    records = []
    seen_paths: set[Path] = set()
    for path in sorted(base.rglob("snowflake_nosql_migration_results.json")):
        if path in seen_paths:
            continue
        seen_paths.add(path)
        data = jload(path)
        if not data:
            continue
        data["_report_source_path"] = str(path.relative_to(NOSQL_DIR))
        records.append(data)
    return sorted(records, key=_run_sort_key)


# ── Evidence extraction ────────────────────────────────────────────────────
def _sample_coverage(target_sample: Any) -> tuple[int, int, str]:
    """Summarise target sample evidence without placing raw row values in the report."""
    if isinstance(target_sample, list):
        field_count = len(target_sample[0]) if target_sample and isinstance(target_sample[0], dict) else 0
        return len(target_sample), field_count, "Array of representative target rows"
    if isinstance(target_sample, dict):
        item_count = sum(_safe_len(value) if isinstance(value, (list, dict)) else 1
                         for value in target_sample.values())
        return item_count, len(target_sample), "Structured target sample evidence"
    if target_sample is None:
        return 0, 0, "No target sample recorded"
    return 1, 0, "Scalar target sample evidence"


def _source_metadata(discovery: dict[str, Any]) -> tuple[Any, Any, Any, Any]:
    return (
        discovery.get("source_system_identity", "-"),
        discovery.get("database_product_version", "-"),
        discovery.get("dataset_version", "-"),
        discovery.get("source_revision", "-"),
    )


# ── Per-record report rendering ────────────────────────────────────────────
def _build_run_section(index: int, record: dict[str, Any]) -> list[str]:
    stages = _as_dict(record.get("stages"))
    discovery = _as_dict(stages.get("discovery"))
    schema_mapping = _as_dict(stages.get("schema_mapping"))
    transformation = _as_dict(stages.get("transformation"))
    load = _as_dict(stages.get("load"))
    validation = _as_dict(stages.get("validation"))

    run_id = record.get("run_id", f"record_{index}")
    dataset = record.get("dataset", "-")
    model = record.get("model", "-")
    model_id = record.get("model_id", MODEL_IDS.get(str(model), "-"))
    source_identity, product_version, dataset_version, source_revision = _source_metadata(discovery)
    sample_rows, sample_fields, sample_description = _sample_coverage(transformation.get("target_sample"))

    lines = [
        f"## Run {index} — `{run_id}` ({_format_timestamp(run_id)})",
        "",
        "**Run Context and Status**",
        "",
        hdr("Dataset", "Display Name", "Model", "Model ID", "Target Platform", "Recorded Timestamp"),
        row(dataset, record.get("display_name", dataset), model, model_id, record.get("target", "-"), record.get("timestamp", "-")),
        "",
        hdr("Workflow", "Governance", "Execution", "Validation", "Completion", "Overall Result"),
        row(
            record.get("workflow_status", "-"),
            record.get("governance_status", "-"),
            record.get("execution_status", "-"),
            record.get("validation_status", "-"),
            record.get("completion_status", "-"),
            record.get("overall_pass", "-"),
        ),
        "",
        "**Stage 1 — Discovery and Profiling Evidence**",
        "",
        hdr("Collection", "Source System", "Product Version", "Dataset Version", "Source Revision"),
        row(discovery.get("collection", "-"), source_identity, product_version, dataset_version, source_revision),
        "",
        hdr("Documents", "Fields", "Nested Fields", "Sample Documents", "Inferred Schema Fields", "Discovery Time (s)"),
        row(
            discovery.get("total_docs", "-"),
            discovery.get("total_fields", "-"),
            _safe_len(discovery.get("nested_fields")),
            _safe_len(discovery.get("sample_documents")),
            _safe_len(discovery.get("inferred_schema")),
            _display(discovery.get("elapsed_s"), 4),
        ),
        "",
        "**Stage 2 — Schema-Mapping Evidence**",
        "",
        hdr("Fields Mapped", "Average Confidence", "PII Fields", "Accuracy", "Precision", "Recall", "F1-score", "Runtime (s)", "Memory (MB)", "Stage Time (s)"),
        row(
            schema_mapping.get("total_fields", "-"),
            _display(schema_mapping.get("avg_confidence"), 4),
            _safe_len(schema_mapping.get("pii_fields")),
            _display(schema_mapping.get("Accuracy"), 4),
            _display(schema_mapping.get("Precision"), 4),
            _display(schema_mapping.get("Recall"), 4),
            _display(schema_mapping.get("F1-score"), 4),
            _display(schema_mapping.get("Runtime_s"), 4),
            _display(schema_mapping.get("Memory_MB"), 2),
            _display(schema_mapping.get("elapsed_s"), 4),
        ),
        "",
    ]

    pii_fields = _as_list(schema_mapping.get("pii_fields"))
    if pii_fields:
        lines += [
            "**Schema-Mapping PII Evidence**",
            "",
            hdr("PII Fields Identified", "Ground-Truth Version", "Ground-Truth Interpretation"),
            row(", ".join(map(str, pii_fields)), schema_mapping.get("ground_truth_version", "-"), schema_mapping.get("ground_truth_interpretation", "-")),
            "",
        ]

    lines += [
        "**Stage 3 — Transformation Evidence**",
        "",
        hdr("Source Documents", "Rows Transformed", "Transformation Errors", "Target Sample Rows", "Target Sample Fields", "Transformation Time (s)"),
        row(
            transformation.get("source_docs", "-"),
            transformation.get("rows_transformed", "-"),
            transformation.get("transform_errors", "-"),
            sample_rows,
            sample_fields,
            _display(transformation.get("elapsed_s"), 4),
        ),
        "",
        "> Target-sample evidence: " + sample_description + ". Raw row values are retained in the source JSON rather than reproduced in this academic report.",
        "",
        "**Stage 4 — Snowflake Load Evidence**",
        "",
        hdr("Rows Loaded", "Load Success", "Load Error", "Load Time (s)"),
        row(
            load.get("rows_loaded", "-"),
            load.get("success", "-"),
            load.get("error", "-"),
            _display(load.get("elapsed_s"), 4),
        ),
        "",
        "**Stage 5 — Validation Evidence**",
        "",
    ]

    row_count = _as_dict(validation.get("row_count"))
    null_checks = _as_dict(validation.get("null_checks"))
    schema_completeness = _as_dict(validation.get("schema_completeness"))
    pii_detection = _as_dict(validation.get("pii_detection"))
    lines += [
        hdr("Source Documents", "Pipeline Cap", "Loaded Rows", "Row-Count Check", "Validation Pass Rate", "Validation Time (s)"),
        row(
            row_count.get("source_docs", "-"),
            row_count.get("pipeline_cap", "-"),
            row_count.get("loaded_rows", "-"),
            row_count.get("pass", "-"),
            _display(validation.get("validation_pass_rate"), 4),
            _display(validation.get("elapsed_s"), 4),
        ),
        "",
        hdr("Null-Check Pass", "Columns Checked", "High-Null Columns", "Schema Pass", "Expected Fields", "Actual Fields", "Missing Fields"),
        row(
            null_checks.get("pass", "-"),
            null_checks.get("columns_checked", "-"),
            null_checks.get("high_null_columns", "-"),
            schema_completeness.get("pass", "-"),
            schema_completeness.get("expected", "-"),
            schema_completeness.get("actual", "-"),
            ", ".join(map(str, _as_list(schema_completeness.get("missing")))) or "None",
        ),
        "",
        hdr("PII Fields Detected", "Detected PII Field Names", "Smoke-Test Pass Rate"),
        row(
            pii_detection.get("pii_fields_detected", "-"),
            ", ".join(map(str, _as_list(pii_detection.get("fields")))) or "None",
            _display(validation.get("smoke_pass_rate"), 4),
        ),
        "",
    ]

    smoke_tests = _as_list(validation.get("smoke_tests"))
    if smoke_tests:
        lines += [
            "**Individual Smoke-Test Evidence**",
            "",
            hdr("Test", "Status", "Detail"),
        ]
        for test in smoke_tests:
            test = _as_dict(test)
            lines.append(row(
                test.get("desc", test.get("description", "-")),
                test.get("pass", test.get("passed", "-")),
                test.get("detail", test.get("result", "-")),
            ))
        lines += [""]

    return lines


# ── Cross-run summaries ────────────────────────────────────────────────────
def _build_summary(records: list[dict[str, Any]]) -> list[str]:
    if not records:
        return []

    grouped: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    for record in records:
        grouped[str(record.get("dataset", "unknown"))][str(record.get("model", "unknown"))].append(record)

    lines = ["# Cross-Run Model Summaries", ""]
    for dataset in sorted(grouped):
        lines += [f"## Dataset: {dataset}", ""]
        lines += [hdr("Model", "N Runs", "Accuracy mean ± SD", "Precision mean ± SD", "Recall mean ± SD", "F1-score mean ± SD", "Runtime (s) mean ± SD", "Memory (MB) mean ± SD")]
        models = sorted(grouped[dataset], key=lambda model: (MODEL_ORDER.index(model) if model in MODEL_ORDER else len(MODEL_ORDER), model))
        for model in models:
            model_records = grouped[dataset][model]
            metrics = [_as_dict(_as_dict(record.get("stages")).get("schema_mapping")) for record in model_records]
            lines.append(row(
                model,
                len(model_records),
                _mean_sd([metric.get("Accuracy") for metric in metrics]),
                _mean_sd([metric.get("Precision") for metric in metrics]),
                _mean_sd([metric.get("Recall") for metric in metrics]),
                _mean_sd([metric.get("F1-score") for metric in metrics]),
                _mean_sd([metric.get("Runtime_s") for metric in metrics], 2),
                _mean_sd([metric.get("Memory_MB") for metric in metrics], 1),
            ))
        lines += [""]
    return lines


# ── Main report ────────────────────────────────────────────────────────────
def build(records: list[dict[str, Any]]) -> str:
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M UTC")
    datasets = sorted({str(record.get("dataset", "unknown")) for record in records})
    lines = [
        "# Academic Report — NoSQL-to-Snowflake Migration Pipeline",
        "",
        f"**Generated:** {timestamp}  |  **Records:** {len(records)}  |  **Datasets:** {', '.join(datasets) if datasets else '-'}",
        "",
        "> Each section represents one stored migration record. The report includes run metadata, discovery and mapping evidence, transformation sample coverage, load outcomes, detailed validation results, and individual smoke-test evidence. Cross-run comparisons appear at the end.",
        "",
        "---",
        "",
    ]

    if not records:
        lines += ["> **No NoSQL migration-result files were found.**", ""]
        return "\n".join(lines)

    for index, record in enumerate(records, start=1):
        lines += _build_run_section(index, record)
        lines += ["---", ""]

    lines += _build_summary(records)
    return "\n".join(lines)


# ── Optional PDF conversion ────────────────────────────────────────────────
def _convert_to_pdf(markdown_path: Path, pdf_path: Path) -> None:
    import shutil

    if shutil.which("manus-md-to-pdf"):
        result = subprocess.run(
            ["manus-md-to-pdf", str(markdown_path), str(pdf_path)],
            capture_output=True,
            text=True,
        )
        if result.returncode == 0:
            print(f"PDF      : {pdf_path}")
            return

    try:
        import markdown as markdown_library
        from weasyprint import HTML

        html_body = markdown_library.markdown(
            markdown_path.read_text(encoding="utf-8"),
            extensions=["tables", "fenced_code"],
        )
        html = (
            '<!DOCTYPE html><html><head><meta charset="utf-8"><style>'
            'body{font-family:Arial,sans-serif;font-size:9px;margin:26px 32px;line-height:1.4}'
            'table{border-collapse:collapse;width:100%;font-size:7px;margin-bottom:9px}'
            'th,td{border:1px solid #ccc;padding:3px 4px;text-align:left;vertical-align:top}'
            'th{background:#f0f0f0}'
            'h1{font-size:18px} h2{font-size:14px;page-break-before:always} h3{font-size:11px}'
            '</style></head><body>' + html_body + '</body></html>'
        )
        HTML(string=html).write_pdf(str(pdf_path))
        print(f"PDF      : {pdf_path}  (via weasyprint)")
        return
    except ImportError:
        pass
    except Exception as error:
        print(f"  PDF conversion error: {error}")
    print(f"PDF conversion skipped. Markdown saved to: {markdown_path}")


def main() -> None:
    print(f"[paths] NOSQL_DIR = {NOSQL_DIR}")
    records = load_records()
    print(f"Loaded {len(records)} independent NoSQL migration record(s).")
    markdown = build(records)
    OUT_MD.write_text(markdown, encoding="utf-8")
    print(f"Markdown : {OUT_MD}")
    print("Converting to PDF...")
    _convert_to_pdf(OUT_MD, OUT_PDF)


if __name__ == "__main__":
    main()
