# -*- coding: utf-8 -*-
"""
Comprehensive Academic Report Generator — SQL-to-BigQuery
==========================================================

Reads every individual result record beneath:
    results/SQL/<dataset>/<run_id>/sql_migration_results.json

Each stored result record is rendered once. The report includes run context,
profiling, the model measured in the run, ETL/sample coverage, validation and
smoke-test evidence, followed by comparable cross-run model summaries.

Usage:
    python3 generate_academic_report.py
    python3 generate_academic_report.py --sql-dir /path/to/SQL-to-BigQuery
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


_parser = argparse.ArgumentParser(add_help=False)
_parser.add_argument("--sql-dir", type=Path, default=None)
_args, _ = _parser.parse_known_args()

HERE = Path(__file__).resolve().parent
SQL_DIR = HERE if _args.sql_dir is None else _args.sql_dir.resolve()
OUT_MD = SQL_DIR / "FINAL_ACADEMIC_REPORT.md"
OUT_PDF = SQL_DIR / "FINAL_ACADEMIC_REPORT.pdf"

MODEL_ORDER = ["MiniLM", "MPNet", "BGE", "TF-IDF", "EditDistance", "Jaccard"]
MODEL_IDS = {
    "MiniLM": "all-MiniLM-L6-v2",
    "MPNet": "all-mpnet-base-v2",
    "BGE": "BAAI/bge-small-en-v1.5",
    "TF-IDF": "tfidf-char-wb",
    "EditDistance": "levenshtein",
    "Jaccard": "jaccard-token",
}


def jload(path: Path) -> dict[str, Any]:
    """Read one JSON object, returning an empty object for invalid input."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, json.JSONDecodeError):
        return {}
    return data if isinstance(data, dict) else {}


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _as_list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else []


def _cell(value: Any) -> str:
    if value is None or value == "":
        rendered = "-"
    elif isinstance(value, bool):
        rendered = "Passed" if value else "Failed"
    else:
        rendered = str(value)
    return rendered.replace("|", r"\|").replace("\n", "<br>")


def row(*cells: Any) -> str:
    return "| " + " | ".join(_cell(cell) for cell in cells) + " |"


def hdr(*columns: str) -> str:
    return row(*columns) + "\n" + "|" + "|".join("---" for _ in columns) + "|"


def _number(value: Any, decimals: int = 4) -> str:
    if value is None:
        return "-"
    try:
        return str(round(float(value), decimals))
    except (TypeError, ValueError):
        return _cell(value)


def _safe_len(value: Any) -> int:
    return len(value) if isinstance(value, (list, tuple, set, dict)) else 0


def _timestamp_from_run_id(run_id: Any) -> str:
    text = str(run_id)
    try:
        return datetime.strptime(text[:15], "%Y%m%d_%H%M%S").strftime("%Y-%m-%d %H:%M:%S")
    except ValueError:
        return text


def _sample_coverage(target_samples: Any) -> list[tuple[str, int]]:
    """Summarise target sample coverage without embedding raw target data."""
    if not isinstance(target_samples, dict):
        return []
    coverage = []
    for table_name, samples in target_samples.items():
        if isinstance(samples, (list, tuple, set, dict)):
            count = len(samples)
        elif samples is None:
            count = 0
        else:
            count = 1
        coverage.append((str(table_name), count))
    return sorted(coverage, key=lambda item: item[0].lower())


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


def _run_sort_key(record: dict[str, Any]) -> tuple[str, str]:
    return str(record.get("dataset", "")), str(record.get("run_id", ""))


# ── Source loading ─────────────────────────────────────────────────────────
def load_records() -> list[dict[str, Any]]:
    """Load all complete SQL migration records, exactly once each."""
    base = SQL_DIR / "results" / "SQL"
    if not base.exists():
        return []

    records = []
    for path in sorted(base.rglob("sql_migration_results.json")):
        data = jload(path)
        if not data:
            continue
        data["_report_source_path"] = str(path.relative_to(SQL_DIR))
        records.append(data)
    return sorted(records, key=_run_sort_key)


# ── Per-run report rendering ───────────────────────────────────────────────
def _build_run_section(index: int, record: dict[str, Any]) -> list[str]:
    stages = _as_dict(record.get("stages"))
    stage1 = _as_dict(stages.get("stage1"))
    stage2 = _as_dict(stages.get("stage2"))
    stage3_4 = _as_dict(stages.get("stage3_4"))
    etl = _as_dict(stage3_4.get("etl"))
    validation = _as_dict(stage3_4.get("validation"))
    stage5 = _as_dict(stages.get("stage5"))

    run_id = record.get("run_id", f"record_{index}")
    dataset = record.get("dataset", "-")
    measured_models = [(name, _as_dict(metrics)) for name, metrics in stage2.items()
                       if isinstance(metrics, dict) and metrics]
    measured_models.sort(key=lambda item: (MODEL_ORDER.index(item[0]) if item[0] in MODEL_ORDER else len(MODEL_ORDER), item[0]))
    coverage = _sample_coverage(etl.get("target_samples"))

    lines = [
        f"## Run {index} — `{run_id}` ({_timestamp_from_run_id(run_id)})",
        "",
        "**Run Context**",
        "",
        hdr("Dataset", "Display Name", "Target Platform", "Source Record"),
        row(dataset, record.get("display_name", dataset), record.get("target", "-"), record.get("_report_source_path", "-")),
        "",
        "**Stage 1 — Discovery and Profiling Evidence**",
        "",
        hdr("Tables Profiled", "Rows Scanned", "Columns with Nulls", "PII Columns Flagged", "Discovery Time (s)"),
        row(
            stage1.get("total_tables_profiled", "-"),
            stage1.get("total_rows_scanned", "-"),
            stage1.get("total_columns_with_nulls", "-"),
            stage1.get("total_pii_columns_flagged", "-"),
            _number(stage1.get("total_stage_time_seconds"), 2),
        ),
        "",
    ]

    if measured_models:
        lines += [
            "**Stage 2 — Schema-Matching Result Recorded for This Run**",
            "",
            hdr("Model", "Model ID", "Accuracy", "Precision", "Recall", "F1-score", "Runtime (s)", "Memory (MB)"),
        ]
        for model_name, metrics in measured_models:
            lines.append(row(
                model_name,
                MODEL_IDS.get(model_name, "-"),
                _number(metrics.get("Accuracy"), 4),
                _number(metrics.get("Precision"), 4),
                _number(metrics.get("Recall"), 4),
                _number(metrics.get("F1-score"), 4),
                _number(metrics.get("Runtime_s"), 4),
                _number(metrics.get("Memory_MB"), 2),
            ))
        lines += [""]

    lines += [
        "**Stage 3 — ELT Pipeline Evidence**",
        "",
        hdr("Tables Processed", "Rows Migrated", "Sample Tables", "Sample Rows", "ELT Time (s)"),
        row(
            etl.get("tables_processed", "-"),
            etl.get("total_rows_migrated", "-"),
            len(coverage),
            sum(sample_count for _, sample_count in coverage),
            _number(etl.get("total_etl_time_seconds"), 2),
        ),
        "",
    ]
    if coverage:
        lines += ["**Target Sample Coverage**", "", hdr("Target Table", "Sample Rows Captured")]
        lines.extend(row(table_name, sample_count) for table_name, sample_count in coverage)
        lines += [""]

    lines += [
        "**Stage 4 — Validation Evidence**",
        "",
        hdr("Checks Run", "Checks Passed", "Checks Failed", "Pass Rate (%)", "Validation Pass Rate", "Validation Time (s)"),
        row(
            validation.get("total_checks_run", "-"),
            validation.get("checks_passed", "-"),
            validation.get("checks_failed", "-"),
            _number(validation.get("pass_rate_pct"), 1),
            _number(validation.get("validation_pass_rate"), 4),
            _number(validation.get("total_validation_time_seconds"), 2),
        ),
        "",
        "**Stage 5 — Smoke-Test Summary**",
        "",
        hdr("Tests Run", "Tests Passed", "Pass Rate (%)", "Stage Time (s)"),
        row(
            stage5.get("total_smoke_tests", stage5.get("smoke_total", "-")),
            stage5.get("smoke_tests_passed", stage5.get("smoke_passed", "-")),
            _number(stage5.get("smoke_test_pass_rate_pct", stage5.get("smoke_pass_rate_pct")), 1),
            _number(stage5.get("total_stage_time_seconds"), 2),
        ),
        "",
    ]

    smoke_tests = _as_list(stage5.get("smoke_test_results"))
    if smoke_tests:
        lines += ["**Individual Smoke-Test Evidence**", "", hdr("Test", "Status", "Detail")]
        for test in smoke_tests:
            test = _as_dict(test)
            lines.append(row(
                test.get("description", test.get("test", "-")),
                test.get("passed", test.get("pass", "-")),
                test.get("detail", test.get("result", "-")),
            ))
        lines += [""]

    return lines


# ── Cross-run summaries ────────────────────────────────────────────────────
def _build_summaries(records: list[dict[str, Any]]) -> list[str]:
    grouped: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    for record in records:
        for model_name, metrics in _as_dict(_as_dict(record.get("stages")).get("stage2")).items():
            if isinstance(metrics, dict) and metrics:
                grouped[str(record.get("dataset", "unknown"))][str(model_name)].append(metrics)

    if not grouped:
        return []

    lines = ["# Cross-Run Model Summaries", ""]
    for dataset in sorted(grouped):
        lines += [f"## Dataset: {dataset}", ""]
        lines += [hdr("Model", "N Runs", "Accuracy mean ± SD", "Precision mean ± SD", "Recall mean ± SD", "F1-score mean ± SD", "Runtime (s) mean ± SD", "Memory (MB) mean ± SD")]
        models = sorted(grouped[dataset], key=lambda name: (MODEL_ORDER.index(name) if name in MODEL_ORDER else len(MODEL_ORDER), name))
        for model_name in models:
            metrics = grouped[dataset][model_name]
            lines.append(row(
                model_name,
                len(metrics),
                _mean_sd([metric.get("Accuracy") for metric in metrics]),
                _mean_sd([metric.get("Precision") for metric in metrics]),
                _mean_sd([metric.get("Recall") for metric in metrics]),
                _mean_sd([metric.get("F1-score") for metric in metrics]),
                _mean_sd([metric.get("Runtime_s") for metric in metrics], 2),
                _mean_sd([metric.get("Memory_MB") for metric in metrics], 1),
            ))
        lines += [""]
    return lines


# ── Report and PDF output ──────────────────────────────────────────────────
def build(records: list[dict[str, Any]]) -> str:
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M UTC")
    datasets = sorted({str(record.get("dataset", "unknown")) for record in records})
    lines = [
        "# Academic Report — SQL-to-BigQuery Migration Pipeline",
        "",
        f"**Generated:** {timestamp}  |  **Records:** {len(records)}  |  **Datasets:** {', '.join(datasets) if datasets else '-'}",
        "",
        "> Each section represents one stored SQL migration record. It includes run context, the model measured in that run, discovery evidence, ELT sample coverage, validation outcomes, and detailed smoke-test evidence. Dataset-level summaries aggregate comparable model measurements only.",
        "",
        "---",
        "",
    ]
    if not records:
        lines += ["> **No SQL migration-result files were found.**", ""]
        return "\n".join(lines)

    for index, record in enumerate(records, start=1):
        lines += _build_run_section(index, record)
        lines += ["---", ""]
    lines += _build_summaries(records)
    return "\n".join(lines)


def _convert_to_pdf(markdown_path: Path, pdf_path: Path) -> None:
    import shutil

    if shutil.which("manus-md-to-pdf"):
        result = subprocess.run(["manus-md-to-pdf", str(markdown_path), str(pdf_path)], capture_output=True, text=True)
        if result.returncode == 0:
            print(f"PDF      : {pdf_path}")
            return

    try:
        import markdown as markdown_library
        from weasyprint import HTML

        html_body = markdown_library.markdown(markdown_path.read_text(encoding="utf-8"), extensions=["tables", "fenced_code"])
        html = (
            '<!DOCTYPE html><html><head><meta charset="utf-8"><style>'
            'body{font-family:Arial,sans-serif;font-size:10px;margin:28px 34px;line-height:1.45}'
            'table{border-collapse:collapse;width:100%;font-size:8px;margin-bottom:10px}'
            'th,td{border:1px solid #ccc;padding:3px 5px;text-align:left;vertical-align:top}'
            'th{background:#f0f0f0}'
            'h1{font-size:19px} h2{font-size:15px;page-break-before:always} h3{font-size:12px}'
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
    print(f"[paths] SQL_DIR = {SQL_DIR}")
    records = load_records()
    print(f"Loaded {len(records)} independent SQL migration record(s).")
    OUT_MD.write_text(build(records), encoding="utf-8")
    print(f"Markdown : {OUT_MD}")
    print("Converting to PDF...")
    _convert_to_pdf(OUT_MD, OUT_PDF)


if __name__ == "__main__":
    main()
