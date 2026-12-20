# -*- coding: utf-8 -*-
"""
Academic Report Generator — SQL-to-Snowflake
=============================================
Reads every individual run file under:
  results/SQL/<dataset>/<run_id>/sql_migration_results.json

Produces one consolidated FINAL_ACADEMIC_REPORT.md and PDF. Each dataset section
contains all runs in chronological order, complete run context, the model measured
in that run, ELT and validation evidence, target-sample coverage, individual
smoke-test evidence, and a cross-run model summary.

Usage
-----
    python3 generate_academic_report.py
    python3 generate_academic_report.py --sf-dir /path/to/SQL-to-Snowflake
"""

import argparse
import json
import math
import subprocess
from datetime import datetime
from pathlib import Path


# ── CLI args ────────────────────────────────────────────────────────────────
_parser = argparse.ArgumentParser(add_help=False)
_parser.add_argument("--sf-dir", type=Path, default=None)
_args, _ = _parser.parse_known_args()

# ── Paths ───────────────────────────────────────────────────────────────────
HERE = Path(__file__).resolve().parent
SF_DIR = HERE if _args.sf_dir is None else _args.sf_dir.resolve()
OUT_MD = SF_DIR / "FINAL_ACADEMIC_REPORT.md"
OUT_PDF = SF_DIR / "FINAL_ACADEMIC_REPORT.pdf"

print(f"[paths] SF_DIR = {SF_DIR}")

MODELS = [
    {"name": "MiniLM", "id": "all-MiniLM-L6-v2"},
    {"name": "MPNet", "id": "all-mpnet-base-v2"},
    {"name": "BGE", "id": "BAAI/bge-small-en-v1.5"},
    {"name": "TF-IDF", "id": "tfidf-char-wb"},
    {"name": "EditDistance", "id": "levenshtein"},
    {"name": "Jaccard", "id": "jaccard-token"},
]
DATASETS = ["chicago_taxi", "stats19", "nhs_pca", "companies_house"]


# ── Helpers ─────────────────────────────────────────────────────────────────
def jload(path: Path) -> dict:
    """Read a JSON object, returning an empty object when unavailable or invalid."""
    path = Path(path)
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError, json.JSONDecodeError):
        return {}


def _list_run_dirs(base: Path) -> list[Path]:
    """Return chronological run directories with timestamp-like names."""
    if not base.exists():
        return []
    return sorted(
        [directory for directory in base.iterdir()
         if directory.is_dir() and len(directory.name) >= 15
         and directory.name[:8].isdigit()],
        key=lambda directory: directory.name,
    )


def _mean(values: list):
    cleaned = []
    for value in values:
        try:
            number = float(value)
        except (TypeError, ValueError):
            continue
        if not math.isnan(number):
            cleaned.append(number)
    return sum(cleaned) / len(cleaned) if cleaned else None


def _sd(values: list):
    cleaned = []
    for value in values:
        try:
            number = float(value)
        except (TypeError, ValueError):
            continue
        if not math.isnan(number):
            cleaned.append(number)
    if len(cleaned) < 2:
        return None
    mean = sum(cleaned) / len(cleaned)
    return math.sqrt(sum((value - mean) ** 2 for value in cleaned) / (len(cleaned) - 1))


def _fmt(mean, sd=None, decimals=4):
    if mean is None:
        return "-"
    rendered = str(round(mean, decimals))
    return rendered if sd is None else f"{rendered} ± {round(sd, decimals)}"


def _v(value, decimals=4):
    if value is None:
        return "-"
    try:
        return str(round(float(value), decimals))
    except (TypeError, ValueError):
        return str(value)


def _cell(value) -> str:
    """Make a value safe for use inside one Markdown table cell."""
    if value is None:
        return "-"
    if isinstance(value, bool):
        return "Passed" if value else "Failed"
    return str(value).replace("|", r"\|").replace("\n", "<br>")


def row(*cells) -> str:
    return "| " + " | ".join(_cell(cell) for cell in cells) + " |"


def hdr(*columns) -> str:
    separator = "|" + "|".join("---" for _ in columns) + "|"
    return row(*columns) + "\n" + separator


def _sample_coverage(target_samples) -> list[tuple[str, int]]:
    """Return table-level sample row counts without exposing raw sample values."""
    if not isinstance(target_samples, dict):
        return []
    coverage = []
    for table_name, samples in target_samples.items():
        if isinstance(samples, (list, tuple, dict, set)):
            count = len(samples)
        elif samples is None:
            count = 0
        else:
            count = 1
        coverage.append((str(table_name), count))
    return sorted(coverage, key=lambda item: item[0].lower())


def _load_dataset_runs(dataset: str) -> list[dict]:
    """Return all non-empty result objects for one dataset, in chronological order."""
    base = SF_DIR / "results" / "SQL" / dataset
    runs = []
    for run_directory in _list_run_dirs(base):
        data = jload(run_directory / "sql_migration_results.json")
        if data:
            runs.append(data)
    return runs


# ── Per-run section ─────────────────────────────────────────────────────────
def _build_run_section(run_number: int, data: dict) -> list[str]:
    run_id = data.get("run_id", f"run_{run_number}")
    try:
        timestamp = datetime.strptime(str(run_id)[:15], "%Y%m%d_%H%M%S")
        rendered_timestamp = timestamp.strftime("%Y-%m-%d %H:%M:%S")
    except ValueError:
        rendered_timestamp = str(run_id)

    lines = [
        f"#### Run {run_number} — `{run_id}` ({rendered_timestamp})",
        "",
        "**Run Context**",
        "",
        hdr("Dataset", "Display Name", "Target Platform"),
        row(
            data.get("dataset", "-"),
            data.get("display_name", data.get("dataset", "-")),
            data.get("target", "-"),
        ),
        "",
    ]

    stages = data.get("stages", {}) if isinstance(data.get("stages"), dict) else {}

    # Stage 1 — discovery and profiling
    stage1 = stages.get("stage1", {})
    if isinstance(stage1, dict) and stage1:
        lines += [
            "**Stage 1 — Discover & Profile**",
            "",
            hdr(
                "Tables Profiled", "Rows Scanned", "Columns with Nulls",
                "PII Columns Flagged", "Time (s)",
            ),
            row(
                stage1.get("total_tables_profiled", "-"),
                stage1.get("total_rows_scanned", "-"),
                stage1.get("total_columns_with_nulls", "-"),
                stage1.get("total_pii_columns_flagged", "-"),
                _v(stage1.get("total_stage_time_seconds"), 2),
            ),
            "",
        ]

    # Stage 2 — only show the model measured in this individual run.
    stage2 = stages.get("stage2", {})
    if isinstance(stage2, dict) and stage2:
        recorded_models = [
            (model, stage2[model["name"]])
            for model in MODELS
            if isinstance(stage2.get(model["name"]), dict) and stage2[model["name"]]
        ]
        if recorded_models:
            lines += [
                "**Stage 2 — Schema-Matching Result Recorded for This Run**",
                "",
                hdr("Model", "Model ID", "Accuracy", "Precision", "Recall", "F1-score", "Runtime (s)", "Memory (MB)"),
            ]
            for model, metrics in recorded_models:
                lines += [row(
                    model["name"],
                    model["id"],
                    _v(metrics.get("Accuracy"), 4),
                    _v(metrics.get("Precision"), 4),
                    _v(metrics.get("Recall"), 4),
                    _v(metrics.get("F1-score"), 4),
                    _v(metrics.get("Runtime_s"), 4),
                    _v(metrics.get("Memory_MB"), 2),
                )]
            lines += [""]

    # Stages 3 and 4 — ELT and validation
    stage3_4 = stages.get("stage3_4", {})
    if isinstance(stage3_4, dict) and stage3_4:
        etl = stage3_4.get("etl", {}) if isinstance(stage3_4.get("etl"), dict) else {}
        validation = stage3_4.get("validation", {}) if isinstance(stage3_4.get("validation"), dict) else {}
        coverage = _sample_coverage(etl.get("target_samples"))
        sample_rows = sum(sample_count for _, sample_count in coverage)

        lines += [
            "**Stage 3 — ELT Pipeline Evidence**",
            "",
            hdr("Tables Processed", "Rows Migrated", "Sample Tables", "Sample Rows", "ETL Time (s)"),
            row(
                etl.get("tables_processed", "-"),
                etl.get("total_rows_migrated", "-"),
                len(coverage),
                sample_rows,
                _v(etl.get("total_etl_time_seconds"), 2),
            ),
            "",
            "**Stage 4 — Validation Evidence**",
            "",
            hdr("Checks Run", "Checks Passed", "Checks Failed", "Pass Rate (%)", "Validation Time (s)"),
            row(
                validation.get("total_checks_run", "-"),
                validation.get("checks_passed", "-"),
                validation.get("checks_failed", "-"),
                _v(validation.get("pass_rate_pct"), 1),
                _v(validation.get("total_validation_time_seconds"), 2),
            ),
            "",
        ]

        if coverage:
            lines += [
                "**Target Sample Coverage**",
                "",
                hdr("Target Table", "Sample Rows Captured"),
            ]
            lines.extend(row(table_name, sample_count) for table_name, sample_count in coverage)
            lines += [""]

    # Stage 5 — aggregated and individual smoke-test evidence
    stage5 = stages.get("stage5", {})
    if isinstance(stage5, dict) and stage5:
        total = stage5.get("total_smoke_tests", stage5.get("smoke_total", "-"))
        passed = stage5.get("smoke_tests_passed", stage5.get("smoke_passed", "-"))
        rate = stage5.get("smoke_test_pass_rate_pct", stage5.get("smoke_pass_rate_pct", "-"))
        lines += [
            "**Stage 5 — Smoke-Test Summary**",
            "",
            hdr("Tests Run", "Tests Passed", "Pass Rate (%)"),
            row(total, passed, _v(rate, 1)),
            "",
        ]

        smoke_tests = stage5.get("smoke_test_results", [])
        if isinstance(smoke_tests, list) and smoke_tests:
            lines += [
                "**Individual Smoke-Test Evidence**",
                "",
                hdr("Test", "Status", "Detail"),
            ]
            for test in smoke_tests:
                if isinstance(test, dict):
                    lines.append(row(
                        test.get("description", "-"),
                        test.get("passed", "-"),
                        test.get("detail", "-"),
                    ))
            lines += [""]

    return lines


# ── Per-dataset summary (mean ± SD across all measured runs) ────────────────
def _build_dataset_summary(dataset: str, runs: list[dict]) -> list[str]:
    if len(runs) < 2:
        return []

    lines = [
        f"#### Summary — {dataset} (mean ± SD across measured model runs)",
        "",
        hdr(
            "Model", "N Runs", "Accuracy mean ± SD", "Precision mean ± SD",
            "Recall mean ± SD", "F1-score mean ± SD", "Runtime (s) mean ± SD",
            "Memory (MB) mean ± SD",
        ),
    ]

    for model in MODELS:
        metrics_by_key = {
            "Accuracy": [], "Precision": [], "Recall": [], "F1-score": [],
            "Runtime_s": [], "Memory_MB": [],
        }
        run_count = 0
        for data in runs:
            stage2 = data.get("stages", {}).get("stage2", {})
            metrics = stage2.get(model["name"], {}) if isinstance(stage2, dict) else {}
            if not isinstance(metrics, dict) or not metrics:
                continue
            run_count += 1
            for key, values in metrics_by_key.items():
                if metrics.get(key) is not None:
                    values.append(metrics[key])

        lines += [row(
            model["name"],
            run_count if run_count else "-",
            _fmt(_mean(metrics_by_key["Accuracy"]), _sd(metrics_by_key["Accuracy"])),
            _fmt(_mean(metrics_by_key["Precision"]), _sd(metrics_by_key["Precision"])),
            _fmt(_mean(metrics_by_key["Recall"]), _sd(metrics_by_key["Recall"])),
            _fmt(_mean(metrics_by_key["F1-score"]), _sd(metrics_by_key["F1-score"])),
            _fmt(_mean(metrics_by_key["Runtime_s"]), _sd(metrics_by_key["Runtime_s"]), 2),
            _fmt(_mean(metrics_by_key["Memory_MB"]), _sd(metrics_by_key["Memory_MB"]), 1),
        )]
    lines += [""]
    return lines


# ── Main build ──────────────────────────────────────────────────────────────
def build() -> str:
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M UTC")
    lines = [
        "# Academic Report — SQL-to-Snowflake Migration Pipeline",
        "",
        f"**Generated:** {timestamp}  |  **Datasets:** {', '.join(DATASETS)}",
        "",
        "> Each dataset section records every available run. It includes run context, the model actually measured in that run, ELT and validation evidence, target-sample coverage, and individual smoke-test results. Dataset summaries aggregate comparable model measurements only.",
        "",
        "---",
        "",
    ]

    any_results = False
    for dataset in DATASETS:
        runs = _load_dataset_runs(dataset)
        if not runs:
            lines += [
                f"## Dataset: {dataset}",
                "",
                "> No result files found for this dataset.",
                "",
                "---",
                "",
            ]
            continue

        any_results = True
        lines += [
            f"## Dataset: {dataset}",
            "",
            f"**Runs found:** {len(runs)}",
            "",
        ]
        for run_number, data in enumerate(runs, start=1):
            lines += _build_run_section(run_number, data)
        lines += _build_dataset_summary(dataset, runs)
        lines += ["---", ""]

    if not any_results:
        lines += [
            "> **No result files found in any dataset directory.**",
            "> Run the pipeline first, then re-run this script.",
            "",
        ]
    return "\n".join(lines)


# ── PDF conversion ─────────────────────────────────────────────────────────
def _convert_to_pdf(markdown_path: Path, pdf_path: Path):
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
            'body{font-family:Arial,sans-serif;font-size:10px;margin:28px 34px;line-height:1.45}'
            'table{border-collapse:collapse;width:100%;font-size:8px;margin-bottom:10px}'
            'th,td{border:1px solid #ccc;padding:3px 5px;text-align:left;vertical-align:top}'
            'th{background:#f0f0f0}'
            'h1{font-size:19px} h2{font-size:16px;page-break-before:always}'
            'h3{font-size:13px} h4{font-size:11px}'
            '</style></head><body>' + html_body + '</body></html>'
        )
        HTML(string=html).write_pdf(str(pdf_path))
        print(f"PDF      : {pdf_path}  (via weasyprint)")
        return
    except ImportError:
        pass
    except Exception as error:
        print(f"  weasyprint error: {error}")
    print(f"PDF conversion skipped. Markdown saved to: {markdown_path}")


def main():
    print("Building comprehensive academic report — results grouped by dataset and run...")
    markdown = build()
    OUT_MD.write_text(markdown, encoding="utf-8")
    print(f"Markdown : {OUT_MD}")
    print("Converting to PDF...")
    _convert_to_pdf(OUT_MD, OUT_PDF)


if __name__ == "__main__":
    main()
