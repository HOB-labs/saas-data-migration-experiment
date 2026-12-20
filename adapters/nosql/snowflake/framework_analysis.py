#!/usr/bin/env python3
"""Create analysis-ready tables and figures from persisted experiment summaries.

The module reads only recorded CSV output. It does not generate synthetic data,
fill missing metrics, or infer statistical significance.
"""
from __future__ import annotations

import csv
from pathlib import Path
from typing import Any


def _read_rows(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def _as_float(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _write_rows(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    columns = []
    for row in rows:
        for key in row:
            if key not in columns:
                columns.append(key)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def generate_all(summary_directory: str | Path) -> dict[str, Path]:
    """Generate two publication-ready descriptive figures and exportable tables."""
    output = Path(summary_directory)
    output.mkdir(parents=True, exist_ok=True)
    experiment_rows = _read_rows(output / "experiment_summary.csv")
    level1_rows = _read_rows(output / "level1_summary.csv")
    level2_rows = _read_rows(output / "level2_summary.csv")
    artefacts: dict[str, Path] = {}

    # These tables retain measured records, including failures and pending review.
    _write_rows(output / "table_level1_operational_validation.csv", level1_rows)
    _write_rows(output / "table_level2_correctness_effectiveness.csv", level2_rows)
    if level1_rows:
        artefacts["level1_table"] = output / "table_level1_operational_validation.csv"
    if level2_rows:
        artefacts["level2_table"] = output / "table_level2_correctness_effectiveness.csv"

    if not experiment_rows:
        return artefacts

    try:
        import matplotlib.pyplot as plt
    except ImportError:
        return artefacts

    # Figure 1 deliberately reports framework operationalisation independently
    # from governance state or completed migration execution.
    labels = [f"{row.get('dataset', '')}\n{row.get('analytical_configuration', '')}" for row in experiment_rows]
    operationalised = [1.0 if row.get("workflow_status") == "OPERATIONALISED" else 0.0 for row in experiment_rows]
    executed = [1.0 if row.get("execution_status") == "EXECUTED" else 0.0 for row in experiment_rows]
    evidence = [_as_float(row.get("artefact_generation_rate")) or 0.0 for row in experiment_rows]
    fig, axis = plt.subplots(figsize=(max(8, len(labels) * 0.75), 5))
    positions = list(range(len(labels)))
    axis.bar([p - 0.26 for p in positions], operationalised, width=0.26, label="Operationalised workflow")
    axis.bar(positions, executed, width=0.26, label="Migration executed")
    axis.bar([p + 0.26 for p in positions], evidence, width=0.26, label="Evidence artefact generation rate")
    axis.set_ylim(0, 1.05)
    axis.set_ylabel("Proportion")
    axis.set_title("Level 1 operational validation: workflow, governance-independent execution, and evidence persistence")
    axis.set_xticks(positions, labels, rotation=70, ha="right", fontsize=8)
    axis.legend()
    axis.grid(axis="y", alpha=0.25)
    fig.tight_layout()
    figure = output / "figure_level1_operational_validation.png"
    fig.savefig(figure, dpi=220)
    plt.close(fig)
    artefacts["level1_figure"] = figure

    # Figure 2 plots only observed Level 2 values. Missing measurements remain absent.
    l2_labels, accuracy, f1 = [], [], []
    for row in level2_rows:
        observed_accuracy = _as_float(row.get("accuracy"))
        observed_f1 = _as_float(row.get("macro_f1"))
        if observed_accuracy is None and observed_f1 is None:
            continue
        l2_labels.append(f"{row.get('dataset', '')}\n{row.get('analytical_configuration', '')}")
        accuracy.append(observed_accuracy if observed_accuracy is not None else 0.0)
        f1.append(observed_f1 if observed_f1 is not None else 0.0)
    if l2_labels:
        fig, axis = plt.subplots(figsize=(max(8, len(l2_labels) * 0.65), 5))
        positions = list(range(len(l2_labels)))
        axis.bar([p - 0.2 for p in positions], accuracy, width=0.4, label="Accuracy")
        axis.bar([p + 0.2 for p in positions], f1, width=0.4, label="Macro-F1")
        axis.set_ylim(0, 1.05)
        axis.set_ylabel("Observed score")
        axis.set_title("Level 2 technical metrics recorded by completed or partial runs")
        axis.set_xticks(positions, l2_labels, rotation=70, ha="right", fontsize=8)
        axis.legend()
        axis.grid(axis="y", alpha=0.25)
        fig.tight_layout()
        figure = output / "figure_level2_correctness_effectiveness.png"
        fig.savefig(figure, dpi=220)
        plt.close(fig)
        artefacts["level2_figure"] = figure
    return artefacts


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Generate framework experiment tables and figures from persisted data.")
    parser.add_argument("summary_directory")
    args = parser.parse_args()
    generated = generate_all(args.summary_directory)
    for name, path in generated.items():
        print(f"{name}: {path}")
