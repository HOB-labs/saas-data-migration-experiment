"""Runner-facing helpers for the automated Data Migration evidence lifecycle."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from .service import AUTOMATED, GovernanceRun


def prepare_automated_run(
    *,
    run_directory: str | Path,
    run_id: str,
    source_system: str,
    target_platform: str,
    dataset: str,
    analytical_configuration: Any,
    source_profile: Any,
    analysis_results: Any,
    mapping: Any,
    experiment_context: Any = None,
) -> GovernanceRun:
    """Persist the Level 1 evidence baseline before automated transformation.

    Recommendations remain inspectable analytical artefacts; they are not human
    decisions and they do not gate the Data Migration experiment.
    """
    return GovernanceRun.create(
        run_directory=run_directory,
        run_id=run_id,
        source_system=source_system,
        target_platform=target_platform,
        dataset=dataset,
        analytical_configuration=analytical_configuration,
        source_profile=source_profile,
        analysis_results=analysis_results,
        mapping=mapping,
        execution_mode=AUTOMATED,
        experiment_context=experiment_context,
    )


# Compatibility name retained so existing runner imports do not break. Review
# files are intentionally ignored in the automated Data Migration study.
def prepare_governance_run(**kwargs: Any) -> GovernanceRun:
    kwargs.pop("review_file", None)
    kwargs.pop("allowed_reviewers", None)
    return prepare_automated_run(**kwargs)


def write_execution_plan(run: GovernanceRun) -> Path:
    """Persist the inspectable analytical plan consumed by standalone SQL stages."""
    run.execution_plan()
    return run.run_directory / "review_plan_for_execution.json"


# Compatibility alias for existing SQL runner calls.
def write_execution_review_plan(run: GovernanceRun) -> Path:
    return write_execution_plan(run)


def execution_permitted(run: GovernanceRun) -> bool:
    """Automated study runs are executable once Level 1 planning evidence exists."""
    return run.execution_mode == AUTOMATED
