#!/usr/bin/env python3
"""Evidence-governed artefact support for the Data Migration experiments.

This module is intentionally independent of cloud-provider SDKs.  It records
what a migration workflow observed, recommended, reviewed, transformed, and
validated; it never turns an analytical recommendation into an approval.
"""
from __future__ import annotations

import csv
import hashlib
import importlib.metadata
import json
import os
import platform
import subprocess
import sys
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable


ARTEFACT_FILES = (
    "run_metadata.json",
    "source_fingerprint.json",
    "source_profile.json",
    "analysis_results.json",
    "candidate_mappings.json",
    "migration_plan.json",
    "recommendations.json",
    "review_records.json",
    "decision_records.json",
    "transformation_records.json",
    "execution_results.json",
    "validation_results.json",
    "traceability_links.json",
    "level1_metrics.json",
    "level2_metrics.json",
    "configuration.json",
)

REVIEW_ACTIONS = {"APPROVE", "EDIT", "REJECT", "PENDING_REVIEW"}


def utc_now() -> str:
    """Return an explicit UTC timestamp suitable for machine records."""
    return datetime.now(timezone.utc).isoformat()


def json_safe(value: Any) -> Any:
    """Convert common experiment objects into JSON-safe values."""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(k): json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [json_safe(v) for v in value]
    if hasattr(value, "item"):
        try:
            return value.item()
        except Exception:
            pass
    return str(value)


def canonical_json(value: Any) -> str:
    return json.dumps(json_safe(value), sort_keys=True, separators=(",", ":"), default=str)


def sha256_value(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(json_safe(payload), indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")


def write_csv(path: Path, rows: Iterable[dict[str, Any]]) -> None:
    records = [json_safe(row) for row in rows]
    fieldnames: list[str] = []
    for record in records:
        for key in record:
            if key not in fieldnames:
                fieldnames.append(key)
    if not fieldnames:
        fieldnames = ["record_type"]
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for record in records:
            flat = {}
            for key in fieldnames:
                value = record.get(key)
                flat[key] = json.dumps(value, sort_keys=True) if isinstance(value, (dict, list)) else value
            writer.writerow(flat)


def append_csv(path: Path, row: dict[str, Any]) -> None:
    """Append one flattened summary row without discarding earlier executions."""
    row = json_safe(row)
    existing: list[dict[str, Any]] = []
    if path.exists():
        with path.open("r", newline="", encoding="utf-8") as handle:
            existing = list(csv.DictReader(handle))
    existing.append(row)
    write_csv(path, existing)


def package_versions(packages: tuple[str, ...] = (
    "numpy", "pandas", "scikit-learn", "sentence-transformers", "pymongo",
    "sqlalchemy", "google-cloud-bigquery", "snowflake-connector-python",
)) -> dict[str, str]:
    versions: dict[str, str] = {}
    for package in packages:
        try:
            versions[package] = importlib.metadata.version(package)
        except importlib.metadata.PackageNotFoundError:
            versions[package] = "not-installed"
    return versions


def git_revision(repository_root: str | Path) -> str:
    """Return the checked-out pipeline revision without making it a prerequisite."""
    try:
        result = subprocess.run(
            ["git", "-C", str(repository_root), "rev-parse", "HEAD"],
            check=True, capture_output=True, text=True, timeout=5,
        )
        return result.stdout.strip()
    except Exception:
        return "not-available"


def environment_manifest() -> dict[str, Any]:
    return {
        "python_version": sys.version,
        "platform": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor(),
        "dependency_versions": package_versions(),
    }


def normalise_review_input(review_file: str | Path | None) -> list[dict[str, Any]]:
    """Read externally supplied decisions; absent decisions remain pending."""
    if not review_file:
        return []
    path = Path(review_file)
    if not path.exists():
        raise FileNotFoundError(f"Review decision file does not exist: {path}")
    if path.suffix.lower() == ".csv":
        with path.open("r", newline="", encoding="utf-8") as handle:
            return list(csv.DictReader(handle))
    payload = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(payload, dict):
        payload = payload.get("reviews", payload.get("decisions", [payload]))
    if not isinstance(payload, list):
        raise ValueError("Review file must contain a list of review decision records.")
    return [entry for entry in payload if isinstance(entry, dict)]


def write_ground_truth_snapshot(
    repository_root: str | Path,
    dataset_key: str,
    mappings: Any,
    mapping_source: str,
    version: str = "existing-config-v1",
) -> Path:
    """Persist an immutable, versioned snapshot of currently configured labels."""
    root = Path(repository_root)
    output = root / "ground_truth" / f"{dataset_key}.json"
    if output.exists():
        return output
    payload = {
        "ground_truth_id": f"GROUND-TRUTH-{dataset_key.upper()}-{version}",
        "dataset": dataset_key,
        "version": version,
        "creation_timestamp": utc_now(),
        "mapping_source": mapping_source,
        "annotator_metadata": None,
        "mappings": json_safe(mappings),
        "content_hash": sha256_value(mappings),
        "immutability_note": "This input is written before execution and is never modified by an experiment run.",
    }
    write_json(output, payload)
    return output


def load_ground_truth(repository_root: str | Path, dataset_key: str) -> dict[str, Any] | None:
    path = Path(repository_root) / "ground_truth" / f"{dataset_key}.json"
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def failure_record(
    run_id: str,
    stage: str,
    error: BaseException | str,
    configuration: dict[str, Any],
    dataset: str,
    target_platform: str,
) -> dict[str, Any]:
    """Construct a persistent failure record; it is never silently dropped."""
    if isinstance(error, BaseException):
        error_type = type(error).__name__
        message = str(error)
        stack_trace = "".join(traceback.format_exception(type(error), error, error.__traceback__))
    else:
        error_type = "RecordedFailure"
        message = str(error)
        stack_trace = None
    return {
        "failure_id": f"FAILURE-{run_id}-{sha256_value([stage, message])[:10].upper()}",
        "run_id": run_id,
        "stage": stage,
        "error_type": error_type,
        "error_message": message,
        "timestamp": utc_now(),
        "configuration": json_safe(configuration),
        "dataset": dataset,
        "target_platform": target_platform,
        "stack_trace": stack_trace,
    }


class EvidencePackageBuilder:
    """Build provider-neutral, inspectable evidence packages for one run."""

    def __init__(
        self,
        run_directory: str | Path,
        run_id: str,
        repository_root: str | Path,
        dataset: str,
        source_system: str,
        target_platform: str,
        analytical_configuration: dict[str, Any],
    ) -> None:
        self.run_directory = Path(run_directory)
        self.run_directory.mkdir(parents=True, exist_ok=True)
        (self.run_directory / "logs").mkdir(exist_ok=True)
        self.run_id = run_id
        self.repository_root = Path(repository_root)
        self.dataset = dataset
        self.source_system = source_system
        self.target_platform = target_platform
        self.analytical_configuration = json_safe(analytical_configuration)
        self._counters: dict[str, int] = {}

    def artefact_id(self, prefix: str) -> str:
        count = self._counters.get(prefix, 0) + 1
        self._counters[prefix] = count
        return f"{prefix}-{self.run_id}-{count:04d}"

    def _document(self, artefact_type: str, prefix: str, payload: Any) -> dict[str, Any]:
        return {
            "artefact_id": self.artefact_id(prefix),
            "artefact_type": artefact_type,
            "run_id": self.run_id,
            "timestamp": utc_now(),
            "payload": json_safe(payload),
        }

    @staticmethod
    def _mapping_rows(mapping_records: Any) -> list[dict[str, Any]]:
        """Accept SQL table reports, NoSQL mapping dictionaries, or flat rows."""
        if mapping_records is None:
            return []
        if isinstance(mapping_records, dict) and "mapping" in mapping_records:
            mapping_records = mapping_records["mapping"]
        rows: list[dict[str, Any]] = []
        if isinstance(mapping_records, dict):
            for group, value in mapping_records.items():
                if isinstance(value, list):
                    for item in value:
                        if isinstance(item, dict):
                            row = dict(item)
                            row.setdefault("source_entity", group)
                            rows.append(row)
                elif isinstance(value, dict):
                    row = dict(value)
                    row.setdefault("source_field", group)
                    rows.append(row)
        elif isinstance(mapping_records, list):
            rows = [dict(item) for item in mapping_records if isinstance(item, dict)]
        return rows

    def _recommendations(self, mapping_records: Any) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        recommendations: list[dict[str, Any]] = []
        candidate_records: list[dict[str, Any]] = []
        for row in self._mapping_rows(mapping_records):
            source_field = row.get("source_field") or row.get("source_column") or row.get("source")
            selected_target = (
                row.get("selected_target") or row.get("target_col") or
                row.get("ai_suggested_target") or row.get("target_field")
            )
            if not source_field or not selected_target:
                continue
            raw_candidates = row.get("candidates") or row.get("alternative_candidates") or []
            candidates: list[dict[str, Any]] = []
            for candidate in raw_candidates:
                if isinstance(candidate, str):
                    candidates.append({"target": candidate, "similarity": None})
                elif isinstance(candidate, dict):
                    candidates.append({
                        "target": candidate.get("target") or candidate.get("target_col") or candidate.get("field"),
                        "similarity": candidate.get("similarity", candidate.get("confidence")),
                    })
            if not any(c.get("target") == selected_target for c in candidates):
                candidates.insert(0, {"target": selected_target, "similarity": row.get("confidence", row.get("confidence_score"))})
            rec_id = self.artefact_id("REC")
            method = row.get("analytical_method") or self.analytical_configuration.get("name")
            recommendation = {
                "recommendation_id": rec_id,
                "run_id": self.run_id,
                "source_entity": row.get("source_entity") or row.get("table") or self.dataset,
                "source_field": source_field,
                "candidate_target": candidates[0].get("target") if candidates else selected_target,
                "selected_target": selected_target,
                "analytical_method": method,
                "analytical_method_id": self.analytical_configuration.get("id"),
                "confidence": row.get("confidence", row.get("confidence_score")),
                "competing_candidates": candidates[1:],
                "supporting_analysis": {
                    "source_normalised": row.get("normalised_source"),
                    "target_normalised": row.get("normalised_target"),
                    "correct_against_ground_truth": row.get("correct"),
                    "ground_truth_target": row.get("ground_truth_target"),
                },
                "generated_transformation_recommendation": row.get("transformation_rule") or {
                    "datatype_conversion": row.get("sql_type") or row.get("target_type"),
                    "flattening_rule": row.get("flattening_rule"),
                },
                "timestamp": utc_now(),
                "recommendation_state": "GENERATED",
                "advisory_only": True,
            }
            recommendations.append(recommendation)
            candidate_records.append({
                "candidate_mapping_id": self.artefact_id("CANDIDATE"),
                "recommendation_id": rec_id,
                "source_field": source_field,
                "selected_target": selected_target,
                "candidates": candidates,
                "confidence": recommendation["confidence"],
                "run_id": self.run_id,
                "timestamp": utc_now(),
            })
        return recommendations, candidate_records

    def _review_records(
        self, recommendations: list[dict[str, Any]], review_file: str | Path | None,
    ) -> list[dict[str, Any]]:
        supplied = normalise_review_input(review_file)
        review_by_rec = {str(row.get("recommendation_id")): row for row in supplied if row.get("recommendation_id")}
        review_by_field = {str(row.get("source_field")): row for row in supplied if row.get("source_field")}
        records: list[dict[str, Any]] = []
        for rec in recommendations:
            supplied_decision = review_by_rec.get(rec["recommendation_id"], review_by_field.get(str(rec["source_field"]), {}))
            action = str(supplied_decision.get("action", "PENDING_REVIEW")).upper()
            if action not in REVIEW_ACTIONS:
                raise ValueError(f"Unsupported review action '{action}'. Expected one of {sorted(REVIEW_ACTIONS)}.")
            edited_target = supplied_decision.get("edited_target") or supplied_decision.get("edited_recommendation")
            status = {
                "APPROVE": "ACCEPTED",
                "EDIT": "EDITED",
                "REJECT": "REJECTED",
                "PENDING_REVIEW": "PENDING_REVIEW",
            }[action]
            records.append({
                "review_id": self.artefact_id("REVIEW"),
                "recommendation_id": rec["recommendation_id"],
                "reviewer_id": supplied_decision.get("reviewer_id") or supplied_decision.get("reviewer_name"),
                "action": action,
                "original_recommendation": rec["selected_target"],
                "edited_recommendation": edited_target if action == "EDIT" else None,
                "reviewer_comment": supplied_decision.get("reviewer_comment"),
                "timestamp": supplied_decision.get("timestamp") or utc_now(),
                "decision_status": status,
                "decision_source": "supplied_review_file" if supplied_decision else "no_decision_supplied",
            })
        return records

    def _plans_and_decisions(
        self,
        recommendations: list[dict[str, Any]],
        reviews: list[dict[str, Any]],
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        review_by_rec = {review["recommendation_id"]: review for review in reviews}
        plans: list[dict[str, Any]] = []
        decisions: list[dict[str, Any]] = []
        for rec in recommendations:
            review = review_by_rec[rec["recommendation_id"]]
            final_target = review["edited_recommendation"] if review["action"] == "EDIT" else rec["selected_target"]
            plan_id = self.artefact_id("PLAN")
            plans.append({
                "plan_id": plan_id,
                "run_id": self.run_id,
                "recommendation_id": rec["recommendation_id"],
                "source_field": rec["source_field"],
                "target_field": final_target,
                "selected_mapping": final_target,
                "alternative_candidates": rec["competing_candidates"],
                "confidence_score": rec["confidence"],
                "transformation_rule": rec["generated_transformation_recommendation"],
                "datatype_conversion": rec["generated_transformation_recommendation"].get("datatype_conversion"),
                "flattening_rule": rec["generated_transformation_recommendation"].get("flattening_rule"),
                "validation_rule": "Recorded in validation_results.json; platform-specific checks are not inferred.",
                "mapping_rationale": rec["supporting_analysis"],
                "analytical_configuration": self.analytical_configuration,
                "approval_status": review["decision_status"],
                "reproducibility_note": "Reconstructed from persisted source, analysis, recommendation, and review artefacts.",
            })
            decisions.append({
                "decision_id": self.artefact_id("DECISION"),
                "migration_run_id": self.run_id,
                "source_entity": rec["source_entity"],
                "source_field_entity": rec["source_field"],
                "target_field_entity": final_target,
                "recommendation": rec["selected_target"],
                "alternatives_considered": rec["competing_candidates"],
                "supporting_evidence_ids": [rec["recommendation_id"], plan_id],
                "transformation_rule": rec["generated_transformation_recommendation"],
                "validation_requirements": "See validation results artefact.",
                "reviewer_decision": review["action"],
                "rationale": review.get("reviewer_comment") or "No human rationale supplied.",
                "approval_status": review["decision_status"],
                "timestamp": utc_now(),
            })
        return plans, decisions

    def _traceability(
        self,
        source_id: str,
        profile_id: str,
        analysis_id: str,
        recommendation_id: str,
        plan_id: str,
        review_id: str,
        decision_id: str,
        transformation_id: str,
        execution_id: str,
        validation_id: str,
        review_status: str,
        execution_status: str,
    ) -> list[dict[str, Any]]:
        """Persist the full evidence chain even when review or execution is pending."""
        decision_status = "APPROVED" if review_status in {"ACCEPTED", "EDITED"} else "NOT_APPROVED"
        downstream_status = "EXECUTED" if execution_status == "EXECUTED" else "NOT_EXECUTED"
        pairs = [
            (source_id, profile_id, "source_to_profiling", "PERSISTED"),
            (profile_id, analysis_id, "profiling_to_analysis", "PERSISTED"),
            (analysis_id, recommendation_id, "analysis_to_recommendation", "GENERATED"),
            (recommendation_id, plan_id, "recommendation_to_plan", "PLANNED"),
            (recommendation_id, review_id, "recommendation_to_review", review_status),
            (review_id, decision_id, "review_to_decision", decision_status),
            (plan_id, transformation_id, "plan_to_transformation", downstream_status),
            (transformation_id, execution_id, "transformation_to_execution", downstream_status),
            (execution_id, validation_id, "execution_to_validation", downstream_status),
        ]
        return [{
            "link_id": self.artefact_id("LINK"),
            "from_artefact_id": source,
            "to_artefact_id": target,
            "link_type": link_type,
            "link_status": status,
            "run_id": self.run_id,
            "timestamp": utc_now(),
        } for source, target, link_type, status in pairs]

    @staticmethod
    def _metric(source: Any, keys: tuple[str, ...]) -> Any:
        if not isinstance(source, dict):
            return None
        for key in keys:
            if key in source:
                return source[key]
        for value in source.values():
            if isinstance(value, dict):
                found = EvidencePackageBuilder._metric(value, keys)
                if found is not None:
                    return found
        return None

    def assemble(
        self,
        *,
        source_profile: dict[str, Any] | None,
        analysis_results: dict[str, Any] | list[Any] | None,
        mapping_records: Any,
        transformation_records: dict[str, Any] | list[Any] | None,
        execution_results: dict[str, Any] | list[Any] | None,
        validation_results: dict[str, Any] | list[Any] | None,
        stage_timings: list[dict[str, Any]] | None,
        configuration: dict[str, Any] | None = None,
        review_file: str | Path | None = None,
        failures: list[dict[str, Any]] | None = None,
        completion_status: str = "COMPLETED",
        ground_truth_path: str | Path | None = None,
        workflow_status: str | None = None,
        governance_status: str | None = None,
        execution_status: str | None = None,
    ) -> dict[str, Any]:
        """Persist one complete Level 1/Level 2 evidence package and summaries."""
        configuration = dict(configuration or {})
        failures = list(failures or [])
        source_profile = dict(source_profile or {})
        source_profile.setdefault("source_system", self.source_system)
        source_profile.setdefault("dataset_identity", self.dataset)
        source_profile.setdefault("source_revision", "not-recorded-by-source-adapter")
        source_profile.setdefault("dataset_version", "not-recorded-by-source-adapter")
        source_profile.setdefault("execution_configuration", self.analytical_configuration)

        run_metadata = self._document("migration_run", "RUN", {
            "dataset": self.dataset,
            "source_system": self.source_system,
            "target_platform": self.target_platform,
            "analytical_configuration": self.analytical_configuration,
            "completion_status": completion_status,
            "failure_count": len(failures),
        })
        profile_hash = sha256_value(source_profile)
        source_snapshot_hash = (
            source_profile.get("source_snapshot_hash")
            or source_profile.get("dataset_file_hash")
            or source_profile.get("source_data_hash")
        )
        source_fingerprint = self._document("source_fingerprint", "SOURCE", {
            "dataset": self.dataset,
            "source_system": self.source_system,
            "source_snapshot_hash": source_snapshot_hash,
            "profile_hash": profile_hash,
            "source_hash": source_snapshot_hash or profile_hash,
            "source_revision": source_profile.get("source_revision"),
            "dataset_version": source_profile.get("dataset_version"),
            "dataset_file_hash": source_profile.get("dataset_file_hash"),
            "database_product_version": source_profile.get("database_product_version"),
            "container_image_identifier": source_profile.get("container_image_identifier"),
            "pipeline_revision": git_revision(self.repository_root),
            "fingerprint_scope": "Underlying source snapshot when available, plus the persisted discovery/profile record. A profile hash alone is explicitly identified as a fallback rather than a source pin.",
        })
        profile_document = self._document("source_profile", "PROFILE", source_profile)
        analysis_document = self._document("analysis_results", "ANALYSIS", analysis_results or {})
        recommendations, candidate_mappings = self._recommendations(mapping_records)
        review_records = self._review_records(recommendations, review_file)
        migration_plan, decision_records = self._plans_and_decisions(recommendations, review_records)
        transformation_document = self._document("transformation_records", "TRANSFORM", transformation_records or {})
        execution_document = self._document("execution_results", "EXECUTION", execution_results or {})
        validation_document = self._document("validation_results", "VALIDATION", validation_results or {})

        if workflow_status is None:
            workflow_status = "FAILED" if failures else ("OPERATIONALISED" if (source_profile or analysis_results or recommendations) else "NOT_OPERATIONALISED")
        if governance_status is None:
            actions = {record["action"] for record in review_records}
            governance_status = "PENDING_REVIEW" if "PENDING_REVIEW" in actions else ("REVIEWED" if actions else "NOT_REQUIRED")
        if execution_status is None:
            execution_payload = execution_results if isinstance(execution_results, dict) else {}
            execution_status = "EXECUTED" if execution_payload.get("execution_permitted") or execution_payload.get("success") else "NOT_EXECUTED"
        run_metadata["payload"].update({
            "workflow_status": workflow_status,
            "governance_status": governance_status,
            "execution_status": execution_status,
        })

        traces: list[dict[str, Any]] = []
        plans_by_rec = {plan["recommendation_id"]: plan for plan in migration_plan}
        review_by_rec = {review["recommendation_id"]: review for review in review_records}
        decision_by_rec = {(decision.get("source_entity"), decision["source_field_entity"]): decision for decision in decision_records}
        for recommendation in recommendations:
            plan = plans_by_rec[recommendation["recommendation_id"]]
            review = review_by_rec[recommendation["recommendation_id"]]
            decision = decision_by_rec[(recommendation["source_entity"], recommendation["source_field"])]
            traces.extend(self._traceability(
                source_fingerprint["artefact_id"], profile_document["artefact_id"], analysis_document["artefact_id"],
                recommendation["recommendation_id"], plan["plan_id"], review["review_id"], decision["decision_id"],
                transformation_document["artefact_id"], execution_document["artefact_id"], validation_document["artefact_id"],
                review["decision_status"], execution_status,
            ))

        all_known_ids = {
            run_metadata["artefact_id"], source_fingerprint["artefact_id"], profile_document["artefact_id"],
            analysis_document["artefact_id"], transformation_document["artefact_id"], execution_document["artefact_id"],
            validation_document["artefact_id"],
        }
        all_known_ids.update(rec["recommendation_id"] for rec in recommendations)
        all_known_ids.update(plan["plan_id"] for plan in migration_plan)
        all_known_ids.update(review["review_id"] for review in review_records)
        all_known_ids.update(decision["decision_id"] for decision in decision_records)
        trace_endpoints = {link["from_artefact_id"] for link in traces} | {link["to_artefact_id"] for link in traces}
        orphan_links = [link for link in traces if link["from_artefact_id"] not in all_known_ids or link["to_artefact_id"] not in all_known_ids]
        orphan_artefacts = sorted(all_known_ids - trace_endpoints - {run_metadata["artefact_id"]})

        reviews_by_action = {action: sum(1 for review in review_records if review["action"] == action) for action in REVIEW_ACTIONS}
        timings = []
        for timing in stage_timings or []:
            item = dict(timing)
            item.setdefault("run_id", self.run_id)
            item.setdefault("duration_definition", "wall_clock_elapsed_time")
            item.setdefault("duration_ms", None)
            timings.append(item)
        write_json(self.run_directory / "logs" / "stage_timings.json", timings)
        write_json(self.run_directory / "logs" / "failure_records.json", failures)

        configuration_document = self._document("configuration", "CONFIG", {
            **configuration,
            "run_id": self.run_id,
            "analytical_configuration": self.analytical_configuration,
            "ground_truth_input": str(ground_truth_path) if ground_truth_path else None,
            "pipeline_revision": git_revision(self.repository_root),
            "source_reproducibility_controls": {
                "dataset_version": source_profile.get("dataset_version"),
                "dataset_file_hash": source_profile.get("dataset_file_hash"),
                "source_snapshot_hash": source_snapshot_hash,
                "database_product_version": source_profile.get("database_product_version"),
                "container_image_identifier": source_profile.get("container_image_identifier"),
            },
            "environment": environment_manifest(),
        })

        # Save base artefacts before measuring package completion.
        documents = {
            "run_metadata.json": run_metadata,
            "source_fingerprint.json": source_fingerprint,
            "source_profile.json": profile_document,
            "analysis_results.json": analysis_document,
            "candidate_mappings.json": {"artefact_id": self.artefact_id("CANDIDATES"), "run_id": self.run_id, "records": candidate_mappings},
            "migration_plan.json": {"artefact_id": self.artefact_id("PLANSET"), "run_id": self.run_id, "records": migration_plan},
            "recommendations.json": {"artefact_id": self.artefact_id("RECSET"), "run_id": self.run_id, "records": recommendations},
            "review_records.json": {"artefact_id": self.artefact_id("REVIEWSET"), "run_id": self.run_id, "records": review_records},
            "decision_records.json": {"artefact_id": self.artefact_id("DECISIONSET"), "run_id": self.run_id, "records": decision_records},
            "transformation_records.json": transformation_document,
            "execution_results.json": execution_document,
            "validation_results.json": validation_document,
            "traceability_links.json": {"artefact_id": self.artefact_id("TRACE"), "run_id": self.run_id, "records": traces},
            "configuration.json": configuration_document,
        }
        for filename, document in documents.items():
            write_json(self.run_directory / filename, document)

        # The two metrics files are written immediately below; successful assembly
        # therefore has the complete declared package, including self-describing
        # Level 1 and Level 2 artefacts.
        generated_files = list(ARTEFACT_FILES)
        validation_payload = validation_results if isinstance(validation_results, dict) else {}
        validation_observed = execution_status == "EXECUTED" and bool(validation_payload) and validation_payload.get("status") != "NOT_EXECUTED"
        validation_record_status = (
            "PERSISTED_AFTER_EXECUTION" if validation_observed
            else "EXECUTED_WITHOUT_PERSISTED_VALIDATION" if execution_status == "EXECUTED"
            else "NOT_EXECUTED"
        )
        level1_metrics = {
            "artefact_id": self.artefact_id("LEVEL1"),
            "run_id": self.run_id,
            "workflow_executability": {
                "workflow_status": workflow_status,
                "governance_status": governance_status,
                "execution_status": execution_status,
                "total_runs": 1,
                "operationalised_runs": 1 if workflow_status == "OPERATIONALISED" else 0,
                "workflow_failed_runs": 1 if workflow_status == "FAILED" else 0,
                "operationalisation_rate": 1.0 if workflow_status == "OPERATIONALISED" else 0.0,
                "migration_executed_runs": 1 if execution_status == "EXECUTED" else 0,
                "not_executed_pending_governance_runs": 1 if workflow_status == "OPERATIONALISED" and governance_status == "PENDING_REVIEW" and execution_status == "NOT_EXECUTED" else 0,
                "interpretation_note": "Level 1 operationalisation is independent of migration execution and technical outcome.",
            },
            "artefact_generation": {
                "expected_artefacts": len(ARTEFACT_FILES),
                "generated_artefacts": len(generated_files),
                "artefact_generation_rate": round(len(generated_files) / len(ARTEFACT_FILES), 4),
                "missing_artefacts": [item for item in ARTEFACT_FILES if item not in generated_files],
            },
            "evidence_persistence": {
                "evidence_records": len(recommendations) + len(candidate_mappings) + len(decision_records) + len(traces),
                "persisted_recommendations": len(recommendations),
                "persisted_decisions": len(decision_records),
                "persisted_validation_records": 1 if validation_observed else 0,
                "validation_record_status": validation_record_status,
                "validation_accounting_note": "A persisted validation document may describe NOT_EXECUTED status for traceability; it is not counted as an observed validation record.",
            },
            "governance": {
                "recommendations_requiring_review": len(recommendations),
                "pending": reviews_by_action["PENDING_REVIEW"],
                "approved": reviews_by_action["APPROVE"],
                "edited": reviews_by_action["EDIT"],
                "rejected": reviews_by_action["REJECT"],
            },
            "traceability": {
                "total_traceability_links": len(traces),
                "links_per_recommendation": round(len(traces) / len(recommendations), 4) if recommendations else 0.0,
                "links_per_decision": round(len(traces) / len(decision_records), 4) if decision_records else 0.0,
                "orphan_artefacts": orphan_artefacts,
                "orphan_links": orphan_links,
                "inspectability_note": "Link persistence demonstrates inspectability only; it does not establish semantic correctness.",
            },
            "multi_configuration_operation": {
                "analytical_configuration": self.analytical_configuration,
                "workflow_operationalised": workflow_status == "OPERATIONALISED",
                "governance_status": governance_status,
                "execution_status": execution_status,
                "required_evidence_artefacts_generated": len(generated_files) == len(ARTEFACT_FILES),
                "interpretation_note": "All six methods are analytical configurations within the same evidence-and-governance workflow; this is not a model-superiority measure.",
            },
        }
        technical = analysis_results if isinstance(analysis_results, dict) else {}
        level2_metrics = {
            "artefact_id": self.artefact_id("LEVEL2"),
            "run_id": self.run_id,
            "accuracy": self._metric(technical, ("Accuracy", "accuracy")),
            "macro_precision": self._metric(technical, ("Precision", "precision", "macro_precision")),
            "macro_recall": self._metric(technical, ("Recall", "recall", "macro_recall")),
            "macro_f1": self._metric(technical, ("F1-score", "f1_score", "macro_f1")),
            "transformation_correctness": self._metric(transformation_records, ("transformation_correctness",)),
            "data_validation_results": validation_results or {},
            "validation_pass_rate": self._metric(validation_results, ("validation_pass_rate", "pass_rate")),
            "smoke_test_pass_rate": self._metric(validation_results, ("smoke_pass_rate", "smoke_test_pass_rate")),
            "runtime": {"timings": timings, "units": "milliseconds for duration_ms; ISO-8601 UTC timestamps"},
            "memory_usage": self._metric(technical, ("Memory_MB", "memory_mb")),
            "correct_mappings": self._metric(technical, ("ai_correct_suggestions", "correct_mappings")),
            "incorrect_mappings": self._metric(technical, ("incorrect_mappings",)),
            "unresolved_mappings": self._metric(technical, ("unresolved_mappings",)),
            "confidence_distribution": [rec.get("confidence") for rec in recommendations if rec.get("confidence") is not None],
            "datatype_conversion_success": self._metric(transformation_records, ("datatype_conversion_success",)),
            "row_document_count_preservation": self._metric(validation_results, ("row_count", "row_document_count_preservation")),
            "null_rate_preservation": self._metric(validation_results, ("null_rate_preservation",)),
            "schema_structural_consistency": self._metric(validation_results, ("schema_completeness", "schema_structural_consistency")),
            "measurement_status": "FULL_EXECUTION_AND_VALIDATION" if execution_status == "EXECUTED" else "PRE_EXECUTION_ANALYTICAL_MEASUREMENT_ONLY",
            "interpretation_scope": "Level 2 measures are technical effectiveness results only when transformation, execution, and validation occur. Pre-execution matching values are analytical observations, not migration-outcome evidence; no measure establishes model superiority or Level 3 outcomes.",
        }
        write_json(self.run_directory / "level1_metrics.json", level1_metrics)
        write_json(self.run_directory / "level2_metrics.json", level2_metrics)

        summary = {
            "run_id": self.run_id,
            "dataset": self.dataset,
            "source_system": self.source_system,
            "target_platform": self.target_platform,
            "analytical_configuration": self.analytical_configuration.get("name"),
            "completion_status": completion_status,
            "workflow_status": workflow_status,
            "governance_status": governance_status,
            "execution_status": execution_status,
            "failure_count": len(failures),
            "artefact_generation_rate": level1_metrics["artefact_generation"]["artefact_generation_rate"],
            "recommendations": len(recommendations),
            "pending_reviews": reviews_by_action["PENDING_REVIEW"],
            "approved_reviews": reviews_by_action["APPROVE"],
            "edited_reviews": reviews_by_action["EDIT"],
            "rejected_reviews": reviews_by_action["REJECT"],
            "traceability_links": len(traces),
            "accuracy": level2_metrics["accuracy"],
            "macro_f1": level2_metrics["macro_f1"],
            "smoke_test_pass_rate": level2_metrics["smoke_test_pass_rate"],
        }
        write_json(self.run_directory / "experiment_summary.json", summary)
        write_csv(self.run_directory / "experiment_summary.csv", [summary])
        write_csv(self.run_directory / "level1_summary.csv", [{**summary, **level1_metrics["workflow_executability"], **level1_metrics["artefact_generation"]}])
        write_csv(self.run_directory / "level2_summary.csv", [{**summary, "accuracy": level2_metrics["accuracy"], "macro_precision": level2_metrics["macro_precision"], "macro_recall": level2_metrics["macro_recall"], "macro_f1": level2_metrics["macro_f1"], "smoke_test_pass_rate": level2_metrics["smoke_test_pass_rate"]}])
        write_csv(self.run_directory / "traceability_summary.csv", [{**summary, **level1_metrics["traceability"]}])
        write_csv(self.run_directory / "governance_summary.csv", [{**summary, **level1_metrics["governance"]}])
        write_csv(self.run_directory / "configuration_summary.csv", [{**summary, "configuration_hash": sha256_value(configuration_document)}])
        write_csv(self.run_directory / "failure_summary.csv", failures or [{"run_id": self.run_id, "failure_count": 0, "status": "no_failures_recorded"}])

        global_summary = self.repository_root / "results" / "framework_summaries"
        global_summary.mkdir(parents=True, exist_ok=True)
        append_csv(global_summary / "experiment_summary.csv", summary)
        append_csv(global_summary / "level1_summary.csv", {**summary, **level1_metrics["workflow_executability"], **level1_metrics["artefact_generation"]})
        append_csv(global_summary / "level2_summary.csv", {**summary, "accuracy": level2_metrics["accuracy"], "macro_f1": level2_metrics["macro_f1"], "smoke_test_pass_rate": level2_metrics["smoke_test_pass_rate"]})
        append_csv(global_summary / "traceability_summary.csv", {**summary, **level1_metrics["traceability"]})
        append_csv(global_summary / "governance_summary.csv", {**summary, **level1_metrics["governance"]})
        append_csv(global_summary / "configuration_summary.csv", {**summary, "configuration_hash": sha256_value(configuration_document)})
        append_csv(global_summary / "failure_summary.csv", {"run_id": self.run_id, "dataset": self.dataset, "target_platform": self.target_platform, "failure_count": len(failures), "completion_status": completion_status})

        (self.run_directory / "logs" / "framework_evidence.log").write_text(
            f"{utc_now()} evidence package assembled for {self.run_id}; status={completion_status}; failures={len(failures)}\n",
            encoding="utf-8",
        )
        return {
            "run_metadata": run_metadata,
            "level1_metrics": level1_metrics,
            "level2_metrics": level2_metrics,
            "summary": summary,
            "recommendations": recommendations,
            "reviews": review_records,
            "decisions": decision_records,
            "traceability_links": traces,
        }


def approved_mapping_from_reviews(
    mapping: dict[str, dict[str, Any]], review_records: list[dict[str, Any]], recommendations: list[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Return only review-approved or reviewer-edited mappings for execution.

    Pending or rejected recommendations are deliberately excluded. This is the
    executable governance gate that prevents analytical/AI outputs from being
    silently adopted as final migration mappings.
    """
    result: dict[str, dict[str, Any]] = {}
    rec_by_id = {rec["recommendation_id"]: rec for rec in recommendations}
    for review in review_records:
        if review["action"] not in {"APPROVE", "EDIT"}:
            continue
        rec = rec_by_id.get(review["recommendation_id"])
        if not rec:
            continue
        source_field = rec["source_field"]
        if source_field not in mapping:
            continue
        item = dict(mapping[source_field])
        if review["action"] == "EDIT" and review.get("edited_recommendation"):
            item["target_col"] = review["edited_recommendation"]
        result[source_field] = item
    return result


if __name__ == "__main__":
    raise SystemExit("This module is imported by migration runners; it is not a standalone migration command.")
