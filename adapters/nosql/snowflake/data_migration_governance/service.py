"""Persistent, provider-neutral HITL governance service for Data Migration runs.

This module is intentionally independent of source/target cloud SDKs.  It owns
only recommendation review, auditable decision evidence, and the hard execution
gate used by all four migration experiment packages.
"""
from __future__ import annotations
from .validation_status import VALIDATION_STATUS_RULE, calculate_validation_status

import csv
import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

PENDING_REVIEW = "PENDING_REVIEW"
APPROVED = "APPROVED"
EDITED_PENDING_APPROVAL = "EDITED_PENDING_APPROVAL"
REJECTED = "REJECTED"
NOT_EXECUTED = "NOT_EXECUTED"
EXECUTED = "EXECUTED"
NOT_VALIDATED = "NOT_VALIDATED"
AUTOMATED = "AUTOMATED_INSPECTION"

VALID_ACTIONS = {"APPROVE", "EDIT", "REJECT"}
TERMINAL_STATES = {REJECTED}


class GovernanceDenied(PermissionError):
    """Raised when a migration bypasses the human governance boundary."""


class GovernanceConflict(RuntimeError):
    """Raised when a stale portal request attempts to overwrite newer review state."""


class GovernanceValidationError(ValueError):
    """Raised for server-side invalid review requests or transitions."""


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(item) for item in value]
    if hasattr(value, "item"):
        try:
            return value.item()
        except Exception:
            pass
    return str(value)


def _read_json(path: Path, default: Any) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return default


def _write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(_json_safe(value), indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")


def _write_csv(path: Path, rows: Iterable[dict[str, Any]]) -> None:
    records = [_json_safe(row) for row in rows]
    fields: list[str] = []
    for row in records:
        for key in row:
            if key not in fields:
                fields.append(key)
    if not fields:
        fields = ["record_type"]
        records = [{"record_type": "no_records"}]
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for row in records:
            writer.writerow({
                key: json.dumps(value, sort_keys=True) if isinstance(value := row.get(key), (dict, list)) else value
                for key in fields
            })


def _stable_id(prefix: str, *parts: Any) -> str:
    material = "|".join(str(part) for part in parts)
    return f"{prefix}-{hashlib.sha256(material.encode('utf-8')).hexdigest()[:16].upper()}"


def _records(document: Any) -> list[dict[str, Any]]:
    """Read both legacy evidence wrappers and the shared governance representation."""
    if isinstance(document, dict):
        document = document.get("records", document.get("recommendations", document.get("decisions", [])))
    return [dict(item) for item in document] if isinstance(document, list) else []


def _normalise_mapping_rows(mapping: Any) -> list[dict[str, Any]]:
    """Accept the SQL table report and the NoSQL field dictionary without mutation."""
    if isinstance(mapping, dict) and "mapping" in mapping:
        mapping = mapping["mapping"]
    if isinstance(mapping, list):
        return [dict(row) for row in mapping if isinstance(row, dict)]
    if not isinstance(mapping, dict):
        return []
    rows: list[dict[str, Any]] = []
    for group, value in mapping.items():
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
    return rows


def build_recommendations(run_id: str, mapping: Any, dataset: str, analytical_configuration: Any) -> list[dict[str, Any]]:
    """Create immutable advisory recommendation snapshots from analytical output."""
    recommendations: list[dict[str, Any]] = []
    for ordinal, row in enumerate(_normalise_mapping_rows(mapping), start=1):
        source_field = str(row.get("source_field") or row.get("source_column") or row.get("source") or "").strip()
        target_field = row.get("selected_target") or row.get("target_col") or row.get("target_field") or row.get("ai_suggested_target")
        if not source_field or target_field in {None, ""}:
            continue
        candidates = row.get("alternative_candidates") or row.get("competing_candidates") or row.get("candidates") or []
        if not isinstance(candidates, list):
            candidates = [candidates]
        if not any((candidate == target_field) or (isinstance(candidate, dict) and (candidate.get("target") or candidate.get("target_col")) == target_field) for candidate in candidates):
            candidates = [{"target": target_field, "similarity": row.get("confidence", row.get("confidence_score"))}, *candidates]
        source_entity = row.get("source_entity") or row.get("table") or dataset
        recommendation_id = _stable_id("REC", run_id, source_entity, source_field, ordinal)
        recommendations.append({
            "recommendation_id": recommendation_id,
            "run_id": run_id,
            "source_entity": source_entity,
            "source_field": source_field,
            "proposed_target_field": str(target_field),
            "confidence_score": row.get("confidence", row.get("confidence_score", row.get("similarity"))),
            "analytical_configuration": _json_safe(analytical_configuration),
            "alternative_candidates": _json_safe(candidates),
            "supporting_profiling_evidence": _json_safe(row.get("profiling_evidence", row.get("field_samples"))),
            "supporting_analysis_evidence": _json_safe({
                "normalised_source": row.get("normalised_source"),
                "normalised_target": row.get("normalised_target"),
                "ground_truth_target": row.get("ground_truth_target"),
                "correct_against_ground_truth": row.get("correct"),
            }),
            "proposed_transformation": _json_safe(row.get("transformation_rule") or {
                "datatype_conversion": row.get("sql_type") or row.get("target_type"),
                "flattening_rule": row.get("flattening_rule"),
            }),
            "validation_information": "Validation remains NOT_EXECUTED until a human-approved mapping is transformed and executed.",
            "governance_status": PENDING_REVIEW,
            "version": 1,
            "created_at": utc_now(),
            "advisory_only": True,
        })
    return recommendations


def _normalise_batch_event(raw: dict[str, Any]) -> dict[str, Any]:
    action = str(raw.get("action") or raw.get("review_action") or "").upper().strip()
    if action not in VALID_ACTIONS:
        raise GovernanceValidationError(f"Unsupported review action {action!r}; use APPROVE, EDIT, or REJECT.")
    return {
        "recommendation_id": raw.get("recommendation_id"),
        "source_field": raw.get("source_field") or raw.get("source_column"),
        "action": action,
        "reviewer_id": str(raw.get("reviewer_id") or raw.get("reviewer") or "").strip(),
        "comment": str(raw.get("comment") or raw.get("reviewer_comment") or raw.get("reason") or "").strip(),
        "edited_target_field": raw.get("edited_target") or raw.get("edited_recommendation") or raw.get("target_field"),
        "edited_transformation": raw.get("edited_transformation") or raw.get("transformation_rule"),
        "expected_version": raw.get("expected_version"),
    }


def load_batch_events(review_file: str | Path | None) -> list[dict[str, Any]]:
    if not review_file:
        return []
    path = Path(review_file)
    if not path.exists():
        raise FileNotFoundError(f"Review decision file does not exist: {path}")
    if path.suffix.lower() == ".csv":
        with path.open(encoding="utf-8", newline="") as handle:
            raw = list(csv.DictReader(handle))
    else:
        raw = _read_json(path, [])
        if isinstance(raw, dict):
            raw = raw.get("decisions", raw.get("reviews", []))
    if not isinstance(raw, list):
        raise GovernanceValidationError("Review file must contain a JSON/CSV list of review events.")
    return [_normalise_batch_event(item) for item in raw if isinstance(item, dict)]


@dataclass
class GovernanceRun:
    """Persistent state and transition service for one migration run."""

    run_directory: Path
    run_id: str
    source_system: str | None = None
    target_platform: str | None = None
    dataset: str | None = None
    analytical_configuration: Any = None
    execution_mode: str = AUTOMATED
    experiment_context: Any = None

    @classmethod
    def create(
        cls,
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
        execution_mode: str = AUTOMATED,
        experiment_context: Any = None,
    ) -> "GovernanceRun":
        instance = cls(
            Path(run_directory), run_id, source_system, target_platform, dataset,
            analytical_configuration, execution_mode, _json_safe(experiment_context or {}),
        )
        instance.run_directory.mkdir(parents=True, exist_ok=True)
        instance._source_profile = _json_safe(source_profile)
        instance._analysis_results = _json_safe(analysis_results)
        instance._source_mapping = _json_safe(mapping)
        instance._recommendations = build_recommendations(run_id, mapping, dataset, analytical_configuration)
        instance._reviews: list[dict[str, Any]] = []
        instance._decisions: list[dict[str, Any]] = []
        instance._persist(governance_event="recommendations_generated")
        return instance

    @classmethod
    def load(cls, run_directory: str | Path) -> "GovernanceRun":
        directory = Path(run_directory)
        metadata = _read_json(directory / "run_metadata.json", {})
        payload = metadata.get("payload", metadata) if isinstance(metadata, dict) else {}
        run_id = str(payload.get("run_id") or metadata.get("run_id") or directory.name)
        instance = cls(
            directory,
            run_id,
            payload.get("source_system"),
            payload.get("target_platform"),
            payload.get("dataset"),
            payload.get("analytical_configuration"),
            payload.get("execution_mode", AUTOMATED),
            payload.get("experiment_context", {}),
        )
        source_document = _read_json(directory / "source_profile.json", {})
        analysis_document = _read_json(directory / "analysis_results.json", {})
        instance._source_profile = source_document.get("payload", source_document.get("profile", source_document)) if isinstance(source_document, dict) else source_document
        instance._analysis_results = analysis_document.get("payload", analysis_document.get("analysis", analysis_document)) if isinstance(analysis_document, dict) else analysis_document
        instance._source_mapping = _read_json(directory / "governance_source_mapping.json", {})
        rec_doc = _read_json(directory / "recommendations.json", [])
        instance._recommendations = _records(rec_doc)
        for rec in instance._recommendations:
            rec.setdefault("governance_status", PENDING_REVIEW)
            rec.setdefault("version", 1)
            if "proposed_target_field" not in rec:
                rec["proposed_target_field"] = rec.get("selected_target") or rec.get("target_field") or rec.get("candidate_target")
        instance._reviews = _records(_read_json(directory / "review_records.json", []))
        instance._decisions = _records(_read_json(directory / "decision_records.json", []))
        return instance

    @property
    def recommendations(self) -> list[dict[str, Any]]:
        return [dict(item) for item in self._recommendations]

    @property
    def decisions(self) -> list[dict[str, Any]]:
        return [dict(item) for item in self._decisions]

    def _latest_by_recommendation(self) -> dict[str, dict[str, Any]]:
        latest: dict[str, dict[str, Any]] = {}
        for decision in self._decisions:
            recommendation_id = decision.get("recommendation_id")
            if recommendation_id:
                latest[str(recommendation_id)] = decision
        return latest

    def recommendation_status(self, recommendation_id: str) -> str:
        decision = self._latest_by_recommendation().get(recommendation_id)
        return str(decision.get("decision_status")) if decision else PENDING_REVIEW

    @property
    def governance_status(self) -> str:
        if self.execution_mode == AUTOMATED:
            return AUTOMATED
        if not self._recommendations:
            return PENDING_REVIEW
        statuses = [self.recommendation_status(str(rec["recommendation_id"])) for rec in self._recommendations]
        if REJECTED in statuses:
            return REJECTED
        if EDITED_PENDING_APPROVAL in statuses:
            return EDITED_PENDING_APPROVAL
        if all(status == APPROVED for status in statuses):
            return APPROVED
        return PENDING_REVIEW

    @property
    def execution_status(self) -> str:
        document = _read_json(self.run_directory / "execution_results.json", {})
        return str(document.get("status", document.get("execution_status", NOT_EXECUTED))) if isinstance(document, dict) else NOT_EXECUTED

    def context(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "source_system": self.source_system,
            "source_dataset": self.dataset,
            "target_platform": self.target_platform,
            "migration_type": f"{self.source_system or 'Unknown'} → {self.target_platform or 'Unknown'}",
            "analytical_configuration": self.analytical_configuration,
            "experiment_variant": (self.experiment_context or {}).get("experiment_variant") if isinstance(self.experiment_context, dict) else None,
            "dataset_version": self._profile_value("dataset_version"),
            "source_revision": self._profile_value("source_revision"),
            "workflow_status": "OPERATIONALISED",
            "execution_mode": self.execution_mode,
            "governance_status": self.governance_status,
            "execution_status": self.execution_status,
            "validation_status": self._validation_status(),
            "run_directory": str(self.run_directory),
        }

    def detail(self) -> dict[str, Any]:
        recommendations = []
        latest = self._latest_by_recommendation()
        for rec in self._recommendations:
            record = dict(rec)
            decision = latest.get(str(rec.get("recommendation_id")))
            record["governance_status"] = (AUTOMATED if self.execution_mode == AUTOMATED else (decision.get("decision_status", PENDING_REVIEW) if decision else PENDING_REVIEW))
            record["final_target_field"] = decision.get("target_field") if decision else None
            record["reviewer_id"] = decision.get("reviewer_id") if decision else None
            record["approved_at"] = decision.get("approved_at") if decision else None
            recommendations.append(record)
        def payload(name: str) -> Any:
            document = _read_json(self.run_directory / name, {})
            if isinstance(document, dict):
                return document.get("payload", document.get("results", document.get("records", document)))
            return document

        profile = self._source_profile if isinstance(self._source_profile, dict) else {}
        transformation = payload("transformation_records.json")
        execution = payload("execution_results.json")
        target_sample = transformation.get("target_sample") if isinstance(transformation, dict) else None
        source_sample = None
        for key in ("representative_rows", "sample_documents", "sample_rows", "records"):
            if isinstance(profile, dict) and profile.get(key) is not None:
                source_sample = profile.get(key)
                break
        return {
            "context": self.context(),
            "recommendations": recommendations,
            "decision_records": self.decisions,
            "traceability": _records(_read_json(self.run_directory / "traceability_links.json", [])),
            "artifacts": {
                "source_profile": profile,
                "source_sample": source_sample,
                "analysis_results": self._analysis_results,
                "governance_source_mapping": self._source_mapping,
                "migration_plan": payload("migration_plan.json"),
                "transformation_records": transformation,
                "execution_results": execution,
                "target_sample": target_sample,
                "validation_results": payload("validation_results.json"),
                "level1_metrics": payload("level1_metrics.json"),
                "level2_metrics": payload("level2_metrics.json"),
                "target_schema": payload("target_schema.json"),
                "semantic_ground_truth_reference": payload("semantic_ground_truth_reference.json"),
            },
        }

    def submit_review(
        self,
        recommendation_id: str,
        *,
        action: str,
        reviewer_id: str,
        comment: str = "",
        expected_version: int | None = None,
        edited_target_field: Any = None,
        edited_transformation: Any = None,
        decision_source: str = "portal",
    ) -> dict[str, Any]:
        if self.execution_mode == AUTOMATED:
            raise GovernanceValidationError("This Data Migration run is in automated inspection mode; human review is not part of this experiment.")
        action = str(action).upper().strip()
        reviewer_id = str(reviewer_id).strip()
        comment = str(comment).strip()
        if action not in VALID_ACTIONS:
            raise GovernanceValidationError("Review action must be APPROVE, EDIT, or REJECT.")
        if not reviewer_id:
            raise GovernanceValidationError("A verified reviewer ID is required.")
        rec = next((item for item in self._recommendations if item.get("recommendation_id") == recommendation_id), None)
        if rec is None:
            raise GovernanceValidationError("The submitted recommendation does not belong to this migration run.")
        current_status = self.recommendation_status(recommendation_id)
        current_version = int(rec.get("version", 1))
        if expected_version is not None and int(expected_version) != current_version:
            raise GovernanceConflict("The recommendation was changed by another reviewer. Refresh the run before submitting a decision.")
        if current_status in TERMINAL_STATES:
            raise GovernanceValidationError("A rejected recommendation is terminal and cannot be executed or altered.")
        if action == "REJECT" and not comment:
            raise GovernanceValidationError("A rejection reason is required.")
        if action == "EDIT":
            if edited_target_field in {None, ""} and (edited_transformation is None or edited_transformation == "" or edited_transformation == {}):
                raise GovernanceValidationError("An edit must provide a target mapping and/or transformation change.")
            target = str(edited_target_field or rec.get("proposed_target_field")).strip()
            if not target:
                raise GovernanceValidationError("The edited target mapping must not be empty.")
            status = EDITED_PENDING_APPROVAL
        elif action == "APPROVE":
            status = APPROVED
            target = self._pending_edit_for(recommendation_id).get("edited_recommendation") if self._pending_edit_for(recommendation_id) else rec.get("proposed_target_field")
        else:
            status = REJECTED
            target = self._pending_edit_for(recommendation_id).get("edited_recommendation") if self._pending_edit_for(recommendation_id) else rec.get("proposed_target_field")
        pending_edit = self._pending_edit_for(recommendation_id)
        transformation = (
            edited_transformation if action == "EDIT" and edited_transformation is not None and edited_transformation != ""
            else (pending_edit or {}).get("edited_transformation") or rec.get("proposed_transformation")
        )
        timestamp = utc_now()
        review_id = _stable_id("REVIEW", self.run_id, recommendation_id, len(self._reviews) + 1)
        decision_id = _stable_id("DECISION", self.run_id, recommendation_id, len(self._decisions) + 1)
        review = {
            "review_id": review_id,
            "run_id": self.run_id,
            "recommendation_id": recommendation_id,
            "action": action,
            "reviewer_id": reviewer_id,
            "review_comment": comment,
            "timestamp": timestamp,
            "decision_source": decision_source,
            "decision_status": status,
            "expected_version": current_version,
        }
        decision = {
            "decision_id": decision_id,
            "run_id": self.run_id,
            "recommendation_id": recommendation_id,
            "source_field": rec.get("source_field"),
            "target_field": target,
            "original_recommendation": rec.get("proposed_target_field"),
            "edited_recommendation": (target if (action == "EDIT" or pending_edit) else None),
            "edited_transformation": transformation if (action == "EDIT" or pending_edit) else None,
            "review_action": action,
            "reviewer_id": reviewer_id,
            "review_comment": comment,
            "decision_source": decision_source,
            "decision_status": status,
            "created_at": timestamp,
            "approved_at": timestamp if status == APPROVED else None,
            "supporting_evidence_ids": [self._artefact_id("PROFILE"), self._artefact_id("ANALYSIS"), recommendation_id, review_id],
            "source_entity": rec.get("source_entity"),
        }
        self._reviews.append(review)
        self._decisions.append(decision)
        rec["version"] = current_version + 1
        rec["governance_status"] = status
        self._persist(governance_event="review_submitted")
        return decision

    def apply_batch_reviews(self, review_file: str | Path | None, allowed_reviewers: set[str] | None = None) -> str:
        """Apply reproducible review inputs through exactly the same transition method as the portal."""
        events = load_batch_events(review_file)
        by_source = {str(rec.get("source_field")): str(rec.get("recommendation_id")) for rec in self._recommendations}
        for event in events:
            recommendation_id = event.get("recommendation_id") or by_source.get(str(event.get("source_field")))
            if not recommendation_id:
                raise GovernanceValidationError("A batch review references an unknown recommendation.")
            reviewer = str(event.get("reviewer_id") or "").strip()
            if allowed_reviewers is not None and reviewer not in allowed_reviewers:
                raise GovernanceValidationError("Batch review reviewer is not authorised by the server policy.")
            self.submit_review(
                recommendation_id,
                action=str(event["action"]),
                reviewer_id=reviewer,
                comment=str(event.get("comment") or ""),
                expected_version=(int(event["expected_version"]) if event.get("expected_version") not in {None, ""} else None),
                edited_target_field=event.get("edited_target_field"),
                edited_transformation=event.get("edited_transformation"),
                decision_source="batch_review",
            )
        return self.governance_status

    def assert_execution_allowed(self) -> None:
        if self.execution_mode == AUTOMATED:
            return
        if self.governance_status != APPROVED:
            raise GovernanceDenied("Migration cannot proceed: human approval is required.")
        missing = [rec.get("recommendation_id") for rec in self._recommendations if self.recommendation_status(str(rec.get("recommendation_id"))) != APPROVED]
        if missing:
            raise GovernanceDenied("Migration cannot proceed: human approval is required.")

    def approved_mapping(self) -> Any:
        """Return the original mapping amended only by explicitly approved human decisions."""
        self.assert_execution_allowed()
        if self.execution_mode == AUTOMATED:
            return self._source_mapping
        decision_by_key = {
            (str(item.get("source_entity") or self.dataset), str(item.get("source_field"))): item
            for item in self._latest_by_recommendation().values()
            if item.get("decision_status") == APPROVED
        }

        def amend(row: dict[str, Any], fallback_field: str | None = None, entity: str | None = None) -> dict[str, Any]:
            source_field = str(row.get("source_field") or row.get("source_column") or row.get("source") or fallback_field or "")
            source_entity = str(row.get("source_entity") or row.get("table") or entity or self.dataset)
            decision = decision_by_key.get((source_entity, source_field))
            if decision is None:
                raise GovernanceDenied("Migration cannot proceed: human approval is required.")
            amended = dict(row)
            if "ai_suggested_target" in amended and "target_col" not in amended:
                amended["ai_suggested_target"] = decision["target_field"]
            else:
                amended["target_col"] = decision["target_field"]
            if decision.get("edited_transformation"):
                amended["transformation_rule"] = decision["edited_transformation"]
            return amended

        mapping = self._source_mapping.get("mapping", self._source_mapping) if isinstance(self._source_mapping, dict) else self._source_mapping
        if not isinstance(mapping, dict):
            return mapping
        amended_mapping: dict[str, Any] = {}
        for group, value in mapping.items():
            if isinstance(value, dict):
                amended_mapping[group] = amend(value, group, self.dataset)
            elif isinstance(value, list):
                amended_mapping[group] = [amend(item, None, group) if isinstance(item, dict) else item for item in value]
            else:
                amended_mapping[group] = value
        if isinstance(self._source_mapping, dict) and "mapping" in self._source_mapping:
            result = dict(self._source_mapping)
            result["mapping"] = amended_mapping
            return result
        return amended_mapping

    def execution_plan(self) -> dict[str, Any]:
        latest = self._latest_by_recommendation()
        records = []
        for rec in self._recommendations:
            decision = latest.get(str(rec.get("recommendation_id")), {})
            records.append({
                "plan_id": _stable_id("PLAN", self.run_id, rec.get("recommendation_id")),
                "run_id": self.run_id,
                "recommendation_id": rec.get("recommendation_id"),
                "source_entity": rec.get("source_entity"),
                "source_field": rec.get("source_field"),
                "target_field": decision.get("target_field", rec.get("proposed_target_field")),
                "original_recommendation": rec.get("proposed_target_field"),
                "transformation_rule": decision.get("edited_transformation") or rec.get("proposed_transformation"),
                "approval_status": (AUTOMATED if self.execution_mode == AUTOMATED else decision.get("decision_status", PENDING_REVIEW)),
                "decision_id": decision.get("decision_id"),
            })
        plan = {"run_id": self.run_id, "governance_status": self.governance_status, "records": records}
        _write_json(self.run_directory / "review_plan_for_execution.json", plan)
        return plan

    def record_execution(self, transformation: Any, execution: Any, validation: Any) -> None:
        self.assert_execution_allowed()
        execution_data = _json_safe(execution)
        successful = bool(execution_data.get("success")) if isinstance(execution_data, dict) else False
        status = EXECUTED if successful else "FAILED"
        validation_data = _json_safe(validation)
        validation_payload = validation_data if isinstance(validation_data, dict) else {"raw_validation": validation_data}
        validation_aggregation = calculate_validation_status(validation_payload, execution_succeeded=successful)
        validation_data = {**validation_payload, **validation_aggregation, "execution_succeeded": successful}
        validation_status = validation_aggregation["status"]
        _write_json(self.run_directory / "transformation_records.json", {"artefact_id": self._artefact_id("TRANSFORM"), "run_id": self.run_id, "status": EXECUTED, "records": _json_safe(transformation)})
        _write_json(self.run_directory / "execution_results.json", {"artefact_id": self._artefact_id("EXECUTION"), "run_id": self.run_id, "status": status, "results": execution_data})
        _write_json(self.run_directory / "validation_results.json", {"artefact_id": self._artefact_id("VALIDATION"), "run_id": self.run_id, "status": validation_status, "validation_status": validation_status, "validation_status_rule": VALIDATION_STATUS_RULE, "execution_succeeded": successful, "checks": validation_aggregation["checks"], "results": validation_data})
        self._persist(governance_event="execution_recorded", preserve_downstream=True)

    def _pending_edit_for(self, recommendation_id: str) -> dict[str, Any] | None:
        for decision in reversed(self._decisions):
            if decision.get("recommendation_id") == recommendation_id and decision.get("decision_status") == EDITED_PENDING_APPROVAL:
                return decision
        return None

    def _profile_value(self, key: str) -> Any:
        profile = self._source_profile
        if isinstance(profile, dict):
            payload = profile.get("payload", profile.get("profile", profile))
            return payload.get(key) if isinstance(payload, dict) else None
        return None

    def _validation_status(self) -> str:
        document = _read_json(self.run_directory / "validation_results.json", {})
        return str(document.get("validation_status", document.get("status", NOT_VALIDATED))) if isinstance(document, dict) else NOT_VALIDATED

    def _artefact_id(self, kind: str) -> str:
        return _stable_id(kind, self.run_id)

    def _persist(self, *, governance_event: str, preserve_downstream: bool = False) -> None:
        self.run_directory.mkdir(parents=True, exist_ok=True)
        execution_status = self.execution_status if preserve_downstream else NOT_EXECUTED
        validation_status = self._validation_status() if preserve_downstream else NOT_VALIDATED
        metadata = {
            "artefact_id": self._artefact_id("RUN"), "run_id": self.run_id,
            "source_system": self.source_system, "dataset": self.dataset,
            "target_platform": self.target_platform, "analytical_configuration": _json_safe(self.analytical_configuration),
            "experiment_context": _json_safe(self.experiment_context or {}),
            "workflow_status": "OPERATIONALISED", "execution_mode": self.execution_mode, "governance_status": self.governance_status,
            "execution_status": execution_status, "validation_status": validation_status, "validation_status_rule": VALIDATION_STATUS_RULE,
            "updated_at": utc_now(), "governance_event": governance_event,
        }
        _write_json(self.run_directory / "run_metadata.json", metadata)
        _write_json(self.run_directory / "source_profile.json", {"artefact_id": self._artefact_id("PROFILE"), "run_id": self.run_id, "payload": self._source_profile})
        _write_json(self.run_directory / "analysis_results.json", {"artefact_id": self._artefact_id("ANALYSIS"), "run_id": self.run_id, "payload": self._analysis_results})
        experiment_context = self.experiment_context if isinstance(self.experiment_context, dict) else {}
        target_schema = experiment_context.get("target_schema")
        ground_truth = experiment_context.get("semantic_ground_truth")
        if isinstance(target_schema, dict):
            _write_json(self.run_directory / "target_schema.json", {
                "artefact_id": self._artefact_id("TARGET-SCHEMA"), "run_id": self.run_id,
                "role": "independent_target_schema_input", "payload": target_schema,
            })
        if isinstance(ground_truth, dict):
            _write_json(self.run_directory / "semantic_ground_truth_reference.json", {
                "artefact_id": self._artefact_id("SEMANTIC-GROUND-TRUTH"), "run_id": self.run_id,
                "role": "evaluation_only_ground_truth_reference", "payload": ground_truth,
            })
        _write_json(self.run_directory / "governance_source_mapping.json", self._source_mapping)
        _write_json(self.run_directory / "recommendations.json", {"artefact_id": self._artefact_id("RECSET"), "run_id": self.run_id, "records": self._recommendations})
        _write_json(self.run_directory / "review_records.json", {"artefact_id": self._artefact_id("REVIEWSET"), "run_id": self.run_id, "records": self._reviews})
        _write_json(self.run_directory / "decision_records.json", {"artefact_id": self._artefact_id("DECISIONSET"), "run_id": self.run_id, "records": self._decisions})
        _write_csv(self.run_directory / "decision_records.csv", self._decisions)
        _write_json(self.run_directory / "migration_plan.json", self.execution_plan())
        if not preserve_downstream:
            blocked = {
                "run_id": self.run_id, "status": NOT_EXECUTED, "governance_status": self.governance_status,
                "reason": "Awaiting the normal automated transformation, execution, and validation stages.",
            }
            _write_json(self.run_directory / "transformation_records.json", blocked)
            _write_json(self.run_directory / "execution_results.json", blocked)
            _write_json(self.run_directory / "validation_results.json", {**blocked, "validation_status": NOT_VALIDATED, "validation_status_rule": VALIDATION_STATUS_RULE, "checks": []})
        self._write_traceability(execution_status, validation_status)
        self._write_metrics(execution_status, validation_status)
        self._write_summaries(metadata)

    def _write_traceability(self, execution_status: str, validation_status: str) -> None:
        links: list[dict[str, Any]] = [
            {"link_id": self._artefact_id("LINK-SOURCE-PROFILE"), "from_artefact_id": self._artefact_id("RUN"), "to_artefact_id": self._artefact_id("PROFILE"), "link_type": "source_to_profile", "link_status": "PERSISTED"},
            {"link_id": self._artefact_id("LINK-PROFILE-ANALYSIS"), "from_artefact_id": self._artefact_id("PROFILE"), "to_artefact_id": self._artefact_id("ANALYSIS"), "link_type": "profile_to_analysis", "link_status": "PERSISTED"},
        ]
        experiment_context = self.experiment_context if isinstance(self.experiment_context, dict) else {}
        if isinstance(experiment_context.get("target_schema"), dict):
            links.extend([
                {"link_id": self._artefact_id("LINK-RUN-TARGET-SCHEMA"), "from_artefact_id": self._artefact_id("RUN"), "to_artefact_id": self._artefact_id("TARGET-SCHEMA"), "link_type": "run_to_independent_target_schema", "link_status": "PERSISTED"},
                {"link_id": self._artefact_id("LINK-TARGET-SCHEMA-ANALYSIS"), "from_artefact_id": self._artefact_id("TARGET-SCHEMA"), "to_artefact_id": self._artefact_id("ANALYSIS"), "link_type": "target_schema_to_matching", "link_status": "PERSISTED"},
            ])
        if isinstance(experiment_context.get("semantic_ground_truth"), dict):
            links.append({"link_id": self._artefact_id("LINK-ANALYSIS-SEMANTIC-GROUND-TRUTH"), "from_artefact_id": self._artefact_id("ANALYSIS"), "to_artefact_id": self._artefact_id("SEMANTIC-GROUND-TRUTH"), "link_type": "prediction_to_evaluation_ground_truth", "link_status": "EVALUATED"})
        latest = self._latest_by_recommendation()
        for rec in self._recommendations:
            rec_id = str(rec["recommendation_id"])
            decision = latest.get(rec_id)
            plan_id = _stable_id("PLAN", self.run_id, rec_id)
            review_id = decision.get("decision_id") if decision else _stable_id("REVIEW-PENDING", self.run_id, rec_id)
            decision_id = decision.get("decision_id") if decision else _stable_id("DECISION-PENDING", self.run_id, rec_id)
            review_status = decision.get("decision_status") if decision else PENDING_REVIEW
            links.extend([
                {"link_id": _stable_id("LINK", self.run_id, rec_id, "recommend"), "from_artefact_id": self._artefact_id("ANALYSIS"), "to_artefact_id": rec_id, "link_type": "analysis_to_recommendation", "link_status": "GENERATED"},
                {"link_id": _stable_id("LINK", self.run_id, rec_id, "plan"), "from_artefact_id": rec_id, "to_artefact_id": plan_id, "link_type": "recommendation_to_plan", "link_status": "PLANNED"},
                *([] if self.execution_mode == AUTOMATED else [
                    {"link_id": _stable_id("LINK", self.run_id, rec_id, "review"), "from_artefact_id": rec_id, "to_artefact_id": review_id, "link_type": "recommendation_to_review", "link_status": review_status},
                    {"link_id": _stable_id("LINK", self.run_id, rec_id, "decision"), "from_artefact_id": review_id, "to_artefact_id": decision_id, "link_type": "review_to_decision", "link_status": review_status},
                ]),
                {"link_id": _stable_id("LINK", self.run_id, rec_id, "transform"), "from_artefact_id": plan_id, "to_artefact_id": self._artefact_id("TRANSFORM"), "link_type": "plan_to_transformation", "link_status": execution_status},
                {"link_id": _stable_id("LINK", self.run_id, rec_id, "execute"), "from_artefact_id": self._artefact_id("TRANSFORM"), "to_artefact_id": self._artefact_id("EXECUTION"), "link_type": "transformation_to_execution", "link_status": execution_status},
                {"link_id": _stable_id("LINK", self.run_id, rec_id, "validate"), "from_artefact_id": self._artefact_id("EXECUTION"), "to_artefact_id": self._artefact_id("VALIDATION"), "link_type": "execution_to_validation", "link_status": validation_status},
            ])
        _write_json(self.run_directory / "traceability_links.json", {"artefact_id": self._artefact_id("TRACE"), "run_id": self.run_id, "records": links})

    def _write_metrics(self, execution_status: str, validation_status: str) -> None:
        workflow_status = "OPERATIONALISED"
        status = self.governance_status
        latest = self._latest_by_recommendation()
        level1 = {
            "run_id": self.run_id, "workflow_status": workflow_status, "execution_mode": self.execution_mode, "governance_status": status,
            "execution_status": execution_status, "validation_status": validation_status, "validation_status_rule": VALIDATION_STATUS_RULE,
            "total_runs": 1, "operationalised_runs": 1, "workflow_failed_runs": 0,
            "operationalisation_rate": 1.0,             "not_executed_pending_governance_runs": 1 if status == PENDING_REVIEW and execution_status == NOT_EXECUTED else 0,
            "c1_workflow_executability": workflow_status == "OPERATIONALISED",
            "c2_artefact_generation": True,
            "c3_evidence_persistence": True,
            "c4_traceability_persistence": True,
            "c5_multi_configuration_support": self.analytical_configuration is not None,
            "c6_cross_platform_operational_consistency": {"source_system": self.source_system, "target_platform": self.target_platform},

            "recommendations_requiring_review": len(self._recommendations),
            "approved": sum(1 for decision in latest.values() if decision.get("decision_status") == APPROVED),
            "edited_pending_approval": sum(1 for decision in latest.values() if decision.get("decision_status") == EDITED_PENDING_APPROVAL),
            "rejected": sum(1 for decision in latest.values() if decision.get("decision_status") == REJECTED),
        }
        analysis = self._analysis_results if isinstance(self._analysis_results, dict) else {}
        validation_doc = _read_json(self.run_directory / "validation_results.json", {})
        validation = validation_doc.get("results", {}) if isinstance(validation_doc, dict) else {}
        level2 = {
            "run_id": self.run_id,
            "experiment_variant": (self.experiment_context or {}).get("experiment_variant") if isinstance(self.experiment_context, dict) else None,
            "target_schema_version": ((self.experiment_context or {}).get("target_schema") or {}).get("schema_version") if isinstance(self.experiment_context, dict) else None,
            "semantic_ground_truth_id": ((self.experiment_context or {}).get("semantic_ground_truth") or {}).get("ground_truth_id") if isinstance(self.experiment_context, dict) else None,
            "measurement_status": "FULL_EXECUTION_AND_VALIDATION" if execution_status == EXECUTED else "PRE_EXECUTION_ANALYTICAL_MEASUREMENT_ONLY",
            "accuracy": _find_metric(analysis, ("Accuracy", "accuracy")),
            "macro_precision": _find_metric(analysis, ("Precision", "precision", "macro_precision")),
            "macro_recall": _find_metric(analysis, ("Recall", "recall", "macro_recall")),
            "macro_f1": _find_metric(analysis, ("F1-score", "f1_score", "macro_f1")),
            "validation_pass_rate": _find_metric(validation, ("validation_pass_rate", "pass_rate")) if execution_status == EXECUTED else None,
            "smoke_test_pass_rate": _find_metric(validation, ("smoke_pass_rate", "smoke_test_pass_rate")) if execution_status == EXECUTED else None,
        }
        _write_json(self.run_directory / "level1_metrics.json", level1)
        _write_json(self.run_directory / "level2_metrics.json", level2)
        _write_csv(self.run_directory / "level1_metrics.csv", [level1])
        _write_csv(self.run_directory / "level2_metrics.csv", [level2])

    def _write_summaries(self, metadata: dict[str, Any]) -> None:
        summary = {
            "run_id": self.run_id, "dataset": self.dataset, "source_system": self.source_system,
            "target_platform": self.target_platform, "governance_status": self.governance_status,
            "experiment_variant": (self.experiment_context or {}).get("experiment_variant") if isinstance(self.experiment_context, dict) else None,
            "target_schema_version": ((self.experiment_context or {}).get("target_schema") or {}).get("schema_version") if isinstance(self.experiment_context, dict) else None,
            "semantic_ground_truth_id": ((self.experiment_context or {}).get("semantic_ground_truth") or {}).get("ground_truth_id") if isinstance(self.experiment_context, dict) else None,
            "workflow_status": "OPERATIONALISED", "execution_status": metadata["execution_status"],
            "validation_status": metadata["validation_status"], "recommendations": len(self._recommendations),
        }
        _write_json(self.run_directory / "experiment_summary.json", summary)
        _write_csv(self.run_directory / "experiment_summary.csv", [summary])


def _find_metric(value: Any, names: tuple[str, ...]) -> Any:
    if not isinstance(value, dict):
        return None
    for name in names:
        if name in value:
            return value[name]
    for item in value.values():
        found = _find_metric(item, names)
        if found is not None:
            return found
    return None


def assert_execution_allowed(run_directory: str | Path) -> GovernanceRun:
    """Direct-stage guard: always load persisted decisions, never trust request flags."""
    run = GovernanceRun.load(run_directory)
    run.assert_execution_allowed()
    return run


def load_approved_mapping(run_directory: str | Path) -> Any:
    return assert_execution_allowed(run_directory).approved_mapping()


__all__ = [
    "APPROVED", "EDITED_PENDING_APPROVAL", "PENDING_REVIEW", "REJECTED", "GovernanceConflict",
    "GovernanceDenied", "GovernanceRun", "GovernanceValidationError", "assert_execution_allowed",
    "load_approved_mapping", "load_batch_events",
]
