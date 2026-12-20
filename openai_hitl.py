"""OpenAI-backed evidence analysis for the local HITL review flow.

The client sends only compact, current-attempt evidence. OpenAI proposes a
structured diagnosis and bounded repair actions; it never executes a repair.
The local human-review step remains the approval boundary.
"""
from __future__ import annotations

import json
import os
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


OPENAI_RESPONSES_URL = "https://api.openai.com/v1/responses"
DEFAULT_MODEL = "gpt-4.1-mini"
SUPPORTED_ACTIONS = [
    "refresh_source_profile",
    "rerun_schema_matching",
    "rebuild_transform_and_load",
    "persist_current_validation_evidence",
    "rerun_target_validation",
    "enforce_target_schema_output",
    "recoerce_target_types_before_load",
    "repair_target_field_mapping",
]


PROPOSAL_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "properties": {
        "action": {
            "type": "string",
            "enum": ["apply_evidence_based_corrections_and_retry", "stop_and_escalate"],
        },
        "failed_stage": {"type": "string", "enum": ["stage1", "stage2", "stage3", "stage4"]},
        "root_cause": {"type": "string"},
        "evidence_chain": {"type": "array", "items": {"type": "string"}},
        "issue_diagnosis": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "issue_id": {"type": "string"},
                    "severity": {"type": "string", "enum": ["blocking", "warning", "informational"]},
                    "observed": {"type": "array", "items": {"type": "string"}},
                    "evidence_source": {"type": "string"},
                },
                "required": ["issue_id", "severity", "observed", "evidence_source"],
            },
        },
        "proposed_changes": {"type": "array", "items": {"type": "string"}},
        "repair_actions": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "action": {"type": "string", "enum": SUPPORTED_ACTIONS},
                    "stage": {"type": "string"},
                    "issue_id": {"type": ["string", "null"]},
                    "reason": {"type": "string"},
                    "target_field": {"type": ["string", "null"]},
                    "source_field": {"type": ["string", "null"]},
                },
                "required": ["action", "stage", "issue_id", "reason", "target_field", "source_field"],
            },
        },
        "validation": {"type": "string"},
        "rollback": {"type": "string"},
        "evidence_basis": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "failed_criteria": {"type": "array", "items": {"type": "string"}},
                "failure_markers": {"type": "array", "items": {"type": "string"}},
                "failed_validation_check_count": {"type": "integer"},
                "warning_check_count": {"type": "integer"},
                "failure_excerpt": {"type": "array", "items": {"type": "string"}},
            },
            "required": [
                "failed_criteria",
                "failure_markers",
                "failed_validation_check_count",
                "warning_check_count",
                "failure_excerpt",
            ],
        },
    },
    "required": [
        "action",
        "failed_stage",
        "root_cause",
        "evidence_chain",
        "issue_diagnosis",
        "proposed_changes",
        "repair_actions",
        "validation",
        "rollback",
        "evidence_basis",
    ],
}

_LAST_ANALYSIS_STATUS: dict[str, Any] = {}


def last_analysis_status() -> dict[str, Any]:
    """Return the status of the most recent analysis call in this process."""
    return dict(_LAST_ANALYSIS_STATUS)


SYSTEM_PROMPT = """You are the evidence analyst for a controlled data-migration experiment.

Analyze the supplied CURRENT ATTEMPT evidence first. Prior-attempt evidence is
reference-only and may be used to identify recurring issues, but it can never
replace or override current-attempt evidence. Do not infer facts that are
not present. Identify the exact failed validation check, stage, target field,
source field, error text, null rate, row count, raw metric, observed threshold,
or metric delta whenever the evidence contains it. Compare every requirement
for the failed stage with its observed value and state which requirement failed.
Do not describe a failure only as 'data quality' when a nested check gives
a more precise diagnosis. Return the failed stage and an evidence chain connecting
the observed evidence to the proposed root cause.

Return a machine-readable corrective proposal for a human reviewer. The human
must approve the proposal before any action is executed. Choose only the
listed repair actions. Use repair_target_field_mapping only when the evidence
contains a defensible source-field candidate and target-field pairing; provide
both target_field and source_field. Never invent a source field. If evidence is
insufficient for a safe correction, use stop_and_escalate and explain exactly
what is missing. Authentication, permission, quota, network, unknown-database,
credential, and connection-timeout failures require stop_and_escalate unless
the evidence proves that one of the listed local repair actions can resolve them.
Stage 5 is validation-only and is never sent to HITL; do not propose a Stage 5 repair.
A retry proposal MUST contain at least one executable
repair action for the failed stage. A rerun_target_validation action alone is
acceptable only when the underlying target state was already corrected by
another approved action.
For Stage 2 specifically, the only executable retry action is
repair_target_field_mapping. Each such action must name a source field and a
different target candidate that appears in the current attempt's persisted
candidate list; do not propose a generic rerun_schema_matching action. Provide
at most one repair action for each source field and do not assign one target
field to multiple source fields in the same proposal. If a missing prediction
has no defensible candidate, use stop_and_escalate rather than guessing.

The final validation must use fresh output from the current retry attempt, not
prior evidence. Do not include secrets, credentials, raw document values, or
private-key material in the proposal.
"""


def _response_text(payload: dict[str, Any]) -> str:
    direct = payload.get("output_text")
    if isinstance(direct, str) and direct.strip():
        return direct
    chunks: list[str] = []
    for item in payload.get("output", []):
        if not isinstance(item, dict):
            continue
        for content in item.get("content", []):
            if isinstance(content, dict) and isinstance(content.get("text"), str):
                chunks.append(content["text"])
    return "".join(chunks)


def _validate_proposal(proposal: dict[str, Any]) -> dict[str, Any]:
    if proposal.get("action") not in {"apply_evidence_based_corrections_and_retry", "stop_and_escalate"}:
        raise ValueError("OpenAI returned an unsupported HITL proposal action")
    failed_stage = proposal.get("failed_stage")
    if failed_stage not in {"stage1", "stage2", "stage3", "stage4"}:
        raise ValueError("OpenAI returned an invalid or non-recoverable failed_stage")
    if not str(proposal.get("root_cause", "")).strip():
        raise ValueError("OpenAI returned no specific root_cause")
    if not isinstance(proposal.get("evidence_chain"), list) or not proposal["evidence_chain"]:
        raise ValueError("OpenAI returned no evidence_chain")
    actions = proposal.get("repair_actions")
    if not isinstance(actions, list):
        raise ValueError("OpenAI returned no repair_actions array")
    if proposal.get("action") == "apply_evidence_based_corrections_and_retry" and not actions:
        raise ValueError("A retry proposal must contain at least one executable repair action")
    if proposal.get("action") == "apply_evidence_based_corrections_and_retry" and failed_stage == "stage2" and not any(
        isinstance(item, dict) and item.get("action") == "repair_target_field_mapping" for item in actions
    ):
        raise ValueError("A Stage 2 retry must contain at least one concrete source-to-target mapping repair")
    if proposal.get("action") == "apply_evidence_based_corrections_and_retry" and failed_stage == "stage2":
        sources = [item.get("source_field") for item in actions if isinstance(item, dict)]
        targets = [item.get("target_field") for item in actions if isinstance(item, dict)]
        if len(sources) != len(set(sources)):
            raise ValueError("A Stage 2 proposal cannot assign multiple target fields to one source field")
        if len(targets) != len(set(targets)):
            raise ValueError("A Stage 2 proposal cannot assign one target field to multiple source fields")
    for item in actions:
        if not isinstance(item, dict) or item.get("action") not in SUPPORTED_ACTIONS:
            raise ValueError(f"OpenAI returned an unsupported repair action: {item!r}")
        if proposal.get("action") == "apply_evidence_based_corrections_and_retry" and failed_stage == "stage2" and item.get("action") != "repair_target_field_mapping":
            raise ValueError("Stage 2 retries accept only concrete source-to-target mapping repairs")
        if item.get("action") == "repair_target_field_mapping" and not item.get("target_field"):
            raise ValueError("A target-field mapping repair requires target_field")
        if item.get("action") == "repair_target_field_mapping" and not item.get("source_field"):
            raise ValueError("A target-field mapping repair requires source_field")
        action_stage = str(item.get("stage", "")).lower().replace("/", "")
        allowed_stage_names = {failed_stage, failed_stage.replace("stage", ""), failed_stage.replace("stage", "") + "/5", failed_stage.replace("stage", "") + "/4"}
        if failed_stage == "stage3":
            allowed_stage_names.add("stage3_4")
        if action_stage not in {name.replace("/", "") for name in allowed_stage_names}:
            raise ValueError(f"Repair action {item.get('action')} is not targeted at {failed_stage}")
    return proposal


def _compact(value: Any, max_chars: int = 18000) -> Any:
    """Bound evidence size while preserving structured validation details."""
    encoded = json.dumps(value, default=str, ensure_ascii=True)
    if len(encoded) <= max_chars:
        return value
    return {"truncated_evidence": encoded[: max_chars - 120] + "..."}


def analyze_current_attempt(
    *,
    assurance: dict[str, Any],
    validation: dict[str, Any],
    failure_excerpt: list[str],
    schema_methods: list[str],
    failed_stage: str | None = None,
    stage_threshold: dict[str, Any] | None = None,
    prior_evidence: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Ask OpenAI for a structured proposal, or return None when unavailable."""
    _LAST_ANALYSIS_STATUS.clear()
    api_key = os.getenv("OPENAI_API_KEY", "").strip()
    model = os.getenv("HITL_OPENAI_MODEL", DEFAULT_MODEL)
    if not api_key:
        _LAST_ANALYSIS_STATUS.update({"status": "skipped", "reason": "missing_api_key", "model": model})
        return None
    if os.getenv("HITL_OPENAI_ENABLED", "1").lower() in {"0", "false", "no"}:
        _LAST_ANALYSIS_STATUS.update({"status": "skipped", "reason": "disabled_by_environment", "model": model})
        return None

    evidence = {
        "assurance": assurance,
        "selected_schema_methods": schema_methods,
        "failure_excerpt": failure_excerpt,
        "failed_stage": failed_stage,
        "stage_threshold": stage_threshold or {},
        "validation": validation,
        "prior_attempt_reference": prior_evidence or None,
    }
    body = {
        "model": model,
        "store": False,
        "temperature": 0.1,
        "max_output_tokens": 1800,
        "input": [
            {"role": "system", "content": [{"type": "input_text", "text": SYSTEM_PROMPT}]},
            {
                "role": "user",
                "content": [{
                    "type": "input_text",
                    "text": json.dumps(_compact(evidence), ensure_ascii=True, default=str),
                }],
            },
        ],
        "text": {
            "format": {
                "type": "json_schema",
                "name": "hitl_corrective_proposal",
                "strict": True,
                "schema": PROPOSAL_SCHEMA,
            }
        },
    }
    request = Request(
        OPENAI_RESPONSES_URL,
        data=json.dumps(body).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    timeout = float(os.getenv("HITL_OPENAI_TIMEOUT", "30"))
    technical_retry_used = False
    requests_made = 0
    while True:
        requests_made += 1
        try:
            with urlopen(request, timeout=timeout) as response:
                payload = json.loads(response.read().decode("utf-8"))
            text = _response_text(payload)
            try:
                decoded = json.loads(text)
            except json.JSONDecodeError:
                if not technical_retry_used:
                    technical_retry_used = True
                    print("  [HITL] OpenAI returned malformed JSON; making one bounded format retry.", flush=True)
                    continue
                raise
            proposal = _validate_proposal(decoded)
            if not isinstance(proposal, dict):
                raise ValueError("OpenAI returned a non-object proposal")
            proposal["provider"] = "openai"
            proposal["model"] = model
            proposal["response_id"] = payload.get("id")
            _LAST_ANALYSIS_STATUS.update({
                "status": "openai",
                "model": model,
                "response_id": payload.get("id"),
                "requests_made": requests_made,
                "technical_retry_used": technical_retry_used,
            })
            return proposal
        except (HTTPError, URLError, TimeoutError, OSError) as error:
            if not technical_retry_used:
                technical_retry_used = True
                print(f"  [HITL] OpenAI transport error; making one bounded technical retry ({error}).", flush=True)
                continue
            _LAST_ANALYSIS_STATUS.update({
                "status": "fallback",
                "reason": str(error)[:500],
                "error_type": type(error).__name__,
                "model": model,
                "requests_made": requests_made,
                "technical_retry_used": technical_retry_used,
            })
            print(f"  [HITL] OpenAI evidence analysis unavailable after one technical retry; using deterministic fallback ({error}).", flush=True)
            return None
        except (ValueError, json.JSONDecodeError) as error:
            _LAST_ANALYSIS_STATUS.update({
                "status": "fallback",
                "reason": str(error)[:500],
                "error_type": type(error).__name__,
                "model": model,
                "requests_made": requests_made,
                "technical_retry_used": technical_retry_used,
                "semantic_retry_suppressed": True,
            })
            print(f"  [HITL] OpenAI proposal was not safe to execute; suppressing semantic retries and using deterministic candidate repair ({error}).", flush=True)
            return None


__all__ = ["analyze_current_attempt", "last_analysis_status", "SUPPORTED_ACTIONS"]
