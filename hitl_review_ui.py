"""Local browser UI for bounded AI+HITL evidence review.

The server binds only to loopback, opens the user's default browser, and exits
as soon as the reviewer records a retry or stop/escalate decision.
"""
from __future__ import annotations

import html
import json
import queue
import threading
import uuid
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs
from typing import Any


def _safe_json(value: Any) -> str:
    return html.escape(json.dumps(value, indent=2, default=str))


def _format_stage_threshold(threshold: dict[str, Any]) -> str:
    """Render the failed stage's gate without confusing it with the global score."""
    if not threshold:
        return "No stage threshold was persisted"
    lines = [str(item) for item in threshold.get("requirements", []) if item]
    minimum_metrics = threshold.get("minimum_metrics")
    if isinstance(minimum_metrics, dict):
        lines.append("metrics: " + ", ".join(f"{name} ≥ {float(value):.2f}" for name, value in minimum_metrics.items()))
    if "maximum_critical_field_errors" in threshold:
        lines.append(f"critical field errors ≤ {threshold['maximum_critical_field_errors']}")
    if "minimum_documents" in threshold:
        lines.append(f"profiled source records ≥ {threshold['minimum_documents']}")
    if "minimum_fields" in threshold:
        lines.append(f"profiled source fields ≥ {threshold['minimum_fields']}")
    if "minimum_rows_transformed" in threshold:
        lines.append(f"transformed rows ≥ {threshold['minimum_rows_transformed']}")
    if "maximum_transform_errors" in threshold:
        lines.append(f"transformation errors ≤ {threshold['maximum_transform_errors']}")
    if "minimum_rows_loaded" in threshold:
        lines.append(f"loaded rows ≥ {threshold['minimum_rows_loaded']}")
    if "row_match_tolerance" in threshold:
        lines.append(f"loaded/transformed row preservation ≥ {float(threshold['row_match_tolerance']) * 100:.0f}%")
    if threshold.get("require_load_success"):
        lines.append("load success required")
    if threshold.get("required_validation_status"):
        lines.append(f"validation status = {threshold['required_validation_status']}")
    if "minimum_smoke_pass_rate" in threshold:
        lines.append(f"smoke-test pass rate ≥ {float(threshold['minimum_smoke_pass_rate']) * 100:.0f}%")
    if "allow_warnings" in threshold:
        lines.append("warnings allowed" if threshold["allow_warnings"] else "warnings not allowed")
    return "; ".join(dict.fromkeys(lines))


def _format_repair_action(item: dict[str, Any]) -> str:
    action = html.escape(str(item.get("action", "unknown")))
    reason = html.escape(str(item.get("reason", "No reason recorded")))
    if item.get("action") == "repair_target_field_mapping":
        source = str(item.get("source_field") or "MISSING_SOURCE").strip()
        target = str(item.get("target_field") or "MISSING_TARGET").strip()
        mapping = f"<br><span class=\"muted\">Mapping: <code>{html.escape(source)} -&gt; {html.escape(target)}</code></span>"
    else:
        mapping = ""
    return f"<li><code>{action}</code> - {reason}{mapping}</li>"


def _stage2_candidate_rows(evidence: dict[str, Any]) -> list[dict[str, Any]]:
    validation = evidence.get("validation", {})
    candidate_sources = list(validation.get("mapping_candidate_sources", [])) + list(validation.get("sources", []))
    rows: list[dict[str, Any]] = []
    seen_sources: set[str] = set()
    for source in candidate_sources:
        if not isinstance(source, dict):
            continue
        for item in source.get("mapping_candidates", []):
            if not isinstance(item, dict):
                continue
            source_field = str(item.get("source_field") or "").strip()
            current_target = str(item.get("current_target") or "").strip()
            targets = []
            for value in item.get("candidate_targets", []):
                target = str(value or "").strip()
                if target and target != current_target and target not in targets:
                    targets.append(target)
            if source_field and source_field not in seen_sources and targets:
                rows.append({
                    "source_field": source_field,
                    "current_target": current_target,
                    "candidate_targets": targets,
                })
                seen_sources.add(source_field)
    return rows


def _stage2_target_fields(evidence: dict[str, Any]) -> list[str]:
    validation = evidence.get("validation", {})
    fields: list[str] = []
    for value in validation.get("target_field_names", []):
        field = str(value or "").strip()
        if field and field not in fields:
            fields.append(field)
    for row in _stage2_candidate_rows(evidence):
        for field in [row.get("current_target"), *row.get("candidate_targets", [])]:
            field = str(field or "").strip()
            if field and field not in fields:
                fields.append(field)
    return fields


def _stage2_target_types(evidence: dict[str, Any]) -> dict[str, str]:
    validation = evidence.get("validation", {})
    target_types = {
        str(field).strip(): str(field_type).strip()
        for field, field_type in validation.get("target_field_types", {}).items()
        if str(field).strip() and str(field_type).strip()
    }
    return target_types


def _selected_stage2_repairs(evidence: dict[str, Any], fields: dict[str, list[str]]) -> tuple[list[dict[str, Any]], list[str]]:
    rows = _stage2_candidate_rows(evidence)
    target_lookup = {field.upper(): field for field in _stage2_target_fields(evidence)}
    target_types = _stage2_target_types(evidence)
    proposal = evidence.get("ai_proposal", {})
    issue_id = "schema_mapping_quality_failure"
    if isinstance(proposal, dict) and proposal.get("issue_diagnosis"):
        first_issue = proposal["issue_diagnosis"][0]
        if isinstance(first_issue, dict) and first_issue.get("issue_id"):
            issue_id = str(first_issue["issue_id"])
    selected: list[dict[str, Any]] = []
    errors: list[str] = []
    used_targets: set[str] = set()
    approved_current_targets = {
        str(row.get("current_target") or "").strip().upper()
        for index, row in enumerate(rows)
        if fields.get(f"current_match_approval_{index}", [""])[0] == "1"
        and str(row.get("current_target") or "").strip()
    }
    for index, row in enumerate(rows):
        candidate_target = str(fields.get(f"mapping_{index}", [""])[0] or "").strip()
        human_target_input = str(fields.get(f"human_target_{index}", [""])[0] or "").strip()
        selected_type = str(fields.get(f"human_type_{index}", [""])[0] or "").strip()
        approved_match = fields.get(f"mapping_approval_{index}", [""])[0] == "1"
        current_match_approved = fields.get(f"current_match_approval_{index}", [""])[0] == "1"
        if candidate_target and human_target_input:
            errors.append(f"{row['source_field']}: choose either a candidate or a human target, not both")
            continue
        if human_target_input:
            target = target_lookup.get(human_target_input.upper())
            if not target:
                errors.append(f"{row['source_field']}: human target {human_target_input} is not in the independent target schema")
                continue
        else:
            target = candidate_target
        if not target:
            if selected_type:
                errors.append(f"{row['source_field']}: choose a target before selecting a data type")
            if approved_match:
                errors.append(f"{row['source_field']}: approve a source-to-target match only after selecting a target")
            if not current_match_approved:
                errors.append(f"{row['source_field']} -> {row.get('current_target')}: approve the current match or select an approved replacement")
            continue
        if current_match_approved:
            errors.append(f"{row['source_field']}: choose either approval of the current match or a replacement, not both")
            continue
        source_field = row["source_field"]
        if target.upper() == str(row.get("current_target") or "").upper():
            errors.append(f"{source_field}: the human target must differ from the current target")
            continue
        if target.upper() in approved_current_targets:
            errors.append(f"{source_field}: target {target} is already approved as the current match for another source field")
            continue
        if not human_target_input and target not in row["candidate_targets"]:
            errors.append(f"{source_field}: selected target is not a current-attempt candidate")
            continue
        expected_type = target_types.get(target)
        if not expected_type:
            errors.append(f"{source_field}: no persisted data type is available for target {target}")
            continue
        if not selected_type:
            selected_type = expected_type
        elif selected_type.upper() != expected_type.upper():
            errors.append(f"{source_field}: selected type {selected_type} does not match {target} type {expected_type}")
            continue
        if not approved_match:
            errors.append(f"{source_field} -> {target}: check 'Approve source-to-target match' before retry")
            continue
        if target.upper() in used_targets:
            errors.append(f"{source_field}: target {target} was selected for more than one source field")
            continue
        used_targets.add(target.upper())
        selection_basis = "the independent target schema" if human_target_input else "the current attempt candidate list"
        selected.append({
            "action": "repair_target_field_mapping",
            "stage": "stage2",
            "issue_id": issue_id,
            "reason": f"Human selected {source_field} -> {target} from {selection_basis}.",
            "source_field": source_field,
            "target_field": target,
            "target_type": expected_type,
            "human_approved_match": True,
            "human_approval_decision": "approve_source_target_match",
        })
    if not selected:
        errors.append("Select at least one replacement mapping before approving the Stage 2 retry")
    return selected, errors


def _stage2_mapping_decision_records(
    evidence: dict[str, Any],
    fields: dict[str, list[str]],
    selected: list[dict[str, Any]],
    action: str,
) -> list[dict[str, Any]]:
    rows = _stage2_candidate_rows(evidence)
    target_lookup = {field.upper(): field for field in _stage2_target_fields(evidence)}
    target_types = _stage2_target_types(evidence)
    selected_by_source = {
        str(item.get("source_field")): item
        for item in selected
        if isinstance(item, dict) and item.get("source_field")
    }
    records: list[dict[str, Any]] = []
    for index, row in enumerate(rows):
        candidate_target = str(fields.get(f"mapping_{index}", [""])[0] or "").strip()
        human_target_input = str(fields.get(f"human_target_{index}", [""])[0] or "").strip()
        selected_type = str(fields.get(f"human_type_{index}", [""])[0] or "").strip()
        approved_match = fields.get(f"mapping_approval_{index}", [""])[0] == "1"
        current_match_approved = fields.get(f"current_match_approval_{index}", [""])[0] == "1"
        selected_item = selected_by_source.get(row["source_field"], {})
        raw_target = human_target_input or candidate_target
        normalised_target = target_lookup.get(raw_target.upper(), raw_target) if raw_target else None
        effective_target = selected_item.get("target_field") or normalised_target
        effective_type = selected_item.get("target_type") or selected_type or target_types.get(effective_target or "")
        if selected_item and action == "retry":
            decision = "approve_replacement_source_target_match"
            implementation_status = "pending_stage2_retry"
        elif current_match_approved and action == "retry":
            decision = "approve_current_source_target_match"
            implementation_status = "confirmed_not_repaired"
        elif action == "stop" and (raw_target or approved_match):
            decision = "stop_escalate_not_implemented"
            implementation_status = "not_implemented"
        elif action == "stop" and current_match_approved:
            decision = "approve_current_match_stop_escalate"
            implementation_status = "not_implemented"
        elif action == "retry" and (raw_target or approved_match):
            decision = "selection_rejected_before_retry"
            implementation_status = "not_implemented"
        else:
            decision = "no_replacement_selected"
            implementation_status = "not_implemented"
        records.append({
            "row_index": index,
            "source_field": row["source_field"],
            "current_target": row.get("current_target"),
            "candidate_target_selected": candidate_target or None,
            "human_target_suggestion": human_target_input or None,
            "selected_target": effective_target,
            "selected_target_type": effective_type,
            "approve_current_match": current_match_approved,
            "approve_replacement_match": approved_match,
            "decision": decision,
            "implementation_status": implementation_status,
        })
    return records


_STAGE4_ALTERNATIVE_ACTIONS = (
    "recoerce_target_types_before_load",
    "enforce_target_schema_output",
    "rebuild_transform_and_load",
    "repair_target_field_mapping",
)


def _stage4_action_decisions(
    evidence: dict[str, Any],
    fields: dict[str, list[str]],
    require_executable: bool,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[str]]:
    """Resolve each Stage 4 AI action independently at the human boundary."""
    proposal = evidence.get("ai_proposal", {})
    actions = proposal.get("repair_actions", []) if isinstance(proposal, dict) else []
    selected: list[dict[str, Any]] = []
    records: list[dict[str, Any]] = []
    errors: list[str] = []
    for index, original in enumerate(actions):
        if not isinstance(original, dict):
            errors.append(f"Suggestion {index + 1}: invalid AI action record")
            continue
        decision = str(fields.get(f"stage4_decision_{index}", [""])[0] or "").strip().lower()
        original_action = str(original.get("action") or "").strip()
        record: dict[str, Any] = {
            "action_index": index,
            "ai_action": original_action,
            "ai_reason": original.get("reason"),
            "decision": decision or "not_decided",
            "implementation_status": "not_implemented",
        }
        if decision not in {"approve", "reject", "alternative"}:
            if not require_executable and not decision:
                record["implementation_status"] = "not_reviewed_stop_escalate"
                records.append(record)
                continue
            errors.append(f"Suggestion {index + 1}: choose Approve, Reject, or Provide alternative")
            records.append(record)
            continue
        if decision == "reject":
            record["implementation_status"] = "rejected_by_human"
            records.append(record)
            continue
        if decision == "approve":
            if not original_action:
                errors.append(f"Suggestion {index + 1}: the AI action name is missing")
                records.append(record)
                continue
            approved = dict(original)
            approved.update({
                "human_approved_action": True,
                "human_decision": "approve_ai_suggestion",
                "action_index": index,
            })
            selected.append(approved)
            record.update({"implementation_status": "pending_stage4_retry", "selected_action": original_action})
            records.append(record)
            continue
        alternative_action = str(fields.get(f"stage4_alternative_action_{index}", [""])[0] or "").strip()
        alternative_reason = str(fields.get(f"stage4_alternative_reason_{index}", [""])[0] or "").strip()
        alternative_source = str(fields.get(f"stage4_alternative_source_{index}", [""])[0] or "").strip()
        alternative_target = str(fields.get(f"stage4_alternative_target_{index}", [""])[0] or "").strip()
        if alternative_action not in _STAGE4_ALTERNATIVE_ACTIONS:
            errors.append(f"Suggestion {index + 1}: choose a supported human alternative action")
            records.append(record)
            continue
        if not alternative_reason:
            errors.append(f"Suggestion {index + 1}: explain the human alternative solution")
            records.append(record)
            continue
        if alternative_action == "repair_target_field_mapping" and (not alternative_source or not alternative_target):
            errors.append(f"Suggestion {index + 1}: a mapping alternative requires both source and target fields")
            records.append(record)
            continue
        alternative = {
            "action": alternative_action,
            "stage": "stage4",
            "issue_id": original.get("issue_id") or "stage4_human_alternative",
            "reason": alternative_reason,
            "source_field": alternative_source or None,
            "target_field": alternative_target or None,
            "human_approved_action": True,
            "human_decision": "approve_human_alternative",
            "original_ai_action": original_action,
            "human_alternative": True,
            "action_index": index,
        }
        selected.append(alternative)
        record.update({
            "implementation_status": "pending_stage4_retry",
            "selected_action": alternative_action,
            "human_alternative_reason": alternative_reason,
            "human_alternative_source": alternative_source or None,
            "human_alternative_target": alternative_target or None,
        })
        records.append(record)
    if require_executable and not selected and not errors:
        errors.append("Approve at least one AI suggestion or provide at least one human alternative before retry")
    return selected, records, errors


def _stage4_action_cards(evidence: dict[str, Any], failed_stage: str, proposal: dict[str, Any]) -> str:
    if failed_stage != "stage4" or proposal.get("action") != "apply_evidence_based_corrections_and_retry":
        return ""
    actions = [item for item in proposal.get("repair_actions", []) if isinstance(item, dict)]
    if not actions:
        return '<p class="notice">No individual Stage 4 actions are available for human review; retry is disabled.</p>'
    body: list[str] = []
    alt_options = "".join(
        f'<option value="{html.escape(action, quote=True)}">{html.escape(action.replace("_", " "))}</option>'
        for action in _STAGE4_ALTERNATIVE_ACTIONS
    )
    for index, item in enumerate(actions):
        body.append(
            f'<article class="stage4-action-card" data-stage4-index="{index}">'
            f'<div class="stage4-action-head"><span class="stage4-action-number">Suggestion {index + 1}</span><code>{html.escape(str(item.get("action", "unknown")))}</code></div>'
            f'<p class="muted">{html.escape(str(item.get("reason", "No reason recorded")))}</p>'
            f'<label class="mapping-label" for="stage4_decision_{index}">Human decision</label>'
            f'<select id="stage4_decision_{index}" name="stage4_decision_{index}" data-stage4-decision="1">'
            '<option value="">Choose a decision</option><option value="approve">Approve AI suggestion</option><option value="reject">Reject suggestion</option><option value="alternative">Provide alternative solution</option></select>'
            '<div class="stage4-alternative-fields">'
            f'<label class="mapping-label" for="stage4_alternative_action_{index}">Alternative executable action</label><select id="stage4_alternative_action_{index}" name="stage4_alternative_action_{index}"><option value="">Choose alternative action</option>{alt_options}</select>'
            f'<label class="mapping-label" for="stage4_alternative_reason_{index}">Human solution</label><textarea id="stage4_alternative_reason_{index}" name="stage4_alternative_reason_{index}" placeholder="Describe the evidence-based solution to execute."></textarea>'
            '<div class="stage4-alternative-fields-grid">'
            f'<input name="stage4_alternative_source_{index}" placeholder="Source field (only for mapping alternative)">'
            f'<input name="stage4_alternative_target_{index}" placeholder="Target field (only for mapping alternative)">'
            '</div></div></article>'
        )
    return (
        '<div class="stage4-review"><h3>Individual Stage 4 suggestions</h3>'
        '<p class="decision-note">Decide separately for every AI suggestion. Approved suggestions and approved human alternatives are the only actions that can execute. Rejected suggestions are recorded and not executed. Retry requires at least one approved executable action.</p>'
        f'<div class="stage4-action-cards">{"".join(body)}</div>'
        '<p id="stage4-status" class="notice">Choose Approve, Reject, or Provide alternative for every suggestion.</p></div>'
    )


def _stage2_mapping_table(evidence: dict[str, Any], failed_stage: str, proposal: dict[str, Any]) -> str:
    if failed_stage != "stage2" or proposal.get("action") != "apply_evidence_based_corrections_and_retry":
        return ""
    rows = _stage2_candidate_rows(evidence)
    if not rows:
        return '<p class="notice">No persisted Stage 2 candidate pairs are available; retry is disabled.</p>'
    target_fields = _stage2_target_fields(evidence)
    target_types = _stage2_target_types(evidence)
    type_options = sorted(set(target_types.values()))
    target_types_json = html.escape(json.dumps(target_types), quote=True)
    all_target_fields_json = html.escape(json.dumps(target_fields), quote=True)
    ai_targets = {
        str(item.get("source_field")): str(item.get("target_field"))
        for item in proposal.get("repair_actions", [])
        if isinstance(item, dict) and item.get("action") == "repair_target_field_mapping"
    }
    body = []
    for index, row in enumerate(rows):
        options = ['<option value="">No AI candidate selected</option>']
        for target in row["candidate_targets"]:
            suffix = " (AI suggestion)" if ai_targets.get(row["source_field"]) == target else ""
            options.append(f'<option value="{html.escape(target, quote=True)}">{html.escape(target + suffix)}</option>')
        type_options_html = ['<option value="">Choose type</option>']
        type_options_html.extend(
            f'<option value="{html.escape(field_type, quote=True)}">{html.escape(field_type)}</option>'
            for field_type in type_options
        )
        current_target_upper = str(row.get("current_target") or "").strip().upper()
        human_target_options = [
            field for field in target_fields
            if str(field).strip().upper() != current_target_upper
        ]
        human_target_options_html = "".join(
            f'<option value="{html.escape(field, quote=True)}"></option>'
            for field in human_target_options
        )
        body.append(
            f'<article class="mapping-card" data-source-field="{html.escape(str(row["source_field"]), quote=True)}">'
            '<div class="mapping-card-head">'
            f'<div class="mapping-field"><span class="mapping-label">Source field</span><code>{html.escape(row["source_field"])}</code></div>'
            f'<div class="mapping-field"><span class="mapping-label">Current target</span><code>{html.escape(row["current_target"] or "—")}</code>'
            f'<label class="approval-chip current-approval"><input type="checkbox" name="current_match_approval_{index}" value="1" data-current-match-approval="1" data-current-target="{html.escape(str(row.get("current_target") or ""), quote=True)}"><span>Approve current match</span></label></div>'
            '</div>'
            '<div class="mapping-card-body">'
            f'<div class="mapping-control"><label class="mapping-label" for="mapping_{index}">AI/current candidate</label><select id="mapping_{index}" name="mapping_{index}" data-mapping-select="1">{"".join(options)}</select></div>'
            f'<div class="mapping-control"><label class="mapping-label" for="human_target_{index}">Human replacement target</label><input id="human_target_{index}" name="human_target_{index}" data-human-target="1" data-current-target="{html.escape(str(row.get("current_target") or ""), quote=True)}" data-all-targets="{all_target_fields_json}" data-target-types="{target_types_json}" list="target-field-options-{index}" placeholder="Type another target field"><datalist id="target-field-options-{index}">{human_target_options_html}</datalist><label class="approval-chip replacement-approval"><input type="checkbox" name="mapping_approval_{index}" value="1" data-mapping-approval="1"><span>Approve replacement</span></label></div>'
            f'<div class="mapping-control"><label class="mapping-label" for="human_type_{index}">Target data type</label><select id="human_type_{index}" name="human_type_{index}" data-mapping-type="1">{"".join(type_options_html)}</select></div>'
            '</div>'
            '</article>'
        )
    return (
        '<div class="mapping-review">'
        '<h3>Human-selected Stage 2 mappings</h3>'
        '<p class="decision-note">For every source field, either approve the displayed current source-to-target match or select a replacement and approve that replacement. A row cannot approve both. A current target approved in any row is removed from every human replacement list. A typed target must exist in the independent target schema and its data type must match. Each replacement target can be selected only once.</p>'
        f'<div class="mapping-cards">{"".join(body)}</div>'
        '<p id="mapping-status" class="notice">Review every row: approve the current match or approve a replacement. At least one approved replacement is required for retry.</p>'
        '</div>'
    )


def _page(evidence: dict[str, Any], url: str, ui_error: str | None = None, ui_error_target: str | None = None) -> str:
    assurance = evidence.get("assurance", {})
    validation = evidence.get("validation", {})
    proposal = evidence.get("ai_proposal", {})
    stage_gate = assurance.get("stage_gate", {})
    stage_threshold = stage_gate.get("threshold", {})
    score_aggregation = assurance.get("score_aggregation", {})
    method_scores = score_aggregation.get("method_scores", {})
    failed = assurance.get("failed_criteria") or []
    markers = assurance.get("failure_markers") or []
    proposal_changes = proposal.get("proposed_changes") or []
    repair_actions = proposal.get("repair_actions") or []
    issue_diagnosis = proposal.get("issue_diagnosis") or []
    openai_status = proposal.get("openai_analysis_status") or {}
    failed_stage = proposal.get("failed_stage") or assurance.get("failed_stage") or "unknown"
    root_cause = proposal.get("root_cause") or "No specific root cause recorded"
    evidence_chain = proposal.get("evidence_chain") or []
    stage2_has_candidates = failed_stage != "stage2" or bool(_stage2_candidate_rows(evidence))
    retry_allowed = failed_stage != "stage5" and stage2_has_candidates and proposal.get("action") == "apply_evidence_based_corrections_and_retry" and bool(repair_actions)
    stage_threshold_text = _format_stage_threshold(stage_threshold)
    score_rows = []
    for method, item in method_scores.items():
        if not isinstance(item, dict):
            continue
        stage2 = item.get("stage_scores", {}).get("stage2", {})
        method_detail = stage2.get("observed", {}).get("methods", {}).get(method, {}) if isinstance(stage2, dict) else {}
        raw_metrics = method_detail.get("raw_metrics", {}) if isinstance(method_detail, dict) else {}
        normalized_metrics = method_detail.get("normalized_metric_scores", {}) if isinstance(method_detail, dict) else {}
        raw_text = ", ".join(f"{name}={float(value):.4f}" for name, value in raw_metrics.items() if isinstance(value, (int, float))) or "not available"
        normalized_text = ", ".join(f"{name}={float(value):.3f}" for name, value in normalized_metrics.items() if isinstance(value, (int, float))) or "not available"
        score_rows.append(
            f"<li><b>{html.escape(str(method))}</b>: score {float(item.get('score', 0.0)):.3f} / research threshold {float(item.get('threshold', assurance.get('threshold', 0.85))):.2f} — "
            f"{'PASSED' if item.get('passed') else 'FAILED'}<br><span class=\"muted\">Raw Stage 2 metrics: {html.escape(raw_text)}<br>Normalized threshold components (capped at 1.0): {html.escape(normalized_text)}</span></li>"
        )
    score_components_html = "".join(score_rows) or "<li>Per-method score components were not persisted for this attempt.</li>"
    prior_attempts = evidence.get("prior_attempts") or []
    failed_html = "".join(f"<li>{html.escape(str(item))}</li>" for item in failed) or "<li>None recorded</li>"
    markers_html = "".join(f"<li><code>{html.escape(str(item))}</code></li>" for item in markers) or "<li>None recorded</li>"
    changes_html = "".join(f"<li>{html.escape(str(item))}</li>" for item in proposal_changes) or "<li>No explicit changes recorded</li>"
    repair_actions_html = "".join(
        _format_repair_action(item)
        for item in repair_actions if isinstance(item, dict)
    ) or "<li>No executable repair actions recorded</li>"
    evidence_chain_html = "".join(f"<li>{html.escape(str(item))}</li>" for item in evidence_chain) or "<li>No evidence chain recorded</li>"
    diagnosis_html = "".join(
        f"<article class=\"issue-card\"><div class=\"issue-title\"><span class=\"issue-dot\"></span>"
        f"<strong>{html.escape(str(item.get('issue_id', 'Unclassified issue')).replace('_', ' '))}</strong>"
        f"<span class=\"severity\">{html.escape(str(item.get('severity', 'blocking')))}</span></div>"
        f"<div class=\"issue-label\">Observed in this attempt</div><pre>{html.escape(json.dumps(item.get('observed', 'Not recorded'), indent=2, default=str))}</pre>"
        f"<div class=\"issue-source\">Evidence source: {html.escape(str(item.get('evidence_source', 'Current attempt evidence')))}</div></article>"
        for item in issue_diagnosis
    ) or '<p class="muted">No diagnosed issues were recorded.</p>'
    prior_html = "".join(
        f"<li>Attempt {html.escape(str(item.get('attempt', '—')))} — score {html.escape(str(item.get('score', '—')))} — {'passed' if item.get('passed') else 'not passed'}</li>"
        for item in prior_attempts if isinstance(item, dict)
    ) or "<li>No previous attempt in this case</li>"
    mapping_table_html = _stage2_mapping_table(evidence, str(failed_stage), proposal)
    stage4_action_cards_html = _stage4_action_cards(evidence, str(failed_stage), proposal)
    error_modal_html = (
        '<div id="error-modal" class="modal-backdrop" hidden role="alertdialog" aria-modal="true" aria-labelledby="error-modal-title">'
        '<div class="modal-card error-modal-card"><button type="button" class="modal-close" id="error-modal-close" aria-label="Close error">×</button>'
        '<p class="modal-kicker">Action needed</p><h2 id="error-modal-title">Selection needs attention</h2>'
        '<p id="error-modal-message" class="modal-message"></p><button type="button" class="modal-focus" id="error-modal-focus">Go to highlighted item</button></div></div>'
    )
    initial_error_js = json.dumps(ui_error or "", ensure_ascii=True)
    initial_error_target_js = json.dumps(ui_error_target or "", ensure_ascii=True)
    mapping_script = """<script>
(() => {
  const selects = Array.from(document.querySelectorAll('select[data-mapping-select="1"]'));
  const inputs = Array.from(document.querySelectorAll('input[data-human-target="1"]'));
  const types = Array.from(document.querySelectorAll('select[data-mapping-type="1"]'));
  const approvals = Array.from(document.querySelectorAll('input[data-mapping-approval="1"]'));
  const currentApprovals = Array.from(document.querySelectorAll('input[data-current-match-approval="1"]'));
  const cards = Array.from(document.querySelectorAll('.mapping-card'));
  const stage4Cards = Array.from(document.querySelectorAll('.stage4-action-card'));
  const stage4Decisions = Array.from(document.querySelectorAll('select[data-stage4-decision="1"]'));
  const targetTypes = inputs.length ? JSON.parse(inputs[0].dataset.targetTypes || '{}') : {};
  const button = document.getElementById('retry-button');
  const status = document.getElementById('mapping-status') || document.getElementById('stage4-status');
  const errorModal = document.getElementById('error-modal');
  const errorMessage = document.getElementById('error-modal-message');
  const errorClose = document.getElementById('error-modal-close');
  const errorFocus = document.getElementById('error-modal-focus');
  let highlightedCard = null;
  let highlightedControl = null;
  let lastError = '';
  let currentValidation = {valid: true, message: '', index: -1, control: null};
  const currentTargets = currentApprovals.map((approval) => String(approval.dataset.currentTarget || '').trim().toUpperCase());
  const clearHighlights = () => {
    cards.forEach((card) => card.classList.remove('has-error'));
    document.querySelectorAll('.has-error-control').forEach((element) => element.classList.remove('has-error-control'));
    highlightedCard = null;
    highlightedControl = null;
  };
  const showError = (message, index = -1, control = null) => {
    clearHighlights();
    const card = index >= 0 ? (stage4Decisions.length ? stage4Cards[index] : cards[index]) : null;
    if (card) {
      card.classList.add('has-error');
      highlightedCard = card;
      highlightedControl = control || card.querySelector('select, input, .approval-chip');
      if (highlightedControl) highlightedControl.classList.add('has-error-control');
    }
    lastError = message;
    if (errorMessage) errorMessage.textContent = message;
    if (errorModal) errorModal.hidden = false;
    if (card) card.scrollIntoView({behavior: 'smooth', block: 'center'});
  };
  const closeError = () => { if (errorModal) errorModal.hidden = true; };
  if (errorClose) errorClose.addEventListener('click', closeError);
  if (errorModal) errorModal.addEventListener('click', (event) => { if (event.target === errorModal) closeError(); });
  if (errorFocus) errorFocus.addEventListener('click', () => {
    if (highlightedControl) highlightedControl.focus();
    else if (highlightedCard) highlightedCard.scrollIntoView({behavior: 'smooth', block: 'center'});
    closeError();
  });
  if (!button || (!selects.length && !stage4Decisions.length) || !status) {
    if (__INITIAL_ERROR__) showError(__INITIAL_ERROR__, -1);
    return;
  }
  let stage4Validation = {valid: true, message: '', index: -1, control: null};
  const refreshStage4 = (showValidationModal = false) => {
    if (!stage4Decisions.length) return;
    let message = '';
    let errorIndex = -1;
    let errorControl = null;
    const selected = [];
    stage4Decisions.forEach((decision, index) => {
      const value = decision.value;
      if (!value && errorIndex < 0) { errorIndex = index; errorControl = decision; message = `Suggestion ${index + 1}: choose Approve, Reject, or Provide alternative.`; }
      if (value === 'approve') selected.push(value);
      if (value === 'alternative') {
        const action = document.querySelector(`[name="stage4_alternative_action_${index}"]`);
        const reason = document.querySelector(`[name="stage4_alternative_reason_${index}"]`);
        if (!action || !action.value) { if (errorIndex < 0) { errorIndex = index; errorControl = action; message = `Suggestion ${index + 1}: choose the human alternative action.`; } }
        else if (!reason || !reason.value.trim()) { if (errorIndex < 0) { errorIndex = index; errorControl = reason; message = `Suggestion ${index + 1}: describe the human alternative solution.`; } }
        else selected.push(value);
      }
    });
    if (errorIndex < 0 && selected.length === 0) { errorIndex = 0; errorControl = stage4Decisions[0]; message = 'Approve at least one AI suggestion or provide an alternative before retry.'; }
    stage4Validation = {valid: errorIndex < 0, message: message || `${selected.length} Stage 4 action(s) selected; rejected suggestions will not execute.`, index: errorIndex, control: errorControl};
    status.textContent = stage4Validation.message;
    if (showValidationModal && !stage4Validation.valid) showError(stage4Validation.message, stage4Validation.index, stage4Validation.control);
  };
  const rebuildTargetLists = () => {
    const approvedCurrentTargets = new Set(currentApprovals.map((approval, index) => approval.checked ? currentTargets[index] : '').filter(Boolean));
    inputs.forEach((input, index) => {
      const list = document.getElementById(`target-field-options-${index}`);
      if (!list) return;
      let allTargets = [];
      try { allTargets = JSON.parse(input.dataset.allTargets || '[]'); } catch (error) { allTargets = []; }
      const allowedTargets = allTargets.filter((field) => {
        const normalized = String(field).trim().toUpperCase();
        return normalized && normalized !== currentTargets[index] && !approvedCurrentTargets.has(normalized);
      });
      list.innerHTML = allowedTargets.map((field) => `<option value="${String(field).replace(/&/g, '&amp;').replace(/"/g, '&quot;')}"></option>`).join('');
      const selected = input.value.trim().toUpperCase();
      if (selected && !allowedTargets.some((field) => String(field).trim().toUpperCase() === selected)) {
        input.value = '';
        types[index].value = '';
        approvals[index].checked = false;
      }
    });
  };
  const syncType = (index) => {
    const target = (inputs[index].value.trim() || selects[index].value).trim().toUpperCase();
    const matchingField = Object.keys(targetTypes).find((field) => field.toUpperCase() === target);
    const expectedType = matchingField ? String(targetTypes[matchingField]).toUpperCase() : '';
    const matchingOption = Array.from(types[index].options).find((option) => option.value.toUpperCase() === expectedType);
    if (matchingOption) types[index].value = matchingOption.value;
  };
  const refresh = (showValidationModal = false) => {
    rebuildTargetLists();
    clearHighlights();
    const chosenRows = selects.map((select, index) => ({index, target: (inputs[index].value.trim() || select.value).toUpperCase()})).filter((row) => Boolean(row.target));
    const chosen = chosenRows.map((row) => row.target);
    const duplicate = chosen.some((value, index) => chosen.indexOf(value) !== index);
    const invalidRows = chosenRows.filter((row) => !Object.keys(targetTypes).some((field) => field.toUpperCase() === row.target));
    const missingType = chosenRows.some((row) => !types[row.index].value);
    const missingApproval = chosenRows.some((row) => !approvals[row.index].checked);
    const conflictingDecision = chosenRows.some((row) => currentApprovals[row.index].checked);
    const unresolvedRows = selects.map((select, index) => index).filter((index) => !currentApprovals[index].checked && !inputs[index].value.trim() && !selects[index].value);
    selects.forEach((select, index) => Array.from(select.options).forEach((option) => {
      option.disabled = Boolean(option.value) && chosen.includes(option.value.toUpperCase()) && option.value.toUpperCase() !== (inputs[index].value.trim() || select.value).toUpperCase();
    }));
    currentValidation = {valid: !(duplicate || invalidRows.length > 0 || missingType || missingApproval || conflictingDecision || unresolvedRows.length > 0 || chosen.length === 0), message: '', index: -1, control: null};
    let message = '';
    let errorIndex = -1;
    let errorControl = null;
    if (invalidRows.length) { errorIndex = invalidRows[0].index; errorControl = inputs[errorIndex]; message = `${inputs[errorIndex].name.replace('human_target_', 'Source row ')}: choose a target from the independent target schema.`; }
    else if (duplicate) { const duplicateRow = chosenRows.find((row, index) => chosen.indexOf(row.target) !== index); errorIndex = duplicateRow ? duplicateRow.index : -1; errorControl = errorIndex >= 0 ? selects[errorIndex] : null; message = 'Each replacement target can be selected only once.'; }
    else if (conflictingDecision) { errorIndex = chosenRows.find((row) => currentApprovals[row.index].checked)?.index ?? -1; message = 'Choose current-match approval or replacement approval for each row, not both.'; }
    else if (unresolvedRows.length) { errorIndex = unresolvedRows[0]; message = 'Review this highlighted row: approve its current match or select and approve a replacement.'; }
    else if (missingApproval) { const row = chosenRows.find((item) => !approvals[item.index].checked); errorIndex = row ? row.index : -1; message = 'Approve the selected replacement for this highlighted row.'; }
    else if (missingType) { const row = chosenRows.find((item) => !types[item.index].value); errorIndex = row ? row.index : -1; errorControl = errorIndex >= 0 ? types[errorIndex] : null; message = 'Select the target data type for this highlighted replacement.'; }
    currentValidation.message = message || (chosen.length ? `${chosen.length} approved replacement(s) selected.` : 'At least one approved replacement is required for a Stage 2 retry.');
    currentValidation.index = errorIndex;
    currentValidation.control = errorControl;
    status.textContent = currentValidation.message;
    if (showValidationModal && !currentValidation.valid) showError(currentValidation.message, currentValidation.index, currentValidation.control);
  };
  selects.forEach((select, index) => select.addEventListener('change', () => { if (select.value) { inputs[index].value = ''; currentApprovals[index].checked = false; } syncType(index); refresh(false); }));
  inputs.forEach((input, index) => input.addEventListener('input', () => { if (input.value.trim()) { selects[index].value = ''; currentApprovals[index].checked = false; } syncType(index); refresh(false); }));
  types.forEach((type) => type.addEventListener('change', () => refresh(false)));
  approvals.forEach((approval) => approval.addEventListener('change', () => refresh(false)));
  currentApprovals.forEach((approval, index) => approval.addEventListener('change', () => { if (approval.checked) { selects[index].value = ''; inputs[index].value = ''; types[index].value = ''; approvals[index].checked = false; } refresh(false); }));
  stage4Decisions.forEach((decision) => decision.addEventListener('change', () => refreshStage4(false)));
  document.querySelectorAll('[name^="stage4_alternative_"]').forEach((field) => field.addEventListener('input', () => refreshStage4(false)));
  if (button.form) button.form.addEventListener('submit', (event) => {
    if (event.submitter && event.submitter !== button) return;
    if (selects.length) refresh(false);
    if (stage4Decisions.length) refreshStage4(false);
    const validation = stage4Decisions.length ? stage4Validation : currentValidation;
    if (!validation.valid) {
      event.preventDefault();
      showError(validation.message, validation.index, validation.control);
    }
  });
  if (selects.length) refresh(false);
  if (stage4Decisions.length) refreshStage4(false);
  const initialError = __INITIAL_ERROR__;
  if (initialError) {
    const target = __INITIAL_ERROR_TARGET__;
    const index = target ? cards.findIndex((card) => card.dataset.sourceField === target) : -1;
    showError(initialError, index);
  }
})();
</script>"""
    mapping_script = mapping_script.replace("__INITIAL_ERROR__", initial_error_js).replace("__INITIAL_ERROR_TARGET__", initial_error_target_js)
    retry_button_html = (
        '<button id="retry-button" class="retry" name="action" value="retry">Approve reviewed mappings and retry Stage '
        + html.escape(str(failed_stage)) + " repair</button>"
        if retry_allowed
        else '<p class="notice">Retry is disabled because no executable repair for this failed stage was proposed.</p>'
    )
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>AI+HITL Evidence Review</title>
<style>
	:root{{--ink:#182432;--muted:#657585;--navy:#102b46;--blue:#116fae;--line:#d9e3ea;--paper:#eef3f7;--card:#fff;--bad:#b42318;--warn:#8a5b00;--good:#176b3a;--shadow:0 8px 24px rgba(26,52,76,.08)}}
	*{{box-sizing:border-box}}body{{margin:0;background:var(--paper);color:var(--ink);font:15px/1.55 Inter,ui-sans-serif,system-ui,-apple-system,"Segoe UI",sans-serif;overflow-x:hidden}}
	.shell{{max-width:1120px;margin:auto;padding:30px 22px 46px}}.hero{{background:linear-gradient(130deg,var(--navy),#0b6595);color:#fff;padding:30px 34px;border-radius:18px;margin-bottom:18px;box-shadow:var(--shadow)}}
	.eyebrow{{margin:0 0 8px;color:#b9def3;text-transform:uppercase;letter-spacing:.12em;font-size:11px;font-weight:800}}h1{{margin:0;font-size:30px;letter-spacing:-.02em}}h2{{margin:0 0 14px;font-size:19px;letter-spacing:-.01em}}h3{{margin:22px 0 10px;font-size:14px;text-transform:uppercase;letter-spacing:.06em;color:#425568}}.muted{{color:var(--muted)}}.hero .muted{{color:#d9eaf7;margin:8px 0 0;max-width:760px}}
	.grid{{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;min-width:0}}.layout{{display:grid;grid-template-columns:minmax(0,.9fr) minmax(0,1.1fr);gap:16px;margin-top:16px;align-items:start;min-width:0}}.layout>*,.grid>*,.issue-stack>*{{min-width:0}}
	.card{{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:22px;box-shadow:var(--shadow);min-width:0;overflow:hidden}}.metric{{padding:14px 15px;border:1px solid var(--line);border-radius:10px;background:#f8fbfd;min-width:0;overflow:hidden}}.metric span{{display:block;color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:.05em;font-weight:750}}.metric strong{{display:block;font-size:17px;margin-top:4px;overflow-wrap:anywhere;word-break:break-word}}
	.badge,.severity{{display:inline-block;padding:5px 9px;border-radius:999px;font-weight:800;font-size:11px;background:#fff1cf;color:var(--warn);max-width:100%;overflow-wrap:anywhere}}ul{{padding-left:20px;margin-top:8px}}li{{margin:7px 0;overflow-wrap:anywhere;word-break:break-word}}code,pre{{font-family:ui-monospace,SFMono-Regular,Menlo,monospace}}pre{{white-space:pre-wrap;overflow-x:auto;overflow-y:auto;max-width:100%;max-height:260px;background:#f7f9fb;border:1px solid var(--line);border-radius:9px;padding:11px;font-size:12px;margin:8px 0;overflow-wrap:anywhere;word-break:break-word}}
        .issue-stack{{display:grid;gap:10px;min-width:0}}.issue-card{{padding:14px;border:1px solid #f0caca;border-left:4px solid var(--bad);border-radius:10px;background:#fffafa;min-width:0;overflow:hidden}}.issue-title{{display:flex;align-items:flex-start;gap:8px;flex-wrap:wrap;font-size:15px;min-width:0}}.issue-title strong{{min-width:0;overflow-wrap:anywhere;word-break:break-word}}.issue-dot{{width:9px;height:9px;border-radius:50%;background:var(--bad);display:inline-block;flex:0 0 auto;margin-top:6px}}.severity{{background:#fde7e7;color:var(--bad);text-transform:uppercase;letter-spacing:.05em;padding:3px 7px;flex:0 0 auto}}.issue-label{{margin-top:10px;color:#536575;font-size:11px;text-transform:uppercase;letter-spacing:.06em;font-weight:800}}.issue-source{{color:var(--muted);font-size:12px;margin-top:8px;overflow-wrap:anywhere;word-break:break-word}}
        .modal-backdrop{{position:fixed;inset:0;z-index:1000;display:grid;place-items:center;padding:20px;background:rgba(10,28,45,.58);backdrop-filter:blur(3px)}}.modal-backdrop[hidden]{{display:none}}.modal-card{{position:relative;width:min(520px,100%);padding:26px;border-radius:16px;background:#fff;box-shadow:0 18px 60px rgba(10,28,45,.28);border-top:5px solid var(--bad)}}.modal-close{{position:absolute;top:8px;right:10px;min-width:0;padding:3px 10px;background:transparent;color:var(--muted);font-size:25px;line-height:1}}.modal-close:hover{{background:#eef3f7;transform:none}}.modal-kicker{{margin:0 0 5px;color:var(--bad);font-size:11px;font-weight:900;letter-spacing:.1em;text-transform:uppercase}}.modal-message{{margin:12px 0 18px;white-space:pre-wrap;overflow-wrap:anywhere}}.modal-focus{{background:var(--navy);color:#fff;min-width:0}}.has-error{{border-color:var(--bad)!important;box-shadow:0 0 0 3px rgba(180,35,24,.16),0 5px 16px rgba(180,35,24,.12)!important}}.has-error-control{{border-color:var(--bad)!important;outline:3px solid rgba(180,35,24,.18);outline-offset:1px}}
	.proposal{{border:1px solid #bcdced;background:#f6fbfe;border-radius:10px;padding:14px;min-width:0;overflow:hidden}}.proposal p{{margin:7px 0;overflow-wrap:anywhere;word-break:break-word}}.action-card{{margin-top:16px;border:2px solid #b8d6e5;background:#fbfdff}}.action-card h2{{margin-bottom:5px}}.decision-note{{margin:0;color:var(--muted);font-size:13px;overflow-wrap:anywhere}}
		textarea{{display:block;width:100%;max-width:100%;min-height:105px;border:1px solid #b9cbd7;border-radius:9px;padding:12px;font:inherit;resize:vertical;background:#fff}}.actions{{display:flex;gap:10px;flex-wrap:wrap;margin-top:14px}}button{{border:0;border-radius:9px;padding:12px 18px;font:inherit;font-weight:800;cursor:pointer;min-width:190px;max-width:100%;white-space:normal}}button:disabled{{opacity:.5;cursor:not-allowed;transform:none!important}}.retry{{background:#176b3a;color:#fff}}.stop{{background:#a72d2d;color:#fff}}button:hover{{filter:brightness(.94);transform:translateY(-1px)}}.notice{{background:#e8f4ff;color:#07538b;border-radius:9px;padding:11px;font-weight:700}}.mapping-review{{margin:18px 0;padding:16px;border:1px solid var(--line);border-radius:10px;background:#f8fbfd;overflow-x:auto}}.mapping-review h3{{margin-top:0}}.mapping-table{{width:100%;border-collapse:collapse;min-width:1180px}}.mapping-table th,.mapping-table td{{padding:10px;border-bottom:1px solid var(--line);text-align:left;vertical-align:top}}.mapping-table th{{font-size:11px;text-transform:uppercase;letter-spacing:.05em;color:#425568}}.mapping-table select,.mapping-table input{{width:100%;min-width:180px;border:1px solid #b9cbd7;border-radius:8px;padding:9px;background:#fff;font:inherit}}.mapping-table input[type="checkbox"]{{width:auto;min-width:0;padding:0;margin-right:6px}}.mapping-table label{{display:block;min-width:190px;font-size:13px;font-weight:700}}.mapping-table .current-approval{{margin-top:8px;min-width:190px;font-size:12px}}
		@media(max-width:850px){{.grid{{grid-template-columns:repeat(2,minmax(0,1fr))}}.layout{{grid-template-columns:1fr}}}}@media(max-width:560px){{.shell{{padding:16px 12px 30px}}.hero{{padding:24px}}.grid{{grid-template-columns:1fr}}button{{width:100%}}}}
			.mapping-table{{min-width:0;table-layout:fixed}}.mapping-table th:nth-child(1){{width:18%}}.mapping-table th:nth-child(2){{width:19%}}.mapping-table th:nth-child(3){{width:20%}}.mapping-table th:nth-child(4){{width:27%}}.mapping-table th:nth-child(5){{width:16%}}.mapping-table th,.mapping-table td{{overflow-wrap:anywhere;word-break:break-word}}.mapping-table code{{display:block;overflow-wrap:anywhere;word-break:break-word}}.mapping-table select,.mapping-table input:not([type="checkbox"]){{min-width:0;max-width:100%;height:40px}}.mapping-table label{{min-width:0;line-height:1.3}}.mapping-table .current-approval{{margin-top:9px;padding:7px 8px;border:1px solid #c9dce6;border-radius:7px;background:#fff;color:#425568;font-size:12px}}#mapping-status{{margin-top:14px;border-left:4px solid #116fae}}
			@media(max-width:900px){{.mapping-review{{overflow-x:visible}}.mapping-table,.mapping-table tbody,.mapping-table tr,.mapping-table td{{display:block;min-width:0;width:100%}}.mapping-table thead{{display:none}}.mapping-table tr{{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px 14px;padding:15px 0;border-bottom:1px solid var(--line)}}.mapping-table td{{padding:3px 0;border:0}}.mapping-table td::before{{display:block;margin-bottom:5px;color:#607487;font-size:10px;font-weight:800;letter-spacing:.06em;text-transform:uppercase}}.mapping-table td:nth-child(1)::before{{content:"Source field"}}.mapping-table td:nth-child(2)::before{{content:"Current target"}}.mapping-table td:nth-child(3)::before{{content:"AI/current candidate"}}.mapping-table td:nth-child(4)::before{{content:"Human target / approval"}}.mapping-table td:nth-child(5)::before{{content:"Target data type"}}}}
                .mapping-review{{overflow:visible}}.mapping-cards{{display:grid;gap:12px;margin-top:14px}}.mapping-card{{background:#fff;border:1px solid #cfdee7;border-radius:12px;padding:14px;box-shadow:0 3px 10px rgba(26,52,76,.05);min-width:0}}.mapping-card-head{{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:12px;padding-bottom:12px;border-bottom:1px solid #e5edf2}}.mapping-label{{display:block;color:#526779;font-size:10px;font-weight:800;letter-spacing:.07em;text-transform:uppercase}}.mapping-field code{{display:block;margin-top:5px;color:#102b46;font-size:13px;overflow-wrap:anywhere;word-break:break-word}}.mapping-card-body{{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1.35fr) minmax(150px,.7fr);gap:12px;padding-top:12px}}.mapping-control{{min-width:0}}.mapping-control select,.mapping-control input:not([type="checkbox"]){{width:100%;min-width:0;height:40px;margin-top:6px;border:1px solid #b9cbd7;border-radius:8px;padding:8px 10px;background:#fff;font:inherit}}.approval-chip{{display:flex!important;align-items:center;gap:7px;min-width:0!important;margin-top:9px;padding:8px 9px;border:1px solid #c9dce6;border-radius:8px;background:#f8fbfd;color:#425568;font-size:12px!important;font-weight:750!important;line-height:1.25}}.approval-chip input[type="checkbox"]{{width:auto!important;min-width:0!important;margin:0!important;flex:0 0 auto}}.replacement-approval{{background:#f2faf5;border-color:#b9ddc6}}#mapping-status{{margin-top:14px;border-left:4px solid #116fae}}.stage4-review{{margin:18px 0;padding:16px;border:1px solid #cfdde7;border-radius:10px;background:#f8fbfd}}.stage4-action-cards{{display:grid;gap:12px;margin-top:14px}}.stage4-action-card{{background:#fff;border:1px solid #cfdee7;border-left:4px solid #116fae;border-radius:12px;padding:15px;box-shadow:0 3px 10px rgba(26,52,76,.05)}}.stage4-action-head{{display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:8px}}.stage4-action-number{{font-size:11px;font-weight:900;letter-spacing:.07em;text-transform:uppercase;color:#116fae}}.stage4-action-card select,.stage4-action-card input,.stage4-action-card textarea{{width:100%;margin-top:6px;border:1px solid #b9cbd7;border-radius:8px;padding:9px;background:#fff;font:inherit}}.stage4-action-card textarea{{min-height:78px;resize:vertical}}.stage4-alternative-fields{{margin-top:12px;padding:12px;border:1px dashed #b9cbd7;border-radius:9px;background:#fbfdfe}}.stage4-alternative-fields-grid{{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}}#stage4-status{{margin-top:14px;border-left:4px solid #116fae}}@media(max-width:560px){{.mapping-card-head,.mapping-card-body,.stage4-alternative-fields-grid{{grid-template-columns:1fr}}}}
        		</style></head><body>{error_modal_html}<main class="shell">
	<header class="hero"><p class="eyebrow">Human decision required</p><h1>AI+HITL Evidence Review</h1><p class="muted">Review what failed, inspect the evidence-based correction, and decide whether the system may perform one bounded retry.</p></header>
<section class="card"><h2>Run under review</h2><div class="grid">
<div class="metric"><span>Dataset</span><strong>{html.escape(str(evidence.get('dataset', '—')))}</strong></div>
<div class="metric"><span>Warehouse</span><strong>{html.escape(str(evidence.get('run_configuration', '—')))}</strong></div>
<div class="metric"><span>Repetition</span><strong>{html.escape(str(evidence.get('repetition', '—')))}</strong></div>
	<div class="metric"><span>Attempt</span><strong>{html.escape(str(evidence.get('attempt', '—')))}</strong></div>
	</div></section>
	<section class="card" style="margin-top:16px"><h2>Previous attempts — reference only</h2><ul>{prior_html}</ul><p class="muted">Previous attempts help identify recurring issues. The final decision will use fresh evidence from the next retry only.</p></section>
		<div class="layout"><section class="card"><h2>Assurance and validation</h2>
		<div class="metric"><span>Attempt summary score</span><strong>{html.escape(str(assurance.get('score', '—')))}</strong><p class="muted">Conservative minimum of the independent method scores; final measurements use each method separately.</p></div>
		<div class="metric" style="margin-top:10px"><span>Per-method research threshold</span><strong>{html.escape(str(assurance.get('threshold', '—')))}</strong><p class="muted">Each dataset + method + warehouse + repetition score must meet this value.</p></div>
	<div class="metric" style="margin-top:10px"><span>Failed-stage threshold</span><strong>{html.escape(str(stage_gate.get('name', failed_stage)))}</strong><p class="muted">{html.escape(stage_threshold_text)}</p></div>
		<h3>Per-method score calculation</h3><p class="muted">Each dataset + method + warehouse + repetition is scored independently as a weighted mean of its five stage-metric scores. Raw metrics remain unchanged; normalized threshold components are capped at 1.0 and are used only for the composite score.</p><ul>{score_components_html}</ul>
	<p><b>Validation status:</b> <span class="badge">{html.escape(str(validation.get('status', 'NOT_AVAILABLE')))}</span></p>
<h3>Failed criteria</h3><ul>{failed_html}</ul><h3>Failure markers</h3><ul>{markers_html}</ul>
		</section><section class="card"><h2>AI corrective proposal</h2><div class="proposal"><p><b>Analysis provider:</b> {html.escape(str(proposal.get('provider', 'unknown')))}{(' / ' + html.escape(str(proposal.get('model'))) if proposal.get('model') else '')}</p><p><b>Recommended action:</b> {html.escape(str(proposal.get('action', '—')).replace('_', ' '))}</p></div>
				<h3>OpenAI analysis status</h3><p><b>{html.escape(str(openai_status.get('status', proposal.get('provider', 'not recorded'))))}</b>{(' — ' + html.escape(str(openai_status.get('reason'))) if openai_status.get('reason') else '')}</p><h3>Failed stage</h3><p><b>{html.escape(str(failed_stage))}</b></p><h3>Specific root cause</h3><p>{html.escape(str(root_cause))}</p><h3>Evidence chain</h3><ol>{evidence_chain_html}</ol>
        <h3>Diagnosed issues from this attempt</h3><div class="issue-stack">{diagnosis_html}</div>
		<h3>Proposed changes</h3><ul>{changes_html}</ul>
		<h3>Actions that will be executed if approved</h3><ul>{repair_actions_html}</ul>
	<p><b>Validation plan:</b> {html.escape(str(proposal.get('validation', '—')))}</p>
<p><b>Rollback / safety:</b> {html.escape(str(proposal.get('rollback', '—')))}</p>
</section></div>
		<section class="card" style="margin-top:16px"><h2>Evidence package</h2><p class="muted">The complete machine-readable evidence remains saved in the attempt directory.</p><details><summary>Show evidence JSON</summary><pre>{_safe_json(evidence)}</pre></details>
        <form class="action-card" method="post" action="{html.escape(url)}"><div style="padding:18px"><h2>Make your decision</h2><p class="decision-note">Approve only if the proposed corrections address the diagnosed issues. For Stage 2, choose replacements from the current-attempt candidate table; the server rejects invented, stale, duplicate, or unchanged mappings. For Stage 4, decide separately for every AI action: approve it, reject it, or provide a human alternative. Only approved actions are executed. Only a failed Stage 1–4 recovery stage will be rerun, then the pipeline continues forward using fresh evidence. Stage 5 is validation-only and does not open HITL recovery.</p>{mapping_table_html}{stage4_action_cards_html}<h3>Decision rationale <span class="muted" style="font-weight:400;text-transform:none;letter-spacing:0">(optional)</span></h3><textarea name="rationale" placeholder="Explain why you approve the stage repair or stop/escalate."></textarea>
				<div class="actions">{retry_button_html}<button class="stop" name="action" value="stop">Stop / escalate</button></div></div></form></section>
		{mapping_script}
		</main></body></html>"""


def _decision_recorded_page(label: str) -> str:
    safe_label = html.escape(label)
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Decision recorded</title>
<style>body{{margin:0;background:#eef3f7;color:#182432;font:16px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif;display:grid;place-items:center;min-height:100vh}}.modal{{width:min(520px,calc(100% - 36px));padding:30px;border-radius:18px;background:#fff;box-shadow:0 18px 60px rgba(10,28,45,.22);text-align:center;border-top:6px solid #176b3a}}h1{{margin:0 0 10px;color:#176b3a;font-size:24px}}p{{margin:10px 0;color:#536575}}strong{{color:#182432}}#countdown{{font-size:30px;font-weight:900;color:#102b46}}.hint{{font-size:13px}}</style></head><body><main class="modal" role="status" aria-live="polite"><h1>Decision recorded</h1><p><strong>{safe_label}</strong></p><p>This review page will close automatically in</p><div id="countdown">10</div><p class="hint">If your browser blocks automatic closing, you may close this tab manually.</p></main><script>
let remaining = 10;
const counter = document.getElementById('countdown');
const timer = setInterval(() => {{ remaining -= 1; counter.textContent = remaining; if (remaining <= 0) {{ clearInterval(timer); window.open('', '_self'); window.close(); setTimeout(() => {{ document.body.innerHTML = '<main class="modal"><h1>Review complete</h1><p>You may close this tab.</p></main>'; }}, 500); }} }}, 1000);
</script></body></html>"""


def review(evidence: dict[str, Any]) -> dict[str, Any]:
    """Open a local review page and block until a human records a decision."""
    decisions: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=1)

    class Handler(BaseHTTPRequestHandler):
        def _send(self, body: str, status: int = 200) -> None:
            payload = body.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self) -> None:  # noqa: N802
            if self.path.split("?", 1)[0] != "/":
                self._send("<h1>Not found</h1>", 404)
                return
            self._send(_page(evidence, f"http://{self.server.server_address[0]}:{self.server.server_address[1]}/"))

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            fields = parse_qs(self.rfile.read(length).decode("utf-8"))
            action = fields.get("action", [""])[0]
            proposal = evidence.get("ai_proposal", {})
            review_url = f"http://{self.server.server_address[0]}:{self.server.server_address[1]}/"
            if action not in {"retry", "stop"}:
                self._send(_page(evidence, review_url, ui_error="Invalid decision. Choose Retry or Stop / escalate."), 400)
                return
            selected_mapping_repairs: list[dict[str, Any]] = []
            selected_stage4_repairs: list[dict[str, Any]] = []
            stage4_action_decisions: list[dict[str, Any]] = []
            if action == "retry" and proposal.get("failed_stage") == "stage2":
                selected_mapping_repairs, selection_errors = _selected_stage2_repairs(evidence, fields)
                if selection_errors:
                    message = "\n".join(selection_errors)
                    target = next((row["source_field"] for row in _stage2_candidate_rows(evidence) if row["source_field"] in message), None)
                    self._send(_page(evidence, review_url, ui_error=f"Stage 2 selection rejected:\n{message}", ui_error_target=target), 400)
                    return
            if proposal.get("failed_stage") == "stage4":
                selected_stage4_repairs, stage4_action_decisions, selection_errors = _stage4_action_decisions(
                    evidence, fields, require_executable=action == "retry"
                )
                if selection_errors:
                    message = "\n".join(selection_errors)
                    self._send(_page(evidence, review_url, ui_error=f"Stage 4 decisions rejected:\n{message}"), 400)
                    return
            mapping_decisions = (
                _stage2_mapping_decision_records(evidence, fields, selected_mapping_repairs, action)
                if proposal.get("failed_stage") == "stage2" else []
            )
            if action == "retry" and not (
                proposal.get("failed_stage") != "stage5"
                and
                proposal.get("action") == "apply_evidence_based_corrections_and_retry"
                and isinstance(proposal.get("repair_actions"), list)
                and proposal.get("repair_actions")
            ):
                self._send(_page(evidence, review_url, ui_error="Retry unavailable. No executable repair for the failed stage was proposed."), 400)
                return
            decision = {
                "decision_id": str(uuid.uuid4()),
                "action": action,
                "rationale": fields.get("rationale", [""])[0].strip(),
                "source": "local_hitl_ui",
                "evidence_pack": evidence.get("evidence_path"),
                "selected_mapping_repairs": selected_mapping_repairs,
                "selected_stage4_repairs": selected_stage4_repairs,
                "stage4_action_decisions": stage4_action_decisions,
                "approved_source_target_matches": [
                    item for item in mapping_decisions
                    if item.get("decision") == "approve_replacement_source_target_match"
                ],
                "approved_current_source_target_matches": [
                    item for item in mapping_decisions
                    if item.get("decision") == "approve_current_source_target_match"
                ],
                "mapping_decisions": mapping_decisions,
            }
            try:
                decisions.put_nowait(decision)
            except queue.Full:
                pass
            label = "retry approved" if action == "retry" else "stop/escalate recorded"
            self._send(_decision_recorded_page(label))

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()
    host, port = server.server_address
    url = f"http://{host}:{port}/"
    print("\n  Local HITL review UI opened:", url, flush=True)
    try:
        webbrowser.open(url, new=2)
    except Exception as exc:
        print(f"  Could not open the browser automatically: {exc}", flush=True)
    try:
        decision = decisions.get()
    finally:
        server.shutdown()
        server.server_close()
        server_thread.join(timeout=2)
    return decision


if __name__ == "__main__":
    raise SystemExit("Import review() from run_experiment.py; this module is not a standalone evidence runner.")
