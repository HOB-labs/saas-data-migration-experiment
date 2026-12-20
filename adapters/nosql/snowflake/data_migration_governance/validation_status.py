"""Versioned, centralized validation-status aggregation.

Only ``calculate_validation_status`` may determine an evaluated run's overall
validation outcome. Check producers provide evidence; this module derives the
outcome and normalized check ledger persisted with the run.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

VALIDATION_STATUS_RULE = "v2.0"
PASSED = "PASSED"
WARNING = "WARNING"
FAILED = "FAILED"
ERROR = "ERROR"
VALIDATION_STATUSES = frozenset({PASSED, WARNING, FAILED, ERROR})


def _value(value: Any, *names: str) -> Any:
    if not isinstance(value, Mapping):
        return None
    for name in names:
        if name in value:
            return value[name]
    return None


def _as_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        normalized = value.strip().upper()
        if normalized in {"PASS", "PASSED", "SUCCESS", "OK", "TRUE"}:
            return True
        if normalized in {"FAIL", "FAILED", "ERROR", "FALSE"}:
            return False
    return None


def _check(
    check_id: str,
    passed: Any,
    *,
    mandatory: bool,
    effect: str,
    detail: str = "",
    applicable: bool = True,
) -> dict[str, Any]:
    return {
        "id": check_id,
        "passed": _as_bool(passed),
        "mandatory": bool(mandatory),
        "effect": effect.upper(),
        "applicable": bool(applicable),
        "detail": detail,
    }


def validation_checks_from_payload(payload: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    """Normalize the validation checks already produced by a runner.

    Explicit ``checks`` take precedence. Legacy payloads are adapted by their
    existing fields so older runners receive the same v2.0 aggregation rule.
    """
    payload = payload if isinstance(payload, Mapping) else {}
    explicit = payload.get("checks")
    if isinstance(explicit, list):
        checks: list[dict[str, Any]] = []
        for index, raw in enumerate(explicit):
            raw = raw if isinstance(raw, Mapping) else {}
            checks.append(_check(
                str(raw.get("id") or raw.get("check") or raw.get("name") or f"check_{index + 1}"),
                _value(raw, "passed", "pass"),
                mandatory=bool(raw.get("mandatory", True)),
                effect=str(raw.get("effect", FAILED)),
                detail=str(raw.get("detail", raw.get("description", ""))),
                applicable=bool(raw.get("applicable", True)),
            ))
        return checks

    checks = []
    check_specs = (
        ("target_exists", ("target_data_availability",), "available", True, FAILED),
        ("row_preservation", ("row_count",), "pass", True, FAILED),
        ("schema_completeness", ("schema_completeness", "target_schema_completeness"), "pass", True, FAILED),
        ("type_compatibility", ("target_type_compatibility", "type_compatibility"), "pass", True, FAILED),
        ("source_name_leakage", ("mapping_transformation_consistency",), "pass", True, FAILED),
        ("null_validation", ("null_checks",), "pass", False, WARNING),
    )
    for check_id, keys, pass_key, mandatory, effect in check_specs:
        record = next((payload[key] for key in keys if isinstance(payload.get(key), Mapping)), None)
        if record is None:
            continue
        checks.append(_check(
            check_id,
            _value(record, pass_key, "passed", "pass"),
            mandatory=bool(record.get("mandatory", mandatory)),
            effect=str(record.get("effect", effect)),
            detail=str(record.get("detail", "")),
        ))

    smoke_records = payload.get("smoke_tests")
    if isinstance(smoke_records, list):
        smoke_outcomes = [_as_bool(_value(record, "passed", "pass")) for record in smoke_records if isinstance(record, Mapping)]
        if smoke_outcomes:
            checks.append(_check(
                "smoke_tests",
                all(outcome is True for outcome in smoke_outcomes),
                mandatory=True,
                effect=FAILED,
                detail="All configured smoke tests must pass.",
            ))
    elif "smoke_pass_rate" in payload:
        try:
            smoke_passed = float(payload["smoke_pass_rate"]) >= 0.75
        except (TypeError, ValueError):
            smoke_passed = False
        checks.append(_check("smoke_tests", smoke_passed, mandatory=True, effect=FAILED))

    return checks


def calculate_validation_status(
    checks: Iterable[Mapping[str, Any]] | Mapping[str, Any] | None,
    *,
    execution_succeeded: bool,
) -> dict[str, Any]:
    """Calculate the only allowed evaluated-run validation status.

    A failed or unavailable execution is an ``ERROR``. A failed mandatory check
    is ``FAILED``. A failed non-mandatory warning check is ``WARNING``. A fully
    successful applicable check set is ``PASSED``.
    """
    if isinstance(checks, Mapping):
        normalized = validation_checks_from_payload(checks)
    else:
        normalized = []
        for index, raw in enumerate(checks or []):
            raw = raw if isinstance(raw, Mapping) else {}
            normalized.append(_check(
                str(raw.get("id") or raw.get("check") or raw.get("name") or f"check_{index + 1}"),
                _value(raw, "passed", "pass"),
                mandatory=bool(raw.get("mandatory", True)),
                effect=str(raw.get("effect", FAILED)),
                detail=str(raw.get("detail", raw.get("description", ""))),
                applicable=bool(raw.get("applicable", True)),
            ))

    if not execution_succeeded:
        normalized.insert(0, _check(
            "execution_completed",
            False,
            mandatory=True,
            effect=ERROR,
            detail="Execution did not complete successfully; validation cannot pass.",
        ))

    if execution_succeeded and not any(check["applicable"] for check in normalized):
        normalized.append(_check(
            "validation_evidence_present",
            False,
            mandatory=True,
            effect=ERROR,
            detail="No applicable validation checks were supplied for an executed run.",
        ))

    status = PASSED
    for check in normalized:
        if not check["applicable"]:
            continue
        if check["passed"] is None or check["effect"] == ERROR and check["passed"] is False:
            status = ERROR
            break
        if check["passed"] is False:
            if check["mandatory"] or check["effect"] == FAILED:
                status = FAILED
                break
            if check["effect"] == WARNING:
                status = WARNING

    return {
        "status": status,
        "validation_status": status,
        "validation_status_rule": VALIDATION_STATUS_RULE,
        "checks": normalized,
    }


def assert_validation_status_consistency(document: Mapping[str, Any]) -> None:
    """Assert that a persisted validation document was derived from its checks."""
    if not isinstance(document, Mapping):
        raise AssertionError("Validation document must be a mapping.")
    stored = document.get("validation_status", document.get("status"))
    checks = document.get("checks")
    execution_succeeded = bool(document.get("execution_succeeded"))
    calculated = calculate_validation_status(checks, execution_succeeded=execution_succeeded)["status"]
    if stored != calculated:
        raise AssertionError(
            "Stored validation status {!r} does not match calculated status {!r}.".format(stored, calculated)
        )
