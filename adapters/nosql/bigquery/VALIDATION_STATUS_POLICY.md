# Validation Status Policy

**Rule version:** `v2.0`

The validation outcome is determined exclusively by `calculate_validation_status()`. Individual checks report evidence only; they do not assign the run-level validation status.

| Check | Mandatory? | Applicability | Failure effect |
|---|---|---|---|
| Execution completed | Yes | Every attempted execution | `ERROR` |
| Target exists / target data is available | Yes | Every executed migration | `FAILED` |
| Row preservation | Yes | When the runner produces a row-count check | `FAILED` |
| Schema completeness | Yes | When the runner produces a schema-completeness check | `FAILED` |
| Type compatibility | Yes | When the runner produces observed target-type checks | `FAILED` |
| Null validation | Configuration-dependent | When null checks are configured or produced | `WARNING` by default; `FAILED` when declared mandatory in the payload |
| Source-name leakage / mapping transformation consistency | Yes | When the runner produces mapping-transformation evidence | `FAILED` |
| Primary-key uniqueness | Yes | When primary-key validation is configured | `FAILED` |
| Business-rule validation | Yes | When business rules are configured | `FAILED` |
| Smoke tests | Yes | When smoke tests are configured or produced | `FAILED` |

The rule returns only `PASSED`, `WARNING`, `FAILED`, or `ERROR` for an evaluated validation run. A pre-execution lifecycle state may remain `NOT_VALIDATED`, but it is not an overall validation outcome and must not be used once `record_execution()` is called.

> A status of `PASSED` requires a successful execution and no failed mandatory applicable checks. A failed execution always produces `ERROR`, even if a supplied validation payload contains passing values. The root research measurement applies an additional schema-matching-quality gate from `experiment_policy.json`; an adapter `WARNING` or a quality-gate failure is not a research pass.

Every persisted validation document stores `validation_status`, `validation_status_rule`, and a normalized `checks` list. The consistency invariant is:

```python
assert stored_validation_status == calculate_validation_status(checks)["status"]
```
