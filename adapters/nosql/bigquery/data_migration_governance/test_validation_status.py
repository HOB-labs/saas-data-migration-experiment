"""Regression tests for the versioned centralized validation-status rule."""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from data_migration_governance.service import GovernanceRun
from data_migration_governance.validation_status import (
    ERROR,
    FAILED,
    PASSED,
    VALIDATION_STATUS_RULE,
    WARNING,
    assert_validation_status_consistency,
    calculate_validation_status,
)


MAPPING = {
    "customer_name": {"target_col": "CUSTOMER_NAME", "confidence": 0.91, "sql_type": "STRING"},
    "amount": {"target_col": "AMOUNT", "confidence": 0.88, "sql_type": "FLOAT"},
}


class ValidationStatusRuleTests(unittest.TestCase):
    def test_aggregation_returns_all_supported_statuses(self) -> None:
        passed = calculate_validation_status(
            [{"id": "target_exists", "passed": True, "mandatory": True, "effect": "FAILED"}],
            execution_succeeded=True,
        )
        warning = calculate_validation_status(
            [{"id": "null_validation", "passed": False, "mandatory": False, "effect": "WARNING"}],
            execution_succeeded=True,
        )
        failed = calculate_validation_status(
            [{"id": "row_preservation", "passed": False, "mandatory": True, "effect": "FAILED"}],
            execution_succeeded=True,
        )
        error = calculate_validation_status([], execution_succeeded=False)

        self.assertEqual(passed["status"], PASSED)
        self.assertEqual(warning["status"], WARNING)
        self.assertEqual(failed["status"], FAILED)
        self.assertEqual(error["status"], ERROR)
        for result in (passed, warning, failed, error):
            self.assertEqual(result["validation_status_rule"], VALIDATION_STATUS_RULE)

    def test_failed_execution_cannot_persist_validation_passed(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            run_directory = Path(temp_dir) / "results" / "validation-rule-test"
            run = GovernanceRun.create(
                run_directory=run_directory,
                run_id="VALIDATION-RULE-TEST",
                source_system="PostgreSQL",
                target_platform="Snowflake",
                dataset="sales",
                analytical_configuration={"name": "TF-IDF", "id": "tfidf"},
                source_profile={"sample_rows": [{"customer_name": "Ada", "amount": 10.5}]},
                analysis_results={"Accuracy": 0.9},
                mapping=MAPPING,
            )
            run.record_execution(
                transformation={"target_sample": []},
                execution={"success": False, "error": "simulated target-load failure"},
                validation={
                    "row_count": {"pass": True},
                    "smoke_tests": [{"desc": "target sample responds", "pass": True}],
                },
            )
            document = json.loads((run_directory / "validation_results.json").read_text(encoding="utf-8"))

        self.assertEqual(document["validation_status"], ERROR)
        self.assertEqual(document["status"], ERROR)
        self.assertEqual(document["validation_status_rule"], VALIDATION_STATUS_RULE)
        self.assertFalse(document["execution_succeeded"])
        self.assertIn("checks", document)

        stored_validation_status = document["validation_status"]
        calculated_validation_status = calculate_validation_status(
            document["checks"], execution_succeeded=document["execution_succeeded"]
        )["status"]
        self.assertEqual(stored_validation_status, calculated_validation_status)
        assert_validation_status_consistency(document)


if __name__ == "__main__":
    unittest.main(verbosity=2)
