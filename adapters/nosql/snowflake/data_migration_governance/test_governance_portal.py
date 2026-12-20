from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from data_migration_governance.portal import create_app
from data_migration_governance.service import AUTOMATED, EXECUTED, GovernanceRun


MAPPING = {
    "customer_name": {"target_col": "CUSTOMER_NAME", "confidence": 0.91, "sql_type": "STRING"},
    "amount": {"target_col": "AMOUNT", "confidence": 0.88, "sql_type": "FLOAT"},
}


def build_run(directory: Path) -> GovernanceRun:
    return GovernanceRun.create(
        run_directory=directory,
        run_id="RUN-AUTOMATED-TEST",
        source_system="MongoDB",
        target_platform="BigQuery",
        dataset="sales",
        analytical_configuration={"name": "TF-IDF", "id": "tfidf"},
        source_profile={
            "dataset_version": "test-v1",
            "source_revision": "test-source",
            "sample_documents": [{"customer_name": "Ada", "amount": 10.5}],
        },
        analysis_results={"Accuracy": 0.9, "Precision": 0.88, "Recall": 0.87, "F1-score": 0.89},
        mapping=MAPPING,
    )


class AutomatedInspectionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.run = build_run(self.root / "results" / "NoSQL" / "sales" / "RUN-AUTOMATED-TEST")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_automated_run_is_executable_without_human_review(self) -> None:
        self.assertEqual(self.run.governance_status, AUTOMATED)
        self.run.assert_execution_allowed()
        self.assertEqual(self.run.approved_mapping(), MAPPING)
        plan = self.run.execution_plan()
        self.assertTrue(plan["records"])
        self.assertTrue(all(row["approval_status"] == AUTOMATED for row in plan["records"]))
        decisions = json.loads((self.run.run_directory / "decision_records.json").read_text())["records"]
        self.assertEqual(decisions, [])

    def test_level1_evidence_and_traceability_exist_before_execution(self) -> None:
        level1 = json.loads((self.run.run_directory / "level1_metrics.json").read_text())
        self.assertEqual(level1["execution_mode"], AUTOMATED)
        self.assertEqual(level1["execution_status"], "NOT_EXECUTED")
        self.assertTrue(level1["c1_workflow_executability"])
        for criterion in ("c2_artefact_generation", "c3_evidence_persistence", "c4_traceability_persistence", "c5_multi_configuration_support", "c6_cross_platform_operational_consistency"):
            self.assertTrue(level1[criterion])
        links = json.loads((self.run.run_directory / "traceability_links.json").read_text())["records"]
        types = {row["link_type"] for row in links}
        self.assertIn("source_to_profile", types)
        self.assertIn("profile_to_analysis", types)
        self.assertIn("analysis_to_recommendation", types)
        self.assertIn("recommendation_to_plan", types)
        self.assertNotIn("recommendation_to_review", types)
        self.assertNotIn("review_to_decision", types)

    def test_execution_records_real_level2_results_only_after_execution(self) -> None:
        before = json.loads((self.run.run_directory / "level2_metrics.json").read_text())
        self.assertEqual(before["measurement_status"], "PRE_EXECUTION_ANALYTICAL_MEASUREMENT_ONLY")
        self.run.record_execution(
            transformation={"target_sample": [{"CUSTOMER_NAME": "Ada", "AMOUNT": 10.5}]},
            execution={"success": True, "rows_loaded": 1},
            validation={"row_count": {"pass": True}, "smoke_pass_rate": 1.0, "validation_pass_rate": 1.0},
        )
        detail = GovernanceRun.load(self.run.run_directory).detail()
        self.assertEqual(detail["context"]["execution_status"], EXECUTED)
        self.assertEqual(detail["context"]["validation_status"], "PASSED")
        self.assertEqual(detail["artifacts"]["target_sample"][0]["CUSTOMER_NAME"], "Ada")
        after = json.loads((self.run.run_directory / "level2_metrics.json").read_text())
        self.assertEqual(after["measurement_status"], "FULL_EXECUTION_AND_VALIDATION")
        self.assertEqual(after["validation_pass_rate"], 1.0)
        self.assertEqual(after["smoke_test_pass_rate"], 1.0)

    def test_dashboard_is_read_only_and_exposes_actual_evidence(self) -> None:
        client = create_app(self.root).test_client()
        page = client.get("/runs/RUN-AUTOMATED-TEST")
        self.assertEqual(page.status_code, 200)
        text = page.get_data(as_text=True)
        for phrase in ("Data Migration Evidence & Validation Dashboard", "Read-only inspection portal", "Mapping & Confidence", "Results & Validation", "Evidence & Traceability"):
            self.assertIn(phrase, text)
        detail = client.get("/api/runs/RUN-AUTOMATED-TEST").get_json()
        self.assertEqual(detail["context"]["governance_status"], AUTOMATED)
        self.assertEqual(detail["artifacts"]["source_sample"][0]["customer_name"], "Ada")
        self.assertEqual(client.get("/api/health").get_json()["mode"], "automated_inspection")
        self.assertEqual(client.post("/api/runs/RUN-AUTOMATED-TEST/recommendations/x/review", json={}).status_code, 404)


if __name__ == "__main__":
    unittest.main(verbosity=2)
