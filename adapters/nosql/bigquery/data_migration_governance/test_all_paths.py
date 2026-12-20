from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from data_migration_governance.portal import create_app
from data_migration_governance.service import AUTOMATED, GovernanceRun


PATHS = (
    ("SQL-to-BigQuery", "MySQL", "BigQuery"),
    ("SQL-to-Snowflake", "MySQL", "Snowflake"),
    ("NoSQL-to-BigQuery", "MongoDB", "BigQuery"),
    ("NoSQL-to-Snowflake", "MongoDB", "Snowflake"),
)


def sample_mapping() -> dict:
    return {
        "customer_name": {"target_col": "CUSTOMER_NAME", "confidence": 0.91, "sql_type": "STRING"},
        "amount": {"target_col": "AMOUNT", "confidence": 0.88, "sql_type": "FLOAT"},
    }


class AllMigrationPathAutomatedEvidenceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.runs: dict[str, GovernanceRun] = {}
        for package, source, target in PATHS:
            run_id = f"RUN-{package.upper()}"
            directory = self.root / package / "results" / "automated-smoke" / run_id
            self.runs[package] = GovernanceRun.create(
                run_directory=directory,
                run_id=run_id,
                source_system=source,
                target_platform=target,
                dataset="automated_test_fixture",
                analytical_configuration={"name": "TF-IDF", "id": "tfidf"},
                source_profile={"dataset_version": "test-fixture-v1", "source_revision": "fixture"},
                analysis_results={"Accuracy": 1.0, "Precision": 1.0, "Recall": 1.0, "F1-score": 1.0},
                mapping=sample_mapping(),
            )

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_all_paths_share_automated_plan_and_level1_evidence(self) -> None:
        for package, source, target in PATHS:
            run = self.runs[package]
            self.assertEqual(run.context()["source_system"], source)
            self.assertEqual(run.context()["target_platform"], target)
            self.assertEqual(run.governance_status, AUTOMATED)
            self.assertEqual(len(run.recommendations), 2)
            run.assert_execution_allowed()
            self.assertEqual(run.approved_mapping(), sample_mapping())
            plan = run.execution_plan()
            self.assertTrue(all(row["approval_status"] == AUTOMATED for row in plan["records"]))
            level1 = json.loads((run.run_directory / "level1_metrics.json").read_text())
            self.assertTrue(level1["c2_artefact_generation"])
            self.assertTrue(level1["c3_evidence_persistence"])
            self.assertTrue(level1["c4_traceability_persistence"])

    def test_dashboard_lists_all_four_paths_and_exposes_completed_evidence(self) -> None:
        client = create_app(self.root).test_client()
        listed = client.get("/api/runs")
        self.assertEqual(listed.status_code, 200)
        self.assertEqual(len(listed.get_json()), 4)
        run = self.runs["NoSQL-to-BigQuery"]
        run.record_execution(
            {"rows_transformed": 2, "target_sample": [{"CUSTOMER_NAME": "Ada", "AMOUNT": 10.5}]},
            {"success": True, "rows_loaded": 2},
            {"row_count": {"pass": True}, "smoke_pass_rate": 1.0, "validation_pass_rate": 1.0},
        )
        refreshed = GovernanceRun.load(run.run_directory)
        self.assertEqual(refreshed.context()["dataset_version"], "test-fixture-v1")
        traces = json.loads((run.run_directory / "traceability_links.json").read_text())["records"]
        self.assertTrue(any(item["link_type"] == "execution_to_validation" for item in traces))
        self.assertFalse(any("review" in item["link_type"] for item in traces))
        detail = client.get(f"/api/runs/{run.run_id}").get_json()
        self.assertEqual(detail["context"]["governance_status"], AUTOMATED)
        self.assertEqual(detail["context"]["execution_status"], "EXECUTED")
        self.assertEqual(detail["artifacts"]["target_sample"][0]["CUSTOMER_NAME"], "Ada")


if __name__ == "__main__":
    unittest.main(verbosity=2)
