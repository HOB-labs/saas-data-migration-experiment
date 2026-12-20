from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from data_migration_governance.service import GovernanceRun
from nosql_to_snowflake_semantic import normalise_dataframe_for_snowflake, stage5_validate
from semantic_schema import (
    SemanticSchemaError,
    assert_independent_candidate_pool,
    coerce_to_target_type,
    load_semantic_ground_truth,
    load_target_schema,
    run_independent_semantic_matching,
    semantic_input_references,
    transform_flattened_documents,
    validate_target_schema_output,
)

ROOT = Path(__file__).resolve().parent
PLATFORM = "Snowflake"
DATASETS = ("sales", "movies", "uk_fsa_food_hygiene", "uk_land_registry")


class IndependentSemanticSchemaTests(unittest.TestCase):
    def test_independent_target_schemas_load_for_every_dataset(self) -> None:
        for dataset in DATASETS:
            schema = load_target_schema(ROOT, dataset, PLATFORM)
            self.assertEqual(schema["schema_source"], "independent")
            self.assertTrue(schema["field_names"])
            self.assertTrue(schema["schema_version"])
            self.assertNotIn("mappings", schema)

    def test_semantic_ground_truth_matches_each_independent_schema_without_becoming_a_candidate_source(self) -> None:
        for dataset in DATASETS:
            schema = load_target_schema(ROOT, dataset, PLATFORM)
            truth = load_semantic_ground_truth(ROOT, dataset, PLATFORM)
            structural_labels = json.loads((ROOT / "ground_truth" / f"{dataset}.json").read_text(encoding="utf-8"))["mappings"]
            self.assertEqual(truth["target_schema_version"], schema["schema_version"])
            self.assertEqual(set(truth["mappings"]), set(structural_labels))
            self.assertTrue(set(truth["mappings"].values()).issubset(set(schema["field_names"])))
            self.assertEqual(truth["matcher_visibility"], "evaluation_only")

    def test_candidate_fields_come_from_target_schema_and_not_source_names(self) -> None:
        schema = load_target_schema(ROOT, "sales", PLATFORM)
        candidates = assert_independent_candidate_pool(
            ["PURCHASE_METHOD", "CUSTOMER_EMAIL", "CUSTOMER_AGE_NUMBER_INT"], schema
        )
        self.assertIn("ORDER_CHANNEL", candidates)
        self.assertIn("EMAIL_ADDRESS", candidates)
        self.assertNotIn("PURCHASE_METHOD", candidates)
        self.assertNotIn("CUSTOMER_EMAIL", candidates)

    def test_old_source_derived_candidate_generation_fails_closed(self) -> None:
        source_fields = ["PURCHASE_METHOD", "CUSTOMER_EMAIL"]
        source_derived_schema = {
            "schema_source": "independent",
            "field_names": list(source_fields),
            "fields": [{"name": field, "type": "STRING"} for field in source_fields],
        }
        with self.assertRaises(SemanticSchemaError):
            assert_independent_candidate_pool(source_fields, source_derived_schema)

    def test_ground_truth_is_not_passed_to_matcher_and_evaluation_follows_prediction(self) -> None:
        schema = load_target_schema(ROOT, "sales", PLATFORM)
        profile = {
            "fields": [
                "COUPON_USED", "CUSTOMER_AGE_NUMBER_INT", "CUSTOMER_EMAIL", "CUSTOMER_GENDER",
                "CUSTOMER_SATISFACTION_NUMBER_INT", "ITEMS", "MONGO_ID", "PURCHASE_METHOD",
                "SALE_DATE_DATE_NUMBER_LONG", "STORE_LOCATION",
            ],
            "field_samples": {"PURCHASE_METHOD": ["Online"], "CUSTOMER_EMAIL": ["ada@example.test"]},
        }
        events: list[str] = []
        captured: dict = {}

        def matcher(*args):
            self.assertEqual(len(args), 8, "matcher input contract must not include ground truth")
            source_fields, candidates = args[0], args[1]
            captured["candidates"] = candidates
            events.append("prediction")
            return {
                "COUPON_USED": {"target_col": "PROMOTIONAL_DISCOUNT_APPLIED", "confidence": 0.8, "pii": False},
                "CUSTOMER_AGE_NUMBER_INT": {"target_col": "CUSTOMER_AGE_YEARS", "confidence": 0.8, "pii": False},
                "CUSTOMER_EMAIL": {"target_col": "EMAIL_ADDRESS", "confidence": 0.7, "pii": True},
                "CUSTOMER_GENDER": {"target_col": "CUSTOMER_SEX", "confidence": 0.8, "pii": True},
                "CUSTOMER_SATISFACTION_NUMBER_INT": {"target_col": "SERVICE_SATISFACTION_SCORE", "confidence": 0.8, "pii": False},
                "ITEMS": {"target_col": "PURCHASED_ITEMS", "confidence": 0.8, "pii": False},
                "MONGO_ID": {"target_col": "SOURCE_DOCUMENT_ID", "confidence": 0.8, "pii": False},
                "PURCHASE_METHOD": {"target_col": "ORDER_CHANNEL", "confidence": 0.8, "pii": False},
                "SALE_DATE_DATE_NUMBER_LONG": {"target_col": "TRANSACTION_TIMESTAMP", "confidence": 0.8, "pii": False},
                "STORE_LOCATION": {"target_col": "RETAIL_LOCATION", "confidence": 0.8, "pii": False},
            }, 0.01, 1.0

        def evaluator(y_true, y_pred):
            self.assertEqual(events, ["prediction"], "evaluation must happen after matcher prediction")
            events.append("evaluation")
            return {"Accuracy": float(y_true == y_pred), "Precision": 1.0, "Recall": 1.0, "F1-score": 1.0}

        result, target_schema, truth = run_independent_semantic_matching(
            repository_root=ROOT,
            dataset="sales",
            target_platform=PLATFORM,
            profile=profile,
            model_info={"name": "fixture", "id": "fixture", "type": "fixture"},
            matcher=matcher,
            normalize_fn=lambda value: value.casefold(),
            detect_pii_fn=lambda value: "EMAIL" in value,
            infer_sql_type_fn=lambda values: "STRING",
            evaluate_fn=evaluator,
        )
        self.assertEqual(events, ["prediction", "evaluation"])
        self.assertEqual(captured["candidates"], target_schema["field_names"])
        self.assertEqual(result["candidate_schema_source"], "independent")
        self.assertEqual(truth["matcher_visibility"], "evaluation_only")

    def test_stage3_outputs_independent_target_columns(self) -> None:
        schema = load_target_schema(ROOT, "sales", PLATFORM)
        mapping = {
            "mapping": {
                "PURCHASE_METHOD": {"target_col": "ORDER_CHANNEL"},
                "CUSTOMER_EMAIL": {"target_col": "EMAIL_ADDRESS"},
            }
        }
        dataframe, metadata = transform_flattened_documents(
            [{"PURCHASE_METHOD": "Online", "CUSTOMER_EMAIL": "ada@example.test"}], mapping, schema
        )
        self.assertIn("ORDER_CHANNEL", dataframe.columns)
        self.assertIn("EMAIL_ADDRESS", dataframe.columns)
        self.assertNotIn("PURCHASE_METHOD", dataframe.columns)
        self.assertNotIn("CUSTOMER_EMAIL", dataframe.columns)
        self.assertEqual(dataframe.loc[0, "ORDER_CHANNEL"], "Online")
        self.assertIn("ORDER_CHANNEL", metadata["mapped_target_fields"])

    def test_epoch_millisecond_timestamp_is_coerced_to_utc_timestamp(self) -> None:
        converted = coerce_to_target_type("1408343149739", "TIMESTAMP")
        self.assertEqual(int(converted.timestamp()), 1408343149)
        self.assertIsNotNone(converted.tzinfo)

    def test_target_schema_validation_uses_target_fields_and_types(self) -> None:
        schema = load_target_schema(ROOT, "sales", PLATFORM)
        mapping = {"mapping": {"PURCHASE_METHOD": {"target_col": "ORDER_CHANNEL"}}}
        dataframe, _ = transform_flattened_documents([{"PURCHASE_METHOD": "Store"}], mapping, schema)
        observed_types = {field["name"]: field["type"] for field in schema["fields"]}
        validation = validate_target_schema_output(dataframe, mapping, schema, observed_types)
        self.assertEqual(validation["missing_target_fields"], [])
        self.assertEqual(validation["unexpected_source_field_names"], [])
        self.assertEqual(validation["invalid_mapping_targets"], [])
        self.assertTrue(validation["target_types_compatible"])

    def test_snowflake_timestamp_payload_is_timezone_naive_before_loading(self) -> None:
        schema = load_target_schema(ROOT, "sales", PLATFORM)
        dataframe, _ = transform_flattened_documents(
            [{"SALE_DATE_DATE_NUMBER_LONG": "2015-03-23T21:06:49.506Z"}],
            {"mapping": {"SALE_DATE_DATE_NUMBER_LONG": {"target_col": "TRANSACTION_TIMESTAMP"}}},
            schema,
        )
        prepared = normalise_dataframe_for_snowflake(dataframe, schema)
        value = prepared.loc[0, "TRANSACTION_TIMESTAMP"]
        self.assertEqual(str(prepared["TRANSACTION_TIMESTAMP"].dtype), "datetime64[ns]")
        self.assertIsNone(value.tzinfo)

    def test_failed_target_execution_marks_smoke_tests_not_executed(self) -> None:
        schema = load_target_schema(ROOT, "sales", PLATFORM)
        mapping = {"mapping": {"PURCHASE_METHOD": {"target_col": "ORDER_CHANNEL"}}}
        dataframe, _ = transform_flattened_documents([{"PURCHASE_METHOD": "Store"}], mapping, schema)
        validation = stage5_validate(
            dataframe,
            {"success": False, "rows_loaded": 0, "error": "fixture target failure", "observed_target_types": {}},
            mapping, schema, 1, "sales",
        )
        self.assertEqual(validation["smoke_test_status"], "NOT_EXECUTED")
        self.assertIsNone(validation["smoke_pass_rate"])
        self.assertTrue(all(not item["pass"] for item in validation["smoke_tests"]))
        self.assertTrue(all(item["pass"] for item in validation["transformation_smoke_observations"]))

    def test_stage5_records_actual_target_column_count_without_name_error(self) -> None:
        schema = load_target_schema(ROOT, "sales", PLATFORM)
        mapping = {"mapping": {"PURCHASE_METHOD": {"target_col": "ORDER_CHANNEL"}}}
        dataframe, _ = transform_flattened_documents([{"PURCHASE_METHOD": "Store"}], mapping, schema)
        observed_types = {field["name"]: field["type"] for field in schema["fields"]}
        validation = stage5_validate(
            dataframe,
            {"success": True, "rows_loaded": 1, "table_id": "fixture", "observed_target_types": observed_types},
            mapping, schema, 1, "sales",
        )
        self.assertEqual(validation["target_schema_completeness"]["actual"], len(dataframe.columns))
        self.assertEqual(validation["target_schema_completeness"]["missing"], [])

    def test_semantic_evidence_persists_target_schema_and_ground_truth_reference(self) -> None:
        schema = load_target_schema(ROOT, "sales", PLATFORM)
        truth = load_semantic_ground_truth(ROOT, "sales", PLATFORM)
        context = semantic_input_references(schema, truth)
        with tempfile.TemporaryDirectory() as directory:
            run = GovernanceRun.create(
                run_directory=directory,
                run_id="SEMANTIC-TEST",
                source_system="MongoDB",
                target_platform=PLATFORM,
                dataset="sales",
                analytical_configuration={"name": "TF-IDF", "id": "fixture"},
                source_profile={"dataset_version": "fixture"},
                analysis_results={"Accuracy": 0.0, "ground_truth_interpretation": "evaluation after prediction"},
                mapping={"PURCHASE_METHOD": {"target_col": "ORDER_CHANNEL", "confidence": 0.2}},
                experiment_context=context,
            )
            target_document = json.loads((Path(directory) / "target_schema.json").read_text(encoding="utf-8"))
            truth_document = json.loads((Path(directory) / "semantic_ground_truth_reference.json").read_text(encoding="utf-8"))
            self.assertEqual(target_document["payload"]["schema_version"], "sales-snowflake-v1")
            self.assertEqual(truth_document["payload"]["ground_truth_id"], "SALES-SNOWFLAKE-SEMANTIC-v1")
            self.assertNotIn("mappings", truth_document["payload"], "ground truth mappings must not be persisted as matcher inputs")
            traces = json.loads((Path(directory) / "traceability_links.json").read_text(encoding="utf-8"))["records"]
            self.assertTrue(any(item["link_type"] == "target_schema_to_matching" for item in traces))
            self.assertTrue(any(item["link_type"] == "prediction_to_evaluation_ground_truth" for item in traces))
            self.assertEqual(run.context()["experiment_variant"], "independent_semantic")


if __name__ == "__main__":
    unittest.main(verbosity=2)
