import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "src" / "data_pipeline"))

from data_pipeline.dq.dq_config import (
    CLEANSING_SET_VERSION,
    RULE_SET_VERSION,
    load_cleansing_rules,
    load_technical_rules,
)
from data_pipeline.dq.spark_worker_functions import build_dq_worker_functions
from data_pipeline.dq.technical_rules import cleanse_text, select_rule_targets, technical_issues


class TechnicalDQRuleTests(unittest.TestCase):
    def test_only_successful_supported_inference_targets_are_selected(self):
        schema = [
            {"column_name": "amount"},
            {"column_name": "date_value"},
            {"column_name": "unknown_value"},
        ]
        inference = [
            {"column_name": "amount", "inference_status": "SUCCESS", "inferred_data_type": "DECIMAL"},
            {"column_name": "date_value", "inference_status": "ERROR", "inferred_data_type": "DATE"},
            {"column_name": "unknown_value", "inference_status": "SUCCESS", "inferred_data_type": "UNKNOWN"},
        ]
        self.assertEqual(select_rule_targets(schema, inference), {"amount": "DECIMAL"})

    def test_selector_honors_allowed_type_and_status_values(self):
        schema = [{"column_name": "amount"}, {"column_name": "date_value"}]
        inference = [
            {"column_name": "amount", "inference_status": "SUCCESS", "inferred_data_type": "DECIMAL"},
            {"column_name": "date_value", "inference_status": "SUCCESS", "inferred_data_type": "DATE"},
        ]
        self.assertEqual(
            select_rule_targets(schema, inference, allowed_types={"DATE"}, allowed_statuses={"SUCCESS"}),
            {"date_value": "DATE"},
        )

    def test_duplicate_schema_names_fail_closed(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            select_rule_targets([{"column_name": "A"}, {"column_name": "a"}], [])

    def test_cleansing_normalizes_line_endings_and_trims_only_boundaries(self):
        self.assertEqual(cleanse_text("\u3000 alpha\r\nbeta\r gamma \u00a0"), "alpha\nbeta\n gamma")
        self.assertIsNone(cleanse_text(None))
        self.assertEqual(cleanse_text("  0012  "), "0012")

    def test_format_errors_are_warned_without_value_coercion(self):
        self.assertEqual(technical_issues("2024-02-31", "DATE"), ["DQ_INFERRED_TYPE_FORMAT"])
        self.assertEqual(technical_issues("0012", "INTEGER"), [])
        self.assertEqual(technical_issues("abc\ufffd", None), ["DQ_REPLACEMENT_CHARACTER"])
        self.assertEqual(technical_issues("a\x01b", None), ["DQ_UNEXPECTED_CONTROL_CHARACTER"])
        self.assertEqual(technical_issues("a\nb", None), [])
        self.assertEqual(technical_issues(None, "INTEGER"), [])

    def test_spark_worker_callables_are_cloudpickle_serializable(self):
        try:
            import cloudpickle
        except ImportError:
            self.skipTest("cloudpickle is supplied by the Spark runtime")

        cleanse, issues = build_dq_worker_functions({
            "DQ_INFERRED_TYPE_FORMAT",
            "DQ_REPLACEMENT_CHARACTER",
            "DQ_UNEXPECTED_CONTROL_CHARACTER",
        })
        worker_cleanse, worker_issues = cloudpickle.loads(
            cloudpickle.dumps((cleanse, issues))
        )
        self.assertEqual(worker_cleanse("\u3000 alpha\r\nbeta \u00a0"), "alpha\nbeta")
        self.assertEqual(worker_issues("2024-02-31", "DATE"), ["DQ_INFERRED_TYPE_FORMAT"])
        self.assertEqual(worker_issues("bad\ufffd", None), ["DQ_REPLACEMENT_CHARACTER"])
        self.assertEqual(worker_issues("a\x01b", None), ["DQ_UNEXPECTED_CONTROL_CHARACTER"])

    def test_catalogs_have_consistent_versions_and_distinct_rule_types(self):
        technical = load_technical_rules()
        cleansing = load_cleansing_rules()
        self.assertEqual({row["rule_set_version"] for row in technical}, {RULE_SET_VERSION})
        self.assertEqual({row["cleansing_set_version"] for row in cleansing}, {CLEANSING_SET_VERSION})
        self.assertTrue(all(row["severity"] == "WARN" and row["disposition"] == "FLAG" for row in technical))
        self.assertEqual({row["rule_id"] for row in technical}, {
            "DQ_INFERRED_TYPE_FORMAT",
            "DQ_REPLACEMENT_CHARACTER",
            "DQ_UNEXPECTED_CONTROL_CHARACTER",
            "DQ_SEMANTIC_EMAIL_FORMAT",
            "DQ_SEMANTIC_PHONE_FORMAT",
            "DQ_SEMANTIC_BIRTH_DATE",
        })


if __name__ == "__main__":
    unittest.main()
