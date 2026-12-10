import sys
from pathlib import Path
import unittest

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "src" / "data_pipeline"),
)

from type_inference.inference_rules import infer_data_type


class TypeInferenceRuleTests(unittest.TestCase):
    def assert_inference(self, values, data_type, reason=None, status="SUCCESS"):
        result = infer_data_type(values)
        self.assertEqual(result["inferred_data_type"], data_type)
        self.assertEqual(result["inference_status"], status)
        if reason:
            self.assertEqual(result["inference_reason"], reason)
        return result

    def test_boolean_values(self):
        self.assert_inference(["true", "FALSE", " yes "], "BOOLEAN", "ALL_BOOLEAN")

    def test_numeric_zero_one_are_integer_not_boolean(self):
        self.assert_inference(["0", "1"], "INTEGER", "ALL_INTEGER")

    def test_timestamp_iso_and_offset(self):
        self.assert_inference(
            ["2026-11-17T09:30:00", "2026-11-18T09:30:00+09:00"],
            "TIMESTAMP",
            "ALL_TIMESTAMP",
        )

    def test_timestamp_utc_z(self):
        self.assert_inference(["2026-11-17T00:30:00Z"], "TIMESTAMP", "ALL_TIMESTAMP")

    def test_date_supported_formats(self):
        self.assert_inference(["2026-11-17", "2026-11-18"], "DATE", "ALL_DATE")
        self.assert_inference(["2026/11/17"], "DATE", "ALL_DATE")
        self.assert_inference(["2026.11.17"], "DATE", "ALL_DATE")
        self.assert_inference(["20261117"], "DATE", "ALL_DATE")

    def test_invalid_calendar_date_is_not_date(self):
        self.assert_inference(["2026-02-30"], "STRING", "INVALID_FORMAT")

    def test_integer_and_signed_integer(self):
        self.assert_inference(["100", "-100", "+100", "0"], "INTEGER", "ALL_INTEGER")

    def test_decimal_and_integer_decimal_mix(self):
        self.assert_inference(["10.5", "20.50"], "DECIMAL", "ALL_DECIMAL")
        self.assert_inference(["100", "100.5"], "DECIMAL", "ALL_DECIMAL")

    def test_leading_zero_is_preserved_as_string(self):
        self.assert_inference(["00123", "00456"], "STRING", "LEADING_ZERO")
        self.assert_inference(["001.20"], "STRING", "LEADING_ZERO")
        self.assert_inference(["000"], "STRING", "LEADING_ZERO")

    def test_mixed_numeric_and_text_is_string(self):
        self.assert_inference(["100", "200", "ABC"], "STRING", "MIXED_TYPE")

    def test_date_and_timestamp_mixture_is_string(self):
        self.assert_inference(
            ["2026-11-17", "2026-11-17 10:00:00"],
            "STRING",
            "MIXED_TYPE",
        )

    def test_null_and_blank_values_are_ignored(self):
        result = self.assert_inference(
            [None, "", "  ", "100", "200"],
            "INTEGER",
            "ALL_INTEGER",
        )
        self.assertEqual(result["sample_count"], 2)

    def test_no_valid_sample_returns_unknown(self):
        self.assert_inference(
            [None, "", "  "],
            "UNKNOWN",
            "NO_VALID_SAMPLE",
            status="NO_DATA",
        )

    def test_integer_overflow_falls_back_to_decimal(self):
        self.assert_inference(["9223372036854775808"], "DECIMAL", "ALL_DECIMAL")

    def test_decimal_precision_overflow_returns_string(self):
        value = "9" * 39 + ".1"
        self.assert_inference([value], "STRING", "OUT_OF_RANGE")

    def test_unsupported_scientific_notation_is_string(self):
        self.assert_inference(["1e3"], "STRING", "INVALID_FORMAT")


if __name__ == "__main__":
    unittest.main()
