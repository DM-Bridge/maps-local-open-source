import sys
from pathlib import Path

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "src" / "data_pipeline"),
)

import unittest

from canonical_loading.canonical_transformer import build_canonical_projection


class CanonicalProjectionTests(unittest.TestCase):
    def setUp(self):
        self.definition = [
            {"column_position": 1, "column_name": "customer_id"},
            {"column_position": 2, "column_name": "consultation_date"},
        ]

    def test_projects_business_columns_in_definition_order(self):
        projection = build_canonical_projection(
            [
                "customer_id",
                "__maps_meta_file_id",
                "consultation_date",
                "__maps_meta_batch_id",
            ],
            self.definition,
        )
        self.assertEqual(
            projection,
            [("customer_id", "C1"), ("consultation_date", "C2")],
        )

    def test_schema_order_controls_canonical_order(self):
        definition = [
            {"column_position": 2, "column_name": "consultation_date"},
            {"column_position": 1, "column_name": "customer_id"},
        ]
        projection = build_canonical_projection(
            ["customer_id", "consultation_date"],
            definition,
        )
        self.assertEqual(
            projection,
            [("customer_id", "C1"), ("consultation_date", "C2")],
        )

    def test_rejects_missing_and_unexpected_columns(self):
        with self.assertRaisesRegex(ValueError, "do not match"):
            build_canonical_projection(
                ["customer_id", "new_column"],
                self.definition,
            )

    def test_rejects_non_contiguous_positions(self):
        invalid = [
            {"column_position": 1, "column_name": "customer_id"},
            {"column_position": 3, "column_name": "consultation_date"},
        ]
        with self.assertRaisesRegex(ValueError, "contiguous"):
            build_canonical_projection(
                ["customer_id", "consultation_date"],
                invalid,
            )


if __name__ == "__main__":
    unittest.main()
