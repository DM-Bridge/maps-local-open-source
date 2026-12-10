import json
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "data_pipeline"))

from type_inference.inference_json_writer import (  # noqa: E402
    build_file_schema_payload,
    write_file_schema_json,
)


class FileSchemaJsonWriterTests(unittest.TestCase):
    schema = [
        {"column_position": 1, "column_name": "amount", "source_data_type": "string", "nullable": True},
        {"column_position": 2, "column_name": "code", "source_data_type": "string", "nullable": False},
    ]

    def inference(self, batch_id="batch-1", file_id="file-1", schema_id="schema-shared"):
        return [
            {
                "batch_id": batch_id, "file_id": file_id, "schema_id": schema_id,
                "column_position": 1, "column_name": "amount",
                "inferred_data_type": "INTEGER", "inference_status": "SUCCESS",
                "inference_reason": "ALL_INTEGER", "sample_count": 4,
                "inference_method": "RULE_BASED_SAMPLE",
            },
            {
                "batch_id": batch_id, "file_id": file_id, "schema_id": schema_id,
                "column_position": 2, "column_name": "code",
                "inferred_data_type": "UNKNOWN", "inference_status": "NO_DATA",
                "inference_reason": "NO_VALID_SAMPLE", "sample_count": 0,
                "inference_method": "RULE_BASED_SAMPLE",
            },
        ]

    def write(self, base, batch_id, file_id, results):
        return write_file_schema_json(
            batch_id, file_id, "schema-shared", "a" * 64, self.schema, results, base
        )

    def test_shared_schema_id_produces_distinct_batch_file_documents(self):
        with tempfile.TemporaryDirectory() as base:
            path_a = self.write(base, "batch-1", "file-1", self.inference())
            path_b = self.write(base, "batch-2", "file-2", self.inference("batch-2", "file-2"))

            self.assertNotEqual(path_a, path_b)
            self.assertTrue(Path(path_a).is_file())
            self.assertTrue(Path(path_b).is_file())
            payload_a = json.loads(Path(path_a).read_text())
            payload_b = json.loads(Path(path_b).read_text())
            self.assertEqual(payload_a["schema_id"], "schema-shared")
            self.assertEqual(payload_b["batch_id"], "batch-2")
            self.assertEqual(
                set(payload_a),
                {"batch_id", "file_id", "schema_id", "schema_hash", "metadata_version", "column_count", "columns"},
            )
            self.assertEqual(
                [column["column_position"] for column in payload_a["columns"]], [1, 2]
            )
            self.assertEqual(payload_a["column_count"], 2)

    def test_rerun_replaces_only_matching_batch_file_document(self):
        with tempfile.TemporaryDirectory() as base:
            first = self.write(base, "batch-1", "file-1", self.inference())
            other = self.write(base, "batch-1", "file-2", self.inference(file_id="file-2"))
            before_other = Path(other).read_text()
            rerun = self.inference()
            rerun[0]["inferred_data_type"] = "DECIMAL"
            self.write(base, "batch-1", "file-1", rerun)

            updated = json.loads(Path(first).read_text())
            self.assertEqual(updated["columns"][0]["inferred_data_type"], "DECIMAL")
            self.assertEqual(Path(other).read_text(), before_other)
            self.assertEqual(len(list(Path(base).rglob("*.json"))), 2)

    def test_validates_all_join_identifiers(self):
        for key, value in (("batch_id", "other"), ("file_id", "other"), ("schema_id", "other")):
            with self.subTest(key=key):
                rows = self.inference()
                rows[0][key] = value
                with self.assertRaisesRegex(ValueError, f"{key} mismatch"):
                    build_file_schema_payload("batch-1", "file-1", "schema-shared", "a" * 64, self.schema, rows)

    def test_rejects_missing_join_position_duplicate_positions_and_count_mismatch(self):
        rows = self.inference()
        with self.assertRaisesRegex(ValueError, "column count mismatch"):
            build_file_schema_payload("batch-1", "file-1", "schema-shared", "a" * 64, self.schema, rows[:1])

        rows = self.inference()
        rows[1]["column_position"] = 1
        with self.assertRaisesRegex(ValueError, "Duplicate inference column_position"):
            build_file_schema_payload("batch-1", "file-1", "schema-shared", "a" * 64, self.schema, rows)

        with self.assertRaisesRegex(ValueError, "column count mismatch"):
            build_file_schema_payload("batch-1", "file-1", "schema-shared", "a" * 64, self.schema[:1], self.inference())

        rows = self.inference()
        rows[1]["column_position"] = 3
        with self.assertRaisesRegex(ValueError, "positions do not match"):
            build_file_schema_payload("batch-1", "file-1", "schema-shared", "a" * 64, self.schema, rows)

    def test_unknown_and_error_are_preserved_without_promoting_type(self):
        rows = self.inference()
        rows[0].update(inferred_data_type="INTEGER", inference_status="UNKNOWN")
        rows[1].update(inferred_data_type="INTEGER", inference_status="ERROR")
        payload = build_file_schema_payload(
            "batch-1", "file-1", "schema-shared", "a" * 64, self.schema, rows
        )
        first, second = payload["columns"]
        self.assertEqual((first["inferred_data_type"], first["inference_status"]), ("INTEGER", "UNKNOWN"))
        self.assertEqual((second["inferred_data_type"], second["inference_status"]), ("INTEGER", "ERROR"))
        self.assertEqual(payload["metadata_version"], "1.1")
        self.assertNotIn("raw_values", json.dumps(payload))


if __name__ == "__main__":
    unittest.main()
