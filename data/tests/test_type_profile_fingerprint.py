# -*- coding: utf-8 -*-
"""type_profile_sha256 고정 벡터. AI팀 계산식과 맞출 때 같은 입력·같은 기대값을 공유한다.

입력은 `file_schema` JSON의 `columns[]`에서 네 필드(column_position, column_name,
inferred_data_type, inference_status)만 뽑은 것과 같다. 이 값이 바뀌면 계산식이 바뀐 것이므로
AI팀과 먼저 합의해야 한다.
"""
import hashlib
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from data_pipeline.mapping_run.mapping_catalog import compute_type_profile_sha256

ROWS = [
    {"column_position": 2, "column_name": "BRTH_YMD", "inferred_data_type": "DATE", "inference_status": "SUCCESS"},
    {"column_position": 1, "column_name": "고객명", "inferred_data_type": "STRING", "inference_status": "SUCCESS"},
    {"column_position": 3, "column_name": "MKT_AGR_YN", "inferred_data_type": "STRING", "inference_status": "NO_DATA"},
]
CANONICAL = (
    '[{"column_name":"고객명","column_position":1,"inference_status":"SUCCESS","inferred_data_type":"STRING"},'
    '{"column_name":"BRTH_YMD","column_position":2,"inference_status":"SUCCESS","inferred_data_type":"DATE"},'
    '{"column_name":"MKT_AGR_YN","column_position":3,"inference_status":"NO_DATA","inferred_data_type":"STRING"}]'
)
EXPECTED = "05c25e85063306d1c5430f86663171b758f5979dc7420bea43ec5de36fbb0739"


class TypeProfileFingerprintVector(unittest.TestCase):
    def test_canonical_text_hashes_to_expected_value(self):
        self.assertEqual(hashlib.sha256(CANONICAL.encode("utf-8")).hexdigest(), EXPECTED)

    def test_implementation_matches_vector_regardless_of_input_order(self):
        self.assertEqual(compute_type_profile_sha256(ROWS), EXPECTED)
        self.assertEqual(compute_type_profile_sha256(list(reversed(ROWS))), EXPECTED)

    def test_extra_fields_do_not_change_the_hash(self):
        noisy = [dict(r, sample_count=99, inference_reason="x", inference_method="m", nullable=True,
                      source_data_type="string") for r in ROWS]
        self.assertEqual(compute_type_profile_sha256(noisy), EXPECTED)

    def test_a_changed_conclusion_changes_the_hash(self):
        changed = [dict(r) for r in ROWS]
        changed[0]["inferred_data_type"] = "TIMESTAMP"
        self.assertNotEqual(compute_type_profile_sha256(changed), EXPECTED)

    def test_vector_text_is_what_json_dumps_produces(self):
        text = json.dumps(
            [{k: r[k] for k in ("column_position", "column_name", "inferred_data_type", "inference_status")}
             for r in sorted(ROWS, key=lambda r: r["column_position"])],
            ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        self.assertEqual(text, CANONICAL)


if __name__ == "__main__":
    unittest.main()
