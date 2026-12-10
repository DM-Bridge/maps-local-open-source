import hashlib
import json
import sys
import unittest
from pathlib import Path
from types import ModuleType
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from data_pipeline.mapping_run import mapping_errors as errors
from data_pipeline.mapping_run.execution_intake import prepare_join_release
from data_pipeline.mapping_run.column_mapping_delivery import DeliveryError
from data_pipeline.mapping_run.source_join import BoundSilver, join_silver, parse_source_join, source_column_alias

A, B, C = (f"00000000-0000-4000-8000-00000000000{index}" for index in (1, 2, 3))


def contract(*, files=(B, C), kind="LEFT", cardinality="N:1"):
    payload = json.loads((ROOT / "tests/fixtures/source_join.json").read_text(encoding="utf-8"))
    payload["edges"] = payload["edges"][:len(files)]
    for file_id, edge in zip(files, payload["edges"]):
        edge.update(referenceFileId=file_id, kind=kind, cardinality=cardinality)
    return payload


class SourceJoinContractTests(unittest.TestCase):
    def test_shared_fixture_keeps_file_identity_and_order(self):
        raw = json.loads((ROOT / "tests/fixtures/source_join.json").read_text(encoding="utf-8"))
        plan = parse_source_join(raw, {A, B, C})
        self.assertEqual(plan.file_ids, (A, B, C))
        self.assertEqual([(edge.reference_key.name, edge.reference_key.position) for edge in plan.edges],
                         [("ID", 1), ("ID", 1)])
        self.assertNotEqual(source_column_alias(A, 1), source_column_alias(B, 1))

    def test_incomplete_duplicate_self_and_unknown_join_fail_closed(self):
        invalid = [
            contract(files=(B,)), contract(files=(B, B)), contract(files=(A, C)),
            contract(kind="FULL"), contract(cardinality="N:M"), {**contract(), "comparison": "trim"},
            {**contract(), "schemaVersion": "unknown"},
        ]
        for payload in invalid:
            with self.subTest(payload=payload), self.assertRaises(errors.GateError) as failure:
                parse_source_join(payload, {A, B, C})
            self.assertEqual(failure.exception.code, errors.SOURCE_JOIN_INVALID)

    def test_join_release_checks_shared_documents_snapshots_and_digest(self):
        fixture = json.loads((ROOT / "tests/fixtures/join_execution.json").read_text(encoding="utf-8"))
        payload, documents = fixture["payload"], {}
        delivery = payload["delivery"]

        def store(document, key, digest):
            raw = json.dumps(fixture[document], separators=(",", ":")).encode()
            documents[delivery[key]] = raw
            delivery[digest] = hashlib.sha256(raw).hexdigest()

        store("model", "targetModelObjectKey", "targetModelSha256")
        fixture["mapping"]["targetModelSha256"] = delivery["targetModelSha256"]
        store("mapping", "columnMappingObjectKey", "columnMappingSha256")
        fixture["receipt"]["targetModelSha256"] = delivery["targetModelSha256"]
        fixture["receipt"]["sha256"] = delivery["columnMappingSha256"]
        store("receipt", "columnMappingReceiptObjectKey", "columnMappingReceiptSha256")

        def bind(plan, pins):
            self.assertEqual(plan.file_ids, (A, B))
            self.assertEqual(pins[B].request.silver_snapshot_id, "silver-2")
            return ["__maps_meta_record_id", "__maps_meta_file_id", "__maps_meta_batch_id",
                    source_column_alias(A, 1), source_column_alias(B, 2)]

        prepared = prepare_join_release(payload, documents.__getitem__, bind)
        self.assertEqual(json.loads(prepared["packageText"]), fixture["package"])
        self.assertEqual(prepared["packageSha256"], hashlib.sha256(prepared["packageText"].encode()).hexdigest())
        delivery["multiSource"]["inputs"][1]["silver"]["silverDeltaVersion"] = 4
        with self.assertRaisesRegex(DeliveryError, "join_delivery_scope_mismatch"):
            prepare_join_release(payload, documents.__getitem__, bind)
        documents[delivery["columnMappingObjectKey"]] += b" "
        with self.assertRaisesRegex(DeliveryError, "mapping_object_sha256_mismatch"):
            prepare_join_release(payload, documents.__getitem__, bind)


class SourceJoinSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            from pyspark.sql import SparkSession
        except ImportError:
            raise unittest.SkipTest("PySpark is unavailable")
        cls.spark = (SparkSession.builder.master("local[1]").appName("maps-source-join-tests")
                     .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def source(self, values, count):
        frame = self.spark.sql(f"SELECT * FROM VALUES {values} AS test(ID, LABEL)")
        return BoundSilver(frame, ("ID", "LABEL"), count)

    def test_left_inner_and_three_inputs_preserve_values_and_counts(self):
        base = self.source("(1, 'a1'), (2, 'a2'), (3, 'a3')", 3)
        reference = self.source("(1, 'b1'), (2, 'b2')", 2)
        third = self.source("(1, 'c1'), (2, 'c2')", 2)
        for kind, refs, expected in (("LEFT", {B: reference}, [(1, "a1", "b1"), (2, "a2", "b2"), (3, "a3", None)]),
                                      ("INNER", {B: reference}, [(1, "a1", "b1"), (2, "a2", "b2")]),
                                      ("LEFT", {B: reference, C: third},
                                       [(1, "a1", "b1", "c1"), (2, "a2", "b2", "c2"), (3, "a3", None, None)])):
            with self.subTest(kind=kind, references=len(refs)):
                inputs = {A: base, **refs}
                plan = parse_source_join(contract(files=tuple(refs), kind=kind), set(inputs))
                result, metrics = join_silver(plan, inputs)
                key = source_column_alias(A, 1)
                fields = [key, *(source_column_alias(file_id, 2) for file_id in inputs)]
                self.assertEqual([tuple(row) for row in result.select(*fields).orderBy(key).collect()], expected)
                self.assertEqual(metrics["base_rows"], 3)
                self.assertEqual(metrics["joined_rows"], len(expected))
                self.assertEqual(metrics["edges"][0]["unmatched_rows"], 1)

    def test_duplicate_and_type_errors_stop_while_nulls_do_not_match(self):
        base = self.source("(1, 'a1'), (1, 'a2'), (NULL, 'a3')", 3)
        reference = self.source("(1, 'b1'), (NULL, 'b2'), (NULL, 'b3')", 3)
        left = parse_source_join(contract(files=(B,)), {A, B})
        _, metrics = join_silver(left, {A: base, B: reference})
        self.assertEqual(metrics["edges"][0]["reference_null_keys"], 2)
        self.assertEqual(metrics["edges"][0]["base_null_keys"], 1)
        self.assertEqual(metrics["edges"][0]["matched_rows"], 2)

        one_to_one = parse_source_join(contract(files=(B,), cardinality="1:1"), {A, B})
        for plan, selected, code in (
            (one_to_one, reference, errors.SOURCE_JOIN_CARDINALITY),
            (left, self.source("(1, 'b1'), (1, 'b2')", 2), errors.SOURCE_JOIN_CARDINALITY),
            (left, self.source("('1', 'b1')", 1), errors.SOURCE_JOIN_INVALID),
        ):
            with self.subTest(code=code), self.assertRaises(errors.GateError) as failure:
                join_silver(plan, {A: base, B: selected})
            self.assertEqual(failure.exception.code, code)

    def test_existing_transform_and_target_validation_use_the_joined_frame(self):
        from pyspark.sql import functions as F
        from data_pipeline.mapping_run import mapping_config as config
        from data_pipeline.mapping_run.mapping_plan import prepare_plan

        delta = ModuleType("delta")
        delta.DeltaTable = object
        with patch.dict(sys.modules, {"delta": delta}):
            from data_pipeline.mapping_run.mapping_engine import TransformationEngine

        package = json.loads((ROOT / "tests/fixtures/join_execution.json").read_text(encoding="utf-8"))["package"]
        base = self.source("(1, 'left'), (2, 'left'), (3, 'left')", 3)
        base = BoundSilver(base.frame.withColumn(config.FILE_ID_COLUMN, F.lit(A))
                           .withColumn(config.BATCH_ID_COLUMN, F.lit("synthetic"))
                           .withColumn(config.RECORD_ID_COLUMN, F.col("ID").cast("string")), base.columns, base.row_count)
        reference = self.source("(1, 'right-1'), (2, 'right-2')", 2)
        join = parse_source_join(package["source_join"]["join"], {A, B})
        joined, _ = join_silver(join, {A: base, B: reference})
        plan = prepare_plan(package, joined.columns, "synthetic-digest")
        target = plan.tables["SYNTHETIC_TARGET"]
        engine = TransformationEngine(self.spark, {}, None, lambda: None)
        rows = engine._classify(joined, target).select("__v_ID", "__v_LABEL", "__errors").orderBy("__v_ID").collect()
        self.assertEqual([tuple(row) for row in rows], [("1", "right-1", []), ("2", "right-2", []), ("3", None, [])])
