"""Unified DQ rule aggregates (``dq_check_result``) of the development DQ notebook.

The row-building and orchestration tests need pyspark only. The Delta tests also
need delta-spark and Java and are skipped without them; they run the real DQ flow
against local Delta tables (``pip install pyspark==3.5.3 delta-spark==3.2.1``;
Delta 3.2 cannot overwrite tables on the newer Spark 3.5.8).
"""

import contextlib
import importlib
import importlib.util
import io
import shutil
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
BUILTIN = ROOT / "fabric/Development_bolyun/005_dq_run_blk.Notebook/Resources/builtin"
sys.path.insert(0, str(BUILTIN))

try:
    import delta.tables  # noqa: F401
    from delta import configure_spark_with_delta_pip
    _HAS_DELTA = True
except ImportError:
    _HAS_DELTA = False
    _delta = sys.modules.get("delta") or types.ModuleType("delta")
    _tables = types.ModuleType("delta.tables")
    _tables.DeltaTable = object
    _delta.tables = _tables
    sys.modules["delta"] = _delta
    sys.modules["delta.tables"] = _tables

try:
    from pyspark.sql import SparkSession

    # Loaded under its own name so it cannot be mixed up with src/data_pipeline/dq.
    _spec = importlib.util.spec_from_file_location(
        "dq_blk", BUILTIN / "dq" / "__init__.py",
        submodule_search_locations=[str(BUILTIN / "dq")],
    )
    sys.modules["dq_blk"] = importlib.util.module_from_spec(_spec)
    _spec.loader.exec_module(sys.modules["dq_blk"])
    dq_config = importlib.import_module("dq_blk.dq_config")
    dq_orchestrator = importlib.import_module("dq_blk.dq_orchestrator")
    dq_repository = importlib.import_module("dq_blk.dq_repository")
    _HAS_SPARK = True
except ImportError:
    _HAS_SPARK = False

DQ_RUN_ID = "11111111-2222-3333-4444-555555555555"
FILE_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
OTHER_RUN_ID = "99999999-2222-3333-4444-555555555555"
OTHER_FILE_ID = "ffffffff-bbbb-cccc-dddd-eeeeeeeeeeee"
BATCH_ID = "batch-1"
SCHEMA_ID = "schema-1"
SCOPE = {"dq_run_id": DQ_RUN_ID, "attempt_no": 1, "file_id": FILE_ID, "batch_id": BATCH_ID}
EMAIL_RULE = "DQ_SEMANTIC_EMAIL_FORMAT"

# Fields that belong to one scope type and must be NULL on the other.
FILE_ONLY = ("rule_set_version", "affected_row_count", "evaluated_row_count", "warning_rate")
COLUMN_ONLY = (
    "column_position", "column_name", "semantic_type", "rule_version", "evaluated_count",
    "null_or_blank_count", "initial_pass_count", "initial_fail_count",
    "cleansed_pass_count", "final_fail_count", "final_result",
)


def summary(rule_id, affected=1, evaluated=4):
    return {
        "rule_id": rule_id, "rule_set_version": "technical-x",
        "affected_row_count": affected, "evaluated_row_count": evaluated,
        "warning_rate": affected / evaluated,
    }


def column(position, name, rule_id=EMAIL_RULE, **counts):
    values = {
        "evaluated_count": 3, "null_or_blank_count": 1, "initial_pass_count": 3,
        "initial_fail_count": 0, "cleansed_pass_count": 0, "final_fail_count": 0,
        "final_result": "PASS", **counts,
    }
    return {
        "column_position": position, "column_name": name, "semantic_type": "EMAIL",
        "rule_id": rule_id, "rule_version": "semantic-x", **values,
    }


@unittest.skipUnless(_HAS_SPARK, "pyspark가 필요하다")
class CheckRowTests(unittest.TestCase):
    def test_file_and_column_rows_of_one_rule_have_distinct_keys(self):
        rows = dq_repository.build_check_rows(
            [summary(EMAIL_RULE)], [column(1, "email"), column(3, "email2")], **SCOPE)
        self.assertEqual(
            [(r["rule_id"], r["scope_key"], r["scope_type"]) for r in rows],
            [(EMAIL_RULE, "FILE", "FILE"), (EMAIL_RULE, "COLUMN:1", "COLUMN"),
             (EMAIL_RULE, "COLUMN:3", "COLUMN")])
        self.assertEqual({r["column_name"] for r in rows[1:]}, {"email", "email2"})

    def test_every_source_metric_is_kept_and_other_fields_are_null(self):
        file_item = summary("DQ_REPLACEMENT_CHARACTER", affected=1, evaluated=4)
        column_item = column(2, "email", initial_pass_count=1, initial_fail_count=2,
                             cleansed_pass_count=1, final_fail_count=1, final_result="FAIL")
        file_row, column_row = dq_repository.build_check_rows(
            [file_item], [column_item], **SCOPE)
        for row, item, inapplicable in (
            (file_row, file_item, COLUMN_ONLY), (column_row, column_item, FILE_ONLY),
        ):
            self.assertEqual({key: row[key] for key in item}, item)
            self.assertEqual([row[name] for name in inapplicable], [None] * len(inapplicable))
            self.assertEqual(
                (row["dq_run_id"], row["attempt_no"], row["file_id"], row["source_batch_id"]),
                (DQ_RUN_ID, 1, FILE_ID, BATCH_ID))

    def test_zero_results_are_zero_not_null(self):
        row = dq_repository.build_check_rows(
            [], [column(1, "email", evaluated_count=0, initial_pass_count=0)], **SCOPE)[0]
        for name in ("evaluated_count", "initial_pass_count", "initial_fail_count",
                     "cleansed_pass_count", "final_fail_count"):
            self.assertEqual(row[name], 0, name)
            self.assertIsNotNone(row[name], name)

    def test_ambiguous_or_incomplete_input_is_rejected(self):
        cases = {
            "repeated file rule": ([summary("A"), summary("A")], [], {}),
            "repeated column rule": ([], [column(1, "a"), column(1, "b")], {}),
            "missing file field": ([{**summary("A"), "warning_rate": None}], [], {}),
            "missing column field": ([], [{**column(1, "a"), "final_result": None}], {}),
            "attempt zero": ([], [], {"attempt_no": 0}),
            "attempt bool": ([], [], {"attempt_no": True}),
            "unsafe file id": ([], [], {"file_id": "x' OR '1'='1"}),
            "unsafe run id": ([], [], {"dq_run_id": ""}),
            "blank batch": ([], [], {"batch_id": " "}),
        }
        for label, (summaries, columns, override) in cases.items():
            with self.subTest(label):
                spark = mock.MagicMock()
                with self.assertRaises(ValueError):
                    dq_repository.save_check_results(
                        spark, summaries, columns, **{**SCOPE, **override})
                # Nothing is touched when validation fails.
                self.assertEqual(spark.mock_calls, [])


@unittest.skipUnless(_HAS_SPARK, "pyspark가 필요하다")
class OrchestratorTests(unittest.TestCase):
    def run_dq(self, save_check, order):
        frame = mock.MagicMock()
        frame.count.return_value = 1
        frame.filter.return_value = frame
        spark = mock.MagicMock()
        spark.table.return_value = frame
        # Every mocked frame counts 1, so one candidate and one quarantined row pass.
        counts = {
            "input_row_count": 2, "candidate_row_count": 1, "quarantine_row_count": 1,
            "excluded_blank_row_count": 0,
        }
        semantic = {"columns": [column(1, "email")], "details": None}
        records = []
        patches = {
            "prepare_candidate_rows": mock.Mock(
                return_value=(frame, counts, [summary("A")], semantic)),
            "upsert_run_history": mock.Mock(
                side_effect=lambda _s, record: records.append(dict(record))),
            "save_check_results": mock.Mock(side_effect=save_check),
            "save_semantic_details": mock.Mock(
                side_effect=lambda *a, **k: order.append("details")),
            "ensure_quarantine_table": mock.Mock(
                side_effect=lambda *a: order.append("publish")),
            "write_quarantine": mock.Mock(),
            "find_commit_version": mock.Mock(return_value=1),
            "_verify_quarantine": mock.Mock(),
            "F": mock.MagicMock(),
        }
        spark.sql.return_value = frame
        frame.drop.return_value = frame
        with mock.patch.multiple(dq_orchestrator, **patches), \
                contextlib.redirect_stdout(io.StringIO()):
            try:
                dq_orchestrator.run_file_dq(
                    spark=spark, bronze_df=types.SimpleNamespace(columns=["a"]),
                    pipeline_run_id="p", schema_id=SCHEMA_ID, schema_columns=[],
                    inference_rows=[], **SCOPE)
            except Exception as exc:
                return records, patches, exc
        return records, patches, None

    def test_both_aggregates_are_saved_by_one_call_before_publishing(self):
        order = []
        _records, patches, error = self.run_dq(lambda *a, **k: order.append("check"), order)
        self.assertEqual(order, ["check", "details", "publish"], error)
        self.assertEqual(patches["save_check_results"].call_count, 1)
        _spark, summaries, columns = patches["save_check_results"].call_args.args
        self.assertEqual(([s["rule_id"] for s in summaries], len(columns)), (["A"], 1))

    def test_failed_aggregate_write_never_starts_publication(self):
        def fail(*_a, **_k):
            raise RuntimeError("write failed")

        order = []
        records, patches, error = self.run_dq(fail, order)
        self.assertIsInstance(error, RuntimeError)
        self.assertEqual(order, [])
        patches["write_quarantine"].assert_not_called()
        self.assertEqual([r["run_status"] for r in records], ["RUNNING", "FAILED"])
        self.assertEqual(
            (records[-1]["failed_stage"], records[-1]["publish_status"]),
            ("CHECK_RESULT_SAVE", dq_config.NOT_PUBLISHED))


_LOCAL_TABLES = {
    # Two-part names: open-source DeltaTable.forName does not parse a catalog prefix.
    "DQ_RUN_HISTORY_TABLE": "meta.dq_run_history",
    "DQ_CHECK_RESULT_TABLE": "meta.dq_check_result",
    "DQ_SEMANTIC_DETAIL_TABLE": "meta.dq_semantic_detail",
    "CANDIDATE_LAKEHOUSE_NAME": "spark_catalog",
    "QUARANTINE_TABLE": "spark_catalog.quarantine.dq_quarantine",
}
NAMES = ["email", "backup_email", "amount"]


@unittest.skipUnless(_HAS_SPARK and _HAS_DELTA, "pyspark와 delta-spark가 필요하다")
class DeltaCheckResultTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        active = SparkSession.getActiveSession()
        if active is not None:
            active.stop()
        cls.directory = tempfile.mkdtemp(prefix="dq-check-")
        builder = (
            # Up to 8 task attempts: Windows can fail to open a Python worker socket.
            SparkSession.builder.master("local[2,8]").appName("dq-check-result")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.warehouse.dir", Path(cls.directory).as_uri())
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
        )
        cls.spark = configure_spark_with_delta_pip(builder).getOrCreate()
        cls.patch = mock.patch.multiple(dq_config, **_LOCAL_TABLES)
        cls.patch.start()

    @classmethod
    def tearDownClass(cls):
        cls.patch.stop()
        cls.spark.stop()
        shutil.rmtree(cls.directory, ignore_errors=True)

    def setUp(self):
        for schema in ("meta", "candidate", "quarantine"):
            self.spark.sql(f"DROP DATABASE IF EXISTS {schema} CASCADE")
        self.spark.sql("CREATE DATABASE meta")

    @property
    def table(self):
        return dq_config.DQ_CHECK_RESULT_TABLE

    def commits(self, table=None):
        table = table or self.table
        if not self.spark.catalog.tableExists(table):
            return 0
        return self.spark.sql(f"DESCRIBE HISTORY {table}").count()

    def rows(self, **where):
        condition = " AND ".join(f"{k} = '{v}'" for k, v in where.items()) or "true"
        return sorted(
            (r["dq_run_id"], r["attempt_no"], r["rule_id"], r["scope_key"])
            for r in self.spark.table(self.table).where(condition).collect()
        )

    def save(self, summaries, columns, **override):
        dq_repository.save_check_results(
            self.spark, summaries, columns, **{**SCOPE, **override})

    def run_dq(self, rows, semantic, run_id=DQ_RUN_ID, file_id=FILE_ID, attempt_no=1):
        names = NAMES + ["__maps_meta_record_id", "__maps_meta_file_id", "__maps_meta_batch_id"]
        bronze = self.spark.createDataFrame(
            [(*row, f"r{index}", file_id, BATCH_ID) for index, row in enumerate(rows)],
            ", ".join(f"{name} string" for name in names),
        )
        schema = [{"column_position": i, "column_name": n} for i, n in enumerate(NAMES, 1)]
        inference = [
            {
                "schema_id": SCHEMA_ID, "column_position": i, "column_name": n,
                "inference_status": "SUCCESS",
                "inferred_data_type": "INTEGER" if n == "amount" else "STRING",
                **({"semantic_type": "EMAIL", "semantic_status": "CONFIRMED"}
                   if semantic and n != "amount" else {}),
            }
            for i, n in enumerate(NAMES, 1)
        ]
        with contextlib.redirect_stdout(io.StringIO()):
            return dq_orchestrator.run_file_dq(
                spark=self.spark, bronze_df=bronze, pipeline_run_id="p", dq_run_id=run_id,
                attempt_no=attempt_no, file_id=file_id, batch_id=BATCH_ID,
                schema_id=SCHEMA_ID, schema_columns=schema, inference_rows=inference)

    def assert_table_matches(self, result, run_id, attempt_no):
        stored = {
            (r["rule_id"], r["scope_key"]): r.asDict()
            for r in self.spark.table(self.table).where(
                f"dq_run_id = '{run_id}' AND attempt_no = {attempt_no}").collect()
        }
        expected = {(i["rule_id"], "FILE"): i for i in result["rule_results"]}
        expected.update({
            (i["rule_id"], f"COLUMN:{i['column_position']}"): i
            for i in result["semantic_results"]
        })
        self.assertEqual(set(stored), set(expected))
        for key, item in expected.items():
            self.assertEqual({name: stored[key][name] for name in item}, item, key)
            inapplicable = COLUMN_ONLY if key[1] == "FILE" else FILE_ONLY
            self.assertTrue(all(stored[key][name] is None for name in inapplicable), key)

    def latest_history(self, run_id, attempt_no):
        return self.spark.table(dq_config.DQ_RUN_HISTORY_TABLE).where(
            f"dq_run_id = '{run_id}' AND attempt_no = {attempt_no}").collect()[0]

    ROWS = [
        ("a@example.com", " b@example.com ", "1"),
        ("bad@@example.com", None, "x�"),
        (None, "also bad", "3"),
        ("c@example.com", "d@example.com", "4"),
    ]

    def test_general_only_file_uses_the_same_table(self):
        result = self.run_dq(self.ROWS, semantic=False)
        self.assertEqual(result["semantic_results"], [])
        self.assertTrue(result["rule_results"])
        self.assert_table_matches(result, DQ_RUN_ID, 1)
        self.assertEqual(self.commits(), 1)

    def test_run_with_both_aggregates_commits_the_table_once_per_attempt(self):
        first = self.run_dq(self.ROWS, semantic=True)
        self.assertTrue(first["rule_results"])
        self.assertEqual(len(first["semantic_results"]), 2)
        self.assert_table_matches(first, DQ_RUN_ID, 1)
        self.assertEqual(self.commits(), 1)  # table creation
        second = self.run_dq(self.ROWS, semantic=True, attempt_no=2)
        self.assertEqual(self.commits(), 2)  # one commit on the existing table
        self.assert_table_matches(first, DQ_RUN_ID, 1)
        self.assert_table_matches(second, DQ_RUN_ID, 2)
        for name in ("dq_rule_result", "dq_semantic_result"):
            self.assertFalse(self.spark.catalog.tableExists(f"meta.{name}"))
        self.assertEqual(
            self.spark.sql(f"DESCRIBE DETAIL {self.table}").collect()[0]["partitionColumns"],
            ["file_id"])

    def test_resaving_an_attempt_replaces_it_and_keeps_others(self):
        self.save([summary("A"), summary("B")], [column(1, "email")])
        self.save([summary("A")], [], attempt_no=2)
        self.save([summary("A")], [], dq_run_id=OTHER_RUN_ID, file_id=OTHER_FILE_ID)
        others = [r for r in self.rows() if r[:2] != (DQ_RUN_ID, 1)]
        before = self.commits()
        for _ in range(2):
            self.save([summary("A")], [])
        self.assertEqual(self.rows(dq_run_id=DQ_RUN_ID, attempt_no=1),
                         [(DQ_RUN_ID, 1, "A", "FILE")])
        self.assertEqual(self.commits(), before + 2)
        # An empty result removes the attempt's rows, then has nothing left to commit.
        self.save([], [])
        self.assertEqual(self.commits(), before + 3)
        self.save([], [])
        self.assertEqual(self.commits(), before + 3)
        self.assertEqual(self.rows(), others)

    def test_empty_result_creates_the_table_and_then_commits_nothing(self):
        self.save([], [])
        self.assertEqual((self.commits(), self.rows()), (1, []))
        self.save([], [], dq_run_id=OTHER_RUN_ID, file_id=OTHER_FILE_ID)
        self.assertEqual((self.commits(), self.rows()), (1, []))

    def test_failed_write_keeps_old_rows_and_does_not_publish(self):
        self.run_dq(self.ROWS, semantic=True)
        before_rows, before_commits = self.rows(), self.commits()
        candidate = f"spark_catalog.candidate.candidate_file_{FILE_ID.replace('-', '')}"
        before_candidate = self.commits(candidate)
        # A real Delta rejection: every row of a later attempt violates the constraint.
        self.spark.sql(f"ALTER TABLE {self.table} ADD CONSTRAINT first_only CHECK (attempt_no < 2)")
        with self.assertRaises(Exception):
            self.run_dq(self.ROWS, semantic=True, attempt_no=2)
        self.assertEqual(self.rows(), before_rows)
        self.assertEqual(self.commits(), before_commits + 1)  # the ALTER TABLE only
        self.assertEqual(self.commits(candidate), before_candidate)
        failed = self.latest_history(DQ_RUN_ID, 2)
        self.assertEqual(
            (failed["run_status"], failed["failed_stage"], failed["publish_status"]),
            ("FAILED", "CHECK_RESULT_SAVE", dq_config.NOT_PUBLISHED))
        self.assertEqual(self.latest_history(DQ_RUN_ID, 1)["publish_status"],
                         dq_config.CANDIDATE_PUBLISHED)


if __name__ == "__main__":
    unittest.main()
