"""Publication of the development DQ notebook from a cached evaluation, without staging.

The tests run the real DQ and Silver load code against local Delta tables and need
Java, pyspark and delta-spark (``pip install pyspark==3.5.3 delta-spark==3.2.1``);
they are skipped without them.
"""

import contextlib
import importlib
import importlib.util
import io
import shutil
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
DQ_BUILTIN = ROOT / "fabric/Development_bolyun/005_dq_run_blk.Notebook/Resources/builtin"
SILVER_BUILTIN = ROOT / "fabric/Development_bolyun/006_silver_load_blk.Notebook/Resources/builtin"
sys.path.insert(0, str(DQ_BUILTIN))  # common, semantic

try:
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import DataFrameWriter, SparkSession

    def _load(alias, directory):
        spec = importlib.util.spec_from_file_location(
            alias, directory / "__init__.py", submodule_search_locations=[str(directory)])
        sys.modules[alias] = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(sys.modules[alias])

    _load("dq_cache", DQ_BUILTIN / "dq")
    _load("silver_cache", SILVER_BUILTIN / "silver_load")
    dq_config = importlib.import_module("dq_cache.dq_config")
    dq_runner = importlib.import_module("dq_cache.dq_runner")
    dq_orchestrator = importlib.import_module("dq_cache.dq_orchestrator")
    dq_repository = importlib.import_module("dq_cache.dq_repository")
    silver_config = importlib.import_module("silver_cache.silver_config")
    silver_loader = importlib.import_module("silver_cache.silver_loader")
    _HAS_DELTA = True
except ImportError:
    _HAS_DELTA = False

DQ_RUN_ID = "11111111-2222-3333-4444-555555555555"
FILE_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
BATCH_ID = "batch-1"
SCHEMA_ID = "schema-1"
NAMES = ["email", "amount"]
SCHEMA = [{"column_position": i, "column_name": n} for i, n in enumerate(NAMES, 1)]
BRONZE = "bronze.bronze_file_" + FILE_ID.replace("-", "")
CANDIDATE = "spark_catalog.candidate.candidate_file_" + FILE_ID.replace("-", "")

# (email, amount); an email that cannot be repaired quarantines its row.
MIXED = [("a@example.com", "1"), (" b@example.com ", "2"), ("bad@@x", "3"), (None, None),
         ("also bad", "x"), ("c@example.com", "4")]
CLEAN = [("a@example.com", "1"), ("b@example.com", "2")]
ALL_QUARANTINE = [("bad@@x", "1"), ("also bad", "2")]
ALL_BLANK = [(None, None), ("  ", "")]


@unittest.skipUnless(_HAS_DELTA, "pyspark와 delta-spark가 필요하다")
class CachePublishTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        active = SparkSession.getActiveSession()
        if active is not None:
            active.stop()
        cls.directory = tempfile.mkdtemp(prefix="dq-cache-")
        builder = (
            # Up to 8 task attempts: Windows can fail to open a Python worker socket.
            SparkSession.builder.master("local[2,8]").appName("dq-cache-publish")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.warehouse.dir", Path(cls.directory).as_uri())
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.databricks.delta.snapshotPartitions", "2")
            # One input file per partition, so single cache partitions can be dropped.
            .config("spark.sql.files.maxPartitionBytes", "1024")
            .config("spark.ui.enabled", "false")
        )
        cls.spark = configure_spark_with_delta_pip(builder).getOrCreate()
        cls.patches = [
            mock.patch.multiple(
                dq_config,
                # Two-part names: open-source DeltaTable.forName does not parse a catalog.
                DQ_RUN_HISTORY_TABLE="meta.dq_run_history",
                DQ_CHECK_RESULT_TABLE="meta.dq_check_result",
                DQ_SEMANTIC_DETAIL_TABLE="meta.dq_semantic_detail",
                CANDIDATE_LAKEHOUSE_NAME="spark_catalog",
                QUARANTINE_TABLE="spark_catalog.quarantine.dq_quarantine",
            ),
            mock.patch.multiple(
                silver_config,
                DQ_RUN_HISTORY_TABLE="meta.dq_run_history",
                SILVER_LOAD_HISTORY_TABLE="meta.silver_load_history",
                FILE_SCHEMA_MAPPING_TABLE="meta.file_schema_mapping",
                CANDIDATE_LAKEHOUSE_NAME="spark_catalog",
                QUARANTINE_TABLE="spark_catalog.quarantine.dq_quarantine",
                SILVER_LAKEHOUSE_NAME="spark_catalog",
                SILVER_SCHEMA="silver",
            ),
        ]
        for patch in cls.patches:
            patch.start()

    @classmethod
    def tearDownClass(cls):
        for patch in cls.patches:
            patch.stop()
        cls.spark.stop()
        shutil.rmtree(cls.directory, ignore_errors=True)

    def setUp(self):
        self.spark.catalog.clearCache()
        for schema in ("meta", "candidate", "quarantine", "silver", "bronze"):
            self.spark.sql(f"DROP DATABASE IF EXISTS {schema} CASCADE")
        for schema in ("meta", "silver", "bronze"):
            self.spark.sql(f"CREATE DATABASE {schema}")

    # -- helpers -------------------------------------------------------------

    def write_bronze(self, rows, mode="overwrite", prefix="r"):
        columns = NAMES + ["__maps_meta_record_id", "__maps_meta_file_id",
                           "__maps_meta_batch_id"]
        data = [(*row, f"{prefix}{i}", FILE_ID, BATCH_ID) for i, row in enumerate(rows)]
        frame = self.spark.createDataFrame(data, ", ".join(f"{c} string" for c in columns))
        frame.repartition(3).write.format("delta").mode(mode).saveAsTable(BRONZE)

    def run_dq(self, attempt_no=1, bronze_df=None):
        if bronze_df is None:
            bronze_df, _ = dq_repository.read_pinned_table(self.spark, BRONZE)
        inference = [
            {
                "schema_id": SCHEMA_ID, "column_position": i, "column_name": n,
                "inference_status": "SUCCESS",
                "inferred_data_type": "INTEGER" if n == "amount" else "STRING",
                **({"semantic_type": "EMAIL", "semantic_status": "CONFIRMED"}
                   if n == "email" else {}),
            }
            for i, n in enumerate(NAMES, 1)
        ]
        with contextlib.redirect_stdout(io.StringIO()):
            return dq_orchestrator.run_file_dq(
                spark=self.spark, bronze_df=bronze_df, pipeline_run_id="p",
                dq_run_id=DQ_RUN_ID, attempt_no=attempt_no, file_id=FILE_ID,
                batch_id=BATCH_ID, schema_id=SCHEMA_ID, schema_columns=SCHEMA,
                inference_rows=inference)

    def silver_load(self):
        with contextlib.redirect_stdout(io.StringIO()):
            return silver_loader.load_file_to_silver(
                self.spark, pipeline_run_id="p", batch_id=BATCH_ID, file_id=FILE_ID)

    def history(self, attempt_no):
        return self.spark.table(dq_config.DQ_RUN_HISTORY_TABLE).where(
            f"attempt_no = {attempt_no}").collect()[0]

    def ids(self, frame, column="__maps_meta_record_id"):
        return sorted(row[0] for row in frame.select(column).collect())

    def candidate_at(self, version):
        return self.spark.sql(f"SELECT * FROM {CANDIDATE} VERSION AS OF {version}")

    def quarantined(self, attempt_no):
        return self.spark.table(dq_config.QUARANTINE_TABLE).where(f"attempt_no = {attempt_no}")

    def commits(self, table):
        if not self.spark.catalog.tableExists(table):
            return []
        return self.spark.sql(f"DESCRIBE HISTORY {table}").collect()

    def tables(self, schema):
        return sorted(row["tableName"]
                      for row in self.spark.sql(f"SHOW TABLES IN {schema}").collect())

    def cached_rdds(self):
        """Persisted RDDs of DataFrame caches; Delta keeps its own table-state RDDs."""
        return {
            rdd_id: rdd
            for rdd_id, rdd in dict(self.spark.sparkContext._jsc.getPersistentRDDs()).items()
            if not str(rdd.name()).startswith("Delta Table State")
        }

    def assert_nothing_cached(self):
        self.assertEqual(self.cached_rdds(), {})
        self.assertTrue(self.spark._jsparkSession.sharedState().cacheManager().isEmpty())

    def drop_cache_blocks(self, keep_every=2):
        """Remove part of the cached partitions, as a lost executor would."""
        jvm = self.spark.sparkContext._jvm
        manager = jvm.org.apache.spark.SparkEnv.get().blockManager()
        dropped = total = 0
        for rdd_id, rdd in self.cached_rdds().items():
            partitions = rdd.rdd().getNumPartitions()
            total += partitions
            for index in range(0, partitions, keep_every):
                manager.removeBlock(
                    jvm.org.apache.spark.storage.RDDBlockId(int(rdd_id), index), True)
                dropped += 1
        return dropped, total

    @contextlib.contextmanager
    def count_udf_calls(self):
        calls = self.spark.sparkContext.accumulator(0)
        build = dq_runner.build_dq_worker_functions

        def counting(rule_ids):
            cleanse, issues = build(rule_ids)

            def counted_cleanse(value):
                calls.add(1)
                return cleanse(value)

            return counted_cleanse, issues

        with mock.patch.object(dq_runner, "build_dq_worker_functions", counting):
            yield calls

    @contextlib.contextmanager
    def failing_write(self, table):
        real = DataFrameWriter.saveAsTable

        def save(writer, name, *args, **kwargs):
            if name == table:
                raise RuntimeError("injected write failure")
            return real(writer, name, *args, **kwargs)

        with mock.patch.object(DataFrameWriter, "saveAsTable", save):
            yield

    @contextlib.contextmanager
    def failing_finalize(self, also_failed_state=False):
        real = dq_orchestrator.upsert_run_history

        def upsert(spark, record):
            published = record["publish_status"] == dq_config.CANDIDATE_PUBLISHED
            if published or (also_failed_state and record["run_status"] == "FAILED"):
                raise RuntimeError("injected history failure")
            return real(spark, record)

        with mock.patch.object(dq_orchestrator, "upsert_run_history", upsert):
            yield

    def assert_published(self, result, attempt_no, candidate_ids, quarantine_ids, blank):
        history = self.history(attempt_no)
        self.assertEqual(
            (history["run_status"], history["publish_status"]),
            ("SUCCEEDED", dq_config.CANDIDATE_PUBLISHED))
        counts = {
            "input_row_count": len(candidate_ids) + len(quarantine_ids) + blank,
            "candidate_row_count": len(candidate_ids),
            "quarantine_row_count": len(quarantine_ids),
            "excluded_blank_row_count": blank,
        }
        self.assertEqual(result["counts"], counts)
        self.assertEqual({name: history[name] for name in counts}, counts)
        version = history["candidate_delta_version"]
        tokens = {c["version"]: c["userMetadata"] for c in self.commits(CANDIDATE)}
        self.assertEqual(tokens[version], f"maps-dq-candidate:{DQ_RUN_ID}:{attempt_no}")
        published = self.candidate_at(version)
        self.assertEqual(published.columns, NAMES + [
            "__maps_meta_record_id", "__maps_meta_file_id", "__maps_meta_batch_id",
            "__maps_dq_run_id", "__maps_dq_warning_codes"])
        self.assertEqual(self.ids(published), candidate_ids)
        self.assertEqual(self.ids(self.quarantined(attempt_no), "record_id"), quarantine_ids)
        failed = self.spark.table(dq_config.DQ_SEMANTIC_DETAIL_TABLE).where(
            f"attempt_no = {attempt_no} AND final_result = 'FAIL'") \
            if self.spark.catalog.tableExists(dq_config.DQ_SEMANTIC_DETAIL_TABLE) else None
        self.assertEqual(self.ids(failed.distinct(), "record_id") if failed else [],
                         quarantine_ids)

    # -- input shapes --------------------------------------------------------

    def check_input(self, rows, candidate_ids, quarantine_ids, blank):
        self.write_bronze(rows)
        result = self.run_dq()
        self.assert_published(result, 1, candidate_ids, quarantine_ids, blank)
        # No staging table: candidate holds exactly the published table.
        self.assertEqual(self.tables("candidate"), [CANDIDATE.split(".")[-1]])
        self.assertEqual(len(self.commits(CANDIDATE)), 1)
        self.assert_nothing_cached()
        loaded = self.silver_load()
        self.assertEqual((loaded["status"], loaded["loaded_row_count"]),
                         ("LOADED", len(candidate_ids)))
        silver = self.spark.table(silver_config.silver_table_identifier(FILE_ID))
        version = self.history(1)["candidate_delta_version"]
        self.assertEqual(sorted(map(tuple, silver.collect()), key=repr),
                         sorted(map(tuple, self.candidate_at(version).collect()), key=repr))

    def test_clean_file(self):
        self.check_input(CLEAN, ["r0", "r1"], [], 0)

    def test_partial_quarantine_with_blank_rows(self):
        self.check_input(MIXED, ["r0", "r1", "r5"], ["r2", "r4"], 1)

    def test_every_row_quarantined(self):
        self.check_input(ALL_QUARANTINE, [], ["r0", "r1"], 0)

    def test_every_row_blank(self):
        self.check_input(ALL_BLANK, [], [], 2)

    # -- one evaluation ------------------------------------------------------

    def test_rules_run_once_per_value_and_outputs_read_the_cache(self):
        self.write_bronze(MIXED)
        plans = {}
        save_details = dq_orchestrator.save_semantic_details

        def capture(spark, details, **kwargs):
            plans["details"] = details._jdf.queryExecution().executedPlan().toString()
            return save_details(spark, details, **kwargs)

        with self.count_udf_calls() as calls, \
                mock.patch.object(dq_orchestrator, "save_semantic_details", capture):
            self.run_dq()
        self.assertEqual(calls.value, len(MIXED) * len(NAMES))
        self.assertIn("InMemoryTableScan", plans["details"])

    def test_lost_cache_blocks_are_recomputed_from_the_pinned_version(self):
        self.write_bronze(MIXED)
        save_check = dq_orchestrator.save_check_results
        observed = {}

        def lose_cache(spark, *args, **kwargs):
            save_check(spark, *args, **kwargs)
            # Another load replaces Bronze, then part of the cache is lost.
            self.write_bronze([("changed@@", "9")] * 9, prefix="new")
            observed["blocks"] = self.drop_cache_blocks()
            observed["before"] = observed["calls"].value

        with self.count_udf_calls() as calls, \
                mock.patch.object(dq_orchestrator, "save_check_results", lose_cache):
            observed["calls"] = calls
            result = self.run_dq()
        self.assertGreater(observed["blocks"][0], 0)
        self.assertGreater(calls.value, observed["before"], "nothing was recomputed")
        self.assert_published(result, 1, ["r0", "r1", "r5"], ["r2", "r4"], 1)
        values = {r["__maps_meta_record_id"]: (r["email"], r["amount"])
                  for r in self.candidate_at(self.history(1)["candidate_delta_version"]).collect()}
        self.assertEqual(values, {"r0": ("a@example.com", "1"), "r1": ("b@example.com", "2"),
                                  "r5": ("c@example.com", "4")})
        self.assert_nothing_cached()

    def test_pinned_frame_ignores_later_versions_and_a_plain_one_does_not(self):
        self.write_bronze(CLEAN)
        plain = self.spark.table(BRONZE)
        pinned, version = dq_repository.read_pinned_table(self.spark, BRONZE)
        self.assertEqual(version, 0)
        self.write_bronze(CLEAN, mode="append", prefix="later")
        self.assertEqual((plain.count(), pinned.count()), (4, 2))

    # -- failures and retries ------------------------------------------------

    def fail_then_retry(self, failure, failed_stage, publish_status="PUBLISH_INCOMPLETE"):
        """A published first attempt, a failing second one and a recovering third one."""
        self.write_bronze(CLEAN)
        self.run_dq()
        self.silver_load()
        silver = silver_config.silver_table_identifier(FILE_ID)
        silver_commits = len(self.commits(silver))
        self.write_bronze(MIXED)

        with failure, self.assertRaisesRegex(RuntimeError, "injected"):
            self.run_dq(attempt_no=2)
        failed = self.history(2)
        self.assertEqual((failed["failed_stage"], failed["publish_status"]),
                         (failed_stage, publish_status))
        self.assertNotEqual(failed["run_status"], "SUCCEEDED")
        self.assert_nothing_cached()
        # Neither the unfinished attempt nor the older success may be loaded.
        with self.assertRaises(silver_loader.CandidateNotReadyError):
            self.silver_load()
        quarantine = importlib.import_module("dq_cache.dq_quarantine")
        with self.assertRaises(RuntimeError):
            quarantine.current_quarantine(self.spark, FILE_ID, BATCH_ID)
        self.assertEqual(len(self.commits(silver)), silver_commits)

        with self.count_udf_calls() as calls:
            result = self.run_dq(attempt_no=3)
        # Recomputed from Bronze, not taken over from the failed attempt.
        self.assertEqual(calls.value, len(MIXED) * len(NAMES))
        self.assert_published(result, 3, ["r0", "r1", "r5"], ["r2", "r4"], 1)
        self.assert_nothing_cached()
        loaded = self.silver_load()
        self.assertEqual((loaded["status"], loaded["loaded_row_count"]), ("LOADED", 3))
        self.assertEqual(self.ids(self.spark.table(silver)), ["r0", "r1", "r5"])

    def test_candidate_write_failure_after_quarantine(self):
        self.fail_then_retry(self.failing_write(CANDIDATE), "CANDIDATE_PUBLISH")
        self.assertEqual(self.quarantined(2).count(), 2)  # left behind, never published

    def test_publish_failure_after_candidate_write(self):
        self.fail_then_retry(self.failing_finalize(), "HISTORY_FINALIZE")
        tokens = [c["userMetadata"] for c in self.commits(CANDIDATE)]
        self.assertIn(f"maps-dq-candidate:{DQ_RUN_ID}:2", tokens)  # written, not published

    def test_history_unavailable_leaves_the_attempt_publishing(self):
        self.write_bronze(CLEAN)
        with self.failing_finalize(also_failed_state=True), \
                self.assertRaisesRegex(RuntimeError, "injected"):
            self.run_dq()
        left = self.history(1)
        self.assertEqual((left["run_status"], left["publish_status"]),
                         ("RUNNING", dq_config.PUBLISHING))
        with self.assertRaises(silver_loader.CandidateNotReadyError):
            self.silver_load()
        self.assert_nothing_cached()

    def test_quarantine_write_failure(self):
        self.fail_then_retry(
            self.failing_write(dq_config.QUARANTINE_TABLE), "QUARANTINE_PUBLISH")

    def test_verification_failure(self):
        self.fail_then_retry(
            mock.patch.object(dq_orchestrator, "_verify_quarantine",
                              side_effect=RuntimeError("injected mismatch")),
            "PUBLISH_VALIDATION")

    def test_detail_write_failure_publishes_nothing(self):
        self.fail_then_retry(
            self.failing_write(dq_config.DQ_SEMANTIC_DETAIL_TABLE),
            "SEMANTIC_DETAIL_SAVE", publish_status="NOT_PUBLISHED")

    def test_cache_is_released_when_the_evaluation_fails(self):
        self.write_bronze(CLEAN)
        self.write_bronze(CLEAN, mode="append")  # repeated record IDs
        with self.assertRaisesRegex(ValueError, "must be present and unique"):
            self.run_dq()
        self.assertEqual(self.history(1)["failed_stage"], "TECHNICAL_DQ")
        self.assertEqual(self.tables("candidate") if self.spark.catalog.databaseExists(
            "candidate") else [], [])
        self.assert_nothing_cached()

    def test_cache_release_failure_does_not_change_the_outcome(self):
        self.write_bronze(CLEAN)
        frame_class = type(self.spark.range(1))
        with mock.patch.object(frame_class, "unpersist", side_effect=OSError("gone")):
            result = self.run_dq()
        self.assert_published(result, 1, ["r0", "r1"], [], 0)

    # -- concurrency ---------------------------------------------------------

    def test_concurrent_attempts_keep_their_own_commit_and_cache(self):
        self.write_bronze(MIXED)
        self.run_dq()  # create every shared table first
        both_written = threading.Barrier(2, timeout=600)
        first_written = threading.Event()
        find = dq_orchestrator.find_commit_version
        write_quarantine = dq_orchestrator.write_quarantine
        cached = []

        def ordered_quarantine(spark, *args, **kwargs):
            write_quarantine(spark, *args, **kwargs)
            both_written.wait()  # both evaluations are cached at this point
            cached.append(len(self.cached_rdds()))
            # Candidate overwrites of one table cannot commit at the same moment.
            if kwargs["attempt_no"] == 3:
                first_written.wait(timeout=600)

        def find_after_both(spark, table, token):
            if token.endswith(":2"):
                first_written.set()
            both_written.wait()  # the later commit exists before either looks up its own
            return find(spark, table, token)

        outcomes = {}

        def attempt(number):
            try:
                outcomes[number] = self.run_dq(attempt_no=number)
            except Exception as exc:
                outcomes[number] = exc
                both_written.abort()
                first_written.set()

        with mock.patch.object(dq_orchestrator, "write_quarantine", ordered_quarantine), \
                mock.patch.object(dq_orchestrator, "find_commit_version", find_after_both):
            threads = [threading.Thread(target=attempt, args=(n,)) for n in (2, 3)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        for number in (2, 3):
            self.assertNotIsInstance(outcomes[number], Exception, outcomes[number])
        self.assertEqual(cached, [2, 2])
        versions = {n: self.history(n)["candidate_delta_version"] for n in (2, 3)}
        self.assertLess(versions[2], versions[3])
        for number in (2, 3):
            self.assert_published(
                outcomes[number], number, ["r0", "r1", "r5"], ["r2", "r4"], 1)
        self.assert_nothing_cached()


if __name__ == "__main__":
    unittest.main()
