"""Mapping run -> candidate/Quarantine, then Gold load of one named run, on a local Spark.

REAL: the transforms, validations, gates, reconciliation, run selection and Gold load control flow,
executed by local Spark. FAKE: table storage. The five Delta write primitives of
``mapping_repository`` are replaced by an in-memory store that imitates them (insert-missing,
update-all/insert-all MERGE), and Silver, SQL approval and the release package are synthetic.
So Delta MERGE, constraints, schema evolution, concurrency and Fabric itself are NOT verified here.
"""
import contextlib
import copy
import json
import os
import sys
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import (BooleanType, DateType, DoubleType, IntegerType, LongType, StringType,
                                   StructField, StructType, TimestampType)
except ImportError:  # pragma: no cover
    SparkSession = None

if SparkSession is not None:
    import test_mapping_run as fixtures

    fixtures.stub_delta()
    from data_pipeline.mapping_run import gold_load
    from data_pipeline.mapping_run import mapping_config as config
    from data_pipeline.mapping_run import mapping_errors as errors
    from data_pipeline.mapping_run import mapping_pipeline as pipeline_module
    from data_pipeline.mapping_run import mapping_plan as planning
    from data_pipeline.mapping_run import mapping_repository as repository

    TYPES = {"string": StringType(), "int": IntegerType(), "bigint": LongType(), "double": DoubleType(),
             "boolean": BooleanType(), "date": DateType(), "timestamp": TimestampType()}

CUSTOMER = "LH_MAPS_GOLD__dbo.customer"
INTERACTION = "LH_MAPS_GOLD__dbo.interaction"
CUSTOMER_CANDIDATE = "LH_MAPS_GOLD__candidate.mapping_customer"
INTERACTION_CANDIDATE = "LH_MAPS_GOLD__candidate.mapping_interaction"

# (record id, cust_no, recv_no, recv_at, name)
ROWS = [
    ("r1", "c1", "n1", "20260101", "Al"),
    ("r2", "c2", "n2", "not-a-date", "Bo"),     # interaction blocked
    ("r3", None, "n3", "20260103", "Cy"),       # both blocked
    ("r4", "c4", "n4", "20260104", "Dorothy"),  # customer name too long: WARNED, still a candidate
    ("r5", "c5", "n5", "20260105", "Ed"),       # duplicated customer key: parent blocked,
    ("r6", "c5", "n6", "20260106", "Ed"),       # so the child foreign key is unresolved
]


def literal_frame(spark, rows, schema):
    """A DataFrame built from literals, so the JVM does all the work (no slow local Python workers)."""
    def column(field, value):
        return F.lit(value).cast(field.dataType).alias(field.name)

    if not rows:
        return spark.range(0).select(*[column(f, None) for f in schema.fields])
    structs = [F.struct(*[column(f, v) for f, v in zip(schema.fields, row)]) for row in rows]
    return spark.range(1).select(F.inline(F.array(*structs)))


class Store:
    """In-memory stand-in for the Lakehouse tables and the Delta write primitives."""

    def __init__(self, spark):
        self.real = spark
        self.tables = {}
        self.writes = []
        self.fail = {}  # (operation, table) -> exception raised once
        self.commits = {}  # table -> [(commit, rows after it)]
        self.tag = None
        self.catalog = self
        self.conf = spark.conf

    # --- the parts of SparkSession the code reads through
    def tableExists(self, name):
        return name in self.tables

    def table(self, name):
        entry = self.tables[name]
        return literal_frame(self.real, [[row.get(f.name) for f in entry["schema"].fields]
                                         for row in entry["rows"]], entry["schema"])

    def createDataFrame(self, data, schema):
        return literal_frame(self.real, [[row.get(f.name) for f in schema.fields] for row in data], schema)

    # --- helpers
    def rows(self, name):
        return self.tables.get(name, {"rows": []})["rows"]

    def _record(self, operation, table):
        if (operation, table) in self.fail:
            raise self.fail.pop((operation, table))
        self.writes.append((operation, table))

    def inject(self, operation, table, error=None):
        self.fail[(operation, table)] = error or RuntimeError("injected failure")

    def commit(self, table, operation, parameters=None):
        log = self.commits.setdefault(table, [])
        log.append(({"version": len(log), "operation": operation, "operationParameters": parameters or {},
                     "userMetadata": self.tag}, copy.deepcopy(self.rows(table))))

    @contextlib.contextmanager
    def commit_tag(self, spark, tag):
        previous, self.tag = self.tag, tag
        try:
            yield
        finally:
            self.tag = previous

    def history(self, spark, table):
        return [dict(commit) for commit, _ in self.commits[table]]

    def restore(self, spark, table, version):
        self._record("restore", table)
        self.tables[table]["rows"] = copy.deepcopy(self.commits[table][version][1])
        self.commit(table, "RESTORE", {"version": str(version)})

    def create(self, name, schema, rows=()):
        self.tables[name] = {"schema": schema, "rows": [dict(r) for r in rows]}
        self.commit(name, "CREATE TABLE")

    # --- replacements for mapping_repository primitives
    def upsert(self, spark, row, schema, table, keys):
        self._record("upsert", table)
        if table not in self.tables:
            self.create(table, schema)
        new = {f.name: row.get(f.name) for f in schema.fields}
        kept = [r for r in self.rows(table) if any(r[k] != new[k] for k in keys)]
        self.tables[table]["rows"] = kept + [new]

    def append(self, spark, frame, table):
        self._record("append", table)
        if table not in self.tables:
            self.create(table, frame.schema)
        self.tables[table]["rows"] += [r.asDict(recursive=True) for r in frame.collect()]

    def ensure_table(self, spark, table, columns):
        self._record("ensure_table", table)
        if table not in self.tables:
            self.create(table, StructType([StructField(n, TYPES[t], nullable) for n, t, nullable in columns]))
            return
        entry = self.tables[table]
        present = {f.name.casefold() for f in entry["schema"].fields}
        entry["schema"] = StructType(entry["schema"].fields + [
            StructField(n, TYPES[t], True) for n, t, _ in columns if n.casefold() not in present])

    def insert_missing(self, spark, frame, table, keys, *, scope=None):
        rows = [r.asDict(recursive=True) for r in frame.collect()]
        if any(row[key] != value for row in rows for key, value in (scope or {}).items()):
            raise AssertionError("write rows do not match their Delta scope")
        self._record("insert_missing", table)
        if table not in self.tables:
            self.create(table, frame.schema)
        present = {tuple(r[k] for k in keys) for r in self.rows(table)}
        self.tables[table]["rows"] += [r for r in rows if tuple(r[k] for k in keys) not in present]
        self.commit(table, "MERGE")

    def merge(self, spark, frame, table, pk):
        rows = [r.asDict(recursive=True) for r in frame.collect()]
        self._record("merge", table)
        target = self.tables[table]["rows"]
        for row in rows:
            matched = [t for t in target if all(t[k] == row[k] for k in pk)]
            for item in matched:
                item.update(row)  # whenMatchedUpdateAll
            if not matched:
                target.append(dict(row))
        self.commit(table, "MERGE")


class Provider:
    mode = None

    def __init__(self, sha):
        self.mode = config.EXECUTION_MODE_PRODUCTION
        self.sha = sha
        self.calls = 0
        self.revoke_from_call = None

    def get_release_authorization(self, request):
        self.calls += 1
        revoked = self.revoke_from_call is not None and self.calls >= self.revoke_from_call
        return fixtures.authorization(package_sha256=self.sha,
                                      release_status="REVOKED" if revoked else "ACTIVE")


class Reader:
    def __init__(self, text):
        self.text = text

    def read_text(self, uri):
        return self.text


class TypeProfiles:
    def get_profile_sha256(self, *_):
        return "profile-1"


def make_package():
    package = fixtures.make_package()
    package["mapping_plan"]["validations"].append(
        {"target": "customer.customer_name", "rule": "max_length", "args": {"max": 4}, "on_fail": "WARN"})
    return package


@unittest.skipIf(SparkSession is None, "pyspark is not installed")
class SplitTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        # Local Windows sometimes fails the very first listen() ("Bad address: listen"); retry.
        for attempt in range(5):
            try:
                cls.spark = (SparkSession.builder.master("local[1]").appName("mapping-gold-split")
                             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
                             .config("spark.driver.host", "127.0.0.1")
                             .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate())
                return
            except Exception:  # noqa: BLE001
                if attempt == 4:
                    raise

    def retry_local_sockets(self):
        """The same Windows socket failure hits collect(), which is read-only and safe to repeat."""
        frame_class = type(self.spark.range(0))
        original = frame_class.collect

        def collect(frame):
            for attempt in range(6):
                try:
                    return original(frame)
                except Exception as exc:  # noqa: BLE001
                    socket_errors = ("Bad address", "CANNOT_OPEN_SOCKET", "sockfile")
                    if attempt == 5 or not any(mark in str(exc) for mark in socket_errors):
                        raise

        patcher = mock.patch.object(frame_class, "collect", collect)
        patcher.start()
        self.addCleanup(patcher.stop)

    def setUp(self):
        self.retry_local_sockets()
        self.store = Store(self.spark)
        for name, fake in (("_upsert", self.store.upsert), ("_append_or_create", self.store.append),
                           ("ensure_table", self.store.ensure_table),
                           ("insert_missing", self.store.insert_missing),
                           ("merge_into_gold", self.store.merge), ("commit_tag", self.store.commit_tag),
                           ("table_history", self.store.history), ("restore_table", self.store.restore)):
            patcher = mock.patch.object(repository, name, fake)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.use_package(make_package())

    def use_package(self, package):
        self.text = json.dumps(package)
        self.sha = planning.sha256_text(self.text)
        self.provider = Provider(self.sha)

    # --- the two buttons
    def map_run(self, rows=ROWS, key="key-1", project_columns=False):
        columns = ["__maps_meta_record_id", "cust_no", "recv_no", "recv_at", "name",
                   "__maps_meta_file_id", "__maps_meta_batch_id", "__maps_dq_run_id"]
        silver = literal_frame(self.spark, [(*row, "in-001", "batch-001", "dq-001") for row in rows],
                               StructType([StructField(c, StringType()) for c in columns]))
        schema_columns = ("cust_no", "recv_no", "recv_at", "name")
        if project_columns:
            silver = silver.withColumn("unmapped_note", F.concat(F.lit("original-"), F.col(config.RECORD_ID_COLUMN)))
            schema_columns += ("unmapped_note",)
        flow = pipeline_module.MappingExecutionPipeline(
            self.store, authorization_provider=self.provider,
            snapshot_catalog=fixtures.FakeSnapshots(fixtures.snapshot(row_count=len(rows))),
            schema_catalog=fixtures.FakeSchemas(fixtures.schema(
                column_names=schema_columns)),
            dq_catalog=fixtures.FakeDq(fixtures.dq_run()), type_profile_catalog=TypeProfiles(),
            package_reader=Reader(self.text), project_silver_columns=project_columns)
        with mock.patch.object(pipeline_module, "read_snapshot", return_value=silver):
            return flow.run(self.request(key), pipeline_run_id="pl-map")

    def load(self, run_id, key="key-1", request=None):
        loader = gold_load.GoldLoadPipeline(self.store, authorization_provider=self.provider,
                                            package_reader=Reader(self.text))
        return loader.run(request or self.request(key), run_id, pipeline_run_id="pl-gold")

    @staticmethod
    def request(key):
        return dict(fixtures.REQUEST, idempotency_key=key)

    def keys(self, table, column):
        return sorted(r[column] for r in self.store.rows(table))

    def gold_writes(self):
        return [w for w in self.store.writes
                if w[1] in (CUSTOMER, INTERACTION, config.GOLD_LINEAGE_TABLE)]

    def assert_rejected(self, code, run_id, **kwargs):
        before = list(self.store.writes)
        with self.assertRaises(errors.MappingError) as caught:
            self.load(run_id, **kwargs)
        self.assertEqual(caught.exception.code, code)
        return self.store.writes[len(before):]


class MappingOnlyTests(SplitTestCase):
    def test_projected_silver_keeps_unmapped_fields_on_quarantined_records(self):
        result = self.map_run(project_columns=True)
        self.assertEqual(result["status"], config.STATUS_CANDIDATE_READY_WITH_QUARANTINE)
        quarantine = self.store.rows(config.GOLD_QUARANTINE_TABLE)
        self.assertEqual(len(quarantine), 7)
        for row in quarantine:
            payload = json.loads(row["source_row_json"])
            self.assertEqual(payload["unmapped_note"], "original-" + row["source_record_id"])

    def test_mapping_stores_candidates_and_quarantine_and_never_touches_gold(self):
        result = self.map_run()
        self.assertEqual(result["status"], config.STATUS_CANDIDATE_READY_WITH_QUARANTINE)
        self.assertEqual(self.gold_writes(), [])
        self.assertNotIn(CUSTOMER, self.store.tables)
        self.assertNotIn(INTERACTION, self.store.tables)
        self.assertEqual(self.keys(CUSTOMER_CANDIDATE, "source_record_id"), ["r1", "r2", "r4"])
        # Parents come from this run's candidates, since Gold does not exist yet.
        self.assertEqual(self.keys(INTERACTION_CANDIDATE, "source_record_id"), ["r1", "r4"])
        dispositions = {r["source_record_id"]: r["disposition"] for r in self.store.rows(CUSTOMER_CANDIDATE)}
        self.assertEqual(dispositions, {"r1": "PASSED", "r2": "PASSED", "r4": "WARNED"})
        quarantined = sorted((r["target_table"], r["source_record_id"])
                             for r in self.store.rows(config.GOLD_QUARANTINE_TABLE))
        self.assertEqual(quarantined, [("customer", "r3"), ("customer", "r5"), ("customer", "r6"),
                                       ("interaction", "r2"), ("interaction", "r3"),
                                       ("interaction", "r5"), ("interaction", "r6")])
        for table in (CUSTOMER_CANDIDATE, INTERACTION_CANDIDATE, config.GOLD_QUARANTINE_TABLE):
            self.assertEqual({r["mapping_run_id"] for r in self.store.rows(table)}, {result["mapping_run_id"]})
        self.assertEqual({r["package_sha256"] for r in self.store.rows(CUSTOMER_CANDIDATE)}, {self.sha})
        run = self.store.rows(config.MAPPING_RUN_TABLE)[0]
        self.assertEqual((run["status"], run["gold_write_count"], run["quarantine_count"]),
                         (config.STATUS_CANDIDATE_READY_WITH_QUARANTINE, None, 7))
        self.assertEqual(json.loads(run["details_json"])["candidate_write_count"], 5)
        stages = {r["stage_name"] for r in self.store.rows(config.MAPPING_STAGE_EVENT_TABLE)}
        self.assertIn(config.STAGE_CANDIDATE_WRITE, stages)
        self.assertFalse(stages & {config.STAGE_GOLD_WRITE, config.STAGE_LINEAGE_WRITE})

    def test_re_sending_a_mapping_request_writes_nothing(self):
        first = self.map_run()
        before = len(self.store.writes)
        again = self.map_run()
        self.assertEqual((again["status"], again["mapping_run_id"], again["candidate_write_count"]),
                         ("ALREADY_COMPLETED", first["mapping_run_id"], 5))
        self.assertEqual(len(self.store.writes), before)

    def test_a_failed_candidate_write_leaves_the_run_not_loadable(self):
        self.store.inject("insert_missing", INTERACTION_CANDIDATE)
        with self.assertRaises(errors.WriteError) as caught:
            self.map_run()
        self.assertEqual(caught.exception.code, errors.CANDIDATE_WRITE_FAILED)
        run = self.store.rows(config.MAPPING_RUN_TABLE)[0]
        self.assertEqual(run["status"], config.STATUS_FAILED)
        self.assertEqual(self.assert_rejected(errors.MAPPING_RUN_NOT_LOADABLE, run["mapping_run_id"]), [])

    def test_candidate_type_conflict_stops_before_any_candidate_write(self):
        self.store.create(CUSTOMER_CANDIDATE, StructType([StructField("customer_id", IntegerType())]))
        with self.assertRaises(errors.PlanError) as caught:
            self.map_run()
        self.assertEqual(caught.exception.code, errors.CANDIDATE_TABLE_SCHEMA_MISMATCH)
        self.assertEqual([w for w in self.store.writes if w[1] == CUSTOMER_CANDIDATE], [])


class GoldLoadTests(SplitTestCase):
    def test_creates_gold_and_loads_only_the_named_runs_candidates(self):
        first = self.map_run()
        other = self.map_run(rows=[("x1", "z1", "m1", "20260201", "Zed")], key="key-2")
        result = self.load(first["mapping_run_id"])
        self.assertEqual((result["status"], result["gold_write_count"]), (config.STATUS_GOLD_LOADED, 5))
        self.assertEqual(self.keys(CUSTOMER, "customer_id"), ["c1", "c2", "c4"])
        self.assertEqual(self.keys(INTERACTION, "interaction_id"), ["n1", "n4"])
        self.assertEqual({f.name: f.nullable for f in self.store.tables[CUSTOMER]["schema"].fields},
                         {"customer_id": False, "customer_name": True})
        lineage = self.store.rows(config.GOLD_LINEAGE_TABLE)
        self.assertEqual(len(lineage), 5)
        self.assertEqual({r["mapping_run_id"] for r in lineage}, {first["mapping_run_id"]})
        self.assertNotEqual(first["mapping_run_id"], other["mapping_run_id"])
        history = self.store.rows(config.GOLD_LOAD_RUN_TABLE)[0]
        self.assertEqual((history["status"], history["gold_write_count"]), (config.STATUS_GOLD_LOADED, 5))
        mapping = [r for r in self.store.rows(config.MAPPING_RUN_TABLE)
                   if r["mapping_run_id"] == first["mapping_run_id"]][0]
        self.assertEqual(mapping["status"], config.STATUS_CANDIDATE_READY_WITH_QUARANTINE)

    def test_same_request_again_returns_the_completed_load(self):
        run_id = self.map_run()["mapping_run_id"]
        first = self.load(run_id)
        before = len(self.store.writes)
        again = self.load(run_id)
        self.assertEqual((again["status"], again["result_status"], again["gold_load_run_id"]),
                         ("ALREADY_LOADED", config.STATUS_GOLD_LOADED, first["gold_load_run_id"]))
        self.assertEqual(len(self.store.writes), before)

    def test_runs_that_cannot_be_loaded_write_nothing_and_leave_no_history(self):
        run_id = self.map_run()["mapping_run_id"]
        self.assertEqual(self.assert_rejected(errors.MAPPING_RUN_NOT_FOUND, "no-such-run"), [])
        self.assertEqual(self.assert_rejected(errors.REQUEST_INVALID, ""), [])
        self.assertEqual(self.assert_rejected(errors.MAPPING_RUN_REQUEST_MISMATCH, run_id, key="key-2"), [])
        row = self.store.rows(config.MAPPING_RUN_TABLE)[0]
        for status in (config.STATUS_RUNNING, config.STATUS_FAILED, config.STATUS_SUCCEEDED):
            row["status"] = status
            self.assertEqual(self.assert_rejected(errors.MAPPING_RUN_NOT_LOADABLE, run_id), [])
        row["status"] = config.STATUS_CANDIDATE_READY
        row["execution_mode"] = config.EXECUTION_MODE_DEV_FIXTURE
        self.assertEqual(self.assert_rejected(errors.MAPPING_RUN_NOT_LOADABLE, run_id), [])
        self.assertNotIn(config.GOLD_LOAD_RUN_TABLE, self.store.tables)

    def test_refused_approval_is_recorded_and_nothing_reaches_gold(self):
        run_id = self.map_run()["mapping_run_id"]
        self.provider.revoke_from_call = self.provider.calls + 1
        self.assert_rejected(errors.MAPPING_REVOKED, run_id)
        self.assertEqual(self.gold_writes(), [])
        history = self.store.rows(config.GOLD_LOAD_RUN_TABLE)[0]
        self.assertEqual((history["status"], history["error_code"]), (config.STATUS_FAILED, errors.MAPPING_REVOKED))

    def seed_customer(self):
        schema = StructType([StructField("customer_id", StringType()), StructField("customer_name", StringType())])
        before = {"c1": "before", "old": "untouched"}
        self.store.create(CUSTOMER, schema, [{"customer_id": k, "customer_name": v} for k, v in before.items()])
        return before

    def customers(self):
        return {r["customer_id"]: r["customer_name"] for r in self.store.rows(CUSTOMER)}

    def attempt(self, number=0):
        row = sorted(self.store.rows(config.GOLD_LOAD_RUN_TABLE), key=lambda r: r["attempt_no"])[number]
        return row["status"], row["error_code"], json.loads(row["details_json"] or "{}").get("rollback")

    def interrupt(self, run_id):
        """Stop mid-load without any handler running, as a killed session would."""
        self.store.inject("merge", INTERACTION, KeyboardInterrupt())
        with self.assertRaises(KeyboardInterrupt):
            self.load(run_id)

    def assert_nothing_loaded(self, before):
        self.assertEqual(self.customers(), before)
        self.assertEqual(self.store.rows(INTERACTION), [])
        self.assertEqual(self.store.rows(config.GOLD_LINEAGE_TABLE), [])

    def assert_everything_loaded(self):
        self.assertEqual(sorted(self.customers()), ["c1", "c2", "c4", "old"])
        self.assertEqual(self.keys(INTERACTION, "interaction_id"), ["n1", "n4"])
        self.assertEqual(len(self.store.rows(config.GOLD_LINEAGE_TABLE)), 5)

    def test_a_failure_on_a_later_target_restores_every_target(self):
        before = self.seed_customer()
        run_id = self.map_run()["mapping_run_id"]
        self.store.inject("merge", INTERACTION)
        self.assert_rejected(errors.GOLD_WRITE_FAILED, run_id)
        self.assert_nothing_loaded(before)
        self.assertEqual(self.attempt(), (config.STATUS_FAILED, errors.GOLD_WRITE_FAILED, config.ROLLBACK_DONE))
        self.assertEqual(self.load(run_id)["status"], config.STATUS_GOLD_LOADED)
        self.assert_everything_loaded()

    def test_revocation_between_targets_restores_the_first_target(self):
        before = self.seed_customer()
        run_id = self.map_run()["mapping_run_id"]
        # gate, create interaction, merge customer, merge interaction
        self.provider.revoke_from_call = self.provider.calls + 4
        self.assert_rejected(errors.AUTHORIZATION_CHANGED_DURING_RUN, run_id)
        self.assert_nothing_loaded(before)
        self.assertIn(("restore", CUSTOMER), self.store.writes)

    def test_a_failed_lineage_commit_restores_every_target(self):
        before = self.seed_customer()
        run_id = self.map_run()["mapping_run_id"]
        self.store.inject("insert_missing", config.GOLD_LINEAGE_TABLE)
        self.assert_rejected(errors.LINEAGE_WRITE_FAILED, run_id)
        self.assert_nothing_loaded(before)
        self.load(run_id)
        self.assert_everything_loaded()

    def test_an_interrupted_load_is_restored_by_the_next_attempt_first(self):
        self.seed_customer()
        run_id = self.map_run()["mapping_run_id"]
        self.interrupt(run_id)
        self.assertEqual(len(self.customers()), 4)  # partial state is left behind
        self.assertEqual(self.attempt(), (config.STATUS_RUNNING, None, config.ROLLBACK_PENDING))
        mark = len(self.store.writes)
        result = self.load(run_id)
        self.assertEqual((result["status"], result["attempt_no"]), (config.STATUS_GOLD_LOADED, 2))
        writes = [w for w in self.store.writes[mark:] if w[0] in ("restore", "merge")]
        self.assertEqual(writes, [("restore", CUSTOMER), ("merge", CUSTOMER), ("merge", INTERACTION)])
        self.assertEqual(self.attempt(0)[2], config.ROLLBACK_DONE)
        self.assert_everything_loaded()

    def test_a_committed_load_with_unfinished_history_is_confirmed_not_undone(self):
        run_id = self.map_run()["mapping_run_id"]
        self.load(run_id)
        row = self.store.rows(config.GOLD_LOAD_RUN_TABLE)[0]
        details = json.loads(row["details_json"])
        row.update(status=config.STATUS_RUNNING,
                   details_json=json.dumps({**details, "rollback": config.ROLLBACK_PENDING}))
        result = self.load(run_id)
        self.assertEqual((result["status"], result["result_status"]), ("ALREADY_LOADED", config.STATUS_GOLD_LOADED))
        self.assertNotIn("restore", [op for op, _ in self.store.writes])

    def test_a_foreign_commit_blocks_the_rollback_instead_of_being_destroyed(self):
        self.seed_customer()
        run_id = self.map_run()["mapping_run_id"]
        self.interrupt(run_id)
        self.store.rows(CUSTOMER).append({"customer_id": "someone-else", "customer_name": "x"})
        self.store.commit(CUSTOMER, "WRITE")
        writes = self.assert_rejected(errors.ROLLBACK_BLOCKED, run_id)
        self.assertEqual([w for w in writes if w[0] in ("restore", "merge")], [])
        self.assertIn("someone-else", self.customers())
        self.assertEqual(self.attempt()[0], config.STATUS_ROLLBACK_REQUIRED)

    def test_another_runs_unfinished_load_blocks_loads_on_the_same_tables(self):
        first = self.map_run()["mapping_run_id"]
        second = self.map_run(rows=[("x1", "z1", "m1", "20260201", "Zed")], key="key-2")["mapping_run_id"]
        self.interrupt(first)
        writes = self.assert_rejected(errors.GOLD_ROLLBACK_PENDING, second, key="key-2")
        self.assertEqual([w for w in writes if w[0] == "merge"], [])
        self.load(first)  # recovers, then loads
        self.assertEqual(self.load(second, key="key-2")["status"], config.STATUS_GOLD_LOADED)

    def test_zero_candidates_completes_without_creating_gold(self):
        mapped = self.map_run(rows=[("r1", None, "n1", "20260101", "Al")])
        self.assertEqual(mapped["candidate_write_count"], 0)
        result = self.load(mapped["mapping_run_id"])
        self.assertEqual((result["status"], result["gold_write_count"]), (config.STATUS_NOTHING_TO_LOAD, 0))
        self.assertEqual(self.gold_writes(), [])
        self.assertEqual(self.load(mapped["mapping_run_id"])["status"], "ALREADY_LOADED")

    def test_missing_candidate_rows_stop_the_load(self):
        run_id = self.map_run()["mapping_run_id"]
        self.store.rows(INTERACTION_CANDIDATE).pop()
        self.assert_rejected(errors.CANDIDATE_MISMATCH, run_id)
        self.assertEqual(self.gold_writes(), [])

    def test_a_changed_package_is_refused(self):
        run_id = self.map_run()["mapping_run_id"]
        self.provider.sha = "0" * 64
        self.assert_rejected(errors.RELEASE_REFERENCE_MISMATCH, run_id)
        self.assertEqual(self.gold_writes(), [])

    def test_every_gold_table_is_checked_before_the_first_write(self):
        run_id = self.map_run()["mapping_run_id"]
        self.store.create(INTERACTION, StructType([StructField("interaction_id", IntegerType())]))
        self.assert_rejected(errors.GOLD_TABLE_SCHEMA_MISMATCH, run_id)
        self.assertEqual(self.gold_writes(), [])

    def test_duplicate_gold_keys_are_refused(self):
        run_id = self.map_run()["mapping_run_id"]
        schema = StructType([StructField("customer_id", StringType()), StructField("customer_name", StringType())])
        self.store.create(CUSTOMER, schema, [{"customer_id": "c1", "customer_name": "a"}] * 2)
        self.assert_rejected(errors.GOLD_TABLE_KEY_VIOLATION, run_id)
        self.assertEqual(self.gold_writes(), [])

    def test_existing_gold_is_merged_and_unmapped_columns_are_overwritten_with_null(self):
        """Documents CURRENT behaviour (unchanged MERGE), emulated here; not verified on Delta."""
        package = make_package()
        plan = package["mapping_plan"]
        plan["source_to_target"] = [m for m in plan["source_to_target"] if m["target_column"] != "customer_name"]
        plan["validations"] = plan["validations"][:1]
        self.use_package(package)
        schema = StructType([StructField("customer_id", StringType()), StructField("customer_name", StringType())])
        self.store.create(CUSTOMER, schema, [{"customer_id": "c1", "customer_name": "keep me"},
                                             {"customer_id": "old", "customer_name": "untouched"}])
        self.load(self.map_run()["mapping_run_id"])
        names = {r["customer_id"]: r["customer_name"] for r in self.store.rows(CUSTOMER)}
        self.assertEqual(names, {"c1": None, "c2": None, "c4": None, "old": "untouched"})


if __name__ == "__main__":
    unittest.main()
