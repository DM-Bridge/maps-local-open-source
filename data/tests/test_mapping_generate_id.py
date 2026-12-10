"""Source-less primary keys generated from the Silver record id (``GENERATE_ID`` + ``APPLY``).

The delivery documents under ``fixtures/mapping_generate_id`` are synthetic. Their GENERATE_ID
fields (``mappingRules[].transferRule``, ``keyPolicy.strategy`` / ``prefix``, a mapping row without
Source link) are Fabric's proposal and have NOT been checked against a producer payload.

The Spark tests run SQL_PREPARE, the SQL mapping run and the Gold load through ``notebook_bridge``.
REAL: adapter, package builder, approval gates, Silver pin checks, transforms, validations,
reconciliation and Gold load control flow on local Spark. FAKE: the backend API, OneLake files,
history tables and Delta storage. Delta MERGE, time travel and Fabric itself are NOT verified here.
"""
import copy
import datetime
import hashlib
import json
import os
import sys
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from data_pipeline.mapping_run import column_mapping_delivery as delivery
from data_pipeline.mapping_run import mapping_config as config
from data_pipeline.mapping_run import mapping_errors as errors
from data_pipeline.mapping_run import mapping_plan as planning
from data_pipeline.mapping_run.execution_intake import prepare_release
from data_pipeline.mapping_run.release_package_builder import build_release_package

try:
    from pyspark.sql.types import (IntegerType, LongType, StringType, StructField, StructType,
                                   TimestampType)

    import test_mapping_gold_split as split
except ImportError:  # pragma: no cover
    split = None

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "mapping_generate_id"
TARGET = json.loads((FIXTURES / "target_model.json").read_text(encoding="utf-8"))
MAPPING = json.loads((FIXTURES / "column_mapping.json").read_text(encoding="utf-8"))

CUSTOMER, BATCH = TARGET["customerId"], TARGET["batchId"]
FILE = TARGET["mappingSource"]["fileId"]
SCHEMA_ID, SCHEMA_HASH = TARGET["mappingSource"]["schemaId"], TARGET["mappingSource"]["schemaHash"]
PROFILE = TARGET["mappingSource"]["typeProfileSha256"]
RELEASE = "33333333-3333-4333-8333-333333333333"
DQ_RUN, DQ_RULES = "dq-synthetic-1", "technical-1.0.0"
ONELAKE = ("abfss://55555555-5555-4555-8555-555555555555@onelake.dfs.fabric.microsoft.com/"
           "66666666-6666-4666-8666-666666666666/Files/pipeline")
SILVER_COLUMNS = ["__maps_meta_record_id", "call_type", "memo", "__maps_meta_file_id",
                  "__maps_meta_batch_id", "__maps_dq_run_id"]
EXTERNAL = {"RELEASE_AUTHORIZATION_REQUIRED", "SILVER_DQ_GATE_REQUIRED"}
GOLD = "LH_MAPS_GOLD__dbo.INBOUND"
CANDIDATE = "LH_MAPS_GOLD__candidate.mapping_INBOUND"
IDS = [f"{n:08d}-0000-5000-8000-000000000000" for n in range(1, 5)]
# Rows 1 and 2 have identical content; row 4 lacks a required value and is quarantined.
ROWS = [(IDS[0], "IN", "same"), (IDS[1], "IN", "same"), (IDS[2], "OUT", None), (IDS[3], None, "x")]


def expected_key(record_id, prefix=""):
    text = f"maps-key-1|{CUSTOMER}/INBOUND.INBOUND_ID|{record_id}"
    return prefix + hashlib.sha256(text.encode("utf-8")).hexdigest()[:20 - len(prefix)].upper()


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def sha(data):
    return hashlib.sha256(data).hexdigest()


def deliver(change=None):
    """(scope, receipt, mapping, target) bytes of the fixtures, optionally edited first."""
    target, mapping = copy.deepcopy(TARGET), copy.deepcopy(MAPPING)
    if change:
        change(target, mapping)
    scope = delivery.DeliveryScope(
        customer_id=CUSTOMER, batch_id=BATCH, target_version=target["targetVersion"],
        target_decision_id=target["targetDecisionId"], mapping_revision=target["mappingRevision"],
        file_id=FILE, source_schema_id=SCHEMA_ID, source_schema_sha256=SCHEMA_HASH)
    _, mapping_key, target_key = scope.object_keys()
    target_bytes = encode(target)
    mapping["targetRef"]["targetModelSha256"] = sha(target_bytes)
    mapping_bytes = encode(mapping)
    receipt = encode({
        "schemaVersion": "maps-column-mapping-delivery-receipt-1", "executionAllowed": False,
        "targetVersion": scope.target_version, "targetDecisionId": scope.target_decision_id,
        "mappingRevision": scope.mapping_revision, "objectKey": mapping_key, "sha256": sha(mapping_bytes),
        "targetModelObjectKey": target_key, "targetModelSha256": sha(target_bytes)})
    return scope, receipt, mapping_bytes, target_bytes


def inspect(change=None):
    return delivery.inspect_delivery(*deliver(change))


def package(change=None):
    return build_release_package(inspect(change), mapping_release_id=RELEASE)["package"]


# ---- edits of the fixtures; index 0 is the generated key, 1 CALL_TYPE, 2 MEMO
def rule(target, index=0):
    return target["mappingRules"][index]


def row(mapping, index=0):
    return mapping["mappings"][index]


def policy(target):
    return target["tables"][0]["keyPolicy"]


def column(target, index=0):
    return target["tables"][0]["columns"][index]


def set_prefix(value):
    return lambda t, m: policy(t).__setitem__("prefix", value)


def pk_type(data_type):
    def change(t, m):
        column(t)["dataType"] = data_type
        rule(t)["targetDataType"] = row(m)["targetDataType"] = data_type
    return change


def drop(index):
    def change(t, m):
        t["mappingRules"].pop(index)
        m["mappings"].pop(index)
    return change


def link_source(*items):
    for item in items:
        item.update(sourceColumnId="source-1", sourceColumn="call_type", sourceDataType="STRING")


def ordinary_identity(t, m):
    del rule(t)["transferRule"]
    row(m)["transform"]["operation"] = "identity"


def key_from_source(t, m):
    ordinary_identity(t, m)
    link_source(rule(t), row(m))


def generate_on_call_type(t, m):
    rule(t, 1)["transferRule"] = "GENERATE_ID"
    for item in (rule(t, 1), row(m, 1)):
        item.update(sourceColumnId=None, sourceColumn=None, sourceDataType=None)
    row(m, 1)["transform"]["operation"] = "generate_key"


def composite_key(t, m):
    column(t, 1).update(key="PK")


class DeliveryTests(unittest.TestCase):
    def test_approved_rule_needs_no_source_link(self):
        result = inspect()
        self.assertEqual(set(result["blockers"]) - EXTERNAL, set())
        self.assertEqual(result["source_to_target"][0], {
            "target_table": "INBOUND", "target_column": "INBOUND_ID",
            "transform": {"op": "generate_key", "args": {"key_id": f"{CUSTOMER}/INBOUND.INBOUND_ID"}}})
        self.assertEqual(result["key_policies"]["INBOUND"]["strategy"], "GENERATE_ID")

    def test_absent_source_fields_are_the_same_as_null(self):
        def change(t, m):
            for item in (rule(t), row(m)):
                for name in ("sourceColumnId", "sourceColumn", "sourceDataType"):
                    del item[name]
        self.assertEqual(set(inspect(change)["blockers"]) - EXTERNAL, set())

    def test_prefix_comes_only_from_the_approved_key_policy(self):
        result = inspect(set_prefix("IN"))
        self.assertEqual(result["source_to_target"][0]["transform"]["args"]["prefix"], "IN")
        self.assertEqual(result["key_policies"]["INBOUND"]["prefix"], "IN")

    def test_disagreeing_approvals_are_rejected(self):
        cases = {
            "rule type missing": (lambda t, m: rule(t).pop("transferRule"), "generated_key_rule_mismatch"),
            "row is not generate_key": (lambda t, m: row(m)["transform"].update(operation="identity"),
                                        "generated_key_rule_mismatch"),
            "rule has a source": (lambda t, m: link_source(rule(t)), "generated_key_source_forbidden"),
            "row has a source": (lambda t, m: link_source(row(m)), "generated_key_source_forbidden"),
            "empty source string": (lambda t, m: row(m).update(sourceColumn=""), "generated_key_source_forbidden"),
            "policy is FROM_SOURCE": (lambda t, m: policy(t).update(strategy="FROM_SOURCE"),
                                      "generated_key_target_mismatch"),
            "target is not the PK": (generate_on_call_type, "generated_key_target_mismatch"),
            "PK mapped from a source": (key_from_source, "generated_key_target_mismatch"),
            "composite primary key": (composite_key, "generated_key_target_mismatch"),
            "transform argument given": (lambda t, m: row(m)["transform"]["args"].update(constantValue="1"),
                                         "unsupported_transform_arguments"),
            "prefix too long": (set_prefix("ABCDE"), "transform_args_invalid"),
            "prefix with a space": (set_prefix("I N"), "transform_args_invalid"),
            "empty prefix": (set_prefix(""), "key_policy_invalid"),
            "prefix without generation": (lambda t, m: policy(t).update(strategy="FROM_SOURCE", prefix="IN"),
                                          "key_policy_invalid"),
            # Unchanged behaviour for rows that are not an approved generation rule.
            "HOLD": (lambda t, m: rule(t).update(migrationAction="HOLD"), "review_link_mismatch"),
            "source-less ordinary rule": (ordinary_identity, "review_link_mismatch"),
            "rule without a mapping row": (lambda t, m: m["mappings"].pop(0), "review_link_coverage_mismatch"),
        }
        for name, (change, code) in cases.items():
            with self.subTest(name):
                with self.assertRaises(delivery.DeliveryError) as caught:
                    inspect(change)
                self.assertEqual(str(caught.exception), code)

    def test_unmapped_required_targets_stay_blocked(self):
        cases = {"key without rule and link": drop(0), "required column without rule and link": drop(1)}
        for name, change in cases.items():
            with self.subTest(name):
                self.assertEqual(set(inspect(change)["blockers"]) - EXTERNAL, {"REQUIRED_TARGET_UNMAPPED"})

        def source_policy(t, m):
            drop(0)(t, m)
            policy(t).update(strategy="FROM_SOURCE")
        self.assertEqual(set(inspect(source_policy)["blockers"]) - EXTERNAL, {"REQUIRED_TARGET_UNMAPPED"})

    def test_key_must_fit_the_approved_type(self):
        self.assertIn("GENERATED_KEY_DOES_NOT_FIT", inspect(pk_type("VARCHAR(19)"))["blockers"])
        self.assertIn("TRANSFORM_TYPE_MISMATCH", inspect(pk_type("BIGINT"))["blockers"])
        for data_type in ("VARCHAR(20)", "VARCHAR(36)", "STRING"):
            with self.subTest(data_type):
                self.assertEqual(set(inspect(pk_type(data_type))["blockers"]) - EXTERNAL, set())


class PlanTests(unittest.TestCase):
    def problems(self, edit, columns=SILVER_COLUMNS):
        value = package()
        edit(value)
        with self.assertRaises(errors.PlanError) as caught:
            planning.prepare_plan(value, columns, "sha")
        return [item["code"] for item in caught.exception.diagnostics]

    @staticmethod
    def key_row(value):
        return value["mapping_plan"]["source_to_target"][0]

    def test_rule_binds_the_record_id_and_the_gold_load_accepts_it(self):
        value = package()
        for plan in (planning.prepare_plan(value, SILVER_COLUMNS, "sha"), planning.target_plan(value)):
            mapping = plan.tables["INBOUND"].mappings[0]
            self.assertEqual((mapping.op, mapping.silver_column), ("generate_key", config.RECORD_ID_COLUMN))
            self.assertNotIn(config.RECORD_ID_COLUMN, plan.silver_columns)

    def test_package_that_disagrees_with_the_key_policy_is_rejected(self):
        def policy_of(value):
            return value["target_model"]["tables"][0]["key_policy"]

        edits = {
            "source column given": lambda v: self.key_row(v).update(source_column="call_type"),
            "prefix differs": lambda v: self.key_row(v)["transform"]["args"].update(prefix="IN"),
            "policy prefix not in rule": lambda v: policy_of(v).update(prefix="IN"),
            "key id of another column": lambda v: self.key_row(v)["transform"]["args"].update(
                key_id=f"{CUSTOMER}/INBOUND.CALL_TYPE"),
            "policy is FROM_SOURCE": lambda v: policy_of(v).update(strategy="FROM_SOURCE"),
            "key copied from a source": lambda v: self.key_row(v).update(
                source_column="call_type", transform={"op": "identity", "args": {}}),
        }
        for name, edit in edits.items():
            with self.subTest(name):
                self.assertEqual(self.problems(edit)[0], errors.KEY_POLICY_UNSUPPORTED)

    def test_missing_rule_or_record_id_column(self):
        self.assertEqual(self.problems(lambda v: v["mapping_plan"]["source_to_target"].pop(0)),
                         [errors.REQUIRED_TARGET_UNMAPPED])
        without = [c for c in SILVER_COLUMNS if c != config.RECORD_ID_COLUMN]
        self.assertEqual(self.problems(lambda v: None, without), [errors.SOURCE_RECORD_ID_MISSING])


class PreparationTests(unittest.TestCase):
    def prepare(self, change=None):
        scope, receipt, mapping, target = deliver(change)
        blobs = dict(zip(scope.object_keys(), (receipt, mapping, target)))
        backend = Backend()
        backend.set_delivery(scope, receipt, mapping, target)
        return prepare_release(backend.preparation(), blobs.__getitem__, PROFILE, SILVER_COLUMNS)

    def test_release_is_prepared_only_with_the_approved_rule(self):
        self.assertIn("packageSha256", self.prepare())
        self.assertEqual(self.prepare(drop(0)), {"blockers": ["REQUIRED_TARGET_UNMAPPED"]})


class Backend:
    """In-memory stand-in for the application SQL execution API (not part of this repository)."""

    def __init__(self):
        self.files = {}  # OneLake uri -> bytes
        self.completions = []
        self.release_status = "ACTIVE"
        self.approved_sha = None
        self.prepared = None
        self.pin = {}
        self.delivery = None
        self.request = None

    def set_delivery(self, scope, receipt, mapping, target):
        keys = scope.object_keys()
        for key, data in zip(keys, (receipt, mapping, target)):
            self.files[f"{ONELAKE}/{key}"] = data
        document = json.loads(target)
        self.delivery = {
            "customerId": CUSTOMER, "batchId": BATCH, "fileId": FILE, "targetVersion": scope.target_version,
            "targetDecisionId": scope.target_decision_id, "mappingRevision": scope.mapping_revision,
            "sourceSchemaId": SCHEMA_ID, "sourceSchemaSha256": SCHEMA_HASH,
            "columnMappingReceiptObjectKey": keys[0], "columnMappingObjectKey": keys[1],
            "targetModelObjectKey": keys[2], "columnMappingReceiptSha256": sha(receipt),
            "columnMappingSha256": sha(mapping), "targetModelSha256": sha(target),
            "targetFingerprint": document["targetFingerprint"],
            "structureFingerprint": document["structureFingerprint"],
            "mappingResultVersion": document["mappingResultVersion"],
            "mappingResultFingerprint": document["mappingResultFingerprint"], "typeProfileSha256": PROFILE}
        self.request = {
            "file_id": FILE, "batch_id": BATCH, "silver_snapshot_id": "snapshot-1",
            "source_schema_id": SCHEMA_ID, "source_schema_sha256": SCHEMA_HASH, "dq_run_id": DQ_RUN,
            "dq_rule_revision": DQ_RULES, "mapping_release_id": RELEASE,
            "mapping_revision": scope.mapping_revision, "target_model_id": scope.target_decision_id,
            "target_model_revision": document["targetFingerprint"], "idempotency_key": "key-1"}

    def preparation(self):
        return {"request": self.request, "silver": self.pin, "delivery": self.delivery, "releaseId": RELEASE}

    def package_uri(self, digest):
        return f"{ONELAKE}/customers/{CUSTOMER}/projects/{BATCH}/mapping_release/{RELEASE}/{digest}.json"

    def call(self, action, body=None):
        if action == "preparation":
            if body is None:
                return self.preparation()
            self.prepared = body
            if "packageText" in body:  # the backend stores and approves exactly this package
                self.approved_sha = body["packageSha256"]
                self.files[self.package_uri(self.approved_sha)] = body["packageText"].encode("utf-8")
            return {}
        if action == "claim":
            return {"dispatchId": str(uuid4()), "request": body["request"], "silver": self.pin,
                    "customerId": CUSTOMER, "typeProfileSha256": PROFILE}
        if action == "gold-load/claim":
            return {"dispatchId": str(uuid4()), "mappingRunId": body["mappingRunId"],
                    "request": body["request"], "customerId": CUSTOMER}
        if action.endswith("authorization"):
            asked = body["request"]
            return {
                "authorization_ref": body["claimId"], "mapping_release_id": asked["mapping_release_id"],
                "mapping_revision": asked["mapping_revision"], "target_model_id": asked["target_model_id"],
                "target_model_revision": asked["target_model_revision"], "mapping_status": "APPROVED",
                "target_model_status": "APPROVED", "release_status": self.release_status,
                "execution_permitted": True, "scope_file_id": asked["file_id"],
                "scope_batch_id": asked["batch_id"], "source_schema_id": asked["source_schema_id"],
                "source_schema_sha256": asked["source_schema_sha256"],
                "required_target_set_applicable": True, "required_target_set_confirmed": True,
                "package_uri": self.package_uri(self.approved_sha), "package_sha256": self.approved_sha}
        self.completions.append((action, body))
        return None


class OneLakeFiles:
    """The two ``spark.read`` forms the runtime uses for delivery objects and packages."""

    def __init__(self, files):
        self.files, self.path = files, None

    def format(self, _):
        return self

    def option(self, *_):
        return self

    def where(self, _):
        return self

    def select(self, _):
        return self

    def load(self, path):
        self.path = path
        return self

    def take(self, _):
        return [(self.files[self.path],)]

    def text(self, path):
        self.path = path
        return self

    def collect(self):
        return [(self.files[self.path].decode("utf-8"),)]


@unittest.skipIf(split is None, "pyspark is not installed")
class BridgeTests(split.SplitTestCase if split else unittest.TestCase):
    """SQL_PREPARE -> dispatch -> mapping run (PL_MAPPING) -> Gold load (PL_GOLD_LOAD)."""

    def setUp(self):
        super().setUp()
        from data_pipeline.mapping_run import notebook_bridge

        self.bridge = notebook_bridge
        for patcher in (mock.patch.dict(os.environ, {"MAPS_EXECUTION_ONELAKE_ROOT": ONELAKE}),
                        mock.patch.object(notebook_bridge, "notebook_client", lambda *_: self.backend)):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.start()

    # --- synthetic platform state
    def start(self, change=None, rows=ROWS):
        """Empty storage, one published Silver snapshot and the delivery in OneLake."""
        for tables in (self.store.tables, self.store.commits):
            tables.clear()
        self.store.writes.clear()
        self.backend = Backend()
        self.backend.set_delivery(*deliver(change))
        self.store.read = OneLakeFiles(self.backend.files)
        self.silver = {}
        self.store.sql = lambda statement: self.silver[int(statement.rsplit(" ", 1)[1])]
        text, whole, number = StringType(), LongType(), IntegerType()

        def schema(*fields):
            return StructType([StructField(name, kind) for name, kind in fields])

        self.store.create(config.FILE_SCHEMA_MAPPING_TABLE,
                          schema(("file_id", text), ("schema_id", text), ("schema_hash", text)),
                          [{"file_id": FILE, "schema_id": SCHEMA_ID, "schema_hash": SCHEMA_HASH}])
        self.store.create(config.SCHEMA_DEFINITION_TABLE,
                          schema(("schema_id", text), ("column_position", number), ("column_name", text)),
                          [{"schema_id": SCHEMA_ID, "column_position": n, "column_name": name}
                           for n, name in ((1, "call_type"), (2, "memo"))])
        self.store.create(config.FILE_TYPE_INFERENCE_TABLE,
                          schema(("file_id", text), ("batch_id", text), ("schema_id", text),
                                 ("column_position", number), ("column_name", text),
                                 ("inferred_data_type", text), ("inference_status", text)),
                          [{"file_id": FILE, "batch_id": BATCH, "schema_id": SCHEMA_ID, "column_position": n,
                            "column_name": name, "inferred_data_type": "STRING", "inference_status": "SUCCESS"}
                           for n, name in ((1, "call_type"), (2, "memo"))])
        started = TimestampType()
        common = (("attempt_no", number), ("file_id", text), ("source_batch_id", text), ("dq_run_id", text),
                  ("schema_id", text), ("run_status", text), ("started_at", started), ("completed_at", started),
                  ("failed_stage", text), ("error_code", text))
        self.store.create(config.DQ_RUN_HISTORY_TABLE,
                          schema(*common, ("rule_set_version", text), ("publish_status", text)),
                          [{"attempt_no": 1, "file_id": FILE, "source_batch_id": BATCH, "dq_run_id": DQ_RUN,
                            "schema_id": SCHEMA_ID, "run_status": "SUCCEEDED",
                            "started_at": datetime.datetime(2026, 11, 1), "completed_at": datetime.datetime(2026, 11, 1),
                            "rule_set_version": DQ_RULES, "publish_status": "CANDIDATE_PUBLISHED"}])
        self.store.create(config.SILVER_LOAD_HISTORY_TABLE,
                          schema(*common, ("silver_load_run_id", text), ("silver_table", text),
                                 ("loaded_row_count", whole), ("candidate_row_count", whole),
                                 ("silver_snapshot_id", text), ("silver_delta_version", whole),
                                 ("copy_status", text), ("schema_hash", text)))
        self.publish(1, rows)

    def publish(self, number, rows):
        """Publish ``rows`` as Silver snapshot ``snapshot-{number}`` and pin it in the backend."""
        self.silver[number] = split.literal_frame(
            self.spark, [(*item, FILE, BATCH, DQ_RUN) for item in rows],
            StructType([StructField(name, StringType()) for name in SILVER_COLUMNS]))
        day = datetime.datetime(2026, 11, 1 + number)
        self.store.tables[config.SILVER_LOAD_HISTORY_TABLE]["rows"].append({
            "attempt_no": number, "file_id": FILE, "source_batch_id": BATCH, "dq_run_id": DQ_RUN,
            "schema_id": SCHEMA_ID, "run_status": "SUCCEEDED", "started_at": day, "completed_at": day,
            "failed_stage": None, "error_code": None, "silver_load_run_id": "load-1",
            "silver_table": config.silver_table_identifier(FILE), "loaded_row_count": len(rows),
            "candidate_row_count": len(rows), "silver_snapshot_id": f"snapshot-{number}",
            "silver_delta_version": number, "copy_status": "COMPLETED", "schema_hash": SCHEMA_HASH})
        self.backend.pin = {
            "fileId": FILE, "batchId": BATCH, "silverSnapshotId": f"snapshot-{number}",
            "sourceSchemaId": SCHEMA_ID, "sourceSchemaSha256": SCHEMA_HASH, "dqRunId": DQ_RUN,
            "dqRuleRevision": DQ_RULES, "silverTable": config.silver_table_identifier(FILE),
            "silverDeltaVersion": number, "loadedRowCount": len(rows), "silverLoadRunId": "load-1",
            "silverAttemptNo": number, "candidateRowCount": len(rows), "dqAttemptNo": 1}
        self.backend.request["silver_snapshot_id"] = f"snapshot-{number}"

    # --- the three dispatches
    def request_json(self, key):
        return json.dumps(dict(self.backend.request, idempotency_key=key))

    def prepare_dispatch(self):
        return self.bridge.run_job(self.store, None, request_json=self.request_json("key-1"),
                                   authorization_mode="SQL_PREPARE", pipeline_run_id="pl-prepare")

    def mapping_dispatch(self, key="key-1"):
        return self.bridge.run_job(self.store, None, request_json=self.request_json(key),
                                   authorization_mode="SQL", pipeline_run_id="pl-map")

    def gold_dispatch(self, run_id, key="key-1"):
        return self.bridge.run_gold_load_job(
            self.store, None, request_json=self.request_json(key), mapping_run_id=run_id,
            authorization_mode="SQL", pipeline_run_id="pl-gold")

    def mapped(self, key="key-1"):
        self.assertEqual(self.prepare_dispatch(), {"status": "PREPARED"})
        return self.mapping_dispatch(key)

    # --- observations
    def pairs(self, run_id):
        return sorted((r["source_record_id"], r["INBOUND_ID"]) for r in self.store.rows(CANDIDATE)
                      if r["mapping_run_id"] == run_id)

    def gold_rows(self):
        return sorted(copy.deepcopy(self.store.rows(GOLD)), key=lambda r: str(r["INBOUND_ID"]))

    def assert_blocked(self, run_id, key, code=errors.GOLD_TABLE_KEY_VIOLATION):
        before, merges = self.gold_rows(), [w for w in self.store.writes if w[0] == "merge"]
        with self.assertRaises(errors.MappingError) as caught:
            self.gold_dispatch(run_id, key)
        self.assertEqual(caught.exception.code, code)
        self.assertEqual(self.gold_rows(), before)
        self.assertEqual([w for w in self.store.writes if w[0] == "merge"], merges)
        action, body = self.backend.completions[-1]
        self.assertEqual((action, body["status"], body["code"]), ("gold-load/completion", "FAILED", code))

    # --- scenarios
    def test_generated_keys_reach_gold(self):
        run = self.mapped()
        self.assertEqual((run["status"], run["input_count"], run["candidate_write_count"], run["quarantine_count"]),
                         (config.STATUS_CANDIDATE_READY_WITH_QUARANTINE, 4, 3, 1))
        self.assertNotIn(GOLD, self.store.tables)
        load = self.gold_dispatch(run["mapping_run_id"])
        self.assertEqual((load["status"], load["candidate_count"], load["gold_write_count"]),
                         (config.STATUS_GOLD_LOADED, 3, 3))
        keys = [r["INBOUND_ID"] for r in self.store.rows(GOLD)]
        self.assertEqual(sorted(keys), sorted(expected_key(i) for i in IDS[:3]))
        self.assertEqual({len(k) for k in keys}, {20})
        self.assertEqual((sum(k is None for k in keys), sum(not k.strip() for k in keys),
                          len(keys) - len(set(keys))), (0, 0, 0))
        self.assertEqual(self.pairs(run["mapping_run_id"]), sorted((i, expected_key(i)) for i in IDS[:3]))
        lineage = self.store.rows(config.GOLD_LINEAGE_TABLE)
        self.assertEqual(sorted((r["source_record_id"], r["target_row_ref"], r["silver_snapshot_id"])
                                for r in lineage),
                         sorted((i, expected_key(i), "snapshot-1") for i in IDS[:3]))
        self.assertEqual([r["source_record_id"] for r in self.store.rows(config.GOLD_QUARANTINE_TABLE)], [IDS[3]])
        self.assertEqual([(a, b["status"]) for a, b in self.backend.completions],
                         [("completion", config.STATUS_CANDIDATE_READY_WITH_QUARANTINE),
                          ("gold-load/completion", config.STATUS_GOLD_LOADED)])

    def test_rerun_of_the_same_snapshot_keeps_keys_and_rows(self):
        first = self.mapped()
        self.gold_dispatch(first["mapping_run_id"])
        before = self.gold_rows()
        self.assertEqual(self.mapping_dispatch()["status"], "ALREADY_COMPLETED")
        # Same snapshot and approval, new idempotency key, rows read in another order.
        self.silver[1] = split.literal_frame(
            self.spark, [(*item, FILE, BATCH, DQ_RUN) for item in reversed(ROWS)], self.silver[1].schema)
        second = self.mapping_dispatch("key-2")
        self.assertNotEqual(second["mapping_run_id"], first["mapping_run_id"])
        self.assertEqual(self.pairs(second["mapping_run_id"]), self.pairs(first["mapping_run_id"]))
        self.assertEqual(self.gold_dispatch(second["mapping_run_id"], "key-2")["status"], config.STATUS_GOLD_LOADED)
        self.assertEqual(self.gold_rows(), before)
        self.assertEqual(len(self.store.rows(config.GOLD_LINEAGE_TABLE)), 6)

    def test_a_held_key_is_merged_only_for_the_same_record_and_snapshot(self):
        run = self.mapped()
        key = expected_key(IDS[0])
        self.store.create(GOLD, StructType([StructField(n, StringType()) for n in
                                            ("INBOUND_ID", "CALL_TYPE", "MEMO")]),
                          [{"INBOUND_ID": key, "CALL_TYPE": "OLD", "MEMO": "keep"}])
        fields = ("mapping_run_id", "idempotency_key", "target_table", "target_row_ref_type", "target_row_ref",
                  "source_record_id", "file_id", "batch_id", "silver_snapshot_id", "mapping_release_id",
                  "target_model_revision")
        schema = StructType([StructField(n, StringType()) for n in fields]
                            + [StructField("linked_at", TimestampType())])

        def owned_by(*owners):
            self.store.tables.pop(config.GOLD_LINEAGE_TABLE, None)
            if owners:
                self.store.create(config.GOLD_LINEAGE_TABLE, schema, [
                    {"mapping_run_id": f"earlier-{n}", "target_table": "INBOUND", "target_row_ref": key,
                     "source_record_id": record, "silver_snapshot_id": snapshot}
                    for n, (record, snapshot) in enumerate(owners)])

        cases = {
            "no lineage table": (),
            "another record": (("other-record", "snapshot-1"),),
            "another snapshot": ((IDS[0], "snapshot-0"),),
            "snapshot unknown": ((IDS[0], None),),
            "one of two owners differs": ((IDS[0], "snapshot-1"), ("other-record", "snapshot-1")),
        }
        for name, owners in cases.items():
            with self.subTest(name):
                owned_by(*owners)
                self.assert_blocked(run["mapping_run_id"], "key-1")
        owned_by((IDS[0], "snapshot-1"))
        self.assertEqual(self.gold_dispatch(run["mapping_run_id"])["status"], config.STATUS_GOLD_LOADED)
        self.assertEqual({r["INBOUND_ID"]: r["CALL_TYPE"] for r in self.store.rows(GOLD)}[key], "IN")

    def test_a_republished_snapshot_gets_the_same_keys_but_is_not_merged(self):
        first = self.mapped()
        self.gold_dispatch(first["mapping_run_id"])
        # The same record ids now carry other content, as after re-ingesting an edited file.
        self.publish(2, [(item[0], "EDITED", item[2]) for item in ROWS])
        second = self.mapping_dispatch("key-2")
        self.assertEqual(self.pairs(second["mapping_run_id"]), [(i, expected_key(i)) for i in IDS])
        self.assert_blocked(second["mapping_run_id"], "key-2")

    def test_a_commit_after_the_gate_is_not_merged_over(self):
        run = self.mapped()
        original = split.gold_load.GoldLoadPipeline._preflight_gold

        def preflight_then_other_writer(pipeline, *args):
            original(pipeline, *args)
            self.store.create(GOLD, StructType([StructField(n, StringType()) for n in
                                                ("INBOUND_ID", "CALL_TYPE", "MEMO")]),
                              [{"INBOUND_ID": expected_key(IDS[0]), "CALL_TYPE": "OTHER", "MEMO": None}])

        with mock.patch.object(split.gold_load.GoldLoadPipeline, "_preflight_gold", preflight_then_other_writer):
            with self.assertRaises(errors.MappingError) as caught:
                self.gold_dispatch(run["mapping_run_id"])
        self.assertEqual(caught.exception.code, errors.GOLD_TABLE_KEY_VIOLATION)
        self.assertEqual([r["CALL_TYPE"] for r in self.store.rows(GOLD)], ["OTHER"])
        self.assertNotIn(("merge", GOLD), self.store.writes)
        history = self.store.rows(config.GOLD_LOAD_RUN_TABLE)[0]
        self.assertEqual((history["status"], json.loads(history["details_json"])["rollback"]),
                         (config.STATUS_FAILED, config.ROLLBACK_DONE))

    def test_unusable_record_ids_stop_the_run_before_any_candidate_write(self):
        cases = {"missing": None, "blank": "  \t", "duplicated": IDS[0]}
        for name, bad in cases.items():
            with self.subTest(name):
                self.start(rows=[ROWS[0], (bad, "IN", "b"), ROWS[2]])
                with self.assertRaises(errors.GateError) as caught:
                    self.mapped()
                self.assertEqual(caught.exception.code, errors.SOURCE_RECORD_ID_INVALID)
                for table in (CANDIDATE, config.GOLD_QUARANTINE_TABLE, GOLD):
                    self.assertNotIn(table, self.store.tables)
                history = self.store.rows(config.MAPPING_RUN_TABLE)[0]
                self.assertEqual((history["status"], history["error_code"]),
                                 (config.STATUS_FAILED, errors.SOURCE_RECORD_ID_INVALID))
                self.assertEqual(self.backend.completions[-1][1]["code"], errors.SOURCE_RECORD_ID_INVALID)

    def test_approved_prefix_is_used(self):
        self.start(set_prefix("IN"))
        run = self.mapped()
        self.gold_dispatch(run["mapping_run_id"])
        keys = sorted(r["INBOUND_ID"] for r in self.store.rows(GOLD))
        self.assertEqual(keys, sorted(expected_key(i, "IN") for i in IDS[:3]))
        self.assertEqual({(len(k), k[:2]) for k in keys}, {(20, "IN")})

    def test_without_the_rule_preparation_is_blocked_and_nothing_is_written(self):
        self.start(drop(0))
        self.assertEqual(self.prepare_dispatch(),
                         {"status": "BLOCKED", "blockers": ["REQUIRED_TARGET_UNMAPPED"]})
        self.assertIsNone(self.backend.approved_sha)
        self.assertEqual(self.store.writes, [])

    def test_revoked_release_is_not_loaded(self):
        run = self.mapped()
        self.backend.release_status = "REVOKED"
        self.assert_blocked(run["mapping_run_id"], "key-1", errors.MAPPING_REVOKED)
        self.assertNotIn(GOLD, self.store.tables)


if __name__ == "__main__":
    unittest.main()
