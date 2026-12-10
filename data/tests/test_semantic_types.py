"""Semantic types: detection, raw conformance profiling, DQ cleansing/recheck, run identity.

Pure-Python tests need nothing. Spark tests need Java and pyspark. Like the other
Spark tests here they run on the JVM only (SQL literal input, JVM stand-ins for the
two technical-cleansing Python UDFs), so no Python worker is needed on Windows.
Delta writes are replaced by fakes because delta is not available locally.
"""

import contextlib
import io
import json
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "src" / "data_pipeline"))
sys.path.insert(
    0, str(ROOT / "fabric/Development_bolyun/004_profiling_blk.Notebook/Resources/builtin")
)

try:  # Fabric 밖(로컬)에는 delta 패키지가 없을 수 있다.
    import delta.tables  # noqa: F401
except ImportError:
    _delta = types.ModuleType("delta")
    _tables = types.ModuleType("delta.tables")
    _tables.DeltaTable = object
    _delta.tables = _tables
    sys.modules["delta"] = _delta
    sys.modules["delta.tables"] = _tables

from semantic import semantic_config as config  # noqa: E402
from semantic.semantic_detection import (  # noqa: E402
    cleanse_value,
    detect_semantic_type,
    is_standard,
)

try:
    from pyspark.sql import SparkSession

    from data_pipeline.dq import (
        dq_config, dq_identity, dq_orchestrator, dq_repository, dq_runner, technical_rules,
    )
    from profiling import profiling_repository, profiling_runner
    from semantic import semantic_expressions
    _HAS_SPARK = True
except ImportError:
    _HAS_SPARK = False

EMAIL, PHONE, DOB = config.EMAIL, config.PHONE, config.DATE_OF_BIRTH
BATCH = "batch-1"
FILE = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
SCHEMA_ID = "schema-1"

# (raw value, passes as is, value after cleansing, passes after cleansing)
CASES = {
    EMAIL: [
        ("user.name+tag@example.co.kr", True, "user.name+tag@example.co.kr", True),
        ("a_b-c+d@sub.example.com", True, "a_b-c+d@sub.example.com", True),
        (" user@example.com ", False, "user@example.com", True),
        ("　user@example.com\r\n", False, "user@example.com", True),
        ("user@@example.com", False, "user@@example.com", False),
        ("userexample.com", False, "userexample.com", False),
        ("a@b@example.com", False, "a@b@example.com", False),
        ("user@example..com", False, "user@example..com", False),
        ("user@.example.com", False, "user@.example.com", False),
        ("user@example.com.", False, "user@example.com.", False),
        ("user@localhost", False, "user@localhost", False),
        (".user@example.com", False, ".user@example.com", False),
        ("user.@example.com", False, "user.@example.com", False),
        ("us..er@example.com", False, "us..er@example.com", False),
        ("us er@example.com", False, "us er@example.com", False),
        ("us%er@example.com", False, "us%er@example.com", False),
    ],
    PHONE: [
        ("010-1234-5678", True, "010-1234-5678", True),
        ("01012345678", False, "010-1234-5678", True),
        ("010 1234 5678", False, "010-1234-5678", True),
        ("010.1234.5678", False, "010-1234-5678", True),
        (" 010-1234-5678 ", False, "010-1234-5678", True),
        ("0101-234-5678", False, "010-1234-5678", True),
        ("00012345678", False, "000-1234-5678", True),
        ("1012345678", False, "1012345678", False),
        ("010-123-4567", False, "010-123-4567", False),
        ("010123456789", False, "010123456789", False),
        ("010-1234-567a", False, "010-1234-567a", False),
        ("+82 10-1234-5678", False, "+82 10-1234-5678", False),
        ("(010)12345678", False, "(010)12345678", False),
        ("-01012345678", False, "-01012345678", False),
        ("０１０12345678", False, "０１０12345678", False),
    ],
    DOB: [
        ("1999-01-02", True, "1999-01-02", True),
        ("2000-02-29", True, "2000-02-29", True),
        ("1999/01/02", False, "1999-01-02", True),
        ("1999.1.2", False, "1999-01-02", True),
        ("19990102", False, "1999-01-02", True),
        (" 1999-01-02 ", False, "1999-01-02", True),
        ("1999-99-99", False, "1999-99-99", False),
        ("1999-02-29", False, "1999-02-29", False),
        ("1900-02-29", False, "1900-02-29", False),
        ("1999/02/29", False, "1999/02/29", False),
        ("19990230", False, "19990230", False),
        ("1999-1-2x", False, "1999-1-2x", False),
        ("01/02/1999", False, "01/02/1999", False),
        ("1999/01-02", False, "1999/01-02", False),
        ("99-01-02", False, "99-01-02", False),
        ("0000-01-01", False, "0000-01-01", False),
        ("1999-01-02 00:00:00", False, "1999-01-02 00:00:00", False),
    ],
}


class ValueRuleTests(unittest.TestCase):
    def test_python_rules(self):
        for semantic_type, cases in CASES.items():
            for raw, initial, cleansed, final in cases:
                with self.subTest(type=semantic_type, value=ascii(raw)):
                    self.assertEqual(is_standard(raw, semantic_type), initial)
                    self.assertEqual(cleanse_value(raw, semantic_type), cleansed)
                    self.assertEqual(is_standard(cleansed, semantic_type), final)


class DetectionTests(unittest.TestCase):
    def decide(self, name, values, declared=None):
        result = detect_semantic_type(name, values, declared)
        return result["semantic_type"], result["semantic_status"], result["semantic_reason"]

    def test_name_and_value_confirm_each_type_despite_some_invalid_values(self):
        self.assertEqual(
            self.decide("CUST_EMAIL", ["a@b.com"] * 9 + ["a@@b.com"])[:2], (EMAIL, "CONFIRMED"))
        self.assertEqual(
            self.decide("휴대폰", ["010 1234 5678", "01012345678", "02-123-4567"])[:2],
            (PHONE, "CONFIRMED"))
        for name in ("birth_date", "Birthdate__c", "BRTH_YMD", "생년월일", "dob"):
            with self.subTest(name=name):
                self.assertEqual(
                    self.decide(name, ["1999-01-02"] * 9 + ["1999-99-99"])[:2], (DOB, "CONFIRMED"))

    def test_dates_alone_are_never_a_date_of_birth(self):
        for name in ("상담일", "join_date", "col1"):
            with self.subTest(name=name):
                self.assertEqual(
                    self.decide(name, ["1999-01-02"] * 100),
                    (None, "NOT_DETECTED", "DATE_WITHOUT_BIRTH_EVIDENCE"))

    def test_source_metadata_supports_date_of_birth(self):
        self.assertEqual(
            self.decide("C7", ["1999-01-02"] * 3, DOB), (DOB, "CONFIRMED", "SOURCE_METADATA"))
        self.assertEqual(self.decide("C7", ["abc"] * 3, DOB)[1], "AMBIGUOUS")

    def test_value_only_evidence_is_never_confirmed(self):
        self.assertEqual(self.decide("col", ["a@b.com"] * 30)[:2], (EMAIL, "CANDIDATE"))
        self.assertEqual(self.decide("col", ["01012345678"] * 30)[:2], (PHONE, "CANDIDATE"))
        self.assertEqual(self.decide("col", ["a@b.com"] * 3)[1], "NOT_DETECTED")

    def test_numeric_ids_and_descriptive_columns_are_not_confirmed(self):
        for name, values in (
            ("customer_id", ["100234"] * 30), ("customer_id", ["20240101"] * 30),
            ("order_no", ["12345678901"] * 30), ("hotel", ["01012345678"] * 3),
            ("email_yn", ["Y"] * 30), ("birth_place", ["Seoul"] * 30),
        ):
            with self.subTest(name=name):
                self.assertEqual(self.decide(name, values)[1], "NOT_DETECTED")
        self.assertEqual(self.decide("member_id", ["01012345678"] * 30)[1], "AMBIGUOUS")

    def test_conflicts_and_blank_columns(self):
        self.assertEqual(
            self.decide("연락처", ["a@b.com", "01012345678"] * 10)[1], "AMBIGUOUS")
        self.assertEqual(self.decide("email", [None, "", "  ", "　"])[1], "NO_DATA")
        self.assertEqual(self.decide("phone", ["1012345678"] * 30)[1], "AMBIGUOUS")
        result = detect_semantic_type("email", ["a@b.com", None, " "])
        self.assertEqual(result["semantic_valid_count"], 1)

    def test_evidence_never_contains_values(self):
        result = detect_semantic_type("email", ["secret.person@example.com"] * 3)
        self.assertNotIn("secret", json.dumps(result))


class _SparkTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]").appName("semantic-types")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.ansi = cls.spark.conf.get("spark.sql.ansi.enabled")

    @classmethod
    def tearDownClass(cls):
        cls.spark.conf.set("spark.sql.ansi.enabled", cls.ansi)
        cls.spark.stop()

    def frame(self, names, rows):
        """String columns built from SQL literals, so no Python worker is involved."""
        def literal(value):
            if value is None:
                return "CAST(NULL AS STRING)"
            for old, new in (("\\", "\\\\"), ("'", "\\'"), ("\r", "\\r"),
                             ("\n", "\\n"), ("\t", "\\t")):
                value = value.replace(old, new)
            return f"'{value}'"

        values = ", ".join("(" + ", ".join(literal(v) for v in row) + ")" for row in rows)
        columns = ", ".join(f"`{name}`" for name in names)
        return self.spark.sql(f"SELECT * FROM VALUES {values} AS t({columns})")


@unittest.skipUnless(_HAS_SPARK, "pyspark가 필요하다")
class SparkExpressionTests(_SparkTestCase):
    def test_whitespace_definition_matches_technical_cleansing(self):
        self.assertEqual(config.OUTER_WHITESPACE, technical_rules._OUTER_WHITESPACE)

    def test_spark_rules_match_python_rules_with_ansi_on_and_off(self):
        from pyspark.sql import functions as F

        for ansi in ("true", "false"):
            self.spark.conf.set("spark.sql.ansi.enabled", ansi)
            for semantic_type, cases in CASES.items():
                frame = self.frame(["i", "v"], [(str(i), c[0]) for i, c in enumerate(cases)])
                check = semantic_expressions.evaluate(F.col("v"), semantic_type)
                rows = frame.select(
                    "i", *[expression.alias(name) for name, expression in check.items()]
                ).collect()
                actual = {int(r["i"]): r for r in rows}
                for index, (raw, initial, cleansed, final) in enumerate(cases):
                    with self.subTest(ansi=ansi, type=semantic_type, value=ascii(raw)):
                        row = actual[index]
                        self.assertEqual(
                            (row["initial_pass"], row["cleansed"], row["recheck_pass"]),
                            (initial, cleansed, final))
                        self.assertFalse(row["blank"])

    def test_null_and_blank_are_blank_not_failures(self):
        from pyspark.sql import functions as F

        frame = self.frame(["v"], [(None,), ("",), ("   ",), ("　\t",)])
        for semantic_type in config.SEMANTIC_TYPES:
            check = semantic_expressions.evaluate(F.col("v"), semantic_type)
            rows = frame.select(
                check["blank"].alias("blank"), check["initial_pass"].alias("initial")).collect()
            self.assertTrue(all(r["blank"] and r["initial"] is False for r in rows))


def _schema_columns(names):
    return [{"column_position": i, "column_name": n} for i, n in enumerate(names, start=1)]


def _inference(names, decisions, physical=None):
    """decisions: {column_name: (semantic_type, semantic_status)}"""
    rows = []
    for position, name in enumerate(names, start=1):
        inferred = (physical or {}).get(name, "STRING")
        row = {
            "schema_id": SCHEMA_ID, "column_position": position, "column_name": name,
            "inferred_data_type": inferred, "inference_status": "SUCCESS",
        }
        if name in decisions:
            row["semantic_type"], row["semantic_status"] = decisions[name]
        rows.append(row)
    return rows


NAMES = ["email", "phone", "birth_date", "memo"]
CONFIRMED = {
    "email": (EMAIL, "CONFIRMED"), "phone": (PHONE, "CONFIRMED"),
    "birth_date": (DOB, "CONFIRMED"),
}
# record_id: email, phone, birth_date, memo
ROWS = {
    "pass": ("user.name+tag@example.co.kr", "010-1234-5678", "1999-01-02", " keep "),
    "fixed": (" user@example.com ", "010 1234 5678", "1999/01/02", "01012345678"),
    "failed": ("user@@example.com", "010-123-456a", "1999-99-99", "1999/01/02"),
    "digits": (None, "01098765432", "1999-02-29", None),
    "blank": ("", "   ", None, "x"),
}


def _bronze_rows(rows):
    return [(*values, record_id, FILE, BATCH) for record_id, values in rows.items()]


_LINEAGE = ["__maps_meta_record_id", "__maps_meta_file_id", "__maps_meta_batch_id"]


def _jvm_only_functions():
    """``dq_runner.F`` with JVM stand-ins for the two technical UDFs.

    The cleanse stand-in is the shared boundary trim. The issues stand-in covers the
    inferred-type rule for the DATE and INTEGER columns used here.
    """
    from pyspark.sql import functions as real_f

    def udf(function, _type):
        if function.__name__ == "cleanse_for_worker":
            return semantic_expressions.trim_value

        def issues(column, inferred):
            bad_date = (inferred == "DATE") & ~semantic_expressions.is_standard(
                semantic_expressions.cleanse_value(column, DOB), DOB)
            bad_integer = (inferred == "INTEGER") & ~column.rlike("^[+-]?[0-9]+$")
            flagged = column.isNotNull() & (column != "") & (bad_date | bad_integer)
            return real_f.when(
                flagged, real_f.array(real_f.lit("DQ_INFERRED_TYPE_FORMAT"))
            ).otherwise(real_f.array().cast("array<string>"))

        return issues

    class Patched:
        def __getattr__(self, name):
            return getattr(real_f, name)

    patched = Patched()
    patched.udf = udf
    return patched


@unittest.skipUnless(_HAS_SPARK, "pyspark가 필요하다")
class DqSemanticFlowTests(_SparkTestCase):
    def setUp(self):
        patcher = mock.patch.object(dq_runner, "F", _jvm_only_functions())
        patcher.start()
        self.addCleanup(patcher.stop)

    def run_dq(self, decisions=CONFIRMED, physical=None, rows=ROWS):
        bronze = self.frame(NAMES + _LINEAGE, _bronze_rows(rows))
        inference = _inference(NAMES, decisions, physical)
        columns = _schema_columns(NAMES)
        targets = dq_identity.select_semantic_targets(columns, inference, SCHEMA_ID)
        run_id = dq_identity.compute_dq_run_id(BATCH, FILE, targets)
        candidate, counts, summaries, semantic = dq_runner.prepare_candidate_rows(
            bronze, BATCH, FILE, columns, inference, run_id, schema_id=SCHEMA_ID)
        published = {r["__maps_meta_record_id"]: r for r in candidate.collect()}
        details = {}
        if semantic["details"] is not None:
            details = {
                (r["record_id"], r["column_position"]): r for r in semantic["details"].collect()}
        by_column = {r["column_name"]: r for r in semantic["columns"]}
        return published, details, by_column, counts, summaries, candidate

    def test_initial_check_cleansing_and_recheck_for_each_type(self):
        for ansi in ("true", "false"):
            with self.subTest(ansi=ansi):
                self.spark.conf.set("spark.sql.ansi.enabled", ansi)
                self._assert_flow()

    def _assert_flow(self):
        physical = {"birth_date": "DATE", "phone": "INTEGER"}
        published, details, columns, counts, summaries, candidate = self.run_dq(physical=physical)
        values = {k: tuple(r[n] for n in NAMES) for k, r in published.items()}
        self.assertEqual(values["pass"], (
            "user.name+tag@example.co.kr", "010-1234-5678", "1999-01-02", "keep"))
        self.assertEqual(values["fixed"][:3], (
            "user@example.com", "010-1234-5678", "1999-01-02"))
        self.assertEqual(values["fixed"][3], "01012345678")  # unjudged column: untouched
        self.assertEqual(values["failed"], (
            "user@@example.com", "010-123-456a", "1999-99-99", "1999/01/02"))
        self.assertEqual(values["digits"][1], "010-9876-5432")  # leading zero kept
        self.assertEqual(values["digits"][2], "1999-02-29")  # never invented

        codes = {k: set(json.loads(r["__maps_dq_warning_codes"])) for k, r in published.items()}
        self.assertEqual(codes["pass"], set())
        self.assertEqual(codes["fixed"], set())
        self.assertEqual(codes["failed"], {
            "DQ_SEMANTIC_EMAIL_FORMAT", "DQ_SEMANTIC_PHONE_FORMAT", "DQ_SEMANTIC_BIRTH_DATE",
            "DQ_INFERRED_TYPE_FORMAT"})
        self.assertEqual(
            codes["digits"], {"DQ_SEMANTIC_BIRTH_DATE", "DQ_INFERRED_TYPE_FORMAT"})
        self.assertEqual(codes["blank"], set())  # NULL and blank are not format failures

        summary = {
            name: (c["evaluated_count"], c["null_or_blank_count"], c["initial_pass_count"],
                   c["initial_fail_count"], c["cleansed_pass_count"], c["final_fail_count"],
                   c["final_result"])
            for name, c in columns.items()
        }
        self.assertEqual(summary["email"], (3, 2, 1, 2, 1, 1, "FAIL"))
        self.assertEqual(summary["phone"], (4, 1, 1, 3, 2, 1, "FAIL"))
        self.assertEqual(summary["birth_date"], (4, 1, 1, 3, 1, 2, "FAIL"))
        self.assertNotIn("memo", columns)

        def outcome(record, position):
            r = details[(record, position)]
            return (r["initial_result"], r["cleansing_rule_ids"], r["recheck_result"],
                    r["final_result"])

        self.assertEqual(outcome("fixed", 1),
                         ("FAIL", "CLN_TRIM_BOUNDARY_WHITESPACE", "PASS", "PASS"))
        self.assertEqual(outcome("fixed", 2),
                         ("FAIL", "CLN_SEMANTIC_PHONE_FORMAT", "PASS", "PASS"))
        self.assertEqual(outcome("fixed", 3),
                         ("FAIL", "CLN_SEMANTIC_DATE_FORMAT", "PASS", "PASS"))
        for position in (1, 2, 3):
            self.assertEqual(outcome("failed", position), ("FAIL", "", "FAIL", "FAIL"))
        self.assertEqual(len(details), 8)
        self.assertFalse(any(record in ("pass", "blank") for record, _ in details))
        detail_text = json.dumps([r.asDict() for r in details.values()])
        for value in ("example", "1234", "1999"):
            self.assertNotIn(value, detail_text)

        # Failed rows stay in candidate: no quarantine or exclusion.
        self.assertEqual(counts["candidate_row_count"], 5)
        self.assertEqual(
            {s["rule_id"]: s["affected_row_count"] for s in summaries}["DQ_SEMANTIC_BIRTH_DATE"], 2)
        self.assertFalse([c for c in candidate.columns if c.startswith("__dq_")])

    def test_unconfirmed_and_legacy_columns_get_no_semantic_rule(self):
        for decisions in (
            {},  # inference rows written before semantic detection
            {name: (kind, "CANDIDATE") for name, (kind, _) in CONFIRMED.items()},
            {name: (kind, "AMBIGUOUS") for name, (kind, _) in CONFIRMED.items()},
        ):
            published, details, columns, _counts, _summaries, _ = self.run_dq(decisions)
            self.assertEqual((details, columns), ({}, {}))
            self.assertEqual(published["fixed"]["phone"], "010 1234 5678")
            self.assertEqual(published["fixed"]["birth_date"], "1999/01/02")
            self.assertEqual(published["fixed"]["email"], "user@example.com")  # technical trim
            self.assertEqual(published["failed"]["__maps_dq_warning_codes"], "[]")

    def test_bronze_without_record_id_still_runs(self):
        bronze = self.frame(["email", *_LINEAGE[1:]], [(" a@b.com ", FILE, BATCH)])
        inference = _inference(["email"], {"email": (EMAIL, "CONFIRMED")})
        candidate, _counts, _summaries, semantic = dq_runner.prepare_candidate_rows(
            bronze, BATCH, FILE, _schema_columns(["email"]), inference, "r", schema_id=SCHEMA_ID)
        self.assertEqual(candidate.collect()[0]["email"], "a@b.com")
        self.assertIsNone(semantic["details"].collect()[0]["record_id"])


@unittest.skipUnless(_HAS_SPARK, "pyspark가 필요하다")
class DqRunIdentityTests(unittest.TestCase):
    def targets(self, decisions, names=NAMES):
        return dq_identity.select_semantic_targets(
            _schema_columns(names), _inference(names, decisions), SCHEMA_ID)

    def run_id(self, decisions):
        return dq_identity.compute_dq_run_id(BATCH, FILE, self.targets(decisions))

    def test_changed_semantic_decision_gives_a_new_run_id(self):
        confirmed = self.run_id(CONFIRMED)
        self.assertEqual(confirmed, self.run_id(dict(CONFIRMED)))
        changed = [
            {},
            {**CONFIRMED, "email": (EMAIL, "AMBIGUOUS")},
            {**CONFIRMED, "memo": (PHONE, "CONFIRMED")},
            {**CONFIRMED, "birth_date": (PHONE, "CONFIRMED")},
        ]
        ids = [self.run_id(d) for d in changed]
        self.assertEqual(len({confirmed, *ids}), 5)

    def test_each_rule_version_changes_the_run_id(self):
        base = self.run_id(CONFIRMED)
        for module, attribute in (
            (dq_identity, "SEMANTIC_RULE_VERSION"),
            (dq_config, "RULE_SET_VERSION"),
            (dq_config, "CLEANSING_SET_VERSION"),
        ):
            targets = self.targets(CONFIRMED)
            with mock.patch.object(module, attribute, "changed"):
                self.assertNotEqual(dq_identity.compute_dq_run_id(BATCH, FILE, targets), base)

    def test_mismatched_metadata_fails_instead_of_hitting_another_column(self):
        rows = _inference(NAMES, CONFIRMED)
        rows[0]["column_name"] = "other"
        with self.assertRaisesRegex(ValueError, "does not match"):
            dq_identity.select_semantic_targets(_schema_columns(NAMES), rows, SCHEMA_ID)
        with self.assertRaisesRegex(ValueError, "schema_id"):
            dq_identity.select_semantic_targets(
                _schema_columns(NAMES), _inference(NAMES, CONFIRMED), "other-schema")

    def test_reuse_requires_the_candidate_to_hold_this_run(self):
        def history(run_id, completed, status="SUCCEEDED"):
            return {"dq_run_id": run_id, "attempt_no": 1, "completed_at": completed,
                    "run_status": status,
                    "publish_status": dq_config.CANDIDATE_PUBLISHED
                    if status == "SUCCEEDED" else "NOT_PUBLISHED"}

        a, b = history("A", 1), history("B", 2)
        self.assertTrue(dq_identity.can_reuse_candidate([a], "A", {"A"}))
        self.assertTrue(dq_identity.can_reuse_candidate([a], "A", set()))  # all rows blank
        self.assertFalse(dq_identity.can_reuse_candidate([a], "A", None))  # table dropped
        self.assertFalse(dq_identity.can_reuse_candidate([a], "B", {"A"}))  # decision changed
        # A -> B -> back to A: the old success of A must not be reused.
        self.assertFalse(dq_identity.can_reuse_candidate([a, b], "A", {"B"}))
        self.assertFalse(dq_identity.can_reuse_candidate([a, b], "A", set()))
        # B wrote the candidate and then failed validation.
        failed = history("B", 2, "FAILED")
        self.assertFalse(dq_identity.can_reuse_candidate([a, failed], "A", {"B"}))


@unittest.skipUnless(_HAS_SPARK, "pyspark가 필요하다")
class DqPersistenceTests(_SparkTestCase):
    def test_details_are_written_once_per_attempt_without_values(self):
        writes = []

        class Writer:
            def __init__(self, frame):
                self.frame, self.options = frame, {}

            def format(self, _):
                return self

            def mode(self, mode):
                self.options["mode"] = mode
                return self

            def option(self, key, value):
                self.options[key] = value
                return self

            def saveAsTable(self, name):
                writes.append((name, self.frame.columns, self.options, self.frame.collect()))

        details = self.spark.sql(
            "SELECT 'r1' record_id, 1 column_position, 'EMAIL' semantic_type")
        for exists in (False, True):
            spark = types.SimpleNamespace(
                catalog=types.SimpleNamespace(tableExists=lambda name, e=exists: e))
            with mock.patch.object(type(details), "write", property(Writer)):
                dq_repository.save_semantic_details(
                    spark, details, dq_run_id="run", attempt_no=2, file_id=FILE, batch_id=BATCH)
        self.assertEqual(writes[0][0], dq_config.DQ_SEMANTIC_DETAIL_TABLE)
        self.assertEqual(writes[0][2], {"mode": "errorifexists"})
        self.assertEqual(writes[1][2], {
            "mode": "overwrite", "replaceWhere": "dq_run_id = 'run' AND attempt_no = 2"})
        self.assertEqual(writes[0][1], [
            "dq_run_id", "attempt_no", "record_id", "column_position", "semantic_type",
            "file_id", "source_batch_id", "recorded_at"])

    def test_orchestrator_saves_semantic_results_before_publishing_and_logs_no_values(self):
        order = []
        frame = mock.MagicMock()
        frame.count.return_value = 1
        frame.filter.return_value = frame
        spark = mock.MagicMock()
        spark.table.return_value = frame
        spark.table.return_value.write.format.return_value.mode.return_value.option.return_value \
            .saveAsTable.side_effect = lambda name: order.append(
            "staging" if "__staging_" in name else "publish")
        counts = {"input_row_count": 1, "candidate_row_count": 1, "excluded_blank_row_count": 0}
        semantic = {"columns": [{"column_position": 1}], "details": object()}

        def run(prepare):
            with mock.patch.object(dq_orchestrator, "prepare_candidate_rows", **prepare), \
                    mock.patch.object(dq_orchestrator, "upsert_run_history"), \
                    mock.patch.object(dq_orchestrator, "save_rule_results"), \
                    mock.patch.object(dq_orchestrator, "save_semantic_results",
                                      side_effect=lambda *a, **k: order.append("columns")), \
                    mock.patch.object(dq_orchestrator, "save_semantic_details",
                                      side_effect=lambda *a, **k: order.append("details")), \
                    mock.patch.object(dq_orchestrator, "F", mock.MagicMock()):
                return dq_orchestrator.run_file_dq(
                    spark=spark, bronze_df=types.SimpleNamespace(columns=["a"]),
                    pipeline_run_id="p", dq_run_id="11111111-2222-3333-4444-555555555555",
                    attempt_no=1, file_id=FILE, batch_id=BATCH, schema_id=SCHEMA_ID,
                    schema_columns=[], inference_rows=[])

        result = run({"return_value": (frame, counts, [], semantic)})
        self.assertEqual(order, ["staging", "columns", "details", "publish"])
        self.assertEqual(result["semantic_results"], semantic["columns"])

        output = io.StringIO()
        with contextlib.redirect_stdout(output), self.assertRaises(RuntimeError):
            run({"side_effect": RuntimeError("bad row: secret.person@example.com")})
        self.assertIn("RuntimeError", output.getvalue())
        self.assertNotIn("secret", output.getvalue())


@unittest.skipUnless(_HAS_SPARK, "pyspark가 필요하다")
class ProfilingSemanticTests(_SparkTestCase):
    def profile(self, decisions, physical):
        bronze = self.frame(NAMES + _LINEAGE, _bronze_rows(ROWS))
        rows = _inference(NAMES, decisions, physical)
        inference = profiling_runner.validate_type_inference(
            SCHEMA_ID, _schema_columns(NAMES), rows)
        saved = {}
        with mock.patch.object(profiling_runner, "_metadata_for_file",
                               return_value=(SCHEMA_ID, _schema_columns(NAMES), inference)), \
                mock.patch.object(profiling_runner, "save_profile_results",
                                  side_effect=lambda _s, profiles, conformance, _t,
                                  display=None: saved.update(
                                      {r["column_name"]: r for r in
                                       profiling_repository.combine_profile_records(
                                           profiles, conformance, display)})):
            records = profiling_runner.run_profiling(self.spark, bronze, BATCH, FILE)
        return records, saved

    def test_invalid_date_does_not_stop_profiling_and_is_counted_on_raw_values(self):
        for ansi in ("true", "false"):
            with self.subTest(ansi=ansi):
                self.spark.conf.set("spark.sql.ansi.enabled", ansi)
                records, saved = self.profile(CONFIRMED, {"birth_date": "DATE", "phone": "INTEGER"})
                self.assertEqual(len(records), 4)
                birth = saved["birth_date"]
                self.assertEqual(
                    (birth["total_count"], birth["null_count"], birth["blank_count"],
                     birth["standard_count"], birth["normalizable_count"], birth["invalid_count"]),
                    (5, 1, 0, 1, 1, 2))
                self.assertEqual(birth["type_invalid_count"], 2)
                email = saved["email"]
                self.assertEqual(
                    (email["null_count"], email["blank_count"], email["standard_count"],
                     email["normalizable_count"], email["invalid_count"]), (1, 1, 1, 1, 1))
                phone = saved["phone"]
                self.assertEqual(
                    (phone["blank_count"], phone["standard_count"], phone["normalizable_count"],
                     phone["invalid_count"]), (1, 1, 2, 1))
                self.assertIsNone(saved["memo"]["semantic_type"])
                self.assertIsNone(saved["memo"]["standard_count"])

    def test_candidate_is_counted_and_other_states_are_not(self):
        _, saved = self.profile({
            "email": (EMAIL, "CANDIDATE"), "phone": (PHONE, "AMBIGUOUS"),
            "birth_date": (None, "NOT_DETECTED")}, None)
        self.assertEqual(saved["email"]["standard_count"], 1)
        self.assertIsNone(saved["phone"]["standard_count"])
        self.assertIsNone(saved["birth_date"]["standard_count"])

    def test_legacy_inference_rows_have_no_semantic_counts(self):
        _, saved = self.profile({}, None)
        self.assertTrue(all(r["semantic_type"] is None for r in saved.values()))


@unittest.skipUnless(_HAS_SPARK, "pyspark가 필요하다")
class TypeInferenceSemanticTests(_SparkTestCase):
    def infer(self, names, rows, **kwargs):
        from type_inference import inference_runner
        from type_inference.inference_json_writer import build_file_schema_payload

        bronze = self.frame(
            names + _LINEAGE[1:], [(*r, FILE, BATCH) for r in rows])
        schema = [{**c, "source_data_type": "string"} for c in _schema_columns(names)]
        # Only the final DataFrame wrapper is replaced (it needs a Python worker);
        # sampling and the top-up query run on the real Spark plan.
        spark = types.SimpleNamespace(createDataFrame=lambda records, schema: records)
        results = inference_runner.infer_file_types(
            spark, bronze, BATCH, FILE, SCHEMA_ID, schema, persist=False, **kwargs)
        payload = build_file_schema_payload(
            BATCH, FILE, SCHEMA_ID, "a" * 64, schema, results)
        return {r["column_name"]: r for r in results}, payload

    def test_physical_and_semantic_types_are_separate_and_small_samples_are_topped_up(self):
        rows = [(f"u{i}@example.com", "1999-01-02", "2024-03-04") for i in range(60)]
        rows[7] = ("u@@example.com", "1999-99-99", "2024-03-04")
        results, payload = self.infer(["email", "birth_date", "상담일"], rows)
        self.assertEqual(
            (results["email"]["inferred_data_type"], results["email"]["semantic_type"],
             results["email"]["semantic_status"]), ("STRING", EMAIL, "CONFIRMED"))
        self.assertEqual(results["birth_date"]["semantic_type"], DOB)
        self.assertEqual(results["birth_date"]["semantic_status"], "CONFIRMED")
        self.assertEqual(results["상담일"]["inferred_data_type"], "DATE")
        self.assertIsNone(results["상담일"]["semantic_type"])
        # The physical type still uses the 10% sample; semantic evidence was topped up.
        self.assertLess(results["email"]["sample_count"], 20)
        self.assertEqual(results["email"]["semantic_valid_count"], 60)
        self.assertEqual(payload["columns"][0]["semantic_status"], "CONFIRMED")

    def test_file_without_semantic_values_keeps_null_fields(self):
        results, _ = self.infer(["amount"], [("1",), ("2",)])
        self.assertIsNone(results["amount"]["semantic_type"])
        self.assertIsNone(results["amount"]["semantic_match_ratio"])

    def test_source_metadata_declares_a_date_of_birth(self):
        results, _ = self.infer(
            ["C1"], [("1999-01-02",)] * 3, source_semantic_types={1: DOB})
        self.assertEqual(results["C1"]["semantic_reason"], "SOURCE_METADATA")


if __name__ == "__main__":
    unittest.main()
