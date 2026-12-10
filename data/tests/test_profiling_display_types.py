"""Display badges, code/category candidates, value distributions and their privacy rules.

Pure-Python tests need nothing. Spark tests need Java and pyspark; like the other
Spark tests here they build input from SQL literals (no Python worker) and replace
the Delta write with a recorder.
"""

import json
import re
import sys
import types
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "data_pipeline"))
sys.path.insert(
    0, str(ROOT / "fabric/Development_bolyun/004_profiling_blk.Notebook/Resources/builtin")
)

try:  # delta is not installed outside Fabric.
    import delta.tables  # noqa: F401
except ImportError:
    _delta = types.ModuleType("delta")
    _tables = types.ModuleType("delta.tables")
    _tables.DeltaTable = object
    _delta.tables = _tables
    sys.modules["delta"] = _delta
    sys.modules["delta.tables"] = _tables

from profiling import profiling_distribution as dist  # noqa: E402
from profiling import profiling_repository, profiling_runner  # noqa: E402

try:
    from pyspark.sql import SparkSession

    from type_inference import display_type_rules as rules
    from type_inference import inference_repository, inference_runner
    from type_inference.inference_json_writer import build_file_schema_payload
    from dq import dq_identity
    _HAS_SPARK = True
except ImportError:
    _HAS_SPARK = False

MIGRATION_SQL = ROOT / "docs/sql/profiling_add_display_distribution.sql"
BATCH = "batch-1"
FILE = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
SCHEMA_ID = "schema-1"
LINEAGE = [profiling_runner.BRONZE_BATCH_ID_COLUMN, profiling_runner.BRONZE_FILE_ID_COLUMN]


def uuid_of(number):
    return f"123e4567-e89b-12d3-a456-{number:012d}"


def detect(name, values, kind="STRING"):
    result = rules.detect_display_type(name, kind, values)
    return result["display_type"], result["display_type_reason"]


@unittest.skipUnless(_HAS_SPARK, "pyspark가 필요하다")
class LinkAndIdentifierTests(unittest.TestCase):
    def test_web_links_and_storage_references_get_different_labels(self):
        urls = [f"https://example.com/p/{i}?q=1" for i in range(5)]
        uris = [f"abfss://ws@onelake.dfs.fabric.microsoft.com/f/{i}.csv" for i in range(5)]
        self.assertEqual(detect("c", urls), ("URL", "URL_PATTERN"))
        self.assertEqual(detect("c", ["HTTP://EXAMPLE.COM"] * 5), ("URL", "URL_PATTERN"))
        self.assertEqual(detect("c", uris), ("URI", "STORAGE_URI_PATTERN"))
        for value in ("s3://b/k", "wasbs://c@a.blob.core.windows.net/x", "dbfs:/tmp/x",
                      "file:///tmp/x", "sftp://host/x"):
            self.assertEqual(detect("c", [value] * 5)[0], "URI", value)

    def test_mixed_url_and_uri_column_is_uri(self):
        values = ["https://example.com/a"] * 6 + ["abfss://c@a/x"] * 4
        self.assertEqual(detect("link", values), ("URI", "MIXED_LINK_PATTERN"))

    def test_text_around_a_link_and_a_low_match_ratio_are_not_links(self):
        for value in ("see https://example.com", "https://", "https:///path", "www.example.com",
                      "mailto:a@example.com", "https://exa mple.com"):
            self.assertIsNone(detect("c", [value] * 5)[0], value)
        mixed = ["https://example.com/a"] * 8 + ["n/a", "none"]
        self.assertIsNone(detect("c", mixed)[0])
        self.assertIsNone(detect("c", mixed[:-1])[0])  # 8 / 9 is below 0.9
        self.assertEqual(detect("c", ["https://example.com"] * 9 + ["x"])[0], "URL")

    def test_minimum_evidence_depends_on_the_column_name(self):
        two = ["https://example.com/1", "https://example.com/2"]
        self.assertEqual(detect("homepage_url", two)[0], "URL")
        self.assertEqual(detect("c", two), (None, "INSUFFICIENT_EVIDENCE"))
        self.assertEqual(detect("homepage_url", two[:1]), (None, "INSUFFICIENT_EVIDENCE"))
        self.assertEqual(detect("user_uuid", [uuid_of(1), uuid_of(2)])[0], "IDENTIFIER_CANDIDATE")
        self.assertEqual(detect("c", [uuid_of(i) for i in range(4)])[1], "INSUFFICIENT_EVIDENCE")

    def test_uuid_and_prefixed_identifiers(self):
        uuids = [uuid_of(i).upper() for i in range(5)]
        self.assertEqual(detect("c", uuids), ("IDENTIFIER_CANDIDATE", "UUID_PATTERN"))
        ids = [f"INB-{i:06d}" for i in range(1, 4)]
        self.assertEqual(detect("inbound_id", ids),
                         ("IDENTIFIER_CANDIDATE", "PREFIXED_ID_PATTERN"))
        self.assertEqual(detect("접수번호", ids)[0], "IDENTIFIER_CANDIDATE")
        # A repeated foreign key is still an identifier when the name says so.
        self.assertEqual(detect("customer_id", ids * 10)[0], "IDENTIFIER_CANDIDATE")

    def test_prefixed_values_without_an_id_name_need_many_different_values(self):
        many = [f"INB-{i:06d}" for i in range(20)]
        self.assertEqual(detect("c", many[:19]), (None, "INSUFFICIENT_EVIDENCE"))
        self.assertEqual(detect("c", many)[0], "IDENTIFIER_CANDIDATE")
        self.assertEqual(detect("c", many[:5] * 8), (None, "REPEATED_WITHOUT_ID_NAME"))

    def test_codes_numbers_and_dates_are_not_identifiers(self):
        products = [f"PRD-{i:04d}" for i in range(40)]
        for name in ("product_code", "item_cd", "상품코드", "sku", "order_status"):
            self.assertEqual(detect(name, products), (None, "CODE_LIKE_NAME"), name)
        # Unique values alone never make an identifier.
        for values in ([str(i) for i in range(100, 140)],
                       [f"2024-01-{i:02d}" for i in range(1, 29)],
                       [f"{i:08d}" for i in range(40)],
                       [f"A-{i}" for i in range(40)],
                       [f"AB{i:05d}" for i in range(40)]):
            self.assertIsNone(detect("order_id", values)[0], values[0])
        self.assertEqual(detect("order_id", ["1", "2", "3"], "INTEGER"), (None, "NOT_STRING"))
        # Different prefixes or digit counts are not one consistent format.
        self.assertIsNone(detect("id", ["INB-000001", "OUT-000002", "INB-000003"])[0])
        self.assertIsNone(detect("id", ["INB-0001", "INB-000002", "INB-00003"])[0])

    def test_result_has_counts_and_no_source_value(self):
        result = rules.detect_display_type("id", "STRING", ["INB-000001", " INB-000002 ", "",
                                                            None, "INB-000003"])
        self.assertEqual((result["display_type_valid_count"],
                          result["display_type_match_count"]), (3, 3))
        self.assertNotIn("INB", json.dumps(result))

    def test_supplement_is_requested_only_for_small_samples_with_a_clue(self):
        self.assertTrue(rules.needs_more_values("memo", []))
        self.assertTrue(rules.needs_more_values("order_id", ["x"]))
        self.assertTrue(rules.needs_more_values("c", ["https://example.com"]))
        self.assertFalse(rules.needs_more_values("memo", ["plain"]))
        self.assertFalse(rules.needs_more_values("order_id", ["x"] * 20))

    def test_both_notebooks_use_the_same_labels(self):
        self.assertEqual(rules.INFERRED_DISPLAY_TYPES, dist.INFERRED_DISPLAY_TYPES)


def profile(name="status_cd", total=100, nulls=0, empty=0, distinct=3, kind="STRING",
            max_length=2, position=1):
    return {"batch_id": BATCH, "file_id": FILE, "schema_id": SCHEMA_ID,
            "column_position": position, "column_name": name, "inferred_data_type": kind,
            "total_count": total, "null_count": nulls, "empty_count": empty,
            "distinct_count": distinct, "max_length": max_length}


def inferred(**values):
    return {"semantic_type": None, "semantic_status": "NOT_DETECTED",
            "inference_reason": "INVALID_FORMAT", "display_type": None,
            "display_type_reason": "NO_PATTERN",
            "display_type_rule_version": "display-type-1.0.0", **values}


def plan(column=None, **inference):
    result = dist.plan_display(column or profile(), inferred(**inference))
    return result["display_type"], result["value_distribution_status"], result["display_type_reason"]


class CandidateTests(unittest.TestCase):
    def test_code_and_category_candidates(self):
        for name in ("status_cd", "ORDER_STATUS", "Customer_Type__c", "use_yn", "처리상태"):
            self.assertEqual(plan(profile(name))[:2], ("CODE_CANDIDATE", "PROVIDED"), name)
        for name in ("channel", "Consult_Category__c", "회원등급", "grade"):
            self.assertEqual(plan(profile(name))[:2], ("CATEGORY_CANDIDATE", "PROVIDED"), name)

    def test_candidates_without_a_code_or_category_name_get_no_distribution(self):
        hidden = "EXCLUDED_PRIVACY_UNDETERMINED"
        cases = (
            (profile("c"), {}, ("CATEGORY_CANDIDATE", hidden, "LOW_CARDINALITY")),
            (profile("agreed", kind="BOOLEAN"), {},
             ("CATEGORY_CANDIDATE", hidden, "BOOLEAN_VALUES")),
            (profile("c"), {"inference_reason": "LEADING_ZERO"},
             ("CODE_CANDIDATE", hidden, "LEADING_ZERO")),
            (profile("c", total=10, distinct=2, kind="BOOLEAN"), {},
             ("CATEGORY_CANDIDATE", hidden, "BOOLEAN_VALUES")),
            # Long values change nothing: they are never read here.
            (profile("c", max_length=101), {},
             ("CATEGORY_CANDIDATE", hidden, "LOW_CARDINALITY")),
        )
        for column, inference, expected in cases:
            with self.subTest(column=column["column_name"], expected=expected):
                self.assertEqual(plan(column, **inference), expected)
                result = dist.plan_display(column, inferred(**inference))
                self.assertFalse(result["aggregate"])

    def test_large_file_limits(self):
        def status(name, valid, distinct):
            return plan(profile(name, total=valid, distinct=distinct))[1]

        # Within the limits, an unnamed column is a candidate without a distribution.
        self.assertEqual(status("c", 100, 20), "EXCLUDED_PRIVACY_UNDETERMINED")
        self.assertEqual(status("c", 100, 21), "NOT_CANDIDATE")
        self.assertEqual(status("c", 99, 20), "NOT_CANDIDATE")  # ratio above 0.2
        self.assertEqual(status("status_cd", 100, 50), "PROVIDED")
        self.assertEqual(status("status_cd", 100, 51), "NOT_CANDIDATE")
        self.assertEqual(status("status_cd", 40, 21), "NOT_CANDIDATE")  # ratio above 0.5

    def test_small_files_need_a_name_and_a_repeated_value(self):
        self.assertEqual(plan(profile(total=3, distinct=2))[1], "PROVIDED")
        self.assertEqual(plan(profile("c", total=19, distinct=2)),
                         (None, "NOT_CANDIDATE", "SMALL_WITHOUT_NAME"))
        self.assertEqual(plan(profile("c", total=20, distinct=2))[1],
                         "EXCLUDED_PRIVACY_UNDETERMINED")
        self.assertEqual(plan(profile(total=19, distinct=11))[2], "TOO_MANY_VALUES")
        # Missing and blank values do not count towards the size.
        self.assertEqual(plan(profile("c", total=100, nulls=70, empty=11, distinct=2))[2],
                         "SMALL_WITHOUT_NAME")

    def test_all_unique_and_all_missing_columns(self):
        for valid in (3, 100):
            self.assertEqual(plan(profile(total=valid, distinct=valid)),
                             (None, "NOT_CANDIDATE", "NO_REPETITION"))
        self.assertEqual(plan(profile(total=5, nulls=3, empty=2, distinct=0))[:2],
                         (None, "NO_VALID_VALUES"))

    def test_types_and_identifier_names_that_are_not_categories(self):
        for kind in ("DECIMAL", "DATE", "TIMESTAMP", "UNKNOWN"):
            self.assertEqual(plan(profile(kind=kind))[2], "NOT_ELIGIBLE_TYPE", kind)
        self.assertEqual(plan(profile("score", kind="INTEGER"))[2], "INTEGER_WITHOUT_NAME")
        self.assertEqual(plan(profile("status_cd", kind="INTEGER"))[1], "PROVIDED")
        for name in ("customer_id", "Customer_Id__c", "주문번호", "seq"):
            self.assertEqual(plan(profile(name))[2], "IDENTIFIER_NAME", name)
        self.assertEqual(plan(profile("id_type"))[1], "PROVIDED")

    def test_quantity_and_date_names_are_not_categories(self):
        for name in ("qty", "order_qty", "AMT", "unitPrice", "reg_dt", "order_date",
                     "주문수량", "결제금액", "접수일자"):
            self.assertEqual(plan(profile(name))[2], "MEASURE_OR_DATE_NAME", name)
        for name in ("price_type", "date_flag", "amount_cd", "금액구분", "일자유형"):
            self.assertEqual(plan(profile(name))[1], "PROVIDED", name)

    def test_inferred_badges_are_kept_without_a_distribution(self):
        for label in ("URL", "URI", "IDENTIFIER_CANDIDATE"):
            self.assertEqual(plan(display_type=label)[:2], (label, "EXCLUDED_DISPLAY_TYPE"))

    def test_rows_from_before_display_detection_stay_unjudged(self):
        result = dist.plan_display(profile(), {"semantic_status": "NOT_DETECTED"})
        self.assertEqual([result[name] for name in dist.DISPLAY_FIELDS], [None] * 5)
        self.assertFalse(result["aggregate"])


class PrivacyTests(unittest.TestCase):
    def test_semantic_decisions(self):
        for semantic_status in ("CONFIRMED", "CANDIDATE", "AMBIGUOUS", "NO_DATA"):
            result = plan(semantic_type="EMAIL", semantic_status=semantic_status)
            self.assertEqual(result[:2], (None, "EXCLUDED_PERSONAL_DATA"), semantic_status)
        for semantic_status in ("AMBIGUOUS", None):
            self.assertEqual(plan(semantic_status=semantic_status)[:2],
                             (None, "EXCLUDED_PRIVACY_UNDETERMINED"), semantic_status)

    def test_no_semantic_sample_opens_only_named_columns(self):
        self.assertEqual(plan(semantic_status="NO_DATA")[1], "PROVIDED")
        self.assertEqual(plan(profile("c"), semantic_status="NO_DATA")[:2],
                         ("CATEGORY_CANDIDATE", "EXCLUDED_PRIVACY_UNDETERMINED"))

    def test_restricted_names(self):
        for name in (
            "customer_name", "CUST_NM", "name", "FirstName", "username", "고객명", "성명",
            "직원명", "담당자", "manager", "manager_cd", "address", "addr1_addr", "zip_cd",
            "우편번호", "card", "account_cd", "ip", "memo", "comment", "상담내용", "비고",
            "birth_ymd", "email", "휴대폰", "password", "token_type", "religion_cd",
            "disease_type", "종교구분", "salary_grade", "주민등록상태", "customername",
            "CUSTNM", "empnm", "homeaddress", "shipaddr",
        ):
            self.assertTrue(dist.restricted_name(name), name)
            self.assertNotEqual(plan(profile(name))[1], "PROVIDED", name)

    def test_names_that_describe_a_category(self):
        for name in (
            "account_status", "card_type", "address_type", "phone_type", "카드유형",
            "계좌상태", "product_nm", "status_name", "code_name", "상품명", "상태코드명",
            "Customer_Type__c", "Consult_Category__c", "grade", "use_yn", "channel",
            "productname", "codenm",
        ):
            self.assertFalse(dist.restricted_name(name), name)

    def test_value_screen(self):
        for value in (
            "a@example.com", "문의 a@example.com", "https://example.com", "abfss://c@a/x",
            uuid_of(1), "010-1234-5678", "01012345678", "02 123 4567", "+82 10 1234 5678",
            "900101-1234567", "1234-5678-9012-3456", "123456789", "x" * 101,
        ):
            self.assertTrue(dist.screened_value(value), value)
        for value in (
            "A", "001", "00012345", "PRD-000123", "2024-01-01", "승인 대기", "VIP", "x" * 100,
            "1.5", "true",
        ):
            self.assertFalse(dist.screened_value(value), value)


def observed(*top, distinct=None, valid=None):
    return {"top": list(top), "distinct_count": distinct or len(top),
            "valid_count": valid or sum(count for _, count in top)}


class DistributionRecordTests(unittest.TestCase):
    def build(self, column, result):
        return dist.build_display_record(
            column, dist.plan_display(column, inferred()), result)

    def test_counts_ratios_and_missing_values(self):
        column = profile(total=12, nulls=1, empty=1, distinct=3)
        record = self.build(column, observed(("B", 5), ("A", 3), ("C", 2)))
        body = json.loads(record["value_distribution"])
        self.assertEqual(
            (body["valid_count"], body["missing_count"], body["distinct_count"],
             body["other_count"], body["other_distinct_count"], body["other_ratio"],
             body["top_limit"]),
            (10, 2, 3, 0, 0, 0.0, 10))
        self.assertEqual(body["top_values"][0], {"value": "B", "count": 5, "ratio": 0.5})

    def test_values_beyond_the_top_list_are_counted_as_other(self):
        top = [(f"c{i:02d}", 5) for i in range(10)]
        column = profile(total=56, distinct=12)
        record = self.build(column, observed(*top, distinct=12, valid=56))
        body = json.loads(record["value_distribution"])
        self.assertEqual((body["other_count"], body["other_distinct_count"]), (6, 2))
        self.assertEqual(sum(item["count"] for item in body["top_values"]) + body["other_count"],
                         body["valid_count"])

    def test_one_personal_looking_value_withholds_the_whole_list(self):
        record = self.build(profile(total=10, distinct=2),
                            observed(("ok", 9), ("010-1234-5678", 1)))
        self.assertEqual(
            (record["value_distribution_status"], record["value_distribution"],
             record["display_type"]),
            ("WITHHELD_VALUE_SCREEN", None, "CODE_CANDIDATE"))

    def test_long_values_are_not_even_counted(self):
        result = dist.plan_display(profile(max_length=101), inferred())
        self.assertEqual((result["value_distribution_status"], result["aggregate"]),
                         ("WITHHELD_VALUE_SCREEN", False))

    def test_counts_from_a_changed_table_fail(self):
        for result in (observed(("A", 99), distinct=3, valid=99),
                       observed(("A", 100), distinct=2)):
            with self.assertRaisesRegex(RuntimeError, "disagree"):
                self.build(profile(), result)

    def test_largest_possible_json_fits_a_sql_endpoint_string(self):
        # Control characters take the most bytes once escaped.
        top = [("\x01" * 99 + chr(ord("a") + i), 10 ** 15) for i in range(10)]
        column = profile(total=10 ** 17, distinct=50, max_length=100)
        record = self.build(column, observed(*top, distinct=50, valid=10 ** 17))
        self.assertLess(len(record["value_distribution"].encode("utf-8")), 8000)


class RepositoryDisplayTests(unittest.TestCase):
    def setUp(self):
        self.profile = {
            **profile(total=10, distinct=1), "empty_count": 0, "distinct_ratio": 0.1,
            "min_length": 1, "max_length": 1, "avg_length": 1.0, "min_value": None,
            "max_value": None, "profiled_at": datetime(2026, 11, 28),
        }
        self.conformance = {
            **{name: self.profile[name] for name in (
                "batch_id", "file_id", "schema_id", "column_position", "column_name",
                "inferred_data_type", "total_count", "null_count", "profiled_at")},
            "type_invalid_count": 0, "semantic_type": None, "semantic_status": None,
            "semantic_rule_version": None, "blank_count": 0, "standard_count": None,
            "normalizable_count": None, "invalid_count": None,
        }
        self.display = dist.build_display_record(
            self.profile, dist.plan_display(self.profile, inferred()), observed(("A", 10)))

    def combine(self, **changes):
        return profiling_repository.combine_profile_records(
            [self.profile], [self.conformance], [{**self.display, **changes}])

    def test_display_fields_join_the_row_and_format_errors_stay_null(self):
        [row] = self.combine()
        self.assertEqual(row["value_distribution"], self.display["value_distribution"])
        self.assertIsNone(row["invalid_count"])

    def test_inconsistent_display_fields_are_rejected_without_quoting_values(self):
        body = json.loads(self.display["value_distribution"])
        wrong = json.dumps({**body, "other_count": 1})
        cases = (
            ({"value_distribution": None}, "exactly when"),
            ({"value_distribution_status": "NOT_CANDIDATE"}, "exactly when"),
            ({"value_distribution_status": "OTHER"}, "unsupported value_distribution_status"),
            ({"display_type": "EMAIL"}, "unsupported display_type"),
            ({"display_type": "URL"}, "only code and category"),
            ({"display_rule_version": None}, "unjudged"),
            ({"value_distribution": wrong}, "do not add up"),
            ({"value_distribution": "{secret-value"}, "do not add up"),
        )
        for changes, message in cases:
            with self.subTest(changes=list(changes)), self.assertRaisesRegex(
                    ValueError, message) as caught:
                self.combine(**changes)
            self.assertNotIn("secret", str(caught.exception))

    def test_display_rows_must_match_the_profile_rows(self):
        for display in ([], [{**self.display, "column_position": 2}],
                        [self.display, self.display]):
            with self.assertRaisesRegex(ValueError, "display"):
                profiling_repository.combine_profile_records(
                    [self.profile], [self.conformance], display)

    def test_migration_sql_adds_the_columns_the_writer_expects(self):
        sql = MIGRATION_SQL.read_text(encoding="utf-8")
        body = sql.split("ADD COLUMNS (", 1)[1].split(");", 1)[0]
        added = [(name, kind.lower()) for name, kind in
                 (item.split() for item in body.split(","))]
        self.assertEqual(added, list(profiling_repository._DISPLAY_FIELD_TYPES))
        self.assertEqual(profiling_repository._FIELD_TYPES[-5:],
                         profiling_repository._DISPLAY_FIELD_TYPES)
        statements = re.sub(r"--[^\n]*", "", sql)
        for word in ("DROP", "DELETE", "REPLACE", "TRUNCATE", "UPDATE", "OVERWRITE"):
            self.assertNotRegex(statements.upper(), rf"\b{word}\b")
        # The SELECTs also have to run in T-SQL, which counts one DISTINCT column only.
        self.assertNotRegex(statements.upper(), r"COUNT\(DISTINCT[^)]*,")


def literal(value):
    if value is None:
        return "CAST(NULL AS STRING)"
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def sample_columns(rows=60):
    """name -> values; one row per index."""
    def cycle(*values):
        return [values[i % len(values)] for i in range(rows)]

    return {
        "inbound_id": [f"INB-{i:06d}" for i in range(rows)],
        "ref": [uuid_of(i) for i in range(rows)],
        "homepage": cycle("https://example.com/a", "http://example.com/b"),
        "source_file": cycle("abfss://c@a.dfs.core.windows.net/x.csv"),
        "mixed_link": cycle("https://example.com/a", "abfss://c@a/x"),
        "dept_code": cycle("001", "001", "002", "010"),
        "status": cycle("OPEN", "CLOSED", "OPEN", "", "  ", None),
        "product_code": [f"PRD-{i % 4:04d}" for i in range(rows)],
        "customer_name": cycle("Kim Secret", "Lee Secret"),
        # A person's name under a column name that says nothing.
        "col3": cycle("Park Secret", "Choi Secret"),
        "email": cycle("hidden.one@example.com", "hidden.two@example.com"),
        "kind": cycle("A", "010-9999-8888"),
        "serial": [f"value-{i}" for i in range(rows)],
        "empty_type": cycle(None, ""),
        "amount": cycle("1.5", "2.5"),
    }


class _SparkCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.shuffle.partitions", "4").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def bronze(self, columns):
        names = list(columns)
        rows = list(zip(*columns.values()))
        values = ", ".join(
            "(" + ", ".join([*(literal(v) for v in row), literal(BATCH), literal(FILE)]) + ")"
            for row in rows)
        aliases = ", ".join("`" + name.replace("`", "``") + "`" for name in names + LINEAGE)
        return self.spark.sql(f"SELECT * FROM VALUES {values} AS t({aliases})")

    def infer(self, bronze, names):
        schema = [{"column_position": i, "column_name": name, "source_data_type": "string"}
                  for i, name in enumerate(names, start=1)]
        # Only the final DataFrame wrapper is replaced (it needs a Python worker).
        spark = types.SimpleNamespace(createDataFrame=lambda records, schema: records)
        records = inference_runner.infer_file_types(
            spark, bronze, BATCH, FILE, SCHEMA_ID, schema, persist=False)
        return schema, records

    def run_profiling(self, bronze, schema, records):
        """Run profiling on the given inference results; return what was saved."""
        definition = [{k: c[k] for k in ("column_position", "column_name")} for c in schema]
        inference = profiling_runner.validate_type_inference(SCHEMA_ID, definition, records)
        self.saved = saved = []

        def save(_spark, profiles, conformance, _table, display=None):
            saved.extend(profiling_repository.combine_profile_records(
                profiles, conformance, display))

        with mock.patch.object(profiling_runner, "_metadata_for_file",
                               return_value=(SCHEMA_ID, definition, inference)), \
                mock.patch.object(profiling_runner, "save_profile_results", side_effect=save):
            profiling_runner.run_profiling(self.spark, bronze, BATCH, FILE)
        return {row["column_name"]: row for row in saved}


@unittest.skipUnless(_HAS_SPARK, "pyspark가 필요하다")
class CountValuesTests(_SparkCase):
    def count(self, columns, partitions=2):
        from profiling.profiling_functions import column_aggregates

        bronze = self.bronze(columns).repartition(partitions)
        return dist.count_values(
            bronze, [column_aggregates(name, "STRING")[1] for name in columns])

    def test_ties_are_ordered_by_binary_value_in_every_run(self):
        values = ["z"] * 3 + [f"v{i:02d}" for i in range(14, -1, -1) for _ in range(2)]
        values += ["B", "B", "a", "a", "가", "가"]
        expected = [("z", 3), ("B", 2), ("a", 2)] + [(f"v{i:02d}", 2) for i in range(7)]
        for partitions in (1, 5):
            [result] = self.count({"c": values}, partitions)
            self.assertEqual(result["top"], expected, partitions)
            self.assertEqual((result["valid_count"], result["distinct_count"]), (39, 19))

    def test_several_columns_missing_values_and_leading_zeros(self):
        results = self.count({
            "a.b": ["001", "1", "001", " ", "", None],
            "empty": [None, "", "  ", None, "", " "],
            "c`d": ["x ", "x", "x", "\t", None, ""],
        })
        self.assertEqual(results[0]["top"], [("001", 2), ("1", 1)])
        self.assertEqual(results[1], {"valid_count": 0, "distinct_count": 0, "top": []})
        # Same definition of a valid value as distinct_count: only U+0020 is trimmed.
        self.assertEqual(results[2]["top"], [("x", 2), ("\t", 1), ("x ", 1)])


@unittest.skipUnless(_HAS_SPARK, "pyspark가 필요하다")
class EndToEndTests(_SparkCase):
    def run_sample(self):
        columns = sample_columns()
        bronze = self.bronze(columns)
        schema, records = self.infer(bronze, list(columns))
        return self.run_profiling(bronze, schema, records)

    def test_badges_statuses_and_distributions(self):
        rows = self.run_sample()
        actual = {name: (row["display_type"], row["value_distribution_status"])
                  for name, row in rows.items()}
        excluded = "EXCLUDED_DISPLAY_TYPE"
        self.assertEqual(actual, {
            "inbound_id": ("IDENTIFIER_CANDIDATE", excluded),
            "ref": ("IDENTIFIER_CANDIDATE", excluded),
            "homepage": ("URL", excluded),
            "source_file": ("URI", excluded),
            "mixed_link": ("URI", excluded),
            "dept_code": ("CODE_CANDIDATE", "PROVIDED"),
            "status": ("CODE_CANDIDATE", "PROVIDED"),
            "product_code": ("CODE_CANDIDATE", "PROVIDED"),
            "customer_name": (None, "EXCLUDED_PERSONAL_DATA"),
            "email": (None, "EXCLUDED_PERSONAL_DATA"),
            "col3": ("CATEGORY_CANDIDATE", "EXCLUDED_PRIVACY_UNDETERMINED"),
            # "010-..." also starts with a zero, hence the code label.
            "kind": ("CODE_CANDIDATE", "WITHHELD_VALUE_SCREEN"),
            "serial": (None, "NOT_CANDIDATE"),
            "empty_type": (None, "NO_VALID_VALUES"),
            "amount": (None, "NOT_CANDIDATE"),
        })
        status = json.loads(rows["status"]["value_distribution"])
        self.assertEqual(
            (status["valid_count"], status["missing_count"], status["other_count"],
             [(v["value"], v["count"]) for v in status["top_values"]]),
            (30, 30, 0, [("OPEN", 20), ("CLOSED", 10)]))
        codes = json.loads(rows["dept_code"]["value_distribution"])
        self.assertEqual([v["value"] for v in codes["top_values"]], ["001", "002", "010"])
        for row in rows.values():
            # No URL or identifier format check: the format error count stays NULL.
            if row["semantic_type"] is None:
                self.assertIsNone(row["invalid_count"])
            if row["value_distribution"] is None:
                continue
            body = json.loads(row["value_distribution"])
            self.assertEqual(
                sum(v["count"] for v in body["top_values"]) + body["other_count"],
                row["total_count"] - row["null_count"] - row["empty_count"])

    def test_excluded_values_are_not_stored_anywhere(self):
        text = json.dumps(list(self.run_sample().values()), ensure_ascii=False, default=str)
        for secret in ("Secret", "hidden.", "010-9999", "INB-0", "123e4567", "example.com",
                       "abfss://", "value-1"):
            self.assertNotIn(secret, text)

    def test_only_candidates_are_counted_in_one_query(self):
        with mock.patch.object(profiling_runner, "count_values",
                               wraps=dist.count_values) as counted:
            rows = self.run_sample()
        aggregated = [name for name, row in rows.items()
                      if row["value_distribution_status"] in
                      ("PROVIDED", "WITHHELD_VALUE_SCREEN")]
        self.assertEqual(counted.call_count, 1)
        self.assertEqual(len(counted.call_args.args[1]), len(aggregated))

    def test_no_candidate_means_no_extra_query(self):
        bronze = self.bronze({"serial": [f"value-{i}" for i in range(30)]})
        schema, records = self.infer(bronze, ["serial"])
        with mock.patch.object(profiling_runner, "count_values") as counted:
            self.run_profiling(bronze, schema, records)
        counted.assert_not_called()

    def test_a_failed_or_inconsistent_distribution_saves_nothing(self):
        def broken(_frame, _values):
            raise RuntimeError("engine quoted the value Kim Secret")

        def stale(_frame, values):
            return [{"valid_count": 1, "distinct_count": 1, "top": [("x", 1)]}] * len(values)

        for replacement in (broken, stale):
            with self.subTest(replacement.__name__), \
                    mock.patch.object(profiling_runner, "count_values", side_effect=replacement), \
                    self.assertRaises(profiling_runner.ProfilingExecutionError) as caught:
                self.run_sample()
            self.assertEqual(self.saved, [])
            self.assertIn("no results were saved", str(caught.exception))
            self.assertNotIn("Secret", str(caught.exception))

    def test_small_file(self):
        names = ["order_id", "status_cd", "choice", "unique_type"]
        bronze = self.bronze(dict(zip(names, (
            ["INB-000001", "INB-000002", "INB-000003"],
            ["01", "02", "01"],
            ["A", "B", "A"],
            ["A", "B", "C"],
        ))))
        schema, records = self.infer(bronze, names)
        rows = self.run_profiling(bronze, schema, records)
        self.assertEqual(rows["order_id"]["display_type"], "IDENTIFIER_CANDIDATE")
        self.assertEqual(rows["status_cd"]["value_distribution_status"], "PROVIDED")
        self.assertEqual(rows["choice"]["value_distribution_status"], "NOT_CANDIDATE")
        self.assertEqual(rows["unique_type"]["display_type_reason"], "NO_REPETITION")

    def test_old_inference_rows_leave_display_fields_null(self):
        bronze = self.bronze({"status": ["A", "A", "B"]})
        schema, records = self.infer(bronze, ["status"])
        old = [{k: v for k, v in r.items() if not k.startswith("display_")} for r in records]
        [row] = self.run_profiling(bronze, schema, old).values()
        self.assertEqual([row[name] for name in dist.DISPLAY_FIELDS], [None] * 5)


@unittest.skipUnless(_HAS_SPARK, "pyspark가 필요하다")
class UnchangedContractTests(_SparkCase):
    def test_file_schema_json_and_dq_targets_ignore_display_fields(self):
        columns = {
            "email": [f"user{i}@example.com" for i in range(30)],
            "homepage": ["https://example.com/a"] * 30,
            "status": ["A", "B", "C"] * 10,
        }
        schema, records = self.infer(self.bronze(columns), list(columns))
        self.assertEqual(records[1]["display_type"], "URL")
        old = [{k: v for k, v in r.items() if not k.startswith("display_")} for r in records]

        self.assertEqual(
            build_file_schema_payload(BATCH, FILE, SCHEMA_ID, "a" * 64, schema, records),
            build_file_schema_payload(BATCH, FILE, SCHEMA_ID, "a" * 64, schema, old))
        targets = dq_identity.select_semantic_targets(schema, records, SCHEMA_ID)
        self.assertEqual(targets, dq_identity.select_semantic_targets(schema, old, SCHEMA_ID))
        self.assertEqual([t["semantic_type"] for t in targets], ["EMAIL"])

    def test_repository_appends_display_columns_after_the_semantic_ones(self):
        _, records = self.infer(self.bronze({"status": ["A", "A"]}), ["status"])
        statements, frames = [], []

        class Merge:
            def __getattr__(self, _name):
                return lambda *args, **kwargs: self

        def frame(rows, schema):
            frames.append([dict(zip(schema.names, row)) for row in rows])
            return Merge()

        spark = types.SimpleNamespace(
            catalog=types.SimpleNamespace(tableExists=lambda _: True),
            createDataFrame=frame, sql=statements.append,
            table=lambda _: types.SimpleNamespace(
                columns=list(inference_repository.SEMANTIC_FIELD_NAMES)))
        with mock.patch.object(inference_repository, "DeltaTable",
                               types.SimpleNamespace(forName=lambda *_: Merge())):
            inference_repository.save_file_type_inference(spark, records, "meta.inference")

            self.assertEqual(statements, [
                "ALTER TABLE meta.inference ADD COLUMNS (display_type STRING, "
                "display_type_reason STRING, display_type_valid_count BIGINT, "
                "display_type_match_count BIGINT, display_type_rule_version STRING)"])
            [[row]] = frames
            self.assertEqual(
                list(row)[-len(inference_repository.DISPLAY_FIELD_NAMES):],
                list(inference_repository.DISPLAY_FIELD_NAMES))
            self.assertEqual(row["display_type_rule_version"], rules.DISPLAY_TYPE_RULE_VERSION)
            with self.assertRaisesRegex(ValueError, "display_type"):
                inference_repository.save_file_type_inference(
                    spark, [{**records[0], "display_type": "CODE_CANDIDATE"}],
                    "meta.inference")


if __name__ == "__main__":
    unittest.main()
