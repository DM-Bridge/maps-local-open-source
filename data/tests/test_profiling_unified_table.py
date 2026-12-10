"""Unified Profiling result table: 1:1 join, single write, migration SQL.

Delta is not available locally, so the writer is a recorder: these tests check
what is written and how, not the Delta commit itself (verify that in Fabric,
docs/profiling-unified-table-migration.md). The replaceWhere predicate and the
migration SELECT / join conditions are evaluated by local Spark.
"""

import re
import sys
import types
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / "fabric/Development_bolyun/004_profiling_blk.Notebook"
sys.path.insert(0, str(NOTEBOOK / "Resources/builtin"))

from profiling import profiling_conformance, profiling_repository, profiling_runner  # noqa: E402
from profiling.profiling_repository import (  # noqa: E402
    PROFILE_TABLE,
    combine_profile_records,
    save_profile_results,
)

try:
    from pyspark.sql import SparkSession
except ImportError:  # pragma: no cover
    SparkSession = None

MIGRATION_SQL = ROOT / "docs/sql/profiling_unify_column_profile.sql"
BASIC_COLUMNS = [
    "batch_id", "file_id", "schema_id", "column_position", "column_name",
    "inferred_data_type", "total_count", "null_count", "empty_count", "distinct_count",
    "distinct_ratio", "min_length", "max_length", "avg_length", "min_value", "max_value",
    "profiled_at",
]
# Column order of the former column_conformance_profile table.
LEGACY_CONFORMANCE_COLUMNS = [
    "batch_id", "file_id", "schema_id", "column_position", "column_name",
    "inferred_data_type", "total_count", "type_invalid_count", "semantic_type",
    "semantic_status", "semantic_rule_version", "null_count", "blank_count",
    "standard_count", "normalizable_count", "invalid_count", "profiled_at",
]
ADDED_COLUMNS = [
    "type_invalid_count", "semantic_type", "semantic_status", "semantic_rule_version",
    "blank_count", "standard_count", "normalizable_count", "invalid_count",
]
DISPLAY_COLUMNS = [
    "display_type", "display_type_reason", "display_rule_version",
    "value_distribution_status", "value_distribution",
]
BATCH = "batch-1"
FILE = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
PROFILED_AT = datetime(2026, 11, 28, 1, 2, 3)


def _profile(position, **changes):
    record = {
        "batch_id": BATCH, "file_id": FILE, "schema_id": "schema-1",
        "column_position": position, "column_name": f"col{position}",
        "inferred_data_type": "STRING", "total_count": 10, "null_count": 2,
        "empty_count": 1, "distinct_count": 5, "distinct_ratio": 0.714286,
        "min_length": 1, "max_length": 9, "avg_length": 4.5, "min_value": None,
        "max_value": None, "profiled_at": PROFILED_AT, "invalid_typed_value_count": 0,
    }
    record.update(changes)
    return record


def _conformance(profile, semantic=False):
    """Built by the production function from fixed aggregation results."""
    inference = {"semantic_type": "EMAIL", "semantic_status": "CONFIRMED"} if semantic else {}
    counts = {"null_count": 2, "blank_count": 2, "standard_count": 6,
              "normalizable_count": 0, "invalid_count": 0}
    stats = {f"semantic_{name}": value for name, value in counts.items()}
    return profiling_conformance.build_conformance_record(profile, inference, stats)


def _pair():
    profiles = [_profile(1), _profile(2, invalid_typed_value_count=3)]
    return profiles, [_conformance(profiles[0], semantic=True), _conformance(profiles[1])]


class _FakeSpark:
    """Records every write. ``columns`` is None while the table does not exist."""

    def __init__(self, columns=None):
        self.columns = columns
        self.writes = []
        self.frames = []
        self.catalog = types.SimpleNamespace(tableExists=lambda _: self.columns is not None)

    def table(self, _):
        fields = [
            types.SimpleNamespace(
                name=name, dataType=types.SimpleNamespace(simpleString=lambda k=kind: k))
            for name, kind in self.columns
        ]
        return types.SimpleNamespace(schema=types.SimpleNamespace(fields=fields))

    def createDataFrame(self, rows, schema):
        self.frames.append(rows)
        spark = self

        class Writer:
            def __init__(self):
                self.options = {}

            def format(self, name):
                self.options["format"] = name
                return self

            def mode(self, mode):
                self.options["mode"] = mode
                return self

            def option(self, key, value):
                self.options[key] = value
                return self

            def saveAsTable(self, name):
                spark.writes.append({
                    "table": name, "options": self.options,
                    "rows": [dict(zip(schema.names, row)) for row in rows],
                })

        return types.SimpleNamespace(write=Writer())


UNIFIED = list(profiling_repository._FIELD_TYPES)


class CombineTests(unittest.TestCase):
    def test_table_keeps_the_basic_columns_first_and_appends_conformance(self):
        names = [name for name, _ in UNIFIED]
        self.assertEqual(names, BASIC_COLUMNS + ADDED_COLUMNS + DISPLAY_COLUMNS)
        self.assertEqual(set(LEGACY_CONFORMANCE_COLUMNS) - set(names), set())

    def test_every_metric_of_both_inputs_is_kept(self):
        profiles, conformance = _pair()
        rows = combine_profile_records(profiles, list(reversed(conformance)))
        self.assertEqual([row["column_position"] for row in rows], [1, 2])
        for row, profile, other in zip(rows, profiles, conformance):
            self.assertEqual(list(row), BASIC_COLUMNS + ADDED_COLUMNS + DISPLAY_COLUMNS)
            # Without display records the column stays unjudged.
            self.assertEqual([row[k] for k in DISPLAY_COLUMNS], [None] * 5)
            self.assertEqual({k: row[k] for k in BASIC_COLUMNS},
                             {k: profile[k] for k in BASIC_COLUMNS})
            self.assertEqual({k: row[k] for k in LEGACY_CONFORMANCE_COLUMNS},
                             {k: other[k] for k in LEGACY_CONFORMANCE_COLUMNS})

    def test_unchecked_null_and_checked_zero_stay_different(self):
        checked, unchecked = combine_profile_records(*_pair())
        self.assertEqual(
            (checked["semantic_type"], checked["standard_count"], checked["invalid_count"]),
            ("EMAIL", 6, 0))
        # empty_count trims spaces only; the checked blank_count also trims tabs etc.
        self.assertEqual((checked["empty_count"], checked["blank_count"]), (1, 2))
        for name in ("semantic_type", "semantic_rule_version", "standard_count",
                     "normalizable_count", "invalid_count"):
            self.assertIsNone(unchecked[name])
        self.assertEqual((unchecked["empty_count"], unchecked["blank_count"]), (1, 1))
        self.assertEqual(unchecked["type_invalid_count"], 3)


class ValidationBeforeWriteTests(unittest.TestCase):
    def assert_rejected(self, profiles, conformance, message):
        spark = _FakeSpark(UNIFIED)
        with self.assertRaisesRegex(ValueError, message):
            save_profile_results(spark, profiles, conformance)
        self.assertEqual((spark.frames, spark.writes), ([], []))

    def test_duplicate_keys(self):
        profiles, conformance = _pair()
        self.assert_rejected(profiles, conformance + [dict(conformance[0])], "duplicate")
        self.assert_rejected(profiles + [dict(profiles[0])], conformance, "duplicate")

    def test_missing_rows_on_either_side(self):
        profiles, conformance = _pair()
        self.assert_rejected(profiles, conformance[:1], "keys differ")
        self.assert_rejected(profiles[:1], conformance, "keys differ")
        self.assert_rejected(profiles, [], "keys differ")
        self.assert_rejected([], conformance, "at least one")
        incomplete = dict(conformance[0])
        del incomplete["type_invalid_count"]
        self.assert_rejected(profiles, [incomplete, conformance[1]], "missing required")

    def test_scope_and_schema_mismatches(self):
        for name, value, message in (
            ("batch_id", "batch-2", "keys differ"),
            ("file_id", "other-file", "keys differ"),
            ("column_position", 3, "keys differ"),
            ("schema_id", "schema-2", "schema_id mismatch"),
        ):
            with self.subTest(name=name):
                profiles, conformance = _pair()
                conformance[1][name] = value
                self.assert_rejected(profiles, conformance, message)
        profiles, conformance = _pair()
        profiles[1]["schema_id"] = conformance[1]["schema_id"] = "schema-2"
        self.assert_rejected(profiles, conformance, "only one schema_id")

    def test_shared_values_must_agree(self):
        for name, value in (("column_name", "x"), ("inferred_data_type", "DATE"),
                            ("total_count", 11), ("null_count", 3),
                            ("profiled_at", datetime(2026, 1, 1))):
            with self.subTest(name=name):
                profiles, conformance = _pair()
                conformance[0][name] = value
                self.assert_rejected(profiles, conformance, f"disagree on .*{name}")

    def test_conformance_count_rules(self):
        for index, name, value, message in (
            (0, "standard_count", 5, "do not add up"),
            (0, "invalid_count", None, "all semantic counts"),
            (1, "invalid_count", 0, "NULL semantic counts"),
            (1, "blank_count", 2, "equal empty_count"),
            (1, "type_invalid_count", None, "type_invalid_count"),
            (1, "type_invalid_count", -1, "type_invalid_count"),
        ):
            with self.subTest(name=name, value=value):
                profiles, conformance = _pair()
                conformance[index][name] = value
                self.assert_rejected(profiles, conformance, message)

    def test_values_that_could_change_the_predicate_are_rejected(self):
        for name in ("batch_id", "file_id"):
            with self.subTest(name=name):
                profiles = [_profile(1, **{name: "x' OR '1'='1"})]
                self.assert_rejected(profiles, [_conformance(profiles[0])], "may contain only")

    def test_old_table_schema_fails_without_writing(self):
        spark = _FakeSpark(list(profiling_repository._BASIC_FIELD_TYPES))
        with self.assertRaisesRegex(ValueError, "migration"):
            save_profile_results(spark, *_pair())
        self.assertEqual((spark.frames, spark.writes), ([], []))


@unittest.skipIf(SparkSession is None, "pyspark is not installed")
class SingleWriteTests(unittest.TestCase):
    def test_existing_table_gets_one_scoped_overwrite(self):
        spark = _FakeSpark(UNIFIED)
        save_profile_results(spark, *_pair())
        self.assertEqual(len(spark.writes), 1)
        write = spark.writes[0]
        self.assertEqual(write["table"], PROFILE_TABLE)
        self.assertEqual(write["options"], {
            "format": "delta", "mode": "overwrite",
            "replaceWhere": f"batch_id = '{BATCH}' AND file_id = '{FILE}'"})
        self.assertEqual(write["rows"], combine_profile_records(*_pair()))

    def test_first_run_creates_the_table_with_one_write(self):
        spark = _FakeSpark()
        save_profile_results(spark, *_pair())
        self.assertEqual(len(spark.writes), 1)
        self.assertEqual(spark.writes[0]["options"],
                         {"format": "delta", "mode": "errorifexists"})
        self.assertEqual(len(spark.writes[0]["rows"]), 2)

    def test_rerun_with_fewer_columns_replaces_the_same_scope(self):
        spark = _FakeSpark(UNIFIED)
        profiles, conformance = _pair()
        save_profile_results(spark, profiles, conformance)
        save_profile_results(spark, profiles[:1], conformance[:1])
        first, second = spark.writes
        self.assertEqual(first["options"], second["options"])
        self.assertEqual([row["column_position"] for row in second["rows"]], [1])


class _Frame:
    columns = ["col1", "col2", "__maps_meta_batch_id", "__maps_meta_file_id"]
    schema = types.SimpleNamespace(fields=[
        types.SimpleNamespace(name=n, dataType=types.SimpleNamespace(simpleString=lambda: "string"))
        for n in columns])

    def filter(self, _):
        return self

    def limit(self, _):
        return self

    def count(self):
        return 1


def _fake_statistics(_frame, groups):
    return [dict(group) for group in groups]


def _fake_distinct(_frame, values):
    return [0] * len(values)


@unittest.skipIf(SparkSession is None, "pyspark is not installed")
class RunnerSaveTests(unittest.TestCase):
    def run_profiling(self, spark, conformance_builder, statistics=None, distinct=None):
        definition = [{"column_position": i, "column_name": f"col{i}"} for i in (1, 2)]
        inference = {i: {"inferred_data_type": "STRING"} for i in (1, 2)}

        class Column:
            def __eq__(self, other):
                return self

        from pyspark.sql import functions

        patches = {
            "_metadata_for_file": {"return_value": ("schema-1", definition, inference)},
            "column_aggregates": {"return_value": ({}, None)},
            "collect_statistics": {"side_effect": statistics or _fake_statistics},
            "count_distinct_values": {"side_effect": distinct or _fake_distinct},
            "assemble_profile": {"side_effect": lambda _stats, **k: _profile(
                k["column_position"], profiled_at=k["profiled_at"])},
            "build_conformance_record": {"side_effect": conformance_builder},
        }
        with mock.patch.object(functions, "col", lambda _: Column()):
            started = [mock.patch.object(profiling_runner, name, **options)
                       for name, options in patches.items()]
            for patcher in started:
                patcher.start()
                self.addCleanup(patcher.stop)
            return profiling_runner.run_profiling(spark, _Frame(), BATCH, FILE)

    def test_one_write_per_file_after_all_columns(self):
        spark = _FakeSpark(UNIFIED)
        seen = []

        def statistics(frame, groups):
            seen.append(len(spark.writes))
            return _fake_statistics(frame, groups)

        def distinct(frame, values):
            seen.append(len(spark.writes))
            return _fake_distinct(frame, values)

        def build(profile, inference, stats):
            seen.append(len(spark.writes))
            return profiling_conformance.build_conformance_record(profile, inference, stats)

        self.assertEqual(len(self.run_profiling(spark, build, statistics, distinct)), 2)
        # One statistics query, one distinct query, then two records: all before the write.
        self.assertEqual(seen, [0, 0, 0, 0])
        self.assertEqual(len(spark.writes), 1)

    def test_failure_in_the_last_conformance_aggregation_writes_nothing(self):
        spark = _FakeSpark(UNIFIED)

        def build(profile, inference, stats):
            if profile["column_position"] == 2:
                raise RuntimeError("secret@example.com")
            return profiling_conformance.build_conformance_record(profile, inference, stats)

        with self.assertRaises(profiling_runner.ProfilingExecutionError) as caught:
            self.run_profiling(spark, build)
        self.assertNotIn("secret", str(caught.exception))
        self.assertEqual(spark.writes, [])

    def test_failure_in_the_last_aggregation_query_writes_nothing(self):
        spark = _FakeSpark(UNIFIED)

        def distinct(_frame, _values):  # after the statistics query succeeded
            raise RuntimeError("secret@example.com")

        with self.assertRaises(profiling_runner.ProfilingExecutionError) as caught:
            self.run_profiling(spark, profiling_conformance.build_conformance_record,
                               distinct=distinct)
        self.assertIn("['col1', 'col2']: RuntimeError", str(caught.exception))
        self.assertNotIn("secret", str(caught.exception))
        self.assertEqual((spark.frames, spark.writes), ([], []))

    def test_join_failure_in_the_runner_writes_nothing(self):
        spark = _FakeSpark(UNIFIED)

        def build(profile, inference, stats):
            record = profiling_conformance.build_conformance_record(profile, inference, stats)
            return {**record, "schema_id": "other"}

        with self.assertRaisesRegex(ValueError, "schema_id mismatch"):
            self.run_profiling(spark, build)
        self.assertEqual(spark.writes, [])


class NotebookTests(unittest.TestCase):
    def test_notebook_and_modules_use_only_the_unified_table(self):
        content = (NOTEBOOK / "notebook-content.py").read_text(encoding="utf-8")
        self.assertEqual(content.count("spark.table(PROFILE_TABLE)"), 1)
        self.assertEqual(content.count("display("), 1)
        sources = [content] + [
            path.read_text(encoding="utf-8")
            for path in (NOTEBOOK / "Resources/builtin/profiling").glob("*.py")]
        for source in sources:
            self.assertNotIn("column_conformance_profile", source)
            self.assertNotIn("CONFORMANCE_TABLE", source)


def _statements():
    text = "\n".join(
        line for line in MIGRATION_SQL.read_text(encoding="utf-8").splitlines()
        if not line.lstrip().startswith("--"))
    return [part.strip() for part in text.split(";") if part.strip()]


def _statement(prefix):
    matches = [s for s in _statements() if s.startswith(prefix)]
    assert len(matches) == 1, (prefix, len(matches))
    return matches[0]


class MigrationSqlTests(unittest.TestCase):
    def test_added_columns_match_the_runtime_schema(self):
        body = _statement("ALTER TABLE").split("ADD COLUMNS (", 1)[1].rsplit(")", 1)[0]
        added = [tuple(item.split()) for item in body.split(",")]
        self.assertEqual(added, [
            (name, kind.upper())
            for name, kind in profiling_repository._CONFORMANCE_FIELD_TYPES])

    def test_backfill_copies_every_added_column(self):
        merge = _statement("MERGE INTO")
        self.assertEqual(
            re.findall(r"t\.(\w+) = s\.(\w+)", merge.split("UPDATE SET", 1)[1]),
            [(name, name) for name in ADDED_COLUMNS])

    def test_no_statement_removes_or_replaces_a_table(self):
        for statement in _statements():
            self.assertNotRegex(
                statement.upper(),
                r"^(DROP|DELETE|TRUNCATE|INSERT|REPLACE|CREATE( OR REPLACE)? TABLE)\b")
            self.assertNotIn("RENAME", statement.upper())


@unittest.skipIf(SparkSession is None, "pyspark is not installed")
class MigrationSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[1]").getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def view(self, name, columns, rows):
        """Temp view built from SQL literals (no Python worker needed)."""
        kinds = dict(profiling_repository._FIELD_TYPES)

        def literal(value, kind):
            if value is None:
                text = "NULL"
            elif isinstance(value, (str, datetime)):
                text = "'" + str(value) + "'"
            else:
                text = str(value)
            return f"CAST({text} AS {kind})"

        selects = [
            "SELECT " + ", ".join(f"{literal(row[c], kinds[c])} AS {c}" for c in columns)
            for row in rows]
        self.spark.sql(" UNION ALL ".join(selects)).createOrReplaceTempView(name)

    def test_replace_predicate_matches_only_this_batch_and_file(self):
        recorder = _FakeSpark(UNIFIED)
        save_profile_results(recorder, *_pair())
        predicate = recorder.writes[0]["options"]["replaceWhere"]
        scopes = [(BATCH, FILE), (BATCH, "other-file"), ("batch-2", FILE)]
        self.view("scopes", ["batch_id", "file_id"],
                  [{"batch_id": b, "file_id": f} for b, f in scopes])
        matched = self.spark.sql(f"SELECT * FROM scopes WHERE {predicate}").collect()
        self.assertEqual([tuple(row) for row in matched], [(BATCH, FILE)])

    def test_compatibility_view_returns_the_old_shape_and_values(self):
        profiles, conformance = _pair()
        rows = combine_profile_records(profiles, conformance)
        # A row saved before the migration that could not be backfilled.
        rows.append({**rows[0], "column_position": 3, **dict.fromkeys(ADDED_COLUMNS)})
        self.view("unified", BASIC_COLUMNS + ADDED_COLUMNS, rows)
        select = _statement("CREATE OR REPLACE VIEW").split(" AS", 1)[1]
        result = self.spark.sql(
            select.replace(PROFILE_TABLE, "unified") + " ORDER BY column_position")
        self.assertEqual(result.columns, LEGACY_CONFORMANCE_COLUMNS)
        self.assertEqual(
            [row.asDict() for row in result.collect()],
            [{name: record[name] for name in LEGACY_CONFORMANCE_COLUMNS}
             for record in conformance])

    def test_backfill_matches_only_rows_from_the_same_run(self):
        profiles = [_profile(i) for i in (1, 2, 3)]
        conformance = [_conformance(p) for p in profiles]
        # Column 2: the old second write failed on a rerun. Column 3: schema changed.
        conformance[1]["profiled_at"] = datetime(2026, 1, 1)
        conformance[2]["schema_id"] = "schema-0"
        self.view("t", BASIC_COLUMNS, profiles)
        self.view("s", LEGACY_CONFORMANCE_COLUMNS, conformance)
        condition = re.search(
            r"\bON (.*?)\bWHEN MATCHED", _statement("MERGE INTO"), re.S).group(1)
        matched = self.spark.sql(
            f"SELECT t.column_position FROM t JOIN s ON {condition}").collect()
        self.assertEqual([row[0] for row in matched], [1])


if __name__ == "__main__":
    unittest.main()
