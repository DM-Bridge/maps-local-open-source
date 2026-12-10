"""Compare the staging DQ publication (baseline) with the cached one on local Delta.

Both versions run on the same Bronze tables and rule catalogs; outputs go to separate
schemas. Export the baseline first, then run one of the two modes::

    git archive <baseline sha> fabric/Development_bolyun | tar -x -C <baseline dir>
    python tests/perf/compare_dq_cache.py equivalence --baseline <baseline dir>
    python tests/perf/compare_dq_cache.py performance --baseline <baseline dir> \
        --rows 1000 500000 --repeat 3 --output result.json

Needs Java, pyspark and delta-spark. This is a measurement tool, not part of the tests.
"""

import argparse
import contextlib
import importlib
import importlib.util
import io
import json
import shutil
import statistics
import sys
import tempfile
import time
import urllib.request
from collections import Counter
from pathlib import Path
from unittest import mock

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, DataFrameWriter, SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
DEV = "fabric/Development_bolyun"
DQ = f"{DEV}/005_dq_run_blk.Notebook/Resources/builtin"
SILVER = f"{DEV}/006_silver_load_blk.Notebook/Resources/builtin"
BATCH_ID = "batch-1"
SCHEMA_ID = "schema-1"
RUN_ID = "11111111-2222-3333-4444-555555555555"
VERSIONS = ("staging", "cache")
# This PC intermittently fails to listen on a local socket; such a sample is discarded.
SOCKET_ERRORS = ("Bad address", "CANNOT_OPEN_SOCKET", "10014")
# column name, inferred type, semantic type
COLUMNS = (
    ("email", "STRING", "EMAIL"), ("phone", "INTEGER", "PHONE"),
    ("birth_date", "DATE", "DATE_OF_BIRTH"), ("quantity", "INTEGER", None),
    ("amount", "DECIMAL", None), ("ordered_on", "DATE", None),
    ("updated_at", "TIMESTAMP", None), ("active", "BOOLEAN", None),
    ("name", "STRING", None), ("address", "STRING", None),
    ("memo", "STRING", None), ("code", "STRING", None),
)
NAMES = [name for name, _, _ in COLUMNS]


def load_package(alias, directory):
    spec = importlib.util.spec_from_file_location(
        alias, directory / "__init__.py", submodule_search_locations=[str(directory)])
    sys.modules[alias] = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sys.modules[alias])


def retry_read(action):
    for number in range(1, 9):
        try:
            return action()
        except Exception as exc:
            if number == 8 or not any(m in str(exc) for m in SOCKET_ERRORS):
                raise
            print(f"  (socket error, read repeated {number})", flush=True)


class Bench:
    def __init__(self, baseline, ui, spark_conf=()):
        sys.path.insert(0, str(ROOT / DQ))  # common, semantic: identical in both versions
        builtins = {"staging": Path(baseline) / DQ, "cache": ROOT / DQ}
        self.dq = {}
        for version, builtin in builtins.items():
            load_package(f"dq_{version}", builtin / "dq")
            self.dq[version] = {
                name: importlib.import_module(f"dq_{version}.{name}")
                for name in ("dq_config", "dq_runner", "dq_orchestrator", "dq_repository")
            }
        load_package("silver_bench", ROOT / SILVER / "silver_load")
        self.silver_config = importlib.import_module("silver_bench.silver_config")
        self.silver_loader = importlib.import_module("silver_bench.silver_loader")
        self.directory = tempfile.mkdtemp(prefix="dq-bench-")
        builder = (
            SparkSession.builder.master("local[4,8]").appName("dq-cache-compare")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.warehouse.dir", Path(self.directory).as_uri())
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.ui.enabled", str(ui).lower())
            .config("spark.ui.showConsoleProgress", "false")
        )
        for setting in spark_conf:
            builder = builder.config(*setting.split("=", 1))
        self.spark = configure_spark_with_delta_pip(builder).getOrCreate()
        self.spark.sparkContext.setLogLevel("ERROR")
        for version, modules in self.dq.items():
            config = modules["dq_config"]
            for name, value in {
                "DQ_RUN_HISTORY_TABLE": f"meta_{version}.dq_run_history",
                "DQ_CHECK_RESULT_TABLE": f"meta_{version}.dq_check_result",
                "DQ_SEMANTIC_DETAIL_TABLE": f"meta_{version}.dq_semantic_detail",
                "CANDIDATE_LAKEHOUSE_NAME": "spark_catalog",
                "CANDIDATE_SCHEMA": f"candidate_{version}",
                "QUARANTINE_SCHEMA": f"quarantine_{version}",
                "QUARANTINE_TABLE": f"spark_catalog.quarantine_{version}.dq_quarantine",
            }.items():
                assert hasattr(config, name), (version, name)
                setattr(config, name, value)

    def close(self):
        self.spark.stop()
        shutil.rmtree(self.directory, ignore_errors=True)

    def reset(self, version):
        self.spark.catalog.clearCache()
        for prefix in ("meta", "candidate", "quarantine", "silver"):
            self.spark.sql(f"DROP DATABASE IF EXISTS {prefix}_{version} CASCADE")
        for prefix in ("meta", "silver"):
            self.spark.sql(f"CREATE DATABASE {prefix}_{version}")

    # -- input ---------------------------------------------------------------

    def bronze(self, file_id, rows, kind, files=4):
        """A Delta Bronze table. ``kind``: mixed, clean, quarantine or blank."""
        self.spark.sql("CREATE DATABASE IF NOT EXISTS bronze")
        n = F.col("id")

        def pick(mask, bad, good):
            return F.when(mask, bad).otherwise(good)

        every = {"mixed": 10, "clean": 0, "quarantine": 1, "blank": 0}[kind]
        bad = (n % every == 0) if every else F.lit(False)
        text = n.cast("string")
        day = F.lpad((n % 28 + 1).cast("string"), 2, "0")
        values = {
            "email": pick(bad, F.concat(F.lit("bad@@"), text),
                          F.concat(F.lit(" user"), text, F.lit("@example.com "))),
            "phone": F.concat(F.lit("010 1234 "), F.lpad((n % 10000).cast("string"), 4, "0")),
            "birth_date": F.concat(F.lit("1990/1/"), day),
            "quantity": pick(n % 7 == 0, F.lit("seven"), text),
            "amount": F.concat(text, F.lit(".25")),
            "ordered_on": F.concat(F.lit("2026-01-"), day),
            "updated_at": F.concat(F.lit("2026-01-"), day, F.lit("T10:20:30Z")),
            "active": pick(n % 2 == 0, F.lit("yes"), F.lit("no")),
            "name": F.concat(F.lit("  name "), text, F.lit("\r\n")),
            "address": F.sha2(text, 256),
            "memo": pick(n % 11 == 0, F.lit("broken � text"), F.sha2(text, 512)),
            "code": pick(n % 13 == 0, F.lit("a\u0001b"), F.concat(F.lit("C-"), text)),
        }
        blank_row = F.lit(True) if kind == "blank" else (
            (n % 25 == 3) if kind == "mixed" else F.lit(False))
        frame = self.spark.range(0, rows, 1, files).select(
            *[pick(blank_row, F.lit(None).cast("string"), values[name]).alias(name)
              for name in NAMES],
            F.concat(F.lit("r"), text).alias("__maps_meta_record_id"),
            F.lit(file_id).alias("__maps_meta_file_id"),
            F.lit(BATCH_ID).alias("__maps_meta_batch_id"),
        )
        table = "bronze.bronze_file_" + file_id.replace("-", "")
        retry_read(lambda: frame.write.format("delta").mode("overwrite").saveAsTable(table))
        return table

    def run_dq(self, version, bronze_table, file_id, attempt_no=1, semantic=True):
        modules = self.dq[version]
        if version == "cache":  # as the notebook does
            bronze_df, _ = modules["dq_repository"].read_pinned_table(self.spark, bronze_table)
        else:
            bronze_df = self.spark.table(bronze_table)
        schema = [{"column_position": i, "column_name": n} for i, n in enumerate(NAMES, 1)]
        inference = [
            {
                "schema_id": SCHEMA_ID, "column_position": i, "column_name": name,
                "inference_status": "SUCCESS", "inferred_data_type": dtype,
                **({"semantic_type": stype, "semantic_status": "CONFIRMED"}
                   if semantic and stype else {}),
            }
            for i, (name, dtype, stype) in enumerate(COLUMNS, 1)
        ]
        with contextlib.redirect_stdout(io.StringIO()):
            return modules["dq_orchestrator"].run_file_dq(
                spark=self.spark, bronze_df=bronze_df, pipeline_run_id="p", dq_run_id=RUN_ID,
                attempt_no=attempt_no, file_id=file_id, batch_id=BATCH_ID,
                schema_id=SCHEMA_ID, schema_columns=schema, inference_rows=inference)

    def silver_load(self, version, file_id):
        config = self.dq[version]["dq_config"]
        with mock.patch.multiple(
            self.silver_config,
            DQ_RUN_HISTORY_TABLE=config.DQ_RUN_HISTORY_TABLE,
            SILVER_LOAD_HISTORY_TABLE=f"meta_{version}.silver_load_history",
            FILE_SCHEMA_MAPPING_TABLE=f"meta_{version}.file_schema_mapping",
            CANDIDATE_LAKEHOUSE_NAME="spark_catalog", CANDIDATE_SCHEMA=config.CANDIDATE_SCHEMA,
            QUARANTINE_TABLE=config.QUARANTINE_TABLE,
            SILVER_LAKEHOUSE_NAME="spark_catalog", SILVER_SCHEMA=f"silver_{version}",
        ), contextlib.redirect_stdout(io.StringIO()):
            summary = self.silver_loader.load_file_to_silver(
                self.spark, pipeline_run_id="p", batch_id=BATCH_ID, file_id=file_id)
            table = self.silver_config.silver_table_identifier(file_id)
        return summary, table

    # -- equivalence ---------------------------------------------------------

    def rows_of(self, table, drop=()):
        if not self.spark.catalog.tableExists(table):
            return None
        frame = self.spark.table(table).drop(*drop)
        return self.snapshot(frame)

    def snapshot(self, frame):
        schema = [(f.name, f.dataType.simpleString(), f.nullable) for f in frame.schema.fields]
        rows = retry_read(frame.collect)
        return schema, Counter(tuple(row) for row in rows)

    def outputs(self, version, file_id, attempts):
        config = self.dq[version]["dq_config"]
        suffix = file_id.replace("-", "")
        candidate = f"spark_catalog.{config.CANDIDATE_SCHEMA}.candidate_file_{suffix}"
        result = {
            "quarantine": self.rows_of(config.QUARANTINE_TABLE, ("quarantined_at",)),
            "check_result": self.rows_of(config.DQ_CHECK_RESULT_TABLE, ("recorded_at",)),
            "semantic_detail": self.rows_of(config.DQ_SEMANTIC_DETAIL_TABLE, ("recorded_at",)),
            "history": self.rows_of(
                config.DQ_RUN_HISTORY_TABLE, ("started_at", "completed_at")),
        }
        history = {row["attempt_no"]: row for row in retry_read(
            self.spark.table(config.DQ_RUN_HISTORY_TABLE)
            .where(f"file_id = '{file_id}'").collect)}
        published = history[attempts[-1]]
        result["candidate"] = self.snapshot(self.spark.sql(
            f"SELECT * FROM {candidate} VERSION AS OF {published['candidate_delta_version']}"))
        summary, silver = retry_read(lambda: self.silver_load(version, file_id))
        result["silver"] = self.rows_of(silver)
        result["silver_summary"] = (summary["status"], summary["loaded_row_count"])
        leftovers = [row["tableName"] for row in retry_read(
            self.spark.sql(f"SHOW TABLES IN {config.CANDIDATE_SCHEMA}").collect)]
        assert leftovers == [candidate.split(".")[-1]], leftovers
        counts = {name: published[name] for name in (
            "input_row_count", "candidate_row_count", "quarantine_row_count",
            "excluded_blank_row_count")}
        return result, counts

    def equivalence(self, rows):
        scenarios = (
            ("clean", "clean", rows, True, False),
            ("partial_quarantine", "mixed", rows, True, False),
            ("all_quarantine", "quarantine", 200, True, False),
            ("all_blank", "blank", 200, True, False),
            ("general_rules_only", "mixed", rows, False, False),
            ("candidate_write_failure_then_retry", "mixed", rows, True, True),
        )
        report, failures = [], 0
        for index, (label, kind, count, semantic, fail_first) in enumerate(scenarios, 1):
            file_id = f"aaaaaaaa-0000-0000-0000-{index:012d}"
            table = self.bronze(file_id, count, kind)
            for sample in range(1, 5):
                try:
                    results, counts = {}, {}
                    for version in VERSIONS:
                        self.reset(version)
                        attempts = [1]
                        if fail_first:
                            self.fail_candidate_write(version, table, file_id, semantic)
                            attempts = [1, 2]
                        self.run_dq(version, table, file_id, attempts[-1], semantic)
                        results[version], counts[version] = self.outputs(
                            version, file_id, attempts)
                    break
                except Exception as exc:
                    if sample == 4 or not any(m in str(exc) for m in SOCKET_ERRORS):
                        raise
                    print(f"  {label}: repeated after a socket error", flush=True)
            different = [key for key in results["staging"]
                         if results["staging"][key] != results["cache"][key]]
            sizes = {
                key: (None if value is None else sum(value[1].values()))
                for key, value in results["cache"].items() if key != "silver_summary"
            }
            failures += bool(different)
            report.append({"scenario": label, "counts": counts["cache"], "compared_rows": sizes,
                           "different": different})
            print(json.dumps(report[-1]), flush=True)
        print(f"equivalence: {len(report) - failures}/{len(report)} scenarios identical")
        return {"scenarios": report, "identical": not failures}

    def fail_candidate_write(self, version, table, file_id, semantic):
        config = self.dq[version]["dq_config"]
        target = (f"spark_catalog.{config.CANDIDATE_SCHEMA}.candidate_file_"
                  + file_id.replace("-", ""))
        real = DataFrameWriter.saveAsTable

        def save(writer, name, *args, **kwargs):
            if name == target:
                raise RuntimeError("injected candidate failure")
            return real(writer, name, *args, **kwargs)

        with mock.patch.object(DataFrameWriter, "saveAsTable", save):
            try:
                self.run_dq(version, table, file_id, 1, semantic)
            except RuntimeError as exc:
                if "injected" not in str(exc):
                    raise
                return
        raise AssertionError("the injected failure did not happen")

    # -- performance ---------------------------------------------------------

    def ui(self, path):
        sc = self.spark.sparkContext
        url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/{path}"
        with urllib.request.urlopen(url, timeout=60) as response:
            return json.load(response)

    def stage_totals(self, after):
        time.sleep(1.0)  # the status store is updated asynchronously
        stages = [s for s in self.ui("stages") if s["stageId"] > after]
        return {
            name: sum(s[name] for s in stages)
            for name in ("memoryBytesSpilled", "diskBytesSpilled", "numFailedTasks")
        } | {"stages": len(stages)}

    def cache_state(self):
        """What the Spark UI storage tab shows."""
        infos = self.spark.sparkContext._jsc.sc().getRDDStorageInfo()
        return [
            {"memory_bytes": i.memSize(), "disk_bytes": i.diskSize(),
             "cached_partitions": i.numCachedPartitions(), "partitions": i.numPartitions()}
            for i in infos
            if i.numCachedPartitions() and not i.name().startswith("Delta Table State")
        ]

    def measure(self, version, table, file_id, rows):
        modules = self.dq[version]
        orchestrator, runner = modules["dq_orchestrator"], modules["dq_runner"]
        times, writes, caches, staging_commits = Counter(), [], [], []
        times.update(evaluate=0.0, delta_save=0.0, cache_release=0.0)
        depth = [0]
        overhead = [0.0]  # time spent on measuring inside the run
        calls = self.spark.sparkContext.accumulator(0)

        def timed(category, function, label=None):
            def wrapper(*args, **kwargs):
                outer = depth[0] == 0
                depth[0] += 1
                start = time.perf_counter()
                try:
                    return function(*args, **kwargs)
                finally:
                    depth[0] -= 1
                    elapsed = time.perf_counter() - start
                    if outer:
                        times[category] += elapsed
            return wrapper

        real_save = DataFrameWriter.saveAsTable

        def save(writer, name, *args, **kwargs):
            start = time.perf_counter()
            try:
                return timed("delta_save", real_save)(writer, name, *args, **kwargs)
            finally:
                writes.append((name.split(".")[-1], time.perf_counter() - start))

        build = runner.build_dq_worker_functions

        def counting(rule_ids):
            cleanse, issues = build(rule_ids)

            def counted(value):
                calls.add(1)
                return cleanse(value)

            return counted, issues

        real_sql = SparkSession.sql

        def sql(session, statement, *args, **kwargs):
            if not (statement.startswith("DROP TABLE") and "__staging_" in statement):
                return real_sql(session, statement, *args, **kwargs)
            # Read the staging table's history before it disappears.
            start = time.perf_counter()
            name = statement.split()[-1]
            if self.spark.catalog.tableExists(name):
                history = real_sql(session, f"DESCRIBE HISTORY {name}").collect()
                staging_commits.append(len(history))
            overhead[0] += time.perf_counter() - start
            return timed("delta_save", real_sql)(session, statement, *args, **kwargs)

        def observed(function):
            def wrapper(*args, **kwargs):
                start = time.perf_counter()
                caches.extend(self.cache_state())
                overhead[0] += time.perf_counter() - start
                return function(*args, **kwargs)
            return wrapper

        patches = [
            mock.patch.object(DataFrameWriter, "saveAsTable", save),
            mock.patch.object(SparkSession, "sql", sql),
            mock.patch.object(runner, "build_dq_worker_functions", counting),
            mock.patch.object(orchestrator, "prepare_candidate_rows",
                              timed("evaluate", orchestrator.prepare_candidate_rows)),
            *[mock.patch.object(orchestrator, name, timed("delta_save", getattr(orchestrator, name)))
              for name in ("upsert_run_history", "save_semantic_details",
                           "ensure_quarantine_table", "write_quarantine",
                           "ensure_candidate_schema")],
            mock.patch.object(orchestrator, "save_check_results",
                              observed(timed("delta_save", orchestrator.save_check_results))),
            mock.patch.object(DataFrame, "unpersist",
                              timed("cache_release", DataFrame.unpersist)),
        ]
        self.reset(version)
        # Existing shared tables, as in a workspace that has run before.
        warm = "eeeeeeee-0000-0000-0000-000000000000"
        retry_read(lambda: self.run_dq(version, self.warm_table, warm))
        before = max((s["stageId"] for s in self.ui("stages")), default=-1) if self.has_ui else -1
        for patch in patches:
            patch.start()
        try:
            start = time.perf_counter()
            result = self.run_dq(version, table, file_id)
            total = time.perf_counter() - start - overhead[0]
        finally:
            for patch in reversed(patches):
                patch.stop()
        stages = self.stage_totals(before) if self.has_ui else {}
        assert not self.cache_state(), "the run left cached data"
        evaluate, save_time = times["evaluate"], times["delta_save"]
        sample = {
            "version": version, "rows": rows,
            "seconds": {
                "evaluate": evaluate, "delta_save": save_time,
                "verify": total - evaluate - save_time - times["cache_release"],
                "cache_release": times["cache_release"], "total": total,
            },
            "writes": [(name, seconds) for name, seconds in writes],
            "staging_table_commits": sum(staging_commits),
            "udf_calls_per_value": calls.value / (rows * len(NAMES)),
            "cache": max(caches, key=lambda c: c["memory_bytes"] + c["disk_bytes"], default=None),
            **stages,
            "counts": result["counts"],
        }
        return sample

    def performance(self, sizes, repeat):
        self.has_ui = self.spark.sparkContext.uiWebUrl is not None
        self.warm_table = self.bronze("eeeeeeee-0000-0000-0000-000000000000", 100, "mixed")
        samples = []
        for number, rows in enumerate(sizes, 1):
            file_id = f"bbbbbbbb-0000-0000-0000-{number:012d}"
            table = self.bronze(file_id, rows, "mixed", files=8 if rows >= 50000 else 2)
            # round 0 warms up the JVM and is not reported; the order alternates.
            for round_ in range(repeat + 1):
                order = VERSIONS if round_ % 2 else VERSIONS[::-1]
                for version in order:
                    for attempt in range(1, 5):
                        try:
                            sample = self.measure(version, table, file_id, rows)
                        except Exception as exc:
                            if attempt == 4 or not any(m in str(exc) for m in SOCKET_ERRORS):
                                raise
                            print("  sample discarded after a socket error", flush=True)
                            continue
                        if sample.get("numFailedTasks") and attempt < 4:
                            print("  sample discarded: failed tasks", flush=True)
                            continue
                        break
                    if round_:
                        sample["round"] = round_
                        samples.append(sample)
                        print(json.dumps(sample), flush=True)
        summary = []
        for rows in sizes:
            for version in VERSIONS:
                group = [s for s in samples if s["rows"] == rows and s["version"] == version]
                summary.append({
                    "rows": rows, "version": version, "samples": len(group),
                    "median_seconds": {
                        key: round(statistics.median(s["seconds"][key] for s in group), 2)
                        for key in group[0]["seconds"]},
                    "total_range": [round(f(s["seconds"]["total"] for s in group), 2)
                                    for f in (min, max)],
                    "median_write_seconds": {
                        name: round(statistics.median(
                            sum(t for n, t in s["writes"] if n == name) for s in group), 2)
                        for name in sorted({n for s in group for n, _ in s["writes"]})},
                    "writes_per_run": sorted(Counter(
                        name for name, _ in group[0]["writes"]).items()),
                    "staging_table_commits": group[0]["staging_table_commits"],
                    "udf_calls_per_value": round(statistics.median(
                        s["udf_calls_per_value"] for s in group), 2),
                    "cache": group[0]["cache"],
                    "disk_spill_bytes": max(s.get("diskBytesSpilled", 0) for s in group),
                    "memory_spill_bytes": max(s.get("memoryBytesSpilled", 0) for s in group),
                })
                print(json.dumps(summary[-1]), flush=True)
        return {"summary": summary, "samples": samples}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("equivalence", "performance"))
    parser.add_argument("--baseline", required=True, help="directory of the git archive export")
    parser.add_argument("--rows", type=int, nargs="+", default=[2000])
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--output")
    parser.add_argument("--spark-conf", action="append", default=[], metavar="KEY=VALUE",
                        help="extra Spark setting, e.g. a small spark.memory.fraction")
    args = parser.parse_args()
    bench = Bench(args.baseline, ui=args.mode == "performance", spark_conf=args.spark_conf)
    try:
        result = (bench.equivalence(args.rows[0]) if args.mode == "equivalence"
                  else bench.performance(args.rows, args.repeat))
    finally:
        bench.close()
    if args.output:
        Path(args.output).write_text(json.dumps(result, indent=1), encoding="utf-8")
    sys.exit(0 if result.get("identical", True) else 1)


if __name__ == "__main__":
    main()
