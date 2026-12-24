# 2026-12-24(목) [Gold 테이블을 대상 DB로 내보내려고] export 실행 경로 추가
# 2026-12-21(월) [Gold 적재와 CSV 내보내기를 매핑과 같은 방식으로 실행하려고] gold 실행 경로를 mapping과 함께 처리하도록 수정
# 2026-12-11(금) [웹 백엔드가 Fabric 대신 파이프라인을 실행하고 결과를 읽을 수 있도록] 파일 추가
from __future__ import annotations

import json
import hashlib
import hmac
import os
import re
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

RUNNER = Path(__file__).with_name("notebook_runner.py")
NOTEBOOKS = Path(os.environ.get("MAPS_NOTEBOOKS_DIR", "/app/data/fabric/Development_bolyun"))
LAKEHOUSE = Path(os.environ.get("MAPS_LAKEHOUSE_ROOT", "/data/lakehouse"))
WAREHOUSE = Path(os.environ.get("MAPS_WAREHOUSE", "/data/warehouse"))
RUN_DIR = Path(os.environ.get("MAPS_RUN_DIR", "/data/runs"))
MAX_PARALLEL = int(os.environ.get("MAPS_MAX_PARALLEL_RUNS", "2"))

PIPELINES = ("bronze", "profiling", "silver", "bronze_delete")
READ_ONLY_SQL = re.compile(r"^\s*(select|with|show|describe)\b", re.IGNORECASE)

slots = threading.Semaphore(MAX_PARALLEL)
runs: dict[str, dict] = {}
runs_lock = threading.Lock()
_spark = None
_spark_lock = threading.Lock()


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def file_ids_of(params: dict) -> list[str]:
    raw = params.get("files", params.get("file_ids", []))
    items = json.loads(raw) if isinstance(raw, str) and raw.strip() else raw
    ids = []
    for item in items or []:
        ids.append(item["file_id"] if isinstance(item, dict) else str(item))
    return ids


def plan(pipeline: str, run_id: str, params: dict) -> list[tuple[str, str, dict[str, str]]]:
    batch = str(params.get("batch_id", ""))
    if pipeline == "bronze":
        return [("Bronze_Load", "00_bronze_load Copy_blk", {
            "customer_name": str(params["customer_name"]), "customer_id": str(params["customer_id"]),
            "ingest_date": str(params["ingest_date"]), "batch_id": batch, "pipeline_run_id": run_id,
            "files": params["files"] if isinstance(params.get("files"), str) else json.dumps(params.get("files", [])),
        })]
    if pipeline == "profiling":
        steps = []
        for file_id in file_ids_of(params):
            tag = file_id[:8]
            steps += [
                (f"Schema_Management {tag}", "001_schema_management_blk", {"file_id": file_id}),
                (f"Data_Type_inference {tag}", "003_type_inference_blk", {"batch_id": batch, "file_id": file_id}),
                (f"Profiling {tag}", "004_profiling_blk", {"batch_id": batch, "file_id": file_id}),
                (f"Technical_dq {tag}", "005_dq_run_blk", {
                    "pipeline_run_id": run_id, "batch_id": batch, "file_id": file_id,
                    "dq_run_id": "", "attempt_no": "0", "run_kind": "INITIAL"}),
            ]
        return steps
    if pipeline == "silver":
        return [("Silver_Load", "006_silver_load_blk", {
            "pipeline_run_id": run_id, "batch_id": batch, "file_ids": json.dumps(file_ids_of(params)),
        })]
    return [("Bronze_Delete", "bronze_delete_blk", {
        "file_id": str(params["file_id"]), "batch_id": batch, "customer_id": str(params["customer_id"])})]


def save(run: dict) -> None:
    RUN_DIR.mkdir(parents=True, exist_ok=True)
    path = RUN_DIR / f"{run['run_id']}.json"
    pending = path.with_suffix(".pending")
    pending.write_text(json.dumps(run, ensure_ascii=False), encoding="utf-8")
    pending.replace(path)


def execute(run: dict, steps: list[tuple[str, str, dict[str, str]]]) -> None:
    with slots:
        run["status"] = "running"
        run["startedAt"] = now()
        save(run)
        for name, notebook, params in steps:
            step = next(s for s in run["steps"] if s["name"] == name)
            step["status"] = "running"
            save(run)
            command = [
                sys.executable, str(RUNNER), str(NOTEBOOKS / f"{notebook}.Notebook"),
                "--lakehouse-root", str(LAKEHOUSE), "--warehouse", str(WAREHOUSE),
            ]
            for key, value in params.items():
                command += ["--param", f"{key}={value}"]
            result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8")
            if result.returncode != 0:
                step["status"] = "failed"
                tail = (result.stderr or result.stdout).strip().splitlines()[-6:]
                run.update(status="failed", failureReason=f"{name}: " + " | ".join(tail), endedAt=now())
                save(run)
                return
            step["status"] = "succeeded"
            save(run)
        run.update(status="succeeded", endedAt=now())
        save(run)


def start_run(pipeline: str, params: dict) -> dict:
    run_id = str(uuid.uuid4())
    steps = plan(pipeline, run_id, params)
    run = {
        "run_id": run_id, "pipeline": pipeline, "status": "running", "startedAt": None, "endedAt": None,
        "failureReason": None, "steps": [{"name": name, "status": "queued"} for name, _n, _p in steps],
    }
    with runs_lock:
        runs[run_id] = run
    save(run)
    threading.Thread(target=execute, args=(run, steps), daemon=True).start()
    return run


def load_run(run_id: str) -> dict | None:
    with runs_lock:
        if run_id in runs:
            return runs[run_id]
    path = RUN_DIR / f"{run_id}.json"
    if not path.is_file():
        return None
    run = json.loads(path.read_text(encoding="utf-8"))
    if run["status"] in {"running", "queued"}:
        run.update(status="failed", failureReason="worker가 다시 시작되어 실행이 중단되었습니다.")
    return run


def start_mapping(job_id: str, payload: dict, pipeline: str = "mapping") -> str:
    from data_pipeline.mapping_run.mapping_contracts import ExecutionRequest
    if pipeline == "export":
        import export_db_runner
        export_db_runner.validate(payload)
    else:
        ExecutionRequest.from_mapping(payload["request"] if pipeline == "gold" else payload)
    if pipeline == "gold" and str(uuid.UUID(payload["mappingRunId"])) != payload["mappingRunId"]:
        raise ValueError("Invalid mapping run identifier")
    if str(uuid.UUID(job_id)) != job_id or uuid.UUID(job_id).int == 0:
        raise ValueError("Invalid mapping dispatch identifier")
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    job = {"run_id": job_id, "pipeline": pipeline, "requestDigest": digest, "status": "queued", "queuedAt": now()}
    with runs_lock:
        path = RUN_DIR / f"{job_id}.json"
        existing = runs.get(job_id)
        if existing is None and path.is_file():
            existing = json.loads(path.read_text(encoding="utf-8"))
        if existing is not None:
            if existing["pipeline"] != pipeline or existing.get("requestDigest") != digest:
                raise ValueError("Mapping dispatch differs from the saved request")
            return job_id
        save(job)
        runs[job_id] = job
    threading.Thread(target=execute_mapping, args=(job, payload, time.monotonic()), daemon=True).start()
    return job_id


def execute_mapping(job: dict, payload: dict, queued_at: float) -> None:
    with _mapping_lock, slots:
        acquired_at = time.monotonic()
        job.update(status="running", startedAt=now())
        save(job)
        start = time.monotonic()
        timings = {"queueMs": round((acquired_at - queued_at) * 1000),
                   "runningStateWriteMs": round((start - acquired_at) * 1000)}
        try:
            if job["pipeline"] == "gold":
                import gold_runner as runner
            elif job["pipeline"] == "export":
                import export_db_runner as runner
            else:
                import mapping_runner as runner
            imported_at = time.monotonic()
            timings["moduleImportMs"] = round((imported_at - start) * 1000)
            session = spark().newSession()
            spark_ready = time.monotonic()
            timings["sparkSessionMs"] = round((spark_ready - imported_at) * 1000)
            result = runner.run(session, payload, job["run_id"], timings)
            job.update(status="succeeded", result=result)
        except Exception as exc:
            job.update(status="failed", error=getattr(exc, "code", type(exc).__name__))
            print(f"[{job['pipeline'].upper()}_RUN] failed: {job['error']}", flush=True)
        else:
            job["sparkReadyMs"] = round((spark_ready - start) * 1000)
        finally:
            job.update(endedAt=now(), elapsedMs=round((time.monotonic() - start) * 1000), timings=timings)
            save(job)


_mapping_lock = threading.Lock()


def spark():
    global _spark
    with _spark_lock:
        if _spark is None:
            import notebook_runner

            _spark = notebook_runner.build_spark(WAREHOUSE.resolve(), os.environ.get("MAPS_QUERY_DRIVER_MEMORY"))
            notebook_runner.ensure_default_databases(_spark)
        return _spark


def query(sql: str, args: dict | None) -> dict:
    if not READ_ONLY_SQL.match(sql) or ";" in sql.rstrip().rstrip(";"):
        raise ValueError("조회 문장만 실행할 수 있습니다.")
    frame = spark().sql(sql, args=args or None)
    columns = frame.columns
    return {"columns": columns, "rows": [list(row) for row in frame.collect()]}


def bronze_tables(batch_id: str) -> dict:
    session = spark()
    database = "LH_MAPS_Bronze__dbo"
    rows = []
    for table in session.catalog.listTables(database):
        if not re.fullmatch(r"bronze_file_[0-9a-f]{32}", table.name):
            continue
        columns = [c.name for c in session.catalog.listColumns(table.name, database)]
        if "__maps_meta_batch_id" not in columns or "__maps_meta_source_file_name" not in columns:
            continue
        found = session.sql(
            "SELECT COUNT(*) AS n, MIN(CAST(`__maps_meta_source_file_name` AS STRING)) AS f "
            f"FROM `{database}`.`{table.name}` WHERE CAST(`__maps_meta_batch_id` AS STRING) = :b",
            args={"b": batch_id},
        ).first()
        if found["n"]:
            visible = [c for c in columns if not c.startswith("__maps_meta_")]
            rows.append([table.name, found["f"] or "", found["n"], "\x1f".join(visible)])
    return {"columns": ["name", "source_file_name", "row_count", "columns"], "rows": rows}


def bronze_schemas(file_ids: list[str]) -> dict:
    # The API has already matched these immutable file IDs to its SQL batch inventory.
    if not isinstance(file_ids, list) or not 0 < len(file_ids) <= 32:
        raise ValueError("Invalid file selection")
    session = spark()
    database = "LH_MAPS_Bronze__dbo"
    rows = []
    for file_id in file_ids:
        key = uuid.UUID(file_id)
        if str(key) != file_id or not key.int:
            raise ValueError("Invalid file ID")
        name = f"bronze_file_{key.hex}"
        if session.catalog.tableExists(f"{database}.{name}"):
            columns = session.table(f"{database}.{name}").columns
            if {"__maps_meta_batch_id", "__maps_meta_file_id"} <= set(columns):
                rows.append([file_id, name, "\x1f".join(col for col in columns if not col.startswith("__maps_meta_"))])
    return {"columns": ["file_id", "name", "columns"], "rows": rows}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        sys.stderr.write("%s %s\n" % (self.address_string(), fmt % args))

    def send_json(self, code: int, body) -> None:
        data = json.dumps(body, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Connection", "close")
        self.close_connection = True
        self.end_headers()
        self.wfile.write(data)

    def read_json(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(length) or b"{}")

    def mapping_authorized(self) -> bool:
        if os.environ.get("MAPS_LOCAL_MAPPING_ENABLED", "").lower() != "true":
            return False
        from mapping_runner import worker_token
        supplied = self.headers.get("Authorization", "")
        try:
            return len(supplied) == 71 and supplied.startswith("Bearer ") and hmac.compare_digest(supplied[7:], worker_token())
        except (OSError, TypeError, UnicodeError):
            return False

    def do_GET(self):
        parts = urlsplit(self.path).path.strip("/").split("/")
        if parts == ["health"]:
            return self.send_json(200, {"status": "ok"})
        if len(parts) == 3 and parts[0] in ("mapping", "gold", "export") and parts[1] == "runs":
            if not self.mapping_authorized():
                return self.send_json(403, {"error": "Forbidden"})
            job_id = parts[2]
            if not re.fullmatch(r"[a-f0-9-]{36}", job_id):
                return self.send_json(404, {"error": "Not found"})
            job = load_run(job_id)
            if job is not None and job["pipeline"] == parts[0]:
                return self.send_json(200, {"runId": job_id, "status": job["status"]})
            return self.send_json(404, {"error": "Not found"})
        if len(parts) == 4 and parts[0] == "pipelines" and parts[2] == "runs":
            run = load_run(parts[3])
            if run is None or run["pipeline"] != parts[1]:
                return self.send_json(404, {"error": "실행을 찾을 수 없습니다."})
            return self.send_json(200, {k: run[k] for k in ("status", "startedAt", "endedAt", "failureReason", "steps")})
        self.send_json(404, {"error": "경로를 찾을 수 없습니다."})

    def spark_lookup(self, read, *args):
        if self.headers.get("X-Maps-Measure-Spark-Jobs") != "1":
            return self.send_json(200, read(*args))
        from mapping_runner import mapping_job_metrics

        timings = {}
        with mapping_job_metrics(spark(), f"lookup-{uuid.uuid4()}", timings):
            result = read(*args)
        return self.send_json(200, {**result, **timings})

    def do_POST(self):
        parts = urlsplit(self.path).path.strip("/").split("/")
        try:
            if len(parts) == 3 and parts[0] in ("mapping", "gold", "export") and parts[1] == "runs":
                if not self.mapping_authorized():
                    return self.send_json(403, {"error": "Forbidden"})
                if not 0 < int(self.headers.get("Content-Length") or 0) <= 16384:
                    return self.send_json(400, {"error": "Invalid mapping request"})
                return self.send_json(202, {"runId": start_mapping(parts[2], self.read_json(), parts[0])})
            body = self.read_json()
            if len(parts) == 3 and parts[0] == "pipelines" and parts[2] == "runs" and parts[1] in PIPELINES:
                return self.send_json(202, {"run_id": start_run(parts[1], body)["run_id"]})
            if parts == ["bronze", "tables"]:
                return self.send_json(200, bronze_tables(str(body["batch_id"])))
            if parts == ["bronze", "schemas"]:
                return self.spark_lookup(bronze_schemas, body["file_ids"])
            if parts == ["query"]:
                return self.spark_lookup(query, body["sql"], body.get("args"))
        except (KeyError, ValueError, json.JSONDecodeError) as exc:
            return self.send_json(400, {"error": f"{type(exc).__name__}: {exc}"})
        except Exception as exc:
            return self.send_json(500, {"error": f"{type(exc).__name__}: {str(exc)[:500]}"})
        self.send_json(404, {"error": "경로를 찾을 수 없습니다."})


def main() -> None:
    port = int(os.environ.get("PORT", "8090"))
    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    print(f"worker 서버 시작: {port}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
