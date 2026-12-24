# 2026-12-21(월) [Gold 적재부터 CSV 내보내기까지 로컬에서 실행하려고] 파일 추가
import importlib
import json
import os
import pkgutil
import shutil
import sys
from pathlib import Path
from urllib.parse import unquote
from uuid import UUID

from data_pipeline.mapping_run import mapping_config as config
from data_pipeline.mapping_run.backend_authorization import BackendExecutionClient, LOCAL_DELIVERY_URI
from data_pipeline.mapping_run.mapping_contracts import ExecutionRequest
from data_pipeline.mapping_run.notebook_bridge import run_authorized_gold_load
from mapping_runner import DELIVERY, LocalDeliveryReader, worker_token


EXPORT_ROOT = Path(os.environ.get("MAPS_EXPORT_ROOT", "/data/exports"))


class LocalFileStore:
    def path(self, uri, write=False):
        if not uri.startswith(LOCAL_DELIVERY_URI + "/"):
            raise ValueError("Invalid local delivery path")
        parts = unquote(uri[len(LOCAL_DELIVERY_URI) + 1:]).split("/")
        if any(not part or part in {".", ".."} or "\\" in part for part in parts):
            raise ValueError("Invalid local delivery path")
        exported = len(parts) >= 5 and parts[0] == "customers" and parts[2] == "projects" and parts[4] == "exports"
        if write and (not exported or len(parts) == 5):
            raise ValueError("Only export files can be written")
        root = EXPORT_ROOT if exported else DELIVERY
        resolved = root.joinpath(*parts).resolve()
        if not resolved.is_relative_to(root.resolve()):
            raise ValueError("Invalid local delivery path")
        return resolved

    def directories(self, uri):
        folder = self.path(uri)
        return sorted(item.name for item in folder.iterdir() if item.is_dir()) if folder.is_dir() else []

    def size(self, uri):
        target = self.path(uri)
        return target.stat().st_size if target.is_file() else None

    def upload(self, local_path, uri):
        target = self.path(uri, write=True)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(local_path, target)

    def move(self, source, destination):
        target = self.path(destination, write=True)
        target.parent.mkdir(parents=True, exist_ok=True)
        os.replace(self.path(source, write=True), target)

    def delete(self, uri):
        self.path(uri, write=True).unlink(missing_ok=True)


def alias_mapping_run():
    package = importlib.import_module("data_pipeline.mapping_run")
    sys.modules.setdefault("mapping_run", package)
    for module in pkgutil.iter_modules(package.__path__):
        sys.modules.setdefault(f"mapping_run.{module.name}", importlib.import_module(f"data_pipeline.mapping_run.{module.name}"))


def export_csv(spark, loaded, job_id):
    alias_mapping_run()
    from data_pipeline.target_export.export_pipeline import TargetExportPipeline, require_complete

    pipeline = TargetExportPipeline(spark, store=LocalFileStore(), root=LOCAL_DELIVERY_URI,
                                    package_reader=LocalDeliveryReader())
    summary = pipeline.run(loaded["customer_id"], loaded["batch_id"], loaded["gold_load_run_id"], pipeline_run_id=job_id)
    require_complete(summary)
    return summary


def run(spark, payload, job_id, timings):
    supplied, mapping_run_id = payload["request"], payload["mappingRunId"]
    request = ExecutionRequest.from_mapping(supplied)
    if str(UUID(mapping_run_id)) != mapping_run_id:
        raise ValueError("Invalid mapping run identifier")
    client = BackendExecutionClient("http://api:8080", worker_token, request.batch_id, request.mapping_release_id, local=True)
    for schema in ("LH_MAPS_META__mapping", "LH_MAPS_GOLD__dbo", "LH_MAPS_GOLD__candidate"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{schema}`")
    loaded = run_authorized_gold_load(spark, client, LOCAL_DELIVERY_URI, supplied, mapping_run_id,
                                      pipeline_run_id=job_id, local_reader=LocalDeliveryReader())
    if loaded.get("result_status", loaded["status"]) not in config.GOLD_LOAD_COMPLETED_STATUSES:
        return loaded
    summary = export_csv(spark, loaded, job_id)
    timings["exportStatus"] = summary["status"]
    return {**loaded, "export": json.loads(json.dumps(summary, default=str))}
