"""Local transport for the SQL-authorized Stage 13 engine."""

from pathlib import Path
from urllib.parse import unquote, urlsplit

from data_pipeline.mapping_run.backend_authorization import BackendExecutionClient, LOCAL_DELIVERY_URI
from data_pipeline.mapping_run.mapping_contracts import ExecutionRequest
from data_pipeline.mapping_run.notebook_bridge import run_authorized_mapping


TOKEN_PATH = Path("/data/ai-results/mapping-worker-token")
DELIVERY = Path(urlsplit(LOCAL_DELIVERY_URI).path)
MAX_DOCUMENT = 4 * 1024 * 1024


def worker_token():
    return TOKEN_PATH.read_text(encoding="ascii")


class LocalDeliveryReader:
    def read_bytes(self, key):
        parts = key.split("/")
        if not parts or any(not part or part in {".", ".."} or "\\" in part for part in parts):
            raise ValueError("Invalid local delivery key")
        resolved = DELIVERY.joinpath(*parts).resolve(strict=True)
        if not resolved.is_relative_to(DELIVERY.resolve()) or not resolved.is_file():
            raise ValueError("Invalid local delivery object")
        with resolved.open("rb") as stream:
            raw = stream.read(MAX_DOCUMENT + 1)
        if not raw or len(raw) > MAX_DOCUMENT:
            raise ValueError("Invalid local delivery object size")
        return raw

    def read_text(self, uri):
        if not uri.startswith(LOCAL_DELIVERY_URI + "/"):
            raise ValueError("Invalid local execution package path")
        return self.read_bytes(unquote(uri[len(LOCAL_DELIVERY_URI) + 1:])).decode("utf-8")


def run(spark, payload, job_id):
    request = ExecutionRequest.from_mapping(payload)
    client = BackendExecutionClient("http://api:8080", worker_token, request.batch_id,
                                    request.mapping_release_id, local=True)
    for schema in ("LH_MAPS_META__mapping", "LH_MAPS_GOLD__candidate", "LH_MAPS_GOLD__quarantine"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{schema}`")
    return run_authorized_mapping(spark, client, LOCAL_DELIVERY_URI, payload,
                                  pipeline_run_id=job_id, local_reader=LocalDeliveryReader())
