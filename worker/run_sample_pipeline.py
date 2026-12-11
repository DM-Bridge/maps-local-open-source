# 2026-12-11(금) [노트북을 하나씩 손으로 실행하지 않고 샘플 CSV로 브론즈부터 실버까지 확인하려고] 파일 추가
from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import uuid
from pathlib import Path

RUNNER = Path(__file__).with_name("notebook_runner.py")
CUSTOMER_NAME = "demo"


def run_notebook(notebooks: Path, name: str, lakehouse: Path, warehouse: Path, params: dict[str, str]) -> None:
    command = [
        sys.executable, str(RUNNER), str(notebooks / f"{name}.Notebook"),
        "--lakehouse-root", str(lakehouse), "--warehouse", str(warehouse),
    ]
    for key, value in params.items():
        command += ["--param", f"{key}={value}"]
    print(f"[{name}] 실행")
    result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8")
    exit_lines = [line for line in result.stdout.splitlines() if line.startswith("NOTEBOOK_EXIT")]
    if result.returncode != 0 or not exit_lines:
        print(result.stdout[-3000:])
        print(result.stderr[-3000:], file=sys.stderr)
        raise SystemExit(f"[{name}] 실패")
    print(f"[{name}] 완료 {exit_lines[-1]}")


def main() -> int:
    parser = argparse.ArgumentParser(description="샘플 CSV 한 개를 브론즈부터 실버까지 적재한다.")
    parser.add_argument("--notebooks", type=Path, required=True, help="Development_bolyun 폴더")
    parser.add_argument("--csv", type=Path, default=Path(__file__).with_name("samples") / "customers_sample.csv")
    parser.add_argument("--lakehouse-root", type=Path, default=Path("data/lakehouse"))
    parser.add_argument("--warehouse", type=Path, default=Path("data/warehouse"))
    args = parser.parse_args()

    customer_id, batch_id, file_id = (str(uuid.uuid4()) for _ in range(3))
    ingest_date = "2026-12-11"
    lakehouse = args.lakehouse_root.resolve()
    warehouse = args.warehouse.resolve()
    landing = (
        lakehouse / "Files" / "landing" / f"ingest_date={ingest_date}" / f"batch_id={batch_id}"
        / f"customer_id={customer_id}" / f"customer_name={CUSTOMER_NAME}"
    )
    landing.mkdir(parents=True)
    shutil.copyfile(args.csv, landing / args.csv.name)
    print(f"batch_id={batch_id}\nfile_id={file_id}")

    run = lambda name, params: run_notebook(args.notebooks, name, lakehouse, warehouse, params)
    run("00_bronze_load Copy_blk", {
        "customer_name": CUSTOMER_NAME, "customer_id": customer_id, "ingest_date": ingest_date,
        "batch_id": batch_id, "pipeline_run_id": "sample-run",
        "files": json.dumps([{"file_id": file_id, "file_name": args.csv.name}]),
    })
    run("001_schema_management_blk", {"file_id": file_id})
    run("002_canonical_loading_blk", {"file_id": file_id})
    run("003_type_inference_blk", {"file_id": file_id, "batch_id": batch_id})
    run("004_profiling_blk", {"file_id": file_id, "batch_id": batch_id})
    run("005_dq_run_blk", {"pipeline_run_id": "sample-run", "batch_id": batch_id, "file_id": file_id,
                           "attempt_no": "1", "run_kind": "INITIAL"})
    run("006_silver_load_blk", {"pipeline_run_id": "sample-run", "batch_id": batch_id,
                                "file_ids": json.dumps([file_id])})
    print("브론즈부터 실버까지 완료")
    return 0


if __name__ == "__main__":
    sys.exit(main())
