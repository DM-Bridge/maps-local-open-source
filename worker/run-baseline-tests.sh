#!/usr/bin/env bash
# 2026-12-10(목) [기존 Spark 업무 코드의 테스트 기준선을 맥북 Docker에서 재현하려고] 파일 추가
set -euo pipefail

SNAPSHOT_TAR="${1:?사용법: ./run-baseline-tests.sh <maps-fabric-data-pipeline_00b1b67.tar.gz> [결과 폴더]}"
OUT_DIR="${2:-$PWD/baseline-results}"
HERE="$(cd "$(dirname "$0")" && pwd)"

SRC_DIR="$(mktemp -d)"
trap 'rm -rf "$SRC_DIR"' EXIT
tar xzf "$SNAPSHOT_TAR" -C "$SRC_DIR"
mkdir -p "$OUT_DIR"

docker build -t maps-worker-base "$HERE"

docker run --rm \
  -v "$SRC_DIR":/src:ro \
  -v "$OUT_DIR":/out \
  maps-worker-base \
  bash -c 'cp -r /src/. /work && python -c "import pyspark, importlib.metadata as m; print(\"STACK pyspark\", pyspark.__version__, \"delta\", m.version(\"delta-spark\"))" | tee /out/stack.txt && python -m pytest -p no:cacheprovider -q -rfE --junitxml=/out/junit.xml 2>&1 | tee /out/pytest.log'

echo "결과: $OUT_DIR"
