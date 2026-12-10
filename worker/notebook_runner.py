# 2026-12-10(목) [Fabric 노트북을 수정하지 않고 로컬 Spark에서 실행하려고] 파일 추가
# 2026-12-10(목) [재시작 후에도 테이블 이름이 유지되도록] PostgreSQL 메타스토어 연결 설정 추가
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import unquote, urlsplit

PARAMETERS_MARKER = "# PARAMETERS CELL ********************"
NEXT_BLOCK_MARKERS = ("# METADATA", "# MARKDOWN", "# CELL")


class NotebookExit(Exception):
    def __init__(self, value):
        super().__init__("notebook exit")
        self.value = value


class LocalFs:
    @staticmethod
    def _path(uri: str) -> Path:
        return Path(unquote(urlsplit(uri).path)) if uri.startswith("file:") else Path(uri)

    def exists(self, uri):
        return self._path(uri).exists()

    def ls(self, uri):
        base = self._path(uri)
        if not base.is_dir():
            raise FileNotFoundError(uri)
        entries = []
        for child in sorted(base.iterdir()):
            is_dir = child.is_dir()
            suffix = "/" if is_dir else ""
            entries.append(SimpleNamespace(
                name=child.name + suffix,
                path=child.resolve().as_posix() + suffix,
                isDir=is_dir,
                size=0 if is_dir else child.stat().st_size,
            ))
        return entries

    def mkdirs(self, uri):
        self._path(uri).mkdir(parents=True, exist_ok=True)
        return True

    def put(self, uri, content, overwrite=False):
        path = self._path(uri)
        if path.exists() and not overwrite:
            return False
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8", newline="")
        return True

    def mv(self, src, dst, create_path=False, overwrite=False):
        source, target = self._path(src), self._path(dst)
        if not source.exists():
            return False
        if create_path:
            target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists() and not overwrite:
            return False
        os.replace(source, target)
        return True

    def cp(self, src, dst, recurse=False):
        source, target = self._path(src), self._path(dst)
        target.parent.mkdir(parents=True, exist_ok=True)
        if source.is_dir():
            shutil.copytree(source, target, dirs_exist_ok=True)
        else:
            shutil.copyfile(source, target)
        return True

    def rm(self, uri, recurse=False):
        path = self._path(uri)
        if path.is_dir():
            shutil.rmtree(path) if recurse else path.rmdir()
        elif path.exists():
            path.unlink()
        return True


class LocalNotebookUtils:
    def __init__(self, resource_root: Path):
        self.fs = LocalFs()
        self.nbResPath = str(resource_root)
        self.notebook = SimpleNamespace(exit=self._exit)
        self.credentials = SimpleNamespace(getSecret=self._get_secret)

    @staticmethod
    def _exit(value):
        raise NotebookExit(value)

    @staticmethod
    def _get_secret(_vault, name):
        key = "MAPS_SECRET_" + re.sub(r"[^A-Za-z0-9]", "_", name).upper()
        if key not in os.environ:
            raise KeyError(f"{key} 환경 변수가 필요합니다.")
        return os.environ[key]


def apply_parameters(source: str, params: dict[str, str]) -> str:
    lines = source.splitlines(keepends=True)
    try:
        start = next(i for i, line in enumerate(lines) if line.strip() == PARAMETERS_MARKER) + 1
    except StopIteration:
        raise ValueError("파라미터 셀을 찾을 수 없습니다.")
    end = next((i for i in range(start, len(lines)) if lines[i].startswith(NEXT_BLOCK_MARKERS)), len(lines))
    remaining = dict(params)
    for i in range(start, end):
        match = re.match(r"^([A-Za-z_][A-Za-z0-9_]*)\s*=", lines[i])
        if match and match.group(1) in remaining:
            lines[i] = f"{match.group(1)} = {remaining.pop(match.group(1))!r}\n"
    if remaining:
        raise ValueError("노트북에 없는 파라미터: " + ", ".join(sorted(remaining)))
    return "".join(lines)


def build_spark(warehouse: Path):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName("maps-notebook-runner")
        .master(os.environ.get("MAPS_SPARK_MASTER", "local[2]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", warehouse.resolve().as_posix())
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    jdbc_url = os.environ.get("MAPS_METASTORE_JDBC_URL")
    if jdbc_url:
        builder = (
            builder.config("spark.sql.catalogImplementation", "hive")
            .config("spark.hadoop.javax.jdo.option.ConnectionURL", jdbc_url)
            .config("spark.hadoop.javax.jdo.option.ConnectionDriverName", "org.postgresql.Driver")
            .config("spark.hadoop.javax.jdo.option.ConnectionUserName", os.environ.get("MAPS_METASTORE_USER", "postgres"))
            .config("spark.hadoop.javax.jdo.option.ConnectionPassword", os.environ["MAPS_METASTORE_PASSWORD"])
            .config("spark.hadoop.datanucleus.schema.autoCreateAll", "false")
            .config("spark.hadoop.hive.metastore.schema.verification", "false")
        )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def run_notebook(notebook_dir: Path, params: dict[str, str], spark) -> object:
    content = notebook_dir / "notebook-content.py"
    source = apply_parameters(content.read_text(encoding="utf-8"), params)
    namespace = {
        "__name__": "__main__",
        "spark": spark,
        "notebookutils": LocalNotebookUtils(notebook_dir / "Resources"),
    }
    try:
        exec(compile(source, str(content), "exec"), namespace)
    except NotebookExit as done:
        return done.value
    return None


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Fabric 노트북을 로컬 Spark에서 실행한다.")
    parser.add_argument("notebook_dir", type=Path)
    parser.add_argument("--param", action="append", default=[], metavar="이름=값")
    parser.add_argument("--warehouse", type=Path, default=Path("data/warehouse"))
    args = parser.parse_args(argv)

    params = {}
    for item in args.param:
        name, separator, value = item.partition("=")
        if not separator:
            parser.error(f"--param은 이름=값 형식이어야 합니다: {item}")
        params[name] = value

    args.warehouse.mkdir(parents=True, exist_ok=True)
    spark = build_spark(args.warehouse)
    try:
        result = run_notebook(args.notebook_dir.resolve(), params, spark)
    finally:
        spark.stop()
    print("NOTEBOOK_EXIT " + (result if isinstance(result, str) else json.dumps(result)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
