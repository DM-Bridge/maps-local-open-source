# 2026-12-10(목) [Fabric 노트북을 수정하지 않고 로컬 Spark에서 실행하려고] 파일 추가
# 2026-12-10(목) [재시작 후에도 테이블 이름이 유지되도록] PostgreSQL 메타스토어 연결 설정 추가
# 2026-12-11(금) [Spark 워커가 다른 버전의 Python을 잡는 오류를 막으려고] 워커 인터프리터를 실행기와 같게 지정
# 2026-12-11(금) [Fabric 레이크하우스에 기본으로 있던 dbo 스키마가 로컬에는 없어 저장이 실패하므로] 실행 전에 dbo 데이터베이스를 만들도록 추가
# 2026-12-11(금) [업무 코드가 OneLake 주소를 그대로 쓰므로 수정 없이 로컬 폴더에 연결하려고] abfss 주소를 레이크하우스 루트의 Files/ 경로로 변환하고 notebookutils 모듈 import를 지원
# 2026-12-11(금) [attempt_no처럼 숫자로 선언된 파라미터가 문자열로 들어가 검증에 실패하므로] 기본값이 정수인 파라미터는 정수로 치환
# 2026-12-11(금) [Files/ 상대 경로로 쓰인 landing 폴더를 로컬에서 읽으려고] 레이크하우스 루트 옵션과 display 대체 함수 추가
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
        if uri.startswith(("abfss://", "abfs://")):
            parts = unquote(urlsplit(uri).path).split("/", 2)
            return Path(parts[2] if len(parts) > 2 else ".")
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
        match = re.match(r"^([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$", lines[i])
        if match and match.group(1) in remaining:
            value = remaining.pop(match.group(1))
            if re.fullmatch(r"-?\d+", match.group(2)):
                value = int(value)
            lines[i] = f"{match.group(1)} = {value!r}\n"
    if remaining:
        raise ValueError("노트북에 없는 파라미터: " + ", ".join(sorted(remaining)))
    return "".join(lines)


def build_spark(warehouse: Path, driver_memory: str | None = None):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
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
    if driver_memory:
        builder = builder.config("spark.driver.memory", driver_memory)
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


DEFAULT_DATABASES = tuple(
    f"LH_MAPS_{name}__dbo" for name in ("Bronze", "META", "SILVER", "GOLD")
)


def ensure_default_databases(spark):
    for name in DEFAULT_DATABASES:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{name}`")


def _display(value, *_args, **_kwargs):
    if hasattr(value, "show"):
        value.show(truncate=False)
    else:
        print(value)


def run_notebook(notebook_dir: Path, params: dict[str, str], spark) -> object:
    content = notebook_dir / "notebook-content.py"
    source = apply_parameters(content.read_text(encoding="utf-8"), params)
    utils = LocalNotebookUtils(notebook_dir / "Resources")
    sys.modules["notebookutils"] = utils
    namespace = {
        "__name__": "__main__",
        "spark": spark,
        "notebookutils": utils,
        "display": _display,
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
    parser.add_argument(
        "--lakehouse-root",
        type=Path,
        default=Path(os.environ.get("MAPS_LAKEHOUSE_ROOT", "data/lakehouse")),
        help="Files/ 상대 경로의 기준 폴더. 실행 중 작업 디렉터리로 쓴다.",
    )
    args = parser.parse_args(argv)

    params = {}
    for item in args.param:
        name, separator, value = item.partition("=")
        if not separator:
            parser.error(f"--param은 이름=값 형식이어야 합니다: {item}")
        params[name] = value

    args.warehouse.mkdir(parents=True, exist_ok=True)
    args.lakehouse_root.mkdir(parents=True, exist_ok=True)
    warehouse = args.warehouse.resolve()
    notebook_dir = args.notebook_dir.resolve()
    os.chdir(args.lakehouse_root)
    spark = build_spark(warehouse)
    try:
        ensure_default_databases(spark)
        result = run_notebook(notebook_dir, params, spark)
    finally:
        spark.stop()
    print("NOTEBOOK_EXIT " + (result if isinstance(result, str) else json.dumps(result)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
