import datetime
import re
import uuid

from pyspark.sql import functions as F

from .settings import BRONZE_TABLE_PREFIX, LANDING_BASE_PATH


LINEAGE_PREFIX = "__maps_meta_"


def _validate_parameters(customer_name, customer_id, ingest_date, batch_id):
    values = {
        "customer_name": customer_name,
        "customer_id": customer_id,
        "ingest_date": ingest_date,
        "batch_id": batch_id,
    }
    missing = [key for key, value in values.items()
               if not isinstance(value, str) or not value.strip()]
    if missing:
        raise ValueError("필수 매개변수가 비어 있습니다: " + ", ".join(missing))

    if "/" in customer_name or "\\" in customer_name or customer_name in {".", ".."}:
        raise ValueError("customer_name은 경로 구분자를 포함할 수 없습니다.")
    if not re.fullmatch(r"[0-9a-fA-F-]{36}", customer_id):
        raise ValueError("customer_id는 UUID 형식이어야 합니다.")
    try:
        datetime.datetime.strptime(ingest_date, "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError("ingest_date는 YYYY-MM-DD 형식이어야 합니다.") from exc
    try:
        uuid.UUID(batch_id)
    except (ValueError, AttributeError) as exc:
        raise ValueError("batch_id는 UUID 형식이어야 합니다.") from exc


def _batch_path(customer_name, customer_id, ingest_date, batch_id):
    return (
        f"{LANDING_BASE_PATH}/ingest_date={ingest_date}"
        f"/batch_id={batch_id}/customer_id={customer_id}"
        f"/customer_name={customer_name}"
    )


def _list_csv_files(notebookutils, batch_path):
    try:
        entries = notebookutils.fs.ls(batch_path)
    except Exception as exc:
        raise FileNotFoundError(f"배치 경로를 찾을 수 없습니다: {batch_path}") from exc

    if not entries:
        raise FileNotFoundError(f"배치 폴더가 비어 있습니다: {batch_path}")

    files = []
    for entry in entries:
        name = entry.name.rstrip("/")
        if getattr(entry, "isDir", False) or entry.path.endswith("/"):
            raise ValueError(f"배치 폴더의 하위 폴더는 지원하지 않습니다: {name}")
        if not name.lower().endswith(".csv"):
            raise ValueError(f"지원하지 않는 파일입니다: {name}")
        files.append((name, entry.path))

    if not files:
        raise FileNotFoundError(f"배치 폴더에 CSV 파일이 없습니다: {batch_path}")
    return sorted(files, key=lambda item: item[0])


def _file_id(batch_id, original_file_name):
    """배치 ID와 원본 파일명으로 배치 내 파일 식별자를 결정적으로 생성합니다."""
    canonical_batch_id = str(uuid.UUID(batch_id))
    identity = f"maps-bronze-file:{canonical_batch_id}/{original_file_name}"
    return uuid.uuid5(uuid.NAMESPACE_URL, identity)


def _load_csv(spark, file_path):
    df = (
        spark.read
        .option("header", "true")
        .option("sep", ",")
        .option("encoding", "UTF-8")
        .option("mode", "FAILFAST")
        .option("inferSchema", "false")
        .csv(file_path)
    )
    row_count = df.count()
    if row_count == 0:
        raise ValueError(f"데이터 행이 없는 빈 CSV입니다: {file_path}")
    return df, row_count



def _add_lineage_columns(df, metadata):
    """원본 컬럼을 보존하면서 시스템 lineage 컬럼을 추가합니다."""
    reserved_names = {
        f"{LINEAGE_PREFIX}{name}"
        for name in metadata
    }
    existing_names = set(df.columns)

    # 시스템 namespace를 원본 CSV가 사용하면 원본 값을 __raw_ 이름으로 보존합니다.
    for column_name in list(df.columns):
        if column_name.startswith(LINEAGE_PREFIX):
            base_name = f"__raw_{column_name}"
            raw_name = base_name
            suffix = 2
            while raw_name in existing_names or raw_name in reserved_names:
                raw_name = f"{base_name}__{suffix}"
                suffix += 1
            df = df.withColumnRenamed(column_name, raw_name)
            existing_names.remove(column_name)
            existing_names.add(raw_name)

    for name, value in metadata.items():
        df = df.withColumn(
            f"{LINEAGE_PREFIX}{name}",
            F.lit(value),
        )
    return df


def _sql_literal(value):
    return "'" + value.replace("'", "''") + "'"


def _sql_identifier(value):
    return "`" + value.replace("`", "``") + "`"


def ingest_batch_csvs(
    spark,
    notebookutils,
    customer_name,
    customer_id,
    ingest_date,
    batch_id,
    pipeline_run_id,
):
    """선택한 Landing 배치의 CSV를 파일별 Bronze Delta 테이블로 적재합니다."""
    _validate_parameters(customer_name, customer_id, ingest_date, batch_id)
    batch_path = _batch_path(customer_name, customer_id, ingest_date, batch_id)
    files = _list_csv_files(notebookutils, batch_path)

    # 모든 파일을 먼저 읽고 검증해 잘못된 CSV가 있으면 테이블 변경 전에 중단합니다.
    prepared = []
    for original_file_name, file_path in files:
        df, row_count = _load_csv(spark, file_path)
        file_id = _file_id(batch_id, original_file_name)
        target_table = f"{BRONZE_TABLE_PREFIX}file_{file_id.hex}"
        df = _add_lineage_columns(
            df,
            {
                "file_id": str(file_id),
                "source_file_name": original_file_name,
                "customer_name": customer_name,
                "customer_id": customer_id,
                "ingest_date": ingest_date,
                "batch_id": batch_id,
            },
        )
        prepared.append((target_table, original_file_name, file_path, df, row_count))

    current_tables = {item[0] for item in prepared}
    for target_table, original_file_name, file_path, df, row_count in prepared:
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target_table)
        )
        print(
            f"[Bronze 적재 완료] {file_path} -> {target_table} "
            f"(file={original_file_name}, rows={row_count:,}, batch_id={batch_id})"
        )

    # 이 배치에서 Landing 파일이 사라진 경우, 이전 실행의 해당 파일 행을 지웁니다.
    for table in spark.catalog.listTables():
        if (not table.name.startswith(f"{BRONZE_TABLE_PREFIX}file_")
                or table.name in current_tables):
            continue

        columns = spark.table(table.name).columns
        batch_column = f"{LINEAGE_PREFIX}batch_id"
        file_id_column = f"{LINEAGE_PREFIX}file_id"
        if batch_column not in columns or file_id_column not in columns:
            continue

        spark.sql(
            f"DELETE FROM {_sql_identifier(table.name)} "
            f"WHERE {_sql_identifier(batch_column)} = {_sql_literal(batch_id)}"
        )

    print(
        "[Bronze 배치 완료] "
        f"customer_name={customer_name}, customer_id={customer_id}, "
        f"ingest_date={ingest_date}, batch_id={batch_id}, "
        f"pipeline_run_id={pipeline_run_id}, files={len(prepared)}"
    )
    return [
        {
            "table": target,
            "file_name": original_file_name,
            "path": path,
            "rows": rows,
        }
        for target, original_file_name, path, _df, rows in prepared
    ]
