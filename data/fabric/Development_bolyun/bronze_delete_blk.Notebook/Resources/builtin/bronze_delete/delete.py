"""반려된 파일 1건의 Bronze Delta 테이블을 소속 검증 후 삭제합니다.

원칙
- 대상 테이블은 file_id로만 계산한다(Bronze 적재와 같은 규칙). 호출자는 Lakehouse·테이블명·경로를 지정할 수 없다.
- 삭제 전에 신뢰 가능한 근거로 file_id·batch_id·customer_id 소속을 확인한다. 근거가 없으면 삭제하지 않고 실패한다.
  1) 테이블의 현재 계보 컬럼(`__maps_meta_*`)
  2) 현재 0행이면 같은 테이블의 가장 최근 비어 있지 않은 Delta 버전의 계보 컬럼
  3) 테이블이 이미 없으면 이 모듈이 삭제 직전에 남긴 삭제 원장(ledger)
- 카탈로그 조회·권한 오류는 "테이블 없음"으로 취급하지 않는다. 테이블 없음으로 인정하는 것은
  표준 TABLE_OR_VIEW_NOT_FOUND 계열 오류뿐이다.
"""

import datetime
import re
import uuid

from bronze_load.settings import BRONZE_DATABASE, BRONZE_SCHEMA, BRONZE_TABLE_PREFIX


LINEAGE_PREFIX = "__maps_meta_"
FILE_ID_COLUMN = f"{LINEAGE_PREFIX}file_id"
BATCH_ID_COLUMN = f"{LINEAGE_PREFIX}batch_id"
CUSTOMER_ID_COLUMN = f"{LINEAGE_PREFIX}customer_id"

META_LAKEHOUSE_NAME = "LH_MAPS_META"
LEDGER_TABLE = f"{META_LAKEHOUSE_NAME}__schema_registry.bronze_delete_ledger"
STATUS_DELETING = "DELETING"
STATUS_DELETED = "DELETED"

# 0행 테이블의 과거 버전을 거슬러 올라갈 최대 개수. 넘으면 근거 부족으로 실패한다.
MAX_HISTORY_VERSIONS = 50

_NOT_FOUND_MARKERS = (
    "TABLE_OR_VIEW_NOT_FOUND",
    "Table or view not found",
    "NoSuchTableException",
    "DELTA_TABLE_NOT_FOUND",
)


class BronzeDeleteError(Exception):
    """삭제를 진행할 수 없는 모든 경우. 파이프라인 실패로 전달된다."""


def validate_inputs(file_id, batch_id, customer_id):
    values = {"file_id": file_id, "batch_id": batch_id, "customer_id": customer_id}
    missing = [k for k, v in values.items() if not isinstance(v, str) or not v.strip()]
    if missing:
        raise ValueError("필수 매개변수가 비어 있습니다: " + ", ".join(missing))
    for key, value in values.items():
        if value != value.strip():
            raise ValueError(f"{key}에 앞뒤 공백이 있습니다.")
    # Bronze 적재(_parse_file_ids)와 같은 규칙: 소문자 하이픈 UUID만 허용하고 값을 바꾸지 않는다.
    try:
        canonical = str(uuid.UUID(file_id))
    except ValueError as exc:
        raise ValueError("file_id는 UUID 형식이어야 합니다.") from exc
    if file_id != canonical:
        raise ValueError("file_id는 소문자 하이픈 UUID 표기여야 합니다.")
    try:
        uuid.UUID(batch_id)
    except ValueError as exc:
        raise ValueError("batch_id는 UUID 형식이어야 합니다.") from exc
    if not re.fullmatch(r"[0-9a-fA-F-]{36}", customer_id):
        raise ValueError("customer_id는 UUID 형식이어야 합니다.")


def bronze_table_name(file_id):
    """Bronze 적재(`ingest_batch_csvs`)와 같은 규칙: bronze_file_{file_id 하이픈 제거}."""
    return f"{BRONZE_TABLE_PREFIX}file_{file_id.replace('-', '')}"


def _quote(value):
    return "`" + value.replace("`", "``") + "`"


def bronze_table_identifier(file_id):
    return ".".join(_quote(part) for part in (BRONZE_DATABASE, bronze_table_name(file_id)))


def _lit(value):
    return "'" + value.replace("'", "''") + "'"


def _is_not_found(exc):
    text = f"{type(exc).__name__}: {exc}"
    return any(marker in text for marker in _NOT_FOUND_MARKERS)


class SparkCatalog:
    """Spark 호출을 한곳에 모은 어댑터. 삭제 판단 로직은 이 인터페이스에만 의존한다."""

    def __init__(self, spark):
        self.spark = spark

    def describe_table(self, identifier):
        """없으면 None, 있으면 {'type', 'location'}. 그 밖의 오류는 그대로 전파한다."""
        try:
            rows = self.spark.sql(f"DESCRIBE TABLE EXTENDED {identifier}").collect()
        except Exception as exc:
            if _is_not_found(exc):
                return None
            raise
        info = {}
        for row in rows:
            name = str(row[0]).strip().lower()
            if name in ("type", "location") and name not in info:
                info[name] = row[1]
        return {"type": info.get("type"), "location": info.get("location")}

    def columns(self, identifier):
        return list(self.spark.sql(f"SELECT * FROM {identifier} LIMIT 0").columns)

    def lineage(self, identifier, version=None):
        """(file_id, batch_id, customer_id) 고유 조합을 최대 3개까지 돌려준다."""
        source = identifier if version is None else f"{identifier} VERSION AS OF {int(version)}"
        rows = self.spark.sql(
            f"SELECT DISTINCT {_quote(FILE_ID_COLUMN)}, {_quote(BATCH_ID_COLUMN)}, "
            f"{_quote(CUSTOMER_ID_COLUMN)} FROM {source} LIMIT 3"
        ).collect()
        return {(r[0], r[1], r[2]) for r in rows}

    def history_versions(self, identifier):
        rows = self.spark.sql(f"DESCRIBE HISTORY {identifier}").collect()
        return sorted((int(r["version"]) for r in rows), reverse=True)

    def drop_table(self, identifier):
        self.spark.sql(f"DROP TABLE {identifier}")

    def ledger_get(self, file_id):
        if self.describe_table(LEDGER_TABLE) is None:
            return None
        rows = self.spark.sql(
            f"SELECT file_id, batch_id, customer_id, status FROM {LEDGER_TABLE} "
            f"WHERE file_id = {_lit(file_id)}"
        ).collect()
        if not rows:
            return None
        if len(rows) > 1:
            raise BronzeDeleteError(f"삭제 원장에 같은 file_id가 중복되어 있습니다: {file_id}")
        r = rows[0]
        return {"file_id": r[0], "batch_id": r[1], "customer_id": r[2], "status": r[3]}

    def ledger_put(self, file_id, batch_id, customer_id, status, evidence):
        if self.describe_table(LEDGER_TABLE) is None:
            self.spark.sql(
                f"CREATE TABLE IF NOT EXISTS {LEDGER_TABLE} ("
                "file_id STRING, batch_id STRING, customer_id STRING, status STRING, "
                "evidence STRING, updated_at TIMESTAMP) USING DELTA"
            )
        now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        self.spark.sql(
            f"MERGE INTO {LEDGER_TABLE} t USING (SELECT {_lit(file_id)} AS file_id, "
            f"{_lit(batch_id)} AS batch_id, {_lit(customer_id)} AS customer_id, "
            f"{_lit(status)} AS status, {_lit(evidence)} AS evidence, "
            f"TIMESTAMP {_lit(now)} AS updated_at) s ON t.file_id = s.file_id "
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
        )


def _verify_table_ownership(catalog, identifier, requested):
    """테이블에서 소속 근거를 찾아 요청과 비교한다. 근거를 못 찾으면 실패한다. 근거 이름을 돌려준다."""
    columns = set(catalog.columns(identifier))
    required = {FILE_ID_COLUMN, BATCH_ID_COLUMN, CUSTOMER_ID_COLUMN}
    if not required <= columns:
        raise BronzeDeleteError(
            "Bronze 테이블에 계보 컬럼이 없어 소속을 확인할 수 없습니다: "
            + ", ".join(sorted(required - columns))
        )

    found = catalog.lineage(identifier)
    evidence = "TABLE_LINEAGE"
    if not found:
        # 현재 0행: 배치 재처리로 행만 지워졌을 수 있다. 가장 최근 비어 있지 않은 버전에서 근거를 찾는다.
        evidence = "TABLE_HISTORY"
        for version in catalog.history_versions(identifier)[:MAX_HISTORY_VERSIONS]:
            try:
                found = catalog.lineage(identifier, version)
            except Exception as exc:
                raise BronzeDeleteError(
                    f"0행 테이블의 과거 버전을 읽을 수 없어 소속을 확인할 수 없습니다(version={version})."
                ) from exc
            if found:
                break
        if not found:
            raise BronzeDeleteError(
                "0행 테이블이고 과거 버전에서도 소속 근거를 찾지 못했습니다(VACUUM 또는 이력 범위 초과)."
            )

    if found != {requested}:
        raise BronzeDeleteError("요청한 file_id·batch_id·customer_id가 적재된 파일의 소속과 일치하지 않습니다.")
    return evidence


def delete_bronze_file(spark, file_id, batch_id, customer_id, catalog=None):
    """검증 후 Bronze 테이블 1건을 삭제하고 결과 dict를 돌려준다. 삭제 불가는 예외."""
    validate_inputs(file_id, batch_id, customer_id)
    catalog = catalog or SparkCatalog(spark)
    identifier = bronze_table_identifier(file_id)
    requested = (file_id, batch_id, customer_id)
    result = {"file_id": file_id, "table": f"{BRONZE_SCHEMA}.{bronze_table_name(file_id)}"}

    ledger = catalog.ledger_get(file_id)
    if ledger is not None and (ledger["batch_id"], ledger["customer_id"]) != (batch_id, customer_id):
        raise BronzeDeleteError("삭제 원장의 batch_id·customer_id가 요청과 일치하지 않습니다.")

    table = catalog.describe_table(identifier)

    if table is None:
        # 이미 삭제된 재시도: 이 모듈이 남긴 원장이 요청과 일치할 때만 성공으로 인정한다.
        if ledger is None:
            raise BronzeDeleteError(
                "대상 테이블이 없고 삭제 원장도 없어 유효한 반려 요청인지 확인할 수 없습니다."
            )
        if ledger["status"] == STATUS_DELETING:
            catalog.ledger_put(file_id, batch_id, customer_id, STATUS_DELETED, "LEDGER")
        result["status"] = "ALREADY_DELETED"
        return result

    if ledger is not None and ledger["status"] == STATUS_DELETED:
        # 삭제 이후 같은 file_id로 다시 적재된 테이블이다. 이전 삭제 요청으로 지우지 않는다.
        raise BronzeDeleteError("삭제 완료 이력이 있는 file_id로 다시 적재된 테이블이라 삭제하지 않습니다.")

    table_type = (table.get("type") or "").upper()
    if table_type != "MANAGED":
        # 외부 테이블은 등록 해제만으로는 데이터가 남고, 경로 소유를 검증할 근거도 없다.
        raise BronzeDeleteError(
            f"관리형(MANAGED) 테이블이 아니어서 삭제하지 않습니다: type={table.get('type')}, "
            f"location={table.get('location')}"
        )

    evidence = _verify_table_ownership(catalog, identifier, requested)

    # 삭제 전에 원장을 남겨, 삭제 후 재시도에서도 소속을 확인할 수 있게 한다.
    catalog.ledger_put(file_id, batch_id, customer_id, STATUS_DELETING, evidence)
    catalog.drop_table(identifier)
    catalog.ledger_put(file_id, batch_id, customer_id, STATUS_DELETED, evidence)
    result["status"] = "DELETED"
    result["evidence"] = evidence
    return result
