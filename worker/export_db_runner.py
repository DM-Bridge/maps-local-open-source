# 2026-12-24(목) [Gold 테이블을 로컬에서 대상 PostgreSQL로 내보내려고] 파일 추가
import json
import os
import re
from uuid import UUID

import psycopg
from psycopg import sql
from pyspark.sql import functions, types

TABLE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")
EXPORTED_AT = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}")
DDL = re.compile(r"CREATE\s+TABLE\s+([A-Za-z_][A-Za-z0-9_]{0,63})\s*\([\s\S]+\)", re.IGNORECASE)
EXPORTED_AT_COLUMN = "EXPORTED_AT"
ENGINES = {"postgresql"}


class ExportError(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


def targets():
    try:
        configured = json.loads(os.environ.get("MAPS_EXPORT_TARGETS") or "{}")
    except ValueError:
        raise ExportError("export_targets_invalid")
    return configured if isinstance(configured, dict) else {}


def target_for(target_id):
    entry = targets().get(target_id)
    if not isinstance(entry, dict) or entry.get("engine") not in ENGINES:
        raise ExportError("export_target_not_configured")
    if not all(isinstance(entry.get(key), str) and entry[key] for key in ("host", "database", "user", "password")):
        raise ExportError("export_target_incomplete")
    return entry


def validate(payload):
    if str(UUID(payload["targetId"])) != payload["targetId"]:
        raise ValueError("Invalid export target")
    table, ddl = payload["tableName"], payload.get("schemaDdl")
    if not TABLE.fullmatch(table) or not EXPORTED_AT.fullmatch(payload["exportedAt"]):
        raise ValueError("Invalid export request")
    if ddl is not None:
        text = ddl.strip()
        match = DDL.fullmatch(text)
        if len(text) > 8000 or ";" in text or "--" in text or "/*" in text or not match or match.group(1).lower() != table.lower():
            raise ValueError("Invalid export schema")


def connect(entry):
    return psycopg.connect(host=entry["host"], port=int(entry.get("port", 5432)), dbname=entry["database"],
                           user=entry["user"], password=entry["password"], connect_timeout=10, autocommit=False)


def find_table(cursor, schema, table):
    cursor.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = %s AND lower(table_name) = lower(%s)",
                   (schema, table))
    names = [row[0] for row in cursor.fetchall()]
    if len(names) > 1:
        raise ExportError("export_target_table_ambiguous")
    return names[0] if names else None


def cell(value):
    if value is None or isinstance(value, (str, int, float, bool, bytes, bytearray)):
        return value
    return value if type(value).__module__ in {"decimal", "datetime"} else str(value)


def run(spark, payload, job_id, timings):
    validate(payload)
    entry = target_for(payload["targetId"])
    schema, ddl = entry.get("schema", "public"), payload.get("schemaDdl")
    gold = f"LH_MAPS_GOLD__dbo.`{payload['tableName']}`"
    if not spark.catalog.tableExists(gold):
        raise ExportError("export_gold_table_missing")
    frame = spark.table(gold)
    frame = frame.select(*[
        functions.date_format(functions.col(f"`{field.name}`"), "yyyy-MM-dd HH:mm:ss.SSSSSS").alias(field.name)
        if isinstance(field.dataType, types.TimestampType) else functions.col(f"`{field.name}`")
        for field in frame.schema.fields])
    columns = frame.columns
    if any(name.upper() == EXPORTED_AT_COLUMN for name in columns):
        raise ExportError("export_column_reserved")
    try:
        with connect(entry) as connection, connection.cursor() as cursor:
            cursor.execute(sql.SQL("SET LOCAL search_path TO {}").format(sql.Identifier(schema)))
            name = find_table(cursor, schema, payload["tableName"])
            if name is None:
                if ddl is None:
                    raise ExportError("export_target_table_missing")
                cursor.execute(ddl.strip())
                name = find_table(cursor, schema, payload["tableName"])
            cursor.execute("SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s",
                           (schema, name))
            existing = {row[0].lower(): row[0] for row in cursor.fetchall()}
            wanted = [*columns, EXPORTED_AT_COLUMN]
            if any(column.lower() not in existing for column in wanted):
                raise ExportError("export_column_mismatch")
            target = [existing[column.lower()] for column in wanted]
            cursor.execute(sql.SQL("TRUNCATE TABLE {}").format(sql.Identifier(schema, name)))
            copy = sql.SQL("COPY {} ({}) FROM STDIN").format(sql.Identifier(schema, name), sql.SQL(", ").join(map(sql.Identifier, target)))
            rows = 0
            with cursor.copy(copy) as writer:
                for row in frame.toLocalIterator():
                    writer.write_row([*(cell(value) for value in row), payload["exportedAt"]])
                    rows += 1
    except psycopg.Error as exc:
        raise ExportError("export_target_write_failed") from exc
    timings["exportedRows"] = rows
    return {"status": "EXPORTED", "tableName": payload["tableName"], "rows": rows}
