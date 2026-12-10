"""CSV serialization rules of the Target export (pure Python; documented in docs/target-export.md).

UTF-8 without BOM, comma delimiter, CRLF record end, one header record. A field is quoted only when
it has to be, and a quote inside it is doubled (RFC 4180). NULL is an empty unquoted field and an
empty string is ``""``, so the two stay distinct.

Python's ``csv`` module cannot keep that distinction before Python 3.12, hence the own writer.
"""

from __future__ import annotations

import hashlib
import math
from typing import Any, Iterable, Sequence

ENCODING = "utf-8"
DELIMITER = ","
QUOTE = '"'
RECORD_END = "\r\n"
# Spark ``date_format`` patterns, applied with the session time zone set to UTC.
DATE_PATTERN = "yyyy-MM-dd"
TIMESTAMP_PATTERN = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"


def field(value: Any) -> str:
    """One value. DATE and TIMESTAMP columns arrive as text already formatted by Spark."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if math.isinf(value):
            return "Infinity" if value > 0 else "-Infinity"
        return repr(value)  # shortest text that reads back as the same double
    if not isinstance(value, str):
        raise TypeError(f"unsupported CSV value type {type(value).__name__}")
    if value == "" or value != value.strip() or any(mark in value for mark in (DELIMITER, QUOTE, "\r", "\n")):
        return QUOTE + value.replace(QUOTE, QUOTE * 2) + QUOTE
    return value


def record(values: Sequence[Any]) -> str:
    return DELIMITER.join(field(value) for value in values) + RECORD_END


def write_file(path: str, header: Sequence[str], rows: Iterable[Sequence[Any]]) -> tuple[int, int, str]:
    """Write one CSV file, streaming. Returns ``(data row count, size in bytes, sha256)``."""
    digest = hashlib.sha256()
    count = size = 0
    with open(path, "wb") as stream:
        def emit(values: Sequence[Any]) -> None:
            nonlocal size
            data = record(values).encode(ENCODING)
            stream.write(data)
            digest.update(data)
            size += len(data)

        emit(list(header))
        for row in rows:
            emit(row)
            count += 1
    return count, size, digest.hexdigest()
