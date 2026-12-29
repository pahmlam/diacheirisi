"""Shared SQLite row decoding helpers for UTC timestamps, JSON columns, and enums."""

import json
import sqlite3
from datetime import UTC, datetime
from enum import StrEnum
from typing import TypeVar, cast

E = TypeVar("E", bound=StrEnum)


def dt_to_ms(value: datetime) -> int:
    """Convert a timezone-aware datetime to UTC epoch milliseconds."""
    return int(value.astimezone(UTC).timestamp() * 1000)


def ms_to_dt(ms: int) -> datetime:
    """Convert UTC epoch milliseconds into a timezone-aware UTC datetime."""
    return datetime.fromtimestamp(ms / 1000, tz=UTC)


def opt_ms_to_dt(ms: object) -> datetime | None:
    """Convert an optional epoch-millisecond column into a UTC datetime or None."""
    if ms is None:
        return None
    return ms_to_dt(int(cast("int", ms)))


def opt_str(value: object) -> str | None:
    """Convert an optional SQLite column value into str or None."""
    return None if value is None else str(value)


def opt_int(value: object) -> int | None:
    """Convert an optional SQLite column value into int or None."""
    return None if value is None else int(cast("int", value))


def opt_float(value: object) -> float | None:
    """Convert an optional SQLite column value into float or None."""
    return None if value is None else float(cast("float", value))


def loads_object(raw_json: str) -> object:
    """Parse JSON text into a typed object without propagating Any."""
    return cast("object", json.loads(raw_json))


def loads_dict(raw_json: str) -> dict[str, object]:
    """Parse a JSON object string into a string-keyed dictionary."""
    parsed = loads_object(raw_json)
    if not isinstance(parsed, dict):
        return {}
    typed = cast("dict[object, object]", parsed)
    return {str(k): v for k, v in typed.items()}


def loads_str_tuple(raw_json: str | None) -> tuple[str, ...]:
    """Parse a JSON array string into a tuple of strings."""
    if raw_json is None:
        return ()
    parsed = loads_object(raw_json)
    if not isinstance(parsed, list):
        return ()
    typed = cast("list[object]", parsed)
    return tuple(str(item) for item in typed)


def dumps_json(value: object) -> str:
    """Serialize a Python structure deterministically to compact UTF-8 JSON."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def parse_enum[E: StrEnum](enum_cls: type[E], raw: object) -> E:
    """Parse a database string column into the expected StrEnum."""
    return enum_cls(str(raw))


def row_str(row: sqlite3.Row, col: str) -> str:
    """Read a required string column from sqlite3.Row."""
    return str(cast("object", row[col]))


def row_int(row: sqlite3.Row, col: str) -> int:
    """Read a required integer column from sqlite3.Row."""
    return int(cast("int", row[col]))


def is_integrity_error(exc: BaseException) -> bool:
    """Return True if exc is a StorageError wrapping a sqlite3.IntegrityError."""
    return isinstance(exc, sqlite3.IntegrityError) or isinstance(
        exc.__cause__, sqlite3.IntegrityError
    )
