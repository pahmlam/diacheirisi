"""Internal dataclasses and SQLite decoders for runtime hosts, threads, turns, and items."""

import sqlite3
from dataclasses import dataclass
from datetime import datetime

from diacheirisi.schemas.enums import RuntimeHostMode, TurnStatus
from diacheirisi.store._row_decode import (
    loads_dict,
    ms_to_dt,
    opt_int,
    opt_ms_to_dt,
    opt_str,
    parse_enum,
    row_int,
    row_str,
)


@dataclass(frozen=True, slots=True)
class RuntimeHostRecord:
    """Persisted Codex App Server runtime host process record."""

    id: str
    mode: RuntimeHostMode
    binary_version: str
    protocol_fingerprint: str
    pid: int | None
    started_at: datetime
    socket_path: str | None
    ownership_nonce: str
    account_scope: str
    health: str
    process_start_time_ticks: str | None = None
    stopped_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class ConnectionRecord:
    """Persisted JSON-RPC connection generation record."""

    id: str
    runtime_host_id: str
    connection_generation: int
    opened_at: datetime
    closed_at: datetime | None
    close_reason: str | None


@dataclass(frozen=True, slots=True)
class ThreadRecord:
    """Persisted Codex thread record scoped to an account."""

    id: str
    runtime_host_ref: str
    account_scope: str
    codex_thread_id: str
    origin: str
    ownership: str
    parent_thread_id: str | None
    snapshot: dict[str, object] | None
    created_at: datetime
    updated_at: datetime
    agent_path: str | None = None
    depth: int = 0
    parent_relation_source: str | None = None
    freshness_at: datetime | None = None
    completeness: str = "complete"
    usage_scope: str = "self_only"


@dataclass(frozen=True, slots=True)
class ThreadBindingRecord:
    """Exclusive active binding between an attempt and a thread."""

    id: str
    attempt_id: str
    thread_id: str
    generation: int
    bound_at: datetime
    released_at: datetime | None


@dataclass(frozen=True, slots=True)
class TurnRecord:
    """Persisted Codex turn record under a thread and optional attempt."""

    id: str
    thread_id: str
    attempt_id: str | None
    codex_turn_id: str | None
    raw_status: str
    normalized_status: TurnStatus
    started_at: datetime
    ended_at: datetime | None
    input_hash: str
    turn_kind: str = "managed"


@dataclass(frozen=True, slots=True)
class ItemRecord:
    """Persisted normalized item event summary inside a turn."""

    id: str
    turn_id: str
    native_item_id: str | None
    item_type: str
    status: str
    summary: str
    artifact_ref: str | None
    created_at: datetime
    updated_at: datetime


def decode_host(row: sqlite3.Row) -> RuntimeHostRecord:
    """Decode a runtime_hosts row into RuntimeHostRecord."""
    keys = row.keys()
    return RuntimeHostRecord(
        id=row_str(row, "id"),
        mode=parse_enum(RuntimeHostMode, row["mode"]),
        binary_version=row_str(row, "binary_version"),
        protocol_fingerprint=row_str(row, "protocol_fingerprint"),
        pid=opt_int(row["pid"]),
        started_at=ms_to_dt(row_int(row, "started_at_ms")),
        socket_path=opt_str(row["socket_path"]),
        ownership_nonce=row_str(row, "ownership_nonce"),
        account_scope=row_str(row, "account_scope"),
        health=row_str(row, "health"),
        process_start_time_ticks=(
            opt_str(row["process_start_time_ticks"]) if "process_start_time_ticks" in keys else None
        ),
        stopped_at=opt_ms_to_dt(row["stopped_at_ms"]) if "stopped_at_ms" in keys else None,
    )


def decode_connection(row: sqlite3.Row) -> ConnectionRecord:
    """Decode a connections row into ConnectionRecord."""
    return ConnectionRecord(
        id=row_str(row, "id"),
        runtime_host_id=row_str(row, "runtime_host_id"),
        connection_generation=row_int(row, "connection_generation"),
        opened_at=ms_to_dt(row_int(row, "opened_at_ms")),
        closed_at=opt_ms_to_dt(row["closed_at_ms"]),
        close_reason=opt_str(row["close_reason"]),
    )


def decode_thread(row: sqlite3.Row) -> ThreadRecord:
    """Decode a threads row into ThreadRecord."""
    raw_snap = opt_str(row["snapshot_json"])
    keys = row.keys()
    return ThreadRecord(
        id=row_str(row, "id"),
        runtime_host_ref=row_str(row, "runtime_host_ref"),
        account_scope=row_str(row, "account_scope"),
        codex_thread_id=row_str(row, "codex_thread_id"),
        origin=row_str(row, "origin"),
        ownership=row_str(row, "ownership"),
        parent_thread_id=opt_str(row["parent_thread_id"]),
        snapshot=None if raw_snap is None else loads_dict(raw_snap),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
        agent_path=opt_str(row["agent_path"]) if "agent_path" in keys else None,
        depth=row_int(row, "depth") if "depth" in keys else 0,
        parent_relation_source=(
            opt_str(row["parent_relation_source"]) if "parent_relation_source" in keys else None
        ),
        freshness_at=opt_ms_to_dt(row["freshness_at_ms"]) if "freshness_at_ms" in keys else None,
        completeness=row_str(row, "completeness") if "completeness" in keys else "complete",
        usage_scope=row_str(row, "usage_scope") if "usage_scope" in keys else "self_only",
    )


def decode_binding(row: sqlite3.Row) -> ThreadBindingRecord:
    """Decode a thread_bindings row into ThreadBindingRecord."""
    return ThreadBindingRecord(
        id=row_str(row, "id"),
        attempt_id=row_str(row, "attempt_id"),
        thread_id=row_str(row, "thread_id"),
        generation=row_int(row, "generation"),
        bound_at=ms_to_dt(row_int(row, "bound_at_ms")),
        released_at=opt_ms_to_dt(row["released_at_ms"]),
    )


def decode_turn(row: sqlite3.Row) -> TurnRecord:
    """Decode a turns row into TurnRecord."""
    keys = row.keys()
    return TurnRecord(
        id=row_str(row, "id"),
        thread_id=row_str(row, "thread_id"),
        attempt_id=opt_str(row["attempt_id"]),
        codex_turn_id=opt_str(row["codex_turn_id"]),
        raw_status=row_str(row, "raw_status"),
        normalized_status=parse_enum(TurnStatus, row["normalized_status"]),
        started_at=ms_to_dt(row_int(row, "started_at_ms")),
        ended_at=opt_ms_to_dt(row["ended_at_ms"]),
        input_hash=row_str(row, "input_hash"),
        turn_kind=row_str(row, "turn_kind") if "turn_kind" in keys else "managed",
    )


def decode_item(row: sqlite3.Row) -> ItemRecord:
    """Decode an items row into ItemRecord."""
    return ItemRecord(
        id=row_str(row, "id"),
        turn_id=row_str(row, "turn_id"),
        native_item_id=opt_str(row["native_item_id"]),
        item_type=row_str(row, "item_type"),
        status=row_str(row, "status"),
        summary=row_str(row, "summary"),
        artifact_ref=opt_str(row["artifact_ref"]),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
    )
