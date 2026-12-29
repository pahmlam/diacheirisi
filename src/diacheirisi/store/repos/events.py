"""Typed repository for normalized event stream persistence and cursor queries."""

import sqlite3
from datetime import datetime

from diacheirisi.schemas.enums import Severity
from diacheirisi.schemas.events import EventEnvelope, EventProvenance, EventScope
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import (
    dt_to_ms,
    dumps_json,
    loads_dict,
    ms_to_dt,
    opt_int,
    opt_str,
    parse_enum,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, WriteTransaction


def _decode_event(row: sqlite3.Row) -> EventEnvelope:
    """Decode a SQLite events row into an EventEnvelope."""
    provenance_dict = loads_dict(row_str(row, "provenance_json"))
    provenance = EventProvenance.model_validate(provenance_dict)
    payload = loads_dict(row_str(row, "payload_json"))
    return EventEnvelope(
        schema_version=1,
        seq=row_int(row, "seq"),
        event_id=row_str(row, "event_id"),
        type=row_str(row, "type"),
        source=row_str(row, "source"),
        occurred_at=ms_to_dt(row_int(row, "occurred_at_ms")),
        received_at=ms_to_dt(row_int(row, "received_at_ms")),
        scope=EventScope(
            project_id=opt_str(row["project_id"]),
            run_id=opt_str(row["run_id"]),
            task_id=opt_str(row["task_id"]),
            attempt_id=opt_str(row["attempt_id"]),
            agent_id=opt_str(row["agent_id"]),
            runtime_host_id=opt_str(row["runtime_host_id"]),
            connection_generation=opt_int(row["connection_generation"]),
            thread_id=opt_str(row["thread_id"]),
            turn_id=opt_str(row["turn_id"]),
            item_id=opt_str(row["item_id"]),
        ),
        correlation_id=opt_str(row["correlation_id"]),
        causation_id=opt_str(row["causation_id"]),
        severity=parse_enum(Severity, row["severity"]),
        provenance=provenance,
        payload=payload,
    )


class EventRepository:
    """SQLite repository for appending and cursor-querying EventEnvelopes."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def append_event(
        self,
        tx: WriteTransaction,
        *,
        event_type: str,
        source: str,
        occurred_at: datetime,
        received_at: datetime,
        provenance: EventProvenance,
        payload: dict[str, object],
        scope: EventScope | None = None,
        correlation_id: str | None = None,
        causation_id: str | None = None,
        severity: Severity = Severity.INFO,
        event_id: str | None = None,
    ) -> EventEnvelope:
        """Append an event and return the persisted EventEnvelope with monotonic DB seq."""
        eid = new_ulid("evt") if event_id is None else event_id
        effective_scope = EventScope() if scope is None else scope
        cursor = await tx.execute(
            """
            INSERT INTO events (
                event_id, schema_version, type, source, occurred_at_ms, received_at_ms,
                project_id, run_id, task_id, attempt_id, agent_id, runtime_host_id,
                connection_generation, thread_id, turn_id, item_id,
                correlation_id, causation_id, severity, provenance_json, payload_json
            ) VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                eid,
                event_type,
                source,
                dt_to_ms(occurred_at),
                dt_to_ms(received_at),
                effective_scope.project_id,
                effective_scope.run_id,
                effective_scope.task_id,
                effective_scope.attempt_id,
                effective_scope.agent_id,
                effective_scope.runtime_host_id,
                effective_scope.connection_generation,
                effective_scope.thread_id,
                effective_scope.turn_id,
                effective_scope.item_id,
                correlation_id,
                causation_id,
                severity.value,
                provenance.model_dump_json(by_alias=True),
                dumps_json(payload),
            ),
        )
        seq = cursor.lastrowid
        assert seq is not None and seq >= 1
        return EventEnvelope(
            schema_version=1,
            seq=seq,
            event_id=eid,
            type=event_type,
            source=source,
            occurred_at=occurred_at,
            received_at=received_at,
            scope=effective_scope,
            correlation_id=correlation_id,
            causation_id=causation_id,
            severity=severity,
            provenance=provenance,
            payload=payload,
        )

    async def latest_seq(self) -> int:
        """Return the highest persisted event sequence number, or 0 if empty."""
        row = await self._db.fetch_one("SELECT COALESCE(MAX(seq), 0) AS max_seq FROM events")
        if row is None:
            return 0
        return row_int(row, "max_seq")

    async def list_events(
        self,
        *,
        after_seq: int = 0,
        limit: int = 100,
        tail: bool = False,
        project_id: str | None = None,
        task_id: str | None = None,
        attempt_id: str | None = None,
        event_type: str | None = None,
    ) -> tuple[int, list[EventEnvelope]]:
        """Query events after `after_seq` (or latest `limit` if tail=True)."""
        clamped_limit = max(1, min(limit, 1000))
        clauses = ["seq > ?"]
        params: list[str | int] = [after_seq]
        if project_id is not None:
            clauses.append("project_id = ?")
            params.append(project_id)
        if task_id is not None:
            clauses.append("task_id = ?")
            params.append(task_id)
        if attempt_id is not None:
            clauses.append("attempt_id = ?")
            params.append(attempt_id)
        if event_type is not None:
            clauses.append("type = ?")
            params.append(event_type)
        where_sql = " AND ".join(clauses)
        params.append(clamped_limit)
        order_dir = "DESC" if tail else "ASC"

        def _query(conn: sqlite3.Connection) -> tuple[int, list[EventEnvelope]]:
            """Read current max seq watermark and matching event rows inside a single snapshot."""
            # Hold a single WAL read snapshot so as_of_seq never lags behind returned rows.
            conn.execute("BEGIN")
            try:
                max_row = conn.execute(
                    "SELECT COALESCE(MAX(seq), 0) AS max_seq FROM events"
                ).fetchone()
                as_of_seq = row_int(max_row, "max_seq") if max_row is not None else 0
                rows = conn.execute(
                    f"SELECT * FROM events WHERE {where_sql} ORDER BY seq {order_dir} LIMIT ?",
                    tuple(params),
                ).fetchall()
            finally:
                conn.execute("ROLLBACK")
            decoded = [_decode_event(row) for row in (reversed(rows) if tail else rows)]
            return as_of_seq, decoded

        return await self._db.read(_query)
