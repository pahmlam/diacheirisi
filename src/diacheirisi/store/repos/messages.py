"""Typed SQLite repository for Phase 3 run/task message bus persistence."""

import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from diacheirisi.schemas.errors import NotFoundError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import (
    dt_to_ms,
    dumps_json,
    loads_dict,
    loads_str_tuple,
    ms_to_dt,
    opt_ms_to_dt,
    opt_str,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, WriteTransaction

__all__ = [
    "MessageRecord",
    "MessageRepository",
]


@dataclass(frozen=True, slots=True)
class MessageRecord:
    """Persisted structured message exchanged between agents, planner, and user."""

    id: str
    run_id: str
    producer_ref: str
    recipient_scope: str
    recipient_task_id: str | None
    task_id: str | None
    attempt_id: str | None
    type: str
    content: dict[str, object]
    artifact_refs: tuple[str, ...]
    trust_level: str
    sensitivity: str
    correlation_id: str | None
    reply_to_message_id: str | None
    state: str
    delivery_attempt_id: str | None
    delivery_error: str | None
    expires_at: datetime | None
    created_at: datetime
    updated_at: datetime


def _decode_message(row: sqlite3.Row) -> MessageRecord:
    """Decode a messages SQLite row into MessageRecord."""
    return MessageRecord(
        id=row_str(row, "id"),
        run_id=row_str(row, "run_id"),
        producer_ref=row_str(row, "producer_ref"),
        recipient_scope=row_str(row, "recipient_scope"),
        recipient_task_id=opt_str(row["recipient_task_id"]),
        task_id=opt_str(row["task_id"]),
        attempt_id=opt_str(row["attempt_id"]),
        type=row_str(row, "type"),
        content=loads_dict(row_str(row, "content_json")),
        artifact_refs=loads_str_tuple(row_str(row, "artifact_refs_json")),
        trust_level=row_str(row, "trust_level"),
        sensitivity=row_str(row, "sensitivity"),
        correlation_id=opt_str(row["correlation_id"]),
        reply_to_message_id=opt_str(row["reply_to_message_id"]),
        state=row_str(row, "state"),
        delivery_attempt_id=opt_str(row["delivery_attempt_id"]),
        delivery_error=opt_str(row["delivery_error"]),
        expires_at=opt_ms_to_dt(row["expires_at_ms"]),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
    )


class MessageRepository:
    """SQLite repository for run-scoped structured messages and delivery state."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def create_message(
        self,
        tx: WriteTransaction,
        *,
        run_id: str,
        producer_ref: str,
        recipient_scope: str,
        msg_type: str,
        content: dict[str, object],
        trust_level: str,
        sensitivity: str = "internal",
        recipient_task_id: str | None = None,
        task_id: str | None = None,
        attempt_id: str | None = None,
        artifact_refs: Sequence[str] = (),
        correlation_id: str | None = None,
        reply_to_message_id: str | None = None,
        state: str = "PENDING",
        delivery_attempt_id: str | None = None,
        delivery_error: str | None = None,
        expires_at: datetime | None = None,
        message_id: str | None = None,
        now: datetime | None = None,
    ) -> MessageRecord:
        """Persist a new message record on the run message bus."""
        mid = new_ulid("msg") if message_id is None else message_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        exp_ms = None if expires_at is None else dt_to_ms(expires_at)
        content_copy = dict(content)
        refs_tuple = tuple(artifact_refs)
        await tx.execute(
            """
            INSERT INTO messages (
                id, run_id, producer_ref, recipient_scope, recipient_task_id,
                task_id, attempt_id, type, content_json, artifact_refs_json,
                trust_level, sensitivity, correlation_id, reply_to_message_id,
                state, delivery_attempt_id, delivery_error, expires_at_ms,
                created_at_ms, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                mid,
                run_id,
                producer_ref,
                recipient_scope,
                recipient_task_id,
                task_id,
                attempt_id,
                msg_type,
                dumps_json(content_copy),
                dumps_json(list(refs_tuple)),
                trust_level,
                sensitivity,
                correlation_id,
                reply_to_message_id,
                state,
                delivery_attempt_id,
                delivery_error,
                exp_ms,
                ms,
                ms,
            ),
        )
        return MessageRecord(
            id=mid,
            run_id=run_id,
            producer_ref=producer_ref,
            recipient_scope=recipient_scope,
            recipient_task_id=recipient_task_id,
            task_id=task_id,
            attempt_id=attempt_id,
            type=msg_type,
            content=content_copy,
            artifact_refs=refs_tuple,
            trust_level=trust_level,
            sensitivity=sensitivity,
            correlation_id=correlation_id,
            reply_to_message_id=reply_to_message_id,
            state=state,
            delivery_attempt_id=delivery_attempt_id,
            delivery_error=delivery_error,
            expires_at=expires_at,
            created_at=ts,
            updated_at=ts,
        )

    async def get_message(self, message_id: str) -> MessageRecord | None:
        """Fetch a message by ID."""
        row = await self._db.fetch_one(
            "SELECT * FROM messages WHERE id = ?",
            (message_id,),
        )
        return None if row is None else _decode_message(row)

    async def list_messages(
        self,
        run_id: str,
        *,
        task_id: str | None = None,
        msg_type: str | None = None,
        state: str | None = None,
    ) -> list[MessageRecord]:
        """List messages for run_id with optional task, type, and state filters."""
        clauses = ["run_id = ?"]
        params: list[str] = [run_id]
        if task_id is not None:
            clauses.append("(task_id = ? OR recipient_task_id = ?)")
            params.extend((task_id, task_id))
        if msg_type is not None:
            clauses.append("type = ?")
            params.append(msg_type)
        if state is not None:
            clauses.append("state = ?")
            params.append(state)
        where_sql = " AND ".join(clauses)
        rows = await self._db.fetch_all(
            f"SELECT * FROM messages WHERE {where_sql} ORDER BY created_at_ms ASC, id ASC",
            tuple(params),
        )
        return [_decode_message(row) for row in rows]

    async def update_delivery_state(
        self,
        tx: WriteTransaction,
        message_id: str,
        *,
        state: str,
        delivery_attempt_id: str | None = None,
        delivery_error: str | None = None,
        now: datetime | None = None,
    ) -> MessageRecord:
        """Update delivery state, target attempt, and error details for a message."""
        row = await tx.fetch_one("SELECT * FROM messages WHERE id = ?", (message_id,))
        if row is None:
            raise NotFoundError(f"Message '{message_id}' not found")
        cur = _decode_message(row)
        ts = datetime.now(UTC) if now is None else now
        next_attempt = (
            cur.delivery_attempt_id if delivery_attempt_id is None else delivery_attempt_id
        )
        next_err = cur.delivery_error if delivery_error is None else delivery_error
        await tx.execute(
            """
            UPDATE messages
               SET state = ?, delivery_attempt_id = ?, delivery_error = ?, updated_at_ms = ?
             WHERE id = ?
            """,
            (state, next_attempt, next_err, dt_to_ms(ts), message_id),
        )
        return MessageRecord(
            id=cur.id,
            run_id=cur.run_id,
            producer_ref=cur.producer_ref,
            recipient_scope=cur.recipient_scope,
            recipient_task_id=cur.recipient_task_id,
            task_id=cur.task_id,
            attempt_id=cur.attempt_id,
            type=cur.type,
            content=cur.content,
            artifact_refs=cur.artifact_refs,
            trust_level=cur.trust_level,
            sensitivity=cur.sensitivity,
            correlation_id=cur.correlation_id,
            reply_to_message_id=cur.reply_to_message_id,
            state=state,
            delivery_attempt_id=next_attempt,
            delivery_error=next_err,
            expires_at=cur.expires_at,
            created_at=cur.created_at,
            updated_at=ts,
        )

    async def expire_messages_for_attempt(
        self,
        tx: WriteTransaction,
        attempt_id: str,
        *,
        reason: str,
        now: datetime | None = None,
    ) -> int:
        """Expire unacknowledged messages bound to attempt_id during handoff (AC-40)."""
        ts = datetime.now(UTC) if now is None else now
        cursor = await tx.execute(
            """
            UPDATE messages
               SET state = 'EXPIRED',
                   delivery_error = ?,
                   updated_at_ms = ?
             WHERE (attempt_id = ? OR delivery_attempt_id = ?)
               AND state IN ('PENDING', 'SENT')
            """,
            (reason, dt_to_ms(ts), attempt_id, attempt_id),
        )
        return cursor.rowcount
