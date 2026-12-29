"""Append-only audit log writer and query repository (INV-07, Spec §18.1)."""

import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime

from diacheirisi.core.redaction import redact_text
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import dt_to_ms, ms_to_dt, opt_int, opt_str, row_int, row_str
from diacheirisi.store.database import Database, WriteTransaction


@dataclass(frozen=True, slots=True)
class AuditEntry:
    """Immutable audit record matching the `audit_entries` SQLite table."""

    id: str
    actor: str
    action: str
    target: str
    before_hash: str | None
    after_hash: str | None
    reason: str
    operation_id: str | None
    event_seq: int | None
    created_at: datetime


def _decode_audit_row(row: sqlite3.Row) -> AuditEntry:
    """Decode a SQLite audit_entries row into an immutable AuditEntry."""
    return AuditEntry(
        id=row_str(row, "id"),
        actor=row_str(row, "actor"),
        action=row_str(row, "action"),
        target=row_str(row, "target"),
        before_hash=opt_str(row["before_hash"]),
        after_hash=opt_str(row["after_hash"]),
        reason=row_str(row, "reason"),
        operation_id=opt_str(row["operation_id"]),
        event_seq=opt_int(row["event_seq"]),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
    )


class AuditRepository:
    """Append-only writer and reader for `audit_entries`."""

    def __init__(self, db: Database) -> None:
        """Bind audit repository to the SQLite Database."""
        self._db = db

    async def append(
        self,
        tx: WriteTransaction,
        *,
        actor: str,
        action: str,
        target: str,
        reason: str,
        before_hash: str | None = None,
        after_hash: str | None = None,
        operation_id: str | None = None,
        event_seq: int | None = None,
        audit_id: str | None = None,
        created_at: datetime | None = None,
    ) -> AuditEntry:
        """Append a single immutable audit record inside an active write transaction."""
        aid = new_ulid("aud") if audit_id is None else audit_id
        now = datetime.now(UTC) if created_at is None else created_at
        safe_reason = redact_text(reason)
        await tx.execute(
            """
            INSERT INTO audit_entries (
                id, actor, action, target, before_hash, after_hash,
                reason, operation_id, event_seq, created_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                aid,
                actor,
                action,
                target,
                before_hash,
                after_hash,
                safe_reason,
                operation_id,
                event_seq,
                dt_to_ms(now),
            ),
        )
        return AuditEntry(
            id=aid,
            actor=actor,
            action=action,
            target=target,
            before_hash=before_hash,
            after_hash=after_hash,
            reason=safe_reason,
            operation_id=operation_id,
            event_seq=event_seq,
            created_at=now,
        )

    async def list_entries(
        self,
        *,
        target: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[AuditEntry]:
        """Query audit entries ordered newest-first with optional target filtering."""
        clamped_limit = max(1, min(limit, 1000))
        clamped_offset = max(0, offset)
        if target is not None:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM audit_entries
                 WHERE target = ?
                 ORDER BY created_at_ms DESC, id DESC
                 LIMIT ? OFFSET ?
                """,
                (target, clamped_limit, clamped_offset),
            )
        else:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM audit_entries
                 ORDER BY created_at_ms DESC, id DESC
                 LIMIT ? OFFSET ?
                """,
                (clamped_limit, clamped_offset),
            )
        return [_decode_audit_row(row) for row in rows]
