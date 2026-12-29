"""Typed SQLite repository for immutable task handoff bundles."""

import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime

from diacheirisi.schemas.errors import NotFoundError, StateConflictError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import (
    dt_to_ms,
    dumps_json,
    ms_to_dt,
    opt_str,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, WriteTransaction

__all__ = [
    "HandoffBundleRecord",
    "HandoffRepository",
]


def _to_json_str(value: str | dict[str, object]) -> str:
    """Normalize a JSON string or dict payload into deterministic JSON text."""
    return value if isinstance(value, str) else dumps_json(value)


@dataclass(frozen=True, slots=True)
class HandoffBundleRecord:
    """Persisted immutable handoff bundle transferring context and remaining budget."""

    id: str
    run_id: str
    task_id: str
    task_revision: int
    from_attempt_id: str
    to_attempt_id: str | None
    from_agent_id: str
    to_agent_id: str | None
    bundle_json: str
    bundle_hash: str
    artifact_id: str | None
    created_by: str
    reason: str
    created_at: datetime


def _decode_handoff(row: sqlite3.Row) -> HandoffBundleRecord:
    """Decode a handoff_bundles SQLite row into HandoffBundleRecord."""
    return HandoffBundleRecord(
        id=row_str(row, "id"),
        run_id=row_str(row, "run_id"),
        task_id=row_str(row, "task_id"),
        task_revision=row_int(row, "task_revision"),
        from_attempt_id=row_str(row, "from_attempt_id"),
        to_attempt_id=opt_str(row["to_attempt_id"]),
        from_agent_id=row_str(row, "from_agent_id"),
        to_agent_id=opt_str(row["to_agent_id"]),
        bundle_json=row_str(row, "bundle_json"),
        bundle_hash=row_str(row, "bundle_hash"),
        artifact_id=opt_str(row["artifact_id"]),
        created_by=row_str(row, "created_by"),
        reason=row_str(row, "reason"),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
    )


class HandoffRepository:
    """SQLite repository for immutable task handoff bundles and target binding."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def create_handoff(
        self,
        tx: WriteTransaction,
        *,
        run_id: str,
        task_id: str,
        task_revision: int,
        from_attempt_id: str,
        from_agent_id: str,
        bundle_json: str | dict[str, object],
        bundle_hash: str,
        created_by: str,
        reason: str,
        to_attempt_id: str | None = None,
        to_agent_id: str | None = None,
        artifact_id: str | None = None,
        handoff_id: str | None = None,
        now: datetime | None = None,
    ) -> HandoffBundleRecord:
        """Persist a new immutable handoff bundle record."""
        hid = new_ulid("hnd") if handoff_id is None else handoff_id
        ts = datetime.now(UTC) if now is None else now
        bundle_str = _to_json_str(bundle_json)
        await tx.execute(
            """
            INSERT INTO handoff_bundles (
                id, run_id, task_id, task_revision, from_attempt_id,
                to_attempt_id, from_agent_id, to_agent_id, bundle_json,
                bundle_hash, artifact_id, created_by, reason, created_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                hid,
                run_id,
                task_id,
                task_revision,
                from_attempt_id,
                to_attempt_id,
                from_agent_id,
                to_agent_id,
                bundle_str,
                bundle_hash,
                artifact_id,
                created_by,
                reason,
                dt_to_ms(ts),
            ),
        )
        return HandoffBundleRecord(
            id=hid,
            run_id=run_id,
            task_id=task_id,
            task_revision=task_revision,
            from_attempt_id=from_attempt_id,
            to_attempt_id=to_attempt_id,
            from_agent_id=from_agent_id,
            to_agent_id=to_agent_id,
            bundle_json=bundle_str,
            bundle_hash=bundle_hash,
            artifact_id=artifact_id,
            created_by=created_by,
            reason=reason,
            created_at=ts,
        )

    async def get_handoff(self, handoff_id: str) -> HandoffBundleRecord | None:
        """Fetch a handoff bundle by ID."""
        row = await self._db.fetch_one(
            "SELECT * FROM handoff_bundles WHERE id = ?",
            (handoff_id,),
        )
        return None if row is None else _decode_handoff(row)

    async def list_handoffs_for_task(self, task_id: str) -> list[HandoffBundleRecord]:
        """List all handoff bundles created for task_id ordered chronologically."""
        rows = await self._db.fetch_all(
            """
            SELECT * FROM handoff_bundles
             WHERE task_id = ?
             ORDER BY created_at_ms ASC, id ASC
            """,
            (task_id,),
        )
        return [_decode_handoff(row) for row in rows]

    async def bind_target_attempt(
        self,
        tx: WriteTransaction,
        handoff_id: str,
        *,
        to_attempt_id: str,
        to_agent_id: str,
    ) -> HandoffBundleRecord:
        """Bind the receiving attempt and agent IDs onto an existing handoff bundle."""
        row = await tx.fetch_one(
            "SELECT * FROM handoff_bundles WHERE id = ?",
            (handoff_id,),
        )
        if row is None:
            raise NotFoundError(f"Handoff bundle '{handoff_id}' not found")
        cur = _decode_handoff(row)
        if cur.to_attempt_id is not None and cur.to_attempt_id != to_attempt_id:
            raise StateConflictError(
                f"Handoff bundle '{handoff_id}' is already bound to '{cur.to_attempt_id}'"
            )
        await tx.execute(
            """
            UPDATE handoff_bundles
               SET to_attempt_id = ?, to_agent_id = ?
             WHERE id = ?
            """,
            (to_attempt_id, to_agent_id, handoff_id),
        )
        return HandoffBundleRecord(
            id=cur.id,
            run_id=cur.run_id,
            task_id=cur.task_id,
            task_revision=cur.task_revision,
            from_attempt_id=cur.from_attempt_id,
            to_attempt_id=to_attempt_id,
            from_agent_id=cur.from_agent_id,
            to_agent_id=to_agent_id,
            bundle_json=cur.bundle_json,
            bundle_hash=cur.bundle_hash,
            artifact_id=cur.artifact_id,
            created_by=cur.created_by,
            reason=cur.reason,
            created_at=cur.created_at,
        )
