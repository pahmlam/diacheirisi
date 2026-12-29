"""Typed SQLite repository for intermediate condition='code' integration snapshots."""

import sqlite3
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import cast

from diacheirisi.schemas.errors import NotFoundError, StaleVersionError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import (
    dt_to_ms,
    dumps_json,
    loads_dict,
    loads_object,
    loads_str_tuple,
    ms_to_dt,
    opt_str,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, WriteTransaction

__all__ = [
    "IntegrationSnapshotRecord",
    "SnapshotRepository",
]


def _loads_str_dict(raw_json: str) -> dict[str, str]:
    """Parse a JSON object string into a str->str dictionary."""
    parsed = loads_object(raw_json)
    if not isinstance(parsed, dict):
        return {}
    typed = cast("dict[object, object]", parsed)
    return {str(k): str(v) for k, v in typed.items()}


def _loads_dict_tuple(raw_json: str) -> tuple[dict[str, object], ...]:
    """Parse a JSON array of objects into a tuple of string-keyed dicts."""
    parsed = loads_object(raw_json)
    if not isinstance(parsed, list):
        return ()
    items: list[dict[str, object]] = []
    for elem in cast("list[object]", parsed):
        if isinstance(elem, dict):
            typed = cast("dict[object, object]", elem)
            items.append({str(k): v for k, v in typed.items()})
    return tuple(items)


@dataclass(frozen=True, slots=True)
class IntegrationSnapshotRecord:
    """Persisted intermediate Git integration snapshot for condition='code' dependencies."""

    id: str
    run_id: str
    project_id: str
    upstream_set_hash: str
    upstream_task_ids: tuple[str, ...]
    upstream_candidate_shas: dict[str, str]
    branch_ref: str
    base_sha: str
    snapshot_sha: str | None
    workspace_id: str | None
    state: str
    gate_summary: dict[str, object]
    conflict_details: tuple[dict[str, object], ...]
    stale_reason: str | None
    version: int
    created_at: datetime
    updated_at: datetime


def _decode_snapshot(row: sqlite3.Row) -> IntegrationSnapshotRecord:
    """Decode an integration_snapshots SQLite row into IntegrationSnapshotRecord."""
    return IntegrationSnapshotRecord(
        id=row_str(row, "id"),
        run_id=row_str(row, "run_id"),
        project_id=row_str(row, "project_id"),
        upstream_set_hash=row_str(row, "upstream_set_hash"),
        upstream_task_ids=loads_str_tuple(row_str(row, "upstream_task_ids_json")),
        upstream_candidate_shas=_loads_str_dict(row_str(row, "upstream_candidate_shas_json")),
        branch_ref=row_str(row, "branch_ref"),
        base_sha=row_str(row, "base_sha"),
        snapshot_sha=opt_str(row["snapshot_sha"]),
        workspace_id=opt_str(row["workspace_id"]),
        state=row_str(row, "state"),
        gate_summary=loads_dict(row_str(row, "gate_summary_json")),
        conflict_details=_loads_dict_tuple(row_str(row, "conflict_details_json")),
        stale_reason=opt_str(row["stale_reason"]),
        version=row_int(row, "version"),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
    )


class SnapshotRepository:
    """SQLite repository for integration snapshots and reuse/staleness tracking."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def create_snapshot(
        self,
        tx: WriteTransaction,
        *,
        run_id: str,
        project_id: str,
        upstream_set_hash: str,
        upstream_task_ids: Sequence[str],
        upstream_candidate_shas: Mapping[str, str],
        branch_ref: str,
        base_sha: str,
        snapshot_sha: str | None = None,
        workspace_id: str | None = None,
        state: str = "BUILDING",
        gate_summary: dict[str, object] | None = None,
        conflict_details: Sequence[dict[str, object]] = (),
        stale_reason: str | None = None,
        snapshot_id: str | None = None,
        now: datetime | None = None,
    ) -> IntegrationSnapshotRecord:
        """Persist a new integration snapshot record."""
        sid = new_ulid("snap") if snapshot_id is None else snapshot_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        task_ids_tuple = tuple(upstream_task_ids)
        cand_shas = {str(k): str(v) for k, v in upstream_candidate_shas.items()}
        summary = {} if gate_summary is None else dict(gate_summary)
        conflicts = tuple(dict(item) for item in conflict_details)
        await tx.execute(
            """
            INSERT INTO integration_snapshots (
                id, run_id, project_id, upstream_set_hash, upstream_task_ids_json,
                upstream_candidate_shas_json, branch_ref, base_sha, snapshot_sha,
                workspace_id, state, gate_summary_json, conflict_details_json,
                stale_reason, version, created_at_ms, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
            """,
            (
                sid,
                run_id,
                project_id,
                upstream_set_hash,
                dumps_json(list(task_ids_tuple)),
                dumps_json(cand_shas),
                branch_ref,
                base_sha,
                snapshot_sha,
                workspace_id,
                state,
                dumps_json(summary),
                dumps_json(list(conflicts)),
                stale_reason,
                ms,
                ms,
            ),
        )
        return IntegrationSnapshotRecord(
            id=sid,
            run_id=run_id,
            project_id=project_id,
            upstream_set_hash=upstream_set_hash,
            upstream_task_ids=task_ids_tuple,
            upstream_candidate_shas=cand_shas,
            branch_ref=branch_ref,
            base_sha=base_sha,
            snapshot_sha=snapshot_sha,
            workspace_id=workspace_id,
            state=state,
            gate_summary=summary,
            conflict_details=conflicts,
            stale_reason=stale_reason,
            version=1,
            created_at=ts,
            updated_at=ts,
        )

    async def get_snapshot(self, snapshot_id: str) -> IntegrationSnapshotRecord | None:
        """Fetch an integration snapshot by ID."""
        row = await self._db.fetch_one(
            "SELECT * FROM integration_snapshots WHERE id = ?",
            (snapshot_id,),
        )
        return None if row is None else _decode_snapshot(row)

    async def list_snapshots_for_run(self, run_id: str) -> list[IntegrationSnapshotRecord]:
        """List all integration snapshots for a workflow run ordered chronologically."""
        rows = await self._db.fetch_all(
            """
            SELECT * FROM integration_snapshots
             WHERE run_id = ?
             ORDER BY created_at_ms ASC, id ASC
            """,
            (run_id,),
        )
        return [_decode_snapshot(row) for row in rows]

    async def find_reusable_snapshot(
        self,
        run_id: str,
        upstream_set_hash: str,
    ) -> IntegrationSnapshotRecord | None:
        """Return an active non-STALE snapshot matching (run_id, upstream_set_hash), if any."""
        row = await self._db.fetch_one(
            """
            SELECT * FROM integration_snapshots
             WHERE run_id = ?
               AND upstream_set_hash = ?
               AND state <> 'STALE'
             ORDER BY
               CASE state
                 WHEN 'READY' THEN 0
                 WHEN 'BUILDING' THEN 1
                 ELSE 2
               END,
               created_at_ms DESC,
               id DESC
             LIMIT 1
            """,
            (run_id, upstream_set_hash),
        )
        return None if row is None else _decode_snapshot(row)

    async def update_snapshot(
        self,
        tx: WriteTransaction,
        snapshot_id: str,
        *,
        expected_version: int,
        state: str,
        snapshot_sha: str | None = None,
        workspace_id: str | None = None,
        gate_summary: dict[str, object] | None = None,
        conflict_details: Sequence[dict[str, object]] | None = None,
        stale_reason: str | None = None,
        now: datetime | None = None,
    ) -> IntegrationSnapshotRecord:
        """Update integration snapshot state and metadata with optimistic version locking."""
        row = await tx.fetch_one(
            "SELECT * FROM integration_snapshots WHERE id = ?",
            (snapshot_id,),
        )
        if row is None:
            raise NotFoundError(f"Integration snapshot '{snapshot_id}' not found")
        cur = _decode_snapshot(row)
        if cur.version != expected_version:
            raise StaleVersionError(
                f"Integration snapshot '{snapshot_id}' version mismatch",
                details={"currentVersion": cur.version},
            )
        ts = datetime.now(UTC) if now is None else now
        next_sha = cur.snapshot_sha if snapshot_sha is None else snapshot_sha
        next_ws = cur.workspace_id if workspace_id is None else workspace_id
        next_summary = cur.gate_summary if gate_summary is None else dict(gate_summary)
        next_conflicts = (
            cur.conflict_details
            if conflict_details is None
            else tuple(dict(item) for item in conflict_details)
        )
        next_stale_reason = cur.stale_reason if stale_reason is None else stale_reason
        next_ver = cur.version + 1
        cursor = await tx.execute(
            """
            UPDATE integration_snapshots
               SET state = ?, snapshot_sha = ?, workspace_id = ?,
                   gate_summary_json = ?, conflict_details_json = ?,
                   stale_reason = ?, version = ?, updated_at_ms = ?
             WHERE id = ? AND version = ?
            """,
            (
                state,
                next_sha,
                next_ws,
                dumps_json(next_summary),
                dumps_json(list(next_conflicts)),
                next_stale_reason,
                next_ver,
                dt_to_ms(ts),
                snapshot_id,
                expected_version,
            ),
        )
        if cursor.rowcount == 0:
            raise StaleVersionError(f"Integration snapshot '{snapshot_id}' changed concurrently")
        return IntegrationSnapshotRecord(
            id=cur.id,
            run_id=cur.run_id,
            project_id=cur.project_id,
            upstream_set_hash=cur.upstream_set_hash,
            upstream_task_ids=cur.upstream_task_ids,
            upstream_candidate_shas=cur.upstream_candidate_shas,
            branch_ref=cur.branch_ref,
            base_sha=cur.base_sha,
            snapshot_sha=next_sha,
            workspace_id=next_ws,
            state=state,
            gate_summary=next_summary,
            conflict_details=next_conflicts,
            stale_reason=next_stale_reason,
            version=next_ver,
            created_at=cur.created_at,
            updated_at=ts,
        )

    async def mark_snapshots_stale(
        self,
        tx: WriteTransaction,
        snapshot_ids: Sequence[str],
        *,
        reason: str,
        now: datetime | None = None,
    ) -> int:
        """Mark non-STALE integration snapshots STALE when upstream tasks/artifacts change."""
        if not snapshot_ids:
            return 0
        ts = datetime.now(UTC) if now is None else now
        placeholders = ", ".join("?" for _ in snapshot_ids)
        cursor = await tx.execute(
            f"""
            UPDATE integration_snapshots
               SET state = 'STALE',
                   stale_reason = ?,
                   version = version + 1,
                   updated_at_ms = ?
             WHERE id IN ({placeholders})
               AND state <> 'STALE'
            """,
            (reason, dt_to_ms(ts), *snapshot_ids),
        )
        return cursor.rowcount
