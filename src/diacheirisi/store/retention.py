"""Export-before-prune retention engine with SQL FK and JSON soft-ref protection (AC-36)."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
import re
import secrets
import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import assert_never, cast

from diacheirisi.core.redaction import redact_value
from diacheirisi.core.retention import (
    RetentionCutoffs,
    RetentionPolicy,
    RetentionSummary,
    classify_artifact_retention,
    compute_retention_cutoffs,
    extract_artifact_ids,
)
from diacheirisi.schemas.errors import StorageError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import dt_to_ms
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database

_DELETE_BATCH_SIZE = 400
_ENTITY_ID_RE = re.compile(r"(run|task|att)_[0-9A-HJKMNP-TV-Z]{26}")


@dataclass(frozen=True, slots=True)
class DataExportResult:
    """Metadata for a redacted JSON scope export written to disk."""

    export_path: Path
    sha256: str
    size_bytes: int
    record_counts: dict[str, int]
    created_at: datetime


@dataclass(frozen=True, slots=True)
class _PrunePlan:
    """Exact row sets selected for export-before-prune and deletion."""

    event_rows: tuple[dict[str, object], ...]
    item_rows: tuple[dict[str, object], ...]
    audit_rows: tuple[dict[str, object], ...]
    artifact_rows: tuple[dict[str, object], ...]
    event_seqs: tuple[int, ...]
    item_ids: tuple[str, ...]
    audit_ids: tuple[str, ...]
    artifact_ids: tuple[str, ...]
    pruned_diagnostics: int
    preserved_active_count: int


def _row_to_redacted_dict(row: sqlite3.Row) -> dict[str, object]:
    """Convert a SQLite row to a dictionary, decoding JSON columns before redacting."""
    raw: dict[str, object] = {}
    for key in tuple(row.keys()):
        val: object = row[key]
        if key.endswith("_json") and isinstance(val, str):
            with contextlib.suppress(ValueError):
                val = cast("object", json.loads(val))
        raw[key] = val
    redacted = redact_value(raw)
    assert isinstance(redacted, dict)
    return cast("dict[str, object]", redacted)


def _write_secure_json_sync(dest: Path, payload: object) -> tuple[str, int]:
    """Atomically write redacted JSON with 0o700 dir, 0o600 file, and fsync."""
    try:
        dest.parent.mkdir(parents=True, exist_ok=True)
        if os.name == "posix":
            os.chmod(dest.parent, 0o700)
        encoded = (
            json.dumps(redact_value(payload), indent=2, sort_keys=True, ensure_ascii=False) + "\n"
        ).encode("utf-8")
        digest = hashlib.sha256(encoded).hexdigest()
        tmp_path = dest.parent / f".{dest.name}.tmp.{os.getpid()}.{secrets.token_hex(6)}"
        fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            view = memoryview(encoded)
            written = 0
            while written < len(view):
                written += os.write(fd, view[written:])
            os.fsync(fd)
        except BaseException:
            os.close(fd)
            tmp_path.unlink(missing_ok=True)
            raise
        os.close(fd)
        os.replace(tmp_path, dest)
        if os.name == "posix":
            os.chmod(dest, 0o600)
        return digest, len(encoded)
    except OSError as exc:
        raise StorageError(
            f"Failed writing export file '{dest}': {exc}",
            details={"cause": type(exc).__name__},
        ) from exc


def _collect_protected_ids(
    conn: sqlite3.Connection,
) -> tuple[set[str], set[str], set[str], set[str], set[str], int]:
    """Compute active run/task/attempt/turn/usage-baseline sets inside the snapshot."""
    active_runs = {
        str(r[0])
        for r in conn.execute(
            "SELECT id FROM workflow_runs WHERE status NOT IN ('COMPLETED', 'CANCELLED', 'FAILED')"
        ).fetchall()
    }
    active_tasks = {
        str(r[0])
        for r in conn.execute(
            """
            SELECT id FROM tasks
             WHERE status IN (
                 'RESERVED', 'RUNNING', 'VALIDATING', 'REVIEWING', 'RECONCILING', 'CANCELLING'
             )
            """
        ).fetchall()
    }
    if active_runs:
        placeholders = ",".join("?" for _ in active_runs)
        for r in conn.execute(
            f"SELECT id FROM tasks WHERE run_id IN ({placeholders})", tuple(active_runs)
        ).fetchall():
            active_tasks.add(str(r[0]))

    active_attempts = {
        str(r[0])
        for r in conn.execute(
            """
            SELECT id FROM attempts
             WHERE state IN ('CREATED', 'DISPATCHING', 'ACTIVE', 'STOP_REQUESTED', 'RECONCILING')
            """
        ).fetchall()
    }
    if active_tasks:
        placeholders = ",".join("?" for _ in active_tasks)
        for r in conn.execute(
            f"SELECT id FROM attempts WHERE task_id IN ({placeholders})", tuple(active_tasks)
        ).fetchall():
            active_attempts.add(str(r[0]))

    cmd_rows = conn.execute(
        """
        SELECT operation_id, target FROM commands
         WHERE state IN ('PENDING', 'IN_FLIGHT', 'ACKNOWLEDGED', 'UNKNOWN')
        """
    ).fetchall()
    for row in cmd_rows:
        target = str(row[1])
        for match in _ENTITY_ID_RE.finditer(target):
            prefix = match.group(1)
            eid = match.group(0)
            if prefix == "run":
                active_runs.add(eid)
            elif prefix == "task":
                active_tasks.add(eid)
            else:
                active_attempts.add(eid)

    active_turns = {
        str(r[0])
        for r in conn.execute(
            """
            SELECT id FROM turns
             WHERE normalized_status IN (
                 'START_REQUESTED', 'IN_PROGRESS', 'INTERRUPT_REQUESTED', 'UNKNOWN'
             )
            """
        ).fetchall()
    }
    if active_attempts:
        placeholders = ",".join("?" for _ in active_attempts)
        for r in conn.execute(
            f"SELECT id FROM turns WHERE attempt_id IN ({placeholders})", tuple(active_attempts)
        ).fetchall():
            active_turns.add(str(r[0]))

    active_usage_samples: set[str] = set()
    usage_rows = conn.execute(
        """
        SELECT turn_id, baseline_sample_id, end_sample_id
          FROM turn_usage
         WHERE status IN ('pending', 'live', 'unknown')
        """
    ).fetchall()
    for row in usage_rows:
        active_turns.add(str(row[0]))
        if row[1] is not None:
            active_usage_samples.add(str(row[1]))
        if row[2] is not None:
            active_usage_samples.add(str(row[2]))
    if active_turns:
        placeholders = ",".join("?" for _ in active_turns)
        for row in conn.execute(
            f"""
            SELECT baseline_sample_id, end_sample_id
              FROM turn_usage
             WHERE turn_id IN ({placeholders})
            """,
            tuple(active_turns),
        ).fetchall():
            if row[0] is not None:
                active_usage_samples.add(str(row[0]))
            if row[1] is not None:
                active_usage_samples.add(str(row[1]))

    preserved_count = (
        len(active_runs)
        + len(active_tasks)
        + len(active_attempts)
        + len(cmd_rows)
        + len(active_usage_samples)
    )
    return (
        active_runs,
        active_tasks,
        active_attempts,
        active_turns,
        active_usage_samples,
        preserved_count,
    )


def _collect_protected_artifacts(
    conn: sqlite3.Connection,
    *,
    pruned_event_seqs: set[int],
    pruned_item_ids: set[str],
    active_producers: set[str],
) -> set[str]:
    """Collect every artifact ID referenced by SQL FKs, JSON soft refs, or active producers."""
    protected: set[str] = set()

    for row in conn.execute(
        "SELECT id, artifact_ref FROM items WHERE artifact_ref IS NOT NULL"
    ).fetchall():
        if str(row[0]) not in pruned_item_ids:
            protected.add(str(row[1]))

    fk_queries = (
        "SELECT evidence_artifact_id FROM gate_runs WHERE evidence_artifact_id IS NOT NULL",
        "SELECT artifact_id FROM handoff_bundles WHERE artifact_id IS NOT NULL",
        "SELECT redacted_preview_ref FROM prompt_records WHERE redacted_preview_ref IS NOT NULL",
        "SELECT artifact_id FROM artifact_dependencies",
    )
    for sql in fk_queries:
        for row in conn.execute(sql).fetchall():
            protected.add(str(row[0]))

    soft_queries = (
        "SELECT artifact_refs_json FROM messages",
        "SELECT evidence_refs_json FROM alerts",
        "SELECT evidence_refs_json FROM recommendations",
        "SELECT findings_json FROM gate_runs",
        "SELECT evidence_refs_json FROM usage_revisions",
        "SELECT bundle_json FROM handoff_bundles",
    )
    for sql in soft_queries:
        for row in conn.execute(sql).fetchall():
            protected.update(extract_artifact_ids(str(row[0])))

    for row in conn.execute("SELECT seq, payload_json FROM events").fetchall():
        if int(row[0]) not in pruned_event_seqs:
            protected.update(extract_artifact_ids(str(row[1])))

    if active_producers:
        for row in conn.execute("SELECT id, producer_ref FROM artifacts").fetchall():
            if str(row[1]) in active_producers:
                protected.add(str(row[0]))

    return protected


def _compute_prune_plan(conn: sqlite3.Connection, cutoffs: RetentionCutoffs) -> _PrunePlan:
    """Compute exact rows to export and prune while protecting active data and references."""
    active_runs, active_tasks, active_attempts, active_turns, _samples, preserved_count = (
        _collect_protected_ids(conn)
    )

    event_rows_raw = conn.execute(
        "SELECT * FROM events WHERE received_at_ms < ? ORDER BY seq ASC",
        (cutoffs.events_before_ms,),
    ).fetchall()
    eligible_events: list[dict[str, object]] = []
    eligible_event_seqs: list[int] = []
    for row in event_rows_raw:
        if (
            (row["run_id"] is not None and str(row["run_id"]) in active_runs)
            or (row["task_id"] is not None and str(row["task_id"]) in active_tasks)
            or (row["attempt_id"] is not None and str(row["attempt_id"]) in active_attempts)
            or (row["turn_id"] is not None and str(row["turn_id"]) in active_turns)
        ):
            continue
        eligible_events.append(_row_to_redacted_dict(row))
        eligible_event_seqs.append(int(row["seq"]))

    approval_item_ids: set[str] = set()
    approval_turn_native_items: set[tuple[str, str]] = set()
    approval_unscoped_native_items: set[str] = set()
    for r in conn.execute(
        "SELECT turn_id, item_id FROM approvals WHERE item_id IS NOT NULL"
    ).fetchall():
        appr_item_id = str(r[1])
        approval_item_ids.add(appr_item_id)
        if r[0] is not None:
            approval_turn_native_items.add((str(r[0]), appr_item_id))
        else:
            approval_unscoped_native_items.add(appr_item_id)
    item_rows_raw = conn.execute(
        """
        SELECT i.*,
               t.attempt_id AS _turn_attempt_id,
               t.normalized_status AS _turn_status,
               t.started_at_ms AS _turn_started_ms,
               t.ended_at_ms AS _turn_ended_ms,
               a.task_id AS _attempt_task_id,
               tk.run_id AS _task_run_id,
               r.status AS _run_status,
               r.updated_at_ms AS _run_updated_at_ms
          FROM items i
          JOIN turns t ON t.id = i.turn_id
          LEFT JOIN attempts a ON a.id = t.attempt_id
          LEFT JOIN tasks tk ON tk.id = a.task_id
          LEFT JOIN workflow_runs r ON r.id = tk.run_id
         WHERE i.created_at_ms < ? AND i.updated_at_ms < ?
         ORDER BY i.created_at_ms ASC, i.id ASC
        """,
        (cutoffs.events_before_ms, cutoffs.events_before_ms),
    ).fetchall()
    eligible_items: list[dict[str, object]] = []
    eligible_item_ids: list[str] = []
    for row in item_rows_raw:
        item_id = str(row["id"])
        turn_id = str(row["turn_id"])
        native_item_id = None if row["native_item_id"] is None else str(row["native_item_id"])
        is_approval_protected = item_id in approval_item_ids or (
            native_item_id is not None
            and (
                (turn_id, native_item_id) in approval_turn_native_items
                or native_item_id in approval_unscoped_native_items
            )
        )
        if is_approval_protected or turn_id in active_turns:
            continue
        attempt_id = row["_turn_attempt_id"]
        if attempt_id is not None:
            run_status = str(row["_run_status"])
            run_updated = int(row["_run_updated_at_ms"])
            if (
                str(attempt_id) in active_attempts
                or str(row["_attempt_task_id"]) in active_tasks
                or str(row["_task_run_id"]) in active_runs
                or run_status not in ("COMPLETED", "CANCELLED", "FAILED")
                or run_updated >= cutoffs.events_before_ms
            ):
                continue
        else:
            turn_end = (
                row["_turn_ended_ms"]
                if row["_turn_ended_ms"] is not None
                else row["_turn_started_ms"]
            )
            if (
                str(row["_turn_status"]) not in ("COMPLETED", "FAILED", "INTERRUPTED")
                or int(turn_end) >= cutoffs.events_before_ms
            ):
                continue
        # Strip helper join columns before exporting.
        item_dict = {k: v for k, v in _row_to_redacted_dict(row).items() if not k.startswith("_")}
        eligible_items.append(item_dict)
        eligible_item_ids.append(item_id)

    audit_rows_raw = conn.execute(
        "SELECT * FROM audit_entries WHERE created_at_ms < ? ORDER BY created_at_ms ASC, id ASC",
        (cutoffs.audit_before_ms,),
    ).fetchall()
    eligible_audits = [_row_to_redacted_dict(row) for row in audit_rows_raw]
    eligible_audit_ids = [str(row["id"]) for row in audit_rows_raw]

    protected_artifacts = _collect_protected_artifacts(
        conn,
        pruned_event_seqs=set(eligible_event_seqs),
        pruned_item_ids=set(eligible_item_ids),
        active_producers=active_runs | active_tasks | active_attempts | active_turns,
    )

    artifact_rows_raw = conn.execute(
        "SELECT * FROM artifacts ORDER BY created_at_ms ASC, id ASC"
    ).fetchall()
    eligible_artifacts: list[dict[str, object]] = []
    eligible_artifact_ids: list[str] = []
    pruned_diagnostics = 0
    for row in artifact_rows_raw:
        art_id = str(row["id"])
        if art_id in protected_artifacts:
            continue
        created_ms = int(row["created_at_ms"])
        category = classify_artifact_retention(str(row["type"]))
        match category:
            case "diagnostics":
                is_expired = created_ms < cutoffs.diagnostics_before_ms
            case "event":
                is_expired = created_ms < cutoffs.events_before_ms
            case "audit":
                is_expired = created_ms < cutoffs.audit_before_ms
            case _ as unreachable:
                assert_never(unreachable)
        if not is_expired:
            continue
        if category == "diagnostics":
            pruned_diagnostics += 1
        eligible_artifacts.append(_row_to_redacted_dict(row))
        eligible_artifact_ids.append(art_id)

    return _PrunePlan(
        event_rows=tuple(eligible_events),
        item_rows=tuple(eligible_items),
        audit_rows=tuple(eligible_audits),
        artifact_rows=tuple(eligible_artifacts),
        event_seqs=tuple(eligible_event_seqs),
        item_ids=tuple(eligible_item_ids),
        audit_ids=tuple(eligible_audit_ids),
        artifact_ids=tuple(eligible_artifact_ids),
        pruned_diagnostics=pruned_diagnostics,
        preserved_active_count=preserved_count,
    )


def _delete_batched(
    conn: sqlite3.Connection,
    *,
    table: str,
    pk_col: str,
    keys: Sequence[str | int],
) -> None:
    """Delete rows by primary key in bounded batches using parameterized IN clauses."""
    for idx in range(0, len(keys), _DELETE_BATCH_SIZE):
        batch = keys[idx : idx + _DELETE_BATCH_SIZE]
        placeholders = ",".join("?" for _ in batch)
        conn.execute(f"DELETE FROM {table} WHERE {pk_col} IN ({placeholders})", tuple(batch))


class RetentionManager:
    """Export-before-prune retention engine and scoped redacted data exporter (AC-36)."""

    def __init__(
        self,
        db: Database,
        artifacts: ArtifactStore,
        audit: AuditRepository,
        data_dir: Path,
    ) -> None:
        """Bind retention manager to Database, ArtifactStore, AuditRepository, and data_dir."""
        self._db = db
        self._artifacts = artifacts
        self._audit = audit
        self._data_dir = data_dir

    async def export_scope(
        self,
        *,
        actor: str = "user",
        project_id: str | None = None,
        run_id: str | None = None,
        before_ms: int | None = None,
        now: datetime | None = None,
    ) -> DataExportResult:
        """Export redacted telemetry/audit/usage metadata for a scope to 0600 JSON."""
        ts = datetime.now(UTC) if now is None else now

        def _query_scope(conn: sqlite3.Connection) -> dict[str, list[dict[str, object]]]:
            """Read scoped rows inside one consistent WAL snapshot."""
            conn.execute("BEGIN")
            try:
                ev_clauses: list[str] = []
                ev_params: list[str | int] = []
                if project_id is not None:
                    ev_clauses.append("project_id = ?")
                    ev_params.append(project_id)
                if run_id is not None:
                    ev_clauses.append("run_id = ?")
                    ev_params.append(run_id)
                if before_ms is not None:
                    ev_clauses.append("received_at_ms < ?")
                    ev_params.append(before_ms)
                ev_where = f"WHERE {' AND '.join(ev_clauses)}" if ev_clauses else ""
                events = [
                    _row_to_redacted_dict(r)
                    for r in conn.execute(
                        f"SELECT * FROM events {ev_where} ORDER BY seq ASC", tuple(ev_params)
                    ).fetchall()
                ]

                aud_where = "WHERE created_at_ms < ?" if before_ms is not None else ""
                aud_params: tuple[int, ...] = (before_ms,) if before_ms is not None else ()
                audits = [
                    _row_to_redacted_dict(r)
                    for r in conn.execute(
                        f"SELECT * FROM audit_entries {aud_where} ORDER BY created_at_ms ASC",
                        aud_params,
                    ).fetchall()
                ]

                pr_clauses: list[str] = []
                pr_params: list[str | int] = []
                if project_id is not None:
                    pr_clauses.append("project_id = ?")
                    pr_params.append(project_id)
                if run_id is not None:
                    pr_clauses.append("run_id = ?")
                    pr_params.append(run_id)
                if before_ms is not None:
                    pr_clauses.append("submitted_at_ms < ?")
                    pr_params.append(before_ms)
                pr_where = f"WHERE {' AND '.join(pr_clauses)}" if pr_clauses else ""
                prompts = [
                    _row_to_redacted_dict(r)
                    for r in conn.execute(
                        f"SELECT * FROM prompt_records {pr_where} ORDER BY submitted_at_ms ASC",
                        tuple(pr_params),
                    ).fetchall()
                ]

                gr_clauses: list[str] = []
                gr_params: list[str | int] = []
                if project_id is not None:
                    gr_clauses.append("project_id = ?")
                    gr_params.append(project_id)
                if run_id is not None:
                    gr_clauses.append("run_id = ?")
                    gr_params.append(run_id)
                if before_ms is not None:
                    gr_clauses.append("created_at_ms < ?")
                    gr_params.append(before_ms)
                gr_where = f"WHERE {' AND '.join(gr_clauses)}" if gr_clauses else ""
                gate_runs = [
                    _row_to_redacted_dict(r)
                    for r in conn.execute(
                        f"SELECT * FROM gate_runs {gr_where} ORDER BY created_at_ms ASC",
                        tuple(gr_params),
                    ).fetchall()
                ]

                tu_clauses: list[str] = []
                tu_params: list[str | int] = []
                if project_id is not None:
                    tu_clauses.append("COALESCE(tk.project_id, pr.project_id) = ?")
                    tu_params.append(project_id)
                if run_id is not None:
                    tu_clauses.append("COALESCE(tk.run_id, pr.run_id) = ?")
                    tu_params.append(run_id)
                if before_ms is not None:
                    tu_clauses.append("tu.observed_at_ms < ?")
                    tu_params.append(before_ms)
                tu_where = f"WHERE {' AND '.join(tu_clauses)}" if tu_clauses else ""
                turn_usage = [
                    _row_to_redacted_dict(r)
                    for r in conn.execute(
                        f"""
                        SELECT tu.*
                          FROM turn_usage tu
                          JOIN turns tr ON tr.id = tu.turn_id
                          LEFT JOIN attempts a ON a.id = tr.attempt_id
                          LEFT JOIN tasks tk ON tk.id = a.task_id
                          LEFT JOIN prompt_records pr ON pr.prompt_id = tu.prompt_id
                        {tu_where}
                         ORDER BY tu.observed_at_ms ASC
                        """,
                        tuple(tu_params),
                    ).fetchall()
                ]
            finally:
                conn.execute("ROLLBACK")
            return {
                "events": events,
                "auditEntries": audits,
                "turnUsage": turn_usage,
                "promptRecords": prompts,
                "gateRuns": gate_runs,
            }

        bundle = await self._db.read(_query_scope)
        ts_str = ts.strftime("%Y%m%dT%H%M%SZ")
        export_path = self._data_dir / "exports" / f"export-{ts_str}-{new_ulid('op')}.json"
        payload = {
            "exportedAt": ts.isoformat(),
            "scope": {"projectId": project_id, "runId": run_id, "beforeMs": before_ms},
            **bundle,
        }
        sha256, size_bytes = await asyncio.to_thread(_write_secure_json_sync, export_path, payload)
        counts = {k: len(v) for k, v in bundle.items()}

        async with self._db.write_tx() as tx:
            await self._audit.append(
                tx,
                actor=actor,
                action="data.export",
                target=run_id or project_id or "all",
                after_hash=sha256,
                reason=f"Exported scope metadata to {export_path.name}",
                created_at=ts,
            )
        return DataExportResult(
            export_path=export_path,
            sha256=sha256,
            size_bytes=size_bytes,
            record_counts=counts,
            created_at=ts,
        )

    async def prune(
        self,
        policy: RetentionPolicy,
        *,
        actor: str = "system",
        now: datetime | None = None,
        dry_run: bool = False,
    ) -> RetentionSummary:
        """Export eligible old records, prune safely preserving FKs/refs, and sweep blobs."""
        ts = datetime.now(UTC) if now is None else now
        now_ms = dt_to_ms(ts)
        cutoffs = compute_retention_cutoffs(now_ms, policy)

        if dry_run:

            def _read_plan(conn: sqlite3.Connection) -> _PrunePlan:
                """Preview retention prune plan inside a read snapshot."""
                conn.execute("BEGIN")
                try:
                    return _compute_prune_plan(conn, cutoffs)
                finally:
                    conn.execute("ROLLBACK")

            plan = await self._db.read(_read_plan)
            return RetentionSummary(
                export_path=None,
                export_sha256=None,
                pruned_events=len(plan.event_seqs),
                pruned_items=len(plan.item_ids),
                pruned_diagnostics=plan.pruned_diagnostics,
                pruned_audit_entries=len(plan.audit_ids),
                pruned_artifacts=len(plan.artifact_ids),
                preserved_active_count=plan.preserved_active_count,
                min_retained_seq=None,
                dry_run=True,
            )

        written_export_path: Path | None = None
        async with self._db.write_tx() as tx:

            def _execute_prune(conn: sqlite3.Connection) -> RetentionSummary:
                """Export eligible records, execute FK-safe deletions, and log retention run."""
                nonlocal written_export_path
                plan = _compute_prune_plan(conn, cutoffs)
                export_path_str: str | None = None
                export_sha: str | None = None
                has_deletes = bool(
                    plan.event_seqs or plan.item_ids or plan.audit_ids or plan.artifact_ids
                )
                if has_deletes:
                    ts_str = ts.strftime("%Y%m%dT%H%M%SZ")
                    exp_path = self._data_dir / "exports" / f"prune-{ts_str}-{new_ulid('op')}.json"
                    export_payload = {
                        "exportedAt": ts.isoformat(),
                        "cutoffs": {
                            "diagnosticsBeforeMs": cutoffs.diagnostics_before_ms,
                            "eventsBeforeMs": cutoffs.events_before_ms,
                            "auditBeforeMs": cutoffs.audit_before_ms,
                        },
                        "events": list(plan.event_rows),
                        "items": list(plan.item_rows),
                        "auditEntries": list(plan.audit_rows),
                        "artifacts": list(plan.artifact_rows),
                    }
                    export_sha, _size = _write_secure_json_sync(exp_path, export_payload)
                    written_export_path = exp_path
                    export_path_str = str(exp_path)

                if plan.event_seqs:
                    _delete_batched(conn, table="events", pk_col="seq", keys=plan.event_seqs)
                if plan.item_ids:
                    _delete_batched(conn, table="items", pk_col="id", keys=plan.item_ids)
                if plan.audit_ids:
                    _delete_batched(conn, table="audit_entries", pk_col="id", keys=plan.audit_ids)
                if plan.artifact_ids:
                    _delete_batched(conn, table="artifacts", pk_col="id", keys=plan.artifact_ids)

                fk_violations = conn.execute("PRAGMA foreign_key_check").fetchall()
                if fk_violations:
                    raise StorageError(
                        "Retention prune aborted due to foreign key violation",
                        details={"violations": len(fk_violations)},
                    )

                conn.execute(
                    """
                    INSERT INTO retention_runs (
                        id, export_path, export_sha256, pruned_events, pruned_items,
                        pruned_diagnostics, pruned_audit_entries, pruned_artifacts,
                        executed_by, created_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        new_ulid("op"),
                        export_path_str,
                        export_sha,
                        len(plan.event_seqs),
                        len(plan.item_ids),
                        plan.pruned_diagnostics,
                        len(plan.audit_ids),
                        len(plan.artifact_ids),
                        actor,
                        now_ms,
                    ),
                )

                new_min_seq: int | None = None
                if plan.event_seqs:
                    max_pruned_seq = max(plan.event_seqs)
                    min_row = conn.execute("SELECT MIN(seq) FROM events").fetchone()
                    if min_row is not None and min_row[0] is not None:
                        new_min_seq = max(int(min_row[0]), max_pruned_seq + 1)
                    else:
                        seq_row = conn.execute(
                            "SELECT seq FROM sqlite_sequence WHERE name = 'events'"
                        ).fetchone()
                        max_seq = int(seq_row[0]) if seq_row is not None else max_pruned_seq
                        new_min_seq = max(max_seq, max_pruned_seq) + 1

                return RetentionSummary(
                    export_path=export_path_str,
                    export_sha256=export_sha,
                    pruned_events=len(plan.event_seqs),
                    pruned_items=len(plan.item_ids),
                    pruned_diagnostics=plan.pruned_diagnostics,
                    pruned_audit_entries=len(plan.audit_ids),
                    pruned_artifacts=len(plan.artifact_ids),
                    preserved_active_count=plan.preserved_active_count,
                    min_retained_seq=new_min_seq,
                    dry_run=False,
                )

            try:
                summary = await tx.run(_execute_prune)
                await self._audit.append(
                    tx,
                    actor=actor,
                    action="retention.prune",
                    target="storage",
                    after_hash=summary.export_sha256,
                    reason=(
                        f"Pruned events={summary.pruned_events}, items={summary.pruned_items}, "
                        f"artifacts={summary.pruned_artifacts}, "
                        f"audits={summary.pruned_audit_entries}"
                    ),
                    created_at=ts,
                )
            except BaseException:
                if written_export_path is not None:
                    written_export_path.unlink(missing_ok=True)
                raise

        remaining_shas = await self._artifacts.list_referenced_sha256s(self._db)
        await self._artifacts.sweep_orphans(remaining_shas)
        return summary
