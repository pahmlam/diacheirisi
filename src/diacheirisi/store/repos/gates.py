"""Typed repository for gate definitions, immutable gate runs, staleness, and waivers."""

import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import cast

from diacheirisi.schemas.errors import NotFoundError, StateConflictError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import (
    dt_to_ms,
    dumps_json,
    loads_dict,
    loads_object,
    ms_to_dt,
    opt_int,
    opt_ms_to_dt,
    opt_str,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, SqlParam, WriteTransaction

__all__ = [
    "GateDefinitionRecord",
    "GateRepository",
    "GateRunRecord",
]


@dataclass(frozen=True, slots=True)
class GateDefinitionRecord:
    """Persisted project-approved gate definition template."""

    id: str
    project_id: str
    name: str
    version: int
    type: str
    config: dict[str, object]
    config_hash: str
    mandatory: bool
    waive_allowed: bool
    approved_by: str | None
    approved_at: datetime | None
    created_at: datetime


@dataclass(frozen=True, slots=True)
class GateRunRecord:
    """Persisted gate execution result tied to candidate SHA, config hash, and evidence."""

    id: str
    project_id: str
    run_id: str
    task_id: str | None
    attempt_id: str | None
    snapshot_id: str | None
    candidate_id: str | None
    gate_definition_id: str | None
    gate_id: str
    gate_version: int
    gate_type: str
    executor: str
    candidate_sha: str | None
    base_sha: str | None
    input_hashes: dict[str, object]
    config_hash: str
    env_fingerprint: str
    result: str
    exit_code: int | None
    evidence_artifact_id: str | None
    findings: tuple[dict[str, object], ...]
    reason: str | None
    stale: bool
    stale_reason: str | None
    waived_by: str | None
    waive_reason: str | None
    duration_ms: int | None
    created_at: datetime
    completed_at: datetime | None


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


def _decode_gate_definition(row: sqlite3.Row) -> GateDefinitionRecord:
    """Decode a gate_definitions row into GateDefinitionRecord."""
    return GateDefinitionRecord(
        id=row_str(row, "id"),
        project_id=row_str(row, "project_id"),
        name=row_str(row, "name"),
        version=row_int(row, "version"),
        type=row_str(row, "type"),
        config=loads_dict(row_str(row, "config_json")),
        config_hash=row_str(row, "config_hash"),
        mandatory=bool(row_int(row, "mandatory")),
        waive_allowed=bool(row_int(row, "waive_allowed")),
        approved_by=opt_str(row["approved_by"]),
        approved_at=opt_ms_to_dt(row["approved_at_ms"]),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
    )


def _decode_gate_run(row: sqlite3.Row) -> GateRunRecord:
    """Decode a gate_runs row into GateRunRecord."""
    return GateRunRecord(
        id=row_str(row, "id"),
        project_id=row_str(row, "project_id"),
        run_id=row_str(row, "run_id"),
        task_id=opt_str(row["task_id"]),
        attempt_id=opt_str(row["attempt_id"]),
        snapshot_id=opt_str(row["snapshot_id"]),
        candidate_id=opt_str(row["candidate_id"]),
        gate_definition_id=opt_str(row["gate_definition_id"]),
        gate_id=row_str(row, "gate_id"),
        gate_version=row_int(row, "gate_version"),
        gate_type=row_str(row, "gate_type"),
        executor=row_str(row, "executor"),
        candidate_sha=opt_str(row["candidate_sha"]),
        base_sha=opt_str(row["base_sha"]),
        input_hashes=loads_dict(row_str(row, "input_hashes_json")),
        config_hash=row_str(row, "config_hash"),
        env_fingerprint=row_str(row, "env_fingerprint"),
        result=row_str(row, "result"),
        exit_code=opt_int(row["exit_code"]),
        evidence_artifact_id=opt_str(row["evidence_artifact_id"]),
        findings=_loads_dict_tuple(row_str(row, "findings_json")),
        reason=opt_str(row["reason"]),
        stale=bool(row_int(row, "stale")),
        stale_reason=opt_str(row["stale_reason"]),
        waived_by=opt_str(row["waived_by"]),
        waive_reason=opt_str(row["waive_reason"]),
        duration_ms=opt_int(row["duration_ms"]),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        completed_at=opt_ms_to_dt(row["completed_at_ms"]),
    )


class GateRepository:
    """SQLite repository for project gate definitions and gate execution runs."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def upsert_gate_definition(
        self,
        tx: WriteTransaction,
        *,
        project_id: str,
        name: str,
        version: int,
        gate_type: str,
        config: dict[str, object],
        config_hash: str,
        mandatory: bool = True,
        waive_allowed: bool = False,
        approved_by: str | None = None,
        approved_at: datetime | None = None,
        gate_def_id: str | None = None,
        now: datetime | None = None,
    ) -> GateDefinitionRecord:
        """Insert or update a versioned gate definition for a project."""
        existing = await tx.fetch_one(
            """
            SELECT * FROM gate_definitions
             WHERE project_id = ? AND name = ? AND version = ?
            """,
            (project_id, name, version),
        )
        ts = datetime.now(UTC) if now is None else now
        app_ms = None if approved_at is None else dt_to_ms(approved_at)
        if existing is not None:
            cur = _decode_gate_definition(existing)
            await tx.execute(
                """
                UPDATE gate_definitions
                   SET type = ?, config_json = ?, config_hash = ?, mandatory = ?,
                       waive_allowed = ?, approved_by = ?, approved_at_ms = ?
                 WHERE id = ?
                """,
                (
                    gate_type,
                    dumps_json(config),
                    config_hash,
                    1 if mandatory else 0,
                    1 if waive_allowed else 0,
                    approved_by,
                    app_ms,
                    cur.id,
                ),
            )
            return GateDefinitionRecord(
                id=cur.id,
                project_id=project_id,
                name=name,
                version=version,
                type=gate_type,
                config=dict(config),
                config_hash=config_hash,
                mandatory=mandatory,
                waive_allowed=waive_allowed,
                approved_by=approved_by,
                approved_at=approved_at,
                created_at=cur.created_at,
            )

        gid = new_ulid("gate") if gate_def_id is None else gate_def_id
        await tx.execute(
            """
            INSERT INTO gate_definitions (
                id, project_id, name, version, type, config_json, config_hash,
                mandatory, waive_allowed, approved_by, approved_at_ms, created_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                gid,
                project_id,
                name,
                version,
                gate_type,
                dumps_json(config),
                config_hash,
                1 if mandatory else 0,
                1 if waive_allowed else 0,
                approved_by,
                app_ms,
                dt_to_ms(ts),
            ),
        )
        return GateDefinitionRecord(
            id=gid,
            project_id=project_id,
            name=name,
            version=version,
            type=gate_type,
            config=dict(config),
            config_hash=config_hash,
            mandatory=mandatory,
            waive_allowed=waive_allowed,
            approved_by=approved_by,
            approved_at=approved_at,
            created_at=ts,
        )

    async def get_gate_definition(self, gate_def_id: str) -> GateDefinitionRecord | None:
        """Fetch a gate definition by ID."""
        row = await self._db.fetch_one(
            "SELECT * FROM gate_definitions WHERE id = ?",
            (gate_def_id,),
        )
        return None if row is None else _decode_gate_definition(row)

    async def list_gate_definitions(self, project_id: str) -> list[GateDefinitionRecord]:
        """List all gate definitions registered for a project."""
        rows = await self._db.fetch_all(
            """
            SELECT * FROM gate_definitions
             WHERE project_id = ?
             ORDER BY name ASC, version DESC
            """,
            (project_id,),
        )
        return [_decode_gate_definition(row) for row in rows]

    async def create_gate_run(
        self,
        tx: WriteTransaction,
        *,
        project_id: str,
        run_id: str,
        gate_id: str,
        gate_version: int,
        gate_type: str,
        executor: str,
        config_hash: str,
        result: str = "NOT_APPLICABLE",
        task_id: str | None = None,
        attempt_id: str | None = None,
        snapshot_id: str | None = None,
        candidate_id: str | None = None,
        gate_definition_id: str | None = None,
        candidate_sha: str | None = None,
        base_sha: str | None = None,
        input_hashes: dict[str, object] | None = None,
        env_fingerprint: str = "",
        exit_code: int | None = None,
        evidence_artifact_id: str | None = None,
        findings: Sequence[dict[str, object]] = (),
        reason: str | None = None,
        duration_ms: int | None = None,
        completed_at: datetime | None = None,
        gate_run_id: str | None = None,
        now: datetime | None = None,
    ) -> GateRunRecord:
        """Persist a new gate execution record."""
        grun_id = new_ulid("grun") if gate_run_id is None else gate_run_id
        ts = datetime.now(UTC) if now is None else now
        in_hashes = {} if input_hashes is None else dict(input_hashes)
        findings_tuple = tuple(dict(item) for item in findings)
        comp_ms = None if completed_at is None else dt_to_ms(completed_at)
        await tx.execute(
            """
            INSERT INTO gate_runs (
                id, project_id, run_id, task_id, attempt_id, snapshot_id,
                candidate_id, gate_definition_id, gate_id, gate_version, gate_type,
                executor, candidate_sha, base_sha, input_hashes_json, config_hash,
                env_fingerprint, result, exit_code, evidence_artifact_id,
                findings_json, reason, stale, stale_reason, waived_by,
                waive_reason, duration_ms, created_at_ms, completed_at_ms
            ) VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, 0, NULL, NULL, NULL, ?, ?, ?
            )
            """,
            (
                grun_id,
                project_id,
                run_id,
                task_id,
                attempt_id,
                snapshot_id,
                candidate_id,
                gate_definition_id,
                gate_id,
                gate_version,
                gate_type,
                executor,
                candidate_sha,
                base_sha,
                dumps_json(in_hashes),
                config_hash,
                env_fingerprint,
                result,
                exit_code,
                evidence_artifact_id,
                dumps_json(list(findings_tuple)),
                reason,
                duration_ms,
                dt_to_ms(ts),
                comp_ms,
            ),
        )
        return GateRunRecord(
            id=grun_id,
            project_id=project_id,
            run_id=run_id,
            task_id=task_id,
            attempt_id=attempt_id,
            snapshot_id=snapshot_id,
            candidate_id=candidate_id,
            gate_definition_id=gate_definition_id,
            gate_id=gate_id,
            gate_version=gate_version,
            gate_type=gate_type,
            executor=executor,
            candidate_sha=candidate_sha,
            base_sha=base_sha,
            input_hashes=in_hashes,
            config_hash=config_hash,
            env_fingerprint=env_fingerprint,
            result=result,
            exit_code=exit_code,
            evidence_artifact_id=evidence_artifact_id,
            findings=findings_tuple,
            reason=reason,
            stale=False,
            stale_reason=None,
            waived_by=None,
            waive_reason=None,
            duration_ms=duration_ms,
            created_at=ts,
            completed_at=completed_at,
        )

    async def complete_gate_run(
        self,
        tx: WriteTransaction,
        gate_run_id: str,
        *,
        result: str,
        exit_code: int | None = None,
        evidence_artifact_id: str | None = None,
        findings: Sequence[dict[str, object]] | None = None,
        reason: str | None = None,
        duration_ms: int | None = None,
        executor: str | None = None,
        completed_at: datetime | None = None,
    ) -> GateRunRecord:
        """Finalize an in-progress gate run with its result and evidence."""
        row = await tx.fetch_one("SELECT * FROM gate_runs WHERE id = ?", (gate_run_id,))
        if row is None:
            raise NotFoundError(f"Gate run '{gate_run_id}' not found")
        cur = _decode_gate_run(row)
        if cur.completed_at is not None and cur.result != "NOT_APPLICABLE":
            raise StateConflictError(
                f"Gate run '{gate_run_id}' is already finalized as '{cur.result}'"
            )
        ts = datetime.now(UTC) if completed_at is None else completed_at
        next_findings = cur.findings if findings is None else tuple(dict(item) for item in findings)
        next_ev = cur.evidence_artifact_id if evidence_artifact_id is None else evidence_artifact_id
        next_exec = cur.executor if executor is None else executor
        next_reason = cur.reason if reason is None else reason
        await tx.execute(
            """
            UPDATE gate_runs
               SET result = ?, exit_code = ?, evidence_artifact_id = ?,
                   findings_json = ?, reason = ?, duration_ms = ?,
                   executor = ?, completed_at_ms = ?
             WHERE id = ?
            """,
            (
                result,
                exit_code,
                next_ev,
                dumps_json(list(next_findings)),
                next_reason,
                duration_ms,
                next_exec,
                dt_to_ms(ts),
                gate_run_id,
            ),
        )
        return GateRunRecord(
            id=cur.id,
            project_id=cur.project_id,
            run_id=cur.run_id,
            task_id=cur.task_id,
            attempt_id=cur.attempt_id,
            snapshot_id=cur.snapshot_id,
            candidate_id=cur.candidate_id,
            gate_definition_id=cur.gate_definition_id,
            gate_id=cur.gate_id,
            gate_version=cur.gate_version,
            gate_type=cur.gate_type,
            executor=next_exec,
            candidate_sha=cur.candidate_sha,
            base_sha=cur.base_sha,
            input_hashes=cur.input_hashes,
            config_hash=cur.config_hash,
            env_fingerprint=cur.env_fingerprint,
            result=result,
            exit_code=exit_code,
            evidence_artifact_id=next_ev,
            findings=next_findings,
            reason=next_reason,
            stale=cur.stale,
            stale_reason=cur.stale_reason,
            waived_by=cur.waived_by,
            waive_reason=cur.waive_reason,
            duration_ms=duration_ms,
            created_at=cur.created_at,
            completed_at=ts,
        )

    async def get_gate_run(self, gate_run_id: str) -> GateRunRecord | None:
        """Fetch a gate run by ID."""
        row = await self._db.fetch_one("SELECT * FROM gate_runs WHERE id = ?", (gate_run_id,))
        return None if row is None else _decode_gate_run(row)

    async def list_gate_runs(
        self,
        *,
        project_id: str | None = None,
        run_id: str | None = None,
        task_id: str | None = None,
        snapshot_id: str | None = None,
        candidate_id: str | None = None,
        include_stale: bool = True,
    ) -> list[GateRunRecord]:
        """List gate runs matching optional project/run/task/snapshot/candidate filters."""
        clauses: list[str] = []
        params: list[str] = []
        if project_id is not None:
            clauses.append("project_id = ?")
            params.append(project_id)
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        if task_id is not None:
            clauses.append("task_id = ?")
            params.append(task_id)
        if snapshot_id is not None:
            clauses.append("snapshot_id = ?")
            params.append(snapshot_id)
        if candidate_id is not None:
            clauses.append("candidate_id = ?")
            params.append(candidate_id)
        if not include_stale:
            clauses.append("stale = 0")
        where_sql = f"WHERE {' AND '.join(clauses)} " if clauses else ""
        rows = await self._db.fetch_all(
            f"SELECT * FROM gate_runs {where_sql}ORDER BY created_at_ms ASC, id ASC",
            tuple(params),
        )
        return [_decode_gate_run(row) for row in rows]

    async def list_gate_runs_in_window(
        self,
        since_ms: int,
        *,
        until_ms: int | None = None,
        project_id: str | None = None,
        run_id: str | None = None,
        include_stale: bool = False,
    ) -> list[GateRunRecord]:
        """List gate runs created within [since_ms, until_ms] with optional project/run filters."""
        clauses = ["created_at_ms >= ?"]
        params: list[SqlParam] = [since_ms]
        if until_ms is not None:
            clauses.append("created_at_ms <= ?")
            params.append(until_ms)
        if project_id is not None:
            clauses.append("project_id = ?")
            params.append(project_id)
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        if not include_stale:
            clauses.append("stale = 0")
        rows = await self._db.fetch_all(
            f"""
            SELECT * FROM gate_runs
             WHERE {" AND ".join(clauses)}
             ORDER BY created_at_ms ASC, id ASC
            """,
            tuple(params),
        )
        return [_decode_gate_run(row) for row in rows]

    async def mark_gate_runs_stale(
        self,
        tx: WriteTransaction,
        *,
        run_id: str,
        task_id: str | None = None,
        gate_id: str | None = None,
        snapshot_id: str | None = None,
        candidate_id: str | None = None,
        exclude_candidate_id: str | None = None,
        exclude_attempt_id: str | None = None,
        candidate_only: bool = False,
        current_candidate_sha: str | None = None,
        reason: str = "candidate_sha_changed",
    ) -> int:
        """Mark prior gate runs stale when candidate SHA or gate inputs change (AC-26)."""
        clauses = ["run_id = ?", "stale = 0"]
        params: list[str] = [reason, run_id]
        if task_id is not None:
            clauses.append("task_id = ?")
            params.append(task_id)
        if gate_id is not None:
            clauses.append("gate_id = ?")
            params.append(gate_id)
        if snapshot_id is not None:
            clauses.append("snapshot_id = ?")
            params.append(snapshot_id)
        if candidate_id is not None:
            clauses.append("candidate_id = ?")
            params.append(candidate_id)
        if exclude_candidate_id is not None:
            # Supersede all prior candidate gate runs regardless of same-second SHA collisions.
            clauses.append("candidate_id IS NOT NULL AND candidate_id <> ?")
            params.append(exclude_candidate_id)
        else:
            if candidate_only:
                clauses.append("candidate_id IS NOT NULL")
            if exclude_attempt_id is not None:
                # Supersede prior attempts' task gates even when candidate_sha == base_sha.
                if current_candidate_sha is not None:
                    clauses.append(
                        "(candidate_sha IS NULL OR candidate_sha <> ? "
                        "OR attempt_id IS NULL OR attempt_id <> ?)"
                    )
                    params.extend((current_candidate_sha, exclude_attempt_id))
                else:
                    clauses.append("(attempt_id IS NULL OR attempt_id <> ?)")
                    params.append(exclude_attempt_id)
            elif current_candidate_sha is not None:
                clauses.append("(candidate_sha IS NULL OR candidate_sha <> ?)")
                params.append(current_candidate_sha)
        where_sql = " AND ".join(clauses)
        cursor = await tx.execute(
            f"UPDATE gate_runs SET stale = 1, stale_reason = ? WHERE {where_sql}",
            tuple(params),
        )
        return cursor.rowcount

    async def waive_gate_run(
        self,
        tx: WriteTransaction,
        gate_run_id: str,
        *,
        actor: str,
        reason: str,
        now: datetime | None = None,
    ) -> GateRunRecord:
        """Mark a non-stale gate run as WAIVED with explicit actor and reason."""
        row = await tx.fetch_one("SELECT * FROM gate_runs WHERE id = ?", (gate_run_id,))
        if row is None:
            raise NotFoundError(f"Gate run '{gate_run_id}' not found")
        cur = _decode_gate_run(row)
        if cur.stale:
            raise StateConflictError(f"Cannot waive stale gate run '{gate_run_id}'")
        ts = datetime.now(UTC) if now is None else now
        comp = ts if cur.completed_at is None else cur.completed_at
        await tx.execute(
            """
            UPDATE gate_runs
               SET result = 'WAIVED', waived_by = ?, waive_reason = ?, completed_at_ms = ?
             WHERE id = ?
            """,
            (actor, reason, dt_to_ms(comp), gate_run_id),
        )
        return GateRunRecord(
            id=cur.id,
            project_id=cur.project_id,
            run_id=cur.run_id,
            task_id=cur.task_id,
            attempt_id=cur.attempt_id,
            snapshot_id=cur.snapshot_id,
            candidate_id=cur.candidate_id,
            gate_definition_id=cur.gate_definition_id,
            gate_id=cur.gate_id,
            gate_version=cur.gate_version,
            gate_type=cur.gate_type,
            executor=cur.executor,
            candidate_sha=cur.candidate_sha,
            base_sha=cur.base_sha,
            input_hashes=cur.input_hashes,
            config_hash=cur.config_hash,
            env_fingerprint=cur.env_fingerprint,
            result="WAIVED",
            exit_code=cur.exit_code,
            evidence_artifact_id=cur.evidence_artifact_id,
            findings=cur.findings,
            reason=cur.reason,
            stale=cur.stale,
            stale_reason=cur.stale_reason,
            waived_by=actor,
            waive_reason=reason,
            duration_ms=cur.duration_ms,
            created_at=cur.created_at,
            completed_at=comp,
        )
