"""Typed repository for workflow definitions, task dependencies, and artifact bindings."""

import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from diacheirisi.schemas.enums import DependencyCondition
from diacheirisi.schemas.errors import NotFoundError, StateConflictError, StorageError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import (
    dt_to_ms,
    is_integrity_error,
    ms_to_dt,
    opt_ms_to_dt,
    opt_str,
    parse_enum,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, WriteTransaction

__all__ = [
    "ArtifactDependencyRecord",
    "TaskDependencyInput",
    "TaskDependencyRecord",
    "WorkflowDefinitionRecord",
    "WorkflowRepository",
]


def _prefixed_id(prefix: str) -> str:
    """Generate a prefixed Crockford ULID reusing new_ulid entropy."""
    return f"{prefix}_{new_ulid('art').split('_', 1)[1]}"


@dataclass(frozen=True, slots=True)
class WorkflowDefinitionRecord:
    """Persisted immutable versioned workflow DAG definition."""

    id: str
    project_id: str
    name: str
    version: int
    definition_json: str
    schema_version: int
    hash: str
    created_by: str
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class TaskDependencyInput:
    """Input payload for creating a task dependency edge row."""

    task_id: str
    predecessor_id: str
    condition: DependencyCondition
    required_artifact_type: str | None = None
    optional: bool = False
    fallback_ref: str | None = None


@dataclass(frozen=True, slots=True)
class TaskDependencyRecord:
    """Persisted task dependency edge with optional manual satisfaction state."""

    id: str
    run_id: str
    task_id: str
    predecessor_id: str
    condition: DependencyCondition
    required_artifact_type: str | None
    optional: bool
    fallback_ref: str | None
    manual_satisfied: bool
    manual_satisfied_by: str | None
    manual_satisfied_at: datetime | None
    created_at: datetime


@dataclass(frozen=True, slots=True)
class ArtifactDependencyRecord:
    """Persisted binding between an upstream artifact and a downstream task revision."""

    id: str
    run_id: str
    consumer_task_id: str
    consumer_task_revision: int
    artifact_id: str
    expected_hash: str
    usage_type: str
    created_at: datetime


def _decode_definition(row: sqlite3.Row) -> WorkflowDefinitionRecord:
    """Decode a workflow_definitions row into WorkflowDefinitionRecord."""
    return WorkflowDefinitionRecord(
        id=row_str(row, "id"),
        project_id=row_str(row, "project_id"),
        name=row_str(row, "name"),
        version=row_int(row, "version"),
        definition_json=row_str(row, "definition_json"),
        schema_version=row_int(row, "schema_version"),
        hash=row_str(row, "hash"),
        created_by=row_str(row, "created_by"),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
    )


def _decode_task_dep(row: sqlite3.Row) -> TaskDependencyRecord:
    """Decode a task_dependencies row into TaskDependencyRecord."""
    return TaskDependencyRecord(
        id=row_str(row, "id"),
        run_id=row_str(row, "run_id"),
        task_id=row_str(row, "task_id"),
        predecessor_id=row_str(row, "predecessor_id"),
        condition=parse_enum(DependencyCondition, row["condition"]),
        required_artifact_type=opt_str(row["required_artifact_type"]),
        optional=bool(row_int(row, "optional")),
        fallback_ref=opt_str(row["fallback_ref"]),
        manual_satisfied=bool(row_int(row, "manual_satisfied")),
        manual_satisfied_by=opt_str(row["manual_satisfied_by"]),
        manual_satisfied_at=opt_ms_to_dt(row["manual_satisfied_at_ms"]),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
    )


def _decode_artifact_dep(row: sqlite3.Row) -> ArtifactDependencyRecord:
    """Decode an artifact_dependencies row into ArtifactDependencyRecord."""
    return ArtifactDependencyRecord(
        id=row_str(row, "id"),
        run_id=row_str(row, "run_id"),
        consumer_task_id=row_str(row, "consumer_task_id"),
        consumer_task_revision=row_int(row, "consumer_task_revision"),
        artifact_id=row_str(row, "artifact_id"),
        expected_hash=row_str(row, "expected_hash"),
        usage_type=row_str(row, "usage_type"),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
    )


class WorkflowRepository:
    """SQLite repository for workflow definitions, task dependencies, and artifact deps."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def create_definition(
        self,
        tx: WriteTransaction,
        *,
        project_id: str,
        name: str,
        version: int,
        definition_json: str,
        definition_hash: str,
        created_by: str,
        definition_id: str | None = None,
        now: datetime | None = None,
    ) -> WorkflowDefinitionRecord:
        """Persist a new immutable workflow definition version."""
        wid = _prefixed_id("wdef") if definition_id is None else definition_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        try:
            await tx.execute(
                """
                INSERT INTO workflow_definitions (
                    id, project_id, name, version, definition_json, schema_version,
                    hash, created_by, created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
                """,
                (
                    wid,
                    project_id,
                    name,
                    version,
                    definition_json,
                    definition_hash,
                    created_by,
                    ms,
                    ms,
                ),
            )
        except StorageError as exc:
            if is_integrity_error(exc):
                raise StateConflictError(
                    f"Workflow definition '{name}' v{version} already exists for project"
                ) from exc
            raise
        return WorkflowDefinitionRecord(
            id=wid,
            project_id=project_id,
            name=name,
            version=version,
            definition_json=definition_json,
            schema_version=1,
            hash=definition_hash,
            created_by=created_by,
            created_at=ts,
            updated_at=ts,
        )

    async def get_definition(self, definition_id: str) -> WorkflowDefinitionRecord | None:
        """Fetch a workflow definition by ID."""
        row = await self._db.fetch_one(
            "SELECT * FROM workflow_definitions WHERE id = ?",
            (definition_id,),
        )
        return None if row is None else _decode_definition(row)

    async def get_latest_definition(
        self, project_id: str, name: str
    ) -> WorkflowDefinitionRecord | None:
        """Fetch the highest version of a named workflow definition for a project."""
        row = await self._db.fetch_one(
            """
            SELECT * FROM workflow_definitions
             WHERE project_id = ? AND name = ?
             ORDER BY version DESC
             LIMIT 1
            """,
            (project_id, name),
        )
        return None if row is None else _decode_definition(row)

    async def list_definitions(
        self, *, project_id: str | None = None
    ) -> list[WorkflowDefinitionRecord]:
        """List saved workflow definitions, optionally filtered by project ID."""
        if project_id is not None:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM workflow_definitions
                 WHERE project_id = ?
                 ORDER BY name ASC, version DESC
                """,
                (project_id,),
            )
        else:
            rows = await self._db.fetch_all(
                "SELECT * FROM workflow_definitions ORDER BY created_at_ms DESC"
            )
        return [_decode_definition(row) for row in rows]

    async def create_task_dependencies(
        self,
        tx: WriteTransaction,
        *,
        run_id: str,
        dependencies: Sequence[TaskDependencyInput],
        now: datetime | None = None,
    ) -> list[TaskDependencyRecord]:
        """Insert DAG dependency edges for a workflow run."""
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        created: list[TaskDependencyRecord] = []
        for dep in dependencies:
            dep_id = _prefixed_id("tdep")
            try:
                await tx.execute(
                    """
                    INSERT INTO task_dependencies (
                        id, run_id, task_id, predecessor_id, condition,
                        required_artifact_type, optional, fallback_ref,
                        manual_satisfied, manual_satisfied_by, manual_satisfied_at_ms,
                        created_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, NULL, NULL, ?)
                    """,
                    (
                        dep_id,
                        run_id,
                        dep.task_id,
                        dep.predecessor_id,
                        dep.condition.value,
                        dep.required_artifact_type,
                        1 if dep.optional else 0,
                        dep.fallback_ref,
                        ms,
                    ),
                )
            except StorageError as exc:
                if is_integrity_error(exc):
                    raise StateConflictError(
                        "Duplicate or invalid task dependency "
                        f"'{dep.predecessor_id}' -> '{dep.task_id}'"
                    ) from exc
                raise
            created.append(
                TaskDependencyRecord(
                    id=dep_id,
                    run_id=run_id,
                    task_id=dep.task_id,
                    predecessor_id=dep.predecessor_id,
                    condition=dep.condition,
                    required_artifact_type=dep.required_artifact_type,
                    optional=dep.optional,
                    fallback_ref=dep.fallback_ref,
                    manual_satisfied=False,
                    manual_satisfied_by=None,
                    manual_satisfied_at=None,
                    created_at=ts,
                )
            )
        return created

    async def list_task_dependencies(
        self,
        run_id: str,
        *,
        task_id: str | None = None,
    ) -> list[TaskDependencyRecord]:
        """List task dependencies for a run or a specific downstream task."""
        if task_id is not None:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM task_dependencies
                 WHERE run_id = ? AND task_id = ?
                 ORDER BY created_at_ms ASC, id ASC
                """,
                (run_id, task_id),
            )
        else:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM task_dependencies
                 WHERE run_id = ?
                 ORDER BY created_at_ms ASC, id ASC
                """,
                (run_id,),
            )
        return [_decode_task_dep(row) for row in rows]

    async def mark_manual_dependency_satisfied(
        self,
        tx: WriteTransaction,
        dep_id: str,
        *,
        actor: str,
        now: datetime | None = None,
    ) -> TaskDependencyRecord:
        """Mark a manual dependency edge satisfied by an explicit actor."""
        row = await tx.fetch_one("SELECT * FROM task_dependencies WHERE id = ?", (dep_id,))
        if row is None:
            raise NotFoundError(f"Task dependency '{dep_id}' not found")
        current = _decode_task_dep(row)
        if current.condition is not DependencyCondition.MANUAL:
            raise StateConflictError(
                f"Task dependency '{dep_id}' has condition '{current.condition.value}', not manual"
            )
        ts = datetime.now(UTC) if now is None else now
        await tx.execute(
            """
            UPDATE task_dependencies
               SET manual_satisfied = 1,
                   manual_satisfied_by = ?,
                   manual_satisfied_at_ms = ?
             WHERE id = ?
            """,
            (actor, dt_to_ms(ts), dep_id),
        )
        return TaskDependencyRecord(
            id=current.id,
            run_id=current.run_id,
            task_id=current.task_id,
            predecessor_id=current.predecessor_id,
            condition=current.condition,
            required_artifact_type=current.required_artifact_type,
            optional=current.optional,
            fallback_ref=current.fallback_ref,
            manual_satisfied=True,
            manual_satisfied_by=actor,
            manual_satisfied_at=ts,
            created_at=current.created_at,
        )

    async def record_artifact_dependency(
        self,
        tx: WriteTransaction,
        *,
        run_id: str,
        consumer_task_id: str,
        consumer_task_revision: int,
        artifact_id: str,
        expected_hash: str,
        usage_type: str = "input",
        dep_id: str | None = None,
        now: datetime | None = None,
    ) -> ArtifactDependencyRecord:
        """Bind an upstream artifact hash to a downstream task revision."""
        adep_id = _prefixed_id("adep") if dep_id is None else dep_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        try:
            await tx.execute(
                """
                INSERT INTO artifact_dependencies (
                    id, run_id, consumer_task_id, consumer_task_revision,
                    artifact_id, expected_hash, usage_type, created_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    adep_id,
                    run_id,
                    consumer_task_id,
                    consumer_task_revision,
                    artifact_id,
                    expected_hash,
                    usage_type,
                    ms,
                ),
            )
        except StorageError as exc:
            if is_integrity_error(exc):
                existing = await tx.fetch_one(
                    """
                    SELECT * FROM artifact_dependencies
                     WHERE consumer_task_id = ?
                       AND consumer_task_revision = ?
                       AND artifact_id = ?
                       AND usage_type = ?
                    """,
                    (consumer_task_id, consumer_task_revision, artifact_id, usage_type),
                )
                if existing is not None:
                    return _decode_artifact_dep(existing)
                raise StateConflictError("Artifact dependency binding conflict") from exc
            raise
        return ArtifactDependencyRecord(
            id=adep_id,
            run_id=run_id,
            consumer_task_id=consumer_task_id,
            consumer_task_revision=consumer_task_revision,
            artifact_id=artifact_id,
            expected_hash=expected_hash,
            usage_type=usage_type,
            created_at=ts,
        )

    async def list_artifact_dependencies(
        self,
        consumer_task_id: str,
        *,
        consumer_task_revision: int | None = None,
    ) -> list[ArtifactDependencyRecord]:
        """List artifact bindings for a downstream task (optionally scoped by revision)."""
        if consumer_task_revision is not None:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM artifact_dependencies
                 WHERE consumer_task_id = ? AND consumer_task_revision = ?
                 ORDER BY created_at_ms ASC
                """,
                (consumer_task_id, consumer_task_revision),
            )
        else:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM artifact_dependencies
                 WHERE consumer_task_id = ?
                 ORDER BY consumer_task_revision ASC, created_at_ms ASC
                """,
                (consumer_task_id,),
            )
        return [_decode_artifact_dep(row) for row in rows]

    async def reconcile_task_dependencies(
        self,
        tx: WriteTransaction,
        *,
        run_id: str,
        dependencies: Sequence[TaskDependencyInput],
        now: datetime | None = None,
    ) -> list[TaskDependencyRecord]:
        """Reconcile run task dependencies on replan, preserving manual_satisfied edges."""
        existing_rows = await tx.fetch_all(
            """
            SELECT * FROM task_dependencies
             WHERE run_id = ?
             ORDER BY created_at_ms ASC, id ASC
            """,
            (run_id,),
        )
        existing_by_key: dict[tuple[str, str, DependencyCondition, str], TaskDependencyRecord] = {}
        for row in existing_rows:
            rec = _decode_task_dep(row)
            key = (rec.task_id, rec.predecessor_id, rec.condition, rec.required_artifact_type or "")
            existing_by_key[key] = rec

        desired_keys: set[tuple[str, str, DependencyCondition, str]] = set()
        for dep in dependencies:
            key = (dep.task_id, dep.predecessor_id, dep.condition, dep.required_artifact_type or "")
            if key in desired_keys:
                raise StateConflictError(
                    "Duplicate task dependency "
                    f"'{dep.predecessor_id}' -> '{dep.task_id}' ({dep.condition.value})"
                )
            desired_keys.add(key)

        for key, old_rec in existing_by_key.items():
            if key not in desired_keys:
                await tx.execute("DELETE FROM task_dependencies WHERE id = ?", (old_rec.id,))

        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        reconciled: list[TaskDependencyRecord] = []
        for dep in dependencies:
            key = (dep.task_id, dep.predecessor_id, dep.condition, dep.required_artifact_type or "")
            existing_rec = existing_by_key.get(key)
            if existing_rec is not None:
                if (
                    existing_rec.optional != dep.optional
                    or existing_rec.fallback_ref != dep.fallback_ref
                ):
                    await tx.execute(
                        """
                        UPDATE task_dependencies
                           SET optional = ?, fallback_ref = ?
                         WHERE id = ?
                        """,
                        (1 if dep.optional else 0, dep.fallback_ref, existing_rec.id),
                    )
                reconciled.append(
                    TaskDependencyRecord(
                        id=existing_rec.id,
                        run_id=existing_rec.run_id,
                        task_id=existing_rec.task_id,
                        predecessor_id=existing_rec.predecessor_id,
                        condition=existing_rec.condition,
                        required_artifact_type=existing_rec.required_artifact_type,
                        optional=dep.optional,
                        fallback_ref=dep.fallback_ref,
                        manual_satisfied=existing_rec.manual_satisfied,
                        manual_satisfied_by=existing_rec.manual_satisfied_by,
                        manual_satisfied_at=existing_rec.manual_satisfied_at,
                        created_at=existing_rec.created_at,
                    )
                )
                continue

            dep_id = _prefixed_id("tdep")
            try:
                await tx.execute(
                    """
                    INSERT INTO task_dependencies (
                        id, run_id, task_id, predecessor_id, condition,
                        required_artifact_type, optional, fallback_ref,
                        manual_satisfied, manual_satisfied_by, manual_satisfied_at_ms,
                        created_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, NULL, NULL, ?)
                    """,
                    (
                        dep_id,
                        run_id,
                        dep.task_id,
                        dep.predecessor_id,
                        dep.condition.value,
                        dep.required_artifact_type,
                        1 if dep.optional else 0,
                        dep.fallback_ref,
                        ms,
                    ),
                )
            except StorageError as exc:
                if is_integrity_error(exc):
                    raise StateConflictError(
                        "Duplicate or invalid task dependency "
                        f"'{dep.predecessor_id}' -> '{dep.task_id}'"
                    ) from exc
                raise
            reconciled.append(
                TaskDependencyRecord(
                    id=dep_id,
                    run_id=run_id,
                    task_id=dep.task_id,
                    predecessor_id=dep.predecessor_id,
                    condition=dep.condition,
                    required_artifact_type=dep.required_artifact_type,
                    optional=dep.optional,
                    fallback_ref=dep.fallback_ref,
                    manual_satisfied=False,
                    manual_satisfied_by=None,
                    manual_satisfied_at=None,
                    created_at=ts,
                )
            )
        return reconciled

    async def clear_artifact_dependencies(
        self,
        tx: WriteTransaction,
        *,
        consumer_task_id: str,
        consumer_task_revision: int | None = None,
    ) -> int:
        """Remove bound artifact dependencies for a task when requeuing or restarting."""
        if consumer_task_revision is not None:
            cursor = await tx.execute(
                """
                DELETE FROM artifact_dependencies
                 WHERE consumer_task_id = ? AND consumer_task_revision = ?
                """,
                (consumer_task_id, consumer_task_revision),
            )
        else:
            cursor = await tx.execute(
                "DELETE FROM artifact_dependencies WHERE consumer_task_id = ?",
                (consumer_task_id,),
            )
        return cursor.rowcount
