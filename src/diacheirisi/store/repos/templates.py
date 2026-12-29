"""Typed SQLite repository for built-in and user-imported workflow templates."""

import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from diacheirisi.schemas.errors import StateConflictError, StorageError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import (
    dt_to_ms,
    is_integrity_error,
    ms_to_dt,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, WriteTransaction

__all__ = [
    "TemplateRepository",
    "WorkflowTemplateRecord",
]


@dataclass(frozen=True, slots=True)
class WorkflowTemplateRecord:
    """Persisted reusable workflow DAG template."""

    id: str
    name: str
    category: str
    version: int
    description: str
    definition_json: str
    definition_hash: str
    is_builtin: bool
    created_by: str
    created_at: datetime
    updated_at: datetime


def _decode_template(row: sqlite3.Row) -> WorkflowTemplateRecord:
    """Decode a workflow_templates SQLite row into WorkflowTemplateRecord."""
    return WorkflowTemplateRecord(
        id=row_str(row, "id"),
        name=row_str(row, "name"),
        category=row_str(row, "category"),
        version=row_int(row, "version"),
        description=row_str(row, "description"),
        definition_json=row_str(row, "definition_json"),
        definition_hash=row_str(row, "definition_hash"),
        is_builtin=bool(row_int(row, "is_builtin")),
        created_by=row_str(row, "created_by"),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
    )


class TemplateRepository:
    """SQLite repository for built-in and custom workflow templates."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def ensure_builtin_templates(
        self,
        tx: WriteTransaction,
        templates: Sequence[WorkflowTemplateRecord],
        now: datetime | None = None,
    ) -> list[WorkflowTemplateRecord]:
        """Idempotently seed or refresh built-in workflow templates."""
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        results: list[WorkflowTemplateRecord] = []
        for tmpl in templates:
            existing = await tx.fetch_one(
                """
                SELECT * FROM workflow_templates
                 WHERE name = ? AND version = ?
                """,
                (tmpl.name, tmpl.version),
            )
            if existing is not None:
                cur = _decode_template(existing)
                if cur.is_builtin and (
                    cur.definition_hash != tmpl.definition_hash
                    or cur.description != tmpl.description
                    or cur.category != tmpl.category
                ):
                    await tx.execute(
                        """
                        UPDATE workflow_templates
                           SET category = ?, description = ?, definition_json = ?,
                               definition_hash = ?, updated_at_ms = ?
                         WHERE id = ?
                        """,
                        (
                            tmpl.category,
                            tmpl.description,
                            tmpl.definition_json,
                            tmpl.definition_hash,
                            ms,
                            cur.id,
                        ),
                    )
                    results.append(
                        WorkflowTemplateRecord(
                            id=cur.id,
                            name=cur.name,
                            category=tmpl.category,
                            version=cur.version,
                            description=tmpl.description,
                            definition_json=tmpl.definition_json,
                            definition_hash=tmpl.definition_hash,
                            is_builtin=True,
                            created_by=cur.created_by,
                            created_at=cur.created_at,
                            updated_at=ts,
                        )
                    )
                else:
                    results.append(cur)
                continue

            tid = tmpl.id if tmpl.id else new_ulid("tmpl")
            await tx.execute(
                """
                INSERT INTO workflow_templates (
                    id, name, category, version, description, definition_json,
                    definition_hash, is_builtin, created_by, created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
                """,
                (
                    tid,
                    tmpl.name,
                    tmpl.category,
                    tmpl.version,
                    tmpl.description,
                    tmpl.definition_json,
                    tmpl.definition_hash,
                    tmpl.created_by,
                    ms,
                    ms,
                ),
            )
            results.append(
                WorkflowTemplateRecord(
                    id=tid,
                    name=tmpl.name,
                    category=tmpl.category,
                    version=tmpl.version,
                    description=tmpl.description,
                    definition_json=tmpl.definition_json,
                    definition_hash=tmpl.definition_hash,
                    is_builtin=True,
                    created_by=tmpl.created_by,
                    created_at=ts,
                    updated_at=ts,
                )
            )
        return results

    async def create_template(
        self,
        tx: WriteTransaction,
        *,
        name: str,
        category: str,
        version: int,
        description: str,
        definition_json: str,
        definition_hash: str,
        is_builtin: bool = False,
        created_by: str = "local_user",
        template_id: str | None = None,
        now: datetime | None = None,
    ) -> WorkflowTemplateRecord:
        """Persist a new versioned workflow template."""
        tid = new_ulid("tmpl") if template_id is None else template_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        try:
            await tx.execute(
                """
                INSERT INTO workflow_templates (
                    id, name, category, version, description, definition_json,
                    definition_hash, is_builtin, created_by, created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    tid,
                    name,
                    category,
                    version,
                    description,
                    definition_json,
                    definition_hash,
                    1 if is_builtin else 0,
                    created_by,
                    ms,
                    ms,
                ),
            )
        except StorageError as exc:
            if is_integrity_error(exc):
                raise StateConflictError(
                    f"Workflow template '{name}' v{version} already exists"
                ) from exc
            raise
        return WorkflowTemplateRecord(
            id=tid,
            name=name,
            category=category,
            version=version,
            description=description,
            definition_json=definition_json,
            definition_hash=definition_hash,
            is_builtin=is_builtin,
            created_by=created_by,
            created_at=ts,
            updated_at=ts,
        )

    async def list_templates(
        self,
        *,
        category: str | None = None,
    ) -> list[WorkflowTemplateRecord]:
        """List workflow templates, optionally filtered by category."""
        if category is not None:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM workflow_templates
                 WHERE category = ?
                 ORDER BY is_builtin DESC, name ASC, version DESC
                """,
                (category,),
            )
        else:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM workflow_templates
                 ORDER BY is_builtin DESC, category ASC, name ASC, version DESC
                """
            )
        return [_decode_template(row) for row in rows]

    async def get_template(self, template_id: str) -> WorkflowTemplateRecord | None:
        """Fetch a workflow template by ID."""
        row = await self._db.fetch_one(
            "SELECT * FROM workflow_templates WHERE id = ?",
            (template_id,),
        )
        return None if row is None else _decode_template(row)

    async def get_template_by_name(
        self,
        name: str,
        *,
        version: int | None = None,
    ) -> WorkflowTemplateRecord | None:
        """Fetch a workflow template by name and optional version (defaulting to latest)."""
        if version is not None:
            row = await self._db.fetch_one(
                """
                SELECT * FROM workflow_templates
                 WHERE name = ? AND version = ?
                """,
                (name, version),
            )
        else:
            row = await self._db.fetch_one(
                """
                SELECT * FROM workflow_templates
                 WHERE name = ?
                 ORDER BY version DESC
                 LIMIT 1
                """,
                (name,),
            )
        return None if row is None else _decode_template(row)
