"""Typed repository for final integration candidates and review packages."""

import sqlite3
from collections.abc import Sequence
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
    ms_to_dt,
    opt_ms_to_dt,
    opt_str,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, SqlParam, WriteTransaction

__all__ = [
    "IntegrationCandidateRecord",
    "IntegrationRepository",
]


def _prefixed_id(prefix: str) -> str:
    """Generate a prefixed Crockford ULID reusing new_ulid entropy."""
    return f"{prefix}_{new_ulid('art').split('_', 1)[1]}"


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
class IntegrationCandidateRecord:
    """Persisted integration candidate branch, conflict details, and review package."""

    id: str
    run_id: str
    project_id: str
    workspace_id: str | None
    branch_ref: str
    base_sha: str
    candidate_sha: str | None
    target_ref: str
    target_head_sha_at_build: str
    status: str
    commit_mapping: tuple[dict[str, object], ...]
    conflict_details: tuple[dict[str, object], ...]
    diff_summary: dict[str, object]
    review_package: dict[str, object]
    accepted_by: str | None
    accepted_at: datetime | None
    applied_by: str | None
    applied_at: datetime | None
    applied_target_sha: str | None
    version: int
    created_at: datetime
    updated_at: datetime


def _decode_candidate(row: sqlite3.Row) -> IntegrationCandidateRecord:
    """Decode an integration_candidates row into IntegrationCandidateRecord."""
    return IntegrationCandidateRecord(
        id=row_str(row, "id"),
        run_id=row_str(row, "run_id"),
        project_id=row_str(row, "project_id"),
        workspace_id=opt_str(row["workspace_id"]),
        branch_ref=row_str(row, "branch_ref"),
        base_sha=row_str(row, "base_sha"),
        candidate_sha=opt_str(row["candidate_sha"]),
        target_ref=row_str(row, "target_ref"),
        target_head_sha_at_build=row_str(row, "target_head_sha_at_build"),
        status=row_str(row, "status"),
        commit_mapping=_loads_dict_tuple(row_str(row, "commit_mapping_json")),
        conflict_details=_loads_dict_tuple(row_str(row, "conflict_details_json")),
        diff_summary=loads_dict(row_str(row, "diff_summary_json")),
        review_package=loads_dict(row_str(row, "review_package_json")),
        accepted_by=opt_str(row["accepted_by"]),
        accepted_at=opt_ms_to_dt(row["accepted_at_ms"]),
        applied_by=opt_str(row["applied_by"]),
        applied_at=opt_ms_to_dt(row["applied_at_ms"]),
        applied_target_sha=opt_str(row["applied_target_sha"]),
        version=row_int(row, "version"),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
    )


class IntegrationRepository:
    """SQLite repository for integration candidates and acceptance/apply tracking."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def create_candidate(
        self,
        tx: WriteTransaction,
        *,
        run_id: str,
        project_id: str,
        branch_ref: str,
        base_sha: str,
        target_ref: str,
        target_head_sha_at_build: str,
        workspace_id: str | None = None,
        candidate_sha: str | None = None,
        status: str = "BUILDING",
        commit_mapping: Sequence[dict[str, object]] = (),
        conflict_details: Sequence[dict[str, object]] = (),
        diff_summary: dict[str, object] | None = None,
        review_package: dict[str, object] | None = None,
        candidate_id: str | None = None,
        now: datetime | None = None,
    ) -> IntegrationCandidateRecord:
        """Insert a new integration candidate record."""
        cid = _prefixed_id("cand") if candidate_id is None else candidate_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        mapping_tuple = tuple(dict(item) for item in commit_mapping)
        conflict_tuple = tuple(dict(item) for item in conflict_details)
        summary = {} if diff_summary is None else dict(diff_summary)
        package = {} if review_package is None else dict(review_package)
        await tx.execute(
            """
            INSERT INTO integration_candidates (
                id, run_id, project_id, workspace_id, branch_ref, base_sha,
                candidate_sha, target_ref, target_head_sha_at_build, status,
                commit_mapping_json, conflict_details_json, diff_summary_json,
                review_package_json, accepted_by, accepted_at_ms, applied_by,
                applied_at_ms, applied_target_sha, version, created_at_ms, updated_at_ms
            ) VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL,
                NULL, NULL, 1, ?, ?
            )
            """,
            (
                cid,
                run_id,
                project_id,
                workspace_id,
                branch_ref,
                base_sha,
                candidate_sha,
                target_ref,
                target_head_sha_at_build,
                status,
                dumps_json(list(mapping_tuple)),
                dumps_json(list(conflict_tuple)),
                dumps_json(summary),
                dumps_json(package),
                ms,
                ms,
            ),
        )
        return IntegrationCandidateRecord(
            id=cid,
            run_id=run_id,
            project_id=project_id,
            workspace_id=workspace_id,
            branch_ref=branch_ref,
            base_sha=base_sha,
            candidate_sha=candidate_sha,
            target_ref=target_ref,
            target_head_sha_at_build=target_head_sha_at_build,
            status=status,
            commit_mapping=mapping_tuple,
            conflict_details=conflict_tuple,
            diff_summary=summary,
            review_package=package,
            accepted_by=None,
            accepted_at=None,
            applied_by=None,
            applied_at=None,
            applied_target_sha=None,
            version=1,
            created_at=ts,
            updated_at=ts,
        )

    async def get_candidate(self, candidate_id: str) -> IntegrationCandidateRecord | None:
        """Fetch an integration candidate by ID."""
        row = await self._db.fetch_one(
            "SELECT * FROM integration_candidates WHERE id = ?",
            (candidate_id,),
        )
        return None if row is None else _decode_candidate(row)

    async def get_latest_candidate_for_run(self, run_id: str) -> IntegrationCandidateRecord | None:
        """Fetch the most recent integration candidate created for run_id."""
        row = await self._db.fetch_one(
            """
            SELECT * FROM integration_candidates
             WHERE run_id = ?
             ORDER BY created_at_ms DESC, id DESC
             LIMIT 1
            """,
            (run_id,),
        )
        return None if row is None else _decode_candidate(row)

    async def list_candidates_for_run(self, run_id: str) -> list[IntegrationCandidateRecord]:
        """List all integration candidates for a run ordered newest-first."""
        rows = await self._db.fetch_all(
            """
            SELECT * FROM integration_candidates
             WHERE run_id = ?
             ORDER BY created_at_ms DESC, id DESC
            """,
            (run_id,),
        )
        return [_decode_candidate(row) for row in rows]

    async def list_candidates_in_window(
        self,
        since_ms: int,
        *,
        until_ms: int | None = None,
        project_id: str | None = None,
        run_id: str | None = None,
    ) -> list[IntegrationCandidateRecord]:
        """List integration candidates created within [since_ms, until_ms]."""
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
        rows = await self._db.fetch_all(
            f"""
            SELECT * FROM integration_candidates
             WHERE {" AND ".join(clauses)}
             ORDER BY created_at_ms ASC, id ASC
            """,
            tuple(params),
        )
        return [_decode_candidate(row) for row in rows]

    async def update_candidate(
        self,
        tx: WriteTransaction,
        candidate_id: str,
        *,
        expected_version: int,
        status: str,
        candidate_sha: str | None = None,
        workspace_id: str | None = None,
        commit_mapping: Sequence[dict[str, object]] | None = None,
        conflict_details: Sequence[dict[str, object]] | None = None,
        diff_summary: dict[str, object] | None = None,
        review_package: dict[str, object] | None = None,
        accepted_by: str | None = None,
        accepted_at: datetime | None = None,
        applied_by: str | None = None,
        applied_at: datetime | None = None,
        applied_target_sha: str | None = None,
        now: datetime | None = None,
    ) -> IntegrationCandidateRecord:
        """Update integration candidate fields with optimistic version locking."""
        row = await tx.fetch_one(
            "SELECT * FROM integration_candidates WHERE id = ?",
            (candidate_id,),
        )
        if row is None:
            raise NotFoundError(f"Integration candidate '{candidate_id}' not found")
        cur = _decode_candidate(row)
        if cur.version != expected_version:
            raise StaleVersionError(
                f"Integration candidate '{candidate_id}' version mismatch",
                details={"currentVersion": cur.version},
            )
        ts = datetime.now(UTC) if now is None else now
        next_ws = cur.workspace_id if workspace_id is None else workspace_id
        next_sha = cur.candidate_sha if candidate_sha is None else candidate_sha
        next_map = (
            cur.commit_mapping
            if commit_mapping is None
            else tuple(dict(item) for item in commit_mapping)
        )
        next_conf = (
            cur.conflict_details
            if conflict_details is None
            else tuple(dict(item) for item in conflict_details)
        )
        next_sum = cur.diff_summary if diff_summary is None else dict(diff_summary)
        next_pkg = cur.review_package if review_package is None else dict(review_package)
        next_acc_by = cur.accepted_by if accepted_by is None else accepted_by
        next_acc_at = cur.accepted_at if accepted_at is None else accepted_at
        next_app_by = cur.applied_by if applied_by is None else applied_by
        next_app_at = cur.applied_at if applied_at is None else applied_at
        next_app_sha = cur.applied_target_sha if applied_target_sha is None else applied_target_sha
        next_ver = cur.version + 1
        cursor = await tx.execute(
            """
            UPDATE integration_candidates
               SET workspace_id = ?, candidate_sha = ?, status = ?,
                   commit_mapping_json = ?, conflict_details_json = ?,
                   diff_summary_json = ?, review_package_json = ?,
                   accepted_by = ?, accepted_at_ms = ?, applied_by = ?,
                   applied_at_ms = ?, applied_target_sha = ?,
                   version = ?, updated_at_ms = ?
             WHERE id = ? AND version = ?
            """,
            (
                next_ws,
                next_sha,
                status,
                dumps_json(list(next_map)),
                dumps_json(list(next_conf)),
                dumps_json(next_sum),
                dumps_json(next_pkg),
                next_acc_by,
                None if next_acc_at is None else dt_to_ms(next_acc_at),
                next_app_by,
                None if next_app_at is None else dt_to_ms(next_app_at),
                next_app_sha,
                next_ver,
                dt_to_ms(ts),
                candidate_id,
                expected_version,
            ),
        )
        if cursor.rowcount == 0:
            raise StaleVersionError(f"Integration candidate '{candidate_id}' changed concurrently")
        return IntegrationCandidateRecord(
            id=cur.id,
            run_id=cur.run_id,
            project_id=cur.project_id,
            workspace_id=next_ws,
            branch_ref=cur.branch_ref,
            base_sha=cur.base_sha,
            candidate_sha=next_sha,
            target_ref=cur.target_ref,
            target_head_sha_at_build=cur.target_head_sha_at_build,
            status=status,
            commit_mapping=next_map,
            conflict_details=next_conf,
            diff_summary=next_sum,
            review_package=next_pkg,
            accepted_by=next_acc_by,
            accepted_at=next_acc_at,
            applied_by=next_app_by,
            applied_at=next_app_at,
            applied_target_sha=next_app_sha,
            version=next_ver,
            created_at=cur.created_at,
            updated_at=ts,
        )
