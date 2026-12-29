"""Attempt and workspace persistence operations mixed into TaskRepository."""

from datetime import UTC, datetime

from diacheirisi.schemas.enums import AttemptState, WorkspaceState
from diacheirisi.schemas.errors import NotFoundError, StateConflictError, StorageError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import dt_to_ms, is_integrity_error
from diacheirisi.store.database import Database, WriteTransaction
from diacheirisi.store.repos._task_models import (
    AttemptRecord,
    WorkspaceRecord,
    decode_attempt,
    decode_workspace,
)


class AttemptWorkspaceOps:
    """Mixin implementing attempt and workspace SQLite operations."""

    _db: Database

    async def create_attempt(
        self,
        tx: WriteTransaction,
        *,
        task_id: str,
        agent_id: str,
        attempt_no: int,
        base_sha: str,
        lease_generation: int = 1,
        workspace_id: str | None = None,
        policy_snapshot_id: str | None = None,
        deadline_at: datetime | None = None,
        attempt_id: str | None = None,
        now: datetime | None = None,
    ) -> AttemptRecord:
        """Create a new attempt row; DB partial unique index blocks concurrent active attempts."""
        aid = new_ulid("att") if attempt_id is None else attempt_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        deadline_ms = None if deadline_at is None else dt_to_ms(deadline_at)
        try:
            await tx.execute(
                """
                INSERT INTO attempts (
                    id, task_id, agent_id, attempt_no, state, lease_generation,
                    workspace_id, base_sha, policy_snapshot_id, failure_code,
                    deadline_at_ms, created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, ?, 'CREATED', ?, ?, ?, ?, NULL, ?, ?, ?)
                """,
                (
                    aid,
                    task_id,
                    agent_id,
                    attempt_no,
                    lease_generation,
                    workspace_id,
                    base_sha,
                    policy_snapshot_id,
                    deadline_ms,
                    ms,
                    ms,
                ),
            )
        except StorageError as exc:
            if is_integrity_error(exc):
                raise StateConflictError(
                    f"Task '{task_id}' already has an active attempt or duplicate attempt_no"
                ) from exc
            raise
        return AttemptRecord(
            id=aid,
            task_id=task_id,
            agent_id=agent_id,
            attempt_no=attempt_no,
            state=AttemptState.CREATED,
            lease_generation=lease_generation,
            workspace_id=workspace_id,
            base_sha=base_sha,
            policy_snapshot_id=policy_snapshot_id,
            failure_code=None,
            created_at=ts,
            updated_at=ts,
            deadline_at=deadline_at,
        )

    async def get_attempt(self, attempt_id: str) -> AttemptRecord | None:
        """Fetch an attempt by ID."""
        row = await self._db.fetch_one("SELECT * FROM attempts WHERE id = ?", (attempt_id,))
        return None if row is None else decode_attempt(row)

    async def get_active_attempt_for_task(self, task_id: str) -> AttemptRecord | None:
        """Return the active or unreconciled attempt for task_id, if any."""
        row = await self._db.fetch_one(
            """
            SELECT * FROM attempts
             WHERE task_id = ?
               AND state IN ('CREATED', 'DISPATCHING', 'ACTIVE', 'STOP_REQUESTED', 'RECONCILING')
            """,
            (task_id,),
        )
        return None if row is None else decode_attempt(row)

    async def list_attempts_for_task(self, task_id: str) -> list[AttemptRecord]:
        """List all attempts for a task ordered by attempt_no."""
        rows = await self._db.fetch_all(
            "SELECT * FROM attempts WHERE task_id = ? ORDER BY attempt_no ASC",
            (task_id,),
        )
        return [decode_attempt(row) for row in rows]

    async def update_attempt_state(
        self,
        tx: WriteTransaction,
        attempt_id: str,
        *,
        state: AttemptState,
        workspace_id: str | None = None,
        failure_code: str | None = None,
        now: datetime | None = None,
    ) -> AttemptRecord:
        """Update an attempt's state, workspace reference, or failure code."""
        row = await tx.fetch_one("SELECT * FROM attempts WHERE id = ?", (attempt_id,))
        if row is None:
            raise NotFoundError(f"Attempt '{attempt_id}' not found")
        current = decode_attempt(row)
        ts = datetime.now(UTC) if now is None else now
        next_ws = current.workspace_id if workspace_id is None else workspace_id
        next_err = current.failure_code if failure_code is None else failure_code
        await tx.execute(
            """
            UPDATE attempts
               SET state = ?, workspace_id = ?, failure_code = ?, updated_at_ms = ?
             WHERE id = ?
            """,
            (state.value, next_ws, next_err, dt_to_ms(ts), attempt_id),
        )
        return AttemptRecord(
            id=current.id,
            task_id=current.task_id,
            agent_id=current.agent_id,
            attempt_no=current.attempt_no,
            state=state,
            lease_generation=current.lease_generation,
            workspace_id=next_ws,
            base_sha=current.base_sha,
            policy_snapshot_id=current.policy_snapshot_id,
            failure_code=next_err,
            created_at=current.created_at,
            updated_at=ts,
            deadline_at=current.deadline_at,
            handoff_bundle_id=current.handoff_bundle_id,
            inherited_budget_tokens=current.inherited_budget_tokens,
        )

    async def list_expired_active_attempts(
        self,
        *,
        now: datetime | None = None,
    ) -> list[AttemptRecord]:
        """List non-terminal attempts whose wall-time deadline has elapsed."""
        ts = datetime.now(UTC) if now is None else now
        rows = await self._db.fetch_all(
            """
            SELECT * FROM attempts
             WHERE deadline_at_ms IS NOT NULL
               AND deadline_at_ms <= ?
               AND state IN ('CREATED', 'DISPATCHING', 'ACTIVE', 'STOP_REQUESTED')
            """,
            (dt_to_ms(ts),),
        )
        return [decode_attempt(row) for row in rows]

    async def create_workspace(
        self,
        tx: WriteTransaction,
        *,
        project_id: str,
        owner_attempt_id: str | None,
        owner_run_id: str | None,
        kind: str,
        canonical_path: str,
        branch_ref: str,
        base_sha: str,
        state: WorkspaceState = WorkspaceState.ALLOCATING,
        expected_head_sha: str | None = None,
        workspace_id: str | None = None,
        now: datetime | None = None,
    ) -> WorkspaceRecord:
        """Insert a managed Git worktree workspace record."""
        wid = new_ulid("ws") if workspace_id is None else workspace_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        await tx.execute(
            """
            INSERT INTO workspaces (
                id, project_id, owner_attempt_id, owner_run_id, kind,
                canonical_path, branch_ref, base_sha, candidate_sha, state,
                expected_head_sha, external_modified, created_at_ms, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, 0, ?, ?)
            """,
            (
                wid,
                project_id,
                owner_attempt_id,
                owner_run_id,
                kind,
                canonical_path,
                branch_ref,
                base_sha,
                state.value,
                expected_head_sha,
                ms,
                ms,
            ),
        )
        return WorkspaceRecord(
            id=wid,
            project_id=project_id,
            owner_attempt_id=owner_attempt_id,
            owner_run_id=owner_run_id,
            kind=kind,
            canonical_path=canonical_path,
            branch_ref=branch_ref,
            base_sha=base_sha,
            candidate_sha=None,
            state=state,
            created_at=ts,
            updated_at=ts,
            expected_head_sha=expected_head_sha,
            external_modified=False,
        )

    async def get_workspace(self, workspace_id: str) -> WorkspaceRecord | None:
        """Fetch a workspace by ID."""
        row = await self._db.fetch_one("SELECT * FROM workspaces WHERE id = ?", (workspace_id,))
        return None if row is None else decode_workspace(row)

    async def list_workspaces(self, *, project_id: str | None = None) -> list[WorkspaceRecord]:
        """List managed workspaces, optionally filtered by project ID."""
        if project_id is not None:
            rows = await self._db.fetch_all(
                "SELECT * FROM workspaces WHERE project_id = ? ORDER BY created_at_ms DESC",
                (project_id,),
            )
        else:
            rows = await self._db.fetch_all("SELECT * FROM workspaces ORDER BY created_at_ms DESC")
        return [decode_workspace(row) for row in rows]

    async def update_workspace_state(
        self,
        tx: WriteTransaction,
        workspace_id: str,
        *,
        state: WorkspaceState,
        candidate_sha: str | None = None,
        expected_head_sha: str | None = None,
        external_modified: bool | None = None,
        now: datetime | None = None,
    ) -> WorkspaceRecord:
        """Update workspace lifecycle state, candidate/expected SHA, or tamper flag."""
        row = await tx.fetch_one("SELECT * FROM workspaces WHERE id = ?", (workspace_id,))
        if row is None:
            raise NotFoundError(f"Workspace '{workspace_id}' not found")
        current = decode_workspace(row)
        ts = datetime.now(UTC) if now is None else now
        next_sha = current.candidate_sha if candidate_sha is None else candidate_sha
        next_expected_head = (
            current.expected_head_sha if expected_head_sha is None else expected_head_sha
        )
        next_ext_mod = current.external_modified if external_modified is None else external_modified
        await tx.execute(
            """
            UPDATE workspaces
               SET state = ?, candidate_sha = ?, expected_head_sha = ?,
                   external_modified = ?, updated_at_ms = ?
             WHERE id = ?
            """,
            (
                state.value,
                next_sha,
                next_expected_head,
                1 if next_ext_mod else 0,
                dt_to_ms(ts),
                workspace_id,
            ),
        )
        return WorkspaceRecord(
            id=current.id,
            project_id=current.project_id,
            owner_attempt_id=current.owner_attempt_id,
            owner_run_id=current.owner_run_id,
            kind=current.kind,
            canonical_path=current.canonical_path,
            branch_ref=current.branch_ref,
            base_sha=current.base_sha,
            candidate_sha=next_sha,
            state=state,
            created_at=current.created_at,
            updated_at=ts,
            expected_head_sha=next_expected_head,
            external_modified=next_ext_mod,
        )
