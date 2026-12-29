"""Typed repositories for tasks, agent profiles, agents, attempts, and workspaces."""

from datetime import UTC, datetime

from diacheirisi.schemas.domain import TaskContract
from diacheirisi.schemas.enums import AttemptState, BlockingReason, TaskStatus
from diacheirisi.schemas.errors import (
    NotFoundError,
    StaleVersionError,
    StateConflictError,
    StorageError,
)
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import dt_to_ms, dumps_json, is_integrity_error
from diacheirisi.store.database import Database, SqlParam, WriteTransaction
from diacheirisi.store.repos._task_models import (
    AgentProfileRecord,
    AgentRecord,
    AttemptRecord,
    TaskRecord,
    WorkspaceRecord,
    decode_agent,
    decode_attempt,
    decode_profile,
    decode_task,
)
from diacheirisi.store.repos._workspace_ops import AttemptWorkspaceOps

__all__ = [
    "AgentProfileRecord",
    "AgentRecord",
    "AttemptRecord",
    "TaskRecord",
    "TaskRepository",
    "WorkspaceRecord",
]


class TaskRepository(AttemptWorkspaceOps):
    """SQLite repository for tasks, agent profiles, agents, attempts, and workspaces."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def ensure_profile(
        self,
        tx: WriteTransaction,
        *,
        profile_id: str,
        name: str,
        version: int,
        role: str,
        instructions: str,
        config: dict[str, object] | None = None,
        now: datetime | None = None,
    ) -> AgentProfileRecord:
        """Insert an agent profile if not already present and return it."""
        existing = await tx.fetch_one("SELECT * FROM agent_profiles WHERE id = ?", (profile_id,))
        if existing is not None:
            return decode_profile(existing)
        ts = datetime.now(UTC) if now is None else now
        cfg = {} if config is None else config
        await tx.execute(
            """
            INSERT INTO agent_profiles (
                id, name, version, role, instructions, config_json, enabled, created_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, 1, ?)
            """,
            (profile_id, name, version, role, instructions, dumps_json(cfg), dt_to_ms(ts)),
        )
        return AgentProfileRecord(
            id=profile_id,
            name=name,
            version=version,
            role=role,
            instructions=instructions,
            config=cfg,
            enabled=True,
            created_at=ts,
        )

    async def list_profiles(self) -> list[AgentProfileRecord]:
        """List all registered agent profiles ordered by name and version."""
        rows = await self._db.fetch_all(
            "SELECT * FROM agent_profiles ORDER BY name ASC, version ASC"
        )
        return [decode_profile(row) for row in rows]

    async def get_agent(self, agent_id: str) -> AgentRecord | None:
        """Fetch a logical agent record by ID."""
        row = await self._db.fetch_one("SELECT * FROM agents WHERE id = ?", (agent_id,))
        return None if row is None else decode_agent(row)

    async def list_agents(self, *, project_id: str | None = None) -> list[AgentRecord]:
        """List logical agents ordered newest-first, optionally filtered by project ID."""
        if project_id is not None:
            rows = await self._db.fetch_all(
                "SELECT * FROM agents WHERE project_id = ? ORDER BY created_at_ms DESC",
                (project_id,),
            )
        else:
            rows = await self._db.fetch_all("SELECT * FROM agents ORDER BY created_at_ms DESC")
        return [decode_agent(row) for row in rows]

    async def create_agent(
        self,
        tx: WriteTransaction,
        *,
        project_id: str,
        profile_id: str,
        logical_name: str,
        state: str = "IDLE",
        managed_mode: str = "MANAGED",
        agent_id: str | None = None,
        now: datetime | None = None,
    ) -> AgentRecord:
        """Create a managed or observed logical agent record."""
        aid = new_ulid("agt") if agent_id is None else agent_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        await tx.execute(
            """
            INSERT INTO agents (
                id, project_id, profile_id, logical_name, state, managed_mode,
                created_at_ms, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (aid, project_id, profile_id, logical_name, state, managed_mode, ms, ms),
        )
        return AgentRecord(
            id=aid,
            project_id=project_id,
            profile_id=profile_id,
            logical_name=logical_name,
            state=state,
            managed_mode=managed_mode,
            created_at=ts,
            updated_at=ts,
        )

    async def create_task(
        self,
        tx: WriteTransaction,
        *,
        project_id: str,
        contract: TaskContract,
        logical_key: str | None = None,
        blocking_reasons: tuple[BlockingReason, ...] = (),
        ready_at: datetime | None = None,
        last_error_code: str | None = None,
        stale_reason: str | None = None,
        stale_source_ref: str | None = None,
        affected_attempt_id: str | None = None,
        now: datetime | None = None,
    ) -> TaskRecord:
        """Persist a new task row backed by a validated TaskContract."""
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        lkey = contract.id if logical_key is None else logical_key
        effective_ready_at = (
            ts if (ready_at is None and contract.status is TaskStatus.READY) else ready_at
        )
        ready_ms = None if effective_ready_at is None else dt_to_ms(effective_ready_at)
        await tx.execute(
            """
            INSERT INTO tasks (
                id, project_id, run_id, logical_key, revision, profile_id, title,
                type, objective, contract_json, status, blocking_reasons_json,
                ready_at_ms, last_error_code, stale_reason, stale_source_ref,
                affected_attempt_id, version, created_at_ms, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
            """,
            (
                contract.id,
                project_id,
                contract.workflow_run_id,
                lkey,
                contract.revision,
                contract.agent_profile_id,
                contract.title,
                contract.type.value,
                contract.objective,
                contract.model_dump_json(by_alias=True),
                contract.status.value,
                dumps_json([r.value for r in blocking_reasons]),
                ready_ms,
                last_error_code,
                stale_reason,
                stale_source_ref,
                affected_attempt_id,
                ms,
                ms,
            ),
        )
        return TaskRecord(
            id=contract.id,
            project_id=project_id,
            run_id=contract.workflow_run_id,
            logical_key=lkey,
            revision=contract.revision,
            profile_id=contract.agent_profile_id,
            title=contract.title,
            type=contract.type,
            objective=contract.objective,
            contract=contract,
            status=contract.status,
            blocking_reasons=blocking_reasons,
            version=1,
            created_at=ts,
            updated_at=ts,
            ready_at=effective_ready_at,
            last_error_code=last_error_code,
            stale_reason=stale_reason,
            stale_source_ref=stale_source_ref,
            affected_attempt_id=affected_attempt_id,
        )

    async def get_task(self, task_id: str) -> TaskRecord | None:
        """Fetch a task by ID."""
        row = await self._db.fetch_one("SELECT * FROM tasks WHERE id = ?", (task_id,))
        return None if row is None else decode_task(row)

    async def list_tasks(
        self,
        *,
        project_id: str | None = None,
        run_id: str | None = None,
    ) -> list[TaskRecord]:
        """List tasks filtered by project_id or run_id."""
        if run_id is not None:
            rows = await self._db.fetch_all(
                "SELECT * FROM tasks WHERE run_id = ? ORDER BY created_at_ms ASC",
                (run_id,),
            )
        elif project_id is not None:
            rows = await self._db.fetch_all(
                "SELECT * FROM tasks WHERE project_id = ? ORDER BY created_at_ms DESC",
                (project_id,),
            )
        else:
            rows = await self._db.fetch_all("SELECT * FROM tasks ORDER BY created_at_ms DESC")
        return [decode_task(row) for row in rows]

    async def list_tasks_in_window(
        self,
        since_ms: int,
        *,
        until_ms: int | None = None,
        project_id: str | None = None,
        run_id: str | None = None,
    ) -> list[TaskRecord]:
        """List tasks created or updated within [since_ms, until_ms] for analytics."""
        clauses = ["updated_at_ms >= ?"]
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
            SELECT * FROM tasks
             WHERE {" AND ".join(clauses)}
             ORDER BY created_at_ms ASC, id ASC
            """,
            tuple(params),
        )
        return [decode_task(row) for row in rows]

    async def update_task_status(
        self,
        tx: WriteTransaction,
        task_id: str,
        *,
        expected_version: int,
        status: TaskStatus,
        blocking_reasons: tuple[BlockingReason, ...] | None = None,
        contract: TaskContract | None = None,
        profile_id: str | None = None,
        ready_at: datetime | None = None,
        last_error_code: str | None = None,
        clear_last_error: bool = False,
        stale_reason: str | None = None,
        stale_source_ref: str | None = None,
        affected_attempt_id: str | None = None,
        clear_stale: bool = False,
        clear_affected_attempt: bool = False,
        now: datetime | None = None,
    ) -> TaskRecord:
        """Update task status, contract, profile, staleness, and blocking reasons."""
        row = await tx.fetch_one("SELECT * FROM tasks WHERE id = ?", (task_id,))
        if row is None:
            raise NotFoundError(f"Task '{task_id}' not found")
        current = decode_task(row)
        if current.version != expected_version:
            raise StaleVersionError(
                f"Task '{task_id}' version mismatch",
                details={"currentVersion": current.version},
            )
        ts = datetime.now(UTC) if now is None else now
        next_contract = current.contract if contract is None else contract
        next_profile = (
            profile_id
            if profile_id is not None
            else (next_contract.agent_profile_id if contract is not None else current.profile_id)
        )
        next_contract = next_contract.model_copy(
            update={"status": status, "agent_profile_id": next_profile}
        )
        next_reasons = current.blocking_reasons if blocking_reasons is None else blocking_reasons
        next_ready = (
            ready_at
            if ready_at is not None
            else (
                ts
                if (status is TaskStatus.READY and current.status is not TaskStatus.READY)
                else current.ready_at
            )
        )
        next_error = (
            None
            if clear_last_error
            else (last_error_code if last_error_code is not None else current.last_error_code)
        )
        next_stale_reason = (
            None
            if clear_stale
            else (stale_reason if stale_reason is not None else current.stale_reason)
        )
        next_stale_source = (
            None
            if clear_stale
            else (stale_source_ref if stale_source_ref is not None else current.stale_source_ref)
        )
        next_affected_att = (
            None
            if (clear_stale or clear_affected_attempt)
            else (
                affected_attempt_id
                if affected_attempt_id is not None
                else current.affected_attempt_id
            )
        )
        next_ver = current.version + 1
        cursor = await tx.execute(
            """
            UPDATE tasks
               SET revision = ?, profile_id = ?, title = ?, objective = ?,
                   contract_json = ?, status = ?, blocking_reasons_json = ?,
                   ready_at_ms = ?, last_error_code = ?, stale_reason = ?,
                   stale_source_ref = ?, affected_attempt_id = ?,
                   version = ?, updated_at_ms = ?
             WHERE id = ? AND version = ?
            """,
            (
                next_contract.revision,
                next_profile,
                next_contract.title,
                next_contract.objective,
                next_contract.model_dump_json(by_alias=True),
                status.value,
                dumps_json([r.value for r in next_reasons]),
                None if next_ready is None else dt_to_ms(next_ready),
                next_error,
                next_stale_reason,
                next_stale_source,
                next_affected_att,
                next_ver,
                dt_to_ms(ts),
                task_id,
                expected_version,
            ),
        )
        if cursor.rowcount == 0:
            raise StaleVersionError(f"Task '{task_id}' changed concurrently")
        return TaskRecord(
            id=current.id,
            project_id=current.project_id,
            run_id=current.run_id,
            logical_key=current.logical_key,
            revision=next_contract.revision,
            profile_id=next_profile,
            title=next_contract.title,
            type=current.type,
            objective=next_contract.objective,
            contract=next_contract,
            status=status,
            blocking_reasons=next_reasons,
            version=next_ver,
            created_at=current.created_at,
            updated_at=ts,
            ready_at=next_ready,
            last_error_code=next_error,
            stale_reason=next_stale_reason,
            stale_source_ref=next_stale_source,
            affected_attempt_id=next_affected_att,
        )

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
        handoff_bundle_id: str | None = None,
        inherited_budget_tokens: int | None = None,
        attempt_id: str | None = None,
        now: datetime | None = None,
    ) -> AttemptRecord:
        """Create a new attempt row with optional P3 handoff bundle and inherited token budget."""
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
                    deadline_at_ms, handoff_bundle_id, inherited_budget_tokens,
                    created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, ?, 'CREATED', ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?)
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
                    handoff_bundle_id,
                    inherited_budget_tokens,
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
            handoff_bundle_id=handoff_bundle_id,
            inherited_budget_tokens=inherited_budget_tokens,
        )

    async def bind_attempt_handoff(
        self,
        tx: WriteTransaction,
        attempt_id: str,
        *,
        handoff_bundle_id: str,
        inherited_budget_tokens: int | None = None,
        now: datetime | None = None,
    ) -> AttemptRecord:
        """Bind a handoff bundle and inherited token budget onto an existing attempt row."""
        row = await tx.fetch_one("SELECT * FROM attempts WHERE id = ?", (attempt_id,))
        if row is None:
            raise NotFoundError(f"Attempt '{attempt_id}' not found")
        cur = decode_attempt(row)
        ts = datetime.now(UTC) if now is None else now
        next_tokens = (
            cur.inherited_budget_tokens
            if inherited_budget_tokens is None
            else inherited_budget_tokens
        )
        await tx.execute(
            """
            UPDATE attempts
               SET handoff_bundle_id = ?, inherited_budget_tokens = ?, updated_at_ms = ?
             WHERE id = ?
            """,
            (handoff_bundle_id, next_tokens, dt_to_ms(ts), attempt_id),
        )
        return AttemptRecord(
            id=cur.id,
            task_id=cur.task_id,
            agent_id=cur.agent_id,
            attempt_no=cur.attempt_no,
            state=cur.state,
            lease_generation=cur.lease_generation,
            workspace_id=cur.workspace_id,
            base_sha=cur.base_sha,
            policy_snapshot_id=cur.policy_snapshot_id,
            failure_code=cur.failure_code,
            created_at=cur.created_at,
            updated_at=ts,
            deadline_at=cur.deadline_at,
            handoff_bundle_id=handoff_bundle_id,
            inherited_budget_tokens=next_tokens,
        )

    async def list_attempts_for_run(self, run_id: str) -> list[AttemptRecord]:
        """List all attempts belonging to tasks in run_id in a single JOIN query."""
        rows = await self._db.fetch_all(
            """
            SELECT a.*
              FROM attempts a
              JOIN tasks t ON t.id = a.task_id
             WHERE t.run_id = ?
             ORDER BY a.created_at_ms ASC, a.attempt_no ASC
            """,
            (run_id,),
        )
        return [decode_attempt(row) for row in rows]

    async def list_active_attempts(self) -> list[AttemptRecord]:
        """List all non-terminal attempts including RECONCILING ordered by creation time."""
        rows = await self._db.fetch_all(
            """
            SELECT * FROM attempts
             WHERE state IN ('CREATED', 'DISPATCHING', 'ACTIVE', 'STOP_REQUESTED', 'RECONCILING')
             ORDER BY created_at_ms ASC, id ASC
            """
        )
        return [decode_attempt(row) for row in rows]

    async def reactivate_reconciling_attempt(
        self,
        tx: WriteTransaction,
        attempt_id: str,
        *,
        lease_generation: int,
        now: datetime | None = None,
    ) -> AttemptRecord:
        """Transition a RECONCILING attempt back to ACTIVE with a fresh lease generation."""
        row = await tx.fetch_one("SELECT * FROM attempts WHERE id = ?", (attempt_id,))
        if row is None:
            raise NotFoundError(f"Attempt '{attempt_id}' not found")
        cur = decode_attempt(row)
        if cur.state is not AttemptState.RECONCILING:
            raise StateConflictError(
                f"Cannot reactivate attempt '{attempt_id}' from state '{cur.state.value}'"
            )
        ts = datetime.now(UTC) if now is None else now
        cursor = await tx.execute(
            """
            UPDATE attempts
               SET state = 'ACTIVE', lease_generation = ?, failure_code = NULL, updated_at_ms = ?
             WHERE id = ? AND state = 'RECONCILING'
            """,
            (lease_generation, dt_to_ms(ts), attempt_id),
        )
        if cursor.rowcount == 0:
            raise StateConflictError(f"Attempt '{attempt_id}' state changed concurrently")
        return AttemptRecord(
            id=cur.id,
            task_id=cur.task_id,
            agent_id=cur.agent_id,
            attempt_no=cur.attempt_no,
            state=AttemptState.ACTIVE,
            lease_generation=lease_generation,
            workspace_id=cur.workspace_id,
            base_sha=cur.base_sha,
            policy_snapshot_id=cur.policy_snapshot_id,
            failure_code=None,
            created_at=cur.created_at,
            updated_at=ts,
            deadline_at=cur.deadline_at,
            handoff_bundle_id=cur.handoff_bundle_id,
            inherited_budget_tokens=cur.inherited_budget_tokens,
        )
