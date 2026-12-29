"""Typed repositories for projects, goals, and workflow runs."""

from datetime import UTC, datetime

from diacheirisi.schemas.domain import Project
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    BlockingReason,
    ExecutionTrust,
    RunStatus,
    TrustStatus,
)
from diacheirisi.schemas.errors import NotFoundError, StaleVersionError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import dt_to_ms, dumps_json
from diacheirisi.store.database import Database, WriteTransaction
from diacheirisi.store.repos._project_decode import (
    GoalRecord,
    WorkflowRunRecord,
    decode_goal,
    decode_project,
    decode_run,
)

__all__ = ["GoalRecord", "ProjectRepository", "WorkflowRunRecord"]


class ProjectRepository:
    """SQLite repository for projects, goals, and workflow runs."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def create_project(
        self,
        tx: WriteTransaction,
        *,
        repo_identity: str,
        canonical_root: str,
        name: str,
        trust_status: TrustStatus = TrustStatus.UNTRUSTED,
        execution_trust: ExecutionTrust = ExecutionTrust.NONE,
        approval_profile: ApprovalProfile = ApprovalProfile.BALANCED,
        default_base_ref: str = "HEAD",
        project_id: str | None = None,
        now: datetime | None = None,
    ) -> Project:
        """Insert a new registered project row."""
        pid = new_ulid("proj") if project_id is None else project_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        await tx.execute(
            """
            INSERT INTO projects (
                id, repo_identity, canonical_root, name, trust_status, execution_trust,
                approval_profile, default_base_ref, policy_id, revision,
                created_at_ms, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, 1, ?, ?)
            """,
            (
                pid,
                repo_identity,
                canonical_root,
                name,
                trust_status.value,
                execution_trust.value,
                approval_profile.value,
                default_base_ref,
                ms,
                ms,
            ),
        )
        return Project(
            id=pid,
            repo_identity=repo_identity,
            canonical_root=canonical_root,
            name=name,
            trust_status=trust_status,
            execution_trust=execution_trust,
            approval_profile=approval_profile,
            default_base_ref=default_base_ref,
            revision=1,
            created_at=ts,
            updated_at=ts,
        )

    async def get_project(self, project_id: str) -> Project | None:
        """Fetch a project by ID."""
        row = await self._db.fetch_one("SELECT * FROM projects WHERE id = ?", (project_id,))
        return None if row is None else decode_project(row)

    async def get_by_canonical_root(self, canonical_root: str) -> Project | None:
        """Fetch a project by canonical repository root path."""
        row = await self._db.fetch_one(
            "SELECT * FROM projects WHERE canonical_root = ?",
            (canonical_root,),
        )
        return None if row is None else decode_project(row)

    async def list_by_repo_identity(self, repo_identity: str) -> list[Project]:
        """List registered projects sharing the same Git common-dir identity."""
        rows = await self._db.fetch_all(
            "SELECT * FROM projects WHERE repo_identity = ? ORDER BY created_at_ms ASC",
            (repo_identity,),
        )
        return [decode_project(row) for row in rows]

    async def list_projects(self) -> list[Project]:
        """Return all registered projects ordered by creation timestamp."""
        rows = await self._db.fetch_all("SELECT * FROM projects ORDER BY created_at_ms ASC")
        return [decode_project(row) for row in rows]

    async def update_project(
        self,
        tx: WriteTransaction,
        project_id: str,
        *,
        expected_revision: int,
        name: str | None = None,
        default_base_ref: str | None = None,
        approval_profile: ApprovalProfile | None = None,
        execution_trust: ExecutionTrust | None = None,
        trust_status: TrustStatus | None = None,
        now: datetime | None = None,
    ) -> Project:
        """Update project settings with optimistic revision locking."""
        row = await tx.fetch_one("SELECT * FROM projects WHERE id = ?", (project_id,))
        if row is None:
            raise NotFoundError(f"Project '{project_id}' not found")
        current = decode_project(row)
        if current.revision != expected_revision:
            raise StaleVersionError(
                f"Project '{project_id}' revision mismatch",
                details={"currentVersion": current.revision},
            )
        ts = datetime.now(UTC) if now is None else now
        next_proj = current.model_copy(
            update={
                "name": current.name if name is None else name,
                "default_base_ref": (
                    current.default_base_ref if default_base_ref is None else default_base_ref
                ),
                "approval_profile": (
                    current.approval_profile if approval_profile is None else approval_profile
                ),
                "execution_trust": (
                    current.execution_trust if execution_trust is None else execution_trust
                ),
                "trust_status": current.trust_status if trust_status is None else trust_status,
                "revision": current.revision + 1,
                "updated_at": ts,
            }
        )
        cursor = await tx.execute(
            """
            UPDATE projects
               SET name = ?, default_base_ref = ?, approval_profile = ?,
                   execution_trust = ?, trust_status = ?, revision = ?, updated_at_ms = ?
             WHERE id = ? AND revision = ?
            """,
            (
                next_proj.name,
                next_proj.default_base_ref,
                next_proj.approval_profile.value,
                next_proj.execution_trust.value,
                next_proj.trust_status.value,
                next_proj.revision,
                dt_to_ms(ts),
                project_id,
                expected_revision,
            ),
        )
        if cursor.rowcount == 0:
            raise StaleVersionError(f"Project '{project_id}' changed concurrently")
        return next_proj

    async def create_goal(
        self,
        tx: WriteTransaction,
        *,
        project_id: str,
        user_request: str,
        constraints: tuple[str, ...] = (),
        criteria: tuple[str, ...] = (),
        approved_by: str | None = None,
        goal_id: str | None = None,
        now: datetime | None = None,
    ) -> GoalRecord:
        """Create a goal record for a project."""
        gid = new_ulid("goal") if goal_id is None else goal_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        await tx.execute(
            """
            INSERT INTO goals (
                id, project_id, revision, user_request, constraints_json,
                criteria_json, approved_by, created_at_ms, updated_at_ms
            ) VALUES (?, ?, 1, ?, ?, ?, ?, ?, ?)
            """,
            (
                gid,
                project_id,
                user_request,
                dumps_json(list(constraints)),
                dumps_json(list(criteria)),
                approved_by,
                ms,
                ms,
            ),
        )
        return GoalRecord(
            id=gid,
            project_id=project_id,
            revision=1,
            user_request=user_request,
            constraints=constraints,
            criteria=criteria,
            approved_by=approved_by,
            created_at=ts,
            updated_at=ts,
        )

    async def get_goal(self, goal_id: str) -> GoalRecord | None:
        """Fetch a goal by ID."""
        row = await self._db.fetch_one("SELECT * FROM goals WHERE id = ?", (goal_id,))
        return None if row is None else decode_goal(row)

    async def create_run(
        self,
        tx: WriteTransaction,
        *,
        project_id: str,
        goal_id: str,
        base_sha: str,
        target_ref: str,
        approval_profile: ApprovalProfile,
        status: RunStatus = RunStatus.RUNNING,
        blocking_reasons: tuple[BlockingReason, ...] = (),
        policy_snapshot_id: str | None = None,
        definition_id: str | None = None,
        definition_version: int | None = None,
        plan_revision: int = 1,
        goal_revision: int = 1,
        policy_overrides: dict[str, object] | None = None,
        current_plan_hash: str | None = None,
        replan_count: int = 0,
        last_replan_at: datetime | None = None,
        stale_stall_count: int = 0,
        run_id: str | None = None,
        now: datetime | None = None,
    ) -> WorkflowRunRecord:
        """Create a workflow run record for P1 single-task, P2 DAG, or P3 planned execution."""
        rid = new_ulid("run") if run_id is None else run_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        overrides = {} if policy_overrides is None else dict(policy_overrides)
        last_replan_ms = None if last_replan_at is None else dt_to_ms(last_replan_at)
        await tx.execute(
            """
            INSERT INTO workflow_runs (
                id, project_id, goal_id, definition_id, definition_version, plan_revision,
                status, blocking_reasons_json, base_sha, target_ref, policy_snapshot_id,
                approval_profile, goal_revision, policy_overrides_json,
                current_plan_hash, replan_count, last_replan_at_ms, stale_stall_count,
                version, created_at_ms, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
            """,
            (
                rid,
                project_id,
                goal_id,
                definition_id,
                definition_version,
                plan_revision,
                status.value,
                dumps_json([r.value for r in blocking_reasons]),
                base_sha,
                target_ref,
                policy_snapshot_id,
                approval_profile.value,
                goal_revision,
                dumps_json(overrides),
                current_plan_hash,
                replan_count,
                last_replan_ms,
                stale_stall_count,
                ms,
                ms,
            ),
        )
        return WorkflowRunRecord(
            id=rid,
            project_id=project_id,
            goal_id=goal_id,
            definition_id=definition_id,
            definition_version=definition_version,
            plan_revision=plan_revision,
            status=status,
            blocking_reasons=blocking_reasons,
            base_sha=base_sha,
            target_ref=target_ref,
            policy_snapshot_id=policy_snapshot_id,
            approval_profile=approval_profile,
            version=1,
            created_at=ts,
            updated_at=ts,
            goal_revision=goal_revision,
            policy_overrides=overrides,
            current_plan_hash=current_plan_hash,
            replan_count=replan_count,
            last_replan_at=last_replan_at,
            stale_stall_count=stale_stall_count,
        )

    async def get_run(self, run_id: str) -> WorkflowRunRecord | None:
        """Fetch a workflow run by ID."""
        row = await self._db.fetch_one("SELECT * FROM workflow_runs WHERE id = ?", (run_id,))
        return None if row is None else decode_run(row)

    async def list_runs(
        self,
        *,
        project_id: str | None = None,
        status: RunStatus | None = None,
    ) -> list[WorkflowRunRecord]:
        """List workflow runs optionally filtered by project ID and/or status."""
        clauses: list[str] = []
        params: list[str] = []
        if project_id is not None:
            clauses.append("project_id = ?")
            params.append(project_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status.value)
        where_sql = f"WHERE {' AND '.join(clauses)} " if clauses else ""
        rows = await self._db.fetch_all(
            f"SELECT * FROM workflow_runs {where_sql}ORDER BY created_at_ms DESC",
            tuple(params),
        )
        return [decode_run(row) for row in rows]

    async def update_run_status(
        self,
        tx: WriteTransaction,
        run_id: str,
        *,
        expected_version: int,
        status: RunStatus,
        blocking_reasons: tuple[BlockingReason, ...] | None = None,
        now: datetime | None = None,
    ) -> WorkflowRunRecord:
        """Update run status and blocking reasons with optimistic version check."""
        row = await tx.fetch_one("SELECT * FROM workflow_runs WHERE id = ?", (run_id,))
        if row is None:
            raise NotFoundError(f"Workflow run '{run_id}' not found")
        current = decode_run(row)
        if current.version != expected_version:
            raise StaleVersionError(
                f"Workflow run '{run_id}' version mismatch",
                details={"currentVersion": current.version},
            )
        ts = datetime.now(UTC) if now is None else now
        next_reasons = current.blocking_reasons if blocking_reasons is None else blocking_reasons
        next_version = current.version + 1
        cursor = await tx.execute(
            """
            UPDATE workflow_runs
               SET status = ?, blocking_reasons_json = ?, version = ?, updated_at_ms = ?
             WHERE id = ? AND version = ?
            """,
            (
                status.value,
                dumps_json([r.value for r in next_reasons]),
                next_version,
                dt_to_ms(ts),
                run_id,
                expected_version,
            ),
        )
        if cursor.rowcount == 0:
            raise StaleVersionError(f"Workflow run '{run_id}' changed concurrently")
        return WorkflowRunRecord(
            id=current.id,
            project_id=current.project_id,
            goal_id=current.goal_id,
            definition_id=current.definition_id,
            definition_version=current.definition_version,
            plan_revision=current.plan_revision,
            status=status,
            blocking_reasons=next_reasons,
            base_sha=current.base_sha,
            target_ref=current.target_ref,
            policy_snapshot_id=current.policy_snapshot_id,
            approval_profile=current.approval_profile,
            version=next_version,
            created_at=current.created_at,
            updated_at=ts,
            goal_revision=current.goal_revision,
            policy_overrides=current.policy_overrides,
            current_plan_hash=current.current_plan_hash,
            replan_count=current.replan_count,
            last_replan_at=current.last_replan_at,
            stale_stall_count=current.stale_stall_count,
        )

    async def update_run_plan_state(
        self,
        tx: WriteTransaction,
        run_id: str,
        *,
        expected_version: int,
        definition_id: str | None = None,
        definition_version: int | None = None,
        plan_revision: int | None = None,
        current_plan_hash: str | None = None,
        policy_overrides: dict[str, object] | None = None,
        replan_count: int | None = None,
        last_replan_at: datetime | None = None,
        stale_stall_count: int | None = None,
        status: RunStatus | None = None,
        blocking_reasons: tuple[BlockingReason, ...] | None = None,
        now: datetime | None = None,
    ) -> WorkflowRunRecord:
        """Update run plan binding, replan counters, and optional status atomically."""
        row = await tx.fetch_one("SELECT * FROM workflow_runs WHERE id = ?", (run_id,))
        if row is None:
            raise NotFoundError(f"Workflow run '{run_id}' not found")
        current = decode_run(row)
        if current.version != expected_version:
            raise StaleVersionError(
                f"Workflow run '{run_id}' version mismatch",
                details={"currentVersion": current.version},
            )
        ts = datetime.now(UTC) if now is None else now
        next_def_id = current.definition_id if definition_id is None else definition_id
        next_def_ver = (
            current.definition_version if definition_version is None else definition_version
        )
        next_plan_rev = current.plan_revision if plan_revision is None else plan_revision
        next_plan_hash = (
            current.current_plan_hash if current_plan_hash is None else current_plan_hash
        )
        next_overrides = (
            current.policy_overrides if policy_overrides is None else dict(policy_overrides)
        )
        next_replan_cnt = current.replan_count if replan_count is None else replan_count
        next_last_replan = current.last_replan_at if last_replan_at is None else last_replan_at
        next_stall_cnt = (
            current.stale_stall_count if stale_stall_count is None else stale_stall_count
        )
        next_status = current.status if status is None else status
        next_reasons = current.blocking_reasons if blocking_reasons is None else blocking_reasons
        next_version = current.version + 1

        cursor = await tx.execute(
            """
            UPDATE workflow_runs
               SET definition_id = ?, definition_version = ?, plan_revision = ?,
                   current_plan_hash = ?, policy_overrides_json = ?,
                   replan_count = ?, last_replan_at_ms = ?, stale_stall_count = ?,
                   status = ?, blocking_reasons_json = ?, version = ?, updated_at_ms = ?
             WHERE id = ? AND version = ?
            """,
            (
                next_def_id,
                next_def_ver,
                next_plan_rev,
                next_plan_hash,
                dumps_json(next_overrides),
                next_replan_cnt,
                None if next_last_replan is None else dt_to_ms(next_last_replan),
                next_stall_cnt,
                next_status.value,
                dumps_json([r.value for r in next_reasons]),
                next_version,
                dt_to_ms(ts),
                run_id,
                expected_version,
            ),
        )
        if cursor.rowcount == 0:
            raise StaleVersionError(f"Workflow run '{run_id}' changed concurrently")
        return WorkflowRunRecord(
            id=current.id,
            project_id=current.project_id,
            goal_id=current.goal_id,
            definition_id=next_def_id,
            definition_version=next_def_ver,
            plan_revision=next_plan_rev,
            status=next_status,
            blocking_reasons=next_reasons,
            base_sha=current.base_sha,
            target_ref=current.target_ref,
            policy_snapshot_id=current.policy_snapshot_id,
            approval_profile=current.approval_profile,
            version=next_version,
            created_at=current.created_at,
            updated_at=ts,
            goal_revision=current.goal_revision,
            policy_overrides=next_overrides,
            current_plan_hash=next_plan_hash,
            replan_count=next_replan_cnt,
            last_replan_at=next_last_replan,
            stale_stall_count=next_stall_cnt,
        )
