"""Background Phase 2 post-turn pipeline (scope gate, candidate commit, gates, and auto-accept)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path

import structlog

from diacheirisi.core.policy import EffectivePolicy
from diacheirisi.core.state_machines import transition_attempt, transition_run, transition_task
from diacheirisi.gitops.git_cli import GitCli, GitCommandError
from diacheirisi.gitops.project_repo import canonicalize_path
from diacheirisi.gitops.worktree import WorktreeHandle, finalize_candidate_commit
from diacheirisi.schemas.domain import AgentResultContract, Project
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    AttemptState,
    BlockingReason,
    GateResult,
    GateType,
    IntegrationSnapshotState,
    RunStatus,
    Severity,
    TaskStatus,
    WorkspaceState,
)
from diacheirisi.schemas.errors import DiacheirisiError, WorkspaceQuarantinedError
from diacheirisi.schemas.events import EventScope
from diacheirisi.server.orchestrator.gate_service import GateService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.gates import GateRunRecord
from diacheirisi.store.repos.projects import ProjectRepository, WorkflowRunRecord
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.snapshots import SnapshotRepository
from diacheirisi.store.repos.tasks import AttemptRecord, TaskRecord, TaskRepository, WorkspaceRecord

_LOG = structlog.get_logger(__name__)


async def _repo_identity(git: GitCli, repo_path: Path) -> str:
    """Resolve canonical git-common-dir identity for WorktreeHandle verification."""
    canonical_repo = canonicalize_path(repo_path)
    res = await git.run(canonical_repo, ("rev-parse", "--git-common-dir"))
    raw = Path(res.stdout_text.strip())
    return str(canonicalize_path(raw if raw.is_absolute() else canonical_repo / raw))


async def _fail_to_retry_wait(
    *,
    db: Database,
    tasks_repo: TaskRepository,
    runtime_repo: RuntimeRepository,
    broker: EventBroker,
    task: TaskRecord,
    attempt: AttemptRecord,
    failure_code: str,
    blocking_reasons: tuple[BlockingReason, ...],
    allow_auto_retry: bool,
) -> None:
    """Move VALIDATING task + EXECUTION_ENDED attempt to RETRY_WAIT (or READY if auto-retry)."""
    now = datetime.now(UTC)
    async with db.write_tx() as tx:
        latest_att = await tasks_repo.get_attempt(attempt.id)
        if latest_att is not None and latest_att.state is AttemptState.EXECUTION_ENDED:
            next_att = transition_attempt(latest_att.state, AttemptState.FAILED)
            await tasks_repo.update_attempt_state(
                tx, latest_att.id, state=next_att, failure_code=failure_code, now=now
            )
        await runtime_repo.release_thread_binding(tx, attempt.id, released_at=now)

        latest_task = await tasks_repo.get_task(task.id)
        if latest_task is None or latest_task.status is not TaskStatus.VALIDATING:
            return
        retry_status = transition_task(latest_task.status, TaskStatus.RETRY_WAIT)
        updated_task = await tasks_repo.update_task_status(
            tx,
            latest_task.id,
            expected_version=latest_task.version,
            status=retry_status,
            blocking_reasons=blocking_reasons,
            last_error_code=failure_code,
            now=now,
        )
        if allow_auto_retry and attempt.attempt_no < latest_task.contract.budget.max_attempts:
            ready_status = transition_task(updated_task.status, TaskStatus.READY)
            await tasks_repo.update_task_status(
                tx,
                updated_task.id,
                expected_version=updated_task.version,
                status=ready_status,
                blocking_reasons=(),
                now=now,
            )
        env = await broker.emit_in_tx(
            tx,
            event_type="task.validation.failed",
            source="orchestrator.gate",
            scope=EventScope(
                project_id=task.project_id,
                run_id=task.run_id,
                task_id=task.id,
                attempt_id=attempt.id,
            ),
            payload={"failureCode": failure_code, "autoRetried": allow_auto_retry},
            severity=Severity.WARNING,
        )
    if env is not None:
        broker.publish_envelope(env)


async def maybe_complete_pausing_run(
    *,
    db: Database,
    projects_repo: ProjectRepository,
    tasks_repo: TaskRepository,
    broker: EventBroker,
    run_id: str,
) -> None:
    """Transition a PAUSING run to PAUSED when zero active attempts remain."""
    run = await projects_repo.get_run(run_id)
    if run is None or run.status is not RunStatus.PAUSING:
        return
    tasks = await tasks_repo.list_tasks(run_id=run_id)
    for task in tasks:
        if await tasks_repo.get_active_attempt_for_task(task.id) is not None:
            return
    now = datetime.now(UTC)
    async with db.write_tx() as tx:
        latest_run = await projects_repo.get_run(run_id)
        if latest_run is None or latest_run.status is not RunStatus.PAUSING:
            return
        paused_status = transition_run(latest_run.status, RunStatus.PAUSED)
        await projects_repo.update_run_status(
            tx,
            latest_run.id,
            expected_version=latest_run.version,
            status=paused_status,
            blocking_reasons=(BlockingReason.PAUSED,),
            now=now,
        )
        env = await broker.emit_in_tx(
            tx,
            event_type="run.paused",
            source="orchestrator.run",
            scope=EventScope(project_id=latest_run.project_id, run_id=latest_run.id),
            payload={"runId": latest_run.id},
            severity=Severity.INFO,
        )
    if env is not None:
        broker.publish_envelope(env)


async def _maybe_advance_run_awaiting_acceptance(
    *,
    db: Database,
    projects_repo: ProjectRepository,
    tasks_repo: TaskRepository,
    broker: EventBroker,
    run_id: str,
) -> None:
    """Transition a RUNNING DAG run to AWAITING_ACCEPTANCE when every task has settled."""
    run = await projects_repo.get_run(run_id)
    if run is None or run.definition_id is None or run.status is not RunStatus.RUNNING:
        return
    tasks = await tasks_repo.list_tasks(run_id=run_id)
    if not tasks:
        return
    if not all(t.status in {TaskStatus.COMPLETED, TaskStatus.SKIPPED} for t in tasks):
        return
    now = datetime.now(UTC)
    async with db.write_tx() as tx:
        latest_run = await projects_repo.get_run(run_id)
        if latest_run is None or latest_run.status is not RunStatus.RUNNING:
            return
        next_status = transition_run(latest_run.status, RunStatus.AWAITING_ACCEPTANCE)
        await projects_repo.update_run_status(
            tx,
            latest_run.id,
            expected_version=latest_run.version,
            status=next_status,
            blocking_reasons=(),
            now=now,
        )
        env = await broker.emit_in_tx(
            tx,
            event_type="run.awaiting_acceptance",
            source="orchestrator.run",
            scope=EventScope(project_id=latest_run.project_id, run_id=latest_run.id),
            payload={"runId": latest_run.id},
            severity=Severity.INFO,
        )
    if env is not None:
        broker.publish_envelope(env)


async def run_p2_post_turn(
    *,
    db: Database,
    projects_repo: ProjectRepository,
    tasks_repo: TaskRepository,
    runtime_repo: RuntimeRepository,
    audit_repo: AuditRepository,
    broker: EventBroker,
    git: GitCli,
    gate_service: GateService,
    worktrees_root: Path,
    policy_getter: Callable[[Project, WorkflowRunRecord, TaskRecord], EffectivePolicy],
    scheduler_wakeup_cb: Callable[[], None] | None,
    task_id: str,
    attempt_id: str,
    agent_contract: AgentResultContract | None,
    contract_error: str | None,
    snapshots_repo: SnapshotRepository | None = None,
    extract_messages_cb: Callable[
        [TaskRecord, AttemptRecord, AgentResultContract], Awaitable[object]
    ]
    | None = None,
    invalidate_downstream_cb: Callable[
        [str, Sequence[str], Sequence[str], str, str | None], Awaitable[object]
    ]
    | None = None,
) -> None:
    """Execute P2 post-turn scope check, commit, gates, message extraction, and invalidation."""
    try:
        task = await tasks_repo.get_task(task_id)
        attempt = await tasks_repo.get_attempt(attempt_id)
        if task is None or attempt is None:
            return
        run = await projects_repo.get_run(task.run_id)
        project = await projects_repo.get_project(task.project_id)
        if run is None or project is None or run.definition_id is None:
            return
        if (
            task.status is not TaskStatus.VALIDATING
            or attempt.state is not AttemptState.EXECUTION_ENDED
        ):
            return

        if agent_contract is not None and extract_messages_cb is not None:
            await extract_messages_cb(task, attempt, agent_contract)

        policy = policy_getter(project, run, task)
        ws: WorkspaceRecord | None = (
            None
            if attempt.workspace_id is None
            else await tasks_repo.get_workspace(attempt.workspace_id)
        )
        if ws is None:
            await _fail_to_retry_wait(
                db=db,
                tasks_repo=tasks_repo,
                runtime_repo=runtime_repo,
                broker=broker,
                task=task,
                attempt=attempt,
                failure_code="WORKSPACE_MISSING",
                blocking_reasons=(BlockingReason.MANUAL_ACTION,),
                allow_auto_retry=False,
            )
            return

        scope_gate_run, scope_passed = await gate_service.run_scope_gate_for_attempt(
            task, attempt, policy=policy, actor="system:post_turn"
        )
        if not scope_passed:
            await _fail_to_retry_wait(
                db=db,
                tasks_repo=tasks_repo,
                runtime_repo=runtime_repo,
                broker=broker,
                task=task,
                attempt=attempt,
                failure_code="SCOPE_VIOLATION",
                blocking_reasons=(BlockingReason.SCOPE_CONFLICT,),
                allow_auto_retry=False,
            )
            await maybe_complete_pausing_run(
                db=db,
                projects_repo=projects_repo,
                tasks_repo=tasks_repo,
                broker=broker,
                run_id=task.run_id,
            )
            return

        # P2-SPEC-04: commit verified worktree changes only after scope_gate succeeds.
        try:
            repo_id = await _repo_identity(git, Path(project.canonical_root))
            handle = WorktreeHandle(
                workspace_id=ws.id,
                repo_identity=repo_id,
                worktree_path=ws.canonical_path,
                branch_ref=ws.branch_ref,
                base_sha=ws.base_sha,
                owner_attempt_id=attempt.id,
            )
            commit_res = await finalize_candidate_commit(
                git,
                repo_path=Path(project.canonical_root),
                worktrees_root=worktrees_root,
                handle=handle,
                commit_message=(
                    f"diacheirisi: candidate for {task.logical_key or task.id} "
                    f"attempt {attempt.attempt_no}"
                ),
                expected_head_sha=ws.expected_head_sha,
            )
            async with db.write_tx() as tx:
                ws = await tasks_repo.update_workspace_state(
                    tx,
                    ws.id,
                    state=WorkspaceState.CANDIDATE,
                    candidate_sha=commit_res.head_sha,
                    expected_head_sha=commit_res.head_sha,
                )
        except (WorkspaceQuarantinedError, GitCommandError, DiacheirisiError) as exc:
            _LOG.warning("p2.post_turn.commit_failed", task_id=task.id, error=str(exc))
            async with db.write_tx() as tx:
                await tasks_repo.update_workspace_state(
                    tx, ws.id, state=WorkspaceState.QUARANTINED, external_modified=True
                )
                latest_att = await tasks_repo.get_attempt(attempt.id)
                if latest_att is not None and latest_att.state is AttemptState.EXECUTION_ENDED:
                    q_state = transition_attempt(latest_att.state, AttemptState.QUARANTINED)
                    await tasks_repo.update_attempt_state(
                        tx, latest_att.id, state=q_state, failure_code="WORKSPACE_QUARANTINED"
                    )
            await _fail_to_retry_wait(
                db=db,
                tasks_repo=tasks_repo,
                runtime_repo=runtime_repo,
                broker=broker,
                task=task,
                attempt=attempt,
                failure_code="WORKSPACE_QUARANTINED",
                blocking_reasons=(BlockingReason.SCOPE_CONFLICT,),
                allow_auto_retry=False,
            )
            await maybe_complete_pausing_run(
                db=db,
                projects_repo=projects_repo,
                tasks_repo=tasks_repo,
                broker=broker,
                run_id=task.run_id,
            )
            return

        candidate_sha = ws.candidate_sha or ws.base_sha
        # Re-run scope gate against committed SHA if commit moved HEAD past scope_gate_run.
        effective_scope_gate = (
            scope_gate_run if scope_gate_run.candidate_sha == candidate_sha else None
        )
        gate_runs: list[GateRunRecord] = await gate_service.evaluate_task_gates(
            task,
            attempt,
            project=project,
            candidate_sha=candidate_sha,
            base_sha=ws.base_sha,
            worktree_path=Path(ws.canonical_path),
            policy=policy,
            agent_contract=agent_contract,
            contract_error=contract_error,
            scope_gate_run=effective_scope_gate,
        )

        # AC-27 / AC-60: propagate STALE if upstream task re-ran or prior outputs were consumed.
        if invalidate_downstream_cb is not None:
            prior_consumed = attempt.attempt_no > 1
            if not prior_consumed and snapshots_repo is not None:
                snaps = await snapshots_repo.list_snapshots_for_run(run.id)
                prior_consumed = any(
                    task.id in s.upstream_task_ids
                    and s.state != IntegrationSnapshotState.STALE.value
                    for s in snaps
                )
            if not prior_consumed:
                dep_row = await db.fetch_one(
                    """
                    SELECT 1 FROM artifact_dependencies ad
                     JOIN artifacts a ON a.id = ad.artifact_id
                     WHERE ad.run_id = ? AND a.producer_ref = ?
                     LIMIT 1
                    """,
                    (run.id, task.id),
                )
                prior_consumed = dep_row is not None
            if prior_consumed:
                art_rows = await db.fetch_all(
                    "SELECT id FROM artifacts WHERE producer_ref = ?",
                    (task.id,),
                )
                art_ids = tuple(str(r["id"]) for r in art_rows)
                await invalidate_downstream_cb(
                    run.id,
                    (task.id,),
                    art_ids,
                    f"upstream_task_{task.id}_updated",
                    attempt.id,
                )

        failed = [
            g
            for g in gate_runs
            if g.result in {GateResult.FAIL.value, GateResult.ERROR.value, GateResult.UNKNOWN.value}
        ]
        if failed:
            has_error_or_unknown = any(
                g.result in {GateResult.ERROR.value, GateResult.UNKNOWN.value} for g in failed
            )
            has_error = any(g.result == GateResult.ERROR.value for g in failed)
            reasons = (BlockingReason.MANUAL_ACTION,) if has_error_or_unknown else ()
            auto_retry = (
                policy.approval_profile is ApprovalProfile.BALANCED
                and not has_error_or_unknown
                and attempt.attempt_no < task.contract.budget.max_attempts
            )
            failure_code = (
                "GATE_ERROR"
                if has_error
                else ("GATE_UNKNOWN" if has_error_or_unknown else "GATE_FAILED")
            )
            await _fail_to_retry_wait(
                db=db,
                tasks_repo=tasks_repo,
                runtime_repo=runtime_repo,
                broker=broker,
                task=task,
                attempt=attempt,
                failure_code=failure_code,
                blocking_reasons=reasons,
                allow_auto_retry=auto_retry,
            )
            await maybe_complete_pausing_run(
                db=db,
                projects_repo=projects_repo,
                tasks_repo=tasks_repo,
                broker=broker,
                run_id=task.run_id,
            )
            if scheduler_wakeup_cb is not None:
                scheduler_wakeup_cb()
            return

        now = datetime.now(UTC)
        auto_accept = (
            policy.approval_profile is ApprovalProfile.BALANCED
            and GateType.HUMAN_ACCEPTANCE.value not in task.contract.gates
        )
        async with db.write_tx() as tx:
            latest_task = await tasks_repo.get_task(task.id)
            latest_att = await tasks_repo.get_attempt(attempt.id)
            if (
                latest_task is None
                or latest_att is None
                or latest_task.status is not TaskStatus.VALIDATING
                or latest_att.state is not AttemptState.EXECUTION_ENDED
            ):
                return
            att_val = transition_attempt(latest_att.state, AttemptState.VALIDATED)
            latest_att = await tasks_repo.update_attempt_state(
                tx, latest_att.id, state=att_val, now=now
            )
            t_rev = transition_task(latest_task.status, TaskStatus.REVIEWING)
            latest_task = await tasks_repo.update_task_status(
                tx, latest_task.id, expected_version=latest_task.version, status=t_rev, now=now
            )
            t_await = transition_task(latest_task.status, TaskStatus.AWAITING_ACCEPTANCE)
            latest_task = await tasks_repo.update_task_status(
                tx,
                latest_task.id,
                expected_version=latest_task.version,
                status=t_await,
                blocking_reasons=() if auto_accept else (BlockingReason.MANUAL_ACTION,),
                now=now,
            )
            if auto_accept:
                att_acc = transition_attempt(latest_att.state, AttemptState.ACCEPTED)
                await tasks_repo.update_attempt_state(tx, latest_att.id, state=att_acc, now=now)
                t_done = transition_task(latest_task.status, TaskStatus.COMPLETED)
                await tasks_repo.update_task_status(
                    tx,
                    latest_task.id,
                    expected_version=latest_task.version,
                    status=t_done,
                    blocking_reasons=(),
                    clear_last_error=True,
                    now=now,
                )
                await audit_repo.append(
                    tx,
                    actor="system:policy",
                    action="task.auto_accepted",
                    target=latest_task.id,
                    reason="Balanced policy auto-accepted task after all gates passed",
                )
            env = await broker.emit_in_tx(
                tx,
                event_type="task.completed" if auto_accept else "task.awaiting_acceptance",
                source="orchestrator.gate",
                scope=EventScope(
                    project_id=task.project_id,
                    run_id=task.run_id,
                    task_id=task.id,
                    attempt_id=attempt.id,
                ),
                payload={"autoAccepted": auto_accept, "candidateSha": candidate_sha},
                severity=Severity.INFO,
            )
        if env is not None:
            broker.publish_envelope(env)

        await _maybe_advance_run_awaiting_acceptance(
            db=db,
            projects_repo=projects_repo,
            tasks_repo=tasks_repo,
            broker=broker,
            run_id=task.run_id,
        )
        await maybe_complete_pausing_run(
            db=db,
            projects_repo=projects_repo,
            tasks_repo=tasks_repo,
            broker=broker,
            run_id=task.run_id,
        )
        if scheduler_wakeup_cb is not None:
            scheduler_wakeup_cb()
    except DiacheirisiError as exc:
        _LOG.warning("p2.post_turn.error", task_id=task_id, code=exc.code, error=exc.message)
