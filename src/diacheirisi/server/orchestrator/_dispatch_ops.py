"""Task dispatch coordinator with lease fencing, worktree allocation, and compensating cleanup."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

from diacheirisi.codex_adapter.protocol import CodingRuntimeAdapter, ThreadSpec, TurnInput
from diacheirisi.core.policy import EffectivePolicy, evaluate_action
from diacheirisi.core.redaction import redact_text
from diacheirisi.core.state_machines import transition_attempt, transition_task
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.snapshot import capture_worktree_snapshot
from diacheirisi.gitops.worktree import WorktreeHandle, create_worktree, remove_worktree
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.domain import CommandIntent, Project, RuntimeCapabilities
from diacheirisi.schemas.enums import (
    AttemptState,
    BlockingReason,
    CapabilityState,
    CommandState,
    DispatchState,
    IntegrationSnapshotState,
    PolicyDecisionKind,
    TaskStatus,
    TrustStatus,
    TurnStatus,
    WorkspaceMode,
    WorkspaceState,
)
from diacheirisi.schemas.errors import (
    BudgetExceededError,
    DiacheirisiError,
    NotFoundError,
    PolicyDeniedError,
    SetupRequiredError,
    StaleVersionError,
    StateConflictError,
    UnknownOutcomeError,
    UnsupportedCapabilityError,
)
from diacheirisi.schemas.events import EventScope
from diacheirisi.schemas.handoff import HandoffBundlePayload
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.orchestrator._prompt_template import (
    build_input_envelope,
    render_prompt_text,
)
from diacheirisi.server.orchestrator.budget_service import BudgetService
from diacheirisi.server.orchestrator.lease_service import LeaseService
from diacheirisi.server.orchestrator.snapshot_service import (
    collect_code_upstream_tasks,
    compute_upstream_inputs_for_tasks,
)
from diacheirisi.server.orchestrator.usage_service import UsageService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.journal import CommandJournal
from diacheirisi.store.repos.handoffs import HandoffRepository
from diacheirisi.store.repos.projects import ProjectRepository, WorkflowRunRecord
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.snapshots import SnapshotRepository
from diacheirisi.store.repos.tasks import AttemptRecord, TaskRecord, TaskRepository
from diacheirisi.store.repos.workflows import WorkflowRepository


def _format_handoff_summary(payload: HandoffBundlePayload) -> str:
    """Format a redacted HandoffBundlePayload into prompt context for the new attempt."""
    lines = [
        f"baseSha: {payload.base_sha}",
        f"candidateSha: {payload.candidate_sha or '(none)'}",
        f"latestError: {payload.latest_error or '(none)'}",
        (
            "remainingBudget: "
            f"attempts={payload.remaining_budget.attempts_remaining}, "
            f"turns={payload.remaining_budget.turns_remaining}, "
            f"wallTimeSeconds={payload.remaining_budget.wall_time_remaining_seconds}, "
            f"tokens={payload.remaining_budget.tokens_remaining}"
        ),
    ]
    if payload.open_blockers:
        lines.append("openBlockers: " + "; ".join(payload.open_blockers))
    if payload.open_questions:
        lines.append("openQuestions: " + "; ".join(payload.open_questions))
    if payload.handoff_notes:
        lines.append(f"handoffNotes: {payload.handoff_notes}")
    return redact_text("\n".join(lines))


class DispatchCoordinator:
    """Coordinates fenced task dispatch: worktree allocation, thread binding, and turn/start."""

    def __init__(
        self,
        *,
        config: DiacheirisiConfig,
        db: Database,
        journal: CommandJournal,
        projects_repo: ProjectRepository,
        tasks_repo: TaskRepository,
        runtime_repo: RuntimeRepository,
        audit_repo: AuditRepository,
        broker: EventBroker,
        usage_service: UsageService,
        git: GitCli,
        worktrees_root: Path,
        turn_sync_lock: asyncio.Lock,
        adapter_getter: Callable[[], CodingRuntimeAdapter | None],
        capabilities_getter: Callable[[], RuntimeCapabilities | None],
        runtime_host_id_getter: Callable[[], str | None],
        account_scope_getter: Callable[[], str],
        policy_getter: Callable[[Project, TaskRecord], EffectivePolicy],
        start_watchdog_cb: Callable[[str, int], None],
        register_thread_task_cb: Callable[[str, str], None],
        lease_service: LeaseService | None = None,
        budget_service: BudgetService | None = None,
        workflows_repo: WorkflowRepository | None = None,
        snapshots_repo: SnapshotRepository | None = None,
        handoffs_repo: HandoffRepository | None = None,
        on_rpc_error_cb: Callable[[Exception], Awaitable[bool]] | None = None,
    ) -> None:
        """Initialize dispatch coordinator with store, GitOps, usage, lease, and adapter hooks."""
        self._config = config
        self._db = db
        self._journal = journal
        self._projects_repo = projects_repo
        self._tasks_repo = tasks_repo
        self._runtime_repo = runtime_repo
        self._audit_repo = audit_repo
        self._broker = broker
        self._usage_service = usage_service
        self._git = git
        self._worktrees_root = worktrees_root
        self._turn_sync_lock = turn_sync_lock
        self._adapter_getter = adapter_getter
        self._capabilities_getter = capabilities_getter
        self._runtime_host_id_getter = runtime_host_id_getter
        self._account_scope_getter = account_scope_getter
        self._policy_getter = policy_getter
        self._start_watchdog_cb = start_watchdog_cb
        self._register_thread_task_cb = register_thread_task_cb
        self._lease_service = lease_service
        self._budget_service = budget_service
        self._workflows_repo = workflows_repo
        self._snapshots_repo = snapshots_repo
        self._handoffs_repo = handoffs_repo
        self._on_rpc_error_cb = on_rpc_error_cb

    def bind_p2_services(
        self,
        *,
        lease_service: LeaseService,
        budget_service: BudgetService,
    ) -> None:
        """Bind P2 lease and budget services after context wiring."""
        self._lease_service = lease_service
        self._budget_service = budget_service

    def bind_p3_services(
        self,
        *,
        workflows_repo: WorkflowRepository,
        snapshots_repo: SnapshotRepository,
        handoffs_repo: HandoffRepository,
    ) -> None:
        """Bind P3 workflow, snapshot, and handoff repositories after context wiring."""
        self._workflows_repo = workflows_repo
        self._snapshots_repo = snapshots_repo
        self._handoffs_repo = handoffs_repo

    def update_config(self, config: DiacheirisiConfig) -> None:
        """Update coordinator configuration reference after hot-reload."""
        self._config = config

    def is_runtime_sandbox_supported(self) -> bool:
        """Return True ONLY when runtime reports command/exec and thread/start supported (AC-20)."""
        caps = self._capabilities_getter()
        if caps is None:
            return False
        thread_entry = caps.entries.get("thread/start")
        cmd_entry = caps.entries.get("command/exec")
        thread_ok = thread_entry is not None and thread_entry.state in {
            CapabilityState.SUPPORTED,
            CapabilityState.RESTRICTED,
        }
        cmd_ok = cmd_entry is not None and cmd_entry.state is CapabilityState.SUPPORTED
        return thread_ok and cmd_ok

    async def dispatch_task(
        self,
        task_id: str,
        *,
        expected_version: int,
        actor: str,
        idempotency_key: str,
        emergency_stop_active: bool,
        admission_halted_reason: str | None,
        setup_reason: str | None,
    ) -> AttemptRecord:
        """Reserve a P1/manual task attempt with lease and invoke fenced dispatch."""
        if admission_halted_reason is not None:
            raise StateConflictError(f"Admission halted: {admission_halted_reason}")
        if self._broker.collector_overloaded:
            raise StateConflictError("Event collector overloaded; admission paused")

        adapter = self._adapter_getter()
        host_id = self._runtime_host_id_getter()
        if adapter is None or host_id is None:
            raise SetupRequiredError(setup_reason or "Codex runtime is not connected")
        health = await adapter.health()
        if not health.healthy:
            if health.status == "degraded":
                raise UnsupportedCapabilityError(
                    health.reason or "Codex runtime schema unsupported"
                )
            raise SetupRequiredError(health.reason or "Codex runtime unavailable")

        task = await self._tasks_repo.get_task(task_id)
        if task is None:
            raise NotFoundError(f"Task '{task_id}' not found")
        if task.version != expected_version:
            raise StaleVersionError(
                f"Task '{task_id}' version mismatch", details={"currentVersion": task.version}
            )
        project = await self._projects_repo.get_project(task.project_id)
        run = await self._projects_repo.get_run(task.run_id)
        if project is None or run is None:
            raise NotFoundError(f"Project or run missing for task '{task_id}'")
        if project.trust_status is not TrustStatus.TRUSTED:
            raise PolicyDeniedError(
                "Project must be explicitly trusted before dispatching agents",
                details={"projectId": project.id, "trustStatus": project.trust_status.value},
            )

        policy = self._policy_getter(project, task)
        requires_write = task.contract.scope.workspace_mode is WorkspaceMode.ISOLATED_WRITE
        eval_res = evaluate_action(
            policy,
            "dispatch_task",
            emergency_stop_active=emergency_stop_active,
            requires_write=requires_write,
            runtime_sandbox_supported=self.is_runtime_sandbox_supported(),
        )
        if eval_res.decision is PolicyDecisionKind.UNSUPPORTED:
            raise UnsupportedCapabilityError(
                eval_res.reason, details={"rules": list(eval_res.matched_rules)}
            )
        if eval_res.decision is PolicyDecisionKind.DENY:
            raise PolicyDeniedError(
                eval_res.reason, details={"rules": list(eval_res.matched_rules)}
            )

        prior_attempts = await self._tasks_repo.list_attempts_for_task(task.id)
        if len(prior_attempts) >= task.contract.budget.max_attempts:
            raise BudgetExceededError(
                f"Task '{task.id}' exhausted maxAttempts ({task.contract.budget.max_attempts})"
            )
        attempt_no = len(prior_attempts) + 1

        # AC-60: resolve condition='code' snapshot base_sha on manual dispatch / retry as well.
        effective_base_sha = run.base_sha
        if self._workflows_repo is not None and self._snapshots_repo is not None:
            run_tasks = await self._tasks_repo.list_tasks(run_id=run.id)
            all_deps = await self._workflows_repo.list_task_dependencies(run.id)
            has_code, upstream_tasks, all_code_ok = collect_code_upstream_tasks(
                task, {t.id: t for t in run_tasks}, all_deps
            )
            if has_code:
                if not all_code_ok:
                    raise StateConflictError(
                        f"Task '{task.id}' requires completed code predecessors before dispatch",
                        details={"blockingReason": BlockingReason.DEPENDENCY.value},
                    )
                up_hash, _inputs, _map = await compute_upstream_inputs_for_tasks(
                    run_base_sha=run.base_sha,
                    upstream_tasks=upstream_tasks,
                    tasks_repo=self._tasks_repo,
                )
                snap = await self._snapshots_repo.find_reusable_snapshot(run.id, up_hash)
                if (
                    snap is None
                    or snap.state != IntegrationSnapshotState.READY.value
                    or snap.snapshot_sha is None
                ):
                    reason_code = (
                        BlockingReason.INTEGRATION_CONFLICT.value
                        if (
                            snap is not None
                            and snap.state == IntegrationSnapshotState.CONFLICT.value
                        )
                        else BlockingReason.SNAPSHOT_PENDING.value
                    )
                    raise StateConflictError(
                        f"Task '{task.id}' requires a READY integration snapshot before dispatch",
                        details={"blockingReason": reason_code},
                    )
                effective_base_sha = snap.snapshot_sha

        handoff_bundle_id: str | None = None
        inherited_budget_tokens: int | None = None
        effective_wall_seconds = task.contract.budget.max_wall_time_seconds
        if self._handoffs_repo is not None:
            handoffs = await self._handoffs_repo.list_handoffs_for_task(task.id)
            unbound = next((h for h in reversed(handoffs) if h.to_attempt_id is None), None)
            if unbound is not None:
                payload = HandoffBundlePayload.model_validate_json(unbound.bundle_json)
                handoff_bundle_id = unbound.id
                inherited_budget_tokens = payload.remaining_budget.tokens_remaining
                effective_wall_seconds = payload.remaining_budget.wall_time_remaining_seconds
                if effective_wall_seconds <= 0:
                    raise BudgetExceededError("Task handoff has no remaining wall-time budget")

        now = datetime.now(UTC)
        op_id = new_ulid("op")
        attempt_id = new_ulid("att")
        deadline_at = now + timedelta(seconds=effective_wall_seconds)
        intent_hash = hashlib.sha256(f"{task.id}:{task.version}:{attempt_no}".encode()).hexdigest()

        lease_id: str | None = None
        lease_gen = 1
        async with self._db.write_tx() as tx:
            current_task = task
            if current_task.status is TaskStatus.RETRY_WAIT:
                ready_state = transition_task(current_task.status, TaskStatus.READY)
                current_task = await self._tasks_repo.update_task_status(
                    tx,
                    current_task.id,
                    expected_version=current_task.version,
                    status=ready_state,
                    now=now,
                )
            reserved_state = transition_task(current_task.status, TaskStatus.RESERVED)
            current_task = await self._tasks_repo.update_task_status(
                tx,
                current_task.id,
                expected_version=current_task.version,
                status=reserved_state,
                now=now,
            )
            if self._lease_service is not None:
                lease = await self._lease_service.acquire_attempt_lease(
                    tx,
                    task_id=current_task.id,
                    attempt_id=attempt_id,
                    now=now,
                )
                lease_id = lease.id
                lease_gen = lease.generation
            if self._budget_service is not None:
                await self._budget_service.reserve_task_slot(
                    tx,
                    project_id=project.id,
                    run_id=run.id,
                    task_id=current_task.id,
                    now=now,
                )
            agent = await self._tasks_repo.create_agent(
                tx,
                project_id=project.id,
                profile_id=task.profile_id,
                logical_name=f"worker-{task.id[-6:]}",
                state="ACTIVE",
                now=now,
            )
            attempt = await self._tasks_repo.create_attempt(
                tx,
                attempt_id=attempt_id,
                task_id=task.id,
                agent_id=agent.id,
                attempt_no=attempt_no,
                base_sha=effective_base_sha,
                lease_generation=lease_gen,
                deadline_at=deadline_at,
                handoff_bundle_id=handoff_bundle_id,
                inherited_budget_tokens=inherited_budget_tokens,
                now=now,
            )
            if handoff_bundle_id is not None and self._handoffs_repo is not None:
                await self._handoffs_repo.bind_target_attempt(
                    tx,
                    handoff_bundle_id,
                    to_attempt_id=attempt.id,
                    to_agent_id=agent.id,
                )
            await self._journal.record_intent(
                tx,
                CommandIntent(
                    operation_id=op_id,
                    idempotency_key=idempotency_key,
                    actor=actor,
                    target=attempt.id,
                    target_generation=health.connection_generation,
                    expected_version=current_task.version,
                    intent_hash=intent_hash,
                    state=CommandState.PENDING,
                    created_at=now,
                    updated_at=now,
                ),
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="task.dispatch",
                target=task.id,
                reason=f"Dispatching attempt {attempt_no}",
                operation_id=op_id,
                created_at=now,
            )

        return await self.dispatch_reserved_attempt(
            attempt.id,
            op_id=op_id,
            lease_id=lease_id,
            lease_generation=lease_gen,
            setup_reason=setup_reason,
        )

    async def dispatch_reserved_attempt(
        self,
        attempt_id: str,
        *,
        op_id: str,
        lease_id: str | None,
        lease_generation: int,
        setup_reason: str | None = None,
    ) -> AttemptRecord:
        """Allocate worktree, bind thread, and start Codex turn for a reserved attempt."""
        attempt = await self._tasks_repo.get_attempt(attempt_id)
        if attempt is None:
            raise NotFoundError(f"Attempt '{attempt_id}' not found")
        current_task = await self._tasks_repo.get_task(attempt.task_id)
        if current_task is None:
            raise NotFoundError(f"Task '{attempt.task_id}' not found")
        project = await self._projects_repo.get_project(current_task.project_id)
        run: WorkflowRunRecord | None = await self._projects_repo.get_run(current_task.run_id)
        if project is None or run is None:
            raise NotFoundError(f"Project or run missing for task '{current_task.id}'")

        adapter = self._adapter_getter()
        host_id = self._runtime_host_id_getter()
        if adapter is None or host_id is None:
            await self._compensate_pre_turn_failure(
                current_task,
                attempt,
                op_id=op_id,
                lease_id=lease_id,
                lease_generation=lease_generation,
                reason=setup_reason or "Codex runtime is not connected",
            )
            raise SetupRequiredError(setup_reason or "Codex runtime is not connected")
        health = await adapter.health()
        if not health.healthy:
            await self._compensate_pre_turn_failure(
                current_task,
                attempt,
                op_id=op_id,
                lease_id=lease_id,
                lease_generation=lease_generation,
                reason=health.reason or "Codex runtime unavailable",
            )
            if health.status == "degraded":
                raise UnsupportedCapabilityError(
                    health.reason or "Codex runtime schema unsupported"
                )
            raise SetupRequiredError(health.reason or "Codex runtime unavailable")

        requires_write = current_task.contract.scope.workspace_mode is WorkspaceMode.ISOLATED_WRITE
        effective_wall_seconds = current_task.contract.budget.max_wall_time_seconds
        handoff_summary: str | None = None
        ws_id = new_ulid("ws")
        handle: WorktreeHandle | None = None
        try:
            if attempt.handoff_bundle_id is not None and self._handoffs_repo is not None:
                handoff_rec = await self._handoffs_repo.get_handoff(attempt.handoff_bundle_id)
                if handoff_rec is not None:
                    bundle_payload = HandoffBundlePayload.model_validate_json(
                        handoff_rec.bundle_json
                    )
                    handoff_summary = _format_handoff_summary(bundle_payload)
                    effective_wall_seconds = (
                        bundle_payload.remaining_budget.wall_time_remaining_seconds
                    )
                    if effective_wall_seconds <= 0:
                        raise BudgetExceededError("Task handoff has no remaining wall-time budget")
            if lease_id is not None and self._lease_service is not None:
                await self._lease_service.assert_active_lease(lease_id, lease_generation)
            handle = await create_worktree(
                self._git,
                repo_path=Path(project.canonical_root),
                worktrees_root=self._worktrees_root,
                workspace_id=ws_id,
                run_id=run.id,
                task_id=current_task.id,
                attempt_no=attempt.attempt_no,
                owner_attempt_id=attempt.id,
                base_sha=attempt.base_sha,
                branch_prefix=self._config.workspace.branch_prefix,
            )
            await capture_worktree_snapshot(
                self._git, Path(handle.worktree_path), baseline_sha=handle.base_sha
            )
            async with self._db.write_tx() as tx:
                await self._tasks_repo.create_workspace(
                    tx,
                    workspace_id=ws_id,
                    project_id=project.id,
                    owner_attempt_id=attempt.id,
                    owner_run_id=run.id,
                    kind="writer" if requires_write else "readonly",
                    canonical_path=handle.worktree_path,
                    branch_ref=handle.branch_ref,
                    base_sha=handle.base_sha,
                    state=WorkspaceState.IN_USE,
                    expected_head_sha=handle.base_sha,
                )
                disp_state = transition_attempt(attempt.state, AttemptState.DISPATCHING)
                attempt = await self._tasks_repo.update_attempt_state(
                    tx, attempt.id, state=disp_state, workspace_id=ws_id
                )
                await self._journal.transition_state(tx, op_id, CommandState.IN_FLIGHT)
        except Exception as exc:
            if handle is not None and await self._tasks_repo.get_workspace(ws_id) is None:
                with contextlib.suppress(Exception):
                    await remove_worktree(
                        self._git,
                        repo_path=Path(project.canonical_root),
                        worktrees_root=self._worktrees_root,
                        handle=handle,
                        force=True,
                        delete_branch=True,
                    )
            await self._compensate_pre_turn_failure(
                current_task,
                attempt,
                op_id=op_id,
                lease_id=lease_id,
                lease_generation=lease_generation,
                reason=f"dispatch prep failed: {exc}",
            )
            raise

        sandbox_mode = "workspace-write" if requires_write else "read-only"
        try:
            if lease_id is not None and self._lease_service is not None:
                await self._lease_service.assert_active_lease(lease_id, lease_generation)
            thread_ref = await adapter.start_thread(
                ThreadSpec(
                    cwd=handle.worktree_path,
                    sandbox=sandbox_mode,
                    approval_policy="untrusted",
                    approvals_reviewer="user",
                    native_delegation_allowed=current_task.contract.native_delegation.allowed,
                )
            )
        except (UnknownOutcomeError, DiacheirisiError, ConnectionError) as exc:
            if self._on_rpc_error_cb is not None:
                await self._on_rpc_error_cb(exc)
            await self._mark_dispatch_unknown(
                current_task,
                attempt,
                op_id=op_id,
                lease_id=lease_id,
                lease_generation=lease_generation,
                reason=f"start_thread failed: {exc}",
            )
            if isinstance(exc, DiacheirisiError):
                raise
            raise UnknownOutcomeError(f"start_thread failed: {exc}") from exc

        account_scope = thread_ref.account_scope or self._account_scope_getter()
        try:
            # WS-6: persist thread and exclusive binding BEFORE calling turn/start.
            async with self._db.write_tx() as tx:
                thread_rec = await self._runtime_repo.upsert_thread(
                    tx,
                    runtime_host_ref=host_id,
                    account_scope=account_scope,
                    codex_thread_id=thread_ref.thread_id,
                )
                await self._runtime_repo.bind_thread(
                    tx,
                    attempt_id=attempt.id,
                    thread_id=thread_rec.id,
                    generation=health.connection_generation,
                )
            self._register_thread_task_cb(thread_rec.id, current_task.id)

            envelope = build_input_envelope(
                current_task.contract,
                base_sha=attempt.base_sha,
                goal_summary=current_task.title,
                handoff_summary=handoff_summary,
            )
            prompt_text = render_prompt_text(envelope)
            prompt_rec = await self._usage_service.create_prompt_record(
                source="user",
                input_kind="start",
                prompt_text=prompt_text,
                project_id=project.id,
                run_id=run.id,
                task_id=current_task.id,
                attempt_id=attempt.id,
                agent_id=attempt.agent_id,
                thread_id=thread_rec.id,
            )
            input_hash = hashlib.sha256(prompt_text.encode("utf-8")).hexdigest()
            async with self._db.write_tx() as tx:
                turn_rec = await self._runtime_repo.create_turn(
                    tx,
                    thread_id=thread_rec.id,
                    attempt_id=attempt.id,
                    input_hash=input_hash,
                )
        except Exception as exc:
            await self._compensate_pre_turn_failure(
                current_task,
                attempt,
                op_id=op_id,
                lease_id=lease_id,
                lease_generation=lease_generation,
                reason=f"turn prep failed: {exc}",
            )
            raise

        scope = EventScope(
            project_id=project.id,
            run_id=run.id,
            task_id=current_task.id,
            attempt_id=attempt.id,
            agent_id=attempt.agent_id,
            runtime_host_id=host_id,
            connection_generation=health.connection_generation,
            thread_id=thread_rec.id,
            turn_id=turn_rec.id,
        )

        try:
            async with self._turn_sync_lock:
                if lease_id is not None and self._lease_service is not None:
                    await self._lease_service.assert_active_lease(lease_id, lease_generation)
                turn_ref = await adapter.start_turn(
                    thread_ref,
                    TurnInput(
                        text=prompt_text, cwd=handle.worktree_path, approvals_reviewer="user"
                    ),
                )
                async with self._db.write_tx() as tx:
                    turn_rec = await self._runtime_repo.update_turn_status(
                        tx,
                        turn_rec.id,
                        raw_status="start_requested",
                        normalized_status=TurnStatus.START_REQUESTED,
                        codex_turn_id=turn_ref.turn_id,
                    )
                    active_att = transition_attempt(attempt.state, AttemptState.ACTIVE)
                    attempt = await self._tasks_repo.update_attempt_state(
                        tx, attempt.id, state=active_att
                    )
                    running_task = transition_task(current_task.status, TaskStatus.RUNNING)
                    await self._tasks_repo.update_task_status(
                        tx,
                        current_task.id,
                        expected_version=current_task.version,
                        status=running_task,
                    )
                    await self._journal.transition_state(
                        tx, op_id, CommandState.OBSERVED, result_ref=turn_rec.id
                    )
                    env = await self._broker.emit_in_tx(
                        tx,
                        event_type="attempt.started",
                        source="orchestrator.runtime",
                        scope=scope,
                        payload={
                            "attemptId": attempt.id,
                            "threadId": thread_rec.id,
                            "codexTurnId": turn_ref.turn_id,
                        },
                    )
                await self._usage_service.mark_prompt_dispatched(
                    prompt_rec.prompt_id,
                    dispatch_state=DispatchState.DISPATCHED,
                    internal_turn_id=turn_rec.id,
                )
                await self._usage_service.register_turn_started(
                    account_scope=account_scope,
                    internal_thread_id=thread_rec.id,
                    internal_turn_id=turn_rec.id,
                    codex_turn_id=turn_ref.turn_id,
                    prompt_id=prompt_rec.prompt_id,
                    scope=scope,
                )
        except (UnknownOutcomeError, DiacheirisiError, ConnectionError) as exc:
            if self._on_rpc_error_cb is not None:
                await self._on_rpc_error_cb(exc)
            await self._usage_service.mark_prompt_dispatched(
                prompt_rec.prompt_id,
                dispatch_state=DispatchState.AMBIGUOUS,
                internal_turn_id=turn_rec.id,
            )
            await self._mark_dispatch_unknown(
                current_task,
                attempt,
                op_id=op_id,
                lease_id=lease_id,
                lease_generation=lease_generation,
                reason=f"turn/start failed: {exc}",
            )
            if isinstance(exc, DiacheirisiError):
                raise
            raise UnknownOutcomeError(f"turn/start failed: {exc}") from exc

        if env is not None:
            self._broker.publish_envelope(env)
        self._start_watchdog_cb(attempt.id, effective_wall_seconds)
        return attempt

    async def _compensate_pre_turn_failure(
        self,
        task: TaskRecord,
        attempt: AttemptRecord,
        *,
        op_id: str,
        lease_id: str | None,
        lease_generation: int,
        reason: str,
    ) -> None:
        """Roll back attempt/task/lease/slot cleanly when pre-turn setup fails."""
        with contextlib.suppress(Exception):
            async with self._db.write_tx() as tx:
                await self._journal.transition_state(
                    tx, op_id, CommandState.FAILED, result_ref=reason[:256]
                )
                if attempt.state in {AttemptState.CREATED, AttemptState.DISPATCHING}:
                    failed_att = transition_attempt(attempt.state, AttemptState.FAILED)
                    await self._tasks_repo.update_attempt_state(
                        tx, attempt.id, state=failed_att, failure_code="DISPATCH_PREP_FAILED"
                    )
                await self._runtime_repo.release_thread_binding(tx, attempt.id)
                _ = lease_id, lease_generation
                released_lease = False
                if self._lease_service is not None:
                    released_lease = await self._lease_service.release_attempt_lease(
                        tx, task_id=task.id, attempt_id=attempt.id
                    )
                elif attempt.state in {AttemptState.CREATED, AttemptState.DISPATCHING}:
                    released_lease = True
                if released_lease and self._budget_service is not None:
                    await self._budget_service.release_task_slot(
                        tx, project_id=task.project_id, run_id=task.run_id
                    )
                if task.status is TaskStatus.RESERVED:
                    rec_task = transition_task(task.status, TaskStatus.RECONCILING)
                    mid_task = await self._tasks_repo.update_task_status(
                        tx, task.id, expected_version=task.version, status=rec_task
                    )
                    retry_task = transition_task(mid_task.status, TaskStatus.RETRY_WAIT)
                    await self._tasks_repo.update_task_status(
                        tx,
                        mid_task.id,
                        expected_version=mid_task.version,
                        status=retry_task,
                        last_error_code="DISPATCH_PREP_FAILED",
                    )

    async def _mark_dispatch_unknown(
        self,
        task: TaskRecord,
        attempt: AttemptRecord,
        *,
        op_id: str,
        lease_id: str | None,
        lease_generation: int,
        reason: str,
    ) -> None:
        """Transition ambiguous dispatch outcomes to RECONCILING / UNKNOWN (INV-08)."""
        async with self._db.write_tx() as tx:
            await self._journal.transition_state(
                tx, op_id, CommandState.UNKNOWN, result_ref=reason[:256]
            )
            if self._lease_service is not None and lease_id is not None:
                with contextlib.suppress(DiacheirisiError):
                    await self._lease_service.mark_lease_reconciling(
                        tx, lease_id=lease_id, expected_generation=lease_generation
                    )
            if attempt.state in {AttemptState.DISPATCHING, AttemptState.ACTIVE}:
                rec_att = transition_attempt(attempt.state, AttemptState.RECONCILING)
                await self._tasks_repo.update_attempt_state(
                    tx, attempt.id, state=rec_att, failure_code="UNKNOWN_OUTCOME"
                )
            if task.status in {TaskStatus.RESERVED, TaskStatus.RUNNING}:
                rec_task = transition_task(task.status, TaskStatus.RECONCILING)
                await self._tasks_repo.update_task_status(
                    tx,
                    task.id,
                    expected_version=task.version,
                    status=rec_task,
                    last_error_code="UNKNOWN_OUTCOME",
                )
