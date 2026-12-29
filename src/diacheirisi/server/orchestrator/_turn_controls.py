"""Turn follow-up, steer, interrupt, and manual scope gate controls."""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Awaitable, Callable
from pathlib import Path

from diacheirisi.codex_adapter.protocol import (
    CodingRuntimeAdapter,
    SteerInput,
    ThreadRef,
    TurnInput,
    TurnRef,
)
from diacheirisi.core.policy import EffectivePolicy
from diacheirisi.core.state_machines import transition_attempt, transition_task, transition_turn
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.scope_gate import ScopeGateResult, evaluate_scope_gate
from diacheirisi.gitops.snapshot import capture_worktree_snapshot
from diacheirisi.schemas.api import FollowUpTurnRequest, InterruptTurnRequest, SteerTurnRequest
from diacheirisi.schemas.enums import (
    AttemptState,
    DispatchState,
    Severity,
    TaskStatus,
    TurnStatus,
)
from diacheirisi.schemas.errors import (
    BudgetExceededError,
    DiacheirisiError,
    NotFoundError,
    PolicyDeniedError,
    SetupRequiredError,
    StateConflictError,
    TurnNotActiveError,
    UnknownOutcomeError,
)
from diacheirisi.schemas.events import EventScope
from diacheirisi.server.orchestrator.budget_service import BudgetService
from diacheirisi.server.orchestrator.lease_service import LeaseService
from diacheirisi.server.orchestrator.usage_service import UsageService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.tasks import AttemptRecord, TaskRecord, TaskRepository


class TurnControlService:
    """Handles follow-up turns, active-turn steer, interrupt, and manual scope gates."""

    def __init__(
        self,
        *,
        db: Database,
        tasks_repo: TaskRepository,
        runtime_repo: RuntimeRepository,
        artifacts: ArtifactStore,
        audit_repo: AuditRepository,
        broker: EventBroker,
        usage_service: UsageService,
        git: GitCli,
        turn_sync_lock: asyncio.Lock,
        adapter_getter: Callable[[], CodingRuntimeAdapter | None],
        start_watchdog_cb: Callable[[str, int], None],
        cancel_watchdog_cb: Callable[[str], None],
        policy_getter: Callable[[TaskRecord], Awaitable[EffectivePolicy]] | None = None,
        register_thread_task_cb: Callable[[str, str], None] | None = None,
        lease_service: LeaseService | None = None,
        budget_service: BudgetService | None = None,
        runtime_identity_getter: Callable[[], str] | None = None,
        on_rpc_error_cb: Callable[[Exception], Awaitable[bool]] | None = None,
    ) -> None:
        """Initialize turn control service with store, usage, GitOps, and adapter hooks."""
        self._db = db
        self._tasks_repo = tasks_repo
        self._runtime_repo = runtime_repo
        self._artifacts = artifacts
        self._audit_repo = audit_repo
        self._broker = broker
        self._usage_service = usage_service
        self._git = git
        self._turn_sync_lock = turn_sync_lock
        self._adapter_getter = adapter_getter
        self._start_watchdog_cb = start_watchdog_cb
        self._cancel_watchdog_cb = cancel_watchdog_cb
        self._policy_getter = policy_getter
        self._register_thread_task_cb = register_thread_task_cb
        self._lease_service = lease_service
        self._budget_service = budget_service
        self._runtime_identity_getter = runtime_identity_getter or (lambda: "codex-stdio")
        self._on_rpc_error_cb = on_rpc_error_cb

    def bind_p2_services(
        self,
        *,
        lease_service: LeaseService,
        budget_service: BudgetService,
    ) -> None:
        """Bind Phase 2 lease and budget services after context wiring."""
        self._lease_service = lease_service
        self._budget_service = budget_service

    async def follow_up_attempt(
        self,
        attempt_id: str,
        req: FollowUpTurnRequest,
        *,
        actor: str,
        emergency_stop_active: bool,
    ) -> AttemptRecord:
        """Start a follow-up turn on an idle bound thread within maxTurnsPerAttempt."""
        if emergency_stop_active:
            raise PolicyDeniedError("Emergency stop is active; follow-up turns are blocked")
        adapter = self._adapter_getter()
        if adapter is None:
            raise SetupRequiredError("Codex runtime is not connected")

        async with self._turn_sync_lock:
            attempt = await self._tasks_repo.get_attempt(attempt_id)
            if attempt is None:
                raise NotFoundError(f"Attempt '{attempt_id}' not found")
            if attempt.state not in {AttemptState.ACTIVE, AttemptState.EXECUTION_ENDED}:
                raise StateConflictError(
                    f"Attempt '{attempt_id}' cannot accept follow-up in state "
                    f"'{attempt.state.value}'"
                )
            if attempt.state is AttemptState.ACTIVE and self._lease_service is not None:
                await self._lease_service.assert_active_attempt_lease(
                    task_id=attempt.task_id, attempt_id=attempt.id
                )

            task = await self._tasks_repo.get_task(attempt.task_id)
            if task is None:
                raise NotFoundError(f"Task '{attempt.task_id}' not found")
            turns = await self._runtime_repo.list_turns_for_attempt(attempt.id)
            if any(
                t.normalized_status
                in {
                    TurnStatus.START_REQUESTED,
                    TurnStatus.IN_PROGRESS,
                    TurnStatus.INTERRUPT_REQUESTED,
                }
                for t in turns
            ):
                raise TurnNotActiveError("Cannot submit follow-up while a turn is still active")
            if len(turns) >= task.contract.budget.max_turns_per_attempt:
                raise BudgetExceededError(
                    f"Attempt '{attempt.id}' reached maxTurnsPerAttempt "
                    f"({task.contract.budget.max_turns_per_attempt})"
                )

            binding = await self._runtime_repo.get_active_binding_for_attempt(attempt.id)
            if binding is None:
                raise StateConflictError(f"Attempt '{attempt.id}' has no active thread binding")
            thread_rec = await self._runtime_repo.get_thread(binding.thread_id)
            if thread_rec is None:
                raise NotFoundError(f"Thread '{binding.thread_id}' not found")

            health = await adapter.health()
            if not health.healthy or health.connection_generation != binding.generation:
                raise StateConflictError(
                    "Bound thread belongs to an older disconnected runtime generation"
                )

            prompt_rec = await self._usage_service.create_prompt_record(
                source="user",
                input_kind="start",
                prompt_text=req.prompt,
                project_id=task.project_id,
                run_id=task.run_id,
                task_id=task.id,
                attempt_id=attempt.id,
                agent_id=attempt.agent_id,
                thread_id=thread_rec.id,
            )
            input_hash = hashlib.sha256(req.prompt.encode("utf-8")).hexdigest()
            async with self._db.write_tx() as tx:
                turn_rec = await self._runtime_repo.create_turn(
                    tx, thread_id=thread_rec.id, attempt_id=attempt.id, input_hash=input_hash
                )
                await self._audit_repo.append(
                    tx,
                    actor=actor,
                    action="attempt.follow_up",
                    target=attempt.id,
                    reason="Submitted follow-up turn",
                )

            thread_ref = ThreadRef(
                runtime_identity=self._runtime_identity_getter(),
                account_scope=thread_rec.account_scope,
                thread_id=thread_rec.codex_thread_id,
                connection_generation=health.connection_generation,
            )
            scope = EventScope(
                project_id=task.project_id,
                run_id=task.run_id,
                task_id=task.id,
                attempt_id=attempt.id,
                agent_id=attempt.agent_id,
                connection_generation=health.connection_generation,
                thread_id=thread_rec.id,
                turn_id=turn_rec.id,
            )
            try:
                turn_ref = await adapter.start_turn(
                    thread_ref, TurnInput(text=req.prompt, approvals_reviewer="user")
                )
            except (UnknownOutcomeError, DiacheirisiError, ConnectionError) as exc:
                if self._on_rpc_error_cb is not None:
                    await self._on_rpc_error_cb(exc)
                await self._usage_service.mark_prompt_dispatched(
                    prompt_rec.prompt_id,
                    dispatch_state=DispatchState.AMBIGUOUS,
                    internal_turn_id=turn_rec.id,
                )
                raise
            async with self._db.write_tx() as tx:
                await self._runtime_repo.update_turn_status(
                    tx,
                    turn_rec.id,
                    raw_status="start_requested",
                    normalized_status=TurnStatus.START_REQUESTED,
                    codex_turn_id=turn_ref.turn_id,
                )
                if attempt.state is AttemptState.EXECUTION_ENDED:
                    active_att = transition_attempt(attempt.state, AttemptState.ACTIVE)
                    attempt = await self._tasks_repo.update_attempt_state(
                        tx, attempt.id, state=active_att
                    )
                    if self._lease_service is not None:
                        await self._lease_service.acquire_attempt_lease(
                            tx, task_id=task.id, attempt_id=attempt.id
                        )
                    if self._budget_service is not None:
                        await self._budget_service.reserve_task_slot(
                            tx,
                            project_id=task.project_id,
                            run_id=task.run_id,
                            task_id=task.id,
                        )
                if task.status is TaskStatus.VALIDATING:
                    running_task = transition_task(task.status, TaskStatus.RUNNING)
                    await self._tasks_repo.update_task_status(
                        tx,
                        task.id,
                        expected_version=task.version,
                        status=running_task,
                    )
            if self._register_thread_task_cb is not None:
                self._register_thread_task_cb(thread_rec.id, task.id)
            await self._usage_service.mark_prompt_dispatched(
                prompt_rec.prompt_id,
                dispatch_state=DispatchState.DISPATCHED,
                internal_turn_id=turn_rec.id,
            )
            await self._usage_service.register_turn_started(
                account_scope=thread_rec.account_scope,
                internal_thread_id=thread_rec.id,
                internal_turn_id=turn_rec.id,
                codex_turn_id=turn_ref.turn_id,
                prompt_id=prompt_rec.prompt_id,
                scope=scope,
            )

        self._start_watchdog_cb(attempt.id, task.contract.budget.max_wall_time_seconds)
        return attempt

    async def steer_attempt(
        self,
        attempt_id: str,
        req: SteerTurnRequest,
        *,
        actor: str,
    ) -> AttemptRecord:
        """Steer an active turn matching expectedTurnId, or raise 409 TURN_NOT_ACTIVE (AC-16)."""
        adapter = self._adapter_getter()
        if adapter is None:
            raise SetupRequiredError("Codex runtime is not connected")
        attempt = await self._tasks_repo.get_attempt(attempt_id)
        if attempt is None:
            raise NotFoundError(f"Attempt '{attempt_id}' not found")
        turns = await self._runtime_repo.list_turns_for_attempt(attempt.id)
        active_turn = next(
            (
                t
                for t in reversed(turns)
                if t.normalized_status in {TurnStatus.START_REQUESTED, TurnStatus.IN_PROGRESS}
            ),
            None,
        )
        if active_turn is None or active_turn.codex_turn_id != req.expected_turn_id:
            raise TurnNotActiveError(
                "Turn is no longer active or expectedTurnId does not match",
                details={"attemptId": attempt_id, "expectedTurnId": req.expected_turn_id},
            )
        if self._lease_service is not None:
            await self._lease_service.assert_active_attempt_lease(
                task_id=attempt.task_id, attempt_id=attempt.id
            )
        if attempt.state is not AttemptState.ACTIVE:
            raise TurnNotActiveError(
                f"Attempt '{attempt_id}' is not active in state '{attempt.state.value}'",
                details={"attemptId": attempt_id, "state": attempt.state.value},
            )

        binding = await self._runtime_repo.get_active_binding_for_attempt(attempt.id)
        if binding is None:
            raise TurnNotActiveError("Attempt has no active thread binding")
        thread_rec = await self._runtime_repo.get_thread(binding.thread_id)
        if thread_rec is None:
            raise NotFoundError(f"Thread '{binding.thread_id}' not found")

        task = await self._tasks_repo.get_task(attempt.task_id)
        prompt_rec = await self._usage_service.create_prompt_record(
            source="user",
            input_kind="steer",
            prompt_text=req.prompt,
            project_id=task.project_id if task else None,
            run_id=task.run_id if task else None,
            task_id=attempt.task_id,
            attempt_id=attempt.id,
            agent_id=attempt.agent_id,
            thread_id=thread_rec.id,
            turn_id=active_turn.id,
            shared_turn_usage=True,
        )

        turn_ref = TurnRef(
            thread=ThreadRef(
                runtime_identity=self._runtime_identity_getter(),
                account_scope=thread_rec.account_scope,
                thread_id=thread_rec.codex_thread_id,
                connection_generation=binding.generation,
            ),
            turn_id=req.expected_turn_id,
        )
        try:
            await adapter.steer_turn(
                turn_ref,
                SteerInput(text=req.prompt, expected_turn_id=req.expected_turn_id),
            )
        except (UnknownOutcomeError, ConnectionError) as exc:
            if self._on_rpc_error_cb is not None:
                await self._on_rpc_error_cb(exc)
            await self._usage_service.mark_prompt_dispatched(
                prompt_rec.prompt_id,
                dispatch_state=DispatchState.AMBIGUOUS,
                internal_turn_id=active_turn.id,
            )
            if isinstance(exc, UnknownOutcomeError):
                raise
            raise UnknownOutcomeError(f"steer_turn failed: {exc}") from exc
        except DiacheirisiError as exc:
            if self._on_rpc_error_cb is not None:
                await self._on_rpc_error_cb(exc)
            await self._usage_service.mark_prompt_dispatched(
                prompt_rec.prompt_id,
                dispatch_state=DispatchState.REJECTED,
                internal_turn_id=active_turn.id,
            )
            raise

        await self._usage_service.mark_steer_shared(
            internal_thread_id=thread_rec.id,
            codex_turn_id=req.expected_turn_id,
            prompt_id=prompt_rec.prompt_id,
        )
        async with self._db.write_tx() as tx:
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="attempt.steer",
                target=attempt.id,
                reason=f"Steered turn {req.expected_turn_id}",
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="runtime.turn.steered",
                source="orchestrator.runtime",
                scope=EventScope(
                    project_id=task.project_id if task else None,
                    run_id=task.run_id if task else None,
                    task_id=attempt.task_id,
                    attempt_id=attempt.id,
                    thread_id=thread_rec.id,
                    turn_id=active_turn.id,
                ),
                payload={"expectedTurnId": req.expected_turn_id, "promptId": prompt_rec.prompt_id},
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return attempt

    async def interrupt_attempt(
        self,
        attempt_id: str,
        req: InterruptTurnRequest,
        *,
        actor: str,
    ) -> AttemptRecord:
        """Mark turn INTERRUPT_REQUESTED / attempt STOP_REQUESTED and send interrupt (AC-17)."""
        adapter = self._adapter_getter()
        if adapter is None:
            raise SetupRequiredError("Codex runtime is not connected")
        attempt = await self._tasks_repo.get_attempt(attempt_id)
        if attempt is None:
            raise NotFoundError(f"Attempt '{attempt_id}' not found")

        turns = await self._runtime_repo.list_turns_for_attempt(attempt.id)
        active_turn = next(
            (
                t
                for t in reversed(turns)
                if t.normalized_status
                in {
                    TurnStatus.START_REQUESTED,
                    TurnStatus.IN_PROGRESS,
                    TurnStatus.INTERRUPT_REQUESTED,
                }
            ),
            None,
        )
        if active_turn is None or active_turn.codex_turn_id is None:
            raise TurnNotActiveError("No active turn to interrupt")
        if req.expected_turn_id is not None and active_turn.codex_turn_id != req.expected_turn_id:
            raise TurnNotActiveError("expectedTurnId does not match active turn")

        binding = await self._runtime_repo.get_active_binding_for_attempt(attempt.id)
        if binding is None:
            raise TurnNotActiveError("Attempt has no active thread binding")
        thread_rec = await self._runtime_repo.get_thread(binding.thread_id)
        if thread_rec is None:
            raise NotFoundError(f"Thread '{binding.thread_id}' not found")

        async with self._db.write_tx() as tx:
            if active_turn.normalized_status is not TurnStatus.INTERRUPT_REQUESTED:
                next_turn = transition_turn(
                    active_turn.normalized_status, TurnStatus.INTERRUPT_REQUESTED
                )
                await self._runtime_repo.update_turn_status(
                    tx,
                    active_turn.id,
                    raw_status="interrupt_requested",
                    normalized_status=next_turn,
                )
            if attempt.state is AttemptState.ACTIVE:
                next_att = transition_attempt(attempt.state, AttemptState.STOP_REQUESTED)
                attempt = await self._tasks_repo.update_attempt_state(
                    tx, attempt.id, state=next_att
                )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="attempt.interrupt",
                target=attempt.id,
                reason=req.reason,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="runtime.turn.stopping",
                source="orchestrator.runtime",
                scope=EventScope(
                    task_id=attempt.task_id,
                    attempt_id=attempt.id,
                    thread_id=thread_rec.id,
                    turn_id=active_turn.id,
                ),
                payload={"reason": req.reason, "codexTurnId": active_turn.codex_turn_id},
                severity=Severity.WARNING,
            )
        if env is not None:
            self._broker.publish_envelope(env)

        self._cancel_watchdog_cb(attempt.id)
        turn_ref = TurnRef(
            thread=ThreadRef(
                runtime_identity=self._runtime_identity_getter(),
                account_scope=thread_rec.account_scope,
                thread_id=thread_rec.codex_thread_id,
                connection_generation=binding.generation,
            ),
            turn_id=active_turn.codex_turn_id,
        )
        await adapter.interrupt_turn(turn_ref)
        return attempt

    async def run_manual_scope_gate(self, task: TaskRecord, *, actor: str) -> ScopeGateResult:
        """Run manual scope gate against the task's latest attempt workspace."""
        attempts = await self._tasks_repo.list_attempts_for_task(task.id)
        if not attempts or attempts[-1].workspace_id is None:
            raise StateConflictError(f"Task '{task.id}' has no workspace to validate")
        ws = await self._tasks_repo.get_workspace(attempts[-1].workspace_id)
        if ws is None:
            raise NotFoundError(f"Workspace '{attempts[-1].workspace_id}' not found")
        snap = await capture_worktree_snapshot(
            self._git, Path(ws.canonical_path), baseline_sha=ws.base_sha
        )
        if self._policy_getter is not None:
            policy = await self._policy_getter(task)
            denied_paths = tuple(sorted(policy.denied_paths))
        else:
            denied_paths = tuple(sorted({".git/**", ".env*", *task.contract.scope.denied_paths}))
        result = evaluate_scope_gate(
            worktree_path=Path(ws.canonical_path),
            snapshot=snap,
            write_paths=task.contract.scope.write_paths,
            denied_paths=denied_paths,
        )
        payload: dict[str, object] = {
            "passed": result.passed,
            "checkedPaths": list(result.checked_paths),
            "violations": [
                {"path": v.path, "reason": v.reason, "detail": v.detail} for v in result.violations
            ],
        }
        blob = await self._artifacts.store_text(json.dumps(payload), redact=True)
        async with self._db.write_tx() as tx:
            art = await self._artifacts.record_metadata(
                tx,
                blob=blob,
                producer_ref=attempts[-1].id,
                artifact_type="scope_gate_report",
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="gate.scope.manual",
                target=task.id,
                reason="passed" if result.passed else f"{len(result.violations)} scope violations",
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="gate.completed",
                source="orchestrator.gate",
                scope=EventScope(
                    project_id=task.project_id,
                    run_id=task.run_id,
                    task_id=task.id,
                    attempt_id=attempts[-1].id,
                ),
                payload={**payload, "gate": "scope", "artifactId": art.id},
                severity=Severity.INFO if result.passed else Severity.ERROR,
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return result
