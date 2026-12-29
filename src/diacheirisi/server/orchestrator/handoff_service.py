"""Immutable task handoff bundle creation, settlement, budget transfer, and dispatch (§5.4)."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

from diacheirisi.core.handoff import compute_handoff_hash, compute_remaining_budget
from diacheirisi.core.redaction import redact_text
from diacheirisi.core.state_machines import transition_attempt, transition_task
from diacheirisi.gitops.git_cli import GitCli, GitCommandError
from diacheirisi.gitops.integration import compute_diff_summary
from diacheirisi.schemas.api import (
    HandoffBundleResponse,
    InterruptTurnRequest,
)
from diacheirisi.schemas.enums import (
    AttemptState,
    BudgetDimension,
    BudgetScopeType,
    MessageDeliveryState,
    MessageType,
    TaskStatus,
)
from diacheirisi.schemas.errors import (
    DiacheirisiError,
    NotFoundError,
    SetupRequiredError,
    StateConflictError,
    TurnNotActiveError,
)
from diacheirisi.schemas.events import EventScope
from diacheirisi.schemas.handoff import HandoffBundlePayload, HandoffBundleView
from diacheirisi.schemas.workflow import CandidateDiffSummary
from diacheirisi.server.orchestrator._dispatch_ops import DispatchCoordinator
from diacheirisi.server.orchestrator._turn_controls import TurnControlService
from diacheirisi.server.orchestrator.budget_service import BudgetService
from diacheirisi.server.orchestrator.lease_service import LeaseService
from diacheirisi.server.orchestrator.scheduler_service import SchedulerService
from diacheirisi.server.orchestrator.task_service import TaskLifecycleService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.gates import GateRepository
from diacheirisi.store.repos.handoffs import HandoffBundleRecord, HandoffRepository
from diacheirisi.store.repos.messages import MessageRepository
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.settings import SettingsRepository
from diacheirisi.store.repos.tasks import TaskRepository


def to_handoff_view(rec: HandoffBundleRecord) -> HandoffBundleView:
    """Convert a store HandoffBundleRecord into API HandoffBundleView."""
    payload = HandoffBundlePayload.model_validate_json(rec.bundle_json)
    return HandoffBundleView(
        id=rec.id,
        run_id=rec.run_id,
        task_id=rec.task_id,
        task_revision=rec.task_revision,
        from_attempt_id=rec.from_attempt_id,
        to_attempt_id=rec.to_attempt_id,
        from_agent_id=rec.from_agent_id,
        to_agent_id=rec.to_agent_id,
        bundle=payload,
        bundle_hash=rec.bundle_hash,
        artifact_id=rec.artifact_id,
        created_by=rec.created_by,
        reason=rec.reason,
        created_at=rec.created_at,
    )


class HandoffService:
    """Creates immutable handoff bundles, expires old steers, transfers budget, and dispatches."""

    def __init__(
        self,
        *,
        db: Database,
        projects_repo: ProjectRepository,
        tasks_repo: TaskRepository,
        handoffs_repo: HandoffRepository,
        messages_repo: MessageRepository,
        gates_repo: GateRepository,
        runtime_repo: RuntimeRepository,
        settings_repo: SettingsRepository,
        artifacts: ArtifactStore,
        audit_repo: AuditRepository,
        broker: EventBroker,
        git: GitCli,
        lease_service: LeaseService,
        budget_service: BudgetService,
        scheduler_service: SchedulerService,
        dispatcher: DispatchCoordinator,
        turn_controls: TurnControlService,
        task_lifecycle: TaskLifecycleService,
        admission_halted_getter: Callable[[], str | None],
        setup_reason_getter: Callable[[], str | None],
        turn_sync_lock: asyncio.Lock,
    ) -> None:
        """Initialize HandoffService with store, budget, lease, dispatch, and turn hooks."""
        self._db = db
        self._projects_repo = projects_repo
        self._tasks_repo = tasks_repo
        self._handoffs_repo = handoffs_repo
        self._messages_repo = messages_repo
        self._gates_repo = gates_repo
        self._runtime_repo = runtime_repo
        self._settings_repo = settings_repo
        self._artifacts = artifacts
        self._audit_repo = audit_repo
        self._broker = broker
        self._git = git
        self._lease_service = lease_service
        self._budget_service = budget_service
        self._scheduler_service = scheduler_service
        self._dispatcher = dispatcher
        self._turn_controls = turn_controls
        self._task_lifecycle = task_lifecycle
        self._admission_halted_getter = admission_halted_getter
        self._setup_reason_getter = setup_reason_getter
        self._turn_sync_lock = turn_sync_lock

    async def handoff_task(
        self,
        task_id: str,
        *,
        reason: str,
        to_profile_id: str | None = None,
        handoff_notes: str = "",
        actor: str,
    ) -> HandoffBundleResponse:
        """Settle active attempt, snapshot immutable handoff bundle, expire steers, and re-ready."""
        task = await self._tasks_repo.get_task(task_id)
        if task is None:
            raise NotFoundError(f"Task '{task_id}' not found")
        if task.status not in {
            TaskStatus.RUNNING,
            TaskStatus.VALIDATING,
            TaskStatus.REVIEWING,
            TaskStatus.AWAITING_ACCEPTANCE,
            TaskStatus.RETRY_WAIT,
            TaskStatus.STALE,
        }:
            raise StateConflictError(
                f"Task '{task_id}' cannot be handed off in state '{task.status.value}'"
            )
        run = await self._projects_repo.get_run(task.run_id)
        if run is None:
            raise NotFoundError(f"Workflow run '{task.run_id}' not found")

        attempts = await self._tasks_repo.list_attempts_for_task(task.id)
        if not attempts:
            raise StateConflictError(f"Task '{task.id}' has no attempt to hand off from")
        from_attempt = attempts[-1]

        now = datetime.now(UTC)
        if from_attempt.state in {
            AttemptState.CREATED,
            AttemptState.DISPATCHING,
            AttemptState.ACTIVE,
            AttemptState.STOP_REQUESTED,
            AttemptState.RECONCILING,
        }:
            with contextlib.suppress(TurnNotActiveError, SetupRequiredError):
                await self._turn_controls.interrupt_attempt(
                    from_attempt.id,
                    InterruptTurnRequest(reason=f"Handoff: {reason}"),
                    actor=actor,
                )
            async with self._turn_sync_lock, self._db.write_tx() as tx:
                latest_att = await self._tasks_repo.get_attempt(from_attempt.id)
                if latest_att is not None and latest_att.state in {
                    AttemptState.CREATED,
                    AttemptState.DISPATCHING,
                    AttemptState.ACTIVE,
                    AttemptState.STOP_REQUESTED,
                    AttemptState.RECONCILING,
                }:
                    cancelled_att = transition_attempt(latest_att.state, AttemptState.CANCELLED)
                    from_attempt = await self._tasks_repo.update_attempt_state(
                        tx,
                        latest_att.id,
                        state=cancelled_att,
                        failure_code="HANDOFF_SETTLED",
                        now=now,
                    )
                await self._runtime_repo.release_thread_binding(
                    tx, from_attempt.id, released_at=now
                )
                released = await self._lease_service.release_attempt_lease(
                    tx, task_id=task.id, attempt_id=from_attempt.id, now=now
                )
                if released:
                    await self._budget_service.release_task_slot(
                        tx, project_id=task.project_id, run_id=task.run_id, now=now
                    )
        else:
            async with self._db.write_tx() as tx:
                await self._runtime_repo.release_thread_binding(
                    tx, from_attempt.id, released_at=now
                )
                released = await self._lease_service.release_attempt_lease(
                    tx, task_id=task.id, attempt_id=from_attempt.id, now=now
                )
                if released:
                    await self._budget_service.release_task_slot(
                        tx, project_id=task.project_id, run_id=task.run_id, now=now
                    )

        # Compute remaining budget strictly; raises BudgetExceededError when exhausted.
        ledgers = await self._budget_service.get_ledgers_for_task(
            project_id=task.project_id,
            run_id=task.run_id,
            task_id=task.id,
        )
        tok_ledger = next(
            (
                b
                for b in ledgers
                if b.scope_type == BudgetScopeType.TASK.value
                and b.scope_id == task.id
                and b.dimension == BudgetDimension.TOKENS.value
            ),
            None,
        )
        tokens_consumed = tok_ledger.consumed if tok_ledger is not None else 0
        elapsed_wall_seconds = sum(
            max(0, int((att.updated_at - att.created_at).total_seconds())) for att in attempts
        )
        remaining_budget = compute_remaining_budget(
            task.contract.budget,
            attempts_used=len(attempts),
            turns_used=0,
            tokens_consumed=tokens_consumed,
            elapsed_wall_seconds=elapsed_wall_seconds,
        )

        # Collect redacted candidate, diff summary, gate evidence, blockers, and questions.
        ws = (
            await self._tasks_repo.get_workspace(from_attempt.workspace_id)
            if from_attempt.workspace_id is not None
            else None
        )
        candidate_sha: str | None = (ws.candidate_sha or ws.base_sha) if ws is not None else None
        diff_summary = CandidateDiffSummary()
        if ws is not None and candidate_sha is not None and candidate_sha != from_attempt.base_sha:
            with contextlib.suppress(GitCommandError, DiacheirisiError):
                raw_diff = await compute_diff_summary(
                    self._git,
                    Path(ws.canonical_path),
                    from_attempt.base_sha,
                    candidate_sha,
                )
                diff_summary = CandidateDiffSummary(
                    files_changed=raw_diff.files_changed,
                    insertions=raw_diff.insertions,
                    deletions=raw_diff.deletions,
                    binary_count=raw_diff.binary_count,
                )

        gate_runs = await self._gates_repo.list_gate_runs(
            run_id=task.run_id, task_id=task.id, include_stale=False
        )
        gate_evidence_refs = tuple(
            g.evidence_artifact_id for g in gate_runs if g.evidence_artifact_id is not None
        )
        task_messages = await self._messages_repo.list_messages(run.id, task_id=task.id)
        open_blockers = tuple(
            redact_text(str(m.content.get("text", m.content)))
            for m in task_messages
            if m.type == MessageType.BLOCKER.value
            and m.state in {MessageDeliveryState.PENDING.value, MessageDeliveryState.SENT.value}
        )
        open_questions = tuple(
            redact_text(str(m.content.get("text", m.content)))
            for m in task_messages
            if m.type == MessageType.QUESTION.value
            and m.state == MessageDeliveryState.PENDING.value
        )

        payload = HandoffBundlePayload(
            task_id=task.id,
            task_revision=task.revision,
            objective=task.objective,
            base_sha=from_attempt.base_sha,
            candidate_sha=candidate_sha,
            accepted_artifact_refs=task.contract.inputs,
            diff_summary=diff_summary,
            gate_evidence_refs=gate_evidence_refs,
            latest_error=task.last_error_code or from_attempt.failure_code,
            approved_decisions=(),
            open_blockers=open_blockers,
            remaining_budget=remaining_budget,
            open_questions=open_questions,
            handoff_notes=redact_text(handoff_notes),
            inherit_approval_grants=False,
            invalidate_prior_steers=True,
            created_at=now,
        )
        bundle_hash = compute_handoff_hash(payload)
        blob = await self._artifacts.store_text(
            payload.model_dump_json(by_alias=True, indent=2),
            redact=True,
        )

        refreshed_task = await self._tasks_repo.get_task(task.id)
        if refreshed_task is None:
            raise NotFoundError(f"Task '{task.id}' not found")

        async with self._db.write_tx() as tx:
            art = await self._artifacts.record_metadata(
                tx,
                blob=blob,
                producer_ref=task.id,
                artifact_type="handoff_bundle",
                provenance={"fromAttemptId": from_attempt.id, "bundleHash": bundle_hash},
                created_at=now,
            )
            handoff_rec = await self._handoffs_repo.create_handoff(
                tx,
                run_id=run.id,
                task_id=task.id,
                task_revision=refreshed_task.revision,
                from_attempt_id=from_attempt.id,
                from_agent_id=from_attempt.agent_id,
                bundle_json=payload.model_dump_json(by_alias=True),
                bundle_hash=bundle_hash,
                artifact_id=art.id,
                created_by=actor,
                reason=reason,
                now=now,
            )
            # AC-40: expire prior attempt messages/steers so they never replay on new attempt.
            await self._messages_repo.expire_messages_for_attempt(
                tx,
                from_attempt.id,
                reason="Expired by task handoff",
                now=now,
            )

            next_profile = to_profile_id or refreshed_task.profile_id
            if to_profile_id is not None:
                await self._tasks_repo.ensure_profile(
                    tx,
                    profile_id=to_profile_id,
                    name=to_profile_id.split("@", 1)[0],
                    version=1,
                    role="worker",
                    instructions="Continue task from handoff bundle within allowed writePaths.",
                    now=now,
                )

            cur = refreshed_task
            steps: tuple[TaskStatus, ...]
            if cur.status in {
                TaskStatus.RUNNING,
                TaskStatus.VALIDATING,
                TaskStatus.REVIEWING,
                TaskStatus.AWAITING_ACCEPTANCE,
            }:
                steps = (TaskStatus.RETRY_WAIT, TaskStatus.READY)
            elif cur.status in {TaskStatus.RETRY_WAIT, TaskStatus.STALE}:
                steps = (TaskStatus.READY,)
            else:
                raise StateConflictError(
                    f"Cannot transition task '{cur.id}' to READY from '{cur.status.value}'"
                )

            for idx, nxt in enumerate(steps):
                is_last = idx == len(steps) - 1
                validated = transition_task(cur.status, nxt)
                cur = await self._tasks_repo.update_task_status(
                    tx,
                    cur.id,
                    expected_version=cur.version,
                    status=validated,
                    blocking_reasons=() if is_last else cur.blocking_reasons,
                    profile_id=next_profile if is_last else None,
                    clear_stale=is_last,
                    clear_affected_attempt=is_last,
                    clear_last_error=is_last,
                    ready_at=now if is_last else None,
                    now=now,
                )

            await self._audit_repo.append(
                tx,
                actor=actor,
                action="task.handoff.created",
                target=task.id,
                reason=f"Handoff {handoff_rec.id} ({reason})",
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="task.handoff.created",
                source="orchestrator.handoff",
                scope=EventScope(
                    project_id=task.project_id,
                    run_id=run.id,
                    task_id=task.id,
                    attempt_id=from_attempt.id,
                ),
                payload={
                    "handoffId": handoff_rec.id,
                    "bundleHash": bundle_hash,
                    "fromAttemptId": from_attempt.id,
                    "toProfileId": next_profile,
                    "artifactId": art.id,
                    "reason": reason,
                },
            )
        if env is not None:
            self._broker.publish_envelope(env)

        if run.definition_id is not None:
            self._scheduler_service.request_schedule()
        else:
            # P1 manual single-task run: dispatch directly so handoff starts immediately.
            estop = await self._settings_repo.get_emergency_stop()
            await self._dispatcher.dispatch_task(
                cur.id,
                expected_version=cur.version,
                actor=actor,
                idempotency_key=f"handoff:{handoff_rec.id}",
                emergency_stop_active=estop.active,
                admission_halted_reason=self._admission_halted_getter(),
                setup_reason=self._setup_reason_getter(),
            )

        latest_handoff = await self._handoffs_repo.get_handoff(handoff_rec.id)
        final_handoff = latest_handoff if latest_handoff is not None else handoff_rec
        return HandoffBundleResponse(
            handoff=to_handoff_view(final_handoff),
            task=await self._task_lifecycle.get_task_response(task.id),
        )
