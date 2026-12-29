"""Inbound runtime event handling for turns, items, and post-turn snapshots."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import structlog

from diacheirisi.codex_adapter.protocol import RuntimeEvent
from diacheirisi.core.detectors import CommandFailureFact
from diacheirisi.core.policy import EffectivePolicy
from diacheirisi.core.scheduler import ActiveAttemptInfo
from diacheirisi.core.state_machines import transition_attempt, transition_task, transition_turn
from diacheirisi.gitops.git_cli import GitCli, GitCommandError
from diacheirisi.gitops.snapshot import capture_worktree_snapshot
from diacheirisi.schemas.domain import AgentResultContract, Project
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    AttemptState,
    Severity,
    TaskStatus,
    TurnStatus,
    WorkspaceState,
)
from diacheirisi.schemas.errors import DiacheirisiError
from diacheirisi.schemas.events import EventScope
from diacheirisi.server.orchestrator._p2_post_turn import (
    maybe_complete_pausing_run,
    run_p2_post_turn,
)
from diacheirisi.server.orchestrator._prompt_template import parse_agent_result_contract
from diacheirisi.server.orchestrator._subagent_events import process_native_subagent_item
from diacheirisi.server.orchestrator.alert_service import AlertService
from diacheirisi.server.orchestrator.approval_service import ApprovalService
from diacheirisi.server.orchestrator.budget_service import BudgetService
from diacheirisi.server.orchestrator.gate_service import GateService
from diacheirisi.server.orchestrator.lease_service import LeaseService
from diacheirisi.server.orchestrator.usage_service import UsageService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.external_sessions import ExternalSessionRepository
from diacheirisi.store.repos.projects import ProjectRepository, WorkflowRunRecord
from diacheirisi.store.repos.runtime import RuntimeRepository, ThreadRecord, TurnRecord
from diacheirisi.store.repos.snapshots import SnapshotRepository
from diacheirisi.store.repos.tasks import AttemptRecord, TaskRecord, TaskRepository
from diacheirisi.store.repos.usage import UsageRepository

_LOG = structlog.get_logger(__name__)


def _as_dict(value: object) -> dict[str, object] | None:
    """Narrow an arbitrary object into a string-keyed dictionary."""
    if not isinstance(value, dict):
        return None
    mapping = cast("dict[object, object]", value)
    return {str(k): v for k, v in mapping.items()}


def _map_turn_terminal_status(raw_status: str) -> TurnStatus:
    """Normalize Codex terminal turn status into TurnStatus."""
    lowered = raw_status.lower()
    if lowered == "completed":
        return TurnStatus.COMPLETED
    if lowered == "interrupted":
        return TurnStatus.INTERRUPTED
    if lowered == "failed":
        return TurnStatus.FAILED
    return TurnStatus.UNKNOWN


class RuntimeEventProcessor:
    """Processes normalized inbound RuntimeEvent streams for active managed turns."""

    def __init__(
        self,
        *,
        db: Database,
        runtime_repo: RuntimeRepository,
        tasks_repo: TaskRepository,
        artifacts: ArtifactStore,
        audit_repo: AuditRepository,
        broker: EventBroker,
        usage_service: UsageService,
        approval_service: ApprovalService,
        git: GitCli,
        cancel_watchdog_cb: Callable[[str], None] | None = None,
        projects_repo: ProjectRepository | None = None,
        lease_service: LeaseService | None = None,
        budget_service: BudgetService | None = None,
        gate_service: GateService | None = None,
        worktrees_root: Path | None = None,
        reviewer_event_cb: Callable[[RuntimeEvent], bool] | None = None,
        scheduler_wakeup_cb: Callable[[], None] | None = None,
        policy_getter: Callable[[Project, WorkflowRunRecord, TaskRecord], EffectivePolicy]
        | None = None,
        account_updated_cb: Callable[[RuntimeEvent], Awaitable[None]] | None = None,
        halt_admission_cb: Callable[[str], None] | None = None,
        account_mismatch_getter: Callable[[], bool] | None = None,
    ) -> None:
        """Initialize runtime event processor with store, usage, approval, and SSE handles."""
        self._db = db
        self._runtime_repo = runtime_repo
        self._tasks_repo = tasks_repo
        self._artifacts = artifacts
        self._audit_repo = audit_repo
        self._broker = broker
        self._usage_service = usage_service
        self._approval_service = approval_service
        self._git = git
        self._cancel_watchdog_cb = cancel_watchdog_cb
        self._projects_repo = projects_repo
        self._lease_service = lease_service
        self._budget_service = budget_service
        self._gate_service = gate_service
        self._worktrees_root = worktrees_root
        self._reviewer_event_cb = reviewer_event_cb
        self._planner_event_cb: Callable[[RuntimeEvent], bool] | None = None
        self._snapshots_repo: SnapshotRepository | None = None
        self._extract_messages_cb: (
            Callable[[TaskRecord, AttemptRecord, AgentResultContract], Awaitable[object]] | None
        ) = None
        self._invalidate_downstream_cb: (
            Callable[[str, Sequence[str], Sequence[str], str, str | None], Awaitable[object]] | None
        ) = None
        self._scheduler_wakeup_cb = scheduler_wakeup_cb
        self._policy_getter = policy_getter
        self._account_updated_cb = account_updated_cb
        self._halt_admission_cb = halt_admission_cb
        self._account_mismatch_getter = account_mismatch_getter
        self._account_mismatch_latched = False
        # Accumulate agentMessage text per internal turn_id for AgentResultContract parsing.
        self._turn_messages: dict[str, list[str]] = {}
        self._post_turn_tasks: set[asyncio.Task[None]] = set()
        self._active_native_children: dict[str, ActiveAttemptInfo] = {}
        self._supervisor_event_cb: Callable[[RuntimeEvent], bool] | None = None
        self._external_repo: ExternalSessionRepository | None = None
        self._usage_repo: UsageRepository | None = None
        self._alert_service: AlertService | None = None
        self._runtime_host_id_getter: Callable[[], str | None] | None = None
        self._provenance_getter: Callable[[], str] = lambda: "codex_stdio"

    def set_p4_hooks(
        self,
        *,
        supervisor_event_cb: Callable[[RuntimeEvent], bool] | None = None,
        external_repo: ExternalSessionRepository | None = None,
        usage_repo: UsageRepository | None = None,
        alert_service: AlertService | None = None,
        runtime_host_id_getter: Callable[[], str | None] | None = None,
        provenance_getter: Callable[[], str] | None = None,
    ) -> None:
        """Wire Phase 4 supervisor, subagent tree, alert, and provenance hooks."""
        if supervisor_event_cb is not None:
            self._supervisor_event_cb = supervisor_event_cb
        if external_repo is not None:
            self._external_repo = external_repo
        if usage_repo is not None:
            self._usage_repo = usage_repo
        if alert_service is not None:
            self._alert_service = alert_service
        if runtime_host_id_getter is not None:
            self._runtime_host_id_getter = runtime_host_id_getter
        if provenance_getter is not None:
            self._provenance_getter = provenance_getter

    def active_native_children(self) -> tuple[ActiveAttemptInfo, ...]:
        """Return currently active native child subagent slots for scheduler accounting."""
        return tuple(self._active_native_children.values())

    def set_p3_hooks(
        self,
        *,
        planner_event_cb: Callable[[RuntimeEvent], bool],
        snapshots_repo: SnapshotRepository,
        extract_messages_cb: Callable[
            [TaskRecord, AttemptRecord, AgentResultContract], Awaitable[object]
        ],
        invalidate_downstream_cb: Callable[
            [str, Sequence[str], Sequence[str], str, str | None], Awaitable[object]
        ],
    ) -> None:
        """Wire Phase 3 planner event routing, snapshots, message extraction, and invalidation."""
        self._planner_event_cb = planner_event_cb
        self._snapshots_repo = snapshots_repo
        self._extract_messages_cb = extract_messages_cb
        self._invalidate_downstream_cb = invalidate_downstream_cb

    def set_p2_hooks(
        self,
        *,
        projects_repo: ProjectRepository | None = None,
        lease_service: LeaseService | None = None,
        budget_service: BudgetService | None = None,
        gate_service: GateService | None = None,
        worktrees_root: Path | None = None,
        reviewer_event_cb: Callable[[RuntimeEvent], bool] | None = None,
        scheduler_wakeup_cb: Callable[[], None] | None = None,
        policy_getter: Callable[[Project, WorkflowRunRecord, TaskRecord], EffectivePolicy]
        | None = None,
        account_updated_cb: Callable[[RuntimeEvent], Awaitable[None]] | None = None,
        halt_admission_cb: Callable[[str], None] | None = None,
        account_mismatch_getter: Callable[[], bool] | None = None,
    ) -> None:
        """Wire Phase 2 post-turn gate, lease, budget, reviewer, and scheduler hooks."""
        if projects_repo is not None:
            self._projects_repo = projects_repo
        if lease_service is not None:
            self._lease_service = lease_service
        if budget_service is not None:
            self._budget_service = budget_service
        if gate_service is not None:
            self._gate_service = gate_service
        if worktrees_root is not None:
            self._worktrees_root = worktrees_root
        if reviewer_event_cb is not None:
            self._reviewer_event_cb = reviewer_event_cb
        if scheduler_wakeup_cb is not None:
            self._scheduler_wakeup_cb = scheduler_wakeup_cb
        if policy_getter is not None:
            self._policy_getter = policy_getter
        if account_updated_cb is not None:
            self._account_updated_cb = account_updated_cb
        if halt_admission_cb is not None:
            self._halt_admission_cb = halt_admission_cb
        if account_mismatch_getter is not None:
            self._account_mismatch_getter = account_mismatch_getter

    async def stop_post_turn_tasks(self) -> None:
        """Cancel and await any supervised Phase 2 post-turn gate pipelines on shutdown."""
        for task in list(self._post_turn_tasks):
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        self._post_turn_tasks.clear()

    async def process_event(
        self,
        event: RuntimeEvent,
        *,
        account_scope: str,
    ) -> None:
        """Dispatch a single inbound RuntimeEvent while ignoring stale generations (AC-21)."""
        if self._broker.is_stale_generation(event.connection_generation):
            _LOG.warning(
                "runtime.event.stale_generation_ignored",
                event_gen=event.connection_generation,
                current_gen=self._broker.current_generation,
                method=event.method,
            )
            return

        if event.kind == "server_request":
            await self._approval_service.handle_server_request(event, account_scope=account_scope)
            return

        if event.kind == "malformed":
            await self._broker.emit(
                event_type="runtime.connection.malformed",
                source="codex_adapter",
                scope=EventScope(connection_generation=event.connection_generation),
                payload=event.payload,
                severity=Severity.WARNING,
                provenance_method=self._provenance_getter(),
                confidence="authoritative",
            )
            if self._alert_service is not None:
                await self._alert_service.evaluate_now()
            return

        if event.kind == "eof":
            await self._broker.emit(
                event_type="runtime.connection.eof",
                source="codex_adapter",
                scope=EventScope(connection_generation=event.connection_generation),
                payload=event.payload,
                severity=Severity.WARNING,
                provenance_method=self._provenance_getter(),
                confidence="authoritative",
            )
            if self._alert_service is not None:
                await self._alert_service.evaluate_now()
            return

        if event.method == "account/updated":
            await self._on_account_updated(event, account_scope=account_scope)
            return

        if self._account_mismatch_latched or (
            self._account_mismatch_getter is not None and self._account_mismatch_getter()
        ):
            # INV-04: refuse to attach threads or record usage once account mismatch is latched.
            return

        if event.method == "thread/tokenUsage/updated":
            await self._usage_service.handle_usage_event(event, account_scope=account_scope)
            return

        if event.thread_id is None:
            return
        if self._reviewer_event_cb is not None and self._reviewer_event_cb(event):
            return
        if self._planner_event_cb is not None and self._planner_event_cb(event):
            return
        if self._supervisor_event_cb is not None and self._supervisor_event_cb(event):
            return
        thread_rec = await self._runtime_repo.get_thread_by_codex_id(account_scope, event.thread_id)
        if thread_rec is None:
            return

        if event.method == "turn/started":
            await self._on_turn_started(event, thread_rec)
        elif event.method == "turn/completed":
            await self._on_turn_completed(event, thread_rec)
        elif event.method.startswith("item/"):
            await self._on_item_event(event, thread_rec)

    async def _on_account_updated(
        self,
        event: RuntimeEvent,
        *,
        account_scope: str,
    ) -> None:
        """Handle account/updated notifications and fail closed on mid-run scope switches."""
        if self._account_updated_cb is not None:
            await self._account_updated_cb(event)
            return
        params = _as_dict(event.payload.get("params")) or {}
        raw_scope = params.get("accountScope") or params.get("account_scope")
        if (
            isinstance(raw_scope, str)
            and raw_scope
            and account_scope != "acct_unauthenticated"
            and raw_scope != account_scope
        ):
            self._account_mismatch_latched = True
            reason = (
                f"Account scope mismatch ({account_scope} -> {raw_scope}); "
                "admission halted fail-closed"
            )
            if self._halt_admission_cb is not None:
                self._halt_admission_cb(reason)
            await self._broker.emit(
                event_type="runtime.account.mismatch",
                source="codex_adapter",
                scope=EventScope(connection_generation=event.connection_generation),
                payload={
                    "expectedAccountScope": account_scope,
                    "actualAccountScope": raw_scope,
                    "source": "account/updated",
                },
                severity=Severity.CRITICAL,
                provenance_method=self._provenance_getter(),
                confidence="authoritative",
            )

    async def _resolve_turn(
        self, thread_rec: ThreadRecord, codex_turn_id: str | None
    ) -> TurnRecord | None:
        """Resolve an internal TurnRecord by Codex turn ID."""
        if codex_turn_id is None:
            return None
        return await self._runtime_repo.get_turn_by_codex_id(thread_rec.id, codex_turn_id)

    async def _build_scope(
        self,
        thread_rec: ThreadRecord,
        turn_rec: TurnRecord | None,
        *,
        generation: int,
        item_id: str | None = None,
    ) -> EventScope:
        """Build full EventScope for an event emitted on thread_rec/turn_rec."""
        project_id: str | None = None
        run_id: str | None = None
        task_id: str | None = None
        attempt_id = turn_rec.attempt_id if turn_rec is not None else None
        agent_id: str | None = None
        if attempt_id is not None:
            attempt = await self._tasks_repo.get_attempt(attempt_id)
            if attempt is not None:
                agent_id = attempt.agent_id
                task_id = attempt.task_id
                task = await self._tasks_repo.get_task(attempt.task_id)
                if task is not None:
                    project_id = task.project_id
                    run_id = task.run_id
        return EventScope(
            project_id=project_id,
            run_id=run_id,
            task_id=task_id,
            attempt_id=attempt_id,
            agent_id=agent_id,
            connection_generation=generation,
            thread_id=thread_rec.id,
            turn_id=turn_rec.id if turn_rec is not None else None,
            item_id=item_id,
        )

    async def _on_turn_started(self, event: RuntimeEvent, thread_rec: ThreadRecord) -> None:
        """Advance turn to IN_PROGRESS and emit runtime.turn.started."""
        turn_rec = await self._resolve_turn(thread_rec, event.turn_id)
        if turn_rec is None:
            return
        if turn_rec.normalized_status is TurnStatus.START_REQUESTED:
            next_status = transition_turn(turn_rec.normalized_status, TurnStatus.IN_PROGRESS)
            async with self._db.write_tx() as tx:
                turn_rec = await self._runtime_repo.update_turn_status(
                    tx,
                    turn_rec.id,
                    raw_status="inProgress",
                    normalized_status=next_status,
                )
        scope = await self._build_scope(
            thread_rec, turn_rec, generation=event.connection_generation
        )
        if (
            self._alert_service is not None
            and scope.attempt_id is not None
            and scope.task_id is not None
            and scope.run_id is not None
            and scope.project_id is not None
        ):
            self._alert_service.on_turn_started(
                attempt_id=scope.attempt_id,
                task_id=scope.task_id,
                run_id=scope.run_id,
                project_id=scope.project_id,
                turn_id=turn_rec.id,
                now_ms=int(event.received_at.timestamp() * 1000),
            )
        await self._broker.emit(
            event_type="runtime.turn.started",
            source="codex_adapter",
            scope=scope,
            payload={"codexTurnId": event.turn_id},
            provenance_method=self._provenance_getter(),
            confidence="reported",
            native_event_id=f"turn_started:{event.turn_id}",
        )

    async def _on_item_event(self, event: RuntimeEvent, thread_rec: ThreadRecord) -> None:
        """Persist item updates/artifacts and emit normalized runtime.item.* events."""
        turn_rec = await self._resolve_turn(thread_rec, event.turn_id)
        if turn_rec is None:
            return
        params = _as_dict(event.payload.get("params")) or {}
        scope = await self._build_scope(
            thread_rec,
            turn_rec,
            generation=event.connection_generation,
            item_id=event.item_id,
        )

        if event.method.endswith("/delta"):
            delta = params.get("delta")
            if isinstance(delta, str) and delta:
                self._turn_messages.setdefault(turn_rec.id, []).append(delta)
            if self._alert_service is not None:
                self._alert_service.on_turn_progress(
                    turn_rec.id,
                    now_ms=int(event.received_at.timestamp() * 1000),
                )
            await self._broker.emit(
                event_type="runtime.item.delta",
                source="codex_adapter",
                scope=scope,
                payload={"method": event.method, "delta": delta if isinstance(delta, str) else ""},
                provenance_method=self._provenance_getter(),
                confidence="reported",
            )
            return

        item_obj = _as_dict(params.get("item")) or {}
        item_type = str(item_obj.get("type", "unknown"))
        status = "completed" if event.method == "item/completed" else "started"
        raw_text = item_obj.get("text")
        summary_text = raw_text if isinstance(raw_text, str) else item_type
        if (
            event.method == "item/completed"
            and item_type == "agentMessage"
            and isinstance(raw_text, str)
        ):
            self._turn_messages[turn_rec.id] = [raw_text]

        if item_type in {"subAgentActivity", "collabAgentToolCall"}:
            host_id = (
                self._runtime_host_id_getter() if self._runtime_host_id_getter is not None else None
            ) or thread_rec.runtime_host_ref
            await process_native_subagent_item(
                event=event,
                item_obj=item_obj,
                item_type=item_type,
                thread_rec=thread_rec,
                scope=scope,
                host_id=host_id,
                db=self._db,
                runtime_repo=self._runtime_repo,
                external_repo=self._external_repo,
                usage_repo=self._usage_repo,
                usage_service=self._usage_service,
                broker=self._broker,
                active_native_children=self._active_native_children,
                provenance_method=self._provenance_getter(),
            )

        artifact_id: str | None = None
        if isinstance(raw_text, str) and len(raw_text) > 512:
            blob = await self._artifacts.store_text(raw_text, redact=True)
            async with self._db.write_tx() as tx:
                art = await self._artifacts.record_metadata(
                    tx,
                    blob=blob,
                    producer_ref=turn_rec.id,
                    artifact_type="item_output",
                )
                artifact_id = art.id

        async with self._db.write_tx() as tx:
            item_rec = await self._runtime_repo.upsert_item(
                tx,
                turn_id=turn_rec.id,
                native_item_id=event.item_id,
                item_type=item_type,
                status=status,
                summary=summary_text[:512],
                artifact_ref=artifact_id,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type=f"runtime.item.{status}",
                source="codex_adapter",
                scope=scope.model_copy(update={"item_id": item_rec.id}),
                payload={
                    "itemType": item_type,
                    "status": status,
                    "summary": item_rec.summary,
                    "artifactId": artifact_id,
                },
                provenance_method=self._provenance_getter(),
                confidence="reported",
                native_event_id=f"{event.method}:{event.item_id}",
            )
        if env is not None:
            self._broker.publish_envelope(env)

        if self._alert_service is not None:
            obs_ms = int(event.received_at.timestamp() * 1000)
            if item_type == "commandExecution" and status == "started":
                cmd_raw = item_obj.get("command")
                cmd_label = cmd_raw if isinstance(cmd_raw, str) else "command"
                self._alert_service.on_turn_progress(
                    turn_rec.id,
                    now_ms=obs_ms,
                    command_started_item_id=event.item_id or item_rec.id,
                    command_label=cmd_label,
                    evidence_ref=item_rec.id,
                )
            elif item_type == "commandExecution" and status == "completed":
                self._alert_service.on_turn_progress(
                    turn_rec.id,
                    now_ms=obs_ms,
                    command_completed_item_id=event.item_id or item_rec.id,
                    evidence_ref=item_rec.id,
                )
                exit_code = item_obj.get("exitCode")
                item_status = str(item_obj.get("status", "")).lower()
                if (isinstance(exit_code, int) and exit_code != 0) or item_status == "failed":
                    cmd_raw = item_obj.get("command")
                    err_raw = item_obj.get("error") or item_obj.get("stderr") or item_rec.summary
                    self._alert_service.record_command_failure(
                        CommandFailureFact(
                            target_ref=scope.attempt_id or turn_rec.id,
                            command=cmd_raw if isinstance(cmd_raw, str) else item_rec.summary,
                            error_signature=str(err_raw)[:256],
                            occurred_at_ms=obs_ms,
                            project_id=scope.project_id,
                            run_id=scope.run_id,
                            task_id=scope.task_id,
                            attempt_id=scope.attempt_id,
                            evidence_refs=(item_rec.id,),
                        )
                    )
                    await self._alert_service.evaluate_now()
            else:
                self._alert_service.on_turn_progress(
                    turn_rec.id,
                    now_ms=obs_ms,
                    evidence_ref=item_rec.id,
                )

    async def _on_turn_completed(self, event: RuntimeEvent, thread_rec: ThreadRecord) -> None:
        """Finalize turn, usage, worktree snapshot, result validation, and attempt/task state."""
        turn_rec = await self._resolve_turn(thread_rec, event.turn_id)
        if turn_rec is None:
            return
        if self._alert_service is not None:
            self._alert_service.on_turn_completed(turn_rec.id)
        for child_key, child_info in list(self._active_native_children.items()):
            if child_info.parent_thread_id == thread_rec.id:
                self._active_native_children.pop(child_key, None)
        if self._cancel_watchdog_cb is not None and turn_rec.attempt_id is not None:
            self._cancel_watchdog_cb(turn_rec.attempt_id)

        params = _as_dict(event.payload.get("params")) or {}
        turn_obj = _as_dict(params.get("turn")) or {}
        raw_status = str(turn_obj.get("status", "completed"))
        norm_status = _map_turn_terminal_status(raw_status)
        if turn_rec.normalized_status in {
            TurnStatus.COMPLETED,
            TurnStatus.FAILED,
            TurnStatus.INTERRUPTED,
        }:
            return

        next_turn_status = transition_turn(turn_rec.normalized_status, norm_status)
        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            turn_rec = await self._runtime_repo.update_turn_status(
                tx,
                turn_rec.id,
                raw_status=raw_status,
                normalized_status=next_turn_status,
                ended_at=now,
            )

        if event.turn_id is not None:
            await self._usage_service.finalize_turn(
                internal_thread_id=thread_rec.id,
                codex_turn_id=event.turn_id,
            )

        raw_msg = "".join(self._turn_messages.pop(turn_rec.id, []))
        contract, contract_err = parse_agent_result_contract(raw_msg)
        needs_review = contract_err is not None
        if contract_err is not None and raw_msg:
            blob = await self._artifacts.store_text(raw_msg, redact=True)
            async with self._db.write_tx() as tx:
                await self._artifacts.record_metadata(
                    tx,
                    blob=blob,
                    producer_ref=turn_rec.id,
                    artifact_type="invalid_result_contract",
                    provenance={"validationError": contract_err},
                )

        if turn_rec.attempt_id is None:
            return
        attempt = await self._tasks_repo.get_attempt(turn_rec.attempt_id)
        if attempt is None:
            return
        task = await self._tasks_repo.get_task(attempt.task_id)
        if task is None:
            return

        # AC-17: capture after-turn snapshot without rolling back workspace files on interrupt.
        snapshot_hash: str | None = None
        changed_count = 0
        if attempt.workspace_id is not None:
            ws = await self._tasks_repo.get_workspace(attempt.workspace_id)
            if ws is not None:
                try:
                    snap = await capture_worktree_snapshot(
                        self._git,
                        Path(ws.canonical_path),
                        baseline_sha=ws.base_sha,
                    )
                    snapshot_hash = snap.diff_stat_hash
                    changed_count = len(snap.entries)
                    if changed_count > 0 and ws.state in {
                        WorkspaceState.READY,
                        WorkspaceState.IN_USE,
                    }:
                        async with self._db.write_tx() as tx:
                            await self._tasks_repo.update_workspace_state(
                                tx,
                                ws.id,
                                state=WorkspaceState.CANDIDATE,
                                candidate_sha=snap.head_sha,
                            )
                except (GitCommandError, DiacheirisiError) as exc:
                    _LOG.warning(
                        "snapshot.after_turn.failed", attempt_id=attempt.id, error=str(exc)
                    )

        scope = EventScope(
            project_id=task.project_id,
            run_id=task.run_id,
            task_id=task.id,
            attempt_id=attempt.id,
            agent_id=attempt.agent_id,
            connection_generation=event.connection_generation,
            thread_id=thread_rec.id,
            turn_id=turn_rec.id,
        )

        run = (
            None if self._projects_repo is None else await self._projects_repo.get_run(task.run_id)
        )
        is_p2_run = run is not None and run.definition_id is not None
        should_run_post_turn = False

        async with self._db.write_tx() as tx:
            latest_att = await self._tasks_repo.get_attempt(attempt.id)
            latest_task = await self._tasks_repo.get_task(attempt.task_id)
            if latest_att is None or latest_task is None:
                return

            task_already_terminal = latest_task.status in {
                TaskStatus.CANCELLING,
                TaskStatus.CANCELLED,
                TaskStatus.COMPLETED,
                TaskStatus.FAILED,
                TaskStatus.SKIPPED,
            }
            att_already_settled = latest_att.state in {
                AttemptState.FAILED,
                AttemptState.CANCELLED,
                AttemptState.ACCEPTED,
                AttemptState.QUARANTINED,
            }
            if task_already_terminal or att_already_settled:
                await self._runtime_repo.release_thread_binding(tx, latest_att.id, released_at=now)
            elif next_turn_status is TurnStatus.COMPLETED:
                if latest_att.state in {AttemptState.ACTIVE, AttemptState.STOP_REQUESTED}:
                    next_att = transition_attempt(latest_att.state, AttemptState.EXECUTION_ENDED)
                    await self._tasks_repo.update_attempt_state(tx, latest_att.id, state=next_att)
                if latest_task.status is TaskStatus.RUNNING:
                    next_task = transition_task(latest_task.status, TaskStatus.VALIDATING)
                    await self._tasks_repo.update_task_status(
                        tx,
                        latest_task.id,
                        expected_version=latest_task.version,
                        status=next_task,
                    )
                    should_run_post_turn = is_p2_run
            else:
                if latest_att.state in {AttemptState.ACTIVE, AttemptState.STOP_REQUESTED}:
                    target_att = (
                        AttemptState.CANCELLED
                        if next_turn_status is TurnStatus.INTERRUPTED
                        and latest_att.state is AttemptState.STOP_REQUESTED
                        else AttemptState.FAILED
                    )
                    next_att = transition_attempt(latest_att.state, target_att)
                    await self._tasks_repo.update_attempt_state(
                        tx,
                        latest_att.id,
                        state=next_att,
                        failure_code=f"TURN_{next_turn_status.value}",
                    )
                await self._runtime_repo.release_thread_binding(tx, latest_att.id, released_at=now)
                if latest_task.status is TaskStatus.RUNNING:
                    next_task = transition_task(latest_task.status, TaskStatus.RETRY_WAIT)
                    updated_task = await self._tasks_repo.update_task_status(
                        tx,
                        latest_task.id,
                        expected_version=latest_task.version,
                        status=next_task,
                    )
                    if (
                        is_p2_run
                        and run is not None
                        and next_turn_status is TurnStatus.FAILED
                        and self._policy_getter is not None
                        and self._projects_repo is not None
                    ):
                        project = await self._projects_repo.get_project(latest_task.project_id)
                        if project is not None:
                            pol = self._policy_getter(project, run, updated_task)
                            if (
                                pol.approval_profile is ApprovalProfile.BALANCED
                                and latest_att.attempt_no
                                < updated_task.contract.budget.max_attempts
                            ):
                                ready_st = transition_task(updated_task.status, TaskStatus.READY)
                                await self._tasks_repo.update_task_status(
                                    tx,
                                    updated_task.id,
                                    expected_version=updated_task.version,
                                    status=ready_st,
                                    blocking_reasons=(),
                                )

            # Release attempt lease & slot once for both P1 and P2; gate slot on lease release.
            released_lease = False
            if self._lease_service is not None:
                released_lease = await self._lease_service.release_attempt_lease(
                    tx, task_id=latest_task.id, attempt_id=latest_att.id, now=now
                )
            elif latest_att.state in {
                AttemptState.CREATED,
                AttemptState.DISPATCHING,
                AttemptState.ACTIVE,
                AttemptState.STOP_REQUESTED,
                AttemptState.RECONCILING,
            }:
                released_lease = True
            if released_lease and self._budget_service is not None:
                await self._budget_service.release_task_slot(
                    tx, project_id=latest_task.project_id, run_id=latest_task.run_id, now=now
                )

            env = await self._broker.emit_in_tx(
                tx,
                event_type="runtime.turn.completed",
                source="codex_adapter",
                scope=scope,
                payload={
                    "status": next_turn_status.value,
                    "rawStatus": raw_status,
                    "snapshotHash": snapshot_hash,
                    "changedPathsCount": changed_count,
                    "needsReview": needs_review,
                    "contractOutcome": contract.outcome.value if contract is not None else None,
                },
                severity=Severity.WARNING if needs_review else Severity.INFO,
                provenance_method=self._provenance_getter(),
                native_event_id=f"turn_completed:{event.turn_id}",
            )
        if env is not None:
            self._broker.publish_envelope(env)

        if (
            should_run_post_turn
            and self._gate_service is not None
            and self._projects_repo is not None
            and self._worktrees_root is not None
            and self._policy_getter is not None
        ):

            async def _run_post_and_eval() -> None:
                """Run post-turn gate pipeline and refresh alerts afterward."""
                assert self._gate_service is not None
                assert self._projects_repo is not None
                assert self._worktrees_root is not None
                assert self._policy_getter is not None
                await run_p2_post_turn(
                    db=self._db,
                    projects_repo=self._projects_repo,
                    tasks_repo=self._tasks_repo,
                    runtime_repo=self._runtime_repo,
                    audit_repo=self._audit_repo,
                    broker=self._broker,
                    git=self._git,
                    gate_service=self._gate_service,
                    worktrees_root=self._worktrees_root,
                    policy_getter=self._policy_getter,
                    scheduler_wakeup_cb=self._scheduler_wakeup_cb,
                    task_id=task.id,
                    attempt_id=attempt.id,
                    agent_contract=contract,
                    contract_error=contract_err,
                    snapshots_repo=self._snapshots_repo,
                    extract_messages_cb=self._extract_messages_cb,
                    invalidate_downstream_cb=self._invalidate_downstream_cb,
                )
                if self._alert_service is not None:
                    await self._alert_service.evaluate_now()

            post_task = asyncio.create_task(_run_post_and_eval())
            self._post_turn_tasks.add(post_task)
            post_task.add_done_callback(self._post_turn_tasks.discard)
            return

        if self._alert_service is not None and next_turn_status is TurnStatus.FAILED:
            await self._alert_service.evaluate_now()

        if contract is not None and self._extract_messages_cb is not None:
            await self._extract_messages_cb(task, attempt, contract)

        if self._projects_repo is not None:
            await maybe_complete_pausing_run(
                db=self._db,
                projects_repo=self._projects_repo,
                tasks_repo=self._tasks_repo,
                broker=self._broker,
                run_id=task.run_id,
            )
        if is_p2_run and self._scheduler_wakeup_cb is not None:
            self._scheduler_wakeup_cb()
