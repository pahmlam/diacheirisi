"""Read-only semantic Codex Supervisor service, safety allowlist, and staleness checks."""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import NoReturn, cast

import structlog

from diacheirisi.codex_adapter.protocol import (
    CodingRuntimeAdapter,
    RuntimeEvent,
    ThreadSpec,
    TurnInput,
)
from diacheirisi.core.policy import EffectivePolicy
from diacheirisi.core.scheduler import ActiveAttemptInfo
from diacheirisi.core.supervisor import (
    export_strict_supervisor_schema,
    extract_supervisor_proposal_json,
    validate_supervisor_proposal,
)
from diacheirisi.schemas.api import RecommendationActionResponse
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.domain import Project
from diacheirisi.schemas.enums import (
    AlertState,
    AttemptState,
    DispatchState,
    RecommendationStatus,
    Severity,
    SupervisorRecommendationType,
    TurnKind,
    TurnStatus,
)
from diacheirisi.schemas.errors import (
    NotFoundError,
    PolicyDeniedError,
    SetupRequiredError,
    StaleVersionError,
    StateConflictError,
    ValidationError,
)
from diacheirisi.schemas.events import EventScope
from diacheirisi.schemas.supervisor import (
    AlertView,
    RecommendationView,
    SupervisorProposalSchema,
    SupervisorRecommendationDetail,
)
from diacheirisi.server.orchestrator._isolated_adapter import IsolatedNoNativeHost
from diacheirisi.server.orchestrator._supervisor_exec import (
    build_action_response,
    build_supervisor_prompt,
    execute_approved_recommendation,
)
from diacheirisi.server.orchestrator._turn_controls import TurnControlService
from diacheirisi.server.orchestrator.gate_service import GateService
from diacheirisi.server.orchestrator.handoff_service import HandoffService
from diacheirisi.server.orchestrator.replan_service import ReplanService
from diacheirisi.server.orchestrator.task_service import TaskLifecycleService
from diacheirisi.server.orchestrator.usage_service import UsageService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.alerts import AlertRepository
from diacheirisi.store.repos.gates import GateRepository
from diacheirisi.store.repos.projects import ProjectRepository, WorkflowRunRecord
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.tasks import AttemptRecord, TaskRecord, TaskRepository

_LOG = structlog.get_logger(__name__)


def _as_dict(value: object) -> dict[str, object] | None:
    """Narrow an arbitrary object into a string-keyed dictionary."""
    if not isinstance(value, dict):
        return None
    mapping = cast("dict[object, object]", value)
    return {str(k): v for k, v in mapping.items()}


def _empty_chunks() -> list[str]:
    """Create a typed empty list for streaming supervisor output chunks."""
    return []


@dataclass
class _RecLockEntry:
    """Reference-counted lock serializing approve/reject decisions per recommendation ID."""

    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    waiters: int = 0


@dataclass
class _PendingSupervisorTurn:
    """Tracks streaming chunks and completion future for an active supervisor thread."""

    future: asyncio.Future[tuple[str, str, str | None]]
    alert_id: str
    task_id: str
    project_id: str
    run_id: str
    chunks: list[str] = field(default_factory=_empty_chunks)


class SupervisorService:
    """Orchestrates read-only Codex Supervisor assessments and approval-gated actions."""

    def __init__(
        self,
        *,
        db: Database,
        alerts_repo: AlertRepository,
        projects_repo: ProjectRepository,
        tasks_repo: TaskRepository,
        runtime_repo: RuntimeRepository,
        gates_repo: GateRepository,
        audit_repo: AuditRepository,
        broker: EventBroker,
        usage_service: UsageService,
        turn_controls: TurnControlService,
        task_lifecycle: TaskLifecycleService,
        handoff_service: HandoffService,
        replan_service: ReplanService,
        gate_service: GateService,
        config_getter: Callable[[], DiacheirisiConfig],
        adapter_getter: Callable[[], CodingRuntimeAdapter | None],
        runtime_host_id_getter: Callable[[], str | None],
        account_scope_getter: Callable[[], str],
        connection_generation_getter: Callable[[], int],
        quota_used_percent_getter: Callable[[], float | None],
        policy_for_project_task: Callable[
            [Project, TaskRecord | None, WorkflowRunRecord | None], EffectivePolicy
        ],
        turn_sync_lock: asyncio.Lock,
        default_cwd: Path,
    ) -> None:
        """Initialize SupervisorService with store, controls, usage, and adapter hooks."""
        self._db = db
        self._alerts_repo = alerts_repo
        self._projects_repo = projects_repo
        self._tasks_repo = tasks_repo
        self._runtime_repo = runtime_repo
        self._gates_repo = gates_repo
        self._audit_repo = audit_repo
        self._broker = broker
        self._usage_service = usage_service
        self._turn_controls = turn_controls
        self._task_lifecycle = task_lifecycle
        self._handoff_service = handoff_service
        self._replan_service = replan_service
        self._gate_service = gate_service
        self._config_getter = config_getter
        self._adapter_getter = adapter_getter
        self._runtime_host_id_getter = runtime_host_id_getter
        self._account_scope_getter = account_scope_getter
        self._connection_generation_getter = connection_generation_getter
        self._quota_used_percent_getter = quota_used_percent_getter
        self._policy_for_project_task = policy_for_project_task
        self._turn_sync_lock = turn_sync_lock
        self._default_cwd = default_cwd

        self._pending: dict[str, _PendingSupervisorTurn] = {}
        self._cooldown_by_fingerprint: dict[str, datetime] = {}
        self._rec_locks: dict[str, _RecLockEntry] = {}
        self._isolated_host = IsolatedNoNativeHost(
            owner_name="supervisor",
            config_getter=config_getter,
            adapter_getter=adapter_getter,
            event_cb=self.handle_runtime_event,
            usage_event_cb=lambda ev: self._usage_service.handle_usage_event(
                ev, account_scope=self._account_scope_getter()
            ),
        )

    @asynccontextmanager
    async def _lock_recommendation(self, rec_id: str) -> AsyncGenerator[None]:
        """Serialize approve/reject transitions per recommendation ID without leaks."""
        entry = self._rec_locks.get(rec_id)
        if entry is None:
            entry = _RecLockEntry()
            self._rec_locks[rec_id] = entry
        entry.waiters += 1
        try:
            async with entry.lock:
                yield
        finally:
            entry.waiters -= 1
            if entry.waiters <= 0 and not entry.lock.locked():
                self._rec_locks.pop(rec_id, None)

    def active_attempts_info(self) -> tuple[ActiveAttemptInfo, ...]:
        """Expose active supervisor turns separately for SchedulerService cap accounting."""
        return tuple(
            ActiveAttemptInfo(
                attempt_id=f"sup:{tid}",
                task_id=item.task_id,
                project_id=item.project_id,
                run_id=item.run_id,
                profile_id="supervisor",
                kind="supervisor",
            )
            for tid, item in self._pending.items()
        )

    async def stop(self) -> None:
        """Resolve open supervisor turns and disconnect any isolated helper adapter."""
        for pending in list(self._pending.values()):
            if not pending.future.done():
                pending.future.set_result(("interrupted", "", "shutdown"))
        await self._isolated_host.stop()

    def handle_runtime_event(self, event: RuntimeEvent) -> bool:
        """Consume runtime events targeting active supervisor threads; return True if handled."""
        if event.thread_id is None:
            return False
        pending = self._pending.get(event.thread_id)
        if pending is None:
            return False

        params = _as_dict(event.payload.get("params")) or {}
        if event.method.endswith("/delta"):
            delta = params.get("delta")
            if isinstance(delta, str) and delta:
                pending.chunks.append(delta)
            return True

        if event.method == "item/completed":
            item_obj = _as_dict(params.get("item")) or {}
            if item_obj.get("type") == "agentMessage" and isinstance(item_obj.get("text"), str):
                pending.chunks = [cast("str", item_obj["text"])]
            return True

        if event.method == "turn/completed":
            turn_obj = _as_dict(params.get("turn")) or {}
            raw_status = str(turn_obj.get("status", "completed"))
            raw_err = turn_obj.get("error")
            err_detail = None if raw_err is None else str(raw_err)
            if not pending.future.done():
                pending.future.set_result((raw_status, "".join(pending.chunks), err_detail))
            return True

        if event.kind == "eof":
            if not pending.future.done():
                pending.future.set_result(("eof", "".join(pending.chunks), "Runtime stream EOF"))
            return True

        return False

    async def _resolve_adapter(self) -> CodingRuntimeAdapter:
        """Return main adapter or an isolated agents.enabled=false helper adapter."""
        return await self._isolated_host.resolve_adapter()

    async def on_alert_opened(self, alert: AlertView) -> RecommendationView | None:
        """Automatically assess an opened/reopened alert respecting cooldown, dedupe, and quota."""
        cfg = self._config_getter()
        if not cfg.monitoring.supervisor_enabled:
            return None
        if cfg.scheduler.max_supervisor_attempts <= 0:
            return None
        if len(self._pending) >= cfg.scheduler.max_supervisor_attempts:
            return None

        used_pct = self._quota_used_percent_getter()
        if used_pct is not None and used_pct >= cfg.monitoring.supervisor_quota_shed_percent:
            _LOG.info(
                "supervisor.quota_shed",
                alert_id=alert.id,
                used_percent=used_pct,
                shed_percent=cfg.monitoring.supervisor_quota_shed_percent,
            )
            return None

        now = datetime.now(UTC)
        last_run = self._cooldown_by_fingerprint.get(alert.fingerprint)
        if (
            last_run is not None
            and (now - last_run).total_seconds() < cfg.monitoring.supervisor_cooldown_seconds
        ):
            return None

        existing_recs = await self._alerts_repo.list_recommendations(
            alert_id=alert.id, status=RecommendationStatus.PENDING
        )
        if existing_recs:
            return None

        return await self.assess_alert(alert.id, actor="system:supervisor", explicit=False)

    async def assess_alert(
        self,
        alert_id: str,
        *,
        actor: str,
        explicit: bool = True,
    ) -> RecommendationView:
        """Run read-only Supervisor assessment for alert_id, binding target_generation (AC-24)."""
        cfg = self._config_getter()
        if not cfg.monitoring.supervisor_enabled:
            raise PolicyDeniedError("Codex Supervisor is disabled in monitoring settings")
        if len(self._pending) >= max(1, cfg.scheduler.max_supervisor_attempts):
            raise StateConflictError("Maximum concurrent Supervisor assessments reached")

        used_pct = self._quota_used_percent_getter()
        if used_pct is not None and used_pct >= cfg.monitoring.supervisor_quota_shed_percent:
            raise StateConflictError(
                "Supervisor shed due to Codex quota priority threshold",
                code="QUOTA_SHED",
                details={"usedPercent": used_pct},
            )

        alert = await self._alerts_repo.get_alert(alert_id)
        if alert is None:
            raise NotFoundError(f"Alert '{alert_id}' not found")
        if alert.state in {AlertState.RESOLVED, AlertState.DISMISSED}:
            raise StateConflictError(
                f"Cannot assess alert '{alert_id}' in state '{alert.state.value}'"
            )

        host_id = self._runtime_host_id_getter()
        if host_id is None:
            raise SetupRequiredError("Codex runtime host is not connected")
        adapter = await self._resolve_adapter()

        task: TaskRecord | None = (
            await self._tasks_repo.get_task(alert.task_id) if alert.task_id else None
        )
        attempt: AttemptRecord | None = (
            await self._tasks_repo.get_attempt(alert.attempt_id) if alert.attempt_id else None
        )
        if attempt is None and task is not None:
            attempt = await self._tasks_repo.get_active_attempt_for_task(task.id)

        active_turn_id: str | None = None
        attempt_ended = False
        if attempt is not None:
            attempt_ended = attempt.state in {
                AttemptState.FAILED,
                AttemptState.CANCELLED,
                AttemptState.ACCEPTED,
                AttemptState.QUARANTINED,
                AttemptState.EXECUTION_ENDED,
                AttemptState.VALIDATED,
            }
            turns = await self._runtime_repo.list_turns_for_attempt(attempt.id)
            active_turn = next(
                (
                    t
                    for t in reversed(turns)
                    if t.normalized_status in {TurnStatus.START_REQUESTED, TurnStatus.IN_PROGRESS}
                ),
                None,
            )
            if active_turn is not None:
                active_turn_id = active_turn.codex_turn_id or active_turn.id

        cwd = str(self._default_cwd)
        if task is not None:
            project = await self._projects_repo.get_project(task.project_id)
            if project is not None:
                cwd = project.canonical_root
        elif alert.project_id is not None:
            project = await self._projects_repo.get_project(alert.project_id)
            if project is not None:
                cwd = project.canonical_root

        target_generation = (
            attempt.lease_generation
            if attempt is not None
            else self._connection_generation_getter()
        )
        target_task_version = task.version if task is not None else None
        self._cooldown_by_fingerprint[alert.fingerprint] = datetime.now(UTC)

        prompt_text = build_supervisor_prompt(
            alert=alert,
            task=task,
            attempt=attempt,
            active_turn_id=active_turn_id,
            max_tokens=cfg.monitoring.supervisor_max_tokens,
        )
        thread_ref = await adapter.start_thread(
            ThreadSpec(
                cwd=cwd,
                sandbox="read-only",
                approval_policy="untrusted",
                approvals_reviewer="user",
                native_delegation_allowed=False,
                ephemeral=True,
            )
        )
        account_scope = thread_ref.account_scope or self._account_scope_getter()
        input_hash = hashlib.sha256(prompt_text.encode("utf-8")).hexdigest()
        async with self._db.write_tx() as tx:
            thread_rec = await self._runtime_repo.upsert_thread(
                tx,
                runtime_host_ref=host_id,
                account_scope=account_scope,
                codex_thread_id=thread_ref.thread_id,
                origin="MANAGED",
                ownership="MANAGED",
            )
            turn_rec = await self._runtime_repo.create_turn(
                tx,
                thread_id=thread_rec.id,
                attempt_id=None,
                turn_kind=TurnKind.SUPERVISOR.value,
                input_hash=input_hash,
            )
        prompt_rec = await self._usage_service.create_prompt_record(
            source="supervisor",
            input_kind="start",
            prompt_text=prompt_text,
            project_id=alert.project_id,
            run_id=alert.run_id,
            task_id=alert.task_id,
            attempt_id=None,
            agent_id=None,
            thread_id=thread_rec.id,
            turn_id=turn_rec.id,
        )

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[tuple[str, str, str | None]] = loop.create_future()
        self._pending[thread_ref.thread_id] = _PendingSupervisorTurn(
            future=fut,
            alert_id=alert.id,
            task_id=alert.task_id or "",
            project_id=alert.project_id or "",
            run_id=alert.run_id or "",
        )
        raw_output = ""
        turn_status = "failed"
        codex_turn_id: str | None = None
        try:
            async with self._turn_sync_lock:
                turn_ref = await adapter.start_turn(
                    thread_ref,
                    TurnInput(
                        text=prompt_text,
                        cwd=cwd,
                        output_schema=export_strict_supervisor_schema(),
                        approvals_reviewer="user",
                    ),
                )
                codex_turn_id = turn_ref.turn_id
                async with self._db.write_tx() as tx:
                    await self._runtime_repo.update_turn_status(
                        tx,
                        turn_rec.id,
                        raw_status="inProgress",
                        normalized_status=TurnStatus.IN_PROGRESS,
                        codex_turn_id=codex_turn_id,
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
                    codex_turn_id=codex_turn_id,
                    prompt_id=prompt_rec.prompt_id,
                    scope=EventScope(
                        project_id=alert.project_id,
                        run_id=alert.run_id,
                        task_id=alert.task_id,
                        thread_id=thread_rec.id,
                        turn_id=turn_rec.id,
                    ),
                    charge_budget=False,
                )
            turn_status, raw_output, _err_detail = await asyncio.wait_for(
                fut, timeout=float(cfg.monitoring.supervisor_timeout_seconds)
            )
        except TimeoutError as exc:
            raise StateConflictError("Supervisor assessment timed out") from exc
        finally:
            self._pending.pop(thread_ref.thread_id, None)
            term_status = (
                TurnStatus.COMPLETED
                if turn_status.lower() == "completed"
                else (
                    TurnStatus.INTERRUPTED
                    if turn_status.lower() == "interrupted"
                    else TurnStatus.FAILED
                )
            )
            async with self._db.write_tx() as tx:
                await self._runtime_repo.update_turn_status(
                    tx,
                    turn_rec.id,
                    raw_status=turn_status,
                    normalized_status=term_status,
                    ended_at=datetime.now(UTC),
                )
            if codex_turn_id is not None:
                await self._usage_service.finalize_turn(
                    internal_thread_id=thread_rec.id,
                    codex_turn_id=codex_turn_id,
                )

        if turn_status.lower() != "completed":
            raise StateConflictError(f"Supervisor turn ended with status '{turn_status}'")

        proposal: SupervisorProposalSchema = extract_supervisor_proposal_json(raw_output)
        try:
            validated = validate_supervisor_proposal(proposal)
        except PolicyDeniedError as exc:
            await self._persist_rejected_unsafe(
                alert=alert,
                proposal=proposal,
                target_attempt_id=attempt.id if attempt else None,
                target_turn_id=active_turn_id,
                target_generation=target_generation,
                target_task_version=target_task_version,
                supervisor_thread_id=thread_rec.id,
                reason=exc.message,
                actor=actor,
            )
            raise
        except ValidationError as exc:
            await self._persist_rejected_unsafe(
                alert=alert,
                proposal=proposal,
                target_attempt_id=attempt.id if attempt else None,
                target_turn_id=active_turn_id,
                target_generation=target_generation,
                target_task_version=target_task_version,
                supervisor_thread_id=thread_rec.id,
                reason=exc.message,
                actor=actor,
            )
            raise

        rec_detail = validated.recommendation
        if rec_detail.type in {
            SupervisorRecommendationType.PROPOSE_STEER,
            SupervisorRecommendationType.PROPOSE_INTERRUPT,
        } and (attempt_ended or active_turn_id is None):
            msg = "PROPOSE_STEER/PROPOSE_INTERRUPT forbidden because target attempt/turn has ended"
            failed_rec = await self._persist_rejected_unsafe(
                alert=alert,
                proposal=validated,
                target_attempt_id=rec_detail.target_attempt_id or (attempt.id if attempt else None),
                target_turn_id=rec_detail.expected_turn_id or active_turn_id,
                target_generation=target_generation,
                target_task_version=target_task_version,
                supervisor_thread_id=thread_rec.id,
                reason=msg,
                actor=actor,
                audit_action="supervisor.recommendation.rejected_non_actionable",
            )
            if explicit:
                raise StateConflictError(msg)
            return failed_rec

        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            rec = await self._alerts_repo.create_recommendation(
                tx,
                alert_id=alert.id,
                run_id=alert.run_id,
                task_id=rec_detail.task_id or alert.task_id,
                target_attempt_id=rec_detail.target_attempt_id or (attempt.id if attempt else None),
                target_turn_id=rec_detail.expected_turn_id or active_turn_id,
                target_generation=target_generation,
                target_task_version=target_task_version,
                supervisor_thread_id=thread_rec.id,
                supervisor_attempt_id=turn_rec.id,
                recommendation_type=rec_detail.type,
                assessment=validated.assessment,
                confidence=validated.confidence,
                evidence_refs=validated.evidence_refs or alert.evidence_refs,
                payload=rec_detail,
                alternatives=validated.alternatives,
                uncertainties=validated.uncertainties,
                status=RecommendationStatus.PENDING,
                now=now,
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="supervisor.recommendation.created",
                target=rec.id,
                reason=f"{rec.recommendation_type.value} for alert {alert.id}",
                created_at=now,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="supervisor.recommendation.created",
                source="orchestrator.supervisor",
                scope=EventScope(
                    project_id=alert.project_id,
                    run_id=alert.run_id,
                    task_id=rec.task_id,
                    attempt_id=rec.target_attempt_id,
                ),
                payload={"recommendation": rec.model_dump(by_alias=True, mode="json")},
                severity=Severity.INFO,
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return rec

    async def _persist_rejected_unsafe(
        self,
        *,
        alert: AlertView,
        proposal: SupervisorProposalSchema,
        target_attempt_id: str | None,
        target_turn_id: str | None,
        target_generation: int,
        target_task_version: int | None,
        supervisor_thread_id: str,
        reason: str,
        actor: str,
        audit_action: str = "supervisor.recommendation.rejected_unsafe",
    ) -> RecommendationView:
        """Persist a FAILED recommendation and audit unsafe or non-actionable proposals."""
        now = datetime.now(UTC)
        detail: SupervisorRecommendationDetail = proposal.recommendation
        async with self._db.write_tx() as tx:
            rec = await self._alerts_repo.create_recommendation(
                tx,
                alert_id=alert.id,
                run_id=alert.run_id,
                task_id=detail.task_id or alert.task_id,
                target_attempt_id=target_attempt_id,
                target_turn_id=target_turn_id,
                target_generation=target_generation,
                target_task_version=target_task_version,
                supervisor_thread_id=supervisor_thread_id,
                recommendation_type=detail.type,
                assessment=proposal.assessment,
                confidence=proposal.confidence,
                evidence_refs=proposal.evidence_refs,
                payload=detail,
                alternatives=proposal.alternatives,
                uncertainties=proposal.uncertainties,
                status=RecommendationStatus.FAILED,
                decision_reason=reason,
                now=now,
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action=audit_action,
                target=rec.id,
                reason=reason,
                created_at=now,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type=audit_action,
                source="orchestrator.supervisor",
                scope=EventScope(project_id=alert.project_id, run_id=alert.run_id),
                payload={"recommendationId": rec.id, "reason": reason},
                severity=Severity.WARNING,
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return rec

    async def _mark_stale(self, rec: RecommendationView, *, reason: str) -> NoReturn:
        """Transition a stale PENDING recommendation to STALE before raising 409."""
        async with self._db.write_tx() as tx:
            await self._alerts_repo.update_recommendation_status(
                tx,
                rec.id,
                status=RecommendationStatus.STALE,
                decision_reason=reason,
            )
        raise StaleVersionError(reason, details={"recommendationId": rec.id})

    async def approve_recommendation(
        self,
        rec_id: str,
        *,
        actor: str,
        reason: str = "",
    ) -> RecommendationActionResponse:
        """Verify target generation/version/turn freshness and execute via normal controls."""
        async with self._lock_recommendation(rec_id):
            return await self._approve_recommendation_locked(rec_id, actor=actor, reason=reason)

    async def _approve_recommendation_locked(
        self,
        rec_id: str,
        *,
        actor: str,
        reason: str = "",
    ) -> RecommendationActionResponse:
        """Execute serialized approval check and control delegation for a recommendation."""
        rec = await self._alerts_repo.get_recommendation(rec_id)
        if rec is None:
            raise NotFoundError(f"Recommendation '{rec_id}' not found")
        if rec.status is RecommendationStatus.STALE:
            raise StaleVersionError(f"Recommendation '{rec_id}' is stale")
        if rec.status is not RecommendationStatus.PENDING:
            raise StateConflictError(
                f"Recommendation '{rec_id}' is '{rec.status.value}', not PENDING"
            )

        alert = await self._alerts_repo.get_alert(rec.alert_id)
        if alert is None or alert.state in {AlertState.RESOLVED, AlertState.DISMISSED}:
            await self._mark_stale(rec, reason="Target alert is already resolved or dismissed")

        if rec.task_id is not None:
            task = await self._tasks_repo.get_task(rec.task_id)
            if task is None:
                await self._mark_stale(rec, reason="Target task no longer exists")
            assert task is not None
            if rec.target_task_version is not None and task.version != rec.target_task_version:
                await self._mark_stale(
                    rec,
                    reason=(
                        f"Target task version changed ({rec.target_task_version} -> {task.version})"
                    ),
                )

        current_conn_gen = self._connection_generation_getter()
        if rec.target_attempt_id is not None:
            attempt = await self._tasks_repo.get_attempt(rec.target_attempt_id)
            if attempt is None or attempt.lease_generation != rec.target_generation:
                await self._mark_stale(
                    rec,
                    reason="Target attempt ended or lease generation superseded",
                )
            assert attempt is not None
            if rec.recommendation_type in {
                SupervisorRecommendationType.PROPOSE_STEER,
                SupervisorRecommendationType.PROPOSE_INTERRUPT,
            }:
                if attempt.state is not AttemptState.ACTIVE:
                    await self._mark_stale(
                        rec, reason=f"Target attempt is '{attempt.state.value}', not ACTIVE"
                    )
                binding = await self._runtime_repo.get_active_binding_for_attempt(attempt.id)
                if binding is None or binding.generation != current_conn_gen:
                    await self._mark_stale(
                        rec, reason="Target attempt thread binding superseded or disconnected"
                    )
                turns = await self._runtime_repo.list_turns_for_attempt(attempt.id)
                active_turn = next(
                    (
                        t
                        for t in reversed(turns)
                        if t.normalized_status
                        in {TurnStatus.START_REQUESTED, TurnStatus.IN_PROGRESS}
                    ),
                    None,
                )
                if active_turn is None or (
                    rec.target_turn_id is not None
                    and active_turn.codex_turn_id != rec.target_turn_id
                    and active_turn.id != rec.target_turn_id
                ):
                    await self._mark_stale(rec, reason="Target turn is no longer active")
        elif rec.target_generation > 0 and rec.target_generation != current_conn_gen:
            await self._mark_stale(rec, reason="Target runtime connection generation superseded")

        executed_action, result_ref = await execute_approved_recommendation(
            rec,
            actor=actor,
            reason=reason,
            tasks_repo=self._tasks_repo,
            projects_repo=self._projects_repo,
            gates_repo=self._gates_repo,
            turn_controls=self._turn_controls,
            task_lifecycle=self._task_lifecycle,
            handoff_service=self._handoff_service,
            replan_service=self._replan_service,
            gate_service=self._gate_service,
            policy_for_project_task=self._policy_for_project_task,
        )
        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            updated = await self._alerts_repo.update_recommendation_status(
                tx,
                rec.id,
                status=RecommendationStatus.APPROVED,
                decided_by=actor,
                decision_reason=reason or rec.payload.reason,
                decision_ref=result_ref,
                now=now,
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="supervisor.recommendation.approved",
                target=rec.id,
                reason=f"Executed {executed_action} ({result_ref or ''})",
                created_at=now,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="supervisor.recommendation.decided",
                source="orchestrator.supervisor",
                scope=EventScope(
                    run_id=updated.run_id,
                    task_id=updated.task_id,
                    attempt_id=updated.target_attempt_id,
                ),
                payload={
                    "recommendation": updated.model_dump(by_alias=True, mode="json"),
                    "executedAction": executed_action,
                    "resultRef": result_ref,
                },
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return build_action_response(
            updated, executed_action=executed_action, result_ref=result_ref
        )

    async def reject_recommendation(
        self,
        rec_id: str,
        *,
        actor: str,
        reason: str,
    ) -> RecommendationView:
        """Reject a PENDING Supervisor recommendation with audit and SSE emission."""
        async with self._lock_recommendation(rec_id):
            rec = await self._alerts_repo.get_recommendation(rec_id)
            if rec is None:
                raise NotFoundError(f"Recommendation '{rec_id}' not found")
            if rec.status is RecommendationStatus.STALE:
                raise StaleVersionError(f"Recommendation '{rec_id}' is stale")
            if rec.status is not RecommendationStatus.PENDING:
                raise StateConflictError(
                    f"Recommendation '{rec_id}' is '{rec.status.value}', not PENDING"
                )
            now = datetime.now(UTC)
            async with self._db.write_tx() as tx:
                updated = await self._alerts_repo.update_recommendation_status(
                    tx,
                    rec_id,
                    status=RecommendationStatus.REJECTED,
                    decided_by=actor,
                    decision_reason=reason,
                    now=now,
                )
                await self._audit_repo.append(
                    tx,
                    actor=actor,
                    action="supervisor.recommendation.rejected",
                    target=rec_id,
                    reason=reason,
                    created_at=now,
                )
                env = await self._broker.emit_in_tx(
                    tx,
                    event_type="supervisor.recommendation.decided",
                    source="orchestrator.supervisor",
                    scope=EventScope(
                        run_id=updated.run_id,
                        task_id=updated.task_id,
                        attempt_id=updated.target_attempt_id,
                    ),
                    payload={"recommendation": updated.model_dump(by_alias=True, mode="json")},
                )
            if env is not None:
                self._broker.publish_envelope(env)
            return updated
