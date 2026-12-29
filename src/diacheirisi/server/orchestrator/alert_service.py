"""Deterministic detector evaluation, alert lifecycle, risk scoring, and auto-pause."""

from __future__ import annotations

import asyncio
import contextlib
from collections import deque
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, assert_never

import structlog

from diacheirisi.core.detectors import (
    CommandFailureFact,
    FileOverlapFact,
    ScopeViolationFact,
    UnexpectedChangeFact,
    compute_risk_score,
    evaluate_detectors,
)
from diacheirisi.schemas.api import AlertsListResponse
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.enums import (
    AlertSeverity,
    AlertState,
    GateResult,
    SessionCompleteness,
    Severity,
    UsageStatus,
)
from diacheirisi.schemas.errors import DiacheirisiError
from diacheirisi.schemas.events import EventScope
from diacheirisi.schemas.supervisor import AlertView
from diacheirisi.server.orchestrator._alert_facts import (
    ActiveTurnTracker,
    collect_detector_facts,
)
from diacheirisi.server.orchestrator.notification_service import NotificationService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.alerts import AlertRepository
from diacheirisi.store.repos.approvals import ApprovalRepository
from diacheirisi.store.repos.budgets import BudgetRepository
from diacheirisi.store.repos.external_sessions import ExternalSessionRepository
from diacheirisi.store.repos.gates import GateRepository
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.tasks import TaskRepository
from diacheirisi.store.repos.usage import UsageRepository

_LOG = structlog.get_logger(__name__)
_TIMER_INTERVAL_SECONDS = 15.0
_TIMER_DEBOUNCE_SECONDS = 60.0


def _map_event_severity(severity: AlertSeverity) -> Severity:
    """Map AlertSeverity to EventEnvelope Severity."""
    match severity:
        case AlertSeverity.INFO:
            return Severity.INFO
        case AlertSeverity.WARNING:
            return Severity.WARNING
        case AlertSeverity.HIGH:
            return Severity.ERROR
        case AlertSeverity.CRITICAL:
            return Severity.CRITICAL
        case _ as unreachable:
            assert_never(unreachable)


def _map_action_state(action: Literal["acknowledge", "dismiss", "resolve"]) -> AlertState:
    """Map AlertActionRequest action literal into target AlertState."""
    match action:
        case "acknowledge":
            return AlertState.ACKNOWLEDGED
        case "dismiss":
            return AlertState.DISMISSED
        case "resolve":
            return AlertState.RESOLVED
        case _ as unreachable:
            assert_never(unreachable)


class AlertService:
    """Evaluates deterministic detectors, manages alert lifecycle, and isolates auto-pause."""

    def __init__(
        self,
        *,
        db: Database,
        data_dir: Path,
        alerts_repo: AlertRepository,
        projects_repo: ProjectRepository,
        tasks_repo: TaskRepository,
        runtime_repo: RuntimeRepository,
        approvals_repo: ApprovalRepository,
        gates_repo: GateRepository,
        budgets_repo: BudgetRepository,
        usage_repo: UsageRepository,
        external_repo: ExternalSessionRepository,
        audit_repo: AuditRepository,
        broker: EventBroker,
        config_getter: Callable[[], DiacheirisiConfig],
        runtime_healthy_getter: Callable[[], tuple[bool, str | None]],
        notification_service: NotificationService,
        supervisor_cb: Callable[[AlertView], Awaitable[object]] | None = None,
        scheduler_wakeup_cb: Callable[[], None] | None = None,
        disk_usage_getter: Callable[[Path], int] | None = None,
        now_getter: Callable[[], datetime] | None = None,
    ) -> None:
        """Initialize AlertService with detector dependencies, notifications, and supervisor."""
        self._db = db
        self._data_dir = data_dir
        self._alerts_repo = alerts_repo
        self._projects_repo = projects_repo
        self._tasks_repo = tasks_repo
        self._runtime_repo = runtime_repo
        self._approvals_repo = approvals_repo
        self._gates_repo = gates_repo
        self._budgets_repo = budgets_repo
        self._usage_repo = usage_repo
        self._external_repo = external_repo
        self._audit_repo = audit_repo
        self._broker = broker
        self._config_getter = config_getter
        self._runtime_healthy_getter = runtime_healthy_getter
        self._notification_service = notification_service
        self._supervisor_cb = supervisor_cb
        self._scheduler_wakeup_cb = scheduler_wakeup_cb
        self._disk_usage_getter = disk_usage_getter
        self._now_getter = now_getter or (lambda: datetime.now(UTC))

        self._command_failures: deque[CommandFailureFact] = deque(maxlen=500)
        self._scope_violations: deque[ScopeViolationFact] = deque(maxlen=200)
        self._file_overlaps: deque[FileOverlapFact] = deque(maxlen=200)
        self._unexpected_changes: deque[UnexpectedChangeFact] = deque(maxlen=200)
        self._active_turns: dict[str, ActiveTurnTracker] = {}

        # Track open/acknowledged CRITICAL alerts that requested auto-pause (Finding 6).
        self._global_auto_pause_ids: set[str] = set()
        self._run_auto_pause_ids: dict[str, set[str]] = {}
        self._timer_last_seen: dict[str, datetime] = {}
        self._eval_lock = asyncio.Lock()
        self._stop_event = asyncio.Event()
        self._stopping = False
        self._timer_task: asyncio.Task[None] | None = None
        self._supervisor_tasks: set[asyncio.Task[None]] = set()

    def bind_callbacks(
        self,
        *,
        supervisor_cb: Callable[[AlertView], Awaitable[object]] | None = None,
        scheduler_wakeup_cb: Callable[[], None] | None = None,
    ) -> None:
        """Bind SupervisorService and SchedulerService callbacks after context wiring."""
        if supervisor_cb is not None:
            self._supervisor_cb = supervisor_cb
        if scheduler_wakeup_cb is not None:
            self._scheduler_wakeup_cb = scheduler_wakeup_cb

    async def rehydrate_auto_pause(self) -> None:
        """Restore active critical auto-pause state from persisted OPEN/ACKNOWLEDGED alerts."""
        self._global_auto_pause_ids.clear()
        self._run_auto_pause_ids.clear()
        for state in (AlertState.OPEN, AlertState.ACKNOWLEDGED):
            alerts = await self._alerts_repo.list_alerts(
                state=state, severity=AlertSeverity.CRITICAL
            )
            for alert in alerts:
                if alert.auto_paused_admission:
                    self._register_auto_pause(alert)

    def has_active_auto_pause(self, run_id: str | None = None) -> bool:
        """Return True if an active CRITICAL alert pauses admission globally or for run_id."""
        if self._global_auto_pause_ids:
            return True
        if run_id is not None:
            return bool(self._run_auto_pause_ids.get(run_id))
        return any(bool(ids) for ids in self._run_auto_pause_ids.values())

    def _register_auto_pause(self, alert: AlertView) -> None:
        """Track an active critical alert holding admission paused."""
        if alert.run_id is None:
            self._global_auto_pause_ids.add(alert.id)
        else:
            self._run_auto_pause_ids.setdefault(alert.run_id, set()).add(alert.id)

    def _unregister_auto_pause(self, alert_id: str, run_id: str | None) -> None:
        """Remove an alert ID from active auto-pause tracking."""
        self._global_auto_pause_ids.discard(alert_id)
        if run_id is not None:
            ids = self._run_auto_pause_ids.get(run_id)
            if ids is not None:
                ids.discard(alert_id)
                if not ids:
                    self._run_auto_pause_ids.pop(run_id, None)

    def start(self, *, interval_seconds: float = _TIMER_INTERVAL_SECONDS) -> None:
        """Start the bounded 15s periodic detector timer."""
        if self._timer_task is not None and not self._timer_task.done():
            return
        self._stopping = False
        self._stop_event.clear()
        self._timer_task = asyncio.create_task(self._timer_loop(max(0.05, interval_seconds)))

    async def stop(self) -> None:
        """Stop the periodic detector timer and drain non-blocking supervisor tasks."""
        self._stopping = True
        self._stop_event.set()
        if self._timer_task is not None and not self._timer_task.done():
            try:
                await asyncio.wait_for(asyncio.shield(self._timer_task), timeout=2.0)
            except TimeoutError:
                self._timer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._timer_task
        self._timer_task = None
        pending = [t for t in self._supervisor_tasks if not t.done()]
        if pending:
            _, still_running = await asyncio.wait(pending, timeout=2.0)
            for task in still_running:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        self._supervisor_tasks.clear()

    async def _timer_loop(self, interval_seconds: float) -> None:
        """Periodically evaluate time-based detectors every 15s without mid-tx cancellation."""
        while not self._stopping:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval_seconds)
            if self._stopping:
                break
            try:
                await self.evaluate_now(from_timer=True)
            except DiacheirisiError as exc:
                _LOG.warning("alert.timer_eval_failed", code=exc.code, error=exc.message)

    def on_turn_started(
        self,
        *,
        attempt_id: str,
        task_id: str,
        run_id: str,
        project_id: str,
        turn_id: str,
        now_ms: int | None = None,
    ) -> None:
        """Register an active attempt turn for no_progress and command_overtime tracking."""
        ts_ms = now_ms if now_ms is not None else int(self._now_getter().timestamp() * 1000)
        self._active_turns[turn_id] = ActiveTurnTracker(
            attempt_id=attempt_id,
            task_id=task_id,
            run_id=run_id,
            project_id=project_id,
            turn_id=turn_id,
            last_progress_at_ms=ts_ms,
        )

    def on_turn_progress(
        self,
        turn_id: str,
        *,
        now_ms: int | None = None,
        command_started_item_id: str | None = None,
        command_label: str | None = None,
        command_completed_item_id: str | None = None,
        evidence_ref: str | None = None,
    ) -> None:
        """Update last-progress timestamp and active command state for a running turn."""
        tracker = self._active_turns.get(turn_id)
        if tracker is None:
            return
        ts_ms = now_ms if now_ms is not None else int(self._now_getter().timestamp() * 1000)
        tracker.last_progress_at_ms = ts_ms
        if command_started_item_id is not None:
            tracker.active_command_item_id = command_started_item_id
            tracker.active_command_started_at_ms = ts_ms
            tracker.active_command_label = command_label
        if (
            command_completed_item_id is not None
            and tracker.active_command_item_id == command_completed_item_id
        ):
            tracker.active_command_item_id = None
            tracker.active_command_started_at_ms = None
            tracker.active_command_label = None
        if evidence_ref is not None and evidence_ref not in tracker.evidence_refs:
            tracker.evidence_refs = (*tracker.evidence_refs[-9:], evidence_ref)

    def on_turn_completed(self, turn_id: str) -> None:
        """Stop tracking a turn once it reaches a terminal state."""
        self._active_turns.pop(turn_id, None)

    def record_command_failure(self, fact: CommandFailureFact) -> None:
        """Record a failed command execution for repeated_failure detection."""
        self._command_failures.append(fact)

    def record_scope_violation(self, fact: ScopeViolationFact) -> None:
        """Record an out-of-scope or denied-path write violation."""
        self._scope_violations.append(fact)

    def record_file_overlap(self, fact: FileOverlapFact) -> None:
        """Record overlapping write reservations or candidate diffs."""
        self._file_overlaps.append(fact)

    def record_unexpected_change(self, fact: UnexpectedChangeFact) -> None:
        """Record an unexpected workspace quarantine, external change, or divergence."""
        self._unexpected_changes.append(fact)

    async def _should_auto_pause(self, severity: AlertSeverity, run_id: str | None) -> bool:
        """Determine whether a CRITICAL finding should activate admission auto-pause."""
        if severity is not AlertSeverity.CRITICAL:
            return False
        cfg = self._config_getter()
        if cfg.policy.auto_pause_on_critical_alert:
            return True
        if run_id is not None:
            run = await self._projects_repo.get_run(run_id)
            if run is not None and bool(
                run.policy_overrides.get("autoPauseOnCriticalAlert", False)
            ):
                return True
        return False

    async def evaluate_now(self, *, from_timer: bool = False) -> tuple[AlertView, ...]:
        """Run all 11 deterministic detectors, persist/emit alerts, and dispatch side effects."""
        async with self._eval_lock:
            now = self._now_getter()
            now_ms = int(now.timestamp() * 1000)
            cfg = self._config_getter()
            healthy, disc_reason = self._runtime_healthy_getter()
            facts = await collect_detector_facts(
                now_ms=now_ms,
                data_dir=self._data_dir,
                config=cfg,
                runtime_healthy=healthy,
                runtime_disconnected_reason=disc_reason,
                tasks_repo=self._tasks_repo,
                runtime_repo=self._runtime_repo,
                approvals_repo=self._approvals_repo,
                gates_repo=self._gates_repo,
                budgets_repo=self._budgets_repo,
                active_turns=tuple(self._active_turns.values()),
                command_failures=tuple(self._command_failures),
                scope_violations=tuple(self._scope_violations),
                file_overlaps=tuple(self._file_overlaps),
                unexpected_changes=tuple(self._unexpected_changes),
                disk_usage_getter=self._disk_usage_getter,
            )
            findings = evaluate_detectors(facts, cfg.monitoring)
            persisted: list[AlertView] = []
            paused_added = False

            for finding in findings:
                existing = await self._alerts_repo.get_alert_by_fingerprint(finding.fingerprint)
                if from_timer and existing is not None:
                    if existing.state in {AlertState.OPEN, AlertState.ACKNOWLEDGED}:
                        last_t = self._timer_last_seen.get(finding.fingerprint)
                        if (
                            last_t is not None
                            and (now - last_t).total_seconds() < _TIMER_DEBOUNCE_SECONDS
                        ):
                            continue
                    self._timer_last_seen[finding.fingerprint] = now

                auto_pause = await self._should_auto_pause(finding.severity, finding.run_id)
                reopened = existing is not None and existing.state in {
                    AlertState.RESOLVED,
                    AlertState.DISMISSED,
                }
                is_new = existing is None
                event_type = (
                    "alert.opened"
                    if is_new
                    else ("alert.reopened" if reopened else "alert.updated")
                )
                async with self._db.write_tx() as tx:
                    alert = await self._alerts_repo.upsert_alert(
                        tx,
                        fingerprint=finding.fingerprint,
                        detector_key=finding.detector_key,
                        detector_version=finding.detector_version,
                        target_ref=finding.target_ref,
                        severity=finding.severity,
                        confidence=finding.confidence,
                        title=finding.title,
                        summary=finding.summary,
                        project_id=finding.project_id,
                        run_id=finding.run_id,
                        task_id=finding.task_id,
                        attempt_id=finding.attempt_id,
                        evidence_refs=finding.evidence_refs,
                        metrics=finding.metrics,
                        auto_paused_admission=auto_pause,
                        now=now,
                    )
                    if auto_pause and (is_new or reopened):
                        await self._audit_repo.append(
                            tx,
                            actor="system:alert",
                            action="alert.auto_pause",
                            target=alert.id,
                            reason=f"Critical alert '{alert.detector_key.value}' paused admission",
                            created_at=now,
                        )
                    env = await self._broker.emit_in_tx(
                        tx,
                        event_type=event_type,
                        source="orchestrator.alert",
                        scope=EventScope(
                            project_id=alert.project_id,
                            run_id=alert.run_id,
                            task_id=alert.task_id,
                            attempt_id=alert.attempt_id,
                        ),
                        payload={"alert": alert.model_dump(by_alias=True, mode="json")},
                        severity=_map_event_severity(alert.severity),
                    )
                if env is not None:
                    self._broker.publish_envelope(env)
                if alert.auto_paused_admission and alert.state in {
                    AlertState.OPEN,
                    AlertState.ACKNOWLEDGED,
                }:
                    self._register_auto_pause(alert)
                    paused_added = True
                persisted.append(alert)

                if is_new or reopened:
                    await self._notification_service.notify_for_alert(alert, now=now)
                    self._schedule_supervisor(alert)

            if paused_added and self._scheduler_wakeup_cb is not None:
                self._scheduler_wakeup_cb()
            return tuple(persisted)

    def _schedule_supervisor(self, alert: AlertView) -> None:
        """Trigger non-blocking Supervisor assessment for significant opened/reopened alerts."""
        if self._stopping or self._supervisor_cb is None:
            return
        if alert.severity not in {
            AlertSeverity.WARNING,
            AlertSeverity.HIGH,
            AlertSeverity.CRITICAL,
        }:
            return

        async def _run() -> None:
            """Execute non-blocking supervisor callback and swallow expected guard errors."""
            try:
                assert self._supervisor_cb is not None
                await self._supervisor_cb(alert)
            except DiacheirisiError as exc:
                _LOG.info("alert.supervisor_skipped", alert_id=alert.id, reason=exc.message)
            except Exception as exc:
                _LOG.warning("alert.supervisor_failed", alert_id=alert.id, error=str(exc))

        task = asyncio.create_task(_run())
        self._supervisor_tasks.add(task)
        task.add_done_callback(self._supervisor_tasks.discard)

    async def transition_alert_action(
        self,
        alert_id: str,
        *,
        action: Literal["acknowledge", "dismiss", "resolve"],
        expected_version: int,
        actor: str,
        reason: str = "",
    ) -> AlertView:
        """Acknowledge, dismiss, or resolve an alert and restore admission if critical cleared."""
        next_state = _map_action_state(action)
        now = self._now_getter()
        event_type = "alert.resolved" if next_state is AlertState.RESOLVED else "alert.updated"
        async with self._db.write_tx() as tx:
            updated = await self._alerts_repo.transition_alert(
                tx,
                alert_id,
                expected_version=expected_version,
                next_state=next_state,
                actor=actor,
                reason=reason or f"Alert {action}",
                now=now,
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action=f"alert.{action}",
                target=alert_id,
                reason=reason or f"Alert {action}",
                created_at=now,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type=event_type,
                source="orchestrator.alert",
                scope=EventScope(
                    project_id=updated.project_id,
                    run_id=updated.run_id,
                    task_id=updated.task_id,
                    attempt_id=updated.attempt_id,
                ),
                payload={"alert": updated.model_dump(by_alias=True, mode="json")},
                severity=Severity.INFO,
            )
        if env is not None:
            self._broker.publish_envelope(env)

        was_paused = self.has_active_auto_pause()
        if next_state in {AlertState.RESOLVED, AlertState.DISMISSED}:
            self._unregister_auto_pause(updated.id, updated.run_id)
        if was_paused and not self.has_active_auto_pause() and self._scheduler_wakeup_cb:
            self._scheduler_wakeup_cb()
        return updated

    async def list_alerts_with_risk(
        self,
        *,
        state: AlertState | None = None,
        severity: AlertSeverity | None = None,
        run_id: str | None = None,
        task_id: str | None = None,
    ) -> AlertsListResponse:
        """List filtered alerts alongside deduplicated 0-100 risk score and critical count."""
        alerts = await self._alerts_repo.list_alerts(
            state=state,
            severity=severity,
            run_id=run_id,
            task_id=task_id,
        )
        all_open = await self._alerts_repo.list_alerts(state=AlertState.OPEN)
        all_ack = await self._alerts_repo.list_alerts(state=AlertState.ACKNOWLEDGED)
        score_alerts = [
            a
            for a in (*all_open, *all_ack)
            if (run_id is None or a.run_id == run_id) and (task_id is None or a.task_id == task_id)
        ]

        healthy, _ = self._runtime_healthy_getter()
        turn_usages = await self._usage_repo.list_turn_usage()
        has_unknown_usage = any(u.status is UsageStatus.UNKNOWN for u in turn_usages)
        gate_runs = await self._gates_repo.list_gate_runs(run_id=run_id, include_stale=False)
        missing_gate_evidence = any(
            g.result in {GateResult.UNKNOWN.value, GateResult.ERROR.value} for g in gate_runs
        )
        ext_sessions = await self._external_repo.list_external_sessions()
        observed_unreliable = any(
            s.completeness is SessionCompleteness.UNRELIABLE for s in ext_sessions
        )
        risk = compute_risk_score(
            score_alerts,
            runtime_connected=healthy,
            has_unknown_usage=has_unknown_usage,
            missing_gate_evidence=missing_gate_evidence,
            observed_unreliable=observed_unreliable,
        )
        open_critical = await self._alerts_repo.count_open_critical()
        return AlertsListResponse(
            alerts=tuple(alerts),
            risk_score=risk,
            open_critical_count=open_critical,
        )
