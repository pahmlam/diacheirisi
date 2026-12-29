"""Helper functions for Supervisor prompt construction and approved action execution."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import assert_never

from diacheirisi.core.policy import EffectivePolicy
from diacheirisi.core.redaction import redact_text
from diacheirisi.schemas.api import (
    InterruptTurnRequest,
    RecommendationActionResponse,
    SteerTurnRequest,
    TaskActionRequest,
)
from diacheirisi.schemas.domain import Project
from diacheirisi.schemas.enums import ReplanTriggerType, SupervisorRecommendationType
from diacheirisi.schemas.errors import NotFoundError, StateConflictError
from diacheirisi.schemas.supervisor import AlertView, RecommendationView
from diacheirisi.server.orchestrator._turn_controls import TurnControlService
from diacheirisi.server.orchestrator.gate_service import GateService
from diacheirisi.server.orchestrator.handoff_service import HandoffService
from diacheirisi.server.orchestrator.replan_service import ReplanService
from diacheirisi.server.orchestrator.task_service import TaskLifecycleService
from diacheirisi.store.repos.gates import GateRepository
from diacheirisi.store.repos.projects import ProjectRepository, WorkflowRunRecord
from diacheirisi.store.repos.tasks import AttemptRecord, TaskRecord, TaskRepository


def build_supervisor_prompt(
    *,
    alert: AlertView,
    task: TaskRecord | None,
    attempt: AttemptRecord | None,
    active_turn_id: str | None,
    max_tokens: int,
) -> str:
    """Build a bounded, redacted read-only prompt for SupervisorProposalSchema output."""
    lines = [
        "You are the read-only Diacheirisi Supervisor.",
        "Analyze the alert below and return ONLY valid JSON matching SupervisorProposalSchema.",
        "Never propose shell commands, URLs, permission escalations, or policy waivers.",
        f"Supervisor token budget ceiling: {max_tokens} tokens.",
        f"alertId: {alert.id}",
        f"detectorKey: {alert.detector_key.value}",
        f"severity: {alert.severity.value}",
        f"title: {redact_text(alert.title)}",
        f"summary: {redact_text(alert.summary)}",
        f"targetRef: {alert.target_ref}",
        f"occurrenceCount: {alert.occurrence_count}",
        f"metrics: {redact_text(json.dumps(alert.metrics, sort_keys=True))[:1024]}",
    ]
    if task is not None:
        lines.extend(
            [
                f"taskId: {task.id}",
                f"taskStatus: {task.status.value}",
                f"taskTitle: {redact_text(task.title)[:256]}",
                f"taskObjective: {redact_text(task.objective)[:512]}",
            ]
        )
    if attempt is not None:
        lines.extend(
            [
                f"targetAttemptId: {attempt.id}",
                f"attemptState: {attempt.state.value}",
                f"leaseGeneration: {attempt.lease_generation}",
            ]
        )
    if active_turn_id is not None:
        lines.append(f"expectedTurnId: {active_turn_id}")
    return "\n".join(lines)


async def execute_approved_recommendation(
    rec: RecommendationView,
    *,
    actor: str,
    reason: str,
    tasks_repo: TaskRepository,
    projects_repo: ProjectRepository,
    gates_repo: GateRepository,
    turn_controls: TurnControlService,
    task_lifecycle: TaskLifecycleService,
    handoff_service: HandoffService,
    replan_service: ReplanService,
    gate_service: GateService,
    policy_for_project_task: Callable[
        [Project, TaskRecord | None, WorkflowRunRecord | None], EffectivePolicy
    ],
) -> tuple[str, str | None]:
    """Route an approved Supervisor recommendation through standard control-plane services."""
    effective_reason = reason or rec.payload.reason
    rec_type = rec.recommendation_type
    match rec_type:
        case (
            SupervisorRecommendationType.NO_ACTION
            | SupervisorRecommendationType.NOTIFY
            | SupervisorRecommendationType.REQUEST_HUMAN_INPUT
        ):
            return rec_type.value, rec.alert_id
        case SupervisorRecommendationType.PROPOSE_STEER:
            if not rec.target_attempt_id or not (
                rec.payload.expected_turn_id or rec.target_turn_id
            ):
                raise StateConflictError("Recommendation missing target attempt or turn ID")
            turn_id = rec.payload.expected_turn_id or rec.target_turn_id or ""
            instruction = rec.payload.instruction or rec.payload.reason
            att = await turn_controls.steer_attempt(
                rec.target_attempt_id,
                SteerTurnRequest(expected_turn_id=turn_id, prompt=instruction),
                actor=actor,
            )
            return "attempt.steer", att.id
        case SupervisorRecommendationType.PROPOSE_INTERRUPT:
            if not rec.target_attempt_id:
                raise StateConflictError("Recommendation missing target attempt ID")
            att = await turn_controls.interrupt_attempt(
                rec.target_attempt_id,
                InterruptTurnRequest(expected_turn_id=rec.target_turn_id, reason=effective_reason),
                actor=actor,
            )
            return "attempt.interrupt", att.id
        case SupervisorRecommendationType.PROPOSE_RETRY:
            if not rec.task_id:
                raise StateConflictError("Recommendation missing target task ID")
            task = await tasks_repo.get_task(rec.task_id)
            if task is None:
                raise NotFoundError(f"Task '{rec.task_id}' not found")
            resp = await task_lifecycle.task_action(
                task.id,
                TaskActionRequest(action="retry", reason=effective_reason),
                expected_version=task.version,
                actor=actor,
                idempotency_key=f"supervisor-rec:{rec.id}",
            )
            return "task.retry", resp.id
        case SupervisorRecommendationType.PROPOSE_HANDOFF:
            if not rec.task_id:
                raise StateConflictError("Recommendation missing target task ID")
            bundle_resp = await handoff_service.handoff_task(
                rec.task_id,
                reason=effective_reason,
                handoff_notes=rec.payload.instruction or "",
                actor=actor,
            )
            return "task.handoff", bundle_resp.handoff.id
        case SupervisorRecommendationType.PROPOSE_REPLAN:
            if not rec.run_id:
                raise StateConflictError("Recommendation missing target run ID")
            prop = await replan_service.propose_replan(
                rec.run_id,
                trigger_type=ReplanTriggerType.USER_REQUEST,
                reason=effective_reason,
                trigger_ref=rec.id,
                instruction=rec.payload.instruction,
                actor=actor,
            )
            return "run.replan", prop.id
        case SupervisorRecommendationType.PROPOSE_GATE:
            runs = await gates_repo.list_gate_runs(
                run_id=rec.run_id, task_id=rec.task_id, include_stale=False
            )
            if runs:
                latest_gate = runs[-1]
                run_rec = await projects_repo.get_run(latest_gate.run_id)
                rerun = await gate_service.rerun_gate(
                    latest_gate.id,
                    policy_getter=lambda proj, tsk: policy_for_project_task(proj, tsk, run_rec),
                    actor=actor,
                    reason=effective_reason,
                )
                return "gate.rerun", rerun.id
            if rec.task_id:
                task = await tasks_repo.get_task(rec.task_id)
                if task is None:
                    raise NotFoundError(f"Task '{rec.task_id}' not found")
                await turn_controls.run_manual_scope_gate(task, actor=actor)
                return "gate.scope.manual", task.id
            raise StateConflictError("No target gate or task found to rerun")
        case _ as unreachable:
            assert_never(unreachable)


def build_action_response(
    rec: RecommendationView,
    *,
    executed_action: str,
    result_ref: str | None,
) -> RecommendationActionResponse:
    """Wrap an approved RecommendationView with its executed action metadata."""
    return RecommendationActionResponse(
        recommendation=rec,
        executed_action=executed_action,
        result_ref=result_ref,
    )
