"""Alert inbox, risk score, Codex Supervisor assessment, and OS notifications routes."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Request, Response

from diacheirisi.schemas.api import (
    AlertActionRequest,
    AlertResponse,
    AlertsListResponse,
    AssessAlertRequest,
    DecideRecommendationRequest,
    NotificationsStateResponse,
    RecommendationActionResponse,
    RecommendationResponse,
    RecommendationsListResponse,
    SnoozeNotificationsRequest,
)
from diacheirisi.schemas.enums import AlertSeverity, AlertState, RecommendationStatus
from diacheirisi.server.context import get_ctx, idempotent_mutation, require_actor
from diacheirisi.server.middleware import parse_if_match_version

router = APIRouter(tags=["alerts-supervisor"])


@router.get("/alerts", response_model=AlertsListResponse)
async def list_alerts(
    request: Request,
    state: AlertState | None = None,
    severity: AlertSeverity | None = None,
    run_id: str | None = Query(default=None, alias="runId"),
    task_id: str | None = Query(default=None, alias="taskId"),
    _actor: str = Depends(require_actor),
) -> AlertsListResponse:
    """List alerts alongside deduplicated 0-100 risk score and open critical count."""
    ctx = get_ctx(request)
    return await ctx.alert_service.list_alerts_with_risk(
        state=state,
        severity=severity,
        run_id=run_id,
        task_id=task_id,
    )


@router.post("/alerts/{alert_id}/actions", response_model=AlertResponse)
async def act_on_alert(
    request: Request,
    alert_id: str,
    body: AlertActionRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Acknowledge, dismiss, or resolve an alert with If-Match optimistic concurrency."""
    ctx = get_ctx(request)
    expected_version = parse_if_match_version(request)
    route = f"POST:/api/v1/alerts/{alert_id}/actions"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        updated = await ctx.alert_service.transition_alert_action(
            alert_id,
            action=body.action,
            expected_version=expected_version,
            actor=actor,
            reason=body.reason,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=AlertResponse(alert=updated).model_dump_json(by_alias=True),
        )


@router.post("/supervisor/assess", response_model=RecommendationResponse)
async def assess_alert_with_supervisor(
    request: Request,
    body: AssessAlertRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Explicitly trigger read-only Codex Supervisor assessment for an alert."""
    ctx = get_ctx(request)
    route = "POST:/api/v1/supervisor/assess"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        rec = await ctx.supervisor_service.assess_alert(
            body.alert_id,
            actor=actor,
            explicit=True,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=RecommendationResponse(recommendation=rec).model_dump_json(by_alias=True),
        )


@router.get("/recommendations", response_model=RecommendationsListResponse)
async def list_recommendations(
    request: Request,
    alert_id: str | None = Query(default=None, alias="alertId"),
    run_id: str | None = Query(default=None, alias="runId"),
    status: RecommendationStatus | None = None,
    _actor: str = Depends(require_actor),
) -> RecommendationsListResponse:
    """List Supervisor recommendations filtered by alertId, runId, or status."""
    ctx = get_ctx(request)
    recs = await ctx.alerts_repo.list_recommendations(
        alert_id=alert_id,
        run_id=run_id,
        status=status,
    )
    return RecommendationsListResponse(recommendations=tuple(recs))


@router.post("/recommendations/{rec_id}/approve", response_model=RecommendationActionResponse)
async def approve_recommendation(
    request: Request,
    rec_id: str,
    body: DecideRecommendationRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Approve a pending Supervisor recommendation and route execution via normal controls."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/recommendations/{rec_id}/approve"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        outcome = await ctx.supervisor_service.approve_recommendation(
            rec_id,
            actor=actor,
            reason=body.reason,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=outcome.model_dump_json(by_alias=True),
        )


@router.post("/recommendations/{rec_id}/reject", response_model=RecommendationResponse)
async def reject_recommendation(
    request: Request,
    rec_id: str,
    body: DecideRecommendationRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Reject a pending Supervisor recommendation with audit trail."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/recommendations/{rec_id}/reject"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        rec = await ctx.supervisor_service.reject_recommendation(
            rec_id,
            actor=actor,
            reason=body.reason,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=RecommendationResponse(recommendation=rec).model_dump_json(by_alias=True),
        )


@router.get("/notifications", response_model=NotificationsStateResponse)
async def get_notifications_state(
    request: Request,
    _actor: str = Depends(require_actor),
) -> NotificationsStateResponse:
    """Return local OS notification opt-in capability, snooze state, and critical badge count."""
    ctx = get_ctx(request)
    return await ctx.notification_service.get_state()


@router.post("/notifications/snooze", response_model=NotificationsStateResponse)
async def snooze_notifications(
    request: Request,
    body: SnoozeNotificationsRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Snooze non-critical OS notifications for `minutes` (0 clears active snooze)."""
    ctx = get_ctx(request)
    route = "POST:/api/v1/notifications/snooze"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        state = await ctx.notification_service.snooze(
            minutes=body.minutes,
            actor=actor,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=state.model_dump_json(by_alias=True),
        )
