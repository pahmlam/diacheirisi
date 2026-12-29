"""Workflow definition validation, persistence, DAG run lifecycle, and manual dep routes."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Request, Response

from diacheirisi.schemas.api import (
    CreateRunRequest,
    CreateWorkflowRequest,
    RunActionRequest,
    RunDetailResponse,
    RunsListResponse,
    SatisfyManualDepRequest,
    TaskResponse,
    ValidateWorkflowRequest,
    WorkflowDefinitionResponse,
    WorkflowDefinitionsListResponse,
    WorkflowValidationResponse,
)
from diacheirisi.schemas.enums import RunStatus
from diacheirisi.server.context import get_ctx, idempotent_mutation, require_actor
from diacheirisi.server.middleware import parse_if_match_version

router = APIRouter(tags=["workflows-runs"])


@router.post("/workflows/validate", response_model=WorkflowValidationResponse)
async def validate_workflow(
    request: Request,
    body: ValidateWorkflowRequest,
    project_id: str | None = Query(default=None, alias="projectId"),
    _actor: str = Depends(require_actor),
) -> WorkflowValidationResponse:
    """Validate a DAG workflow definition without DB or Git side effects (AC-06)."""
    ctx = get_ctx(request)
    return await ctx.run_service.validate_workflow(body, project_id=project_id)


@router.get("/workflows", response_model=WorkflowDefinitionsListResponse)
async def list_workflows(
    request: Request,
    project_id: str | None = Query(default=None, alias="projectId"),
    _actor: str = Depends(require_actor),
) -> WorkflowDefinitionsListResponse:
    """List saved immutable workflow definitions optionally filtered by projectId."""
    ctx = get_ctx(request)
    items = await ctx.run_service.list_workflows(project_id=project_id)
    return WorkflowDefinitionsListResponse(workflows=tuple(items))


@router.post("/workflows", status_code=201, response_model=WorkflowDefinitionResponse)
async def create_workflow(
    request: Request,
    body: CreateWorkflowRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Validate and persist a versioned workflow definition."""
    ctx = get_ctx(request)
    route = "POST:/api/v1/workflows"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        wf = await ctx.run_service.create_workflow(body, actor=actor)
        resp = WorkflowDefinitionResponse(workflow=wf)
        return await mut.commit_response(
            status_code=201,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.get("/workflows/{workflow_id}", response_model=WorkflowDefinitionResponse)
async def get_workflow(
    request: Request,
    workflow_id: str,
    _actor: str = Depends(require_actor),
) -> WorkflowDefinitionResponse:
    """Fetch a persisted workflow definition by ID."""
    ctx = get_ctx(request)
    wf = await ctx.run_service.get_workflow(workflow_id)
    return WorkflowDefinitionResponse(workflow=wf)


@router.get("/runs", response_model=RunsListResponse)
async def list_runs(
    request: Request,
    project_id: str | None = Query(default=None, alias="projectId"),
    status: RunStatus | None = None,
    _actor: str = Depends(require_actor),
) -> RunsListResponse:
    """List workflow runs with task summary counts, blocking reasons, and token totals."""
    ctx = get_ctx(request)
    runs = await ctx.run_service.list_runs(project_id=project_id, status=status)
    return RunsListResponse(runs=tuple(runs))


@router.post("/runs", status_code=201, response_model=RunDetailResponse)
async def create_run(
    request: Request,
    body: CreateRunRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Instantiate a DAG workflow run from a frozen workflow definition."""
    ctx = get_ctx(request)
    route = "POST:/api/v1/runs"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        detail = await ctx.run_service.create_run(body, actor=actor)
        return await mut.commit_response(
            status_code=201,
            body_json=detail.model_dump_json(by_alias=True),
        )


@router.get("/runs/{run_id}", response_model=RunDetailResponse)
async def get_run_detail(
    request: Request,
    run_id: str,
    _actor: str = Depends(require_actor),
) -> RunDetailResponse:
    """Fetch full control-room detail for a workflow run."""
    ctx = get_ctx(request)
    return await ctx.run_service.get_run_detail(run_id)


@router.post("/runs/{run_id}/actions", response_model=RunDetailResponse)
async def run_action(
    request: Request,
    run_id: str,
    body: RunActionRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Execute a version-checked run control action (start, pause, resume, cancel)."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/runs/{run_id}/actions"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        expected_version = parse_if_match_version(request)
        detail = await ctx.run_service.run_action(
            run_id,
            body,
            expected_version=expected_version,
            actor=actor,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=detail.model_dump_json(by_alias=True),
        )


@router.post("/tasks/{task_id}/dependencies/{dep_id}/satisfy", response_model=TaskResponse)
async def satisfy_manual_dependency(
    request: Request,
    task_id: str,
    dep_id: str,
    body: SatisfyManualDepRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Mark a manual task dependency edge satisfied and wake scheduler."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/tasks/{task_id}/dependencies/{dep_id}/satisfy"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        task_resp = await ctx.run_service.satisfy_manual_dependency(
            task_id,
            dep_id,
            reason=body.reason,
            actor=actor,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=task_resp.model_dump_json(by_alias=True),
        )
