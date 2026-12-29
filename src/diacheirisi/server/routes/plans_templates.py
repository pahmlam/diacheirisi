"""Plan authoring, revisions, workflow templates, and approval-gated replanning routes."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Literal

from fastapi import APIRouter, Depends, Query, Request, Response

from diacheirisi.core.dag import (
    BUILT_IN_GATE_NAMES,
    compute_workflow_hash,
    validate_workflow_definition,
)
from diacheirisi.core.workflow_io import (
    export_workflow_json,
    export_workflow_yaml,
    import_workflow_text,
)
from diacheirisi.schemas.api import (
    ApprovePlanRequest,
    CreateDraftRunRequest,
    CreateReplanRequest,
    DecideReplanRequest,
    ExportTemplateResponse,
    GeneratePlanRequest,
    ImportTemplateRequest,
    PlanRevisionResponse,
    PlanRevisionsListResponse,
    ReplanProposalResponse,
    RevisePlanRequest,
    RunDetailResponse,
    WorkflowTemplateResponse,
    WorkflowTemplatesListResponse,
)
from diacheirisi.schemas.enums import TemplateCategory
from diacheirisi.schemas.errors import NotFoundError, WorkflowInvalidError
from diacheirisi.schemas.planner import WorkflowTemplateView
from diacheirisi.schemas.workflow import WorkflowDefinition
from diacheirisi.server.context import get_ctx, idempotent_mutation, require_actor
from diacheirisi.store.repos.templates import WorkflowTemplateRecord

router = APIRouter(tags=["plans-templates"])


def _to_template_view(rec: WorkflowTemplateRecord) -> WorkflowTemplateView:
    """Convert a store WorkflowTemplateRecord into API WorkflowTemplateView."""
    definition = WorkflowDefinition.model_validate_json(rec.definition_json)
    return WorkflowTemplateView(
        id=rec.id,
        name=rec.name,
        category=TemplateCategory(rec.category),
        version=rec.version,
        description=rec.description,
        definition=definition,
        definition_hash=rec.definition_hash,
        is_builtin=rec.is_builtin,
        created_by=rec.created_by,
        created_at=rec.created_at,
        updated_at=rec.updated_at,
    )


@router.post("/runs/draft", status_code=201, response_model=RunDetailResponse)
async def create_draft_run(
    request: Request,
    body: CreateDraftRunRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Create a DRAFT workflow run before read-only planner generation."""
    ctx = get_ctx(request)
    route = "POST:/api/v1/runs/draft"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        detail = await ctx.planner_service.create_draft_run(body, actor=actor)
        return await mut.commit_response(
            status_code=201,
            body_json=detail.model_dump_json(by_alias=True),
        )


@router.post("/runs/{run_id}/plan/generate", response_model=PlanRevisionResponse)
async def generate_plan(
    request: Request,
    run_id: str,
    body: GeneratePlanRequest | None = None,
    actor: str = Depends(require_actor),
) -> Response:
    """Run read-only Codex planner with <=2 bounded repair turns to generate a plan revision."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/runs/{run_id}/plan/generate"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        req = GeneratePlanRequest() if body is None else body
        resp = await ctx.planner_service.generate_plan(run_id, req, actor=actor)
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.post("/runs/{run_id}/plan/revise", response_model=PlanRevisionResponse)
async def revise_plan(
    request: Request,
    run_id: str,
    body: RevisePlanRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Create a new plan revision from direct user edits or a planner revision turn."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/runs/{run_id}/plan/revise"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        resp = await ctx.planner_service.revise_plan(run_id, body, actor=actor)
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.post("/runs/{run_id}/approve-plan", response_model=RunDetailResponse)
async def approve_plan(
    request: Request,
    run_id: str,
    body: ApprovePlanRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Approve a validated plan revision matching expected revision/hash and start execution."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/runs/{run_id}/approve-plan"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        detail = await ctx.planner_service.approve_plan(run_id, body, actor=actor)
        return await mut.commit_response(
            status_code=200,
            body_json=detail.model_dump_json(by_alias=True),
        )


@router.get("/runs/{run_id}/plan/revisions", response_model=PlanRevisionsListResponse)
async def list_plan_revisions(
    request: Request,
    run_id: str,
    _actor: str = Depends(require_actor),
) -> PlanRevisionsListResponse:
    """List all plan revisions, diffs, and validation results for a run."""
    ctx = get_ctx(request)
    revisions = await ctx.planner_service.list_plan_revisions(run_id)
    return PlanRevisionsListResponse(revisions=tuple(revisions))


@router.get("/templates", response_model=WorkflowTemplatesListResponse)
async def list_templates(
    request: Request,
    category: TemplateCategory | None = None,
    _actor: str = Depends(require_actor),
) -> WorkflowTemplatesListResponse:
    """List built-in and custom workflow templates, optionally filtered by category."""
    ctx = get_ctx(request)
    rows = await ctx.templates_repo.list_templates(
        category=None if category is None else category.value
    )
    return WorkflowTemplatesListResponse(templates=tuple(_to_template_view(r) for r in rows))


@router.post("/templates", status_code=201, response_model=WorkflowTemplateResponse)
async def import_template(
    request: Request,
    body: ImportTemplateRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Safely parse, validate, and persist a workflow template (incrementing version if needed)."""
    ctx = get_ctx(request)
    route = "POST:/api/v1/templates"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        if body.definition is not None:
            definition = body.definition
        elif body.raw_text is not None:
            fmt_lit: Literal["json", "yaml"] = "json" if body.format == "json" else "yaml"
            definition = import_workflow_text(body.raw_text, fmt=fmt_lit)
        else:
            raise WorkflowInvalidError("Either 'definition' or 'rawText' must be provided")

        val = validate_workflow_definition(
            definition,
            known_gates=BUILT_IN_GATE_NAMES,
            allow_code_condition=True,
        )
        if not val.valid:
            raise WorkflowInvalidError(
                val.errors[0].message if val.errors else "Template workflow validation failed",
                details={"errors": [e.model_dump(by_alias=True) for e in val.errors]},
            )

        existing = await ctx.templates_repo.get_template_by_name(body.name)
        next_ver = (existing.version + 1) if existing is not None else 1
        def_hash = compute_workflow_hash(definition)
        now = datetime.now(UTC)
        async with ctx.db.write_tx() as tx:
            rec = await ctx.templates_repo.create_template(
                tx,
                name=body.name,
                category=body.category.value,
                version=next_ver,
                description=body.description or definition.description,
                definition_json=definition.model_dump_json(by_alias=True),
                definition_hash=def_hash,
                is_builtin=False,
                created_by=actor,
                now=now,
            )
            await ctx.audit.append(
                tx,
                actor=actor,
                action="template.created",
                target=rec.id,
                reason=f"Imported template '{body.name}' v{next_ver}",
            )
        resp = WorkflowTemplateResponse(template=_to_template_view(rec))
        return await mut.commit_response(
            status_code=201,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.get("/templates/{template_id}/export", response_model=ExportTemplateResponse)
async def export_template(
    request: Request,
    template_id: str,
    fmt: Literal["json", "yaml"] = Query(default="yaml", alias="format"),
    _actor: str = Depends(require_actor),
) -> ExportTemplateResponse:
    """Export a persisted workflow template in deterministic JSON or YAML format."""
    ctx = get_ctx(request)
    rec = await ctx.templates_repo.get_template(template_id)
    if rec is None:
        raise NotFoundError(f"Workflow template '{template_id}' not found")
    definition = WorkflowDefinition.model_validate_json(rec.definition_json)
    content = (
        export_workflow_json(definition) if fmt == "json" else export_workflow_yaml(definition)
    )
    return ExportTemplateResponse(
        template_id=rec.id,
        name=rec.name,
        version=rec.version,
        format=fmt,
        content=content,
    )


@router.post("/runs/{run_id}/replan", response_model=ReplanProposalResponse)
async def propose_replan(
    request: Request,
    run_id: str,
    body: CreateReplanRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Propose a bounded replan for an active workflow run."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/runs/{run_id}/replan"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        proposal = await ctx.replan_service.propose_replan(
            run_id,
            trigger_type=body.trigger_type,
            reason=body.reason,
            trigger_ref=body.trigger_ref,
            instruction=body.instruction,
            actor=actor,
        )
        resp = ReplanProposalResponse(proposal=proposal)
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.post("/runs/{run_id}/replan/{prop_id}/approve", response_model=RunDetailResponse)
async def approve_replan(
    request: Request,
    run_id: str,
    prop_id: str,
    body: DecideReplanRequest | None = None,
    actor: str = Depends(require_actor),
) -> Response:
    """Approve a pending replan proposal and reconcile the active DAG in-place."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/runs/{run_id}/replan/{prop_id}/approve"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        req = DecideReplanRequest() if body is None else body
        detail = await ctx.replan_service.approve_replan(
            run_id, prop_id, reason=req.reason, actor=actor
        )
        return await mut.commit_response(
            status_code=200,
            body_json=detail.model_dump_json(by_alias=True),
        )


@router.post("/runs/{run_id}/replan/{prop_id}/reject", response_model=ReplanProposalResponse)
async def reject_replan(
    request: Request,
    run_id: str,
    prop_id: str,
    body: DecideReplanRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Reject a pending replan proposal with explicit reason and audit trail."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/runs/{run_id}/replan/{prop_id}/reject"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        proposal = await ctx.replan_service.reject_replan(
            run_id, prop_id, reason=body.reason or "Rejected by user", actor=actor
        )
        resp = ReplanProposalResponse(proposal=proposal)
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )
