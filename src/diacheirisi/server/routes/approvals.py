"""Approval inbox listing and explicit human decision endpoints."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request, Response

from diacheirisi.schemas.api import (
    ApprovalDecisionRequest,
    ApprovalResponse,
    ApprovalsListResponse,
)
from diacheirisi.schemas.enums import ApprovalState
from diacheirisi.schemas.errors import NotFoundError
from diacheirisi.server.context import get_ctx, idempotent_mutation, require_actor

router = APIRouter(tags=["approvals"])


@router.get("/approvals", response_model=ApprovalsListResponse)
async def list_approvals(
    request: Request,
    state: ApprovalState | None = None,
    _actor: str = Depends(require_actor),
) -> ApprovalsListResponse:
    """List approval requests, optionally filtered by ApprovalState."""
    ctx = get_ctx(request)
    items = await ctx.approvals_repo.list_approvals(state=state)
    return ApprovalsListResponse(approvals=tuple(items))


@router.get("/approvals/{approval_id}", response_model=ApprovalResponse)
async def get_approval(
    request: Request,
    approval_id: str,
    _actor: str = Depends(require_actor),
) -> ApprovalResponse:
    """Fetch a single approval record by ID."""
    ctx = get_ctx(request)
    record = await ctx.approvals_repo.get_approval(approval_id)
    if record is None:
        raise NotFoundError(f"Approval '{approval_id}' not found")
    return ApprovalResponse(approval=record)


@router.post("/approvals/{approval_id}/decision", response_model=ApprovalResponse)
async def decide_approval(
    request: Request,
    approval_id: str,
    body: ApprovalDecisionRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Submit an explicit allow_once or deny decision for a pending runtime approval."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/approvals/{approval_id}/decision"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        updated = await ctx.approval_service.submit_decision(
            approval_id,
            choice=body.decision,
            actor=actor,
            reason=body.reason,
        )
        resp_json = ApprovalResponse(approval=updated).model_dump_json(by_alias=True)
        return await mut.commit_response(status_code=200, body_json=resp_json)
