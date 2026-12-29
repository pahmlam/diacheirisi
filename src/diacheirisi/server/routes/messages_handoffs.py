"""Task handoff, run message bus, and STALE task resolution routes."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request, Response

from diacheirisi.schemas.api import (
    HandoffBundleResponse,
    HandoffTaskRequest,
    MessageResponse,
    MessagesListResponse,
    ResolveStaleTaskRequest,
    SendMessageRequest,
    TaskResponse,
)
from diacheirisi.schemas.enums import MessageDeliveryState, MessageType
from diacheirisi.server.context import get_ctx, idempotent_mutation, require_actor

router = APIRouter(tags=["messages-handoffs"])


@router.post("/tasks/{task_id}/handoff", response_model=HandoffBundleResponse)
async def handoff_task(
    request: Request,
    task_id: str,
    body: HandoffTaskRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Create an immutable handoff bundle, expire prior steers, and re-ready/dispatch task."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/tasks/{task_id}/handoff"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        resp = await ctx.handoff_service.handoff_task(
            task_id,
            reason=body.reason,
            to_profile_id=body.to_profile_id,
            handoff_notes=body.handoff_notes,
            actor=actor,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.get("/runs/{run_id}/messages", response_model=MessagesListResponse)
async def list_run_messages(
    request: Request,
    run_id: str,
    task_id: Annotated[str | None, Query(alias="taskId")] = None,
    msg_type: Annotated[MessageType | None, Query(alias="type")] = None,
    state: MessageDeliveryState | None = None,
    _actor: str = Depends(require_actor),
) -> MessagesListResponse:
    """List message bus records for a workflow run with optional task/type/state filters."""
    ctx = get_ctx(request)
    messages = await ctx.message_service.list_messages(
        run_id,
        task_id=task_id,
        msg_type=msg_type,
        state=state,
    )
    return MessagesListResponse(messages=tuple(messages))


@router.post("/runs/{run_id}/messages", status_code=201, response_model=MessageResponse)
async def send_run_message(
    request: Request,
    run_id: str,
    body: SendMessageRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Send a run message, answer an open question, or trigger CONTRACT_CHANGED invalidation."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/runs/{run_id}/messages"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        msg = await ctx.message_service.send_message(run_id, body, actor=actor)
        resp = MessageResponse(message=msg)
        return await mut.commit_response(
            status_code=201,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.post("/tasks/{task_id}/stale-resolve", response_model=TaskResponse)
async def resolve_stale_task(
    request: Request,
    task_id: str,
    body: ResolveStaleTaskRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Resolve a STALE or upstream-affected running task via continue or restart."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/tasks/{task_id}/stale-resolve"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        task_resp = await ctx.replan_service.resolve_stale_task(
            task_id,
            action=body.action,
            reason=body.reason,
            actor=actor,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=task_resp.model_dump_json(by_alias=True),
        )
