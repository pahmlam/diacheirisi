"""Token usage, cursor event queries, SSE streaming, artifacts, and operations routes."""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, Depends, Query, Request, Response
from sse_starlette.sse import EventSourceResponse

from diacheirisi.schemas.api import (
    ArtifactGetResponse,
    ArtifactSummary,
    EventListResponse,
    OperationStatusResponse,
    PromptUsageHistoryResponse,
    TurnUsageListResponse,
    UsageAggregatesResponse,
    UsageExportResponse,
)
from diacheirisi.schemas.domain import TurnUsageRecord
from diacheirisi.schemas.errors import NotFoundError, ValidationError
from diacheirisi.server.context import get_ctx, require_actor

router = APIRouter(tags=["usage-events"])


@router.get("/usage/turns", response_model=TurnUsageListResponse)
async def list_turn_usage(
    request: Request,
    thread_id: str | None = Query(default=None, alias="threadId"),
    _actor: str = Depends(require_actor),
) -> TurnUsageListResponse:
    """List normalized per-turn usage records optionally filtered by internal threadId."""
    ctx = get_ctx(request)
    records = await ctx.usage_repo.list_turn_usage(thread_id=thread_id)
    return TurnUsageListResponse(records=tuple(records))


@router.get("/threads/{thread_id}/turns/{turn_id}/usage", response_model=TurnUsageRecord)
async def get_turn_usage(
    request: Request,
    thread_id: str,
    turn_id: str,
    _actor: str = Depends(require_actor),
) -> TurnUsageRecord:
    """Fetch per-turn usage record for a thread and turn."""
    ctx = get_ctx(request)
    record = await ctx.usage_repo.get_turn_usage(thread_id, turn_id)
    if record is None:
        raise NotFoundError(f"Usage record not found for thread '{thread_id}', turn '{turn_id}'")
    return record


@router.get("/events", response_model=EventListResponse)
async def list_events(
    request: Request,
    after_seq: int = Query(default=0, ge=0, alias="afterSeq"),
    limit: int = Query(default=100, ge=1, le=1000),
    tail: bool = Query(default=False),
    project_id: str | None = Query(default=None, alias="projectId"),
    task_id: str | None = Query(default=None, alias="taskId"),
    attempt_id: str | None = Query(default=None, alias="attemptId"),
    event_type: str | None = Query(default=None, alias="type"),
    _actor: str = Depends(require_actor),
) -> EventListResponse:
    """Return cursor-paginated EventEnvelopes after `afterSeq` plus `asOfSeq` watermark."""
    ctx = get_ctx(request)
    as_of_seq, events = await ctx.events_repo.list_events(
        after_seq=after_seq,
        limit=limit,
        tail=tail,
        project_id=project_id,
        task_id=task_id,
        attempt_id=attempt_id,
        event_type=event_type,
    )
    next_cursor = events[-1].seq if len(events) == limit else None
    return EventListResponse(
        as_of_seq=as_of_seq,
        next_cursor=next_cursor,
        events=tuple(events),
    )


@router.get("/events/stream")
async def stream_events(
    request: Request,
    last_event_id_q: int | None = Query(default=None, alias="lastEventId"),
    _actor: str = Depends(require_actor),
) -> EventSourceResponse:
    """Stream normalized events via Server-Sent Events supporting Last-Event-ID resume."""
    ctx = get_ctx(request)
    raw_header = request.headers.get("last-event-id")
    cursor: int | None = last_event_id_q
    if raw_header is not None and raw_header.strip():
        try:
            cursor = int(raw_header.strip())
        except ValueError as exc:
            raise ValidationError("Invalid Last-Event-ID header; expected integer seq") from exc
    return EventSourceResponse(ctx.broker.subscribe(last_event_id=cursor))


@router.get("/artifacts/{artifact_id}", response_model=ArtifactGetResponse)
async def get_artifact(
    request: Request,
    artifact_id: str,
    _actor: str = Depends(require_actor),
) -> ArtifactGetResponse:
    """Fetch verified redacted artifact metadata and UTF-8 text content."""
    ctx = get_ctx(request)
    meta = await ctx.artifacts.get_metadata(ctx.db, artifact_id)
    if meta is None:
        raise NotFoundError(f"Artifact '{artifact_id}' not found")
    text = await ctx.artifacts.read_text(meta.sha256)
    return ArtifactGetResponse(
        artifact=ArtifactSummary(
            id=meta.id,
            producer_ref=meta.producer_ref,
            type=meta.type,
            sha256=meta.sha256,
            size_bytes=meta.size_bytes,
            sensitivity=meta.sensitivity,
            provenance=meta.provenance,
            created_at=meta.created_at,
        ),
        content=text,
    )


@router.get("/operations/{operation_id}", response_model=OperationStatusResponse)
async def get_operation(
    request: Request,
    operation_id: str,
    _actor: str = Depends(require_actor),
) -> OperationStatusResponse:
    """Fetch current status of a durable command journal operation."""
    ctx = get_ctx(request)
    cmd = await ctx.journal.get_operation(operation_id)
    if cmd is None:
        raise NotFoundError(f"Operation '{operation_id}' not found")
    return OperationStatusResponse(
        operation_id=cmd.operation_id,
        state=cmd.state,
        target=cmd.target,
        result_ref=cmd.result_ref,
        updated_at=cmd.updated_at,
    )


@router.get("/usage/prompts", response_model=PromptUsageHistoryResponse)
async def list_prompt_usage_history(
    request: Request,
    project_id: str | None = Query(default=None, alias="projectId"),
    run_id: str | None = Query(default=None, alias="runId"),
    task_id: str | None = Query(default=None, alias="taskId"),
    agent_id: str | None = Query(default=None, alias="agentId"),
    source: str | None = Query(default=None),
    status: str | None = Query(default=None),
    model: str | None = Query(default=None),
    from_ms: int | None = Query(default=None, ge=0, alias="fromMs"),
    to_ms: int | None = Query(default=None, ge=0, alias="toMs"),
    tz: str | None = Query(default=None),
    sort_by: str = Query(default="submittedAt", alias="sortBy"),
    sort_dir: Literal["asc", "desc"] = Query(default="desc", alias="sortDir"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=500, alias="pageSize"),
    _actor: str = Depends(require_actor),
) -> PromptUsageHistoryResponse:
    """Return paginated prompt usage history with disjoint subtotals and coverage."""
    ctx = get_ctx(request)
    return await ctx.analytics_service.query_prompt_history(
        project_id=project_id,
        run_id=run_id,
        task_id=task_id,
        agent_id=agent_id,
        source=source,
        status=status,
        model=model,
        from_ms=from_ms,
        to_ms=to_ms,
        tz=tz,
        sort_by=sort_by,
        sort_dir=sort_dir,
        page=page,
        page_size=page_size,
    )


@router.get("/usage/aggregates", response_model=UsageAggregatesResponse)
async def get_usage_aggregates(
    request: Request,
    group_by: Literal["agent", "role", "task", "run", "project", "day"] = Query(
        default="agent", alias="groupBy"
    ),
    window: str = Query(default="all"),
    project_id: str | None = Query(default=None, alias="projectId"),
    run_id: str | None = Query(default=None, alias="runId"),
    tz: str | None = Query(default=None),
    _actor: str = Depends(require_actor),
) -> UsageAggregatesResponse:
    """Return disjoint token totals and weighted cache hit breakdown grouped by entity or day."""
    ctx = get_ctx(request)
    return await ctx.analytics_service.query_usage_aggregates(
        group_by=group_by,
        window=window,
        project_id=project_id,
        run_id=run_id,
        tz=tz,
    )


@router.get("/usage/export")
async def export_usage(
    request: Request,
    fmt: Literal["csv", "json"] = Query(default="json", alias="format"),
    project_id: str | None = Query(default=None, alias="projectId"),
    run_id: str | None = Query(default=None, alias="runId"),
    task_id: str | None = Query(default=None, alias="taskId"),
    agent_id: str | None = Query(default=None, alias="agentId"),
    source: str | None = Query(default=None),
    status: str | None = Query(default=None),
    model: str | None = Query(default=None),
    from_ms: int | None = Query(default=None, ge=0, alias="fromMs"),
    to_ms: int | None = Query(default=None, ge=0, alias="toMs"),
    tz: str | None = Query(default=None),
    actor: str = Depends(require_actor),
) -> Response:
    """Export filtered prompt usage rows as formula-safe CSV or structured JSON metadata."""
    ctx = get_ctx(request)
    result = await ctx.analytics_service.export_usage(
        fmt=fmt,
        project_id=project_id,
        run_id=run_id,
        task_id=task_id,
        agent_id=agent_id,
        source=source,
        status=status,
        model=model,
        from_ms=from_ms,
        to_ms=to_ms,
        tz=tz,
    )
    async with ctx.db.write_tx() as tx:
        await ctx.audit.append(
            tx,
            actor=actor,
            action="usage.export",
            target=run_id or project_id or task_id or agent_id or "all",
            reason=f"Exported usage data (format={fmt})",
        )
    if isinstance(result, str):
        return Response(
            content=result,
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": 'attachment; filename="usage-export.csv"'},
        )
    assert isinstance(result, UsageExportResponse)
    return Response(
        content=result.model_dump_json(by_alias=True),
        media_type="application/json",
    )
