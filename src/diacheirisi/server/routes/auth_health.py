"""Local pairing, health check, and runtime capability routes."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request, Response

from diacheirisi.schemas.api import (
    ExternalSessionDetailResponse,
    ExternalSessionsListResponse,
    HealthResponse,
    ImportThreadsRequest,
    ObservedStatusResponse,
    PairRequest,
    PairResponse,
    RuntimeStatusResponse,
)
from diacheirisi.schemas.enums import ExternalSessionOrigin
from diacheirisi.schemas.errors import NotFoundError
from diacheirisi.server.auth import exchange_pairing_token, set_session_cookie
from diacheirisi.server.context import get_ctx, idempotent_mutation, require_actor

router = APIRouter(tags=["auth-health"])


@router.post("/auth/pair", response_model=PairResponse)
async def pair_local_session(
    request: Request, body: PairRequest, response: Response
) -> PairResponse:
    """Exchange a one-time fragment bootstrap token for an HttpOnly SameSite=Strict cookie."""
    ctx = get_ctx(request)
    session_token, expires_at = await exchange_pairing_token(
        ctx.db, ctx.sessions_repo, raw_token=body.token
    )
    set_session_cookie(response, session_token=session_token, expires_at=expires_at)
    return PairResponse(authenticated=True, expires_at=expires_at)


@router.get("/health", response_model=HealthResponse)
async def get_health(request: Request) -> HealthResponse:
    """Return local server health, emergency stop status, and runtime connectivity."""
    ctx = get_ctx(request)
    return await ctx.runtime_service.health_snapshot()


@router.get("/runtime", response_model=RuntimeStatusResponse)
async def get_runtime(
    request: Request,
    _actor: str = Depends(require_actor),
) -> RuntimeStatusResponse:
    """Return hostMode, capabilityMatrix, account summary, and restartWarning."""
    ctx = get_ctx(request)
    return await ctx.runtime_service.runtime_status()


@router.post("/runtime/reconnect", response_model=RuntimeStatusResponse)
async def reconnect_runtime(
    request: Request,
    actor: str = Depends(require_actor),
) -> Response:
    """Reconnect the stdio-child Codex runtime host and refresh capabilities."""
    ctx = get_ctx(request)
    route = "POST:/api/v1/runtime/reconnect"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        status_resp = await ctx.runtime_service.reconnect_runtime()
        return await mut.commit_response(
            status_code=200,
            body_json=status_resp.model_dump_json(by_alias=True),
        )


@router.post("/runtime/import-threads", response_model=ExternalSessionsListResponse)
async def import_runtime_threads(
    request: Request,
    body: ImportThreadsRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Import read-only Codex threads via thread/list + thread/read without modifying them."""
    ctx = get_ctx(request)
    route = "POST:/api/v1/runtime/import-threads"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        sessions = await ctx.runtime_service.import_external_threads(
            cwd=body.cwd,
            limit=body.limit,
        )
        payload = ExternalSessionsListResponse(sessions=tuple(sessions))
        return await mut.commit_response(
            status_code=200,
            body_json=payload.model_dump_json(by_alias=True),
        )


@router.get("/sessions/external", response_model=ExternalSessionsListResponse)
async def list_external_sessions(
    request: Request,
    origin: ExternalSessionOrigin | None = None,
    _actor: str = Depends(require_actor),
) -> ExternalSessionsListResponse:
    """List read-only IMPORTED and OBSERVED external Codex sessions."""
    ctx = get_ctx(request)
    records = await ctx.external_repo.list_external_sessions(origin=origin)
    return ExternalSessionsListResponse(sessions=tuple(r.to_summary() for r in records))


@router.get("/sessions/external/{session_id}", response_model=ExternalSessionDetailResponse)
async def get_external_session_detail(
    request: Request,
    session_id: str,
    _actor: str = Depends(require_actor),
) -> ExternalSessionDetailResponse:
    """Fetch a read-only external Codex session with decoded turns and usage summary."""
    ctx = get_ctx(request)
    detail = await ctx.external_repo.get_external_session_detail(session_id)
    if detail is None:
        raise NotFoundError(f"External session '{session_id}' not found")
    rec, turns, summary = detail
    return ExternalSessionDetailResponse(
        session=rec.to_summary(),
        turns=turns,
        usage_summary=summary,
    )


@router.post("/runtime/observed/poll", response_model=ObservedStatusResponse)
async def poll_observed_sessions(
    request: Request,
    actor: str = Depends(require_actor),
) -> Response:
    """Trigger one read-only ObservedLogWatcher scan of Codex session logs."""
    ctx = get_ctx(request)
    route = "POST:/api/v1/runtime/observed/poll"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        status_resp = await ctx.runtime_service.poll_observed_sessions()
        return await mut.commit_response(
            status_code=200,
            body_json=status_resp.model_dump_json(by_alias=True),
        )
