"""Workflow and token usage analytics HTTP route (Spec §5.2, §12.4, §14.3)."""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, Depends, Query, Request

from diacheirisi.schemas.api import AnalyticsResponse
from diacheirisi.server.context import get_ctx, require_actor

router = APIRouter(tags=["analytics"])


@router.get("/analytics", response_model=AnalyticsResponse)
async def get_analytics(
    request: Request,
    window: Literal["today", "7d", "30d"] = Query(default="7d"),
    project_id: str | None = Query(default=None, alias="projectId"),
    run_id: str | None = Query(default=None, alias="runId"),
    tz: str | None = Query(default=None),
    _actor: str = Depends(require_actor),
) -> AnalyticsResponse:
    """Return turn token bars, grouped breakdowns, coverage, and process metrics."""
    ctx = get_ctx(request)
    return await ctx.analytics_service.get_analytics(
        window=window,
        project_id=project_id,
        run_id=run_id,
        tz=tz,
    )
