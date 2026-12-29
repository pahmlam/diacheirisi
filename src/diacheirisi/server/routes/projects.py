"""Project registration, explicit trust governance, profiles, and workspace listing."""

from __future__ import annotations

from pathlib import Path

from fastapi import APIRouter, Depends, Request, Response

from diacheirisi.gitops.project_repo import inspect_project_repo
from diacheirisi.schemas.api import (
    AgentProfileSummary,
    CleanupWorkspaceRequest,
    CleanupWorkspaceResponse,
    CreateProjectRequest,
    ProfilesListResponse,
    ProjectResponse,
    ProjectsListResponse,
    TrustProjectRequest,
    UpdateProjectRequest,
    WorkspacesListResponse,
    WorkspaceSummary,
)
from diacheirisi.schemas.enums import Severity, TrustStatus
from diacheirisi.schemas.errors import NotFoundError, StateConflictError
from diacheirisi.schemas.events import EventScope
from diacheirisi.server.context import get_ctx, idempotent_mutation, require_actor
from diacheirisi.server.middleware import parse_if_match_version

router = APIRouter(tags=["projects"])


@router.get("/projects", response_model=ProjectsListResponse)
async def list_projects(
    request: Request,
    _actor: str = Depends(require_actor),
) -> ProjectsListResponse:
    """List all registered local Git projects."""
    ctx = get_ctx(request)
    projects = await ctx.projects.list_projects()
    return ProjectsListResponse(projects=tuple(projects))


@router.post("/projects", status_code=201, response_model=ProjectResponse)
async def create_project(
    request: Request,
    body: CreateProjectRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Register a local Git repository by canonical root path without trusting it yet."""
    ctx = get_ctx(request)
    route = "POST:/api/v1/projects"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay

        inspection = await inspect_project_repo(ctx.git, body.path)
        existing = await ctx.projects.get_by_canonical_root(inspection.canonical_root)
        if existing is not None:
            raise StateConflictError(
                f"Project already registered at '{inspection.canonical_root}'",
                details={"projectId": existing.id},
            )
        project_name = body.name or Path(inspection.canonical_root).name or "project"
        async with ctx.db.write_tx() as tx:
            project = await ctx.projects.create_project(
                tx,
                repo_identity=inspection.repo_identity,
                canonical_root=inspection.canonical_root,
                name=project_name,
                trust_status=TrustStatus.UNTRUSTED,
                execution_trust=body.execution_trust,
                approval_profile=body.approval_profile,
                default_base_ref=body.default_base_ref,
            )
            await ctx.audit.append(
                tx,
                actor=actor,
                action="project.register",
                target=project.id,
                reason=f"Registered repository {inspection.canonical_root}",
            )
            env = await ctx.broker.emit_in_tx(
                tx,
                event_type="project.registered",
                source="server.projects",
                scope=EventScope(project_id=project.id),
                payload={
                    "canonicalRoot": project.canonical_root,
                    "isDirty": inspection.is_dirty,
                    "headSha": inspection.head_sha,
                },
            )
        if env is not None:
            ctx.broker.publish_envelope(env)

        resp_body = ProjectResponse(project=project).model_dump_json(by_alias=True)
        return await mut.commit_response(status_code=201, body_json=resp_body)


@router.get("/projects/{project_id}", response_model=ProjectResponse)
async def get_project(
    request: Request,
    project_id: str,
    _actor: str = Depends(require_actor),
) -> ProjectResponse:
    """Fetch a registered project by ID."""
    ctx = get_ctx(request)
    project = await ctx.projects.get_project(project_id)
    if project is None:
        raise NotFoundError(f"Project '{project_id}' not found")
    return ProjectResponse(project=project)


@router.patch("/projects/{project_id}", response_model=ProjectResponse)
async def update_project(
    request: Request,
    project_id: str,
    body: UpdateProjectRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Update project governance settings with optimistic revision locking."""
    ctx = get_ctx(request)
    route = f"PATCH:/api/v1/projects/{project_id}"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        expected_rev = parse_if_match_version(request)
        async with ctx.db.write_tx() as tx:
            updated = await ctx.projects.update_project(
                tx,
                project_id,
                expected_revision=expected_rev,
                name=body.name,
                default_base_ref=body.default_base_ref,
                approval_profile=body.approval_profile,
                execution_trust=body.execution_trust,
            )
            await ctx.audit.append(
                tx,
                actor=actor,
                action="project.update",
                target=project_id,
                reason="Updated project governance settings",
            )
        return await mut.commit_response(
            status_code=200,
            body_json=ProjectResponse(project=updated).model_dump_json(by_alias=True),
        )


@router.post("/projects/{project_id}/trust", response_model=ProjectResponse)
async def trust_project(
    request: Request,
    project_id: str,
    body: TrustProjectRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Explicitly trust or untrust a registered local repository (SEC-04)."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/projects/{project_id}/trust"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        expected_rev = parse_if_match_version(request)
        async with ctx.db.write_tx() as tx:
            updated = await ctx.projects.update_project(
                tx,
                project_id,
                expected_revision=expected_rev,
                trust_status=body.trust_status,
            )
            await ctx.audit.append(
                tx,
                actor=actor,
                action="project.trust",
                target=project_id,
                reason=f"{body.trust_status.value}: {body.reason}",
            )
            env = await ctx.broker.emit_in_tx(
                tx,
                event_type="project.trust.updated",
                source="server.projects",
                scope=EventScope(project_id=project_id),
                payload={"trustStatus": body.trust_status.value, "reason": body.reason},
                severity=Severity.INFO,
            )
        if env is not None:
            ctx.broker.publish_envelope(env)
        return await mut.commit_response(
            status_code=200,
            body_json=ProjectResponse(project=updated).model_dump_json(by_alias=True),
        )


@router.get("/profiles", response_model=ProfilesListResponse)
async def list_profiles(
    request: Request,
    _actor: str = Depends(require_actor),
) -> ProfilesListResponse:
    """List registered agent profiles (Phase 1 default profile)."""
    ctx = get_ctx(request)
    records = await ctx.tasks.list_profiles()
    profiles = [
        AgentProfileSummary(
            id=r.id,
            name=r.name,
            version=r.version,
            role=r.role,
            instructions=r.instructions,
            enabled=r.enabled,
        )
        for r in records
    ]
    if not profiles:
        profiles.append(
            AgentProfileSummary(
                id="default@1",
                name="default",
                version=1,
                role="worker",
                instructions="Follow task contract and stay within allowed writePaths.",
                enabled=True,
            )
        )
    return ProfilesListResponse(profiles=tuple(profiles))


@router.get("/workspaces", response_model=WorkspacesListResponse)
async def list_workspaces(
    request: Request,
    project_id: str | None = None,
    _actor: str = Depends(require_actor),
) -> WorkspacesListResponse:
    """List managed Git worktree workspaces optionally filtered by projectId."""
    ctx = get_ctx(request)
    workspaces = await ctx.tasks.list_workspaces(project_id=project_id)
    summaries = tuple(
        WorkspaceSummary(
            id=ws.id,
            project_id=ws.project_id,
            owner_attempt_id=ws.owner_attempt_id,
            owner_run_id=ws.owner_run_id,
            kind=ws.kind,
            canonical_path=ws.canonical_path,
            branch_ref=ws.branch_ref,
            base_sha=ws.base_sha,
            candidate_sha=ws.candidate_sha,
            state=ws.state,
            created_at=ws.created_at,
            updated_at=ws.updated_at,
        )
        for ws in workspaces
    )
    return WorkspacesListResponse(workspaces=summaries)


@router.post("/workspaces/{workspace_id}/cleanup", response_model=CleanupWorkspaceResponse)
async def cleanup_workspace(
    request: Request,
    workspace_id: str,
    body: CleanupWorkspaceRequest,
    actor: str = Depends(require_actor),
) -> Response | CleanupWorkspaceResponse:
    """Preview or execute ownership-verified managed Git worktree cleanup (AC-15)."""
    ctx = get_ctx(request)
    if body.preview and not request.headers.get("idempotency-key"):
        return await ctx.integration_service.cleanup_workspace(
            workspace_id,
            req=body,
            actor=actor,
        )
    route = f"POST:/api/v1/workspaces/{workspace_id}/cleanup"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        resp = await ctx.integration_service.cleanup_workspace(
            workspace_id,
            req=body,
            actor=actor,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )
