"""Gate execution, manual evidence/waivers, and integration candidate routes."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Request, Response

from diacheirisi.core.policy import EffectivePolicy
from diacheirisi.schemas.api import (
    AcceptCandidateRequest,
    ApplyCandidateRequest,
    BuildCandidateRequest,
    CandidateDetailResponse,
    CreateGateDefinitionRequest,
    ExportPatchRequest,
    ExportPatchResponse,
    GateDefinitionResponse,
    GateRunResponse,
    GateRunsListResponse,
    ManualGateEvidenceRequest,
    RerunGateRequest,
    SnapshotResponse,
    SnapshotsListResponse,
    WaiveGateRequest,
)
from diacheirisi.schemas.domain import Project
from diacheirisi.schemas.errors import NotFoundError
from diacheirisi.server.context import get_ctx, idempotent_mutation, require_actor
from diacheirisi.server.middleware import parse_if_match_version
from diacheirisi.server.orchestrator._gate_executors import (
    to_gate_definition_view,
    to_gate_run_view,
)
from diacheirisi.server.orchestrator.snapshot_service import to_snapshot_view
from diacheirisi.store.repos.tasks import TaskRecord

router = APIRouter(tags=["gates-candidates"])


@router.get("/runs/{run_id}/candidate", response_model=CandidateDetailResponse)
async def get_run_candidate(
    request: Request,
    run_id: str,
    _actor: str = Depends(require_actor),
) -> CandidateDetailResponse:
    """Fetch latest integration candidate details, target status, gates, and findings."""
    ctx = get_ctx(request)
    return await ctx.integration_service.get_candidate_detail(run_id)


@router.post("/runs/{run_id}/candidate/build", response_model=CandidateDetailResponse)
async def build_run_candidate(
    request: Request,
    run_id: str,
    body: BuildCandidateRequest | None = None,
    actor: str = Depends(require_actor),
) -> Response:
    """Assemble integration candidate in topological order and run candidate gates/review."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/runs/{run_id}/candidate/build"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        req = BuildCandidateRequest() if body is None else body
        detail = await ctx.integration_service.build_candidate(
            run_id,
            strategy=req.strategy,
            actor=actor,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=detail.model_dump_json(by_alias=True),
        )


@router.post("/runs/{run_id}/candidate/accept", response_model=CandidateDetailResponse)
async def accept_run_candidate(
    request: Request,
    run_id: str,
    body: AcceptCandidateRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Explicitly accept a verified integration candidate without pushing (AC-45)."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/runs/{run_id}/candidate/accept"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        expected_ver = parse_if_match_version(request) if "if-match" in request.headers else None
        detail = await ctx.integration_service.accept_candidate(
            run_id,
            expected_candidate_sha=body.expected_candidate_sha,
            expected_version=expected_ver,
            actor=actor,
            reason=body.reason,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=detail.model_dump_json(by_alias=True),
        )


@router.post("/runs/{run_id}/candidate/apply", response_model=CandidateDetailResponse)
async def apply_run_candidate(
    request: Request,
    run_id: str,
    body: ApplyCandidateRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Apply an ACCEPTED candidate to local target branch with divergence guards (AC-15)."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/runs/{run_id}/candidate/apply"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        expected_ver = parse_if_match_version(request) if "if-match" in request.headers else None
        detail = await ctx.integration_service.apply_candidate(
            run_id,
            expected_target_sha=body.expected_target_sha,
            expected_version=expected_ver,
            actor=actor,
            reason=body.reason,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=detail.model_dump_json(by_alias=True),
        )


@router.post("/runs/{run_id}/candidate/export-patch", response_model=ExportPatchResponse)
async def export_run_candidate_patch(
    request: Request,
    run_id: str,
    body: ExportPatchRequest | None = None,
    actor: str = Depends(require_actor),
) -> Response:
    """Export unified diff patch artifact for the run's integration candidate."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/runs/{run_id}/candidate/export-patch"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        req = ExportPatchRequest() if body is None else body
        resp = await ctx.integration_service.export_patch(
            run_id,
            actor=actor,
            reason=req.reason,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.get("/gates", response_model=GateRunsListResponse)
async def list_gates(
    request: Request,
    project_id: str | None = Query(default=None, alias="projectId"),
    run_id: str | None = Query(default=None, alias="runId"),
    task_id: str | None = Query(default=None, alias="taskId"),
    include_stale: bool = Query(default=True, alias="includeStale"),
    _actor: str = Depends(require_actor),
) -> GateRunsListResponse:
    """List project gate definitions and gate execution runs matching filters."""
    ctx = get_ctx(request)
    defs = await ctx.gates_repo.list_gate_definitions(project_id) if project_id is not None else []
    runs = await ctx.gates_repo.list_gate_runs(
        project_id=project_id,
        run_id=run_id,
        task_id=task_id,
        include_stale=include_stale,
    )
    return GateRunsListResponse(
        gate_definitions=tuple(to_gate_definition_view(d) for d in defs),
        gate_runs=tuple(to_gate_run_view(g) for g in runs),
    )


@router.post("/gates/{gate_run_id}/rerun", response_model=GateRunResponse)
async def rerun_gate(
    request: Request,
    gate_run_id: str,
    body: RerunGateRequest | None = None,
    actor: str = Depends(require_actor),
) -> Response:
    """Re-execute a gate against the current non-active candidate SHA."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/gates/{gate_run_id}/rerun"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        req = RerunGateRequest() if body is None else body
        existing = await ctx.gates_repo.get_gate_run(gate_run_id)
        run = None if existing is None else await ctx.projects.get_run(existing.run_id)

        def _policy_getter(project: Project, task: TaskRecord | None) -> EffectivePolicy:
            """Resolve effective policy for the gate rerun target."""
            return ctx.runtime_service.effective_policy_for_project_task(project, task, run=run)

        gate_run = await ctx.gate_service.rerun_gate(
            gate_run_id,
            policy_getter=_policy_getter,
            actor=actor,
            reason=req.reason,
        )
        resp = GateRunResponse(gate_run=to_gate_run_view(gate_run))
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.post("/gates/{gate_run_id}/manual-evidence", response_model=GateRunResponse)
async def record_manual_gate_evidence(
    request: Request,
    gate_run_id: str,
    body: ManualGateEvidenceRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Attach explicit manual verification evidence to a gate and audit it (AC-43)."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/gates/{gate_run_id}/manual-evidence"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        gate_run = await ctx.gate_service.record_manual_evidence(
            gate_run_id,
            body,
            actor=actor,
        )
        resp = GateRunResponse(gate_run=to_gate_run_view(gate_run))
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.post("/gates/{gate_run_id}/waive", response_model=GateRunResponse)
async def waive_gate(
    request: Request,
    gate_run_id: str,
    body: WaiveGateRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Explicitly waive an allowed non-invariant gate run with audit trail."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/gates/{gate_run_id}/waive"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        gate_run = await ctx.gate_service.waive_gate(
            gate_run_id,
            actor=actor,
            reason=body.reason,
        )
        resp = GateRunResponse(gate_run=to_gate_run_view(gate_run))
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.post("/projects/{project_id}/gates", status_code=201, response_model=GateDefinitionResponse)
async def create_project_gate_definition(
    request: Request,
    project_id: str,
    body: CreateGateDefinitionRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Register and approve a command gate template (build/lint/tests) for a project."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/projects/{project_id}/gates"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        gdef = await ctx.gate_service.create_gate_definition(
            project_id,
            body,
            actor=actor,
        )
        resp = GateDefinitionResponse(gate_definition=to_gate_definition_view(gdef))
        return await mut.commit_response(
            status_code=201,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.get("/runs/{run_id}/snapshots", response_model=SnapshotsListResponse)
async def list_run_snapshots(
    request: Request,
    run_id: str,
    _actor: str = Depends(require_actor),
) -> SnapshotsListResponse:
    """List intermediate condition='code' integration snapshots for a workflow run."""
    ctx = get_ctx(request)
    run = await ctx.projects.get_run(run_id)
    if run is None:
        raise NotFoundError(f"Workflow run '{run_id}' not found")
    snaps = await ctx.snapshots_repo.list_snapshots_for_run(run_id)
    return SnapshotsListResponse(snapshots=tuple(to_snapshot_view(s) for s in snaps))


@router.get("/snapshots/{snapshot_id}", response_model=SnapshotResponse)
async def get_snapshot_detail(
    request: Request,
    snapshot_id: str,
    _actor: str = Depends(require_actor),
) -> SnapshotResponse:
    """Fetch single integration snapshot details and its Q-09 snapshot gate runs."""
    ctx = get_ctx(request)
    snap = await ctx.snapshots_repo.get_snapshot(snapshot_id)
    if snap is None:
        raise NotFoundError(f"Integration snapshot '{snapshot_id}' not found")
    gate_runs = await ctx.gates_repo.list_gate_runs(
        run_id=snap.run_id, snapshot_id=snap.id, include_stale=True
    )
    return SnapshotResponse(
        snapshot=to_snapshot_view(snap),
        gate_runs=tuple(to_gate_run_view(g) for g in gate_runs),
    )
