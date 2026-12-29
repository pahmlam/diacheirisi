"""Manual task creation, task lifecycle actions, and attempt turn controls."""

from __future__ import annotations

import contextlib
import os
from pathlib import Path
from typing import Literal

from fastapi import APIRouter, Depends, Request, Response

from diacheirisi.core.redaction import redact_text
from diacheirisi.gitops.scope_gate import evaluate_scope_gate
from diacheirisi.gitops.snapshot import ChangedEntry, capture_worktree_snapshot
from diacheirisi.schemas.analytics import ThreadTreeNodeView
from diacheirisi.schemas.api import (
    AgentGetResponse,
    AgentsListResponse,
    AgentSummary,
    AttemptResponse,
    CreateTaskRequest,
    DiffFileEntry,
    FollowUpTurnRequest,
    InterruptTurnRequest,
    ProjectTasksListResponse,
    SteerTurnRequest,
    TaskActionRequest,
    TaskAttemptsListResponse,
    TaskDiffResponse,
    TaskResponse,
    ThreadTreeResponse,
    UpdateTaskRequest,
)
from diacheirisi.schemas.enums import (
    ParentRelationSource,
    SessionCompleteness,
    UsageScopeKind,
)
from diacheirisi.schemas.errors import NotFoundError
from diacheirisi.server.context import get_ctx, idempotent_mutation, require_actor
from diacheirisi.server.middleware import parse_if_match_version
from diacheirisi.server.orchestrator.task_service import build_attempt_response
from diacheirisi.store.repos.external_sessions import ExternalSessionRepository
from diacheirisi.store.repos.runtime import ThreadRecord
from diacheirisi.store.repos.tasks import AgentRecord

router = APIRouter(tags=["tasks-attempts"])


@router.post("/projects/{project_id}/tasks", status_code=201, response_model=TaskResponse)
async def create_task(
    request: Request,
    project_id: str,
    body: CreateTaskRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Create a P1 manual task inside a project."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/projects/{project_id}/tasks"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        task_resp = await ctx.runtime_service.create_manual_task(project_id, body, actor=actor)
        return await mut.commit_response(
            status_code=201,
            body_json=task_resp.model_dump_json(by_alias=True),
        )


@router.get("/projects/{project_id}/tasks", response_model=ProjectTasksListResponse)
async def list_project_tasks(
    request: Request,
    project_id: str,
    _actor: str = Depends(require_actor),
) -> ProjectTasksListResponse:
    """List tasks belonging to a project with derived blocking reasons."""
    ctx = get_ctx(request)
    tasks = await ctx.tasks.list_tasks(project_id=project_id)
    results = [await ctx.runtime_service.get_task_response(t.id) for t in tasks]
    return ProjectTasksListResponse(tasks=tuple(results))


@router.get("/tasks/{task_id}", response_model=TaskResponse)
async def get_task(
    request: Request,
    task_id: str,
    _actor: str = Depends(require_actor),
) -> TaskResponse:
    """Fetch task details with dynamically computed blocking reasons."""
    ctx = get_ctx(request)
    return await ctx.runtime_service.get_task_response(task_id)


@router.patch("/tasks/{task_id}", response_model=TaskResponse)
async def update_task(
    request: Request,
    task_id: str,
    body: UpdateTaskRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Update an un-dispatched task contract with If-Match optimistic locking."""
    ctx = get_ctx(request)
    route = f"PATCH:/api/v1/tasks/{task_id}"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        expected_ver = parse_if_match_version(request)
        task_resp = await ctx.runtime_service.update_manual_task(
            task_id, body, expected_version=expected_ver, actor=actor
        )
        return await mut.commit_response(
            status_code=200,
            body_json=task_resp.model_dump_json(by_alias=True),
        )


@router.post("/tasks/{task_id}/actions", response_model=TaskResponse)
async def perform_task_action(
    request: Request,
    task_id: str,
    body: TaskActionRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Execute a lifecycle action on a task (dispatch|retry|cancel|revalidate|accept|skip)."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/tasks/{task_id}/actions"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        expected_ver = parse_if_match_version(request)
        task_resp = await ctx.runtime_service.task_action(
            task_id,
            body,
            expected_version=expected_ver,
            actor=actor,
            idempotency_key=mut.key,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=task_resp.model_dump_json(by_alias=True),
        )


@router.get("/tasks/{task_id}/attempts", response_model=TaskAttemptsListResponse)
async def list_task_attempts(
    request: Request,
    task_id: str,
    _actor: str = Depends(require_actor),
) -> TaskAttemptsListResponse:
    """List attempts belonging to a task ordered chronologically."""
    ctx = get_ctx(request)
    task = await ctx.tasks.get_task(task_id)
    if task is None:
        raise NotFoundError(f"Task '{task_id}' not found")
    attempts = await ctx.tasks.list_attempts_for_task(task_id)
    built = [await build_attempt_response(a, ctx.runtime_repo) for a in attempts]
    return TaskAttemptsListResponse(attempts=tuple(built))


@router.get("/attempts/{attempt_id}", response_model=AttemptResponse)
async def get_attempt(
    request: Request,
    attempt_id: str,
    _actor: str = Depends(require_actor),
) -> AttemptResponse:
    """Fetch attempt state, workspace, thread binding, and active turn details."""
    ctx = get_ctx(request)
    return await ctx.runtime_service.get_attempt_response(attempt_id)


@router.post("/attempts/{attempt_id}/steer", response_model=AttemptResponse)
async def steer_attempt(
    request: Request,
    attempt_id: str,
    body: SteerTurnRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Steer an active turn matching expectedTurnId, returning 409 if ended."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/attempts/{attempt_id}/steer"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        resp = await ctx.runtime_service.steer_attempt(attempt_id, body, actor=actor)
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.post("/attempts/{attempt_id}/interrupt", response_model=AttemptResponse)
async def interrupt_attempt(
    request: Request,
    attempt_id: str,
    body: InterruptTurnRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Request interruption of an active turn without rolling back workspace files."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/attempts/{attempt_id}/interrupt"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        resp = await ctx.runtime_service.interrupt_attempt(attempt_id, body, actor=actor)
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.post("/attempts/{attempt_id}/follow-up", response_model=AttemptResponse)
async def follow_up_attempt(
    request: Request,
    attempt_id: str,
    body: FollowUpTurnRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Submit a follow-up turn on an idle bound thread."""
    ctx = get_ctx(request)
    route = f"POST:/api/v1/attempts/{attempt_id}/follow-up"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        resp = await ctx.runtime_service.follow_up_attempt(attempt_id, body, actor=actor)
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )


def _map_diff_status(
    entry: ChangedEntry,
) -> Literal["modified", "added", "deleted", "renamed", "untracked", "binary"]:
    """Map a Git ChangedEntry status into the typed DiffFileEntry status literal."""
    if entry.is_binary:
        return "binary"
    if entry.is_untracked or entry.status == "?":
        return "untracked"
    if entry.status == "A":
        return "added"
    if entry.status == "D":
        return "deleted"
    if entry.status in {"R", "C"}:
        return "renamed"
    return "modified"


@router.get("/attempts/{attempt_id}/diff", response_model=TaskDiffResponse)
async def get_attempt_diff(
    request: Request,
    attempt_id: str,
    _actor: str = Depends(require_actor),
) -> TaskDiffResponse:
    """Inspect changed/untracked worktree files, unified diffs, and scope status for an attempt."""
    ctx = get_ctx(request)
    attempt = await ctx.tasks.get_attempt(attempt_id)
    if attempt is None:
        raise NotFoundError(f"Attempt '{attempt_id}' not found")
    task = await ctx.tasks.get_task(attempt.task_id)
    if task is None:
        raise NotFoundError(f"Task '{attempt.task_id}' not found")
    if attempt.workspace_id is None:
        return TaskDiffResponse(task_id=task.id, attempt_id=attempt.id, base_sha=attempt.base_sha)

    ws = await ctx.tasks.get_workspace(attempt.workspace_id)
    if ws is None:
        raise NotFoundError(f"Workspace '{attempt.workspace_id}' not found")
    wt_path = Path(ws.canonical_path)
    if not wt_path.is_dir():
        return TaskDiffResponse(task_id=task.id, attempt_id=attempt.id, base_sha=ws.base_sha)

    snap = await capture_worktree_snapshot(ctx.git, wt_path, baseline_sha=ws.base_sha)
    policy = await ctx.runtime_service.effective_policy_for_task(task)
    scope_res = evaluate_scope_gate(
        worktree_path=wt_path,
        snapshot=snap,
        write_paths=task.contract.scope.write_paths,
        denied_paths=tuple(sorted(policy.denied_paths)),
    )
    violating_paths = {v.path for v in scope_res.violations}

    files: list[DiffFileEntry] = []
    for entry in snap.entries:
        in_scope = entry.path not in violating_paths and (
            entry.old_path is None or entry.old_path not in violating_paths
        )
        file_path = wt_path / entry.path
        byte_size: int | None = None
        if not entry.is_symlink and file_path.is_file():
            with contextlib.suppress(OSError):
                byte_size = file_path.stat().st_size

        unified_diff = ""
        if not entry.is_binary and not entry.is_symlink and not entry.is_submodule:
            if entry.is_untracked:
                if file_path.is_file():
                    diff_res = await ctx.git.run(
                        wt_path,
                        ("diff", "--no-index", "--", os.devnull, entry.path),
                        check=False,
                    )
                    unified_diff = redact_text(diff_res.stdout_text[:65_536])
            else:
                targets = (
                    (entry.old_path, entry.path) if entry.old_path is not None else (entry.path,)
                )
                diff_res = await ctx.git.run(
                    wt_path,
                    ("diff", "-M", snap.baseline_sha, "--", *targets),
                    check=False,
                )
                unified_diff = redact_text(diff_res.stdout_text[:65_536])

        files.append(
            DiffFileEntry(
                path=entry.path,
                status=_map_diff_status(entry),
                in_scope=in_scope,
                is_binary=entry.is_binary,
                byte_size=byte_size,
                unified_diff=unified_diff,
            )
        )

    return TaskDiffResponse(
        task_id=task.id,
        attempt_id=attempt.id,
        base_sha=snap.baseline_sha,
        files=tuple(files),
    )


def _to_agent_summary(rec: AgentRecord) -> AgentSummary:
    """Convert an AgentRecord into an API AgentSummary DTO."""
    return AgentSummary(
        id=rec.id,
        project_id=rec.project_id,
        profile_id=rec.profile_id,
        logical_name=rec.logical_name,
        state=rec.state,
        managed_mode=rec.managed_mode,
        created_at_ms=int(rec.created_at.timestamp() * 1000),
        updated_at_ms=int(rec.updated_at.timestamp() * 1000),
    )


@router.get("/agents", response_model=AgentsListResponse)
async def list_agents(
    request: Request,
    _actor: str = Depends(require_actor),
) -> AgentsListResponse:
    """List logical agents registered across projects."""
    ctx = get_ctx(request)
    records = await ctx.tasks.list_agents()
    return AgentsListResponse(agents=tuple(_to_agent_summary(r) for r in records))


@router.get("/agents/{agent_id}", response_model=AgentGetResponse)
async def get_agent(
    request: Request,
    agent_id: str,
    _actor: str = Depends(require_actor),
) -> AgentGetResponse:
    """Fetch a logical agent record by ID."""
    ctx = get_ctx(request)
    record = await ctx.tasks.get_agent(agent_id)
    if record is None:
        raise NotFoundError(f"Agent '{agent_id}' not found")
    return AgentGetResponse(agent=_to_agent_summary(record))


async def _build_thread_tree_node(
    repo: ExternalSessionRepository,
    thread: ThreadRecord,
    visited: set[str],
) -> tuple[ThreadTreeNodeView, bool]:
    """Recursively build ThreadTreeNodeView for a thread and report unknown gaps."""
    visited.add(thread.id)
    children_records = await repo.list_child_threads(thread.id)
    child_nodes: list[ThreadTreeNodeView] = []
    has_gap = (
        thread.usage_scope == UsageScopeKind.UNKNOWN_OVERLAP.value
        or thread.completeness != SessionCompleteness.COMPLETE.value
    )
    for child in children_records:
        if child.id in visited:
            continue
        node, child_gap = await _build_thread_tree_node(repo, child, visited)
        child_nodes.append(node)
        has_gap = has_gap or child_gap
    rel_src = (
        ParentRelationSource(thread.parent_relation_source)
        if thread.parent_relation_source is not None
        else None
    )
    raw_status = thread.snapshot.get("status") if thread.snapshot is not None else None
    status_label = raw_status if isinstance(raw_status, str) and raw_status else "active"
    return (
        ThreadTreeNodeView(
            thread_id=thread.id,
            codex_thread_id=thread.codex_thread_id,
            parent_thread_id=thread.parent_thread_id,
            agent_path=thread.agent_path,
            depth=thread.depth,
            parent_relation_source=rel_src,
            status=status_label,
            freshness_at=thread.freshness_at,
            completeness=SessionCompleteness(thread.completeness),
            usage_scope=UsageScopeKind(thread.usage_scope),
            children=tuple(child_nodes),
        ),
        has_gap,
    )


@router.get("/threads/{thread_id}/tree", response_model=ThreadTreeResponse)
async def get_thread_tree(
    request: Request,
    thread_id: str,
    _actor: str = Depends(require_actor),
) -> ThreadTreeResponse:
    """Return verified native subagent parent-child thread tree with gap disclosures."""
    ctx = get_ctx(request)
    root = await ctx.runtime_repo.get_thread(thread_id)
    if root is None:
        raise NotFoundError(f"Thread '{thread_id}' not found")
    tree, has_gap = await _build_thread_tree_node(ctx.external_repo, root, set())
    unobserved_reason = (
        "Delegated subagent turn attribution or stream completeness has unverified gaps"
        if has_gap
        else None
    )
    return ThreadTreeResponse(
        root_thread_id=root.id,
        root=tree,
        unobserved_delegated_work=has_gap,
        unobserved_reason=unobserved_reason,
        usage_scope=UsageScopeKind(root.usage_scope),
    )
