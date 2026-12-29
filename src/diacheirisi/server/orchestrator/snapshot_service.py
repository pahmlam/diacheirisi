"""Integration snapshot builder and Q-09 snapshot gate coordinator for condition='code'."""

from __future__ import annotations

import asyncio
import contextlib
from collections import deque
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path

import structlog

from diacheirisi.core.policy import EffectivePolicy
from diacheirisi.core.state_machines import transition_snapshot
from diacheirisi.gitops.git_cli import GitCli, GitCommandError
from diacheirisi.gitops.integration import TaskCandidateInput
from diacheirisi.gitops.snapshots import build_integration_snapshot, compute_upstream_set_hash
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.domain import Project
from diacheirisi.schemas.enums import (
    BlockingReason,
    DependencyCondition,
    GateResult,
    GateType,
    IntegrationSnapshotState,
    IntegrationStrategy,
    Severity,
    TaskStatus,
    WorkspaceState,
)
from diacheirisi.schemas.errors import DiacheirisiError
from diacheirisi.schemas.events import EventScope
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.schemas.planner import IntegrationSnapshotView
from diacheirisi.schemas.workflow import CandidateConflictEntry
from diacheirisi.server.orchestrator._gate_executors import detached_snapshot_worktree
from diacheirisi.server.orchestrator.gate_service import GateService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.gates import GateRepository, GateRunRecord
from diacheirisi.store.repos.projects import ProjectRepository, WorkflowRunRecord
from diacheirisi.store.repos.snapshots import IntegrationSnapshotRecord, SnapshotRepository
from diacheirisi.store.repos.tasks import TaskRecord, TaskRepository
from diacheirisi.store.repos.workflows import TaskDependencyRecord, WorkflowRepository

_LOG = structlog.get_logger(__name__)


def to_snapshot_view(rec: IntegrationSnapshotRecord) -> IntegrationSnapshotView:
    """Convert a store IntegrationSnapshotRecord into API IntegrationSnapshotView."""
    conflicts = tuple(CandidateConflictEntry.model_validate(item) for item in rec.conflict_details)
    return IntegrationSnapshotView(
        id=rec.id,
        run_id=rec.run_id,
        project_id=rec.project_id,
        upstream_set_hash=rec.upstream_set_hash,
        upstream_task_ids=rec.upstream_task_ids,
        upstream_candidate_shas=rec.upstream_candidate_shas,
        branch_ref=rec.branch_ref,
        base_sha=rec.base_sha,
        snapshot_sha=rec.snapshot_sha,
        workspace_id=rec.workspace_id,
        state=IntegrationSnapshotState(rec.state),
        gate_summary=rec.gate_summary,
        conflict_details=conflicts,
        stale_reason=rec.stale_reason,
        version=rec.version,
        created_at=rec.created_at,
        updated_at=rec.updated_at,
    )


def collect_code_upstream_tasks(
    task: TaskRecord,
    tasks_by_id: dict[str, TaskRecord],
    all_deps: Sequence[TaskDependencyRecord],
) -> tuple[bool, list[TaskRecord], bool]:
    """Collect transitive condition='code' predecessors in topological order."""
    direct_code_preds = [
        dep.predecessor_id
        for dep in all_deps
        if dep.task_id == task.id and dep.condition is DependencyCondition.CODE
    ]
    if not direct_code_preds:
        return False, [], False

    code_upstream_ids: set[str] = set()
    queue: deque[str] = deque(direct_code_preds)
    while queue:
        pred_id = queue.popleft()
        if pred_id in code_upstream_ids or pred_id not in tasks_by_id:
            continue
        code_upstream_ids.add(pred_id)
        for dep in all_deps:
            if (
                dep.task_id == pred_id
                and dep.condition is DependencyCondition.CODE
                and dep.predecessor_id not in code_upstream_ids
            ):
                queue.append(dep.predecessor_id)

    adj: dict[str, list[str]] = {tid: [] for tid in code_upstream_ids}
    in_deg: dict[str, int] = {tid: 0 for tid in code_upstream_ids}
    seen_edges: set[tuple[str, str]] = set()
    for dep in all_deps:
        if (
            dep.predecessor_id in code_upstream_ids
            and dep.task_id in code_upstream_ids
            and (dep.predecessor_id, dep.task_id) not in seen_edges
        ):
            seen_edges.add((dep.predecessor_id, dep.task_id))
            adj[dep.predecessor_id].append(dep.task_id)
            in_deg[dep.task_id] += 1

    topo_q: deque[str] = deque(sorted(tid for tid in code_upstream_ids if in_deg[tid] == 0))
    ordered: list[TaskRecord] = []
    while topo_q:
        cur = topo_q.popleft()
        ordered.append(tasks_by_id[cur])
        for nxt in sorted(adj[cur]):
            in_deg[nxt] -= 1
            if in_deg[nxt] == 0:
                topo_q.append(nxt)

    if len(ordered) < len(code_upstream_ids):
        seen_ids = {t.id for t in ordered}
        for tid in sorted(code_upstream_ids - seen_ids):
            ordered.append(tasks_by_id[tid])

    all_completed = bool(ordered) and all(t.status is TaskStatus.COMPLETED for t in ordered)
    return True, ordered, all_completed


async def compute_upstream_inputs_for_tasks(
    *,
    run_base_sha: str,
    upstream_tasks: Sequence[TaskRecord],
    tasks_repo: TaskRepository,
) -> tuple[str, list[TaskCandidateInput], dict[str, str]]:
    """Compute upstream_set_hash and ordered TaskCandidateInput entries for code upstreams."""
    candidate_inputs: list[TaskCandidateInput] = []
    hash_pairs: list[tuple[str, str]] = []
    cand_sha_by_task: dict[str, str] = {}

    for pred in upstream_tasks:
        attempts = await tasks_repo.list_attempts_for_task(pred.id)
        latest_att = attempts[-1] if attempts else None
        base_sha = run_base_sha
        cand_sha = run_base_sha
        branch_ref = ""
        if latest_att is not None and latest_att.workspace_id is not None:
            ws = await tasks_repo.get_workspace(latest_att.workspace_id)
            if ws is not None:
                base_sha = ws.base_sha
                cand_sha = ws.candidate_sha or ws.base_sha
                branch_ref = ws.branch_ref
        hash_pairs.append((pred.id, cand_sha))
        cand_sha_by_task[pred.id] = cand_sha
        candidate_inputs.append(
            TaskCandidateInput(
                task_id=pred.id,
                title=pred.title,
                branch_ref=branch_ref,
                base_sha=base_sha,
                candidate_sha=cand_sha,
            )
        )

    upstream_hash = compute_upstream_set_hash(run_base_sha, hash_pairs)
    return upstream_hash, candidate_inputs, cand_sha_by_task


class SnapshotService:
    """Builds, reuses, and gate-checks intermediate Git integration snapshots (Q-09, AC-60)."""

    def __init__(
        self,
        *,
        db: Database,
        projects_repo: ProjectRepository,
        tasks_repo: TaskRepository,
        workflows_repo: WorkflowRepository,
        snapshots_repo: SnapshotRepository,
        gates_repo: GateRepository,
        audit_repo: AuditRepository,
        broker: EventBroker,
        git: GitCli,
        worktrees_root: Path,
        gate_service: GateService,
        config_getter: Callable[[], DiacheirisiConfig],
        policy_for_run_getter: Callable[[Project, WorkflowRunRecord], EffectivePolicy],
        scheduler_wakeup_cb: Callable[[], None] | None = None,
    ) -> None:
        """Initialize SnapshotService with GitOps, gate execution, and scheduler hooks."""
        self._db = db
        self._projects_repo = projects_repo
        self._tasks_repo = tasks_repo
        self._workflows_repo = workflows_repo
        self._snapshots_repo = snapshots_repo
        self._gates_repo = gates_repo
        self._audit_repo = audit_repo
        self._broker = broker
        self._git = git
        self._worktrees_root = worktrees_root
        self._gate_service = gate_service
        self._config_getter = config_getter
        self._policy_for_run_getter = policy_for_run_getter
        self._scheduler_wakeup_cb = scheduler_wakeup_cb
        self._inflight: dict[tuple[str, str], asyncio.Task[IntegrationSnapshotRecord | None]] = {}
        self._build_locks: dict[tuple[str, str], asyncio.Lock] = {}

    def set_scheduler_wakeup_cb(self, cb: Callable[[], None]) -> None:
        """Register scheduler wakeup callback invoked after snapshot completion."""
        self._scheduler_wakeup_cb = cb

    async def stop(self) -> None:
        """Cancel and await any background snapshot build tasks on shutdown."""
        for task in list(self._inflight.values()):
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        self._inflight.clear()

    async def resolve_task_snapshot_state(
        self,
        *,
        run: WorkflowRunRecord,
        task: TaskRecord,
        tasks_by_id: dict[str, TaskRecord],
        all_deps: Sequence[TaskDependencyRecord],
    ) -> tuple[bool, bool, IntegrationSnapshotRecord | None, str | None, list[TaskRecord]]:
        """Resolve code dependencies, upstream hash, and reusable snapshot for task."""
        has_code, upstream_tasks, all_completed = collect_code_upstream_tasks(
            task, tasks_by_id, all_deps
        )
        if not has_code or not all_completed:
            return has_code, all_completed, None, None, upstream_tasks

        upstream_hash, _inputs, _map = await compute_upstream_inputs_for_tasks(
            run_base_sha=run.base_sha,
            upstream_tasks=upstream_tasks,
            tasks_repo=self._tasks_repo,
        )
        existing = await self._snapshots_repo.find_reusable_snapshot(run.id, upstream_hash)
        return True, True, existing, upstream_hash, upstream_tasks

    def trigger_snapshot_build(
        self,
        *,
        run: WorkflowRunRecord,
        upstream_set_hash: str,
        upstream_tasks: Sequence[TaskRecord],
    ) -> None:
        """Deduplicate and launch a background snapshot build for (run_id, upstream_set_hash)."""
        key = (run.id, upstream_set_hash)
        existing_task = self._inflight.get(key)
        if existing_task is not None and not existing_task.done():
            return

        upstream_tuple = tuple(upstream_tasks)

        async def _runner() -> IntegrationSnapshotRecord | None:
            try:
                return await self.ensure_snapshot(
                    run=run,
                    upstream_set_hash=upstream_set_hash,
                    upstream_tasks=upstream_tuple,
                )
            except Exception as exc:
                _LOG.warning(
                    "snapshot.build_failed",
                    run_id=run.id,
                    upstream_set_hash=upstream_set_hash,
                    code=exc.code if isinstance(exc, DiacheirisiError) else "SNAPSHOT_BUILD_ERROR",
                    error=exc.message if isinstance(exc, DiacheirisiError) else str(exc),
                )
                await self._fail_orphaned_building_snapshot(
                    run=run,
                    upstream_set_hash=upstream_set_hash,
                    reason=f"Snapshot build failed: {exc}",
                )
                return None
            finally:
                self._inflight.pop(key, None)
                if self._scheduler_wakeup_cb is not None:
                    self._scheduler_wakeup_cb()

        bg = asyncio.create_task(_runner())
        self._inflight[key] = bg

    async def ensure_snapshot(
        self,
        *,
        run: WorkflowRunRecord,
        upstream_set_hash: str,
        upstream_tasks: Sequence[TaskRecord],
    ) -> IntegrationSnapshotRecord:
        """Build or reuse an intermediate integration snapshot with single-flight locking."""
        key = (run.id, upstream_set_hash)
        lock = self._build_locks.setdefault(key, asyncio.Lock())
        async with lock:
            return await self._ensure_snapshot_locked(
                run=run,
                upstream_set_hash=upstream_set_hash,
                upstream_tasks=upstream_tasks,
            )

    async def _ensure_snapshot_locked(
        self,
        *,
        run: WorkflowRunRecord,
        upstream_set_hash: str,
        upstream_tasks: Sequence[TaskRecord],
    ) -> IntegrationSnapshotRecord:
        """Execute snapshot build/gate sequence under the per-(run, hash) single-flight lock."""
        reusable = await self._snapshots_repo.find_reusable_snapshot(run.id, upstream_set_hash)
        if reusable is not None and reusable.state in {
            IntegrationSnapshotState.READY.value,
            IntegrationSnapshotState.CONFLICT.value,
            IntegrationSnapshotState.FAILED.value,
        }:
            return reusable

        project = await self._projects_repo.get_project(run.project_id)
        if project is None:
            raise DiacheirisiError(f"Project '{run.project_id}' not found for snapshot build")
        goal = await self._projects_repo.get_goal(run.goal_id)

        computed_hash, candidate_inputs, cand_sha_by_task = await compute_upstream_inputs_for_tasks(
            run_base_sha=run.base_sha,
            upstream_tasks=upstream_tasks,
            tasks_repo=self._tasks_repo,
        )
        effective_hash = upstream_set_hash or computed_hash
        if effective_hash != upstream_set_hash:
            reusable_effective = await self._snapshots_repo.find_reusable_snapshot(
                run.id, effective_hash
            )
            if reusable_effective is not None and reusable_effective.state in {
                IntegrationSnapshotState.READY.value,
                IntegrationSnapshotState.CONFLICT.value,
                IntegrationSnapshotState.FAILED.value,
            }:
                return reusable_effective

        cfg = self._config_getter()
        branch_prefix = (
            cfg.workspace.branch_prefix
            if cfg.workspace.branch_prefix.endswith("/")
            else f"{cfg.workspace.branch_prefix}/"
        )
        ws_id = new_ulid("ws")
        snap_id = new_ulid("snap")
        now = datetime.now(UTC)

        # Compute seq and branch_ref inside write_tx so concurrent builds never collide on snap-1.
        async with self._db.write_tx() as tx:
            existing_snaps = await self._snapshots_repo.list_snapshots_for_run(run.id)
            seq = len(existing_snaps) + 1
            existing_refs = {s.branch_ref for s in existing_snaps}
            branch_ref = f"refs/heads/{branch_prefix}{run.id}/snap-{seq}"
            while branch_ref in existing_refs:
                seq += 1
                branch_ref = f"refs/heads/{branch_prefix}{run.id}/snap-{seq}"
            snap_rec = await self._snapshots_repo.create_snapshot(
                tx,
                snapshot_id=snap_id,
                run_id=run.id,
                project_id=project.id,
                upstream_set_hash=effective_hash,
                upstream_task_ids=[t.id for t in upstream_tasks],
                upstream_candidate_shas=cand_sha_by_task,
                branch_ref=branch_ref,
                base_sha=run.base_sha,
                state=IntegrationSnapshotState.BUILDING.value,
                now=now,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="snapshot.created",
                source="orchestrator.snapshot",
                scope=EventScope(project_id=project.id, run_id=run.id),
                payload={
                    "snapshotId": snap_rec.id,
                    "upstreamSetHash": effective_hash,
                    "upstreamTaskIds": list(snap_rec.upstream_task_ids),
                    "branchRef": branch_ref,
                },
            )
        if env is not None:
            self._broker.publish_envelope(env)

        eff_strategy = str(
            run.policy_overrides.get("integrationStrategy", IntegrationStrategy.CHERRY_PICK.value)
        )
        strategy_lit = "merge_no_ff" if eff_strategy == "merge_no_ff" else "cherry_pick"

        try:
            build_res = await build_integration_snapshot(
                self._git,
                repo_path=Path(project.canonical_root),
                worktrees_root=self._worktrees_root,
                workspace_id=ws_id,
                run_id=run.id,
                snapshot_seq=seq,
                base_sha=run.base_sha,
                tasks=candidate_inputs,
                strategy=strategy_lit,
                branch_prefix=cfg.workspace.branch_prefix,
            )
        except (GitCommandError, DiacheirisiError) as exc:
            return await self._finalize_snapshot_failure(
                snap_rec=snap_rec,
                project_id=project.id,
                run_id=run.id,
                upstream_set_hash=effective_hash,
                target_state=IntegrationSnapshotState.FAILED,
                reason=f"Snapshot build failed: {exc}",
                blocking_reason=BlockingReason.MANUAL_ACTION,
            )
        except Exception as exc:
            with contextlib.suppress(Exception):
                await self._finalize_snapshot_failure(
                    snap_rec=snap_rec,
                    project_id=project.id,
                    run_id=run.id,
                    upstream_set_hash=effective_hash,
                    target_state=IntegrationSnapshotState.FAILED,
                    reason=f"Snapshot build failed unexpectedly: {exc}",
                    blocking_reason=BlockingReason.MANUAL_ACTION,
                )
            raise

        if build_res.status == "CONFLICT":
            conflicts_json: list[dict[str, object]] = [
                {
                    "path": item.path,
                    "baseSha": item.base_sha,
                    "candidateSha": item.candidate_sha,
                    "taskId": item.task_id,
                }
                for item in build_res.conflict_details
            ]
            async with self._db.write_tx() as tx:
                await self._tasks_repo.create_workspace(
                    tx,
                    workspace_id=ws_id,
                    project_id=project.id,
                    owner_attempt_id=None,
                    owner_run_id=run.id,
                    kind="snapshot",
                    canonical_path=build_res.worktree_path,
                    branch_ref=build_res.branch_ref,
                    base_sha=build_res.base_sha,
                    state=WorkspaceState.DIRTY,
                    expected_head_sha=build_res.base_sha,
                )
                conflict_state = transition_snapshot(
                    IntegrationSnapshotState(snap_rec.state),
                    IntegrationSnapshotState.CONFLICT,
                )
                snap_rec = await self._snapshots_repo.update_snapshot(
                    tx,
                    snap_rec.id,
                    expected_version=snap_rec.version,
                    state=conflict_state.value,
                    workspace_id=ws_id,
                    conflict_details=conflicts_json,
                )
            return await self._finalize_snapshot_failure(
                snap_rec=snap_rec,
                project_id=project.id,
                run_id=run.id,
                upstream_set_hash=effective_hash,
                target_state=IntegrationSnapshotState.CONFLICT,
                reason="Snapshot integration conflict",
                blocking_reason=BlockingReason.INTEGRATION_CONFLICT,
                conflicts=conflicts_json,
                already_updated=True,
            )

        assert build_res.snapshot_sha is not None
        snapshot_sha = build_res.snapshot_sha
        async with self._db.write_tx() as tx:
            await self._tasks_repo.create_workspace(
                tx,
                workspace_id=ws_id,
                project_id=project.id,
                owner_attempt_id=None,
                owner_run_id=run.id,
                kind="snapshot",
                canonical_path=build_res.worktree_path,
                branch_ref=build_res.branch_ref,
                base_sha=build_res.base_sha,
                state=WorkspaceState.CANDIDATE,
                expected_head_sha=snapshot_sha,
            )
            await self._tasks_repo.update_workspace_state(
                tx,
                ws_id,
                state=WorkspaceState.CANDIDATE,
                candidate_sha=snapshot_sha,
                expected_head_sha=snapshot_sha,
            )
            snap_rec = await self._snapshots_repo.update_snapshot(
                tx,
                snap_rec.id,
                expected_version=snap_rec.version,
                state=IntegrationSnapshotState.BUILDING.value,
                snapshot_sha=snapshot_sha,
                workspace_id=ws_id,
            )

        # Q-09: run snapshot gates in a detached worktree at snapshot_sha before unlocking tasks.
        try:
            gate_runs = await self._run_snapshot_gates(
                run=run,
                project=project,
                goal_text=goal.user_request if goal is not None else f"Snapshot {snap_rec.id}",
                snap_rec=snap_rec,
                snapshot_sha=snapshot_sha,
                upstream_tasks=upstream_tasks,
                snapshot_gates=cfg.workspace.snapshot_gates,
            )
        except Exception as exc:
            with contextlib.suppress(Exception):
                await self._finalize_snapshot_failure(
                    snap_rec=snap_rec,
                    project_id=project.id,
                    run_id=run.id,
                    upstream_set_hash=effective_hash,
                    target_state=IntegrationSnapshotState.FAILED,
                    reason=f"Snapshot gate execution failed: {exc}",
                    blocking_reason=BlockingReason.MANUAL_ACTION,
                )
            raise
        gate_summary: dict[str, object] = {g.gate_id: g.result for g in gate_runs}
        all_passed = all(
            g.result
            in {
                GateResult.PASS.value,
                GateResult.WAIVED.value,
                GateResult.NOT_APPLICABLE.value,
            }
            for g in gate_runs
        )

        if not all_passed:
            failed_names = [
                g.gate_id
                for g in gate_runs
                if g.result
                not in {
                    GateResult.PASS.value,
                    GateResult.WAIVED.value,
                    GateResult.NOT_APPLICABLE.value,
                }
            ]
            return await self._finalize_snapshot_failure(
                snap_rec=snap_rec,
                project_id=project.id,
                run_id=run.id,
                upstream_set_hash=effective_hash,
                target_state=IntegrationSnapshotState.FAILED,
                reason=f"Snapshot gates failed: {', '.join(failed_names)}",
                blocking_reason=BlockingReason.MANUAL_ACTION,
                gate_summary=gate_summary,
            )

        async with self._db.write_tx() as tx:
            ready_state = transition_snapshot(
                IntegrationSnapshotState(snap_rec.state),
                IntegrationSnapshotState.READY,
            )
            snap_rec = await self._snapshots_repo.update_snapshot(
                tx,
                snap_rec.id,
                expected_version=snap_rec.version,
                state=ready_state.value,
                gate_summary=gate_summary,
            )
            await self._audit_repo.append(
                tx,
                actor="system:snapshot",
                action="snapshot.ready",
                target=snap_rec.id,
                reason=f"Snapshot {snapshot_sha[:7]} passed Q-09 gates",
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="snapshot.ready",
                source="orchestrator.snapshot",
                scope=EventScope(project_id=project.id, run_id=run.id),
                payload={
                    "snapshotId": snap_rec.id,
                    "snapshotSha": snapshot_sha,
                    "upstreamSetHash": effective_hash,
                    "gateSummary": gate_summary,
                },
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return snap_rec

    async def _run_snapshot_gates(
        self,
        *,
        run: WorkflowRunRecord,
        project: Project,
        goal_text: str,
        snap_rec: IntegrationSnapshotRecord,
        snapshot_sha: str,
        upstream_tasks: Sequence[TaskRecord],
        snapshot_gates: tuple[str, ...],
    ) -> list[GateRunRecord]:
        """Execute Q-09 snapshot gates inside a detached worktree at snapshot_sha."""
        policy = self._policy_for_run_getter(project, run)
        gate_defs = await self._gates_repo.list_gate_definitions(project.id)
        union_write_paths = tuple(
            sorted({p for t in upstream_tasks for p in t.contract.scope.write_paths})
        )
        combined_denied = tuple(
            sorted(
                {
                    *policy.denied_paths,
                    *(p for t in upstream_tasks for p in t.contract.scope.denied_paths),
                }
            )
        )

        gate_runs: list[GateRunRecord] = []
        executed_names: set[str] = set()
        async with detached_snapshot_worktree(
            self._git,
            repo_path=Path(project.canonical_root),
            worktrees_root=self._worktrees_root,
            snapshot_id=new_ulid("grun"),
            commit_sha=snapshot_sha,
        ) as snap_dir:
            for gate_name in snapshot_gates:
                if gate_name == GateType.SCOPE.value:
                    if GateType.SCOPE.value in executed_names:
                        continue
                    executed_names.add(GateType.SCOPE.value)
                    gate_runs.append(
                        await self._gate_service.run_snapshot_scope_gate(
                            project=project,
                            run_id=run.id,
                            snapshot_id=snap_rec.id,
                            worktree_path=snap_dir,
                            base_sha=run.base_sha,
                            candidate_sha=snapshot_sha,
                            write_paths=union_write_paths,
                            denied_paths=combined_denied,
                        )
                    )
                    continue

                if gate_name == GateType.BUILD.value:
                    build_def = next(
                        (
                            g
                            for g in gate_defs
                            if g.type == GateType.BUILD.value or g.name == GateType.BUILD.value
                        ),
                        None,
                    )
                    if build_def is not None:
                        if build_def.name in executed_names:
                            continue
                        executed_names.add(build_def.name)
                        res = await self._gate_service.run_snapshot_named_gate(
                            gate_name=build_def.name,
                            project=project,
                            run_id=run.id,
                            snapshot_id=snap_rec.id,
                            worktree_path=snap_dir,
                            base_sha=run.base_sha,
                            candidate_sha=snapshot_sha,
                            policy=policy,
                            objective=goal_text,
                            gate_defs=gate_defs,
                        )
                        if res is not None:
                            gate_runs.append(res)
                    elif GateType.MERGEABILITY.value not in executed_names:
                        # Q-09: fallback to mergeability when project has no build gate definition.
                        executed_names.add(GateType.MERGEABILITY.value)
                        res = await self._gate_service.run_snapshot_named_gate(
                            gate_name=GateType.MERGEABILITY.value,
                            project=project,
                            run_id=run.id,
                            snapshot_id=snap_rec.id,
                            worktree_path=snap_dir,
                            base_sha=run.base_sha,
                            candidate_sha=snapshot_sha,
                            policy=policy,
                            objective=goal_text,
                            gate_defs=gate_defs,
                        )
                        if res is not None:
                            gate_runs.append(res)
                    continue

                if gate_name in executed_names:
                    continue
                executed_names.add(gate_name)
                res = await self._gate_service.run_snapshot_named_gate(
                    gate_name=gate_name,
                    project=project,
                    run_id=run.id,
                    snapshot_id=snap_rec.id,
                    worktree_path=snap_dir,
                    base_sha=run.base_sha,
                    candidate_sha=snapshot_sha,
                    policy=policy,
                    objective=goal_text,
                    gate_defs=gate_defs,
                )
                if res is not None:
                    gate_runs.append(res)

        return gate_runs

    async def _finalize_snapshot_failure(
        self,
        *,
        snap_rec: IntegrationSnapshotRecord,
        project_id: str,
        run_id: str,
        upstream_set_hash: str,
        target_state: IntegrationSnapshotState,
        reason: str,
        blocking_reason: BlockingReason,
        gate_summary: dict[str, object] | None = None,
        conflicts: Sequence[dict[str, object]] = (),
        already_updated: bool = False,
    ) -> IntegrationSnapshotRecord:
        """Mark snapshot FAILED/CONFLICT, flag affected PENDING consumers, and emit event."""
        tasks = await self._tasks_repo.list_tasks(run_id=run_id)
        tasks_by_id = {t.id: t for t in tasks}
        all_deps = await self._workflows_repo.list_task_dependencies(run_id)
        affected_tasks: list[TaskRecord] = []
        for task in tasks:
            if task.status is not TaskStatus.PENDING:
                continue
            has_code, upstreams, all_comp = collect_code_upstream_tasks(task, tasks_by_id, all_deps)
            if not has_code or not all_comp:
                continue
            h, _in, _m = await compute_upstream_inputs_for_tasks(
                run_base_sha=snap_rec.base_sha,
                upstream_tasks=upstreams,
                tasks_repo=self._tasks_repo,
            )
            if h == upstream_set_hash:
                affected_tasks.append(task)

        async with self._db.write_tx() as tx:
            if not already_updated:
                next_st = transition_snapshot(
                    IntegrationSnapshotState(snap_rec.state),
                    target_state,
                )
                snap_rec = await self._snapshots_repo.update_snapshot(
                    tx,
                    snap_rec.id,
                    expected_version=snap_rec.version,
                    state=next_st.value,
                    gate_summary=gate_summary,
                )
            for consumer in affected_tasks:
                await self._tasks_repo.update_task_status(
                    tx,
                    consumer.id,
                    expected_version=consumer.version,
                    status=TaskStatus.PENDING,
                    blocking_reasons=(blocking_reason,),
                    last_error_code=f"SNAPSHOT_{target_state.value}",
                )
            await self._audit_repo.append(
                tx,
                actor="system:snapshot",
                action=f"snapshot.{target_state.value.lower()}",
                target=snap_rec.id,
                reason=reason,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="snapshot.failed",
                source="orchestrator.snapshot",
                scope=EventScope(project_id=project_id, run_id=run_id),
                payload={
                    "snapshotId": snap_rec.id,
                    "state": target_state.value,
                    "upstreamSetHash": upstream_set_hash,
                    "reason": reason,
                    "conflicts": list(conflicts),
                },
                severity=Severity.ERROR,
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return snap_rec

    async def _fail_orphaned_building_snapshot(
        self,
        *,
        run: WorkflowRunRecord,
        upstream_set_hash: str,
        reason: str,
    ) -> None:
        """Transition orphaned BUILDING snapshot to FAILED so tasks do not hang."""
        with contextlib.suppress(Exception):
            snap = await self._snapshots_repo.find_reusable_snapshot(run.id, upstream_set_hash)
            if snap is not None and snap.state == IntegrationSnapshotState.BUILDING.value:
                await self._finalize_snapshot_failure(
                    snap_rec=snap,
                    project_id=run.project_id,
                    run_id=run.id,
                    upstream_set_hash=upstream_set_hash,
                    target_state=IntegrationSnapshotState.FAILED,
                    reason=reason,
                    blocking_reason=BlockingReason.MANUAL_ACTION,
                )
                return
            if snap is not None:
                return

            tasks = await self._tasks_repo.list_tasks(run_id=run.id)
            tasks_by_id = {t.id: t for t in tasks}
            all_deps = await self._workflows_repo.list_task_dependencies(run.id)
            affected_tasks: list[TaskRecord] = []
            for task in tasks:
                if task.status is not TaskStatus.PENDING:
                    continue
                has_code, upstreams, all_comp = collect_code_upstream_tasks(
                    task, tasks_by_id, all_deps
                )
                if not has_code or not all_comp:
                    continue
                h, _in, _m = await compute_upstream_inputs_for_tasks(
                    run_base_sha=run.base_sha,
                    upstream_tasks=upstreams,
                    tasks_repo=self._tasks_repo,
                )
                if h == upstream_set_hash:
                    affected_tasks.append(task)
            if not affected_tasks:
                return
            async with self._db.write_tx() as tx:
                for consumer in affected_tasks:
                    await self._tasks_repo.update_task_status(
                        tx,
                        consumer.id,
                        expected_version=consumer.version,
                        status=TaskStatus.PENDING,
                        blocking_reasons=(BlockingReason.MANUAL_ACTION,),
                        last_error_code="SNAPSHOT_FAILED",
                    )
