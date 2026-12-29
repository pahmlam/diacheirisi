"""Final integration branch assembly, review package, explicit accept/apply, and cleanup."""

from __future__ import annotations

import contextlib
from collections import deque
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

from diacheirisi.core.policy import EffectivePolicy
from diacheirisi.core.redaction import redact_text
from diacheirisi.core.state_machines import transition_candidate, transition_run
from diacheirisi.gitops.cleanup import cleanup_workspace as git_cleanup_workspace
from diacheirisi.gitops.git_cli import GitCli, GitCommandError
from diacheirisi.gitops.integration import (
    TaskCandidateInput,
    apply_candidate_to_target,
    build_integration_candidate,
    export_candidate_patch,
)
from diacheirisi.gitops.project_repo import resolve_commit_sha
from diacheirisi.gitops.worktree import WorktreeHandle
from diacheirisi.schemas.api import (
    CandidateDetailResponse,
    CleanupWorkspaceRequest,
    CleanupWorkspaceResponse,
    ExportPatchResponse,
)
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.domain import Project
from diacheirisi.schemas.enums import (
    BlockingReason,
    GateResult,
    GateType,
    IntegrationCandidateStatus,
    IntegrationStrategy,
    PathAccessMode,
    RunStatus,
    Severity,
    TaskStatus,
    WorkspaceState,
)
from diacheirisi.schemas.errors import (
    DiacheirisiError,
    IntegrationConflictError,
    NotFoundError,
    StaleVersionError,
    StateConflictError,
    ValidationError,
    WorkspaceQuarantinedError,
)
from diacheirisi.schemas.events import EventScope
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.schemas.workflow import (
    CandidateCommitMapping,
    CandidateConflictEntry,
    CandidateDiffSummary,
    IntegrationCandidateView,
    ReviewFinding,
)
from diacheirisi.server.orchestrator._gate_executors import to_gate_run_view
from diacheirisi.server.orchestrator.gate_service import GateService
from diacheirisi.server.orchestrator.lease_service import LeaseService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.gates import GateRepository, GateRunRecord
from diacheirisi.store.repos.integration import (
    IntegrationCandidateRecord,
    IntegrationRepository,
)
from diacheirisi.store.repos.leases import LeaseRepository
from diacheirisi.store.repos.projects import ProjectRepository, WorkflowRunRecord
from diacheirisi.store.repos.tasks import TaskRecord, TaskRepository
from diacheirisi.store.repos.usage import UsageRepository
from diacheirisi.store.repos.workflows import TaskDependencyRecord, WorkflowRepository


def to_candidate_view(rec: IntegrationCandidateRecord) -> IntegrationCandidateView:
    """Convert IntegrationCandidateRecord into API IntegrationCandidateView."""
    mapping = tuple(CandidateCommitMapping.model_validate(item) for item in rec.commit_mapping)
    conflicts = tuple(CandidateConflictEntry.model_validate(item) for item in rec.conflict_details)
    summary = (
        CandidateDiffSummary.model_validate(rec.diff_summary)
        if rec.diff_summary
        else CandidateDiffSummary()
    )
    return IntegrationCandidateView(
        id=rec.id,
        run_id=rec.run_id,
        project_id=rec.project_id,
        workspace_id=rec.workspace_id,
        branch_ref=rec.branch_ref,
        base_sha=rec.base_sha,
        candidate_sha=rec.candidate_sha,
        target_ref=rec.target_ref,
        target_head_sha_at_build=rec.target_head_sha_at_build,
        status=IntegrationCandidateStatus(rec.status),
        commit_mapping=mapping,
        conflict_details=conflicts,
        diff_summary=summary,
        review_package=rec.review_package,
        accepted_by=rec.accepted_by,
        accepted_at=rec.accepted_at,
        applied_by=rec.applied_by,
        applied_at=rec.applied_at,
        applied_target_sha=rec.applied_target_sha,
        version=rec.version,
        created_at=rec.created_at,
        updated_at=rec.updated_at,
    )


def _topo_order_tasks(
    tasks: list[TaskRecord],
    deps: list[TaskDependencyRecord],
) -> list[TaskRecord]:
    """Order run tasks topologically for deterministic integration assembly."""
    by_id = {t.id: t for t in tasks}
    adj: dict[str, list[str]] = {t.id: [] for t in tasks}
    in_deg: dict[str, int] = {t.id: 0 for t in tasks}
    seen: set[tuple[str, str]] = set()
    for dep in deps:
        if (
            dep.predecessor_id in by_id
            and dep.task_id in by_id
            and (dep.predecessor_id, dep.task_id) not in seen
        ):
            seen.add((dep.predecessor_id, dep.task_id))
            adj[dep.predecessor_id].append(dep.task_id)
            in_deg[dep.task_id] += 1
    queue: deque[str] = deque(tid for tid in by_id if in_deg[tid] == 0)
    ordered: list[TaskRecord] = []
    while queue:
        cur = queue.popleft()
        ordered.append(by_id[cur])
        for nxt in adj[cur]:
            in_deg[nxt] -= 1
            if in_deg[nxt] == 0:
                queue.append(nxt)
    if len(ordered) < len(tasks):
        seen_ids = {t.id for t in ordered}
        ordered.extend(t for t in tasks if t.id not in seen_ids)
    return ordered


class IntegrationService:
    """Orchestrates integration candidate assembly, review packages, accept, apply, and cleanup."""

    def __init__(
        self,
        *,
        db: Database,
        projects_repo: ProjectRepository,
        tasks_repo: TaskRepository,
        workflows_repo: WorkflowRepository,
        gates_repo: GateRepository,
        integration_repo: IntegrationRepository,
        leases_repo: LeaseRepository,
        usage_repo: UsageRepository,
        artifacts: ArtifactStore,
        audit_repo: AuditRepository,
        broker: EventBroker,
        git: GitCli,
        worktrees_root: Path,
        config_getter: Callable[[], DiacheirisiConfig],
        lease_service: LeaseService,
        gate_service: GateService,
        policy_for_run_getter: Callable[[Project, WorkflowRunRecord], EffectivePolicy],
    ) -> None:
        """Initialize integration service with store, GitOps, lease, and gate dependencies."""
        self._db = db
        self._projects_repo = projects_repo
        self._tasks_repo = tasks_repo
        self._workflows_repo = workflows_repo
        self._gates_repo = gates_repo
        self._integration_repo = integration_repo
        self._leases_repo = leases_repo
        self._usage_repo = usage_repo
        self._artifacts = artifacts
        self._audit_repo = audit_repo
        self._broker = broker
        self._git = git
        self._worktrees_root = worktrees_root
        self._config_getter = config_getter
        self._lease_service = lease_service
        self._gate_service = gate_service
        self._policy_for_run_getter = policy_for_run_getter

    async def build_candidate(
        self,
        run_id: str,
        *,
        strategy: IntegrationStrategy | None = None,
        actor: str,
    ) -> CandidateDetailResponse:
        """Assemble integration candidate in topo order and run candidate gates + review."""
        run = await self._projects_repo.get_run(run_id)
        if run is None:
            raise NotFoundError(f"Workflow run '{run_id}' not found")
        project = await self._projects_repo.get_project(run.project_id)
        if project is None:
            raise NotFoundError(f"Project '{run.project_id}' not found")
        goal = await self._projects_repo.get_goal(run.goal_id)

        tasks = await self._tasks_repo.list_tasks(run_id=run_id)
        for task in tasks:
            active = await self._tasks_repo.get_active_attempt_for_task(task.id)
            if active is not None:
                raise StateConflictError(
                    f"Cannot build integration candidate while task '{task.id}' has active attempt"
                )
            if task.status not in {TaskStatus.COMPLETED, TaskStatus.SKIPPED}:
                raise StateConflictError(
                    f"Cannot integrate run '{run_id}'; task '{task.logical_key}' is "
                    f"'{task.status.value}'"
                )

        deps = await self._workflows_repo.list_task_dependencies(run_id)
        ordered_tasks = _topo_order_tasks(tasks, deps)
        candidate_inputs: list[TaskCandidateInput] = []
        for task in ordered_tasks:
            if task.status is not TaskStatus.COMPLETED:
                continue
            attempts = await self._tasks_repo.list_attempts_for_task(task.id)
            latest_att = attempts[-1] if attempts else None
            if latest_att is None or latest_att.workspace_id is None:
                continue
            ws = await self._tasks_repo.get_workspace(latest_att.workspace_id)
            if ws is None:
                continue
            cand_sha = ws.candidate_sha or ws.base_sha
            if cand_sha != ws.base_sha:
                candidate_inputs.append(
                    TaskCandidateInput(
                        task_id=task.id,
                        title=task.title,
                        branch_ref=ws.branch_ref,
                        base_sha=ws.base_sha,
                        candidate_sha=cand_sha,
                    )
                )

        cfg = self._config_getter()
        eff_strategy = (
            strategy.value
            if strategy is not None
            else str(
                run.policy_overrides.get(
                    "integrationStrategy", IntegrationStrategy.CHERRY_PICK.value
                )
            )
        )
        strategy_lit = "merge_no_ff" if eff_strategy == "merge_no_ff" else "cherry_pick"
        ws_id = new_ulid("ws")
        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            lease = await self._lease_service.acquire_integration_lease(
                tx,
                repo_identity=project.repo_identity,
                run_id=run_id,
                now=now,
            )
            await self._leases_repo.create_path_reservations(
                tx,
                lease_id=lease.id,
                run_id=run_id,
                task_id=ordered_tasks[0].id if ordered_tasks else run_id,
                attempt_id=None,
                repo_identity=project.repo_identity,
                scopes=("**",),
                access_mode=PathAccessMode.EXCLUSIVE_INTEGRATION.value,
                now=now,
            )
            prior = await self._integration_repo.get_latest_candidate_for_run(run_id)
            if prior is not None and prior.status in {"READY", "CONFLICT", "ACCEPTED"}:
                stale_status = transition_candidate(
                    IntegrationCandidateStatus(prior.status),
                    IntegrationCandidateStatus.STALE,
                )
                await self._integration_repo.update_candidate(
                    tx,
                    prior.id,
                    expected_version=prior.version,
                    status=stale_status.value,
                    now=now,
                )
            branch_prefix = (
                cfg.workspace.branch_prefix
                if cfg.workspace.branch_prefix.endswith("/")
                else f"{cfg.workspace.branch_prefix}/"
            )
            target_head = await resolve_commit_sha(
                self._git, Path(project.canonical_root), run.target_ref
            )
            cand_rec = await self._integration_repo.create_candidate(
                tx,
                run_id=run_id,
                project_id=project.id,
                branch_ref=f"refs/heads/{branch_prefix}{run_id}/integration",
                base_sha=run.base_sha,
                target_ref=run.target_ref,
                target_head_sha_at_build=target_head,
                status=IntegrationCandidateStatus.BUILDING.value,
                now=now,
            )

        try:
            await self._lease_service.assert_active_lease(lease.id, lease.generation)
            build_res = await build_integration_candidate(
                self._git,
                repo_path=Path(project.canonical_root),
                worktrees_root=self._worktrees_root,
                workspace_id=ws_id,
                run_id=run_id,
                base_sha=run.base_sha,
                target_ref=run.target_ref,
                tasks=candidate_inputs,
                strategy=strategy_lit,
                branch_prefix=cfg.workspace.branch_prefix,
            )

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
                conflict_mapping: list[dict[str, object]] = [
                    {
                        "taskId": m.task_id,
                        "sourceSha": m.source_sha,
                        "integratedSha": m.integrated_sha,
                        "title": m.title,
                    }
                    for m in build_res.commit_mapping
                ]
                async with self._db.write_tx() as tx:
                    await self._tasks_repo.create_workspace(
                        tx,
                        workspace_id=ws_id,
                        project_id=project.id,
                        owner_attempt_id=None,
                        owner_run_id=run_id,
                        kind="integration",
                        canonical_path=build_res.worktree_path,
                        branch_ref=build_res.branch_ref,
                        base_sha=build_res.base_sha,
                        state=WorkspaceState.DIRTY,
                        expected_head_sha=build_res.base_sha,
                    )
                    await self._integration_repo.update_candidate(
                        tx,
                        cand_rec.id,
                        expected_version=cand_rec.version,
                        status=IntegrationCandidateStatus.CONFLICT.value,
                        workspace_id=ws_id,
                        commit_mapping=conflict_mapping,
                        conflict_details=conflicts_json,
                    )
                    latest_run = await self._projects_repo.get_run(run_id)
                    if latest_run is not None:
                        await self._projects_repo.update_run_status(
                            tx,
                            run_id,
                            expected_version=latest_run.version,
                            status=latest_run.status,
                            blocking_reasons=(BlockingReason.INTEGRATION_CONFLICT,),
                        )
                    env = await self._broker.emit_in_tx(
                        tx,
                        event_type="integration.conflict",
                        source="orchestrator.integration",
                        scope=EventScope(project_id=project.id, run_id=run_id),
                        payload={"candidateId": cand_rec.id, "conflicts": conflicts_json},
                        severity=Severity.ERROR,
                    )
                if env is not None:
                    self._broker.publish_envelope(env)
                raise IntegrationConflictError(
                    "Integration candidate assembly encountered merge conflicts",
                    details={"candidateId": cand_rec.id, "conflicts": conflicts_json},
                )

            assert build_res.candidate_sha is not None
            mapping_json: list[dict[str, object]] = [
                {
                    "taskId": m.task_id,
                    "sourceSha": m.source_sha,
                    "integratedSha": m.integrated_sha,
                    "title": m.title,
                }
                for m in build_res.commit_mapping
            ]
            diff_json: dict[str, object] = {
                "filesChanged": build_res.diff_summary.files_changed,
                "insertions": build_res.diff_summary.insertions,
                "deletions": build_res.diff_summary.deletions,
                "binaryCount": build_res.diff_summary.binary_count,
            }
            async with self._db.write_tx() as tx:
                await self._tasks_repo.create_workspace(
                    tx,
                    workspace_id=ws_id,
                    project_id=project.id,
                    owner_attempt_id=None,
                    owner_run_id=run_id,
                    kind="integration",
                    canonical_path=build_res.worktree_path,
                    branch_ref=build_res.branch_ref,
                    base_sha=build_res.base_sha,
                    state=WorkspaceState.CANDIDATE,
                    expected_head_sha=build_res.candidate_sha,
                )
                await self._tasks_repo.update_workspace_state(
                    tx,
                    ws_id,
                    state=WorkspaceState.CANDIDATE,
                    candidate_sha=build_res.candidate_sha,
                    expected_head_sha=build_res.candidate_sha,
                )
                cand_rec = await self._integration_repo.update_candidate(
                    tx,
                    cand_rec.id,
                    expected_version=cand_rec.version,
                    status=IntegrationCandidateStatus.READY.value,
                    workspace_id=ws_id,
                    candidate_sha=build_res.candidate_sha,
                    commit_mapping=mapping_json,
                    diff_summary=diff_json,
                )

            policy = self._policy_for_run_getter(project, run)
            objective = goal.user_request if goal is not None else f"Run {run_id}"
            gate_runs = await self._gate_service.evaluate_candidate_gates(
                run,
                cand_rec,
                worktree_path=Path(build_res.worktree_path),
                project=project,
                policy=policy,
                objective=objective,
            )
            review_pkg = await self._assemble_review_package(
                run=run,
                project=project,
                candidate=cand_rec,
                tasks=tasks,
                gate_runs=gate_runs,
                goal_text=objective,
            )
            async with self._db.write_tx() as tx:
                cand_rec = await self._integration_repo.update_candidate(
                    tx,
                    cand_rec.id,
                    expected_version=cand_rec.version,
                    status=IntegrationCandidateStatus.READY.value,
                    review_package=review_pkg,
                )
                cur_run = await self._projects_repo.get_run(run_id)
                if cur_run is not None and cur_run.status is RunStatus.RUNNING:
                    nxt_status = transition_run(cur_run.status, RunStatus.AWAITING_ACCEPTANCE)
                    await self._projects_repo.update_run_status(
                        tx,
                        run_id,
                        expected_version=cur_run.version,
                        status=nxt_status,
                        blocking_reasons=(BlockingReason.MANUAL_ACTION,),
                    )
                await self._audit_repo.append(
                    tx,
                    actor=actor,
                    action="candidate.build",
                    target=cand_rec.id,
                    reason=f"Built candidate {build_res.candidate_sha[:7]}",
                )
            return await self.get_candidate_detail(run_id)
        finally:
            with contextlib.suppress(DiacheirisiError):
                async with self._db.write_tx() as tx:
                    await self._lease_service.release_lease(
                        tx,
                        lease.id,
                        expected_generation=lease.generation,
                    )

    async def _assemble_review_package(
        self,
        *,
        run: WorkflowRunRecord,
        project: Project,
        candidate: IntegrationCandidateRecord,
        tasks: list[TaskRecord],
        gate_runs: list[GateRunRecord],
        goal_text: str,
    ) -> dict[str, object]:
        """Assemble the structured review package persisted on IntegrationCandidate."""
        target_cur = await resolve_commit_sha(
            self._git, Path(project.canonical_root), run.target_ref
        )

        exceptions: list[str] = []
        for g in gate_runs:
            if g.result == GateResult.WAIVED.value:
                exceptions.append(f"waived:{g.gate_id}:{g.waive_reason or ''}")
            if g.executor == "trusted-host":
                exceptions.append(f"trusted-host:{g.gate_id}")

        return {
            "goal": goal_text,
            "baseSha": candidate.base_sha,
            "candidateSha": candidate.candidate_sha,
            "integrationBranch": candidate.branch_ref,
            "targetRef": run.target_ref,
            "targetDiverged": target_cur != candidate.base_sha,
            "diffSummary": candidate.diff_summary,
            "tasksCount": len(tasks),
            "completedCount": sum(1 for t in tasks if t.status is TaskStatus.COMPLETED),
            "policyExceptions": exceptions,
        }

    async def get_candidate_detail(self, run_id: str) -> CandidateDetailResponse:
        """Fetch latest candidate details, live target divergence/clean status, and gates."""
        run = await self._projects_repo.get_run(run_id)
        if run is None:
            raise NotFoundError(f"Workflow run '{run_id}' not found")
        project = await self._projects_repo.get_project(run.project_id)
        if project is None:
            raise NotFoundError(f"Project '{run.project_id}' not found")
        cand = await self._integration_repo.get_latest_candidate_for_run(run_id)
        if cand is None:
            raise NotFoundError(f"No integration candidate found for run '{run_id}'")

        target_cur: str | None = None
        target_clean = True
        with contextlib.suppress(GitCommandError, DiacheirisiError):
            repo_path = Path(project.canonical_root)
            target_cur = await resolve_commit_sha(self._git, repo_path, run.target_ref)
            status_res = await self._git.run(
                repo_path, ("status", "--porcelain=v2", "-z", "--untracked-files=all")
            )
            target_clean = not status_res.stdout.strip(b"\x00")
        target_diverged = target_cur is not None and target_cur != cand.base_sha

        gate_runs = await self._gates_repo.list_gate_runs(
            run_id=run_id, candidate_id=cand.id, include_stale=True
        )
        gate_views = tuple(to_gate_run_view(g) for g in gate_runs)
        findings: list[ReviewFinding] = []
        exceptions: list[str] = []
        for g in gate_runs:
            if not g.stale:
                for raw_f in g.findings:
                    findings.append(ReviewFinding.model_validate(raw_f))
            if g.result == GateResult.WAIVED.value:
                exceptions.append(f"Waived gate '{g.gate_id}': {g.waive_reason or ''}")
            if g.executor == "trusted-host":
                exceptions.append(f"Trusted-host execution used for '{g.gate_id}'")

        return CandidateDetailResponse(
            candidate=to_candidate_view(cand),
            target_current_sha=target_cur,
            target_diverged=target_diverged,
            target_clean=target_clean,
            gate_runs=gate_views,
            findings=tuple(findings),
            policy_exceptions=tuple(exceptions),
        )

    async def accept_candidate(
        self,
        run_id: str,
        *,
        expected_candidate_sha: str,
        expected_version: int | None = None,
        actor: str,
        reason: str = "",
    ) -> CandidateDetailResponse:
        """Explicitly accept a verified integration candidate without pushing (AC-45)."""
        cand = await self._integration_repo.get_latest_candidate_for_run(run_id)
        if cand is None:
            raise NotFoundError(f"No integration candidate found for run '{run_id}'")
        if expected_version is not None and cand.version != expected_version:
            raise StaleVersionError(
                f"Candidate '{cand.id}' version mismatch",
                details={"currentVersion": cand.version},
            )
        if cand.status != IntegrationCandidateStatus.READY.value:
            raise StateConflictError(
                f"Candidate '{cand.id}' cannot be accepted in status '{cand.status}'"
            )
        if cand.candidate_sha != expected_candidate_sha:
            raise StaleVersionError(
                "Candidate SHA changed; review latest candidate before accepting",
                details={"expected": expected_candidate_sha, "actual": cand.candidate_sha},
            )

        gate_runs = await self._gates_repo.list_gate_runs(
            run_id=run_id, candidate_id=cand.id, include_stale=True
        )
        non_stale = [g for g in gate_runs if not g.stale and g.candidate_sha == cand.candidate_sha]
        if not non_stale:
            raise StateConflictError("No current gate runs verified for candidate SHA")
        for g in non_stale:
            if g.result not in {GateResult.PASS.value, GateResult.WAIVED.value}:
                raise StateConflictError(
                    f"Gate '{g.gate_id}' has blocking result '{g.result}'",
                    details={"gateRunId": g.id, "result": g.result},
                )

        gate_defs = await self._gates_repo.list_gate_definitions(cand.project_id)
        required_gates: set[str] = {
            GateType.MERGEABILITY.value,
            GateType.INDEPENDENT_REVIEW.value,
            *(g.name for g in gate_defs if g.mandatory),
        }
        verified_gates = {g.gate_id for g in non_stale} | {
            g.gate_type for g in non_stale if g.gate_type == GateType.INDEPENDENT_REVIEW.value
        }
        missing_gates = sorted(required_gates - verified_gates)
        if missing_gates:
            raise StateConflictError(
                f"Missing required candidate gates: {', '.join(missing_gates)}",
                details={"missingGates": missing_gates},
            )

        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            next_status = transition_candidate(
                IntegrationCandidateStatus(cand.status),
                IntegrationCandidateStatus.ACCEPTED,
            )
            await self._integration_repo.update_candidate(
                tx,
                cand.id,
                expected_version=cand.version,
                status=next_status.value,
                accepted_by=actor,
                accepted_at=now,
                now=now,
            )
            run = await self._projects_repo.get_run(run_id)
            if run is not None and run.status in {
                RunStatus.RUNNING,
                RunStatus.AWAITING_ACCEPTANCE,
            }:
                if run.status is RunStatus.RUNNING:
                    mid = transition_run(run.status, RunStatus.AWAITING_ACCEPTANCE)
                    run = await self._projects_repo.update_run_status(
                        tx, run.id, expected_version=run.version, status=mid, now=now
                    )
                done = transition_run(run.status, RunStatus.COMPLETED)
                await self._projects_repo.update_run_status(
                    tx,
                    run.id,
                    expected_version=run.version,
                    status=done,
                    blocking_reasons=(),
                    now=now,
                )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="candidate.accepted",
                target=cand.id,
                reason=reason or f"Accepted candidate {expected_candidate_sha[:7]}",
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="candidate.accepted",
                source="orchestrator.integration",
                scope=EventScope(project_id=cand.project_id, run_id=run_id),
                payload={"candidateId": cand.id, "candidateSha": cand.candidate_sha},
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return await self.get_candidate_detail(run_id)

    async def export_patch(
        self,
        run_id: str,
        *,
        actor: str,
        reason: str = "",
    ) -> ExportPatchResponse:
        """Export unified diff patch for the run's latest integration candidate."""
        cand = await self._integration_repo.get_latest_candidate_for_run(run_id)
        if cand is None or cand.candidate_sha is None or cand.workspace_id is None:
            raise NotFoundError(f"No built integration candidate found for run '{run_id}'")
        ws = await self._tasks_repo.get_workspace(cand.workspace_id)
        if ws is None:
            raise NotFoundError(f"Integration workspace '{cand.workspace_id}' not found")
        patch_text = await export_candidate_patch(
            self._git,
            worktree_path=Path(ws.canonical_path),
            base_sha=cand.base_sha,
            candidate_sha=cand.candidate_sha,
        )
        redacted_patch = redact_text(patch_text)
        blob = await self._artifacts.store_text(redacted_patch, redact=True)
        async with self._db.write_tx() as tx:
            art = await self._artifacts.record_metadata(
                tx,
                blob=blob,
                producer_ref=cand.id,
                artifact_type="candidate_patch",
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="candidate.export_patch",
                target=cand.id,
                reason=reason or "Exported integration patch",
            )
        return ExportPatchResponse(
            candidate_id=cand.id,
            candidate_sha=cand.candidate_sha,
            artifact_id=art.id,
            patch_text=redacted_patch,
        )

    async def apply_candidate(
        self,
        run_id: str,
        *,
        expected_target_sha: str,
        expected_version: int | None = None,
        actor: str,
        reason: str = "",
    ) -> CandidateDetailResponse:
        """Explicitly apply an ACCEPTED candidate to local target branch (Q-08, AC-15)."""
        cand = await self._integration_repo.get_latest_candidate_for_run(run_id)
        if cand is None:
            raise NotFoundError(f"No integration candidate found for run '{run_id}'")
        if expected_version is not None and cand.version != expected_version:
            raise StaleVersionError(
                f"Candidate '{cand.id}' version mismatch",
                details={"currentVersion": cand.version},
            )
        if cand.status != IntegrationCandidateStatus.ACCEPTED.value or cand.candidate_sha is None:
            raise StateConflictError(
                f"Candidate '{cand.id}' must be ACCEPTED before applying (status '{cand.status}')"
            )
        project = await self._projects_repo.get_project(cand.project_id)
        if project is None:
            raise NotFoundError(f"Project '{cand.project_id}' not found")

        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            lease = await self._lease_service.acquire_integration_lease(
                tx, repo_identity=project.repo_identity, run_id=run_id, now=now
            )
        try:
            await self._lease_service.assert_active_lease(lease.id, lease.generation)
            res = await apply_candidate_to_target(
                self._git,
                repo_path=Path(project.canonical_root),
                target_ref=cand.target_ref,
                base_sha=cand.base_sha,
                candidate_sha=cand.candidate_sha,
                expected_target_sha=expected_target_sha,
            )
            async with self._db.write_tx() as tx:
                next_status = transition_candidate(
                    IntegrationCandidateStatus(cand.status),
                    IntegrationCandidateStatus.APPLIED,
                )
                await self._integration_repo.update_candidate(
                    tx,
                    cand.id,
                    expected_version=cand.version,
                    status=next_status.value,
                    applied_by=actor,
                    applied_at=now,
                    applied_target_sha=res.applied_target_sha,
                    now=now,
                )
                if cand.workspace_id is not None:
                    await self._tasks_repo.update_workspace_state(
                        tx,
                        cand.workspace_id,
                        state=WorkspaceState.INTEGRATED,
                        expected_head_sha=res.applied_target_sha,
                        now=now,
                    )
                await self._audit_repo.append(
                    tx,
                    actor=actor,
                    action="candidate.applied",
                    target=cand.id,
                    reason=reason
                    or f"Applied to {cand.target_ref} -> {res.applied_target_sha[:7]}",
                )
                env = await self._broker.emit_in_tx(
                    tx,
                    event_type="candidate.applied",
                    source="orchestrator.integration",
                    scope=EventScope(project_id=cand.project_id, run_id=run_id),
                    payload={
                        "candidateId": cand.id,
                        "appliedTargetSha": res.applied_target_sha,
                        "targetRef": cand.target_ref,
                    },
                )
            if env is not None:
                self._broker.publish_envelope(env)
            return await self.get_candidate_detail(run_id)
        finally:
            with contextlib.suppress(DiacheirisiError):
                async with self._db.write_tx() as tx:
                    await self._lease_service.release_lease(
                        tx, lease.id, expected_generation=lease.generation
                    )

    async def cleanup_workspace(
        self,
        workspace_id: str,
        *,
        req: CleanupWorkspaceRequest,
        actor: str,
    ) -> CleanupWorkspaceResponse:
        """Preview or execute ownership-verified worktree cleanup (AC-15)."""
        ws = await self._tasks_repo.get_workspace(workspace_id)
        if ws is None:
            raise NotFoundError(f"Workspace '{workspace_id}' not found")
        project = await self._projects_repo.get_project(ws.project_id)
        if project is None:
            raise NotFoundError(f"Project '{ws.project_id}' not found")
        if not req.preview and not req.reason.strip():
            raise ValidationError("Cleanup execution requires a non-empty reason")

        owner_att = (
            ws.owner_attempt_id
            if ws.owner_attempt_id is not None
            else (f"integration-{ws.owner_run_id}" if ws.owner_run_id is not None else "")
        )
        handle = WorktreeHandle(
            workspace_id=ws.id,
            repo_identity=project.repo_identity,
            worktree_path=ws.canonical_path,
            branch_ref=ws.branch_ref,
            base_sha=ws.base_sha,
            owner_attempt_id=owner_att,
        )
        target_ref = "HEAD"
        if ws.owner_run_id is not None:
            run = await self._projects_repo.get_run(ws.owner_run_id)
            if run is not None:
                target_ref = run.target_ref

        try:
            res = await git_cleanup_workspace(
                self._git,
                repo_path=Path(project.canonical_root),
                worktrees_root=self._worktrees_root,
                handle=handle,
                preview=req.preview,
                confirmed_dirty_cleanup=req.confirm_dirty,
                delete_branch=req.delete_branch,
                target_ref=target_ref,
                workspace_state=ws.state,
            )
        except WorkspaceQuarantinedError:
            async with self._db.write_tx() as tx:
                await self._tasks_repo.update_workspace_state(
                    tx,
                    ws.id,
                    state=WorkspaceState.QUARANTINED,
                    external_modified=True,
                )
            raise

        next_state = ws.state
        if res.removed:
            async with self._db.write_tx() as tx:
                updated_ws = await self._tasks_repo.update_workspace_state(
                    tx, ws.id, state=WorkspaceState.REMOVED
                )
                next_state = updated_ws.state
                await self._audit_repo.append(
                    tx,
                    actor=actor,
                    action="workspace.cleanup",
                    target=ws.id,
                    reason=req.reason,
                )
                env = await self._broker.emit_in_tx(
                    tx,
                    event_type="workspace.removed",
                    source="orchestrator.integration",
                    scope=EventScope(project_id=ws.project_id, run_id=ws.owner_run_id),
                    payload={"workspaceId": ws.id, "branchDeleted": res.branch_deleted},
                )
            if env is not None:
                self._broker.publish_envelope(env)

        return CleanupWorkspaceResponse(
            workspace_id=ws.id,
            preview=req.preview,
            cleaned=res.removed,
            dirty_paths=res.preview.dirty_paths,
            unmerged_commits_count=res.preview.unmerged_commits_count,
            would_remove_branch=res.preview.would_remove_branch,
            requires_force_confirm=res.preview.requires_force_confirm,
            blocked_reason=res.preview.blocked_reason,
            state=next_state,
        )
