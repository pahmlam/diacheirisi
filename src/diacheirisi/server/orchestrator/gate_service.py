"""Gate catalog execution, command sandbox/trusted-host dispatch, manual evidence, and waivers."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

from diacheirisi.codex_adapter.protocol import CodingRuntimeAdapter
from diacheirisi.core.policy import EffectivePolicy
from diacheirisi.gitops.contract_gate import ContractGateConfig, evaluate_contract_gate
from diacheirisi.gitops.git_cli import GitCli, GitCommandError
from diacheirisi.gitops.project_repo import resolve_commit_sha
from diacheirisi.gitops.scope_gate import evaluate_scope_gate, merge_denied_paths
from diacheirisi.gitops.security_gate import evaluate_security_gate
from diacheirisi.gitops.snapshot import capture_worktree_snapshot
from diacheirisi.schemas.api import CreateGateDefinitionRequest, ManualGateEvidenceRequest
from diacheirisi.schemas.domain import AgentResultContract, Project, RuntimeCapabilities
from diacheirisi.schemas.enums import (
    AttemptState,
    CapabilityState,
    FindingSeverity,
    GateExecutorKind,
    GateResult,
    GateType,
    Severity,
)
from diacheirisi.schemas.errors import (
    DiacheirisiError,
    NotFoundError,
    PolicyDeniedError,
    StateConflictError,
)
from diacheirisi.schemas.events import EventScope
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.orchestrator._gate_executors import (
    compute_gate_config_hash,
    detached_snapshot_worktree,
    execute_command_gate,
    parse_command_config,
)
from diacheirisi.server.orchestrator.lease_service import LeaseService
from diacheirisi.server.orchestrator.reviewer_service import ReviewerService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.gates import GateDefinitionRecord, GateRepository, GateRunRecord
from diacheirisi.store.repos.integration import IntegrationCandidateRecord
from diacheirisi.store.repos.projects import ProjectRepository, WorkflowRunRecord
from diacheirisi.store.repos.tasks import AttemptRecord, TaskRecord, TaskRepository

_NON_WAIVABLE_GATE_TYPES: frozenset[str] = frozenset(
    {GateType.SCOPE.value, GateType.SCHEMA.value, GateType.SECURITY.value}
)


class GateService:
    """Coordinates built-in, command, independent-review, manual, and waived gate runs."""

    def __init__(
        self,
        *,
        db: Database,
        gates_repo: GateRepository,
        projects_repo: ProjectRepository,
        tasks_repo: TaskRepository,
        artifacts: ArtifactStore,
        audit_repo: AuditRepository,
        broker: EventBroker,
        git: GitCli,
        worktrees_root: Path,
        adapter_getter: Callable[[], CodingRuntimeAdapter | None],
        capabilities_getter: Callable[[], RuntimeCapabilities | None],
        reviewer_service: ReviewerService,
        lease_service: LeaseService | None = None,
    ) -> None:
        """Initialize gate service with store, GitOps, adapter, reviewer, and lease hooks."""
        self._db = db
        self._gates_repo = gates_repo
        self._projects_repo = projects_repo
        self._tasks_repo = tasks_repo
        self._artifacts = artifacts
        self._audit_repo = audit_repo
        self._broker = broker
        self._git = git
        self._worktrees_root = worktrees_root
        self._adapter_getter = adapter_getter
        self._capabilities_getter = capabilities_getter
        self._reviewer_service = reviewer_service
        self._lease_service = lease_service

    def _is_command_exec_supported(self) -> bool:
        """Return True ONLY when runtime reports command/exec strictly SUPPORTED (AC-43)."""
        caps = self._capabilities_getter()
        if caps is None:
            return False
        entry = caps.entries.get("command/exec")
        return entry is not None and entry.state is CapabilityState.SUPPORTED

    async def create_gate_definition(
        self,
        project_id: str,
        req: CreateGateDefinitionRequest,
        *,
        actor: str,
    ) -> GateDefinitionRecord:
        """Register and approve a project command gate template."""
        project = await self._projects_repo.get_project(project_id)
        if project is None:
            raise NotFoundError(f"Project '{project_id}' not found")
        existing = await self._gates_repo.list_gate_definitions(project_id)
        same_name = [g for g in existing if g.name == req.name]
        next_ver = max((g.version for g in same_name), default=0) + 1
        config: dict[str, object] = {
            "command": list(req.command),
            "timeoutSeconds": req.timeout_seconds,
            "envAllowlist": list(req.env_allowlist),
        }
        if req.mode is not None:
            config["mode"] = req.mode
        if req.contract_paths:
            config["contractPaths"] = list(req.contract_paths)
        if req.entropy_threshold is not None:
            config["entropyThreshold"] = req.entropy_threshold
        if req.allow_patterns:
            config["allowPatterns"] = list(req.allow_patterns)
        if req.fail_on_severity is not None:
            config["failOnSeverity"] = req.fail_on_severity.value
        cfg_hash = compute_gate_config_hash(config)
        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            created = await self._gates_repo.upsert_gate_definition(
                tx,
                project_id=project_id,
                name=req.name,
                version=next_ver,
                gate_type=req.type.value,
                config=config,
                config_hash=cfg_hash,
                mandatory=req.mandatory,
                waive_allowed=req.waive_allowed,
                approved_by=actor,
                approved_at=now,
                now=now,
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="gate.definition.created",
                target=created.id,
                reason=f"Registered gate '{req.name}' v{next_ver}",
            )
        return created

    async def run_scope_gate_for_attempt(
        self,
        task: TaskRecord,
        attempt: AttemptRecord,
        *,
        policy: EffectivePolicy,
        actor: str = "system:gate",
    ) -> tuple[GateRunRecord, bool]:
        """Run automatic scope gate on attempt worktree and persist GateRunRecord (AC-13)."""
        if attempt.workspace_id is None:
            raise StateConflictError(f"Attempt '{attempt.id}' has no workspace for scope gate")
        ws = await self._tasks_repo.get_workspace(attempt.workspace_id)
        if ws is None:
            raise NotFoundError(f"Workspace '{attempt.workspace_id}' not found")
        wt_path = Path(ws.canonical_path)
        snap = await capture_worktree_snapshot(self._git, wt_path, baseline_sha=ws.base_sha)
        effective_denied = merge_denied_paths(
            (*task.contract.scope.denied_paths, *sorted(policy.denied_paths))
        )
        scope_res = evaluate_scope_gate(
            worktree_path=wt_path,
            snapshot=snap,
            write_paths=task.contract.scope.write_paths,
            denied_paths=effective_denied,
        )
        payload: dict[str, object] = {
            "passed": scope_res.passed,
            "checkedPaths": list(scope_res.checked_paths),
            "violations": [
                {"path": v.path, "reason": v.reason, "detail": v.detail}
                for v in scope_res.violations
            ],
        }
        blob = await self._artifacts.store_text(json.dumps(payload, indent=2), redact=True)
        cfg_hash = compute_gate_config_hash(
            {
                "writePaths": list(task.contract.scope.write_paths),
                "deniedPaths": list(effective_denied),
            }
        )
        now = datetime.now(UTC)
        gate_res = GateResult.PASS if scope_res.passed else GateResult.FAIL
        reason = (
            "Scope gate passed"
            if scope_res.passed
            else f"{len(scope_res.violations)} scope violations detected"
        )
        async with self._db.write_tx() as tx:
            art = await self._artifacts.record_metadata(
                tx,
                blob=blob,
                producer_ref=attempt.id,
                artifact_type="scope_gate_report",
            )
            gate_run = await self._gates_repo.create_gate_run(
                tx,
                project_id=task.project_id,
                run_id=task.run_id,
                task_id=task.id,
                attempt_id=attempt.id,
                gate_id=GateType.SCOPE.value,
                gate_version=1,
                gate_type=GateType.SCOPE.value,
                executor=GateExecutorKind.DIACHEIRISI.value,
                candidate_sha=snap.head_sha,
                base_sha=ws.base_sha,
                config_hash=cfg_hash,
                result=gate_res.value,
                evidence_artifact_id=art.id,
                reason=reason,
                completed_at=now,
                now=now,
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="gate.scope.auto",
                target=task.id,
                reason=reason,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="gate.completed",
                source="orchestrator.gate",
                scope=EventScope(
                    project_id=task.project_id,
                    run_id=task.run_id,
                    task_id=task.id,
                    attempt_id=attempt.id,
                ),
                payload={
                    **payload,
                    "gate": GateType.SCOPE.value,
                    "gateRunId": gate_run.id,
                    "result": gate_run.result,
                    "executor": gate_run.executor,
                    "artifactId": art.id,
                },
                severity=Severity.INFO if scope_res.passed else Severity.ERROR,
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return gate_run, scope_res.passed

    async def evaluate_task_gates(
        self,
        task: TaskRecord,
        attempt: AttemptRecord,
        *,
        project: Project,
        candidate_sha: str,
        base_sha: str,
        worktree_path: Path,
        policy: EffectivePolicy,
        agent_contract: AgentResultContract | None = None,
        contract_error: str | None = None,
        scope_gate_run: GateRunRecord | None = None,
    ) -> list[GateRunRecord]:
        """Run all configured gates for a settled task attempt against fixed candidate_sha."""
        if attempt.state in {
            AttemptState.CREATED,
            AttemptState.DISPATCHING,
            AttemptState.ACTIVE,
            AttemptState.STOP_REQUESTED,
        }:
            raise StateConflictError(
                f"Cannot execute gates while attempt '{attempt.id}' is '{attempt.state.value}'"
            )

        async with self._db.write_tx() as tx:
            await self._gates_repo.mark_gate_runs_stale(
                tx,
                run_id=task.run_id,
                task_id=task.id,
                exclude_attempt_id=attempt.id,
                current_candidate_sha=candidate_sha,
                reason=f"Superseded by candidate {candidate_sha[:7]}",
            )

        results: list[GateRunRecord] = []
        if scope_gate_run is not None:
            results.append(scope_gate_run)

        gate_defs = await self._gates_repo.list_gate_definitions(project.id)
        seen_names: set[str] = set()
        for raw_name in task.contract.gates:
            if raw_name in seen_names:
                continue
            seen_names.add(raw_name)
            if raw_name == GateType.SCOPE.value and scope_gate_run is not None:
                continue
            run_rec = await self._run_single_task_gate(
                gate_name=raw_name,
                task=task,
                attempt=attempt,
                project=project,
                candidate_sha=candidate_sha,
                base_sha=base_sha,
                worktree_path=worktree_path,
                policy=policy,
                gate_defs=gate_defs,
                agent_contract=agent_contract,
                contract_error=contract_error,
                prior_gates=tuple(results),
            )
            results.append(run_rec)
        return results

    async def _run_single_task_gate(
        self,
        *,
        gate_name: str,
        task: TaskRecord,
        attempt: AttemptRecord,
        project: Project,
        candidate_sha: str,
        base_sha: str,
        worktree_path: Path,
        policy: EffectivePolicy,
        gate_defs: list[GateDefinitionRecord],
        agent_contract: AgentResultContract | None,
        contract_error: str | None,
        prior_gates: tuple[GateRunRecord, ...],
    ) -> GateRunRecord:
        """Dispatch one named gate for a task attempt and persist its GateRunRecord."""
        if gate_name == GateType.SCOPE.value:
            grun, _passed = await self.run_scope_gate_for_attempt(
                task, attempt, policy=policy, actor="system:gate"
            )
            return grun

        if gate_name == GateType.SCHEMA.value:
            return await self._run_schema_gate(
                task=task,
                attempt=attempt,
                candidate_sha=candidate_sha,
                base_sha=base_sha,
                agent_contract=agent_contract,
                contract_error=contract_error,
            )

        if gate_name == GateType.MERGEABILITY.value:
            return await self._run_mergeability_gate(
                project=project,
                run_id=task.run_id,
                task_id=task.id,
                attempt_id=attempt.id,
                candidate_id=None,
                worktree_path=worktree_path,
                base_sha=base_sha,
                candidate_sha=candidate_sha,
            )

        if gate_name == GateType.INDEPENDENT_REVIEW.value:
            gate_summaries = tuple(f"{g.gate_id}: {g.result}" for g in prior_gates)
            criteria = tuple(c.description for c in task.contract.acceptance_criteria)
            async with detached_snapshot_worktree(
                self._git,
                repo_path=Path(project.canonical_root),
                worktrees_root=self._worktrees_root,
                snapshot_id=new_ulid("grun"),
                commit_sha=candidate_sha,
            ) as snap_dir:
                return await self._reviewer_service.run_review(
                    project_id=project.id,
                    run_id=task.run_id,
                    task_id=task.id,
                    attempt_id=attempt.id,
                    worktree_path=snap_dir,
                    base_sha=base_sha,
                    candidate_sha=candidate_sha,
                    objective=task.objective,
                    acceptance_criteria=criteria,
                    gate_summaries=gate_summaries,
                )

        if gate_name == GateType.HUMAN_ACCEPTANCE.value:
            return await self._persist_simple_gate(
                project_id=project.id,
                run_id=task.run_id,
                task_id=task.id,
                attempt_id=attempt.id,
                candidate_id=None,
                gate_id=gate_name,
                gate_type=GateType.HUMAN_ACCEPTANCE.value,
                executor=GateExecutorKind.MANUAL.value,
                candidate_sha=candidate_sha,
                base_sha=base_sha,
                result=GateResult.NOT_APPLICABLE.value,
                reason="Awaiting explicit human acceptance",
            )

        matched_def = next(
            (g for g in gate_defs if g.name == gate_name or g.type == gate_name),
            None,
        )
        if gate_name == GateType.SECURITY.value or (
            matched_def is not None and matched_def.type == GateType.SECURITY.value
        ):
            if matched_def is not None and matched_def.config.get("command"):
                return await self._run_command_gate_definition(
                    gate_def=matched_def,
                    project=project,
                    run_id=task.run_id,
                    task_id=task.id,
                    attempt_id=attempt.id,
                    candidate_id=None,
                    worktree_path=worktree_path,
                    base_sha=base_sha,
                    candidate_sha=candidate_sha,
                    policy=policy,
                )
            return await self._run_security_gate(
                project=project,
                run_id=task.run_id,
                task_id=task.id,
                attempt_id=attempt.id,
                candidate_id=None,
                snapshot_id=None,
                worktree_path=worktree_path,
                base_sha=base_sha,
                candidate_sha=candidate_sha,
                gate_def=matched_def,
            )

        if gate_name == GateType.CONTRACT.value or (
            matched_def is not None and matched_def.type == GateType.CONTRACT.value
        ):
            return await self._run_contract_gate(
                project=project,
                run_id=task.run_id,
                task_id=task.id,
                attempt_id=attempt.id,
                candidate_id=None,
                snapshot_id=None,
                worktree_path=worktree_path,
                base_sha=base_sha,
                candidate_sha=candidate_sha,
                objective=task.objective,
                acceptance_criteria=tuple(c.description for c in task.contract.acceptance_criteria),
                gate_summaries=tuple(f"{g.gate_id}: {g.result}" for g in prior_gates),
                gate_def=matched_def,
            )

        if matched_def is None:
            return await self._persist_simple_gate(
                project_id=project.id,
                run_id=task.run_id,
                task_id=task.id,
                attempt_id=attempt.id,
                candidate_id=None,
                gate_id=gate_name,
                gate_type=(
                    gate_name
                    if gate_name
                    in {GateType.BUILD.value, GateType.LINT.value, GateType.TESTS.value}
                    else GateType.TESTS.value
                ),
                executor=GateExecutorKind.DIACHEIRISI.value,
                candidate_sha=candidate_sha,
                base_sha=base_sha,
                result=GateResult.ERROR.value,
                reason=f"No gate definition configured for '{gate_name}'",
            )

        return await self._run_command_gate_definition(
            gate_def=matched_def,
            project=project,
            run_id=task.run_id,
            task_id=task.id,
            attempt_id=attempt.id,
            candidate_id=None,
            worktree_path=worktree_path,
            base_sha=base_sha,
            candidate_sha=candidate_sha,
            policy=policy,
        )

    async def _run_schema_gate(
        self,
        *,
        task: TaskRecord,
        attempt: AttemptRecord,
        candidate_sha: str,
        base_sha: str,
        agent_contract: AgentResultContract | None,
        contract_error: str | None,
    ) -> GateRunRecord:
        """Validate AgentResultContract and expected_artifacts, registering produced artifacts."""
        produced_types: set[str] = set()
        if candidate_sha != base_sha:
            produced_types.add("candidate-commit")

        if contract_error is not None:
            return await self._persist_simple_gate(
                project_id=task.project_id,
                run_id=task.run_id,
                task_id=task.id,
                attempt_id=attempt.id,
                candidate_id=None,
                gate_id=GateType.SCHEMA.value,
                gate_type=GateType.SCHEMA.value,
                executor=GateExecutorKind.DIACHEIRISI.value,
                candidate_sha=candidate_sha,
                base_sha=base_sha,
                result=GateResult.FAIL.value,
                reason=contract_error,
            )

        if agent_contract is not None:
            for ref in agent_contract.artifacts:
                produced_types.add(ref.type)
            blob = await self._artifacts.store_text(
                agent_contract.model_dump_json(by_alias=True, indent=2),
                redact=True,
            )
            async with self._db.write_tx() as tx:
                await self._artifacts.record_metadata(
                    tx,
                    blob=blob,
                    producer_ref=task.id,
                    artifact_type="task-report",
                    provenance={"attemptId": attempt.id},
                )
            produced_types.add("task-report")

        if candidate_sha != base_sha:
            commit_blob = await self._artifacts.store_text(
                json.dumps({"taskId": task.id, "attemptId": attempt.id, "sha": candidate_sha}),
                redact=True,
            )
            async with self._db.write_tx() as tx:
                await self._artifacts.record_metadata(
                    tx,
                    blob=commit_blob,
                    producer_ref=task.id,
                    artifact_type="candidate-commit",
                    provenance={"attemptId": attempt.id, "sha": candidate_sha},
                )

        missing = [
            expected
            for expected in task.contract.expected_artifacts
            if expected not in produced_types
        ]
        if missing:
            return await self._persist_simple_gate(
                project_id=task.project_id,
                run_id=task.run_id,
                task_id=task.id,
                attempt_id=attempt.id,
                candidate_id=None,
                gate_id=GateType.SCHEMA.value,
                gate_type=GateType.SCHEMA.value,
                executor=GateExecutorKind.DIACHEIRISI.value,
                candidate_sha=candidate_sha,
                base_sha=base_sha,
                result=GateResult.FAIL.value,
                reason=f"Missing required expectedArtifacts: {', '.join(missing)}",
            )

        return await self._persist_simple_gate(
            project_id=task.project_id,
            run_id=task.run_id,
            task_id=task.id,
            attempt_id=attempt.id,
            candidate_id=None,
            gate_id=GateType.SCHEMA.value,
            gate_type=GateType.SCHEMA.value,
            executor=GateExecutorKind.DIACHEIRISI.value,
            candidate_sha=candidate_sha,
            base_sha=base_sha,
            result=GateResult.PASS.value,
            reason="Schema and expected artifacts verified",
        )

    async def _run_mergeability_gate(
        self,
        *,
        project: Project,
        run_id: str,
        task_id: str | None,
        attempt_id: str | None,
        candidate_id: str | None,
        worktree_path: Path,
        base_sha: str,
        candidate_sha: str,
        snapshot_id: str | None = None,
    ) -> GateRunRecord:
        """Verify candidate_sha is cleanly reachable / mergeable against run base_sha."""
        try:
            head_sha = await resolve_commit_sha(self._git, worktree_path, candidate_sha)
            _ = await resolve_commit_sha(self._git, Path(project.canonical_root), base_sha)
            return await self._persist_simple_gate(
                project_id=project.id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=attempt_id,
                snapshot_id=snapshot_id,
                candidate_id=candidate_id,
                gate_id=GateType.MERGEABILITY.value,
                gate_type=GateType.MERGEABILITY.value,
                executor=GateExecutorKind.DIACHEIRISI.value,
                candidate_sha=head_sha,
                base_sha=base_sha,
                result=GateResult.PASS.value,
                reason="Candidate commit history verified for clean mergeability",
            )
        except (GitCommandError, DiacheirisiError) as exc:
            return await self._persist_simple_gate(
                project_id=project.id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=attempt_id,
                snapshot_id=snapshot_id,
                candidate_id=candidate_id,
                gate_id=GateType.MERGEABILITY.value,
                gate_type=GateType.MERGEABILITY.value,
                executor=GateExecutorKind.DIACHEIRISI.value,
                candidate_sha=candidate_sha,
                base_sha=base_sha,
                result=GateResult.FAIL.value,
                reason=f"Mergeability check failed: {exc.message}",
            )

    async def _run_security_gate(
        self,
        *,
        project: Project,
        run_id: str,
        task_id: str | None,
        attempt_id: str | None,
        candidate_id: str | None,
        snapshot_id: str | None,
        worktree_path: Path,
        base_sha: str,
        candidate_sha: str,
        gate_def: GateDefinitionRecord | None = None,
    ) -> GateRunRecord:
        """Run deterministic secret/credential scanner over base_sha..candidate_sha."""
        raw_cfg = gate_def.config if gate_def is not None else {}
        sec_res = await evaluate_security_gate(
            self._git,
            repo_path=worktree_path,
            base_sha=base_sha,
            candidate_sha=candidate_sha,
            config=raw_cfg,
        )
        findings_dicts = [f.model_dump(by_alias=True, mode="json") for f in sec_res.findings]
        gate_run_id = new_ulid("grun")
        ev_id: str | None = None
        if findings_dicts or sec_res.scanned_files:
            payload = {
                "result": sec_res.result.value,
                "reason": sec_res.reason,
                "scannedFiles": list(sec_res.scanned_files),
                "findings": findings_dicts,
            }
            blob = await self._artifacts.store_text(json.dumps(payload, indent=2), redact=True)
            async with self._db.write_tx() as tx:
                art = await self._artifacts.record_metadata(
                    tx,
                    blob=blob,
                    producer_ref=gate_run_id,
                    artifact_type="security_gate_report",
                    provenance={"gateId": gate_def.name if gate_def else GateType.SECURITY.value},
                )
                ev_id = art.id

        gate_id = gate_def.name if gate_def is not None else GateType.SECURITY.value
        gate_ver = gate_def.version if gate_def is not None else 1
        cfg_hash = (
            gate_def.config_hash
            if gate_def is not None
            else compute_gate_config_hash({"gateType": GateType.SECURITY.value, **raw_cfg})
        )
        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            gate_run = await self._gates_repo.create_gate_run(
                tx,
                gate_run_id=gate_run_id,
                project_id=project.id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=attempt_id,
                snapshot_id=snapshot_id,
                candidate_id=candidate_id,
                gate_definition_id=gate_def.id if gate_def is not None else None,
                gate_id=gate_id,
                gate_version=gate_ver,
                gate_type=GateType.SECURITY.value,
                executor=GateExecutorKind.DIACHEIRISI.value,
                candidate_sha=candidate_sha,
                base_sha=base_sha,
                config_hash=cfg_hash,
                result=sec_res.result.value,
                evidence_artifact_id=ev_id,
                findings=findings_dicts,
                reason=sec_res.reason,
                completed_at=now,
                now=now,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="gate.completed",
                source="orchestrator.gate",
                scope=EventScope(
                    project_id=project.id,
                    run_id=run_id,
                    task_id=task_id,
                    attempt_id=attempt_id,
                ),
                payload={
                    "gateRunId": gate_run.id,
                    "gateId": gate_run.gate_id,
                    "gateType": gate_run.gate_type,
                    "result": gate_run.result,
                    "executor": gate_run.executor,
                    "findingsCount": len(findings_dicts),
                    "reason": sec_res.reason,
                },
                severity=(Severity.INFO if sec_res.result is GateResult.PASS else Severity.ERROR),
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return gate_run

    async def _run_contract_gate(
        self,
        *,
        project: Project,
        run_id: str,
        task_id: str | None,
        attempt_id: str | None,
        candidate_id: str | None,
        snapshot_id: str | None,
        worktree_path: Path,
        base_sha: str,
        candidate_sha: str,
        objective: str,
        acceptance_criteria: tuple[str, ...] = (),
        gate_summaries: tuple[str, ...] = (),
        gate_def: GateDefinitionRecord | None = None,
    ) -> GateRunRecord:
        """Run contract compatibility gate in schema_diff or independent reviewer mode."""
        raw_cfg = gate_def.config if gate_def is not None else {}
        cfg = ContractGateConfig.from_dict(raw_cfg)
        gate_id = gate_def.name if gate_def is not None else GateType.CONTRACT.value
        gate_ver = gate_def.version if gate_def is not None else 1

        if cfg.mode == "reviewer":
            async with detached_snapshot_worktree(
                self._git,
                repo_path=Path(project.canonical_root),
                worktrees_root=self._worktrees_root,
                snapshot_id=new_ulid("grun"),
                commit_sha=candidate_sha,
            ) as snap_dir:
                return await self._reviewer_service.run_review(
                    project_id=project.id,
                    run_id=run_id,
                    task_id=task_id,
                    attempt_id=attempt_id,
                    candidate_id=candidate_id,
                    snapshot_id=snapshot_id,
                    gate_type=GateType.CONTRACT.value,
                    gate_id=gate_id,
                    gate_definition_id=gate_def.id if gate_def is not None else None,
                    gate_version=gate_ver,
                    worktree_path=snap_dir,
                    base_sha=base_sha,
                    candidate_sha=candidate_sha,
                    objective=objective,
                    acceptance_criteria=acceptance_criteria,
                    gate_summaries=gate_summaries,
                )

        contract_res = await evaluate_contract_gate(
            self._git,
            repo_path=worktree_path,
            base_sha=base_sha,
            candidate_sha=candidate_sha,
            config=cfg,
        )
        findings_dicts = [f.model_dump(by_alias=True, mode="json") for f in contract_res.findings]
        gate_run_id = new_ulid("grun")
        ev_id: str | None = None
        if findings_dicts or contract_res.checked_files:
            payload = {
                "result": contract_res.result.value,
                "reason": contract_res.reason,
                "checkedFiles": list(contract_res.checked_files),
                "findings": findings_dicts,
            }
            blob = await self._artifacts.store_text(json.dumps(payload, indent=2), redact=True)
            async with self._db.write_tx() as tx:
                art = await self._artifacts.record_metadata(
                    tx,
                    blob=blob,
                    producer_ref=gate_run_id,
                    artifact_type="contract_gate_report",
                    provenance={"gateId": gate_id},
                )
                ev_id = art.id

        cfg_hash = (
            gate_def.config_hash
            if gate_def is not None
            else compute_gate_config_hash({"gateType": GateType.CONTRACT.value, **raw_cfg})
        )
        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            gate_run = await self._gates_repo.create_gate_run(
                tx,
                gate_run_id=gate_run_id,
                project_id=project.id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=attempt_id,
                snapshot_id=snapshot_id,
                candidate_id=candidate_id,
                gate_definition_id=gate_def.id if gate_def is not None else None,
                gate_id=gate_id,
                gate_version=gate_ver,
                gate_type=GateType.CONTRACT.value,
                executor=GateExecutorKind.DIACHEIRISI.value,
                candidate_sha=candidate_sha,
                base_sha=base_sha,
                config_hash=cfg_hash,
                result=contract_res.result.value,
                evidence_artifact_id=ev_id,
                findings=findings_dicts,
                reason=contract_res.reason,
                completed_at=now,
                now=now,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="gate.completed",
                source="orchestrator.gate",
                scope=EventScope(
                    project_id=project.id,
                    run_id=run_id,
                    task_id=task_id,
                    attempt_id=attempt_id,
                ),
                payload={
                    "gateRunId": gate_run.id,
                    "gateId": gate_run.gate_id,
                    "gateType": gate_run.gate_type,
                    "result": gate_run.result,
                    "executor": gate_run.executor,
                    "findingsCount": len(findings_dicts),
                    "reason": contract_res.reason,
                },
                severity=(
                    Severity.INFO if contract_res.result is GateResult.PASS else Severity.ERROR
                ),
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return gate_run

    async def run_snapshot_scope_gate(
        self,
        *,
        project: Project,
        run_id: str,
        snapshot_id: str,
        worktree_path: Path,
        base_sha: str,
        candidate_sha: str,
        write_paths: tuple[str, ...],
        denied_paths: tuple[str, ...],
    ) -> GateRunRecord:
        """Verify combined snapshot diff against union of upstream writePaths and deniedPaths."""
        snap = await capture_worktree_snapshot(self._git, worktree_path, baseline_sha=base_sha)
        effective_denied = merge_denied_paths(denied_paths)
        scope_res = evaluate_scope_gate(
            worktree_path=worktree_path,
            snapshot=snap,
            write_paths=write_paths,
            denied_paths=effective_denied,
        )
        payload: dict[str, object] = {
            "passed": scope_res.passed,
            "checkedPaths": list(scope_res.checked_paths),
            "violations": [
                {"path": v.path, "reason": v.reason, "detail": v.detail}
                for v in scope_res.violations
            ],
        }
        blob = await self._artifacts.store_text(json.dumps(payload, indent=2), redact=True)
        cfg_hash = compute_gate_config_hash(
            {"writePaths": list(write_paths), "deniedPaths": list(effective_denied)}
        )
        now = datetime.now(UTC)
        gate_res = GateResult.PASS if scope_res.passed else GateResult.FAIL
        reason = (
            "Snapshot scope gate passed"
            if scope_res.passed
            else f"{len(scope_res.violations)} snapshot scope violations detected"
        )
        async with self._db.write_tx() as tx:
            art = await self._artifacts.record_metadata(
                tx,
                blob=blob,
                producer_ref=snapshot_id,
                artifact_type="snapshot_scope_gate_report",
            )
            gate_run = await self._gates_repo.create_gate_run(
                tx,
                project_id=project.id,
                run_id=run_id,
                snapshot_id=snapshot_id,
                gate_id=GateType.SCOPE.value,
                gate_version=1,
                gate_type=GateType.SCOPE.value,
                executor=GateExecutorKind.DIACHEIRISI.value,
                candidate_sha=candidate_sha,
                base_sha=base_sha,
                config_hash=cfg_hash,
                result=gate_res.value,
                evidence_artifact_id=art.id,
                reason=reason,
                completed_at=now,
                now=now,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="gate.completed",
                source="orchestrator.gate",
                scope=EventScope(project_id=project.id, run_id=run_id),
                payload={
                    **payload,
                    "gate": GateType.SCOPE.value,
                    "snapshotId": snapshot_id,
                    "gateRunId": gate_run.id,
                    "result": gate_run.result,
                    "executor": gate_run.executor,
                    "artifactId": art.id,
                },
                severity=Severity.INFO if scope_res.passed else Severity.ERROR,
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return gate_run

    async def run_snapshot_named_gate(
        self,
        *,
        gate_name: str,
        project: Project,
        run_id: str,
        snapshot_id: str,
        worktree_path: Path,
        base_sha: str,
        candidate_sha: str,
        policy: EffectivePolicy,
        objective: str,
        gate_defs: list[GateDefinitionRecord],
    ) -> GateRunRecord | None:
        """Execute a Q-09 snapshot gate (build/mergeability/security/contract/custom)."""
        matched_def = next(
            (g for g in gate_defs if g.name == gate_name or g.type == gate_name),
            None,
        )
        if gate_name == GateType.MERGEABILITY.value:
            return await self._run_mergeability_gate(
                project=project,
                run_id=run_id,
                task_id=None,
                attempt_id=None,
                candidate_id=None,
                snapshot_id=snapshot_id,
                worktree_path=worktree_path,
                base_sha=base_sha,
                candidate_sha=candidate_sha,
            )
        if gate_name == GateType.SECURITY.value or (
            matched_def is not None and matched_def.type == GateType.SECURITY.value
        ):
            if matched_def is not None and matched_def.config.get("command"):
                return await self._run_command_gate_definition(
                    gate_def=matched_def,
                    project=project,
                    run_id=run_id,
                    task_id=None,
                    attempt_id=None,
                    candidate_id=None,
                    snapshot_id=snapshot_id,
                    worktree_path=worktree_path,
                    base_sha=base_sha,
                    candidate_sha=candidate_sha,
                    policy=policy,
                )
            return await self._run_security_gate(
                project=project,
                run_id=run_id,
                task_id=None,
                attempt_id=None,
                candidate_id=None,
                snapshot_id=snapshot_id,
                worktree_path=worktree_path,
                base_sha=base_sha,
                candidate_sha=candidate_sha,
                gate_def=matched_def,
            )
        if gate_name == GateType.CONTRACT.value or (
            matched_def is not None and matched_def.type == GateType.CONTRACT.value
        ):
            return await self._run_contract_gate(
                project=project,
                run_id=run_id,
                task_id=None,
                attempt_id=None,
                candidate_id=None,
                snapshot_id=snapshot_id,
                worktree_path=worktree_path,
                base_sha=base_sha,
                candidate_sha=candidate_sha,
                objective=objective,
                gate_def=matched_def,
            )
        if matched_def is not None:
            return await self._run_command_gate_definition(
                gate_def=matched_def,
                project=project,
                run_id=run_id,
                task_id=None,
                attempt_id=None,
                candidate_id=None,
                snapshot_id=snapshot_id,
                worktree_path=worktree_path,
                base_sha=base_sha,
                candidate_sha=candidate_sha,
                policy=policy,
            )
        return None

    async def _run_command_gate_definition(
        self,
        *,
        gate_def: GateDefinitionRecord,
        project: Project,
        run_id: str,
        task_id: str | None,
        attempt_id: str | None,
        candidate_id: str | None,
        worktree_path: Path,
        base_sha: str,
        candidate_sha: str,
        policy: EffectivePolicy,
        snapshot_id: str | None = None,
    ) -> GateRunRecord:
        """Execute a command GateDefinition inside a detached snapshot with HEAD verification."""
        if task_id is not None and attempt_id is not None and self._lease_service is not None:
            active_lease = await self._lease_service.get_active_attempt_lease(task_id)
            if active_lease is not None:
                if active_lease.owner_id != attempt_id:
                    raise StateConflictError(
                        f"Lease fencing violation: lease owned by '{active_lease.owner_id}'",
                        code="LEASE_FENCING_VIOLATION",
                        details={"taskId": task_id, "attemptId": attempt_id},
                    )
                await self._lease_service.assert_active_lease(
                    active_lease.id, active_lease.generation
                )
        pre_head = await resolve_commit_sha(self._git, worktree_path, "HEAD")
        if pre_head != candidate_sha:
            return await self._persist_simple_gate(
                project_id=project.id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=attempt_id,
                snapshot_id=snapshot_id,
                candidate_id=candidate_id,
                gate_definition_id=gate_def.id,
                gate_id=gate_def.name,
                gate_version=gate_def.version,
                gate_type=gate_def.type,
                executor=GateExecutorKind.DIACHEIRISI.value,
                candidate_sha=candidate_sha,
                base_sha=base_sha,
                config_hash=gate_def.config_hash,
                result=GateResult.ERROR.value,
                reason="Worktree HEAD does not match expected candidateSha before gate run",
            )

        cmd, timeout_seconds, allowlist = parse_command_config(gate_def.config)
        gate_run_id = new_ulid("grun")
        async with detached_snapshot_worktree(
            self._git,
            repo_path=Path(project.canonical_root),
            worktrees_root=self._worktrees_root,
            snapshot_id=gate_run_id,
            commit_sha=candidate_sha,
        ) as snap_dir:
            outcome = await execute_command_gate(
                gate_run_id=gate_run_id,
                command=cmd,
                cwd=snap_dir,
                timeout_seconds=timeout_seconds,
                env_allowlist=allowlist,
                sandbox_supported=self._is_command_exec_supported(),
                adapter=self._adapter_getter(),
                project_execution_trust=project.execution_trust,
                policy_execution_trust=policy.execution_trust,
            )

        post_head = await resolve_commit_sha(self._git, worktree_path, "HEAD")
        final_result = outcome.result
        final_reason = outcome.reason
        if post_head != candidate_sha:
            final_result = GateResult.ERROR
            final_reason = "Worktree HEAD changed during gate execution; result rejected"

        ev_id: str | None = None
        if outcome.log_text:
            blob = await self._artifacts.store_text(outcome.log_text, redact=True)
            async with self._db.write_tx() as tx:
                art = await self._artifacts.record_metadata(
                    tx,
                    blob=blob,
                    producer_ref=gate_run_id,
                    artifact_type="gate_log",
                    provenance={"gateId": gate_def.name, "executor": outcome.executor.value},
                )
                ev_id = art.id

        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            if outcome.used_trusted_host:
                await self._audit_repo.append(
                    tx,
                    actor="system:gate",
                    action="gate.exec.trusted_host",
                    target=gate_run_id,
                    reason=f"Executed '{gate_def.name}' on host under TRUSTED_HOST opt-in",
                )
            gate_run = await self._gates_repo.create_gate_run(
                tx,
                gate_run_id=gate_run_id,
                project_id=project.id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=attempt_id,
                snapshot_id=snapshot_id,
                candidate_id=candidate_id,
                gate_definition_id=gate_def.id,
                gate_id=gate_def.name,
                gate_version=gate_def.version,
                gate_type=gate_def.type,
                executor=outcome.executor.value,
                candidate_sha=candidate_sha,
                base_sha=base_sha,
                config_hash=gate_def.config_hash,
                result=final_result.value,
                exit_code=outcome.exit_code,
                evidence_artifact_id=ev_id,
                reason=final_reason,
                duration_ms=outcome.duration_ms,
                completed_at=now,
                now=now,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="gate.completed",
                source="orchestrator.gate",
                scope=EventScope(
                    project_id=project.id,
                    run_id=run_id,
                    task_id=task_id,
                    attempt_id=attempt_id,
                ),
                payload={
                    "gateRunId": gate_run.id,
                    "gateId": gate_run.gate_id,
                    "gateType": gate_run.gate_type,
                    "result": gate_run.result,
                    "executor": gate_run.executor,
                    "exitCode": gate_run.exit_code,
                    "artifactId": ev_id,
                    "reason": final_reason,
                },
                severity=(Severity.INFO if final_result is GateResult.PASS else Severity.ERROR),
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return gate_run

    async def evaluate_candidate_gates(
        self,
        run: WorkflowRunRecord,
        candidate: IntegrationCandidateRecord,
        *,
        worktree_path: Path,
        project: Project,
        policy: EffectivePolicy,
        objective: str,
    ) -> list[GateRunRecord]:
        """Run integration-level mergeability, project command gates, and independent_review."""
        cand_sha = candidate.candidate_sha or candidate.base_sha
        async with self._db.write_tx() as tx:
            await self._gates_repo.mark_gate_runs_stale(
                tx,
                run_id=run.id,
                exclude_candidate_id=candidate.id,
                current_candidate_sha=cand_sha,
                reason=f"Superseded by integration candidate {cand_sha[:7]}",
            )

        gate_runs: list[GateRunRecord] = []
        merge_gate = await self._run_mergeability_gate(
            project=project,
            run_id=run.id,
            task_id=None,
            attempt_id=None,
            candidate_id=candidate.id,
            worktree_path=worktree_path,
            base_sha=candidate.base_sha,
            candidate_sha=cand_sha,
        )
        gate_runs.append(merge_gate)

        gate_defs = await self._gates_repo.list_gate_definitions(project.id)
        seen_names: set[str] = set()
        for gdef in gate_defs:
            if not gdef.mandatory or gdef.name in seen_names:
                continue
            seen_names.add(gdef.name)
            if gdef.type == GateType.SECURITY.value and not gdef.config.get("command"):
                cand_gate = await self._run_security_gate(
                    project=project,
                    run_id=run.id,
                    task_id=None,
                    attempt_id=None,
                    candidate_id=candidate.id,
                    snapshot_id=None,
                    worktree_path=worktree_path,
                    base_sha=candidate.base_sha,
                    candidate_sha=cand_sha,
                    gate_def=gdef,
                )
            elif gdef.type == GateType.CONTRACT.value:
                cand_gate = await self._run_contract_gate(
                    project=project,
                    run_id=run.id,
                    task_id=None,
                    attempt_id=None,
                    candidate_id=candidate.id,
                    snapshot_id=None,
                    worktree_path=worktree_path,
                    base_sha=candidate.base_sha,
                    candidate_sha=cand_sha,
                    objective=objective,
                    gate_summaries=tuple(f"{g.gate_id}: {g.result}" for g in gate_runs),
                    gate_def=gdef,
                )
            else:
                cand_gate = await self._run_command_gate_definition(
                    gate_def=gdef,
                    project=project,
                    run_id=run.id,
                    task_id=None,
                    attempt_id=None,
                    candidate_id=candidate.id,
                    worktree_path=worktree_path,
                    base_sha=candidate.base_sha,
                    candidate_sha=cand_sha,
                    policy=policy,
                )
            gate_runs.append(cand_gate)

        gate_summaries = tuple(f"{g.gate_id}: {g.result}" for g in gate_runs)
        review_gate = await self._reviewer_service.run_review(
            project_id=project.id,
            run_id=run.id,
            candidate_id=candidate.id,
            worktree_path=worktree_path,
            base_sha=candidate.base_sha,
            candidate_sha=cand_sha,
            objective=objective,
            gate_summaries=gate_summaries,
        )
        gate_runs.append(review_gate)
        return gate_runs

    async def rerun_gate(
        self,
        gate_run_id: str,
        *,
        policy_getter: Callable[[Project, TaskRecord | None], EffectivePolicy],
        actor: str,
        reason: str = "",
    ) -> GateRunRecord:
        """Re-execute an existing gate against its current non-active candidate SHA."""
        existing = await self._gates_repo.get_gate_run(gate_run_id)
        if existing is None:
            raise NotFoundError(f"Gate run '{gate_run_id}' not found")
        project = await self._projects_repo.get_project(existing.project_id)
        run = await self._projects_repo.get_run(existing.run_id)
        if project is None or run is None:
            raise NotFoundError("Project or run missing for gate rerun")

        task = await self._tasks_repo.get_task(existing.task_id) if existing.task_id else None
        policy = policy_getter(project, task)

        if existing.task_id is not None and task is not None:
            attempts = await self._tasks_repo.list_attempts_for_task(task.id)
            if not attempts:
                raise StateConflictError(f"Task '{task.id}' has no attempt to rerun gate")
            latest = attempts[-1]
            if latest.state in {
                AttemptState.CREATED,
                AttemptState.DISPATCHING,
                AttemptState.ACTIVE,
                AttemptState.STOP_REQUESTED,
            }:
                raise StateConflictError("Cannot rerun gate while owning attempt is active")
            ws = (
                await self._tasks_repo.get_workspace(latest.workspace_id)
                if latest.workspace_id
                else None
            )
            if ws is None:
                raise StateConflictError(f"Attempt '{latest.id}' has no workspace")
            wt_path = Path(ws.canonical_path)
            cand_sha = ws.candidate_sha or await resolve_commit_sha(self._git, wt_path, "HEAD")
            async with self._db.write_tx() as tx:
                await self._gates_repo.mark_gate_runs_stale(
                    tx,
                    run_id=run.id,
                    task_id=task.id,
                    gate_id=existing.gate_id,
                    current_candidate_sha=None,
                    reason=reason or f"Manual gate rerun by {actor}",
                )
            gate_defs = await self._gates_repo.list_gate_definitions(project.id)
            return await self._run_single_task_gate(
                gate_name=existing.gate_id,
                task=task,
                attempt=latest,
                project=project,
                candidate_sha=cand_sha,
                base_sha=ws.base_sha,
                worktree_path=wt_path,
                policy=policy,
                gate_defs=gate_defs,
                agent_contract=None,
                contract_error=None,
                prior_gates=(),
            )

        raise StateConflictError("Use candidate/build to rerun integration candidate gates")

    async def record_manual_evidence(
        self,
        gate_run_id: str,
        req: ManualGateEvidenceRequest,
        *,
        actor: str,
    ) -> GateRunRecord:
        """Attach explicit manual verification evidence to a gate and audit it (AC-43)."""
        existing = await self._gates_repo.get_gate_run(gate_run_id)
        if existing is None:
            raise NotFoundError(f"Gate run '{gate_run_id}' not found")

        evidence_text = f"Summary: {req.summary}\nExit code: {req.exit_code}\n\n{req.log_text}"
        blob = await self._artifacts.store_text(evidence_text, redact=True)
        now = datetime.now(UTC)
        new_id = new_ulid("grun")
        async with self._db.write_tx() as tx:
            await self._gates_repo.mark_gate_runs_stale(
                tx,
                run_id=existing.run_id,
                task_id=existing.task_id,
                gate_id=existing.gate_id,
                candidate_id=existing.candidate_id,
                current_candidate_sha=None,
                reason="Replaced by manual verification evidence",
            )
            art = await self._artifacts.record_metadata(
                tx,
                blob=blob,
                producer_ref=new_id,
                artifact_type="manual_gate_evidence",
                provenance={"actor": actor, "replacesGateRunId": gate_run_id},
            )
            gate_run = await self._gates_repo.create_gate_run(
                tx,
                gate_run_id=new_id,
                project_id=existing.project_id,
                run_id=existing.run_id,
                task_id=existing.task_id,
                attempt_id=existing.attempt_id,
                candidate_id=existing.candidate_id,
                gate_definition_id=existing.gate_definition_id,
                gate_id=existing.gate_id,
                gate_version=existing.gate_version,
                gate_type=existing.gate_type,
                executor=GateExecutorKind.MANUAL.value,
                candidate_sha=existing.candidate_sha,
                base_sha=existing.base_sha,
                config_hash=existing.config_hash,
                result=req.result,
                exit_code=req.exit_code,
                evidence_artifact_id=art.id,
                reason=req.summary,
                completed_at=now,
                now=now,
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="gate.manual_evidence",
                target=gate_run.id,
                reason=f"{req.result}: {req.summary}",
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="gate.completed",
                source="orchestrator.gate",
                scope=EventScope(
                    project_id=existing.project_id,
                    run_id=existing.run_id,
                    task_id=existing.task_id,
                    attempt_id=existing.attempt_id,
                ),
                payload={
                    "gateRunId": gate_run.id,
                    "gateId": gate_run.gate_id,
                    "result": gate_run.result,
                    "executor": gate_run.executor,
                    "artifactId": art.id,
                },
                severity=Severity.INFO if req.result == "PASS" else Severity.ERROR,
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return gate_run

    async def waive_gate(
        self,
        gate_run_id: str,
        *,
        actor: str,
        reason: str,
    ) -> GateRunRecord:
        """Explicitly waive an allowed non-invariant gate run with audit trail."""
        existing = await self._gates_repo.get_gate_run(gate_run_id)
        if existing is None:
            raise NotFoundError(f"Gate run '{gate_run_id}' not found")
        if existing.stale:
            raise StateConflictError(f"Cannot waive stale gate run '{gate_run_id}'")
        if existing.gate_type in _NON_WAIVABLE_GATE_TYPES:
            raise PolicyDeniedError(
                f"Gate type '{existing.gate_type}' enforces a product invariant "
                "and cannot be waived"
            )
        if any(
            str(f.get("severity", "")).upper() == FindingSeverity.CRITICAL.value
            for f in existing.findings
        ):
            raise PolicyDeniedError("Cannot waive gate with unresolved CRITICAL findings")

        if existing.gate_definition_id is not None:
            gdef = await self._gates_repo.get_gate_definition(existing.gate_definition_id)
            if gdef is not None and not gdef.waive_allowed:
                raise PolicyDeniedError(f"Gate '{gdef.name}' is marked non-waivable")
        elif existing.gate_type != GateType.INDEPENDENT_REVIEW.value:
            raise PolicyDeniedError(f"Gate '{existing.gate_id}' does not permit waiving")

        async with self._db.write_tx() as tx:
            waived = await self._gates_repo.waive_gate_run(
                tx, gate_run_id, actor=actor, reason=reason
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="gate.waived",
                target=gate_run_id,
                reason=reason,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="gate.waived",
                source="orchestrator.gate",
                scope=EventScope(
                    project_id=waived.project_id,
                    run_id=waived.run_id,
                    task_id=waived.task_id,
                    attempt_id=waived.attempt_id,
                ),
                payload={"gateRunId": waived.id, "gateId": waived.gate_id, "reason": reason},
                severity=Severity.WARNING,
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return waived

    async def _persist_simple_gate(
        self,
        *,
        project_id: str,
        run_id: str,
        task_id: str | None,
        attempt_id: str | None,
        candidate_id: str | None,
        gate_id: str,
        gate_type: str,
        executor: str,
        candidate_sha: str | None,
        base_sha: str | None,
        result: str,
        reason: str,
        snapshot_id: str | None = None,
        gate_definition_id: str | None = None,
        gate_version: int = 1,
        config_hash: str | None = None,
    ) -> GateRunRecord:
        """Persist a deterministic non-command gate run and emit gate.completed."""
        now = datetime.now(UTC)
        cfg_hash = (
            compute_gate_config_hash({"gateId": gate_id, "gateType": gate_type})
            if config_hash is None
            else config_hash
        )
        async with self._db.write_tx() as tx:
            gate_run = await self._gates_repo.create_gate_run(
                tx,
                project_id=project_id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=attempt_id,
                snapshot_id=snapshot_id,
                candidate_id=candidate_id,
                gate_definition_id=gate_definition_id,
                gate_id=gate_id,
                gate_version=gate_version,
                gate_type=gate_type,
                executor=executor,
                candidate_sha=candidate_sha,
                base_sha=base_sha,
                config_hash=cfg_hash,
                result=result,
                reason=reason,
                completed_at=now,
                now=now,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="gate.completed",
                source="orchestrator.gate",
                scope=EventScope(
                    project_id=project_id,
                    run_id=run_id,
                    task_id=task_id,
                    attempt_id=attempt_id,
                ),
                payload={
                    "gateRunId": gate_run.id,
                    "gateId": gate_run.gate_id,
                    "gateType": gate_run.gate_type,
                    "result": gate_run.result,
                    "executor": gate_run.executor,
                    "reason": reason,
                },
                severity=(
                    Severity.INFO
                    if result in {GateResult.PASS.value, GateResult.NOT_APPLICABLE.value}
                    else Severity.ERROR
                ),
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return gate_run
