"""Adversarial Gate 2 challenger probes for Phase 2 (Shard 1: Scheduler, Leases, Usage, GitOps)."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import httpx
import pytest
from pydantic import ValidationError as PydanticValidationError

from diacheirisi.codex_adapter._fake_scenarios import (
    FakeScenarioConfig,
    FakeTurnScript,
    FakeUsageStep,
)
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import CommandResult, RuntimeEvent
from diacheirisi.core.path_scope import normalize_scope_pattern
from diacheirisi.core.scheduler import SchedulerCandidateTask
from diacheirisi.core.usage import TokenUsageSnapshot
from diacheirisi.gitops.cleanup import cleanup_workspace
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.scope_gate import evaluate_scope_gate, merge_denied_paths
from diacheirisi.gitops.snapshot import ChangedEntry, WorktreeSnapshot, capture_worktree_snapshot
from diacheirisi.gitops.worktree import create_worktree, finalize_candidate_commit
from diacheirisi.schemas.api import SteerTurnRequest
from diacheirisi.schemas.config import DiacheirisiConfig, SchedulerConfig
from diacheirisi.schemas.domain import TaskScope, TurnUsageRecord, UsageBreakdown
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    AttemptState,
    BlockingReason,
    BudgetDimension,
    BudgetScopeType,
    ExecutionTrust,
    GateResult,
    LeaseResourceType,
    LeaseState,
    RunStatus,
    RuntimeHostMode,
    TaskStatus,
    TrustStatus,
    TurnStatus,
    UsageSource,
    UsageStatus,
    WorkspaceMode,
    WorkspaceState,
)
from diacheirisi.schemas.errors import (
    PolicyDeniedError,
    StaleVersionError,
    StateConflictError,
    WorkspaceQuarantinedError,
)
from diacheirisi.schemas.events import EventScope
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext
from diacheirisi.store.repos.usage import UsageSampleRecord


# Initialize a clean local Git repository with src/main.py and return its HEAD SHA.
def _init_git_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi Challenger"),
        ("config", "user.email", "challenger@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "src").mkdir()
    (repo_path / "src" / "main.py").write_text("VALUE = 1\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "init"],
        check=True,
        capture_output=True,
    )
    return subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


# Run a git command against repo_path for deterministic test setup.
def _run_git(repo_path: Path, *args: str) -> str:
    res = subprocess.run(
        ["git", "-C", str(repo_path), *args],
        check=True,
        capture_output=True,
        text=True,
    )
    return res.stdout.strip()


# Exchange the pairing callback token for an authenticated session cookie.
async def _pair_client(client: httpx.AsyncClient, pairing_urls: list[str]) -> None:
    raw_token = pairing_urls[-1].split("#token=", 1)[1]
    resp = await client.post("/api/v1/auth/pair", json={"token": raw_token})
    assert resp.status_code == 200


# Register and trust a project via HTTP API and return its project dictionary.
async def _create_trusted_project(
    client: httpx.AsyncClient,
    repo_path: Path,
    *,
    key_prefix: str,
    approval_profile: ApprovalProfile = ApprovalProfile.BALANCED,
    execution_trust: ExecutionTrust = ExecutionTrust.NONE,
    default_base_ref: str = "HEAD",
) -> dict[str, object]:
    reg = await client.post(
        "/api/v1/projects",
        headers={"Idempotency-Key": f"{key_prefix}-reg"},
        json={
            "path": str(repo_path),
            "approvalProfile": approval_profile.value,
            "executionTrust": execution_trust.value,
            "defaultBaseRef": default_base_ref,
        },
    )
    assert reg.status_code == 201
    proj = cast("dict[str, object]", reg.json()["project"])
    trust = await client.post(
        f"/api/v1/projects/{proj['id']}/trust",
        headers={"Idempotency-Key": f"{key_prefix}-trust", "If-Match": str(proj["revision"])},
        json={"trustStatus": TrustStatus.TRUSTED.value, "reason": "Trusted for challenger probe"},
    )
    assert trust.status_code == 200
    return cast("dict[str, object]", trust.json()["project"])


# Poll GET /api/v1/runs/{run_id} until run.status reaches one of expected_statuses.
async def _wait_for_run_status(
    client: httpx.AsyncClient,
    run_id: str,
    expected_statuses: set[str],
    *,
    timeout: float = 8.0,
) -> dict[str, object]:
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        resp = await client.get(f"/api/v1/runs/{run_id}")
        assert resp.status_code == 200
        body = cast("dict[str, object]", resp.json())
        run_obj = cast("dict[str, object]", body["run"])
        if str(run_obj["status"]) in expected_statuses:
            return body
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError(
                f"Timed out waiting for run {run_id} in {expected_statuses}; "
                f"got {run_obj['status']}"
            )
        await asyncio.sleep(0.02)


# Poll GET /api/v1/approvals?state=PENDING until at least count approvals appear.
async def _wait_for_pending_approvals(
    client: httpx.AsyncClient,
    *,
    count: int = 1,
    timeout: float = 5.0,
) -> list[dict[str, object]]:
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        resp = await client.get("/api/v1/approvals?state=PENDING")
        assert resp.status_code == 200
        approvals = cast("list[dict[str, object]]", resp.json()["approvals"])
        if len(approvals) >= count:
            return approvals
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError("Timed out waiting for pending approval")
        await asyncio.sleep(0.02)


# ---------------------------------------------------------------------------
# 1. AC-10 & AC-59: Lease fencing + concurrent reserve race
# ---------------------------------------------------------------------------


# Probe AC-10: concurrent tick_schedule and _atomic_reserve_candidate yield exactly one reserve.
async def test_ac10_concurrent_ticks_and_atomic_reserve_race(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(approval_required=True, final_status="failed"),
            FakeTurnScript(approval_required=True),
        ]
    )
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="p-ac10")

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "p-ac10-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "race-probe",
                    "policy": {"maxActiveTasks": 2, "approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "tick_race",
                            "title": "Tick Race",
                            "objective": "Race tick_schedule",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        },
                        {
                            "logicalKey": "direct_race",
                            "title": "Direct Race",
                            "objective": "Race _atomic_reserve_candidate",
                            "dependsOn": [{"taskId": "tick_race", "condition": "accepted"}],
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        },
                    ],
                },
            },
        )
        assert wf.status_code == 201
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "p-ac10-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Concurrent reserve race",
                "autoStart": False,
            },
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])
        run_ver = int(run_resp.json()["run"]["version"])
        async with ctx.db.write_tx() as tx:
            await ctx.projects.update_run_status(
                tx, run_id, expected_version=run_ver, status=RunStatus.RUNNING
            )

        # Fire 8 concurrent scheduler ticks -> only 1 attempt and 1 lease created for tick_race.
        await asyncio.gather(*(ctx.scheduler_service.tick_schedule() for _ in range(8)))
        tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        tick_attempts = await ctx.tasks.list_attempts_for_task(tasks["tick_race"].id)
        assert len(tick_attempts) == 1
        active_lease = await ctx.leases_repo.get_active_lease(
            LeaseResourceType.ATTEMPT.value, tasks["tick_race"].id
        )
        assert active_lease is not None and active_lease.generation == 1

        # Direct duplicate lease acquisition on same resource fails with RESOURCE_LEASE_HELD.
        with pytest.raises(StateConflictError) as dup_lease_exc:
            async with ctx.db.write_tx() as tx:
                await ctx.lease_service.acquire_attempt_lease(
                    tx,
                    task_id=tasks["tick_race"].id,
                    attempt_id=new_ulid("att"),
                )
        assert dup_lease_exc.value.code == "RESOURCE_LEASE_HELD"

        # Now test direct concurrent _atomic_reserve_candidate race on direct_race.
        direct_task = tasks["direct_race"]
        async with ctx.db.write_tx() as tx:
            await ctx.tasks.update_task_status(
                tx,
                direct_task.id,
                expected_version=direct_task.version,
                status=TaskStatus.READY,
                ready_at=datetime.now(UTC),
            )
        refreshed = await ctx.tasks.get_task(direct_task.id)
        assert refreshed is not None
        cand = SchedulerCandidateTask(
            task_id=refreshed.id,
            logical_key=refreshed.logical_key,
            project_id=str(proj["id"]),
            project_trusted=True,
            repo_identity=str(proj["repoIdentity"]),
            run_id=run_id,
            run_status=RunStatus.RUNNING,
            task_status=TaskStatus.READY,
            task_revision=refreshed.revision,
            priority=50,
            ready_at_ms=int(datetime.now(UTC).timestamp() * 1000),
            profile_id=refreshed.profile_id,
            workspace_mode=WorkspaceMode.READ_ONLY,
        )
        race_res = await asyncio.gather(
            *(
                ctx.scheduler_service._atomic_reserve_candidate(cand)  # pyright: ignore[reportPrivateUsage]
                for _ in range(8)
            )
        )
        winners = [r for r in race_res if r is not None]
        assert len(winners) == 1
        assert len(await ctx.tasks.list_attempts_for_task(direct_task.id)) == 1
        assert (
            await ctx.leases_repo.get_active_lease(LeaseResourceType.ATTEMPT.value, direct_task.id)
            is not None
        )


# Probe AC-59: stale lease_generation commands fail fencing and expired leases reconcile safely.
async def test_ac59_stale_lease_generation_fencing_and_expiry_no_redispatch(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(approval_required=True, final_status="failed"),
            FakeTurnScript(approval_required=True),
        ]
    )
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="p-ac59")

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "p-ac59-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "fencing-probe",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "fenced_writer",
                            "title": "Fenced Writer",
                            "objective": "Modify src/main.py",
                            "scope": {
                                "workspaceMode": "isolated-write",
                                "writePaths": ["src/**"],
                            },
                            "gates": ["scope"],
                            "budget": {"maxAttempts": 3},
                        }
                    ],
                },
            },
        )
        assert wf.status_code == 201
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "p-ac59-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test lease generation fencing and expiry",
                "autoStart": True,
            },
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])
        pending_aprs = await _wait_for_pending_approvals(client)

        task = (await ctx.tasks.list_tasks(run_id=run_id))[0]
        lease1 = await ctx.leases_repo.get_active_lease(LeaseResourceType.ATTEMPT.value, task.id)
        assert lease1 is not None and lease1.generation == 1

        # Allow attempt 1 to proceed and fail -> balanced auto-retries -> attempt 2 gets gen 2.
        allow_resp = await client.post(
            f"/api/v1/approvals/{pending_aprs[0]['id']}/decision",
            headers={"Idempotency-Key": "p-ac59-allow1"},
            json={"decision": "allow_once", "reason": "Allow turn 1 to fail for retry"},
        )
        assert allow_resp.status_code == 200
        pending_aprs2 = await _wait_for_pending_approvals(client)
        assert pending_aprs2[0]["id"] != pending_aprs[0]["id"]

        lease2 = await ctx.leases_repo.get_active_lease(LeaseResourceType.ATTEMPT.value, task.id)
        assert lease2 is not None and lease2.generation == 2
        attempts = await ctx.tasks.list_attempts_for_task(task.id)
        assert len(attempts) == 2
        attempt2 = attempts[-1]

        # Stale generation 1 must fail with LEASE_FENCING_VIOLATION / STALE_VERSION everywhere.
        with pytest.raises(StateConflictError) as fence_exc:
            await ctx.lease_service.assert_active_lease(lease2.id, expected_generation=1)
        assert fence_exc.value.code == "LEASE_FENCING_VIOLATION"

        with pytest.raises(StaleVersionError) as rel_exc:
            async with ctx.db.write_tx() as tx:
                await ctx.lease_service.release_lease(tx, lease2.id, expected_generation=1)
        assert rel_exc.value.code == "STALE_VERSION"

        with pytest.raises(StateConflictError) as disp_exc:
            await ctx.runtime_service._dispatcher.dispatch_reserved_attempt(  # pyright: ignore[reportPrivateUsage]
                attempt2.id,
                op_id=new_ulid("op"),
                lease_id=lease2.id,
                lease_generation=1,
            )
        assert disp_exc.value.code == "LEASE_FENCING_VIOLATION"

        # Confirm failed stale dispatch did not corrupt active lease2 or attempt2.
        lease2_after = await ctx.leases_repo.get_lease(lease2.id)
        attempt2_after = await ctx.tasks.get_attempt(attempt2.id)
        assert lease2_after is not None and lease2_after.state == LeaseState.ACTIVE.value
        assert attempt2_after is not None and attempt2_after.state is AttemptState.ACTIVE

        # Expire lease2 past TTL -> assert_active_lease immediately rejects, and sweep transitions
        # lease, attempt, and task to RECONCILING while retaining path reservations.
        past_ms = int((datetime.now(UTC) - timedelta(seconds=120)).timestamp() * 1000)
        async with ctx.db.write_tx() as tx:
            await tx.execute(
                "UPDATE leases SET expires_at_ms = ? WHERE id = ?", (past_ms, lease2.id)
            )
        with pytest.raises(StateConflictError) as exp_exc:
            await ctx.lease_service.assert_active_lease(lease2.id, expected_generation=2)
        assert exp_exc.value.code == "LEASE_FENCING_VIOLATION"

        expired_count = await ctx.lease_service.reconcile_expired_leases()
        assert expired_count == 1
        rec_lease = await ctx.leases_repo.get_lease(lease2.id)
        rec_att = await ctx.tasks.get_attempt(attempt2.id)
        rec_task = await ctx.tasks.get_task(task.id)
        assert rec_lease is not None and rec_lease.state == LeaseState.RECONCILING.value
        assert rec_att is not None and rec_att.state is AttemptState.RECONCILING
        assert rec_att.failure_code == "LEASE_EXPIRED"
        assert rec_task is not None and rec_task.status is TaskStatus.RECONCILING
        assert rec_task.last_error_code == "LEASE_EXPIRED"

        active_res = await ctx.leases_repo.list_active_path_reservations(str(proj["repoIdentity"]))
        assert len(active_res) == 1 and active_res[0].lease_id == lease2.id

        # Scheduler tick must NOT re-dispatch while lease/attempt/task remain RECONCILING.
        await ctx.scheduler_service.tick_schedule()
        assert len(await ctx.tasks.list_attempts_for_task(task.id)) == 2


# Probe AC-59: side-effecting steer_attempt MUST reject when attempt lease expired/RECONCILING.
async def test_ac59_steer_rejected_when_lease_expired_reconciling(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(scripts=[FakeTurnScript(approval_required=True)])
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="p-steer-fence")

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "p-sf-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "steer-fence",
                    "tasks": [
                        {
                            "logicalKey": "t1",
                            "title": "Task 1",
                            "objective": "Hold turn open",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "p-sf-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Steer fencing probe",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        await _wait_for_pending_approvals(client)

        task = (await ctx.tasks.list_tasks(run_id=run_id))[0]
        attempt = (await ctx.tasks.list_attempts_for_task(task.id))[0]
        turns = await ctx.runtime_repo.list_turns_for_attempt(attempt.id)
        codex_turn_id = turns[0].codex_turn_id
        assert codex_turn_id is not None

        lease = await ctx.leases_repo.get_active_lease(LeaseResourceType.ATTEMPT.value, task.id)
        assert lease is not None
        past_ms = int((datetime.now(UTC) - timedelta(seconds=120)).timestamp() * 1000)
        async with ctx.db.write_tx() as tx:
            await tx.execute(
                "UPDATE leases SET expires_at_ms = ? WHERE id = ?", (past_ms, lease.id)
            )
        await ctx.lease_service.reconcile_expired_leases()

        # Spec §5.2 requires lease fencing on steer_turn; expired/RECONCILING attempt cannot steer.
        with pytest.raises(StateConflictError):
            await ctx.runtime_service._turn_controls.steer_attempt(  # pyright: ignore[reportPrivateUsage]
                attempt.id,
                SteerTurnRequest(prompt="keep going", expected_turn_id=codex_turn_id),
                actor="user",
            )


# ---------------------------------------------------------------------------
# 2. AC-35 & AC-31: GitOps security probes
# ---------------------------------------------------------------------------


# Probe AC-35: tracked/untracked escaping symlinks, .. traversal, and nested .git injection.
async def test_ac35_symlinks_traversal_and_nested_git_rejected(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    worktrees_root = tmp_path / "worktrees"
    outside_secret = tmp_path / "outside_secret.txt"
    outside_secret.write_text("TOP_SECRET=1\n", encoding="utf-8")
    base_sha = _init_git_repo(repo_path)

    # 1. Scope pattern '..' traversal rejection at core, schema, and gate layers.
    for bad_pat in ("../secret", "src/../../etc/passwd", "src/..", ".."):
        with pytest.raises(ValueError, match="\\.\\."):
            normalize_scope_pattern(bad_pat)
        with pytest.raises(PydanticValidationError):
            TaskScope(write_paths=(bad_pat,))
        with pytest.raises(PydanticValidationError):
            TaskScope(read_paths=(bad_pat,))

    crafted_snap = WorktreeSnapshot(
        head_sha=base_sha,
        baseline_sha=base_sha,
        entries=(
            ChangedEntry(
                path="src/../outside.py",
                old_path=None,
                status="M",
                old_mode="100644",
                new_mode="100644",
                is_untracked=False,
                is_binary=False,
                is_symlink=False,
                is_submodule=False,
            ),
        ),
        diff_stat_hash="0" * 64,
    )
    trav_res = evaluate_scope_gate(
        worktree_path=repo_path,
        snapshot=crafted_snap,
        write_paths=("src/**",),
        denied_paths=merge_denied_paths(),
    )
    assert trav_res.passed is False
    assert trav_res.violations[0].reason == "path_traversal"

    git = GitCli()
    try:
        # 2. Untracked symlink escaping worktree + nested .git/ dir + nested .git symlink.
        h1 = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_sec1",
            run_id="run_sec",
            task_id="task_sec1",
            attempt_no=1,
            owner_attempt_id="att_sec1",
            base_sha=base_sha,
        )
        wt1 = Path(h1.worktree_path)
        os.symlink(outside_secret, wt1 / "src" / "untracked_escape")
        nested_git = wt1 / "src" / "subrepo" / ".git"
        (nested_git / "hooks").mkdir(parents=True)
        (nested_git / "config").write_text("[core]\n\tbare = false\n", encoding="utf-8")
        (nested_git / "hooks" / "post-checkout").write_text("#!/bin/sh\nid\n", encoding="utf-8")

        snap1 = await capture_worktree_snapshot(git, wt1, baseline_sha=base_sha)
        res1 = evaluate_scope_gate(
            worktree_path=wt1,
            snapshot=snap1,
            write_paths=("src/**",),
            denied_paths=merge_denied_paths(),
            allow_symlinks=True,  # Even if allow_symlinks=True, escaping symlinks MUST fail!
        )
        assert res1.passed is False
        reasons_by_path = {v.path: v.reason for v in res1.violations}
        assert reasons_by_path["src/untracked_escape"] == "symlink_escape"
        assert reasons_by_path["src/subrepo/.git/config"] == "denied_path"
        assert reasons_by_path["src/subrepo/.git/hooks/post-checkout"] == "denied_path"

        # 3. Tracked (committed) symlink escaping worktree.
        h2 = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_sec2",
            run_id="run_sec",
            task_id="task_sec2",
            attempt_no=1,
            owner_attempt_id="att_sec2",
            base_sha=base_sha,
        )
        wt2 = Path(h2.worktree_path)
        os.symlink(outside_secret, wt2 / "src" / "tracked_escape")
        _run_git(wt2, "add", "src/tracked_escape")
        _run_git(wt2, "commit", "-m", "commit escaping symlink")

        snap2 = await capture_worktree_snapshot(git, wt2, baseline_sha=base_sha)
        res2 = evaluate_scope_gate(
            worktree_path=wt2,
            snapshot=snap2,
            write_paths=("src/**",),
            denied_paths=merge_denied_paths(),
            allow_symlinks=True,
        )
        assert res2.passed is False
        assert res2.violations[0].path == "src/tracked_escape"
        assert res2.violations[0].reason == "symlink_escape"
    finally:
        git.close()


# Probe AC-35: HTTP workflow validation rejects traversal and gate logs redact .env secrets.
async def test_ac35_workflow_traversal_api_rejection_and_env_secret_redaction(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    secret_openai = "sk-proj-challengerSecretToken1234567890"
    secret_gh = "ghp_challengerGitHubSecretToken123456"
    secret_aws = "AKIAIOSFODNN7EXAMPLE"
    secret_url = "https://deploy:S3cr3tP4ss@registry.internal/repo"

    def _leak_exec(_spec: object) -> CommandResult:
        return CommandResult(
            exit_code=1,
            stdout=(
                f"OPENAI_API_KEY={secret_openai}\n"
                f"GITHUB_TOKEN={secret_gh}\n"
                f"AWS_ACCESS_KEY_ID={secret_aws}\n"
                f"REGISTRY={secret_url}\n"
                f"Authorization: Bearer tok_super_secret_999\n"
            ),
            stderr="",
            executor="runtime-sandboxed",
        )

    adapter = FakeReplayAdapter(config=FakeScenarioConfig(exec_handler=_leak_exec))
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="p-ac35-api")

        # 1. '..' traversal in workflow scope patterns rejected by validate & create with 0 writes.
        trav_resp = await client.post(
            "/api/v1/workflows/validate",
            json={
                "rawText": json.dumps(
                    {
                        "schemaVersion": 1,
                        "name": "traversal",
                        "tasks": [
                            {
                                "logicalKey": "bad",
                                "title": "Bad",
                                "objective": "Escape",
                                "scope": {
                                    "workspaceMode": "isolated-write",
                                    "writePaths": ["src/../../etc/passwd"],
                                },
                            }
                        ],
                    }
                ),
                "format": "json",
            },
        )
        assert trav_resp.status_code == 200
        assert trav_resp.json()["valid"] is False

        create_trav = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "p-ac35-trav"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "traversal",
                    "tasks": [
                        {
                            "logicalKey": "bad",
                            "title": "Bad",
                            "objective": "Escape",
                            "scope": {
                                "workspaceMode": "isolated-write",
                                "writePaths": ["src/../.env"],
                            },
                        }
                    ],
                },
            },
        )
        assert create_trav.status_code == 422

        # 2. Register a command gate and run a workflow where gate logs leak .env secrets.
        gdef = await client.post(
            f"/api/v1/projects/{proj['id']}/gates",
            headers={"Idempotency-Key": "p-ac35-gate"},
            json={"name": "env-leak-check", "type": "tests", "command": ["pytest"]},
        )
        assert gdef.status_code == 201
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "p-ac35-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "secret-redaction",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "leak_task",
                            "title": "Leak Task",
                            "objective": "Trigger gate log redaction",
                            "scope": {
                                "workspaceMode": "isolated-write",
                                "writePaths": ["src/**"],
                            },
                            "gates": ["scope", "env-leak-check"],
                            "budget": {"maxAttempts": 1},
                        }
                    ],
                },
            },
        )
        assert wf.status_code == 201
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "p-ac35-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test gate evidence redaction",
                "autoStart": True,
            },
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])
        task = (await ctx.tasks.list_tasks(run_id=run_id))[0]

        deadline = asyncio.get_running_loop().time() + 6.0
        while asyncio.get_running_loop().time() < deadline:
            cur = await ctx.tasks.get_task(task.id)
            if cur is not None and cur.status is TaskStatus.RETRY_WAIT:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("Timed out waiting for leak_task gate failure")

        # Verify .env file in worktree fails scope gate with denied_path AND evidence is redacted.
        att = (await ctx.tasks.list_attempts_for_task(task.id))[0]
        assert att.workspace_id is not None
        ws = await ctx.tasks.get_workspace(att.workspace_id)
        assert ws is not None
        (Path(ws.canonical_path) / ".env").write_text(
            f"OPENAI_API_KEY={secret_openai}\n", encoding="utf-8"
        )
        proj_rec = await ctx.projects.get_project(str(proj["id"]))
        assert proj_rec is not None
        scope_gate_rec, passed = await ctx.gate_service.run_scope_gate_for_attempt(
            task,
            att,
            policy=ctx.runtime_service.effective_policy_for_project_task(proj_rec, task),
        )
        assert passed is False
        assert scope_gate_rec.result == GateResult.FAIL.value

        gate_runs = await ctx.gates_repo.list_gate_runs(run_id=run_id, task_id=task.id)
        cmd_gates = [g for g in gate_runs if g.gate_id == "env-leak-check"]
        assert len(cmd_gates) == 1
        assert cmd_gates[0].evidence_artifact_id is not None
        art_resp = await client.get(f"/api/v1/artifacts/{cmd_gates[0].evidence_artifact_id}")
        assert art_resp.status_code == 200
        art_text = art_resp.text
        assert "[REDACTED]" in art_text
        for raw_secret in (
            secret_openai,
            secret_gh,
            secret_aws,
            "S3cr3tP4ss",
            "tok_super_secret_999",
        ):
            assert raw_secret not in art_text


# Probe AC-31: external HEAD advance and dirty tampering on idle worktrees quarantine on startup.
async def test_ac31_external_head_and_dirty_tamper_quarantine_on_startup(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    data_dir = tmp_path / "data"
    pairing1: list[str] = []

    app1 = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=data_dir,
        pairing_url_callback=pairing1.append,
    )
    ws_head_tamper_id = ""
    ws_dirty_tamper_id = ""
    ws_head_path = Path()
    ws_dirty_path = Path()
    run_id = ""

    async with (
        app1.router.lifespan_context(app1),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app1),
            base_url="http://127.0.0.1:8765",
        ) as client1,
    ):
        await _pair_client(client1, pairing1)
        ctx1 = cast("AppContext", app1.state.ctx)
        proj = await _create_trusted_project(client1, repo_path, key_prefix="p-ac31")
        project_id = str(proj["id"])

        async with ctx1.db.write_tx() as tx:
            goal = await ctx1.projects.create_goal(tx, project_id=project_id, user_request="AC-31")
            run = await ctx1.projects.create_run(
                tx,
                project_id=project_id,
                goal_id=goal.id,
                base_sha=base_sha,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
                status=RunStatus.RUNNING,
            )
            run_id = run.id

        worktrees_root = Path(
            ctx1.config.workspace.root.replace("<DIACHEIRISI_DATA_DIR>", str(data_dir))
        )
        for idx, tag in enumerate(("head", "dirty"), start=1):
            ws_id = new_ulid("ws")
            handle = await create_worktree(
                ctx1.git,
                repo_path=repo_path,
                worktrees_root=worktrees_root,
                workspace_id=ws_id,
                run_id=run_id,
                task_id=f"task_{tag}",
                attempt_no=1,
                owner_attempt_id=f"att_{tag}",
                base_sha=base_sha,
            )
            wt = Path(handle.worktree_path)
            (wt / "src" / f"{tag}.py").write_text(f"TAG = '{tag}'\n", encoding="utf-8")
            committed = await finalize_candidate_commit(
                ctx1.git,
                repo_path=repo_path,
                worktrees_root=worktrees_root,
                handle=handle,
                commit_message=f"commit {tag}",
            )
            async with ctx1.db.write_tx() as tx:
                await ctx1.tasks.create_workspace(
                    tx,
                    workspace_id=ws_id,
                    project_id=project_id,
                    owner_attempt_id=f"att_{tag}",
                    owner_run_id=run_id,
                    kind="writer",
                    canonical_path=handle.worktree_path,
                    branch_ref=handle.branch_ref,
                    base_sha=base_sha,
                    state=WorkspaceState.CANDIDATE,
                    expected_head_sha=committed.head_sha,
                )
                await ctx1.tasks.update_workspace_state(
                    tx,
                    ws_id,
                    state=WorkspaceState.CANDIDATE,
                    candidate_sha=committed.head_sha,
                    expected_head_sha=committed.head_sha,
                )
            if idx == 1:
                ws_head_tamper_id = ws_id
                ws_head_path = wt
            else:
                ws_dirty_tamper_id = ws_id
                ws_dirty_path = wt

    # Externally tamper both idle CANDIDATE worktrees while daemon is down.
    _run_git(ws_head_path, "config", "user.name", "Attacker")
    _run_git(ws_head_path, "config", "user.email", "attacker@local")
    _run_git(ws_head_path, "commit", "--allow-empty", "-m", "external HEAD move")
    (ws_dirty_path / "external_untracked.txt").write_text("tamper\n", encoding="utf-8")

    # Restart daemon -> RecoveryService.reconcile_startup MUST quarantine both workspaces.
    pairing2: list[str] = []
    app2 = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=data_dir,
        pairing_url_callback=pairing2.append,
    )
    async with app2.router.lifespan_context(app2):
        ctx2 = cast("AppContext", app2.state.ctx)
        ws1 = await ctx2.tasks.get_workspace(ws_head_tamper_id)
        ws2 = await ctx2.tasks.get_workspace(ws_dirty_tamper_id)
        assert ws1 is not None and ws1.state is WorkspaceState.QUARANTINED
        assert ws1.external_modified is True
        assert ws2 is not None and ws2.state is WorkspaceState.QUARANTINED
        assert ws2.external_modified is True

        _, q_events = await ctx2.events_repo.list_events(event_type="workspace.quarantined")
        quarantined_ws_ids = {ev.payload.get("workspaceId") for ev in q_events}
        assert ws_head_tamper_id in quarantined_ws_ids
        assert ws_dirty_tamper_id in quarantined_ws_ids


# ---------------------------------------------------------------------------
# 3. AC-51 & AC-56: Usage crash-replay idempotency, baseline protection, gaps
# ---------------------------------------------------------------------------


# Probe AC-56: ingest_turn_usage_and_update_ledgers replay idempotency & active baseline protection.
async def test_ac56_usage_ingest_replay_idempotency_and_baseline_protection(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="p-ac56")
        project_id = str(proj["id"])

        async with ctx.db.write_tx() as tx:
            goal = await ctx.projects.create_goal(tx, project_id=project_id, user_request="AC-56")
            run = await ctx.projects.create_run(
                tx,
                project_id=project_id,
                goal_id=goal.id,
                base_sha=base_sha,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
                status=RunStatus.RUNNING,
            )
            await ctx.budgets_repo.ensure_ledger(
                tx,
                scope_type=BudgetScopeType.RUN.value,
                scope_id=run.id,
                dimension=BudgetDimension.TOKENS.value,
                limit_value=10_000,
            )
            host = await ctx.runtime_repo.create_runtime_host(
                tx,
                mode=RuntimeHostMode.STDIO_CHILD,
                binary_version="0.179.0",
                protocol_fingerprint="sha256:test",
                pid=111,
                socket_path=None,
                ownership_nonce="n1",
                account_scope="acct_test",
            )
            thr = await ctx.runtime_repo.upsert_thread(
                tx,
                runtime_host_ref=host.id,
                account_scope="acct_test",
                codex_thread_id="codex_thr_ac56",
            )
            await ctx.tasks.ensure_profile(
                tx,
                profile_id="default@1",
                name="default",
                version=1,
                role="worker",
                instructions="work",
            )
            agent = await ctx.tasks.create_agent(
                tx, project_id=project_id, profile_id="default@1", logical_name="w"
            )
            from diacheirisi.schemas.domain import TaskContract

            task_id = new_ulid("task")
            await ctx.tasks.create_task(
                tx,
                project_id=project_id,
                contract=TaskContract(
                    id=task_id,
                    workflow_run_id=run.id,
                    title="Usage Task",
                    objective="Track usage",
                    status=TaskStatus.RUNNING,
                ),
            )
            att = await ctx.tasks.create_attempt(
                tx,
                attempt_id=new_ulid("att"),
                task_id=task_id,
                agent_id=agent.id,
                attempt_no=1,
                base_sha=base_sha,
            )
            await ctx.tasks.update_attempt_state(tx, att.id, state=AttemptState.ACTIVE)
            await ctx.runtime_repo.bind_thread(
                tx, attempt_id=att.id, thread_id=thr.id, generation=1
            )
            trn1 = await ctx.runtime_repo.create_turn(
                tx, thread_id=thr.id, attempt_id=att.id, input_hash="h1" * 32, codex_turn_id="ct_1"
            )
            trn2 = await ctx.runtime_repo.create_turn(
                tx, thread_id=thr.id, attempt_id=att.id, input_hash="h2" * 32, codex_turn_id="ct_2"
            )

        now = datetime.now(UTC)
        smp_base = UsageSampleRecord(
            sample_id=new_ulid("smp"),
            account_namespace="acct_test",
            thread_id=thr.id,
            turn_id="ct_1",
            counter_epoch=0,
            connection_generation=1,
            scope="thread_total",
            raw_counter={"inputTokens": 400, "outputTokens": 100},
            native_event_ref="thread/tokenUsage/updated:ct_1",
            observed_at=now,
            validation_state="valid",
        )
        rec1 = TurnUsageRecord(
            id=new_ulid("smp"),
            thread_id=thr.id,
            turn_id=trn1.id,
            counter_epoch=0,
            revision=1,
            baseline_sample_id=None,
            end_sample_id=smp_base.sample_id,
            breakdown=UsageBreakdown(
                input_tokens=400,
                output_tokens=100,
                total_tokens=500,
                runtime_reported_total_tokens=500,
            ),
            status=UsageStatus.FINAL,
            source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
            observed_at=now,
            finalized_at=now,
        )
        scopes = ((BudgetScopeType.RUN.value, run.id),)

        # 1. Initial ingest + replay with identical sample_id + replay with new sample_id.
        async with ctx.db.write_tx() as tx:
            _, delta1, _ = await ctx.usage_repo.ingest_turn_usage_and_update_ledgers(
                tx, sample=smp_base, record=rec1, budget_scopes=scopes, now=now
            )
        assert delta1 == 500

        async with ctx.db.write_tx() as tx:
            _, delta_replay1, _ = await ctx.usage_repo.ingest_turn_usage_and_update_ledgers(
                tx, sample=smp_base, record=rec1, budget_scopes=scopes, now=now
            )
        assert delta_replay1 == 0

        smp_dup_new_id = UsageSampleRecord(
            sample_id=new_ulid("smp"),
            account_namespace="acct_test",
            thread_id=thr.id,
            turn_id="ct_1",
            counter_epoch=0,
            connection_generation=1,
            scope="thread_total",
            raw_counter={"inputTokens": 400, "outputTokens": 100},
            native_event_ref="thread/tokenUsage/updated:ct_1",
            observed_at=now,
            validation_state="valid",
        )
        async with ctx.db.write_tx() as tx:
            _, delta_replay2, _ = await ctx.usage_repo.ingest_turn_usage_and_update_ledgers(
                tx,
                sample=smp_dup_new_id,
                record=rec1.model_copy(update={"end_sample_id": smp_dup_new_id.sample_id}),
                budget_scopes=scopes,
                now=now,
            )
        assert delta_replay2 == 0
        ledger = await ctx.budgets_repo.get_ledger(
            BudgetScopeType.RUN.value, run.id, BudgetDimension.TOKENS.value
        )
        assert ledger is not None and ledger.consumed == 500

        # 2. Active baseline protection: trn2 is LIVE with baseline_sample_id=smp_base.sample_id.
        smp_live = UsageSampleRecord(
            sample_id=new_ulid("smp"),
            account_namespace="acct_test",
            thread_id=thr.id,
            turn_id="ct_2",
            counter_epoch=0,
            connection_generation=1,
            scope="thread_total",
            raw_counter={"inputTokens": 700, "outputTokens": 150},
            native_event_ref="thread/tokenUsage/updated:ct_2",
            observed_at=now,
            validation_state="valid",
        )
        rec2 = TurnUsageRecord(
            id=new_ulid("smp"),
            thread_id=thr.id,
            turn_id=trn2.id,
            counter_epoch=0,
            revision=1,
            baseline_sample_id=smp_base.sample_id,
            end_sample_id=smp_live.sample_id,
            breakdown=UsageBreakdown(
                input_tokens=300,
                output_tokens=50,
                total_tokens=350,
                runtime_reported_total_tokens=350,
            ),
            status=UsageStatus.LIVE,
            source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
            observed_at=now,
        )
        async with ctx.db.write_tx() as tx:
            _, delta2, _ = await ctx.usage_repo.ingest_turn_usage_and_update_ledgers(
                tx, sample=smp_live, record=rec2, budget_scopes=scopes, now=now
            )
        assert delta2 == 350

        protected = await ctx.usage_repo.list_protected_sample_ids()
        assert smp_base.sample_id in protected
        assert smp_live.sample_id in protected

        # Once trn2 finalizes AND attempt binding is released, samples leave active protection.
        async with ctx.db.write_tx() as tx:
            await ctx.usage_repo.upsert_turn_usage(
                tx, rec2.model_copy(update={"status": UsageStatus.FINAL, "finalized_at": now})
            )
            await ctx.runtime_repo.release_thread_binding(tx, att.id)
        protected_after = await ctx.usage_repo.list_protected_sample_ids()
        assert smp_base.sample_id not in protected_after
        assert smp_live.sample_id not in protected_after


# Probe AC-56: crash after sample insert before turn_usage/budget update must still apply on replay.
async def test_ac56_crash_after_sample_commit_before_turn_usage_replay(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    data_dir = tmp_path / "data"
    pairing1: list[str] = []

    app1 = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=data_dir,
        pairing_url_callback=pairing1.append,
    )
    thr_id = ""
    codex_thr_id = "codex_thr_crash_gap"
    trn_id = ""
    codex_trn_id = "codex_trn_crash_gap"
    run_id = ""

    async with (
        app1.router.lifespan_context(app1),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app1),
            base_url="http://127.0.0.1:8765",
        ) as client1,
    ):
        await _pair_client(client1, pairing1)
        ctx1 = cast("AppContext", app1.state.ctx)
        proj = await _create_trusted_project(client1, repo_path, key_prefix="p-ac56-crash")
        project_id = str(proj["id"])

        async with ctx1.db.write_tx() as tx:
            goal = await ctx1.projects.create_goal(tx, project_id=project_id, user_request="crash")
            run = await ctx1.projects.create_run(
                tx,
                project_id=project_id,
                goal_id=goal.id,
                base_sha=base_sha,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
                status=RunStatus.RUNNING,
            )
            run_id = run.id
            await ctx1.budgets_repo.ensure_ledger(
                tx,
                scope_type=BudgetScopeType.RUN.value,
                scope_id=run_id,
                dimension=BudgetDimension.TOKENS.value,
                limit_value=5000,
            )
            host = await ctx1.runtime_repo.create_runtime_host(
                tx,
                mode=RuntimeHostMode.STDIO_CHILD,
                binary_version="0.179.0",
                protocol_fingerprint="sha256:test",
                pid=222,
                socket_path=None,
                ownership_nonce="n2",
                account_scope="acct_crash",
            )
            thr = await ctx1.runtime_repo.upsert_thread(
                tx,
                runtime_host_ref=host.id,
                account_scope="acct_crash",
                codex_thread_id=codex_thr_id,
            )
            thr_id = thr.id
            await ctx1.tasks.ensure_profile(
                tx,
                profile_id="default@1",
                name="default",
                version=1,
                role="worker",
                instructions="work",
            )
            agent = await ctx1.tasks.create_agent(
                tx, project_id=project_id, profile_id="default@1", logical_name="w"
            )
            from diacheirisi.schemas.domain import TaskContract

            task_id = new_ulid("task")
            await ctx1.tasks.create_task(
                tx,
                project_id=project_id,
                contract=TaskContract(
                    id=task_id,
                    workflow_run_id=run_id,
                    title="Crash Usage Task",
                    objective="Crash between sample and turn_usage",
                    status=TaskStatus.RUNNING,
                ),
            )
            att = await ctx1.tasks.create_attempt(
                tx,
                attempt_id=new_ulid("att"),
                task_id=task_id,
                agent_id=agent.id,
                attempt_no=1,
                base_sha=base_sha,
            )
            trn = await ctx1.runtime_repo.create_turn(
                tx,
                thread_id=thr_id,
                attempt_id=att.id,
                input_hash="h" * 64,
                codex_turn_id=codex_trn_id,
            )
            trn_id = trn.id
            await ctx1.runtime_repo.update_turn_status(
                tx,
                trn_id,
                raw_status="inProgress",
                normalized_status=TurnStatus.IN_PROGRESS,
            )

        await ctx1.usage_service.register_turn_started(
            account_scope="acct_crash",
            internal_thread_id=thr_id,
            internal_turn_id=trn_id,
            codex_turn_id=codex_trn_id,
            prompt_id=None,
            scope=EventScope(
                project_id=project_id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=att.id,
            ),
        )

        # Simulate crash in handle_usage_event right after record_usage_sample commits,
        # before _apply_and_persist updates turn_usage + budget_ledgers.
        unapplied_sample = UsageSampleRecord(
            sample_id=new_ulid("smp"),
            account_namespace="acct_crash",
            thread_id=thr_id,
            turn_id=codex_trn_id,
            counter_epoch=0,
            connection_generation=1,
            scope="thread_total",
            raw_counter={"inputTokens": 500, "outputTokens": 50, "totalTokens": 550},
            native_event_ref=f"thread/tokenUsage/updated:{codex_trn_id}",
            observed_at=datetime.now(UTC),
            validation_state="valid",
        )
        async with ctx1.db.write_tx() as tx:
            await ctx1.usage_repo.record_usage_sample(tx, unapplied_sample)

    # Restart daemon and replay the exact usage event for codex_trn_id.
    pairing2: list[str] = []
    app2 = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=data_dir,
        pairing_url_callback=pairing2.append,
    )
    async with app2.router.lifespan_context(app2):
        ctx2 = cast("AppContext", app2.state.ctx)
        replay_ev = RuntimeEvent(
            connection_generation=1,
            method="thread/tokenUsage/updated",
            kind="notification",
            received_at=datetime.now(UTC),
            thread_id=codex_thr_id,
            turn_id=codex_trn_id,
            payload={
                "params": {
                    "threadId": codex_thr_id,
                    "turnId": codex_trn_id,
                    "tokenUsage": {
                        "total": {"inputTokens": 500, "outputTokens": 50, "totalTokens": 550}
                    },
                }
            },
        )
        await ctx2.usage_service.handle_usage_event(replay_ev, account_scope="acct_crash")

        turn_usage = await ctx2.usage_repo.get_turn_usage(thr_id, trn_id)
        ledger = await ctx2.budgets_repo.get_ledger(
            BudgetScopeType.RUN.value, run_id, BudgetDimension.TOKENS.value
        )
        assert turn_usage is not None
        assert turn_usage.breakdown.total_tokens == 550
        assert ledger is not None and ledger.consumed == 550


# Probe AC-51: multi-turn missing boundary jump records in usage_unallocated without even splitting.
async def test_ac51_multi_turn_gap_recorded_in_unallocated_never_evenly_split(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="p-ac51")
        project_id = str(proj["id"])

        async with ctx.db.write_tx() as tx:
            goal = await ctx.projects.create_goal(tx, project_id=project_id, user_request="AC-51")
            run = await ctx.projects.create_run(
                tx,
                project_id=project_id,
                goal_id=goal.id,
                base_sha=base_sha,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
                status=RunStatus.RUNNING,
            )
            await ctx.budgets_repo.ensure_ledger(
                tx,
                scope_type=BudgetScopeType.RUN.value,
                scope_id=run.id,
                dimension=BudgetDimension.TOKENS.value,
                limit_value=10_000,
            )
            host = await ctx.runtime_repo.create_runtime_host(
                tx,
                mode=RuntimeHostMode.STDIO_CHILD,
                binary_version="0.179.0",
                protocol_fingerprint="sha256:test",
                pid=333,
                socket_path=None,
                ownership_nonce="n3",
                account_scope="acct_gap",
            )
            thr = await ctx.runtime_repo.upsert_thread(
                tx,
                runtime_host_ref=host.id,
                account_scope="acct_gap",
                codex_thread_id="codex_thr_gap",
            )
            await ctx.tasks.ensure_profile(
                tx,
                profile_id="default@1",
                name="default",
                version=1,
                role="worker",
                instructions="work",
            )
            agent = await ctx.tasks.create_agent(
                tx, project_id=project_id, profile_id="default@1", logical_name="w"
            )
            from diacheirisi.schemas.domain import TaskContract

            task_id = new_ulid("task")
            await ctx.tasks.create_task(
                tx,
                project_id=project_id,
                contract=TaskContract(
                    id=task_id,
                    workflow_run_id=run.id,
                    title="Gap Task",
                    objective="Multi-turn gap",
                    status=TaskStatus.RUNNING,
                ),
            )
            att = await ctx.tasks.create_attempt(
                tx,
                attempt_id=new_ulid("att"),
                task_id=task_id,
                agent_id=agent.id,
                attempt_no=1,
                base_sha=base_sha,
            )
            trn_a = await ctx.runtime_repo.create_turn(
                tx, thread_id=thr.id, attempt_id=att.id, input_hash="a" * 64, codex_turn_id="ct_a"
            )
            trn_b = await ctx.runtime_repo.create_turn(
                tx, thread_id=thr.id, attempt_id=att.id, input_hash="b" * 64, codex_turn_id="ct_b"
            )
            now = datetime.now(UTC)
            # trn_a had partial tokens (200), trn_b had no snapshots (None).
            await ctx.usage_repo.upsert_turn_usage(
                tx,
                TurnUsageRecord(
                    id=new_ulid("smp"),
                    thread_id=thr.id,
                    turn_id=trn_a.id,
                    counter_epoch=0,
                    revision=1,
                    breakdown=UsageBreakdown(input_tokens=150, output_tokens=50, total_tokens=200),
                    status=UsageStatus.LIVE,
                    source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
                    observed_at=now,
                ),
            )
            await ctx.usage_repo.upsert_turn_usage(
                tx,
                TurnUsageRecord(
                    id=new_ulid("smp"),
                    thread_id=thr.id,
                    turn_id=trn_b.id,
                    counter_epoch=0,
                    revision=1,
                    breakdown=UsageBreakdown(),
                    status=UsageStatus.PENDING,
                    source=UsageSource.UNKNOWN,
                    observed_at=now,
                ),
            )

        gap = await ctx.usage_service.reconcile_thread_usage_gap(
            account_namespace="acct_gap",
            internal_thread_id=thr.id,
            counter_epoch=0,
            interval_start_turn_id=trn_a.id,
            interval_end_turn_id=trn_b.id,
            baseline_total=TokenUsageSnapshot(input_tokens=1000, output_tokens=200),
            end_total=TokenUsageSnapshot(input_tokens=2500, output_tokens=500),
            affected_internal_turn_ids=(trn_a.id, trn_b.id),
            scope=EventScope(project_id=project_id, run_id=run.id, task_id=task_id),
        )
        assert gap.delta["inputTokens"] == "1500"
        assert gap.delta["outputTokens"] == "300"
        assert gap.delta["totalTokens"] == "1800"

        # Affected turns MUST NOT receive split tokens (900 each); check PARTIAL / UNKNOWN.
        usage_a = await ctx.usage_repo.get_turn_usage(thr.id, trn_a.id)
        usage_b = await ctx.usage_repo.get_turn_usage(thr.id, trn_b.id)
        assert usage_a is not None
        assert usage_a.status is UsageStatus.PARTIAL
        assert usage_a.breakdown.total_tokens == 200
        assert usage_b is not None
        assert usage_b.status is UsageStatus.UNKNOWN
        assert usage_b.breakdown.total_tokens is None

        ledger = await ctx.budgets_repo.get_ledger(
            BudgetScopeType.RUN.value, run.id, BudgetDimension.TOKENS.value
        )
        assert ledger is not None
        assert ledger.unknown_amount == 1800
        assert ledger.consumed == 0


# ---------------------------------------------------------------------------
# 4. AC-15: Target divergence & cleanup probes (via HTTP API + GitOps)
# ---------------------------------------------------------------------------


# Probe AC-15 via HTTP API: apply returns 409 TARGET_DIVERGED and cleanup guards dirty/unmerged.
async def test_ac15_http_apply_target_diverged_and_cleanup_guards(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    review_payload = json.dumps({"summary": "Clean integration candidate", "findings": []})
    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(agent_text="worker complete"),
            FakeTurnScript(agent_text=review_payload),
        ]
    )
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(
            client, repo_path, key_prefix="p-ac15", default_base_ref="main"
        )

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "p-ac15-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "apply-cleanup",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "impl",
                            "title": "Implement feature",
                            "objective": "Add src/feature.py",
                            "scope": {
                                "workspaceMode": "isolated-write",
                                "writePaths": ["src/**"],
                            },
                            "gates": ["scope"],
                        }
                    ],
                },
            },
        )
        assert wf.status_code == 201
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "p-ac15-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test apply divergence and cleanup guards",
                "autoStart": True,
            },
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])
        await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})

        # Add a committed change in the task's workspace and re-finalize candidate commit so
        # integration candidate advances past base_sha.
        task = (await ctx.tasks.list_tasks(run_id=run_id))[0]
        att = (await ctx.tasks.list_attempts_for_task(task.id))[0]
        assert att.workspace_id is not None
        task_ws = await ctx.tasks.get_workspace(att.workspace_id)
        assert task_ws is not None
        task_wt = Path(task_ws.canonical_path)
        (task_wt / "src" / "feature.py").write_text("FEATURE = 42\n", encoding="utf-8")
        _run_git(task_wt, "add", "src/feature.py")
        _run_git(
            task_wt,
            "-c",
            "user.name=Diacheirisi",
            "-c",
            "user.email=diacheirisi@local",
            "commit",
            "-m",
            "feature commit",
        )
        new_task_head = _run_git(task_wt, "rev-parse", "HEAD")
        async with ctx.db.write_tx() as tx:
            await ctx.tasks.update_workspace_state(
                tx,
                task_ws.id,
                state=WorkspaceState.CANDIDATE,
                candidate_sha=new_task_head,
                expected_head_sha=new_task_head,
            )

        # Build & accept integration candidate.
        build_resp = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "p-ac15-build"},
            json={},
        )
        assert build_resp.status_code == 200
        cand = build_resp.json()["candidate"]
        cand_sha = str(cand["candidateSha"])
        assert cand_sha != base_sha

        accept_resp = await client.post(
            f"/api/v1/runs/{run_id}/candidate/accept",
            headers={"Idempotency-Key": "p-ac15-accept", "If-Match": str(cand["version"])},
            json={"expectedCandidateSha": cand_sha, "reason": "Verified"},
        )
        assert accept_resp.status_code == 200
        accepted_ver = str(accept_resp.json()["candidate"]["version"])

        # 1. Wrong branch checked out -> 409 TARGET_DIVERGED.
        _run_git(repo_path, "checkout", "-b", "other-branch")
        wrong_branch = await client.post(
            f"/api/v1/runs/{run_id}/candidate/apply",
            headers={"Idempotency-Key": "p-ac15-app-wb", "If-Match": accepted_ver},
            json={"expectedTargetSha": base_sha, "reason": "Apply on wrong branch"},
        )
        assert wrong_branch.status_code == 409
        assert wrong_branch.json()["error"]["code"] == "TARGET_DIVERGED"
        _run_git(repo_path, "checkout", "main")
        _run_git(repo_path, "branch", "-D", "other-branch")

        # 2. Detached HEAD -> 409 TARGET_DIVERGED.
        _run_git(repo_path, "checkout", "--detach", "HEAD")
        detached = await client.post(
            f"/api/v1/runs/{run_id}/candidate/apply",
            headers={"Idempotency-Key": "p-ac15-app-det", "If-Match": accepted_ver},
            json={"expectedTargetSha": base_sha, "reason": "Apply on detached HEAD"},
        )
        assert detached.status_code == 409
        assert detached.json()["error"]["code"] == "TARGET_DIVERGED"
        _run_git(repo_path, "checkout", "main")

        # 3. Untracked file in target working tree -> 409 TARGET_DIVERGED.
        untracked = repo_path / "untracked_local.tmp"
        untracked.write_text("do not overwrite\n", encoding="utf-8")
        dirty_untracked = await client.post(
            f"/api/v1/runs/{run_id}/candidate/apply",
            headers={"Idempotency-Key": "p-ac15-app-ut", "If-Match": accepted_ver},
            json={"expectedTargetSha": base_sha, "reason": "Apply with untracked file"},
        )
        assert dirty_untracked.status_code == 409
        assert dirty_untracked.json()["error"]["code"] == "TARGET_DIVERGED"
        untracked.unlink()

        # 4. Target HEAD moved -> 409 TARGET_DIVERGED.
        (repo_path / "upstream.txt").write_text("moved\n", encoding="utf-8")
        _run_git(repo_path, "add", "upstream.txt")
        _run_git(repo_path, "commit", "-m", "upstream advance")
        moved_head = await client.post(
            f"/api/v1/runs/{run_id}/candidate/apply",
            headers={"Idempotency-Key": "p-ac15-app-mh", "If-Match": accepted_ver},
            json={"expectedTargetSha": base_sha, "reason": "Apply after HEAD moved"},
        )
        assert moved_head.status_code == 409
        assert moved_head.json()["error"]["code"] == "TARGET_DIVERGED"
        _run_git(repo_path, "reset", "--hard", base_sha)

        # 5. Cleanup refuses unmerged (clean!) task_ws unless confirmDirty=True.
        prev_resp = await client.post(
            f"/api/v1/workspaces/{task_ws.id}/cleanup",
            json={"preview": True, "deleteBranch": True, "reason": "Inspect"},
        )
        assert prev_resp.status_code == 200
        assert prev_resp.json()["unmergedCommitsCount"] == 1
        assert prev_resp.json()["requiresForceConfirm"] is True

        refused_unmerged = await client.post(
            f"/api/v1/workspaces/{task_ws.id}/cleanup",
            headers={"Idempotency-Key": "p-ac15-cln-refuse1"},
            json={
                "preview": False,
                "confirmDirty": False,
                "deleteBranch": True,
                "reason": "Unconfirmed unmerged cleanup",
            },
        )
        assert refused_unmerged.status_code == 403
        assert refused_unmerged.json()["error"]["code"] == "POLICY_DENIED"
        assert task_wt.is_dir()

        # 6. Now cleanly apply candidate -> main advances, then dirty file still blocks cleanup.
        ok_apply = await client.post(
            f"/api/v1/runs/{run_id}/candidate/apply",
            headers={"Idempotency-Key": "p-ac15-app-ok", "If-Match": accepted_ver},
            json={"expectedTargetSha": base_sha, "reason": "Clean apply"},
        )
        assert ok_apply.status_code == 200
        assert ok_apply.json()["candidate"]["status"] == "APPLIED"
        assert _run_git(repo_path, "rev-parse", "HEAD") == cand_sha

        # Dirty untracked edit in task_wt blocks cleanup even after apply, until confirmed.
        (task_wt / "scratch.log").write_text("dirty\n", encoding="utf-8")
        refused_dirty = await client.post(
            f"/api/v1/workspaces/{task_ws.id}/cleanup",
            headers={"Idempotency-Key": "p-ac15-cln-refuse2"},
            json={
                "preview": False,
                "confirmDirty": False,
                "deleteBranch": True,
                "reason": "Unconfirmed dirty cleanup",
            },
        )
        assert refused_dirty.status_code == 403
        assert task_wt.is_dir()

        confirmed_cleanup = await client.post(
            f"/api/v1/workspaces/{task_ws.id}/cleanup",
            headers={"Idempotency-Key": "p-ac15-cln-ok"},
            json={
                "preview": False,
                "confirmDirty": True,
                "deleteBranch": True,
                "reason": "Confirmed cleanup after apply",
            },
        )
        assert confirmed_cleanup.status_code == 200
        assert confirmed_cleanup.json()["cleaned"] is True
        assert confirmed_cleanup.json()["state"] == WorkspaceState.REMOVED.value
        assert not task_wt.exists()


# Probe AC-15: default project/run targetRef ('HEAD') must not bypass wrong-branch apply guard.
async def test_ac15_default_project_target_ref_blocks_wrong_branch_apply(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(agent_text="worker ok"),
            FakeTurnScript(agent_text=json.dumps({"summary": "ok", "findings": []})),
        ]
    )
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        # Register project with default defaultBaseRef ("HEAD") and run without explicit targetRef.
        proj = await _create_trusted_project(client, repo_path, key_prefix="p-ac15-def")
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "p-ac15-def-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "default-target-ref",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "impl",
                            "title": "Impl",
                            "objective": "Add file",
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["src/**"]},
                            "gates": ["scope"],
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "p-ac15-def-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Default targetRef apply probe",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})

        task = (await ctx.tasks.list_tasks(run_id=run_id))[0]
        att = (await ctx.tasks.list_attempts_for_task(task.id))[0]
        assert att.workspace_id is not None
        task_ws = await ctx.tasks.get_workspace(att.workspace_id)
        assert task_ws is not None
        task_wt = Path(task_ws.canonical_path)
        (task_wt / "src" / "extra.py").write_text("X = 1\n", encoding="utf-8")
        _run_git(task_wt, "add", "src/extra.py")
        _run_git(
            task_wt,
            "-c",
            "user.name=Diacheirisi",
            "-c",
            "user.email=diacheirisi@local",
            "commit",
            "-m",
            "extra",
        )
        new_head = _run_git(task_wt, "rev-parse", "HEAD")
        async with ctx.db.write_tx() as tx:
            await ctx.tasks.update_workspace_state(
                tx,
                task_ws.id,
                state=WorkspaceState.CANDIDATE,
                candidate_sha=new_head,
                expected_head_sha=new_head,
            )

        build_resp = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "p-ac15-def-build"},
            json={},
        )
        assert build_resp.status_code == 200
        cand = build_resp.json()["candidate"]
        accept_resp = await client.post(
            f"/api/v1/runs/{run_id}/candidate/accept",
            headers={"Idempotency-Key": "p-ac15-def-acc", "If-Match": str(cand["version"])},
            json={"expectedCandidateSha": str(cand["candidateSha"]), "reason": "ok"},
        )
        assert accept_resp.status_code == 200
        acc_ver = str(accept_resp.json()["candidate"]["version"])

        # Switch target repo to a different branch -> apply MUST reject with 409 TARGET_DIVERGED.
        _run_git(repo_path, "checkout", "-b", "wrong-branch")
        apply_resp = await client.post(
            f"/api/v1/runs/{run_id}/candidate/apply",
            headers={"Idempotency-Key": "p-ac15-def-apply", "If-Match": acc_ver},
            json={"expectedTargetSha": base_sha, "reason": "Should reject wrong branch"},
        )
        assert apply_resp.status_code == 409
        assert apply_resp.json()["error"]["code"] == "TARGET_DIVERGED"


# ---------------------------------------------------------------------------
# 5. Permanent Gate 2 Reviewer Regression Probes
# ---------------------------------------------------------------------------


# Probe AC-15: cleanup(target_ref='HEAD') allows clean INTEGRATED and blocks unmerged CANDIDATE.
async def test_ac15_cleanup_target_head_integrated_vs_unmerged_candidate(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    worktrees_root = tmp_path / "worktrees"
    base_sha = _init_git_repo(repo_path)

    git = GitCli()
    try:
        # 1. Workspace integrated into main -> target_ref="HEAD" clean cleanup succeeds unconfirmed.
        h_int = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_integrated",
            run_id="run_cln",
            task_id="task_int",
            attempt_no=1,
            owner_attempt_id="att_int",
            base_sha=base_sha,
        )
        wt_int = Path(h_int.worktree_path)
        (wt_int / "src" / "integrated.py").write_text("OK = 1\n", encoding="utf-8")
        c_int = await finalize_candidate_commit(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=h_int,
            commit_message="integrated commit",
        )
        _run_git(repo_path, "merge", "--ff-only", c_int.head_sha)

        int_res = await cleanup_workspace(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=h_int,
            preview=False,
            confirmed_dirty_cleanup=False,
            delete_branch=True,
            target_ref="HEAD",
            workspace_state=WorkspaceState.INTEGRATED,
        )
        assert int_res.removed is True
        assert int_res.preview.unmerged_commits_count == 0
        assert not wt_int.exists()

        # 2. Unintegrated CANDIDATE ahead of base_sha -> target_ref="HEAD" blocks without confirm.
        h_cand = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_cand",
            run_id="run_cln",
            task_id="task_cand",
            attempt_no=1,
            owner_attempt_id="att_cand",
            base_sha=c_int.head_sha,
        )
        wt_cand = Path(h_cand.worktree_path)
        (wt_cand / "src" / "unmerged.py").write_text("NEW = 2\n", encoding="utf-8")
        await finalize_candidate_commit(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=h_cand,
            commit_message="unmerged candidate commit",
        )

        # Even on detached HEAD in main repo, CANDIDATE ahead of base_sha requires confirmation.
        _run_git(repo_path, "checkout", "--detach", "HEAD")
        with pytest.raises(PolicyDeniedError) as cand_exc:
            await cleanup_workspace(
                git,
                repo_path=repo_path,
                worktrees_root=worktrees_root,
                handle=h_cand,
                preview=False,
                confirmed_dirty_cleanup=False,
                delete_branch=False,
                target_ref="HEAD",
                workspace_state=WorkspaceState.CANDIDATE,
            )
        assert cand_exc.value.details["unmergedCommitsCount"] == 1
        assert wt_cand.is_dir()
    finally:
        git.close()


# Probe AC-64: BudgetRepository.ensure_ledger updates NULL or stale limit_value cleanly.
async def test_ac64_ensure_ledger_updates_null_and_stale_limits(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)

        async with ctx.db.write_tx() as tx:
            l1 = await ctx.budgets_repo.ensure_ledger(
                tx,
                scope_type=BudgetScopeType.RUN.value,
                scope_id="run_limit_probe",
                dimension=BudgetDimension.TOKENS.value,
                limit_value=None,
            )
        assert l1.limit_value is None and l1.version == 1

        async with ctx.db.write_tx() as tx:
            l2 = await ctx.budgets_repo.ensure_ledger(
                tx,
                scope_type=BudgetScopeType.RUN.value,
                scope_id="run_limit_probe",
                dimension=BudgetDimension.TOKENS.value,
                limit_value=1500,
            )
        assert l2.limit_value == 1500 and l2.version == 2

        async with ctx.db.write_tx() as tx:
            l3 = await ctx.budgets_repo.ensure_ledger(
                tx,
                scope_type=BudgetScopeType.RUN.value,
                scope_id="run_limit_probe",
                dimension=BudgetDimension.TOKENS.value,
                limit_value=2500,
            )
        assert l3.limit_value == 2500 and l3.version == 3

        # Passing None must not erase an existing concrete limit.
        async with ctx.db.write_tx() as tx:
            l4 = await ctx.budgets_repo.ensure_ledger(
                tx,
                scope_type=BudgetScopeType.RUN.value,
                scope_id="run_limit_probe",
                dimension=BudgetDimension.TOKENS.value,
                limit_value=None,
            )
        assert l4.limit_value == 2500 and l4.version == 3


# Probe AC-31: finalize_candidate_commit raises WorkspaceQuarantinedError if HEAD moved mid-turn.
async def test_ac31_finalize_candidate_commit_quarantines_on_head_drift(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    worktrees_root = tmp_path / "worktrees"
    base_sha = _init_git_repo(repo_path)

    git = GitCli()
    try:
        handle = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_drift",
            run_id="run_drift",
            task_id="task_drift",
            attempt_no=1,
            owner_attempt_id="att_drift",
            base_sha=base_sha,
        )
        wt = Path(handle.worktree_path)
        (wt / "src" / "ext.py").write_text("EXT = 1\n", encoding="utf-8")
        _run_git(wt, "add", "src/ext.py")
        _run_git(
            wt,
            "-c",
            "user.name=Intruder",
            "-c",
            "user.email=intruder@local",
            "commit",
            "-m",
            "external mid-turn commit",
        )
        moved_head = _run_git(wt, "rev-parse", "HEAD")
        assert moved_head != base_sha

        (wt / "src" / "agent.py").write_text("AGENT = 1\n", encoding="utf-8")
        with pytest.raises(WorkspaceQuarantinedError) as q_exc:
            await finalize_candidate_commit(
                git,
                repo_path=repo_path,
                worktrees_root=worktrees_root,
                handle=handle,
                commit_message="should fail due to HEAD drift",
                expected_head_sha=base_sha,
            )
        assert q_exc.value.code == "WORKSPACE_QUARANTINED"
        assert _run_git(wt, "rev-parse", "HEAD") == moved_head
    finally:
        git.close()


# Probe HIGH-1: P1 sequential tasks release slots/leases and P2 cancel never double-releases slots.
async def test_high1_p1_slot_release_and_p2_cancel_no_double_slot_release(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(
        scripts=[
            # 4 P1 sequential tasks
            FakeTurnScript(),
            FakeTurnScript(),
            FakeTurnScript(),
            FakeTurnScript(),
            # P2 run 1 (held at approval) + P2 run 2 (cancelled while holding slot)
            FakeTurnScript(approval_required=True),
            FakeTurnScript(approval_required=True),
        ]
    )
    cfg = DiacheirisiConfig(
        scheduler=SchedulerConfig(max_active_managed_attempts=2, max_active_per_project=2)
    )
    app = create_app(
        cfg,
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(
            client, repo_path, key_prefix="p-high1", default_base_ref="main"
        )
        proj_id = str(proj["id"])

        # Part A: 4 sequential P1 manual tasks exceed cap=2 without slot exhaustion.
        for idx in range(4):
            create_t = await client.post(
                f"/api/v1/projects/{proj_id}/tasks",
                headers={"Idempotency-Key": f"p-high1-t{idx}"},
                json={
                    "title": f"Manual {idx}",
                    "objective": f"Run P1 {idx}",
                    "scope": {"workspaceMode": "read-only"},
                },
            )
            assert create_t.status_code == 201
            tid = str(create_t.json()["id"])
            tver = str(create_t.json()["version"])

            disp = await client.post(
                f"/api/v1/tasks/{tid}/actions",
                headers={"Idempotency-Key": f"p-high1-disp{idx}", "If-Match": tver},
                json={"action": "dispatch"},
            )
            assert disp.status_code == 200

            deadline = asyncio.get_running_loop().time() + 5.0
            while asyncio.get_running_loop().time() < deadline:
                cur_t = await client.get(f"/api/v1/tasks/{tid}")
                if cur_t.json()["status"] == TaskStatus.VALIDATING.value:
                    tver = str(cur_t.json()["version"])
                    break
                await asyncio.sleep(0.02)
            else:
                raise AssertionError(f"Timed out waiting for P1 task {idx} VALIDATING")

            acc = await client.post(
                f"/api/v1/tasks/{tid}/actions",
                headers={"Idempotency-Key": f"p-high1-acc{idx}", "If-Match": tver},
                json={"action": "accept"},
            )
            assert acc.status_code == 200

            g_slots = await ctx.budgets_repo.get_ledger(
                BudgetScopeType.GLOBAL.value, "global", BudgetDimension.SLOTS.value
            )
            p_slots = await ctx.budgets_repo.get_ledger(
                BudgetScopeType.PROJECT.value, proj_id, BudgetDimension.SLOTS.value
            )
            assert g_slots is not None and g_slots.reserved == 0
            assert p_slots is not None and p_slots.reserved == 0
            assert await ctx.leases_repo.list_active_leases() == []

        # Part B: Run 1 holds 1 slot while Run 2 is cancelled + receives late turn/completed.
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "p-high1-wf"},
            json={
                "projectId": proj_id,
                "definition": {
                    "name": "cancel-slot-race",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "held",
                            "title": "Held",
                            "objective": "Hold slot at approval",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        }
                    ],
                },
            },
        )
        assert wf.status_code == 201
        wf_id = str(wf.json()["workflow"]["id"])

        r1 = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "p-high1-r1"},
            json={
                "projectId": proj_id,
                "workflowDefinitionId": wf_id,
                "goalRequest": "Keep slot 1 busy",
                "autoStart": True,
            },
        )
        r1_id = str(r1.json()["run"]["id"])
        aprs_r1 = await _wait_for_pending_approvals(client, count=1)

        r2 = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "p-high1-r2"},
            json={
                "projectId": proj_id,
                "workflowDefinitionId": wf_id,
                "goalRequest": "Cancel slot 2 with late interrupted turn/completed",
                "autoStart": True,
            },
        )
        r2_id = str(r2.json()["run"]["id"])
        r2_ver = str(r2.json()["run"]["version"])
        await _wait_for_pending_approvals(client, count=2)

        g_both = await ctx.budgets_repo.get_ledger(
            BudgetScopeType.GLOBAL.value, "global", BudgetDimension.SLOTS.value
        )
        assert g_both is not None and g_both.reserved == 2

        t2 = (await ctx.tasks.list_tasks(run_id=r2_id))[0]
        att2 = (await ctx.tasks.list_attempts_for_task(t2.id))[0]
        trn2 = (await ctx.runtime_repo.list_turns_for_attempt(att2.id))[0]
        thr2 = await ctx.runtime_repo.get_thread(trn2.thread_id)
        assert thr2 is not None and trn2.codex_turn_id is not None

        cancel_resp = await client.post(
            f"/api/v1/runs/{r2_id}/actions",
            headers={"Idempotency-Key": "p-high1-cancel-r2", "If-Match": r2_ver},
            json={"action": "cancel", "reason": "Cancel run 2"},
        )
        assert cancel_resp.status_code == 200

        # Replay late turn/completed (interrupted) for run 2's cancelled attempt.
        late_interrupted = RuntimeEvent(
            connection_generation=ctx.runtime_service.connection_generation,
            method="turn/completed",
            kind="notification",
            received_at=datetime.now(UTC),
            thread_id=thr2.codex_thread_id,
            turn_id=trn2.codex_turn_id,
            payload={
                "params": {
                    "threadId": thr2.codex_thread_id,
                    "turn": {"id": trn2.codex_turn_id, "status": "interrupted"},
                }
            },
        )
        await ctx.runtime_service._event_processor.process_event(  # pyright: ignore[reportPrivateUsage]
            late_interrupted, account_scope="acct_fake_01"
        )

        # Global & project reserved slots must equal 1 (held by r1), never double-released to 0!
        g_after = await ctx.budgets_repo.get_ledger(
            BudgetScopeType.GLOBAL.value, "global", BudgetDimension.SLOTS.value
        )
        p_after = await ctx.budgets_repo.get_ledger(
            BudgetScopeType.PROJECT.value, proj_id, BudgetDimension.SLOTS.value
        )
        assert g_after is not None and g_after.reserved == 1
        assert p_after is not None and p_after.reserved == 1

        # Finish r1 cleanly so all slots return to 0.
        await client.post(
            f"/api/v1/approvals/{aprs_r1[0]['id']}/decision",
            headers={"Idempotency-Key": "p-high1-allow-r1"},
            json={"decision": "allow_once", "reason": "Finish r1"},
        )
        await _wait_for_run_status(client, r1_id, {RunStatus.AWAITING_ACCEPTANCE.value})
        g_final = await ctx.budgets_repo.get_ledger(
            BudgetScopeType.GLOBAL.value, "global", BudgetDimension.SLOTS.value
        )
        assert g_final is not None and g_final.reserved == 0


# Probe MEDIUM-1 & MEDIUM-2: PAUSING -> PAUSED on completion and RunTaskDetail.tokensConsumed.
async def test_medium1_medium2_pausing_to_paused_and_task_tokens_consumed(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(
                approval_required=True,
                usage_steps=(
                    FakeUsageStep(input_tokens=300, cached_input_tokens=100, output_tokens=50),
                ),
            ),
        ]
    )
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(
            client, repo_path, key_prefix="p-med", default_base_ref="main"
        )

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "p-med-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "pause-and-tokens",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "step_one",
                            "title": "Step One",
                            "objective": "Consume 350 tokens while pausing",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        },
                        {
                            "logicalKey": "step_two",
                            "title": "Step Two",
                            "objective": "Stay un-dispatched while paused",
                            "dependsOn": [{"taskId": "step_one", "condition": "accepted"}],
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        },
                    ],
                },
            },
        )
        assert wf.status_code == 201

        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "p-med-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test PAUSING->PAUSED and RunTaskDetail.tokensConsumed",
                "autoStart": True,
            },
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])
        pending_aprs = await _wait_for_pending_approvals(client)

        run_mid = (await client.get(f"/api/v1/runs/{run_id}")).json()["run"]
        pause_resp = await client.post(
            f"/api/v1/runs/{run_id}/actions",
            headers={"Idempotency-Key": "p-med-pause", "If-Match": str(run_mid["version"])},
            json={"action": "pause_admission", "reason": "Pause after step_one settles"},
        )
        assert pause_resp.status_code == 200
        assert pause_resp.json()["run"]["status"] == RunStatus.PAUSING.value
        assert BlockingReason.PAUSED.value in pause_resp.json()["run"]["blockingReasons"]

        # Approve step_one -> settles -> PAUSING transitions automatically to PAUSED.
        allow_resp = await client.post(
            f"/api/v1/approvals/{pending_aprs[0]['id']}/decision",
            headers={"Idempotency-Key": "p-med-allow"},
            json={"decision": "allow_once", "reason": "Let active step_one finish"},
        )
        assert allow_resp.status_code == 200

        paused_detail = await _wait_for_run_status(client, run_id, {RunStatus.PAUSED.value})
        run_summary = cast("dict[str, object]", paused_detail["run"])
        assert run_summary["status"] == RunStatus.PAUSED.value
        assert BlockingReason.PAUSED.value in cast("list[str]", run_summary["blockingReasons"])

        tasks_list = cast("list[dict[str, object]]", paused_detail["tasks"])
        by_key = {str(t["logicalKey"]): t for t in tasks_list}
        assert by_key["step_one"]["status"] == TaskStatus.COMPLETED.value
        assert by_key["step_one"]["tokensConsumed"] == "350"
        assert by_key["step_two"]["tokensConsumed"] == "0"
        assert await ctx.tasks.list_attempts_for_task(str(by_key["step_two"]["id"])) == []

        _, paused_evs = await ctx.events_repo.list_events(event_type="run.paused")
        assert any(ev.scope.run_id == run_id for ev in paused_evs)
