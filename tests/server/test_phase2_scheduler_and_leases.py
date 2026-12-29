"""Integration tests for Phase 2 workflows, DAG deps, scheduler caps, leases (AC-04..AC-59)."""

from __future__ import annotations

import asyncio
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import httpx
import pytest

from diacheirisi.codex_adapter._fake_scenarios import (
    FakeScenarioConfig,
    FakeTurnScript,
    FakeUsageStep,
)
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import CommandResult
from diacheirisi.core.scheduler import SchedulerCandidateTask
from diacheirisi.schemas.config import DiacheirisiConfig, SchedulerConfig
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    AttemptState,
    BlockingReason,
    LeaseState,
    RunStatus,
    TaskStatus,
    TrustStatus,
    WorkspaceMode,
)
from diacheirisi.schemas.errors import StateConflictError
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext


# Initialize a clean Git repository at repo_path and return its initial HEAD SHA.
def _init_git_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi Test"),
        ("config", "user.email", "test@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "src").mkdir()
    (repo_path / "src" / "main.py").write_text("print('init')\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "init"],
        check=True,
        capture_output=True,
    )
    res = subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    )
    return res.stdout.strip()


# Exchange the pairing callback token for a session cookie on the AsyncClient.
async def _pair_client(client: httpx.AsyncClient, pairing_urls: list[str]) -> None:
    raw_token = pairing_urls[-1].split("#token=", 1)[1]
    resp = await client.post("/api/v1/auth/pair", json={"token": raw_token})
    assert resp.status_code == 200


# Register and trust a project via the HTTP API and return its project dictionary.
async def _create_trusted_project(
    client: httpx.AsyncClient,
    repo_path: Path,
    *,
    key_prefix: str,
    approval_profile: ApprovalProfile = ApprovalProfile.BALANCED,
) -> dict[str, object]:
    reg = await client.post(
        "/api/v1/projects",
        headers={"Idempotency-Key": f"{key_prefix}-reg"},
        json={"path": str(repo_path), "approvalProfile": approval_profile.value},
    )
    assert reg.status_code == 201
    proj = cast("dict[str, object]", reg.json()["project"])
    trust = await client.post(
        f"/api/v1/projects/{proj['id']}/trust",
        headers={"Idempotency-Key": f"{key_prefix}-trust", "If-Match": str(proj["revision"])},
        json={"trustStatus": TrustStatus.TRUSTED.value, "reason": "Verified test repo"},
    )
    assert trust.status_code == 200
    return cast("dict[str, object]", trust.json()["project"])


# Poll GET /api/v1/runs/{run_id} until run.status enters expected_statuses.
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


# Verify AC-06 POST /api/v1/workflows/validate rejects invalid DAGs with zero DB/Git side effects.
async def test_ac06_workflows_validate_rejects_invalid_dags_with_zero_side_effects(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    head_sha = _init_git_repo(repo_path)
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="val")

        wf_before = len(await ctx.workflows_repo.list_definitions())
        runs_before = len(await ctx.projects.list_runs())
        tasks_before = len(await ctx.tasks.list_tasks())
        events_before = await ctx.events_repo.latest_seq()

        # 1. Cycle, missing node, self-dep, and unknown gate -> valid=False.
        invalid_cases: list[tuple[dict[str, object], str]] = [
            (
                {
                    "definition": {
                        "name": "cycle",
                        "tasks": [
                            {
                                "logicalKey": "a",
                                "title": "A",
                                "objective": "A",
                                "dependsOn": [{"taskId": "b", "condition": "accepted"}],
                                "scope": {"workspaceMode": "read-only"},
                            },
                            {
                                "logicalKey": "b",
                                "title": "B",
                                "objective": "B",
                                "dependsOn": [{"taskId": "a", "condition": "accepted"}],
                                "scope": {"workspaceMode": "read-only"},
                            },
                        ],
                    }
                },
                "DAG_CYCLE",
            ),
            (
                {
                    "definition": {
                        "name": "missing",
                        "tasks": [
                            {
                                "logicalKey": "a",
                                "title": "A",
                                "objective": "A",
                                "dependsOn": [{"taskId": "ghost", "condition": "accepted"}],
                                "scope": {"workspaceMode": "read-only"},
                            }
                        ],
                    }
                },
                "MISSING_DEPENDENCY_NODE",
            ),
            (
                {
                    "definition": {
                        "name": "self",
                        "tasks": [
                            {
                                "logicalKey": "a",
                                "title": "A",
                                "objective": "A",
                                "dependsOn": [{"taskId": "a", "condition": "accepted"}],
                                "scope": {"workspaceMode": "read-only"},
                            }
                        ],
                    }
                },
                "SELF_DEPENDENCY",
            ),
            (
                {
                    "definition": {
                        "name": "bad-gate",
                        "tasks": [
                            {
                                "logicalKey": "a",
                                "title": "A",
                                "objective": "A",
                                "gates": ["nonexistent_gate"],
                                "scope": {"workspaceMode": "read-only"},
                            }
                        ],
                    }
                },
                "UNKNOWN_GATE",
            ),
        ]

        for payload, expected_code in invalid_cases:
            resp = await client.post(
                f"/api/v1/workflows/validate?projectId={proj['id']}",
                json=payload,
            )
            assert resp.status_code == 200
            body = resp.json()
            assert body["valid"] is False
            codes = {err["code"] for err in body["errors"]}
            assert expected_code in codes

        # 1b. P3-SPEC-01: condition="code" is now valid on HTTP /workflows/validate.
        code_resp = await client.post(
            f"/api/v1/workflows/validate?projectId={proj['id']}",
            json={
                "definition": {
                    "name": "code-cond",
                    "tasks": [
                        {
                            "logicalKey": "a",
                            "title": "A",
                            "objective": "A",
                            "scope": {"workspaceMode": "read-only"},
                        },
                        {
                            "logicalKey": "b",
                            "title": "B",
                            "objective": "B",
                            "dependsOn": [{"taskId": "a", "condition": "code"}],
                            "scope": {"workspaceMode": "read-only"},
                        },
                    ],
                }
            },
        )
        assert code_resp.status_code == 200
        assert code_resp.json()["valid"] is True

        # 2. Invalid budget via rawText YAML returns valid=False without side effects.
        bad_budget_yaml = (
            "schemaVersion: 1\nname: bad-budget\ntasks:\n  - logicalKey: a\n"
            "    title: A\n    objective: A\n    scope:\n      workspaceMode: read-only\n"
            "    budget:\n      maxAttempts: 0\n"
        )
        raw_resp = await client.post(
            "/api/v1/workflows/validate",
            json={"rawText": bad_budget_yaml, "format": "yaml"},
        )
        assert raw_resp.status_code == 200
        assert raw_resp.json()["valid"] is False

        assert len(await ctx.workflows_repo.list_definitions()) == wf_before
        assert len(await ctx.projects.list_runs()) == runs_before
        assert len(await ctx.tasks.list_tasks()) == tasks_before
        assert await ctx.events_repo.latest_seq() == events_before
        wt_list = subprocess.run(
            ["git", "-C", str(repo_path), "worktree", "list", "--porcelain"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout
        assert wt_list.count("worktree ") == 1
        assert (
            subprocess.run(
                ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout.strip()
            == head_sha
        )


# Verify AC-04 two independent read-only tasks execute concurrently on isolated threads/streams.
async def test_ac04_parallel_readonly_tasks_run_without_mixed_streams(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter()
    adapter.enqueue_script_for(
        "Alpha objective",
        FakeTurnScript(
            usage_steps=(
                FakeUsageStep(input_tokens=100, cached_input_tokens=20, output_tokens=10),
            ),
            agent_text="ALPHA_OK",
            wait_before_complete_seconds=0.06,
        ),
    )
    adapter.enqueue_script_for(
        "Beta objective",
        FakeTurnScript(
            usage_steps=(
                FakeUsageStep(input_tokens=400, cached_input_tokens=50, output_tokens=40),
            ),
            agent_text="BETA_OK",
            wait_before_complete_seconds=0.04,
        ),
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="ac04")

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "ac04-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "parallel-ro",
                    "policy": {"maxActiveTasks": 2, "approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "alpha",
                            "title": "Alpha",
                            "type": "analysis",
                            "objective": "Alpha objective",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        },
                        {
                            "logicalKey": "beta",
                            "title": "Beta",
                            "type": "analysis",
                            "objective": "Beta objective",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        },
                    ],
                },
            },
        )
        assert wf.status_code == 201
        wf_id = wf.json()["workflow"]["id"]

        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "ac04-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf_id,
                "goalRequest": "Run alpha and beta concurrently",
                "autoStart": True,
            },
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])
        detail = await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})
        run_summary = cast("dict[str, object]", detail["run"])
        assert run_summary["tasksCompleted"] == 2

        tasks = await ctx.tasks.list_tasks(run_id=run_id)
        by_key = {t.logical_key: t for t in tasks}
        alpha_att = (await ctx.tasks.list_attempts_for_task(by_key["alpha"].id))[0]
        beta_att = (await ctx.tasks.list_attempts_for_task(by_key["beta"].id))[0]
        alpha_turns = await ctx.runtime_repo.list_turns_for_attempt(alpha_att.id)
        beta_turns = await ctx.runtime_repo.list_turns_for_attempt(beta_att.id)
        assert alpha_turns[0].thread_id != beta_turns[0].thread_id

        alpha_usage = await ctx.usage_repo.get_turn_usage(
            alpha_turns[0].thread_id, alpha_turns[0].id
        )
        beta_usage = await ctx.usage_repo.get_turn_usage(beta_turns[0].thread_id, beta_turns[0].id)
        assert alpha_usage is not None and alpha_usage.breakdown.total_tokens == 110
        assert beta_usage is not None and beta_usage.breakdown.total_tokens == 440

        _, alpha_events = await ctx.events_repo.list_events(task_id=by_key["alpha"].id, limit=200)
        assert all(ev.scope.thread_id in {None, alpha_turns[0].thread_id} for ev in alpha_events)


# Verify AC-08 downstream accepted/artifact tasks stay blocked when predecessor gate fails.
async def test_ac08_downstream_blocked_when_predecessor_turn_ends_but_gate_fails(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(
        config=FakeScenarioConfig(
            exec_handler=lambda _spec: CommandResult(
                exit_code=1, stdout="", stderr="tests failed", executor="runtime-sandboxed"
            )
        )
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="ac08")

        gdef = await client.post(
            f"/api/v1/projects/{proj['id']}/gates",
            headers={"Idempotency-Key": "ac08-gate"},
            json={"name": "unit-tests", "type": "tests", "command": ["pytest"]},
        )
        assert gdef.status_code == 201

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "ac08-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "dep-gate-fail",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "step_a",
                            "title": "Step A",
                            "objective": "Produce work",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope", "unit-tests"],
                            "budget": {"maxAttempts": 1},
                        },
                        {
                            "logicalKey": "step_b",
                            "title": "Step B",
                            "objective": "Wait for accepted",
                            "dependsOn": [{"taskId": "step_a", "condition": "accepted"}],
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        },
                        {
                            "logicalKey": "step_c",
                            "title": "Step C",
                            "objective": "Wait for artifact",
                            "dependsOn": [
                                {
                                    "taskId": "step_a",
                                    "condition": "artifact",
                                    "artifactType": "task-report",
                                }
                            ],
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
            headers={"Idempotency-Key": "ac08-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Block downstream on gate failure",
                "autoStart": True,
            },
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])

        # Wait for step_a to reach RETRY_WAIT after its turn completes and unit-tests fails.
        deadline = asyncio.get_running_loop().time() + 6.0
        while asyncio.get_running_loop().time() < deadline:
            tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
            if tasks["step_a"].status is TaskStatus.RETRY_WAIT:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("Timed out waiting for step_a to enter RETRY_WAIT")

        detail = (await client.get(f"/api/v1/runs/{run_id}")).json()
        by_key = {t["logicalKey"]: t for t in detail["tasks"]}
        assert by_key["step_a"]["status"] == TaskStatus.RETRY_WAIT.value
        assert by_key["step_b"]["status"] == TaskStatus.PENDING.value
        assert BlockingReason.DEPENDENCY.value in by_key["step_b"]["blockingReasons"]
        assert by_key["step_c"]["status"] == TaskStatus.PENDING.value
        assert BlockingReason.DEPENDENCY.value in by_key["step_c"]["blockingReasons"]


# Verify AC-09 global cap 3 keeps <= 3 active among 10 ready tasks and aging prevents starvation.
async def test_ac09_global_cap_three_and_aging_prevents_starvation(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    scripts = [FakeTurnScript(wait_before_complete_seconds=0.06) for _ in range(10)]
    adapter = FakeReplayAdapter(scripts=scripts)
    cfg = DiacheirisiConfig(
        scheduler=SchedulerConfig(max_active_managed_attempts=3, max_active_per_project=10)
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="ac09")

        task_templates: list[dict[str, object]] = [
            {
                "logicalKey": f"task_{idx:02d}",
                "title": f"Worker {idx}",
                "objective": f"Work {idx}",
                "priority": 60 if idx < 9 else 10,
                "scope": {"workspaceMode": "read-only"},
                "gates": ["scope"],
            }
            for idx in range(10)
        ]
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "ac09-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "cap-three",
                    "policy": {"maxActiveTasks": 10, "approvalProfile": "balanced"},
                    "tasks": task_templates,
                },
            },
        )
        assert wf.status_code == 201

        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "ac09-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Run 10 tasks under global cap 3",
                "autoStart": False,
            },
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])

        # Backdate the priority-10 task's ready_at_ms by 60 minutes (bonus +50 => 60 + tiebreak).
        tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        old_ms = int((datetime.now(UTC) - timedelta(minutes=60)).timestamp() * 1000)
        async with ctx.db.write_tx() as tx:
            await tx.execute(
                "UPDATE tasks SET ready_at_ms = ? WHERE id = ?",
                (old_ms, tasks["task_09"].id),
            )

        cur_run = run_resp.json()["run"]
        start_resp = await client.post(
            f"/api/v1/runs/{run_id}/actions",
            headers={"Idempotency-Key": "ac09-start", "If-Match": str(cur_run["version"])},
            json={"action": "start"},
        )
        assert start_resp.status_code == 200

        # Sample active count until all 10 tasks complete; never exceed 3 active simultaneously.
        max_active_seen = 0
        deadline = asyncio.get_running_loop().time() + 10.0
        while asyncio.get_running_loop().time() < deadline:
            cur_tasks = await ctx.tasks.list_tasks(run_id=run_id)
            active_now = sum(
                1 for t in cur_tasks if t.status in {TaskStatus.RESERVED, TaskStatus.RUNNING}
            )
            max_active_seen = max(max_active_seen, active_now)
            if all(t.status is TaskStatus.COMPLETED for t in cur_tasks):
                break
            await asyncio.sleep(0.01)
        else:
            raise AssertionError("Timed out waiting for 10 tasks to finish under global cap 3")

        assert max_active_seen <= 3
        # Aged low-priority task_09 must be dispatched early (created among first 3 attempts).
        all_attempts: list[tuple[datetime, str]] = []
        for t in await ctx.tasks.list_tasks(run_id=run_id):
            atts = await ctx.tasks.list_attempts_for_task(t.id)
            assert len(atts) == 1
            all_attempts.append((atts[0].created_at, t.logical_key))
        all_attempts.sort(key=lambda item: item[0])
        first_three_keys = {key for _, key in all_attempts[:3]}
        assert "task_09" in first_three_keys


# Verify AC-10 concurrent reserve callbacks for the same task produce exactly 1 attempt/lease.
async def test_ac10_concurrent_reserve_callbacks_create_single_attempt_and_lease(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="ac10")

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "ac10-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "single-reserve",
                    "tasks": [
                        {
                            "logicalKey": "only_one",
                            "title": "Only One",
                            "objective": "Reserve once",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "ac10-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test atomic reserve race",
                "autoStart": False,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        run_ver = int(run_resp.json()["run"]["version"])
        async with ctx.db.write_tx() as tx:
            await ctx.projects.update_run_status(
                tx, run_id, expected_version=run_ver, status=RunStatus.RUNNING
            )
        task = (await ctx.tasks.list_tasks(run_id=run_id))[0]
        cand = SchedulerCandidateTask(
            task_id=task.id,
            logical_key=task.logical_key,
            project_id=str(proj["id"]),
            project_trusted=True,
            repo_identity=str(proj["repoIdentity"]),
            run_id=run_id,
            run_status=RunStatus.RUNNING,
            task_status=TaskStatus.READY,
            task_revision=task.revision,
            priority=50,
            ready_at_ms=int(datetime.now(UTC).timestamp() * 1000),
            profile_id=task.profile_id,
            workspace_mode=WorkspaceMode.READ_ONLY,
        )

        # Concurrently invoke 5 reservation callbacks for the exact same READY task.
        results = await asyncio.gather(
            *(
                ctx.scheduler_service._atomic_reserve_candidate(cand)  # pyright: ignore[reportPrivateUsage]
                for _ in range(5)
            )
        )
        winners = [res for res in results if res is not None]
        assert len(winners) == 1
        assert len(await ctx.tasks.list_attempts_for_task(task.id)) == 1
        assert len(await ctx.leases_repo.list_active_leases()) == 1


# Verify AC-12 overlapping writer scopes serialize via active path_reservations without overlap.
async def test_ac12_overlapping_writer_scopes_blocked_while_first_active(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(approval_required=True),
            FakeTurnScript(),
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="ac12")

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "ac12-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "overlap-writers",
                    "policy": {"maxActiveTasks": 2, "approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "writer_one",
                            "title": "Writer One",
                            "objective": "Edit src/main.py",
                            "priority": 80,
                            "scope": {
                                "workspaceMode": "isolated-write",
                                "writePaths": ["src/**"],
                            },
                            "gates": ["scope"],
                        },
                        {
                            "logicalKey": "writer_two",
                            "title": "Writer Two",
                            "objective": "Also edit src/**",
                            "priority": 50,
                            "scope": {
                                "workspaceMode": "isolated-write",
                                "writePaths": ["src/main.py"],
                            },
                            "gates": ["scope"],
                        },
                    ],
                },
            },
        )
        assert wf.status_code == 201

        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "ac12-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Serialize overlapping writers",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])

        # Wait for writer_one to hit its approval pause while writer_two stays un-dispatched.
        deadline = asyncio.get_running_loop().time() + 5.0
        pending_aprs: list[dict[str, object]] = []
        while asyncio.get_running_loop().time() < deadline:
            pending_aprs = (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]
            if pending_aprs:
                break
            await asyncio.sleep(0.02)
        assert len(pending_aprs) == 1

        tasks_mid = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        assert tasks_mid["writer_one"].status is TaskStatus.RUNNING
        assert tasks_mid["writer_two"].status is TaskStatus.READY
        assert await ctx.tasks.list_attempts_for_task(tasks_mid["writer_two"].id) == []
        active_res = await ctx.leases_repo.list_active_path_reservations(str(proj["repoIdentity"]))
        assert len(active_res) == 1 and active_res[0].task_id == tasks_mid["writer_one"].id

        # Approve writer_one so it finishes and releases lock -> writer_two runs and completes.
        apr_id = str(pending_aprs[0]["id"])
        dec = await client.post(
            f"/api/v1/approvals/{apr_id}/decision",
            headers={"Idempotency-Key": "ac12-allow"},
            json={"decision": "allow_once", "reason": "Proceed"},
        )
        assert dec.status_code == 200
        detail = await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})
        run_summary = cast("dict[str, object]", detail["run"])
        assert run_summary["tasksCompleted"] == 2


# Verify AC-59 lease ttl/3 renewal, expiry -> RECONCILING without duplicate dispatch, fencing.
async def test_ac59_lease_renewal_expiry_reconciling_and_fencing(tmp_path: Path) -> None:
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="ac59")

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "ac59-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "lease-check",
                    "tasks": [
                        {
                            "logicalKey": "leased",
                            "title": "Leased Task",
                            "objective": "Hold lease",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "ac59-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test lease lifecycle",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])

        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            if (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]:
                break
            await asyncio.sleep(0.02)

        task = (await ctx.tasks.list_tasks(run_id=run_id))[0]
        lease = await ctx.leases_repo.get_active_lease("attempt", task.id)
        assert lease is not None
        assert lease.generation == 1

        # 1. Observed active lease renews cleanly and extends expires_at.
        renew_time = datetime.now(UTC) + timedelta(seconds=20)
        renewed_count = await ctx.lease_service.renew_observed_leases(now=renew_time)
        assert renewed_count >= 1
        after_renew = await ctx.leases_repo.get_lease(lease.id)
        assert after_renew is not None and after_renew.expires_at > lease.expires_at

        # 2. Stale generation raises LEASE_FENCING_VIOLATION.
        with pytest.raises(StateConflictError) as fence_exc:
            await ctx.lease_service.assert_active_lease(lease.id, expected_generation=99)
        assert fence_exc.value.code == "LEASE_FENCING_VIOLATION"

        # 3. Backdate expires_at_ms -> reconcile moves lease, attempt, task to RECONCILING.
        past_ms = int((datetime.now(UTC) - timedelta(seconds=120)).timestamp() * 1000)
        async with ctx.db.write_tx() as tx:
            await tx.execute(
                "UPDATE leases SET expires_at_ms = ? WHERE id = ?", (past_ms, lease.id)
            )

        expired_count = await ctx.lease_service.reconcile_expired_leases()
        assert expired_count == 1
        reconciled_lease = await ctx.leases_repo.get_lease(lease.id)
        reconciled_task = await ctx.tasks.get_task(task.id)
        attempts = await ctx.tasks.list_attempts_for_task(task.id)
        assert reconciled_lease is not None
        assert reconciled_lease.state == LeaseState.RECONCILING.value
        assert reconciled_task is not None and reconciled_task.status is TaskStatus.RECONCILING
        assert len(attempts) == 1
        assert attempts[0].state is AttemptState.RECONCILING
        assert attempts[0].failure_code == "LEASE_EXPIRED"

        # Subsequent scheduler tick must NOT duplicate-dispatch while lease/attempt RECONCILING.
        await ctx.scheduler_service.tick_schedule()
        assert len(await ctx.tasks.list_attempts_for_task(task.id)) == 1
