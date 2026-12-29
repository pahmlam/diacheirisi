"""Integration tests for Phase 2 gates, reviewer, integration, and recovery (AC-13..AC-62)."""

from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path
from typing import cast

import httpx

from diacheirisi.codex_adapter._fake_scenarios import FakeScenarioConfig, FakeTurnScript
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import CommandResult
from diacheirisi.schemas.config import DiacheirisiConfig, PolicyConfig
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    BlockingReason,
    ExecutionTrust,
    GateExecutorKind,
    GateResult,
    IntegrationCandidateStatus,
    RunStatus,
    TaskStatus,
    TrustStatus,
    WorkspaceState,
)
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
    return subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


# Exchange the pairing callback token for a session cookie on the AsyncClient.
async def _pair_client(client: httpx.AsyncClient, pairing_urls: list[str]) -> None:
    raw_token = pairing_urls[-1].split("#token=", 1)[1]
    resp = await client.post("/api/v1/auth/pair", json={"token": raw_token})
    assert resp.status_code == 200


# Register and trust a project via API with configurable approval and execution trust.
async def _create_trusted_project(
    client: httpx.AsyncClient,
    repo_path: Path,
    *,
    key_prefix: str,
    approval_profile: ApprovalProfile = ApprovalProfile.BALANCED,
    execution_trust: ExecutionTrust = ExecutionTrust.NONE,
) -> dict[str, object]:
    reg = await client.post(
        "/api/v1/projects",
        headers={"Idempotency-Key": f"{key_prefix}-reg"},
        json={
            "path": str(repo_path),
            "approvalProfile": approval_profile.value,
            "executionTrust": execution_trust.value,
        },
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


# Wait for at least one pending approval (optionally scoped to thread_id) and return it.
async def _wait_for_pending_approval(
    client: httpx.AsyncClient, *, thread_id: str | None = None, timeout: float = 5.0
) -> dict[str, object]:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        items = (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]
        for raw_item in items:
            item = cast("dict[str, object]", raw_item)
            if thread_id is None or item.get("threadId") == thread_id:
                return item
        await asyncio.sleep(0.02)
    raise AssertionError("Timed out waiting for pending approval")


# Wait until task_id transitions to one of expected_statuses.
async def _wait_for_task_status(
    client: httpx.AsyncClient,
    task_id: str,
    expected_statuses: set[str],
    *,
    timeout: float = 8.0,
) -> dict[str, object]:
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        resp = await client.get(f"/api/v1/tasks/{task_id}")
        assert resp.status_code == 200
        body = cast("dict[str, object]", resp.json())
        if str(body["status"]) in expected_statuses:
            return body
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError(
                f"Timed out waiting for task {task_id} in {expected_statuses}; got {body['status']}"
            )
        await asyncio.sleep(0.02)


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


# Verify AC-13/AC-35 auto scope gate catches out-of-scope/denied edits and AC-20 fails closed.
async def test_ac13_ac35_auto_scope_gate_and_ac20_runtime_enforced_unsupported(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(scripts=[FakeTurnScript(approval_required=True)])
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data1",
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="ac13")
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "ac13-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "scope-guard",
                    "tasks": [
                        {
                            "logicalKey": "scoped",
                            "title": "Scoped Writer",
                            "objective": "Only edit src/**",
                            "scope": {
                                "workspaceMode": "isolated-write",
                                "writePaths": ["src/**"],
                                "deniedPaths": [".git/**", ".env*"],
                            },
                            "gates": ["scope"],
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "ac13-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Catch out-of-scope and secret edits",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        apr = await _wait_for_pending_approval(client)
        task = (await ctx.tasks.list_tasks(run_id=run_id))[0]
        att = (await ctx.tasks.list_attempts_for_task(task.id))[0]
        assert att.workspace_id is not None
        ws = await ctx.tasks.get_workspace(att.workspace_id)
        assert ws is not None
        wt = Path(ws.canonical_path)
        (wt / "outside.md").write_text("out of scope\n", encoding="utf-8")
        (wt / "src" / ".env.local").write_text("SECRET=1\n", encoding="utf-8")

        dec = await client.post(
            f"/api/v1/approvals/{apr['id']}/decision",
            headers={"Idempotency-Key": "ac13-allow"},
            json={"decision": "allow_once", "reason": "Complete turn"},
        )
        assert dec.status_code == 200
        failed_task = await _wait_for_task_status(client, task.id, {TaskStatus.RETRY_WAIT.value})
        reasons1 = cast("list[str]", failed_task["blockingReasons"])
        assert BlockingReason.SCOPE_CONFLICT.value in reasons1
        gates = (await client.get(f"/api/v1/gates?runId={run_id}")).json()["gateRuns"]
        assert any(g["gateType"] == "scope" and g["result"] == "FAIL" for g in gates)

    # AC-20: runtime-enforced scope fails closed when command/exec sandbox is unavailable.
    pairing_urls2: list[str] = []
    no_sandbox_adapter = FakeReplayAdapter(
        config=FakeScenarioConfig(unavailable_methods=frozenset({"command/exec"}))
    )
    app2 = create_app(
        DiacheirisiConfig(),
        adapter=no_sandbox_adapter,
        data_dir=tmp_path / "data2",
        pairing_url_callback=pairing_urls2.append,
    )
    async with (
        app2.router.lifespan_context(app2),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app2),
            base_url="http://127.0.0.1:8765",
        ) as client2,
    ):
        await _pair_client(client2, pairing_urls2)
        proj2 = await _create_trusted_project(client2, repo_path, key_prefix="ac20")
        manual = (
            await client2.post(
                f"/api/v1/projects/{proj2['id']}/tasks",
                headers={"Idempotency-Key": "ac20-task"},
                json={
                    "title": "Runtime enforced",
                    "objective": "Requires sandbox",
                    "scope": {
                        "workspaceMode": "isolated-write",
                        "writePaths": ["src/**"],
                        "enforcement": "runtime-enforced",
                    },
                },
            )
        ).json()
        disp = await client2.post(
            f"/api/v1/tasks/{manual['id']}/actions",
            headers={"Idempotency-Key": "ac20-disp", "If-Match": str(manual["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code == 503
        assert disp.json()["error"]["code"] == "UNSUPPORTED_CAPABILITY"


# Verify AC-25/AC-43/AC-61 gate executors: sandboxed fail vs agent pass, trusted-host, manual.
async def test_ac25_ac43_ac61_gate_executors_sandbox_trusted_host_and_manual(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)

    # 1. AC-25/AC-61: runtime-sandboxed fails gate on non-zero exit even if agent says pass.
    pairing1: list[str] = []
    adapter1 = FakeReplayAdapter(
        config=FakeScenarioConfig(
            exec_handler=lambda _spec: CommandResult(
                exit_code=2, stdout="", stderr="assertion error", executor="runtime-sandboxed"
            )
        ),
        scripts=[
            FakeTurnScript(
                agent_text=json.dumps(
                    {
                        "taskId": "x",
                        "attemptId": "y",
                        "outcome": "candidate_ready",
                        "summary": "All tests pass!",
                        "changedPaths": ["src/main.py"],
                        "selfCheckClaims": [{"claim": "pass", "status": "passed"}],
                    }
                )
            )
        ],
    )
    app1 = create_app(
        DiacheirisiConfig(),
        adapter=adapter1,
        data_dir=tmp_path / "d_ac25",
        pairing_url_callback=pairing1.append,
    )
    async with (
        app1.router.lifespan_context(app1),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app1),
            base_url="http://127.0.0.1:8765",
        ) as client1,
    ):
        await _pair_client(client1, pairing1)
        ctx1 = cast("AppContext", app1.state.ctx)
        proj1 = await _create_trusted_project(client1, repo_path, key_prefix="ac25")
        await client1.post(
            f"/api/v1/projects/{proj1['id']}/gates",
            headers={"Idempotency-Key": "ac25-g"},
            json={"name": "pytest-gate", "type": "tests", "command": ["pytest"]},
        )
        wf1 = await client1.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "ac25-wf"},
            json={
                "projectId": proj1["id"],
                "definition": {
                    "name": "self-report-ignored",
                    "tasks": [
                        {
                            "logicalKey": "impl",
                            "title": "Impl",
                            "objective": "Run tests",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope", "pytest-gate"],
                            "budget": {"maxAttempts": 1},
                        }
                    ],
                },
            },
        )
        run1 = await client1.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "ac25-run"},
            json={
                "projectId": proj1["id"],
                "workflowDefinitionId": wf1.json()["workflow"]["id"],
                "goalRequest": "Ignore agent pass claim when gate fails",
                "autoStart": True,
            },
        )
        run1_id = str(run1.json()["run"]["id"])
        t1 = (await ctx1.tasks.list_tasks(run_id=run1_id))[0]
        await _wait_for_task_status(client1, t1.id, {TaskStatus.RETRY_WAIT.value})
        gates1 = (await client1.get(f"/api/v1/gates?runId={run1_id}")).json()["gateRuns"]
        cmd_g = next(g for g in gates1 if g["gateId"] == "pytest-gate")
        assert cmd_g["result"] == GateResult.FAIL.value
        assert cmd_g["executor"] == GateExecutorKind.RUNTIME_SANDBOXED.value
        assert cmd_g["exitCode"] == 2

    # 2. AC-43: no sandbox + ExecutionTrust.NONE -> ERROR + MANUAL_ACTION; manual-evidence -> PASS.
    pairing2: list[str] = []
    adapter2 = FakeReplayAdapter(
        config=FakeScenarioConfig(unavailable_methods=frozenset({"command/exec"}))
    )
    app2 = create_app(
        DiacheirisiConfig(),
        adapter=adapter2,
        data_dir=tmp_path / "d_ac43",
        pairing_url_callback=pairing2.append,
    )
    async with (
        app2.router.lifespan_context(app2),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app2),
            base_url="http://127.0.0.1:8765",
        ) as client2,
    ):
        await _pair_client(client2, pairing2)
        ctx2 = cast("AppContext", app2.state.ctx)
        proj2 = await _create_trusted_project(
            client2, repo_path, key_prefix="ac43", execution_trust=ExecutionTrust.NONE
        )
        await client2.post(
            f"/api/v1/projects/{proj2['id']}/gates",
            headers={"Idempotency-Key": "ac43-g"},
            json={"name": "build-gate", "type": "build", "command": ["python3", "--version"]},
        )
        wf2 = await client2.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "ac43-wf"},
            json={
                "projectId": proj2["id"],
                "definition": {
                    "name": "fail-closed-gate",
                    "tasks": [
                        {
                            "logicalKey": "impl",
                            "title": "Impl",
                            "objective": "Needs gate",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope", "build-gate"],
                        }
                    ],
                },
            },
        )
        run2 = await client2.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "ac43-run"},
            json={
                "projectId": proj2["id"],
                "workflowDefinitionId": wf2.json()["workflow"]["id"],
                "goalRequest": "Fail closed without sandbox",
                "autoStart": True,
            },
        )
        run2_id = str(run2.json()["run"]["id"])
        t2 = (await ctx2.tasks.list_tasks(run_id=run2_id))[0]
        blocked_t2 = await _wait_for_task_status(client2, t2.id, {TaskStatus.RETRY_WAIT.value})
        reasons2 = cast("list[str]", blocked_t2["blockingReasons"])
        assert BlockingReason.MANUAL_ACTION.value in reasons2
        gates2 = (await client2.get(f"/api/v1/gates?runId={run2_id}")).json()["gateRuns"]
        err_g = next(g for g in gates2 if g["gateId"] == "build-gate")
        assert err_g["result"] == GateResult.ERROR.value

        manual_ev = await client2.post(
            f"/api/v1/gates/{err_g['id']}/manual-evidence",
            headers={"Idempotency-Key": "ac43-ev"},
            json={"result": "PASS", "exitCode": 0, "summary": "Verified locally", "logText": "OK"},
        )
        assert manual_ev.status_code == 200
        assert manual_ev.json()["gateRun"]["result"] == GateResult.PASS.value
        assert manual_ev.json()["gateRun"]["executor"] == GateExecutorKind.MANUAL.value

    # 3. AC-61: no sandbox + ExecutionTrust.TRUSTED_HOST -> trusted-host executes & audits.
    pairing3: list[str] = []
    adapter3 = FakeReplayAdapter(
        config=FakeScenarioConfig(unavailable_methods=frozenset({"command/exec"}))
    )
    app3 = create_app(
        DiacheirisiConfig(policy=PolicyConfig(default_execution_trust=ExecutionTrust.TRUSTED_HOST)),
        adapter=adapter3,
        data_dir=tmp_path / "d_ac61",
        pairing_url_callback=pairing3.append,
    )
    async with (
        app3.router.lifespan_context(app3),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app3),
            base_url="http://127.0.0.1:8765",
        ) as client3,
    ):
        await _pair_client(client3, pairing3)
        ctx3 = cast("AppContext", app3.state.ctx)
        proj3 = await _create_trusted_project(
            client3, repo_path, key_prefix="ac61", execution_trust=ExecutionTrust.TRUSTED_HOST
        )
        await client3.post(
            f"/api/v1/projects/{proj3['id']}/gates",
            headers={"Idempotency-Key": "ac61-g"},
            json={
                "name": "host-check",
                "type": "lint",
                "command": ["python3", "-c", "print('trusted ok')"],
            },
        )
        wf3 = await client3.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "ac61-wf"},
            json={
                "projectId": proj3["id"],
                "definition": {
                    "name": "trusted-host-gate",
                    "tasks": [
                        {
                            "logicalKey": "impl",
                            "title": "Impl",
                            "objective": "Run trusted gate",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope", "host-check"],
                        }
                    ],
                },
            },
        )
        run3 = await client3.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "ac61-run"},
            json={
                "projectId": proj3["id"],
                "workflowDefinitionId": wf3.json()["workflow"]["id"],
                "goalRequest": "Run opt-in trusted host gate",
                "autoStart": True,
            },
        )
        run3_id = str(run3.json()["run"]["id"])
        await _wait_for_run_status(client3, run3_id, {RunStatus.AWAITING_ACCEPTANCE.value})
        gates3 = (await client3.get(f"/api/v1/gates?runId={run3_id}")).json()["gateRuns"]
        host_g = next(g for g in gates3 if g["gateId"] == "host-check")
        assert host_g["result"] == GateResult.PASS.value
        assert host_g["executor"] == GateExecutorKind.TRUSTED_HOST.value
        audits = await ctx3.audit.list_entries()
        assert any(a.action == "gate.exec.trusted_host" for a in audits)


# Verify AC-26 ReviewerService findings/UNKNOWN/STALE, AC-14/15/45 IntegrationService, AC-62/31.
async def test_ac26_ac14_ac15_ac45_ac62_ac31_reviewer_integration_and_recovery(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    data_dir = tmp_path / "data"
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(approval_required=True),
            FakeTurnScript(approval_required=True),
        ]
    )
    # 1st review: CRITICAL finding -> FAIL (blocks accept); 2nd: invalid JSON -> UNKNOWN; 3rd: PASS.
    adapter.enqueue_review_script(
        FakeTurnScript(
            structured_output={
                "summary": "Critical issue found",
                "findings": [
                    {
                        "id": "C1",
                        "severity": "CRITICAL",
                        "file": "src/a.py",
                        "line": 1,
                        "description": "Missing guard",
                    }
                ],
            }
        )
    )
    adapter.enqueue_review_script(FakeTurnScript(structured_output="not-json-at-all"))
    adapter.enqueue_review_script(
        FakeTurnScript(structured_output={"summary": "Looks clean", "findings": []})
    )

    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=data_dir,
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="integ")

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "int-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "two-step-int",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "part_a",
                            "title": "Part A",
                            "objective": "Create src/a.py",
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["src/**"]},
                            "gates": ["scope"],
                        },
                        {
                            "logicalKey": "part_b",
                            "title": "Part B",
                            "objective": "Create src/b.py",
                            "dependsOn": [{"taskId": "part_a", "condition": "accepted"}],
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["src/**"]},
                            "gates": ["scope"],
                        },
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "int-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Integrate A then B",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}

        # Approve part_a after writing src/a.py.
        apr_a = await _wait_for_pending_approval(client)
        att_a = (await ctx.tasks.list_attempts_for_task(tasks["part_a"].id))[0]
        assert att_a.workspace_id is not None
        ws_a = await ctx.tasks.get_workspace(att_a.workspace_id)
        assert ws_a is not None
        (Path(ws_a.canonical_path) / "src" / "a.py").write_text("A = 1\n", encoding="utf-8")
        await client.post(
            f"/api/v1/approvals/{apr_a['id']}/decision",
            headers={"Idempotency-Key": "int-dec-a"},
            json={"decision": "allow_once", "reason": "ok"},
        )
        # AC-62: BALANCED auto-accepts part_a -> COMPLETED, unlocking part_b.
        await _wait_for_task_status(client, tasks["part_a"].id, {TaskStatus.COMPLETED.value})

        apr_b = await _wait_for_pending_approval(client)
        att_b = (await ctx.tasks.list_attempts_for_task(tasks["part_b"].id))[0]
        assert att_b.workspace_id is not None
        ws_b = await ctx.tasks.get_workspace(att_b.workspace_id)
        assert ws_b is not None
        (Path(ws_b.canonical_path) / "src" / "b.py").write_text("B = 2\n", encoding="utf-8")
        await client.post(
            f"/api/v1/approvals/{apr_b['id']}/decision",
            headers={"Idempotency-Key": "int-dec-b"},
            json={"decision": "allow_once", "reason": "ok"},
        )
        await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})

        # Build #1 -> CRITICAL finding blocks accept.
        b1 = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "int-b1"},
            json={},
        )
        assert b1.status_code == 200
        cand1_sha = b1.json()["candidate"]["candidateSha"]
        assert b1.json()["findings"][0]["severity"] == "CRITICAL"
        acc_blocked = await client.post(
            f"/api/v1/runs/{run_id}/candidate/accept",
            headers={"Idempotency-Key": "int-acc-fail1"},
            json={"expectedCandidateSha": cand1_sha, "reason": "try accept"},
        )
        assert acc_blocked.status_code == 409

        # Build #2 -> invalid reviewer JSON -> UNKNOWN gate blocks accept & marks prior STALE.
        b2 = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "int-b2"},
            json={},
        )
        assert b2.status_code == 200
        cand2_sha = b2.json()["candidate"]["candidateSha"]
        all_run_gates = (await client.get(f"/api/v1/gates?runId={run_id}")).json()["gateRuns"]
        stale_reviews = [
            g for g in all_run_gates if g["gateType"] == "independent_review" and g["stale"]
        ]
        assert len(stale_reviews) >= 1
        acc_unk = await client.post(
            f"/api/v1/runs/{run_id}/candidate/accept",
            headers={"Idempotency-Key": "int-acc-fail2"},
            json={"expectedCandidateSha": cand2_sha, "reason": "try accept unknown"},
        )
        assert acc_unk.status_code == 409

        # Build #3 -> clean review PASS -> export-patch, accept (no push/apply yet), then apply!
        b3 = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "int-b3"},
            json={},
        )
        assert b3.status_code == 200
        cand3_sha = str(b3.json()["candidate"]["candidateSha"])

        patch_resp = await client.post(
            f"/api/v1/runs/{run_id}/candidate/export-patch",
            headers={"Idempotency-Key": "int-patch"},
            json={"reason": "Save patch"},
        )
        assert patch_resp.status_code == 200
        assert "src/a.py" in patch_resp.json()["patchText"]

        acc_ok = await client.post(
            f"/api/v1/runs/{run_id}/candidate/accept",
            headers={"Idempotency-Key": "int-acc-ok"},
            json={"expectedCandidateSha": cand3_sha, "reason": "Approved"},
        )
        assert acc_ok.status_code == 200
        assert acc_ok.json()["candidate"]["status"] == IntegrationCandidateStatus.ACCEPTED.value
        assert (await client.get(f"/api/v1/runs/{run_id}")).json()["run"]["status"] == (
            RunStatus.COMPLETED.value
        )
        # AC-45: accept does NOT modify target branch HEAD.
        cur_main = subprocess.run(
            ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        assert cur_main == base_sha

        # AC-15: apply rejects dirty target with 409 TARGET_DIVERGED, then clean apply succeeds.
        dirty = repo_path / "dirty.txt"
        dirty.write_text("dirty\n", encoding="utf-8")
        app_dirty = await client.post(
            f"/api/v1/runs/{run_id}/candidate/apply",
            headers={"Idempotency-Key": "int-app-dirty"},
            json={"expectedTargetSha": base_sha, "reason": "Apply"},
        )
        assert app_dirty.status_code == 409
        assert app_dirty.json()["error"]["code"] == "TARGET_DIVERGED"
        dirty.unlink()

        app_ok = await client.post(
            f"/api/v1/runs/{run_id}/candidate/apply",
            headers={"Idempotency-Key": "int-app-ok"},
            json={"expectedTargetSha": base_sha, "reason": "Apply cleanly"},
        )
        assert app_ok.status_code == 200
        assert app_ok.json()["candidate"]["status"] == IntegrationCandidateStatus.APPLIED.value
        assert (repo_path / "src" / "a.py").read_text(encoding="utf-8") == "A = 1\n"

        # AC-15: cleanup preview + dirty protection on ws_a.
        (Path(ws_a.canonical_path) / "scratch.txt").write_text("dirty\n", encoding="utf-8")
        prev = await client.post(
            f"/api/v1/workspaces/{ws_a.id}/cleanup",
            json={"preview": True, "deleteBranch": True},
        )
        assert prev.status_code == 200 and prev.json()["requiresForceConfirm"] is True
        blocked_clean = await client.post(
            f"/api/v1/workspaces/{ws_a.id}/cleanup",
            headers={"Idempotency-Key": "int-clean-block"},
            json={"preview": False, "confirmDirty": False, "reason": "Clean"},
        )
        assert blocked_clean.status_code == 403

        # AC-31: external modification on idle ws_b triggers QUARANTINED on app restart!
        (Path(ws_b.canonical_path) / "src" / "b.py").write_text("TAMPERED\n", encoding="utf-8")

    # Restart against same data_dir and verify AC-31 quarantines tampered idle workspace.
    pairing_restart: list[str] = []
    app_restart = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=data_dir,
        pairing_url_callback=pairing_restart.append,
    )
    async with (
        app_restart.router.lifespan_context(app_restart),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app_restart),
            base_url="http://127.0.0.1:8765",
        ) as client_r,
    ):
        await _pair_client(client_r, pairing_restart)
        workspaces = (await client_r.get("/api/v1/workspaces")).json()["workspaces"]
        by_id = {w["id"]: w for w in workspaces}
        assert by_id[ws_b.id]["state"] == WorkspaceState.QUARANTINED.value


# Verify AC-14 INTEGRATION_CONFLICT and AC-62 STRICT vs BALANCED workflow acceptance behavior.
async def test_ac14_integration_conflict_and_ac62_strict_profile(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(approval_required=True),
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
        proj = await _create_trusted_project(
            client, repo_path, key_prefix="strict-conf", approval_profile=ApprovalProfile.STRICT
        )
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "sc-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "conflict-strict",
                    "policy": {"approvalProfile": "strict", "allowScopeOverlapOverride": True},
                    "tasks": [
                        {
                            "logicalKey": "c1",
                            "title": "Edit 1",
                            "objective": "Edit main.py to 1",
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["src/**"]},
                            "gates": ["scope"],
                        },
                        {
                            "logicalKey": "c2",
                            "title": "Edit 2",
                            "objective": "Edit main.py to 2",
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["src/**"]},
                            "gates": ["scope"],
                        },
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "sc-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Verify STRICT hold and INTEGRATION_CONFLICT",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}

        # Complete both conflicting tasks under STRICT (both pause at AWAITING_ACCEPTANCE).
        for idx, key in enumerate(("c1", "c2"), start=1):
            await _wait_for_task_status(client, tasks[key].id, {TaskStatus.RUNNING.value})
            att = (await ctx.tasks.list_attempts_for_task(tasks[key].id))[0]
            assert att.workspace_id is not None
            ws = await ctx.tasks.get_workspace(att.workspace_id)
            assert ws is not None
            binding = await ctx.runtime_repo.get_active_binding_for_attempt(att.id)
            assert binding is not None
            apr = await _wait_for_pending_approval(client, thread_id=binding.thread_id)
            (Path(ws.canonical_path) / "src" / "main.py").write_text(
                f"print('conflict-{idx}')\n", encoding="utf-8"
            )
            await client.post(
                f"/api/v1/approvals/{apr['id']}/decision",
                headers={"Idempotency-Key": f"sc-apr-{idx}"},
                json={"decision": "allow_once", "reason": "ok"},
            )
            await _wait_for_task_status(
                client, tasks[key].id, {TaskStatus.AWAITING_ACCEPTANCE.value}
            )
            cur_t = (await client.get(f"/api/v1/tasks/{tasks[key].id}")).json()
            acc_t = await client.post(
                f"/api/v1/tasks/{tasks[key].id}/actions",
                headers={"Idempotency-Key": f"sc-acc-{idx}", "If-Match": str(cur_t["version"])},
                json={"action": "accept"},
            )
            assert acc_t.status_code == 200

        build_conf = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "sc-build"},
            json={},
        )
        assert build_conf.status_code == 409
        assert build_conf.json()["error"]["code"] == "INTEGRATION_CONFLICT"
        cand_detail = (await client.get(f"/api/v1/runs/{run_id}/candidate")).json()
        assert cand_detail["candidate"]["status"] == IntegrationCandidateStatus.CONFLICT.value
        assert any(c["path"] == "src/main.py" for c in cand_detail["candidate"]["conflictDetails"])
