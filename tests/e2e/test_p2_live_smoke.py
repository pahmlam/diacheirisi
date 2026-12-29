"""Manual on-demand Phase 2 live smoke test against real Codex App Server (`codex 0.180.0`)."""

from __future__ import annotations

import asyncio
import os
import subprocess
from pathlib import Path
from typing import cast

import httpx
import pytest

from diacheirisi.codex_adapter.protocol import ThreadRef, TurnInput, TurnRef
from diacheirisi.codex_adapter.stdio_adapter import StdioCodexAdapter
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    GateExecutorKind,
    GateResult,
    GateType,
    IntegrationCandidateStatus,
    RunStatus,
    TaskStatus,
    TrustStatus,
)
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext


class _LowEffortStdioCodexAdapter(StdioCodexAdapter):
    """StdioCodexAdapter wrapper forcing effort='low' for low-quota live smoke runs."""

    # Enforce effort='low' on every turn when caller leaves effort unspecified.
    async def start_turn(self, ref: ThreadRef, turn_input: TurnInput) -> TurnRef:
        low_input = (
            turn_input
            if turn_input.effort is not None
            else turn_input.model_copy(update={"effort": "low"})
        )
        return await super().start_turn(ref, low_input)


# Create a tiny disposable Git repository with src/hello.py and clean initial commit.
def _init_disposable_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi Live Smoke"),
        ("config", "user.email", "smoke@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "README.md").write_text("# P2 Live Fixture\n", encoding="utf-8")
    (repo_path / "src").mkdir()
    (repo_path / "src" / "hello.py").write_text(
        "def greet() -> str:\n    return 'hi'\n", encoding="utf-8"
    )
    (repo_path / "docs").mkdir()
    (repo_path / "docs" / ".gitkeep").write_text("", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "initial fixture"],
        check=True,
        capture_output=True,
    )
    return subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


# Exchange pairing bootstrap token for session cookie on AsyncClient.
async def _pair_client(client: httpx.AsyncClient, pairing_urls: list[str]) -> None:
    raw_token = pairing_urls[-1].split("#token=", 1)[1]
    resp = await client.post("/api/v1/auth/pair", json={"token": raw_token})
    assert resp.status_code == 200


# Wait for run to reach AWAITING_ACCEPTANCE while auto-allowing sandboxed task approvals.
async def _wait_for_run_and_handle_approvals(
    client: httpx.AsyncClient,
    run_id: str,
    *,
    timeout: float = 150.0,
) -> dict[str, object]:
    handled_approvals: set[str] = set()
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        apr_resp = await client.get("/api/v1/approvals?state=PENDING")
        assert apr_resp.status_code == 200
        for apr in apr_resp.json()["approvals"]:
            apr_id = str(apr["id"])
            if apr_id in handled_approvals:
                continue
            handled_approvals.add(apr_id)
            dec = await client.post(
                f"/api/v1/approvals/{apr_id}/decision",
                headers={"Idempotency-Key": f"live-apr-{apr_id}"},
                json={"decision": "allow_once", "reason": "Live smoke allow-once"},
            )
            assert dec.status_code == 200

        run_resp = await client.get(f"/api/v1/runs/{run_id}")
        assert run_resp.status_code == 200
        detail = cast("dict[str, object]", run_resp.json())
        run_obj = cast("dict[str, object]", detail["run"])
        status = str(run_obj["status"])
        if status == RunStatus.AWAITING_ACCEPTANCE.value:
            return detail
        if status in {RunStatus.FAILED.value, RunStatus.CANCELLED.value}:
            raise AssertionError(
                f"Live smoke run ended unexpectedly with status={status}: {detail}"
            )
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError(f"Timed out waiting for live smoke run {run_id}; status={status}")
        await asyncio.sleep(0.25)


# Verify 3-task DAG (analyze -> docs_a || docs_b), integration candidate, gates, and review package.
@pytest.mark.live_smoke
async def test_p2_live_smoke_three_task_dag_and_review_package(tmp_path: Path) -> None:
    codex_bin = os.environ.get("DIACHEIRISI_CODEX_BIN", "/home/pahmlam/.local/bin/codex")
    repo_path = tmp_path / "live_p2_repo"
    base_sha = _init_disposable_repo(repo_path)

    adapter = _LowEffortStdioCodexAdapter(binary=codex_bin, request_timeout_seconds=45.0)
    pairing_urls: list[str] = []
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
            timeout=60.0,
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)

        reg = await client.post(
            "/api/v1/projects",
            headers={"Idempotency-Key": "p2live-reg"},
            json={
                "path": str(repo_path),
                "approvalProfile": ApprovalProfile.BALANCED.value,
            },
        )
        assert reg.status_code == 201
        proj = cast("dict[str, object]", reg.json()["project"])
        trust = await client.post(
            f"/api/v1/projects/{proj['id']}/trust",
            headers={"Idempotency-Key": "p2live-trust", "If-Match": str(proj["revision"])},
            json={"trustStatus": TrustStatus.TRUSTED.value, "reason": "Live smoke repo"},
        )
        assert trust.status_code == 200

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "p2live-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "p2-live-smoke-dag",
                    "policy": {
                        "maxActiveTasks": 2,
                        "approvalProfile": ApprovalProfile.BALANCED.value,
                    },
                    "tasks": [
                        {
                            "logicalKey": "analyze",
                            "title": "Analyze fixture",
                            "type": "analysis",
                            "objective": (
                                "Read src/hello.py and reply with one short sentence. "
                                "Do not edit any files."
                            ),
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                            "budget": {
                                "maxAttempts": 1,
                                "maxTurnsPerAttempt": 1,
                                "maxWallTimeSeconds": 120,
                            },
                        },
                        {
                            "logicalKey": "docs_a",
                            "title": "Write docs A",
                            "type": "documentation",
                            "dependsOn": [{"taskId": "analyze", "condition": "accepted"}],
                            "objective": (
                                "Create docs/a.md containing '# Docs A' (no tests needed) "
                                "and reply OK."
                            ),
                            "scope": {
                                "workspaceMode": "isolated-write",
                                "writePaths": ["docs/a.md"],
                            },
                            "gates": ["scope"],
                            "budget": {
                                "maxAttempts": 1,
                                "maxTurnsPerAttempt": 1,
                                "maxWallTimeSeconds": 120,
                            },
                        },
                        {
                            "logicalKey": "docs_b",
                            "title": "Write docs B",
                            "type": "documentation",
                            "dependsOn": [{"taskId": "analyze", "condition": "accepted"}],
                            "objective": (
                                "Create docs/b.md containing '# Docs B' (no tests needed) "
                                "and reply OK."
                            ),
                            "scope": {
                                "workspaceMode": "isolated-write",
                                "writePaths": ["docs/b.md"],
                            },
                            "gates": ["scope"],
                            "budget": {
                                "maxAttempts": 1,
                                "maxTurnsPerAttempt": 1,
                                "maxWallTimeSeconds": 120,
                            },
                        },
                    ],
                },
            },
        )
        assert wf.status_code == 201
        wf_id = str(wf.json()["workflow"]["id"])

        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "p2live-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf_id,
                "goalRequest": "Run 3-task live DAG and review candidate",
                "autoStart": True,
            },
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])

        detail = await _wait_for_run_and_handle_approvals(client, run_id)
        tasks_list = cast("list[dict[str, object]]", detail["tasks"])
        assert len(tasks_list) == 3
        for task_item in tasks_list:
            assert task_item["status"] == TaskStatus.COMPLETED.value

        # Verify parallel docs_a and docs_b executed on distinct Codex threads (AC-04).
        tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        att_a = (await ctx.tasks.list_attempts_for_task(tasks["docs_a"].id))[0]
        att_b = (await ctx.tasks.list_attempts_for_task(tasks["docs_b"].id))[0]
        turns_a = await ctx.runtime_repo.list_turns_for_attempt(att_a.id)
        turns_b = await ctx.runtime_repo.list_turns_for_attempt(att_b.id)
        assert turns_a[0].thread_id != turns_b[0].thread_id

        # Build integration candidate and verify gates + review package.
        build_resp = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "p2live-build"},
            json={},
        )
        assert build_resp.status_code == 200
        cand_detail = build_resp.json()
        candidate = cand_detail["candidate"]
        assert candidate["status"] == IntegrationCandidateStatus.READY.value
        assert candidate["baseSha"] == base_sha

        review_pkg = cast("dict[str, object]", candidate["reviewPackage"])
        assert "goal" in review_pkg
        assert "baseSha" in review_pkg
        assert "candidateSha" in review_pkg
        assert "integrationBranch" in review_pkg
        assert "targetRef" in review_pkg
        assert "diffSummary" in review_pkg
        assert review_pkg.get("tasksCount") == 3
        assert review_pkg.get("completedCount") == 3

        gate_runs = cand_detail["gateRuns"]
        merge_gates = [g for g in gate_runs if g["gateType"] == GateType.MERGEABILITY.value]
        review_gates = [g for g in gate_runs if g["gateType"] == GateType.INDEPENDENT_REVIEW.value]
        assert any(g["result"] == GateResult.PASS.value for g in merge_gates)
        assert len(review_gates) >= 1
        assert review_gates[0]["executor"] == GateExecutorKind.REVIEWER_THREAD.value
        assert review_gates[0]["result"] in {
            GateResult.PASS.value,
            GateResult.FAIL.value,
        }, f"Unexpected review gate outcome: {review_gates[0]}"

        # Original main repo remains completely clean and at base_sha (AC-11 / AC-45).
        assert (
            subprocess.run(
                ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout.strip()
            == base_sha
        )
        assert (
            subprocess.run(
                ["git", "-C", str(repo_path), "status", "--porcelain"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout.strip()
            == ""
        )
