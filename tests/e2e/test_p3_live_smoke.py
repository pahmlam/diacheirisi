"""Manual on-demand Phase 3 live smoke test for §24.1 against real Codex App Server."""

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
    IntegrationCandidateStatus,
    IntegrationSnapshotState,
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


# Create a tiny disposable Git repository with db/.gitkeep and src/app.py.
def _init_disposable_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi P3 Live Smoke"),
        ("config", "user.email", "p3smoke@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "README.md").write_text("# P3 Live Smoke Fixture\n", encoding="utf-8")
    (repo_path / "db").mkdir()
    (repo_path / "db" / ".gitkeep").write_text("", encoding="utf-8")
    (repo_path / "src").mkdir()
    (repo_path / "src" / "app.py").write_text("APP_NAME = 'auth'\n", encoding="utf-8")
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
    timeout: float = 180.0,
) -> dict[str, object]:
    handled: set[str] = set()
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        apr_resp = await client.get("/api/v1/approvals?state=PENDING")
        assert apr_resp.status_code == 200
        for apr in apr_resp.json()["approvals"]:
            apr_id = str(apr["id"])
            if apr_id in handled:
                continue
            handled.add(apr_id)
            dec = await client.post(
                f"/api/v1/approvals/{apr_id}/decision",
                headers={"Idempotency-Key": f"p3live-apr-{apr_id}"},
                json={"decision": "allow_once", "reason": "P3 live smoke allow-once"},
            )
            assert dec.status_code == 200

        run_resp = await client.get(f"/api/v1/runs/{run_id}")
        assert run_resp.status_code == 200
        detail = cast("dict[str, object]", run_resp.json())
        status = str(cast("dict[str, object]", detail["run"])["status"])
        if status == RunStatus.AWAITING_ACCEPTANCE.value:
            return detail
        if status in {RunStatus.FAILED.value, RunStatus.CANCELLED.value}:
            raise AssertionError(
                f"Live smoke run ended unexpectedly with status={status}: {detail}"
            )
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError(f"Timed out waiting for live smoke run {run_id}; status={status}")
        await asyncio.sleep(0.25)


# Verify low-quota live §24.1 flow: Planner -> approve -> DB + Backend [code] -> candidate.
@pytest.mark.live_smoke
async def test_p3_live_smoke_scenario_24_1_planner_snapshot_and_candidate(tmp_path: Path) -> None:
    codex_bin = os.environ.get("DIACHEIRISI_CODEX_BIN", "/home/pahmlam/.local/bin/codex")
    repo_path = tmp_path / "live_p3_repo"
    base_sha = _init_disposable_repo(repo_path)

    adapter = _LowEffortStdioCodexAdapter(binary=codex_bin, request_timeout_seconds=60.0)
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
            timeout=90.0,
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)

        reg = await client.post(
            "/api/v1/projects",
            headers={"Idempotency-Key": "p3live-reg"},
            json={"path": str(repo_path), "approvalProfile": ApprovalProfile.BALANCED.value},
        )
        assert reg.status_code == 201
        proj = cast("dict[str, object]", reg.json()["project"])
        trust = await client.post(
            f"/api/v1/projects/{proj['id']}/trust",
            headers={"Idempotency-Key": "p3live-trust", "If-Match": str(proj["revision"])},
            json={"trustStatus": TrustStatus.TRUSTED.value, "reason": "P3 live smoke repo"},
        )
        assert trust.status_code == 200

        draft = await client.post(
            "/api/v1/runs/draft",
            headers={"Idempotency-Key": "p3live-draft"},
            json={
                "projectId": proj["id"],
                "templateCategory": "feature",
                "goalRequest": (
                    "Create a tiny 2-task workflow using ONLY gate 'scope' (no other gates) "
                    "and budget maxAttempts=1, maxTurnsPerAttempt=1, maxWallTimeSeconds=120: "
                    "1) logicalKey='database' isolated-write writePaths=['db/auth.sql'] creating "
                    "db/auth.sql with one SQL CREATE TABLE users line; "
                    "2) logicalKey='backend' dependsOn database with condition='code', "
                    "isolated-write writePaths=['src/auth.py'] creating src/auth.py with one "
                    "login() function."
                ),
            },
        )
        assert draft.status_code == 201
        run_id = str(draft.json()["run"]["id"])

        gen = await client.post(
            f"/api/v1/runs/{run_id}/plan/generate",
            headers={"Idempotency-Key": "p3live-gen"},
            json={"templateCategory": "feature"},
        )
        assert gen.status_code == 200
        rev = gen.json()["revision"]
        assert rev["validation"]["valid"] is True, f"Live planner validation failed: {rev}"

        approve = await client.post(
            f"/api/v1/runs/{run_id}/approve-plan",
            headers={"Idempotency-Key": "p3live-apr"},
            json={"expectedRevision": rev["revision"], "expectedHash": rev["planHash"]},
        )
        assert approve.status_code == 200

        detail = await _wait_for_run_and_handle_approvals(client, run_id)
        for task_item in cast("list[dict[str, object]]", detail["tasks"]):
            assert task_item["status"] == TaskStatus.COMPLETED.value

        snaps = (await client.get(f"/api/v1/runs/{run_id}/snapshots")).json()["snapshots"]
        if any(
            dep.get("condition") == "code"
            for t in cast("list[dict[str, object]]", detail["tasks"])
            for dep in cast("list[dict[str, object]]", t.get("dependsOn", []))
        ):
            assert len(snaps) >= 1
            ready_snap = next(
                s for s in snaps if s["state"] == IntegrationSnapshotState.READY.value
            )
            tasks_map = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
            if "backend" in tasks_map:
                att = (await ctx.tasks.list_attempts_for_task(tasks_map["backend"].id))[0]
                assert att.base_sha == ready_snap["snapshotSha"]

        build_resp = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "p3live-build"},
            json={},
        )
        assert build_resp.status_code == 200
        cand = build_resp.json()["candidate"]
        assert cand["status"] == IntegrationCandidateStatus.READY.value
        assert cand["baseSha"] == base_sha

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
