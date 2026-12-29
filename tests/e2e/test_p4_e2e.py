"""End-to-end tests for Phase 4 scenarios §24.2, §24.6, §24.7, and Playwright UI flows."""

from __future__ import annotations

import asyncio
import contextlib
import json
import re
import socket
import subprocess
import threading
import time
from collections.abc import Generator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import httpx
import pytest
import uvicorn
from playwright.async_api import async_playwright

from diacheirisi.codex_adapter._fake_scenarios import (
    FakeScenarioConfig,
    FakeTurnScript,
    FakeUsageStep,
)
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import (
    RateLimitSnapshot,
    RateLimitWindow,
    ThreadRef,
    ThreadSnapshot,
    TurnSummary,
)
from diacheirisi.core.detectors import CommandFailureFact
from diacheirisi.schemas.config import (
    DiacheirisiConfig,
    MonitoringConfig,
    MultiAgentConfig,
    RuntimeConfig,
    ServerConfig,
)
from diacheirisi.schemas.domain import TaskContract
from diacheirisi.schemas.enums import (
    AlertSeverity,
    ApprovalProfile,
    AttemptState,
    BlockingReason,
    DetectorKey,
    ExternalSessionOrigin,
    RunStatus,
    SessionCompleteness,
    SupervisorRecommendationType,
    TaskStatus,
    TrustStatus,
    TurnKind,
    TurnStatus,
    UsageScopeKind,
    UsageSource,
    UsageStatus,
)
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.schemas.supervisor import (
    SupervisorProposalSchema,
    SupervisorRecommendationDetail,
)
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext


# Allocate an unused ephemeral loopback port on 127.0.0.1.
def _free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        addr = sock.getsockname()
        return int(addr[1])


# Initialize a disposable Git repo for Phase 4 E2E tests.
def _init_git_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi P4 E2E"),
        ("config", "user.email", "p4e2e@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "src").mkdir()
    (repo_path / "src" / "main.py").write_text("print('p4-e2e')\n", encoding="utf-8")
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


# Exchange pairing token for session cookie on AsyncClient.
async def _pair_client(client: httpx.AsyncClient, pairing_urls: list[str]) -> None:
    raw_token = pairing_urls[-1].split("#token=", 1)[1]
    resp = await client.post("/api/v1/auth/pair", json={"token": raw_token})
    assert resp.status_code == 200


# Register and trust a project via HTTP API.
async def _create_trusted_project(
    client: httpx.AsyncClient,
    repo_path: Path,
    *,
    key_prefix: str,
) -> dict[str, object]:
    reg = await client.post(
        "/api/v1/projects",
        headers={"Idempotency-Key": f"{key_prefix}-reg"},
        json={"path": str(repo_path), "approvalProfile": ApprovalProfile.BALANCED.value},
    )
    assert reg.status_code == 201
    proj = cast("dict[str, object]", reg.json()["project"])
    trust = await client.post(
        f"/api/v1/projects/{proj['id']}/trust",
        headers={"Idempotency-Key": f"{key_prefix}-trust", "If-Match": str(proj["revision"])},
        json={"trustStatus": TrustStatus.TRUSTED.value, "reason": "P4 E2E repo"},
    )
    assert trust.status_code == 200
    return cast("dict[str, object]", trust.json()["project"])


@dataclass
class _LiveServerHandle:
    """Running uvicorn server handle for Playwright Phase 4 E2E tests."""

    base_url: str
    pairing_url: str
    server: uvicorn.Server
    thread: threading.Thread
    ctx: AppContext


# Start FastAPI + built SPA app on an ephemeral loopback port for Playwright tests.
@contextlib.contextmanager
def _running_server(
    tmp_path: Path,
    adapter: FakeReplayAdapter,
    *,
    config: DiacheirisiConfig | None = None,
) -> Generator[_LiveServerHandle]:
    port = _free_loopback_port()
    pairing_urls: list[str] = []
    base_cfg = config if config is not None else DiacheirisiConfig()
    cfg = base_cfg.model_copy(update={"server": ServerConfig(host="127.0.0.1", port=port)})
    app = create_app(
        cfg,
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )
    uv_cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(uv_cfg)
    thread = threading.Thread(target=server.run, name="diacheirisi-p4-e2e-uv", daemon=True)
    thread.start()

    base_url = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + 15.0
    try:
        while time.monotonic() < deadline:
            if server.started and pairing_urls:
                try:
                    resp = httpx.get(f"{base_url}/api/v1/health", timeout=1.0)
                    if resp.status_code == 200:
                        break
                except httpx.HTTPError:
                    pass
            time.sleep(0.05)
        else:
            raise TimeoutError("Timed out waiting for uvicorn P4 E2E server startup")
        ctx = cast("AppContext", app.state.ctx)
        yield _LiveServerHandle(
            base_url=base_url,
            pairing_url=pairing_urls[0],
            server=server,
            thread=thread,
            ctx=ctx,
        )
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)


# Verify §24.2 E2E: repeated failure -> alert (no auto-kill) -> Supervisor steer -> gate pass.
@pytest.mark.e2e
async def test_p4_e2e_scenario_24_2_repeated_failure_supervisor_steer_and_gate(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(
                usage_steps=(
                    FakeUsageStep(input_tokens=600, cached_input_tokens=300, output_tokens=40),
                ),
                approval_required=True,
            ),
        ],
    )
    cfg = DiacheirisiConfig(
        monitoring=MonitoringConfig(
            supervisor_enabled=True,
            repeated_failure_count=3,
            repeated_failure_window_seconds=600,
        )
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="s242")

        task = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "s242-task"},
                json={"title": "Fix auth tests", "objective": "Run pytest and fix fixture"},
            )
        ).json()
        disp = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "s242-disp", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code == 200

        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            if (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]:
                break
            await asyncio.sleep(0.02)

        att = await ctx.tasks.get_active_attempt_for_task(str(task["id"]))
        assert att is not None and att.state is AttemptState.ACTIVE
        turns = await ctx.runtime_repo.list_turns_for_attempt(att.id)
        active_turn_id = turns[-1].codex_turn_id or turns[-1].id

        # 1. Record 3 repeated failures on identical SHA -> opens WARNING alert without auto-kill.
        now_ms = int(datetime.now(UTC).timestamp() * 1000)
        for idx in range(3):
            ctx.alert_service.record_command_failure(
                CommandFailureFact(
                    target_ref=att.id,
                    command="pytest tests/test_auth.py",
                    error_signature="AssertionError: expected 200",
                    occurred_at_ms=now_ms - idx * 5000,
                    candidate_sha="a" * 40,
                    project_id=str(proj["id"]),
                    run_id=str(task["runId"]),
                    task_id=str(task["id"]),
                    attempt_id=att.id,
                    evidence_refs=(f"evt_fail_{idx}",),
                )
            )
        # Enqueue supervisor proposal before evaluate_now triggers non-blocking assessment.
        sup_prop = SupervisorProposalSchema(
            anomaly_id="pending",
            assessment="Worker repeated the same pytest failure 3 times on unchanged diff.",
            confidence="high",
            evidence_refs=("evt_fail_0",),
            recommendation=SupervisorRecommendationDetail(
                type=SupervisorRecommendationType.PROPOSE_STEER,
                target_attempt_id=att.id,
                expected_turn_id=active_turn_id,
                task_id=str(task["id"]),
                instruction="Inspect fixture token expiry before re-running pytest.",
                reason="Repeated identical failure on same SHA",
            ),
        )
        adapter.enqueue_supervisor_script(
            FakeTurnScript(
                structured_output=sup_prop,
                usage_steps=(
                    FakeUsageStep(input_tokens=200, cached_input_tokens=100, output_tokens=25),
                ),
            )
        )
        alerts = await ctx.alert_service.evaluate_now()
        assert len(alerts) == 1
        assert alerts[0].detector_key is DetectorKey.REPEATED_FAILURE
        assert alerts[0].severity is AlertSeverity.WARNING
        # Active turn must NOT be auto-killed (AC-23).
        att_still_live = await ctx.tasks.get_attempt(att.id)
        assert att_still_live is not None and att_still_live.state is AttemptState.ACTIVE

        # Wait for non-blocking supervisor recommendation to land.
        deadline = asyncio.get_running_loop().time() + 5.0
        recs: list[dict[str, object]] = []
        while asyncio.get_running_loop().time() < deadline:
            recs = (await client.get(f"/api/v1/recommendations?alertId={alerts[0].id}")).json()[
                "recommendations"
            ]
            if recs:
                break
            await asyncio.sleep(0.02)
        assert len(recs) == 1
        rec_id = str(recs[0]["id"])

        # 2. Approve recommendation -> routes through normal steer_attempt control.
        apr_rec = await client.post(
            f"/api/v1/recommendations/{rec_id}/approve",
            headers={"Idempotency-Key": "s242-apr-rec"},
            json={"reason": "Guide worker"},
        )
        assert apr_rec.status_code == 200
        assert apr_rec.json()["executedAction"] == "attempt.steer"
        assert len(adapter.steered_inputs) == 1

        # 3. Allow pending approval -> turn finishes -> scope gate passes -> accept task.
        pending_aprs = (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]
        await client.post(
            f"/api/v1/approvals/{pending_aprs[0]['id']}/decision",
            headers={"Idempotency-Key": "s242-allow"},
            json={"decision": "allow_once", "reason": "Allow turn completion"},
        )
        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            t_cur = (await client.get(f"/api/v1/tasks/{task['id']}")).json()
            if t_cur["status"] == TaskStatus.VALIDATING.value:
                break
            await asyncio.sleep(0.02)
        t_cur = (await client.get(f"/api/v1/tasks/{task['id']}")).json()
        assert t_cur["status"] == TaskStatus.VALIDATING.value

        # Steer after turn ended returns 409 TURN_NOT_ACTIVE without creating a new turn.
        late_steer = await client.post(
            f"/api/v1/attempts/{att.id}/steer",
            headers={"Idempotency-Key": "s242-late-steer"},
            json={"expectedTurnId": active_turn_id, "prompt": "Too late"},
        )
        assert late_steer.status_code == 409
        assert late_steer.json()["error"]["code"] == "TURN_NOT_ACTIVE"

        acc = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "s242-acc", "If-Match": str(t_cur["version"])},
            json={"action": "accept", "reason": "Passed gate"},
        )
        assert acc.status_code == 200
        assert acc.json()["status"] == TaskStatus.COMPLETED.value


# Verify §24.6 E2E: quota exhaustion blocks with QUOTA, observed CLI stays isolated, reset resumes.
@pytest.mark.e2e
async def test_p4_e2e_scenario_24_6_quota_exhaustion_observed_and_recovery(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    logs_root = tmp_path / "codex_sessions" / "2026" / "07" / "01"
    logs_root.mkdir(parents=True)
    (logs_root / "external.jsonl").write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "type": "session_meta",
                        "timestamp": "2026-07-01T09:00:00Z",
                        "payload": {"id": "ext_cli_246", "cwd": str(repo_path)},
                    }
                ),
                json.dumps(
                    {
                        "type": "event_msg",
                        "timestamp": "2026-07-01T09:00:05Z",
                        "payload": {
                            "type": "token_count",
                            "info": {
                                "total_token_usage": {
                                    "input_tokens": 50_000,
                                    "cached_input_tokens": 10_000,
                                    "output_tokens": 5_000,
                                    "total_tokens": 55_000,
                                }
                            },
                        },
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    class _DynamicQuotaAdapter(FakeReplayAdapter):
        def __init__(self) -> None:
            super().__init__(scripts=[FakeTurnScript(agent_text="Resumed after quota reset")])
            self.exhausted = True
            self.reset_at_ts = int((datetime.now(UTC) + timedelta(seconds=1)).timestamp())

        async def read_rate_limits(self) -> RateLimitSnapshot | None:
            if self.exhausted:
                return RateLimitSnapshot(
                    limit_id="codex",
                    ordinary_usage_allowed=False,
                    primary=RateLimitWindow(
                        used_percent=100,
                        window_duration_mins=300,
                        resets_at=self.reset_at_ts,
                    ),
                    observed_at=datetime.now(UTC),
                )
            return RateLimitSnapshot(
                limit_id="codex",
                ordinary_usage_allowed=True,
                primary=RateLimitWindow(
                    used_percent=12,
                    window_duration_mins=300,
                    resets_at=self.reset_at_ts + 18000,
                ),
                observed_at=datetime.now(UTC),
            )

    adapter = _DynamicQuotaAdapter()
    cfg = DiacheirisiConfig(
        runtime=RuntimeConfig(
            allow_observed_sessions=True,
            observed_logs_root=str(logs_root.parent.parent.parent),
        )
    )
    pairing_urls: list[str] = []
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="s246")

        # 1. Poll observed session -> external tokens never charged to managed budget ledgers.
        obs_poll = await client.post(
            "/api/v1/runtime/observed/poll",
            headers={"Idempotency-Key": "s246-obs"},
        )
        assert obs_poll.status_code == 200
        ext_sessions = (await client.get("/api/v1/sessions/external")).json()["sessions"]
        assert len(ext_sessions) == 1
        assert ext_sessions[0]["origin"] == ExternalSessionOrigin.OBSERVED.value
        assert ext_sessions[0]["includedInManagedQuota"] is False

        # 2. Create READY workflow run while quota is exhausted -> BlockingReason.QUOTA surfaced.
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "s246-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "quota-wf",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "t1",
                            "title": "Wait for quota",
                            "objective": "Run after reset",
                            "scope": {"workspaceMode": "read-only"},
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "s246-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test §24.6 quota blocking",
                "autoStart": True,
            },
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])
        run_detail = (await client.get(f"/api/v1/runs/{run_id}")).json()
        assert BlockingReason.QUOTA.value in run_detail["run"]["blockingReasons"]
        assert BlockingReason.QUOTA.value in run_detail["tasks"][0]["blockingReasons"]

        rt_status = (await client.get("/api/v1/runtime")).json()
        assert rt_status["ordinaryUsageAllowed"] is False
        assert rt_status["quotaResetAt"] is not None

        ledger = await ctx.budgets_repo.get_ledger("run", run_id, "tokens")
        assert ledger is None or ledger.consumed == 0

        # 3. Clear quota and verify wakeup timer / refresh admits READY task without estop.
        adapter.exhausted = False
        await ctx.runtime_service.refresh_rate_limits(force=True)
        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            detail = (await client.get(f"/api/v1/runs/{run_id}")).json()
            if detail["run"]["status"] in {
                RunStatus.AWAITING_ACCEPTANCE.value,
                RunStatus.COMPLETED.value,
            }:
                break
            await asyncio.sleep(0.02)
        final_detail = (await client.get(f"/api/v1/runs/{run_id}")).json()
        assert final_detail["run"]["status"] in {
            RunStatus.AWAITING_ACCEPTANCE.value,
            RunStatus.COMPLETED.value,
        }


# Verify §24.7 E2E: native/hybrid subagent tree (AC-05) and disjoint usage scope (AC-53).
@pytest.mark.e2e
async def test_p4_e2e_scenario_24_7_native_hybrid_subagent_tree_and_disjoint_usage(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(
        config=FakeScenarioConfig(disable_native_delegation=False),
        scripts=[
            FakeTurnScript(
                usage_steps=(
                    FakeUsageStep(input_tokens=1000, cached_input_tokens=400, output_tokens=100),
                ),
                subagent_items=(
                    {
                        "id": "itm_sub_1",
                        "type": "subAgentActivity",
                        "agentThreadId": "codex_native_child_1",
                        "agentPath": "root/explorer-sub",
                        "kind": "started",
                    },
                    {
                        "id": "itm_sub_2",
                        "type": "subAgentActivity",
                        "agentThreadId": "codex_native_child_1",
                        "agentPath": "root/explorer-sub",
                        "kind": "completed",
                        "includesDescendants": True,
                    },
                ),
                agent_text="Explorer synthesized findings.",
            ),
        ],
    )
    cfg = DiacheirisiConfig(
        multi_agent=MultiAgentConfig(
            default_mode="hybrid",
            native_delegation_default=True,
            max_native_concurrent_threads_per_session=2,
            max_native_depth=1,
        )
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="s247")

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "s247-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "native-explorer-wf",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "explorer",
                            "title": "Explorer",
                            "objective": "Explore repo with native subagent",
                            "scope": {"workspaceMode": "read-only"},
                            "nativeDelegation": {
                                "allowed": True,
                                "maxDepth": 1,
                                "maxConcurrentThreads": 2,
                            },
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "s247-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test §24.7 native hybrid",
                "autoStart": True,
            },
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])
        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            detail = (await client.get(f"/api/v1/runs/{run_id}")).json()
            if detail["run"]["status"] in {
                RunStatus.AWAITING_ACCEPTANCE.value,
                RunStatus.COMPLETED.value,
            }:
                break
            await asyncio.sleep(0.02)

        task = (await ctx.tasks.list_tasks(run_id=run_id))[0]
        attempts = await ctx.tasks.list_attempts_for_task(task.id)
        att_detail = (await client.get(f"/api/v1/attempts/{attempts[0].id}")).json()
        parent_thread_id = str(att_detail["threadId"])

        tree = await client.get(f"/api/v1/threads/{parent_thread_id}/tree")
        assert tree.status_code == 200
        tree_json = tree.json()
        assert tree_json["usageScope"] == UsageScopeKind.INCLUDES_DESCENDANTS.value
        assert tree_json["unobservedDelegatedWork"] is False
        assert len(tree_json["root"]["children"]) == 1
        assert tree_json["root"]["children"][0]["agentPath"] == "root/explorer-sub"
        assert tree_json["root"]["children"][0]["parentRelationSource"] == "subAgentActivity"

        # Verify disjoint usage scope: parent totals are not double-counted (AC-53).
        prompts = (await client.get(f"/api/v1/usage/prompts?runId={run_id}")).json()
        assert prompts["knownSubtotal"]["totalTokens"] == "1100"


# Verify Playwright browser UI across /overview, /usage, /analytics, /agents, /setup, /settings.
@pytest.mark.e2e
async def test_p4_e2e_playwright_ui_flows(tmp_path: Path) -> None:
    repo_path = tmp_path / "ui_p4_repo"
    base_sha = _init_git_repo(repo_path)

    ext_snap = ThreadSnapshot(
        ref=ThreadRef(
            runtime_identity="codex-fake",
            account_scope="acct_fake_01",
            thread_id="ext_ui_1",
            connection_generation=1,
        ),
        status="idle",
        cwd=str(repo_path),
        turns=(
            TurnSummary(
                turn_id="ext_trn_1",
                status="completed",
                items=(
                    {
                        "type": "tokenUsage",
                        "tokenUsage": {
                            "last": {
                                "inputTokens": 250,
                                "cachedInputTokens": 100,
                                "outputTokens": 50,
                                "totalTokens": 300,
                            }
                        },
                    },
                ),
            ),
        ),
    )
    adapter = FakeReplayAdapter(external_threads=[ext_snap])
    cfg = DiacheirisiConfig(
        monitoring=MonitoringConfig(os_notifications_enabled=False),
    )

    with _running_server(tmp_path, adapter, config=cfg) as srv:
        ctx = srv.ctx
        now = datetime.now(UTC)
        # Seed project, run, task, managed+child threads, usage rows, 20 approvals, alert, rec.
        async with ctx.db.write_tx() as tx:
            proj = await ctx.projects.create_project(
                tx,
                repo_identity=f"{repo_path}/.git",
                canonical_root=str(repo_path),
                name="p4-ui-proj",
                trust_status=TrustStatus.TRUSTED,
            )
            goal = await ctx.projects.create_goal(tx, project_id=proj.id, user_request="UI E2E")
            run = await ctx.projects.create_run(
                tx,
                project_id=proj.id,
                goal_id=goal.id,
                base_sha=base_sha,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
                status=RunStatus.RUNNING,
            )
            await ctx.tasks.ensure_profile(
                tx,
                profile_id="default@1",
                name="default",
                version=1,
                role="implementer",
                instructions="Work",
            )
            agent = await ctx.tasks.create_agent(
                tx, project_id=proj.id, profile_id="default@1", logical_name="worker-ui"
            )
            task = await ctx.tasks.create_task(
                tx,
                project_id=proj.id,
                contract=TaskContract(
                    id=new_ulid("task"),
                    workflow_run_id=run.id,
                    title="UI Task",
                    objective="Test UI",
                    status=TaskStatus.RETRY_WAIT,
                ),
            )
            att = await ctx.tasks.create_attempt(
                tx,
                task_id=task.id,
                agent_id=agent.id,
                attempt_no=1,
                base_sha=base_sha,
            )
            att = await ctx.tasks.update_attempt_state(tx, att.id, state=AttemptState.FAILED)
            host_id = ctx.runtime_service.runtime_host_id or new_ulid("host")
            thr = await ctx.runtime_repo.upsert_thread(
                tx,
                runtime_host_ref=host_id,
                account_scope="acct_fake_01",
                codex_thread_id="codex_ui_parent",
                agent_path="root",
                depth=0,
                usage_scope=UsageScopeKind.INCLUDES_DESCENDANTS.value,
            )
            await ctx.runtime_repo.upsert_thread(
                tx,
                runtime_host_ref=host_id,
                account_scope="acct_fake_01",
                codex_thread_id="codex_ui_child",
                parent_thread_id=thr.id,
                agent_path="root/sub-ui",
                depth=1,
                parent_relation_source="subAgentActivity",
            )
            await ctx.runtime_repo.bind_thread(
                tx, attempt_id=att.id, thread_id=thr.id, generation=1
            )
            trn = await ctx.runtime_repo.create_turn(
                tx,
                thread_id=thr.id,
                attempt_id=att.id,
                turn_kind=TurnKind.MANAGED.value,
                codex_turn_id="codex_ui_trn",
                input_hash="sha256:ui",
                started_at=now - timedelta(minutes=1),
            )
            await ctx.runtime_repo.update_turn_status(
                tx,
                trn.id,
                raw_status="completed",
                normalized_status=TurnStatus.COMPLETED,
                ended_at=now,
            )
            conn_id = ctx.runtime_service.current_connection_id
            assert conn_id is not None
            for idx in range(20):
                c_ms = int((now - timedelta(seconds=60 - idx)).timestamp() * 1000)
                await tx.execute(
                    """
                    INSERT INTO approvals (
                        id, connection_ref, connection_generation, native_request_id,
                        occurrence_id, thread_id, turn_id, item_id, method, command, cwd,
                        available_decisions_json, state, decision, decision_json,
                        policy_decision_id, reason, expires_at_ms, created_at_ms, resolved_at_ms
                    ) VALUES (?, ?, 1, ?, ?, ?, ?, NULL, 'item/commandExecution/requestApproval',
                              'pytest', ?, '["accept","decline"]', 'RESOLVED', 'allow_once',
                              '{}', NULL, 'fast', NULL, ?, ?)
                    """,
                    (
                        new_ulid("apr"),
                        conn_id,
                        f"ui_req_{idx}",
                        f"ui_occ_{idx}",
                        thr.id,
                        trn.id,
                        str(repo_path),
                        c_ms,
                        c_ms + 400,
                    ),
                )
            alert = await ctx.alerts_repo.upsert_alert(
                tx,
                fingerprint="fp_ui_crit",
                detector_key=DetectorKey.UNEXPECTED_CHANGE,
                detector_version="detectors-v1",
                target_ref=task.id,
                severity=AlertSeverity.CRITICAL,
                confidence="high",
                title="Critical UI Alert",
                summary="Unexpected branch drift",
                project_id=proj.id,
                run_id=run.id,
                task_id=task.id,
                attempt_id=att.id,
                evidence_refs=("evt_ui_1",),
            )
            await ctx.alerts_repo.create_recommendation(
                tx,
                alert_id=alert.id,
                run_id=run.id,
                task_id=task.id,
                target_attempt_id=att.id,
                target_generation=att.lease_generation,
                target_task_version=task.version,
                recommendation_type=SupervisorRecommendationType.PROPOSE_RETRY,
                assessment="Retry cleanly on clean worktree.",
                confidence="high",
                payload=SupervisorRecommendationDetail(
                    type=SupervisorRecommendationType.PROPOSE_RETRY,
                    task_id=task.id,
                    reason="Transient drift resolved",
                ),
            )
            await ctx.external_repo.upsert_external_session(
                tx,
                account_scope="acct_fake_01",
                codex_thread_id="ext_ui_1",
                origin=ExternalSessionOrigin.IMPORTED,
                source_label="codex thread/list",
                cwd=str(repo_path),
                title_preview="Imported external work",
                status="idle",
                freshness_at=now,
                completeness=SessionCompleteness.COMPLETE,
                turn_count=1,
                observed_input_tokens=250,
                observed_cached_tokens=100,
                observed_output_tokens=50,
                observed_total_tokens=300,
                snapshot={
                    "turns": [
                        {
                            "turnId": "ext_trn_1",
                            "status": "completed",
                            "inputTokens": 250,
                            "cachedInputTokens": 100,
                            "outputTokens": 50,
                            "totalTokens": 300,
                        }
                    ]
                },
            )

        pmt = await ctx.usage_service.create_prompt_record(
            source="scheduler",
            input_kind="start",
            prompt_text="UI prompt preview text",
            project_id=proj.id,
            run_id=run.id,
            task_id=task.id,
            attempt_id=att.id,
            agent_id=agent.id,
            thread_id=thr.id,
            turn_id=trn.id,
        )
        from diacheirisi.schemas.domain import TurnUsageRecord, UsageBreakdown

        async with ctx.db.write_tx() as tx:
            await ctx.usage_repo.upsert_turn_usage(
                tx,
                TurnUsageRecord(
                    id=new_ulid("smp"),
                    thread_id=thr.id,
                    turn_id=trn.id,
                    prompt_id=pmt.prompt_id,
                    counter_epoch=0,
                    breakdown=UsageBreakdown(
                        input_tokens=800,
                        cached_input_tokens=400,
                        uncached_input_tokens=400,
                        output_tokens=100,
                        reasoning_output_tokens=30,
                        total_tokens=900,
                        cache_hit_rate=0.5,
                    ),
                    status=UsageStatus.FINAL,
                    source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
                    usage_scope=UsageScopeKind.INCLUDES_DESCENDANTS,
                    observed_at=now,
                ),
            )

        async with async_playwright() as pw:
            try:
                browser = await pw.chromium.launch(headless=True)
            except Exception as exc:
                raise RuntimeError(
                    f"Playwright Chromium browser binary is missing or failed to launch: {exc}"
                ) from exc

            try:
                context = await browser.new_context()
                page = await context.new_page()

                # 1. Pair and verify /overview: CRITICAL badge, alert evidence, and supervisor rec.
                await page.goto(srv.pairing_url)
                await page.wait_for_url(f"{srv.base_url}/overview")
                await page.get_by_text("[CRITICAL 1]").wait_for(timeout=10_000)
                await page.get_by_text("[ALERT CRITICAL]").wait_for()
                await page.get_by_role("button", name="[ view evidence ]").click()
                await page.get_by_text("detector: unexpected_change@detectors-v1").wait_for()
                await page.get_by_role("button", name="[ acknowledge ]").click()
                await page.get_by_text(re.compile(r"^acknowledged alert")).wait_for()
                await page.get_by_text("[SUPERVISOR PROPOSE_RETRY]").wait_for()
                await page.get_by_role("button", name="[ reject rec ]").click()
                await page.get_by_text(re.compile(r"^rejected recommendation")).wait_for()

                # 2. /usage: filters, timezone, subtotal, evidence inspector, and export.
                await page.goto(f"{srv.base_url}/usage")
                await page.get_by_role("cell", name="UI prompt preview text").wait_for(
                    timeout=10_000
                )
                await page.get_by_text("known subtotal (1 full turns)").wait_for()
                inspector = page.get_by_label("Usage evidence inspector")
                await inspector.wait_for()
                await inspector.get_by_text("UI prompt preview text").wait_for()
                await page.get_by_label("tz").select_option("Asia/Bangkok")
                await page.get_by_role("button", name="[ export csv ]").click()
                await page.get_by_text("exported usage-export.csv (Asia/Bangkok)").wait_for()

                # 3. /analytics: window toggle, stacked bar legend, breakdown, policy review banner.
                await page.goto(f"{srv.base_url}/analytics")
                await page.get_by_text("reasoning ⊂ output, not stacked").wait_for(timeout=10_000)
                await page.get_by_text("[POLICY REVIEW SUGGESTED]").wait_for()
                await page.get_by_role("button", name="7d").click()
                await page.get_by_role("button", name="role").click()
                await page.get_by_text("── by role ──").wait_for()

                # 4. /agents: subagent tree + IMPORTED read-only external session.
                await page.goto(f"{srv.base_url}/agents")
                await page.get_by_label("Subagent tree").wait_for(timeout=10_000)
                await page.get_by_text("root/sub-ui").wait_for()
                await page.get_by_role("button", name=re.compile(r"\(IMPORTED\)$")).click()
                await page.get_by_text(
                    re.compile(r"read-only IMPORTED session — steer, interrupt")
                ).wait_for()

                # 5. /setup: P4 capability matrix rows.
                await page.goto(f"{srv.base_url}/setup")
                for cap_name in (
                    "host.detachedSocket",
                    "sessions.imported",
                    "sessions.observed",
                    "nativeDelegation.enforceLimits",
                    "notifications.os",
                ):
                    await page.get_by_text(cap_name).wait_for(timeout=10_000)

                # 6. /settings: hot toggles + snooze + validate.
                await page.goto(f"{srv.base_url}/settings")
                await page.get_by_label("observed sessions").select_option("read-only")
                await page.get_by_label("os notifications").select_option("enabled")
                await page.get_by_role("button", name="[ snooze 60m ]").click()
                await page.get_by_text("[snoozed]").wait_for(timeout=5_000)
                await page.get_by_role("button", name="[ validate ]").click()
                await page.get_by_text(re.compile(r"^\[OK\] valid")).wait_for()
            finally:
                await browser.close()
