"""End-to-end tests for Phase 3 scenarios §24.1, §24.5, and Playwright UI flows."""

from __future__ import annotations

import asyncio
import contextlib
import re
import socket
import subprocess
import threading
import time
from collections.abc import Generator
from dataclasses import dataclass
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
from diacheirisi.codex_adapter.protocol import ThreadSpec, TurnInput
from diacheirisi.schemas.config import DiacheirisiConfig, ServerConfig
from diacheirisi.schemas.domain import TaskDependency, TaskScope
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    DependencyCondition,
    IntegrationCandidateStatus,
    IntegrationSnapshotState,
    MessageType,
    ReplanProposalStatus,
    RunStatus,
    TaskStatus,
    TemplateCategory,
    TrustStatus,
    WorkspaceMode,
)
from diacheirisi.schemas.planner import (
    PlannerAssumption,
    PlannerEstimate,
    PlannerProposalSchema,
    PlannerQuestion,
)
from diacheirisi.schemas.workflow import WorkflowDefinition, WorkflowPolicy, WorkflowTaskTemplate
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext


# Allocate an unused ephemeral loopback port on 127.0.0.1.
def _free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        addr = sock.getsockname()
        return int(addr[1])


# Initialize a clean local Git repo with bare origin and return (repo_path, origin_path, sha).
def _init_git_repo_with_origin(tmp_path: Path) -> tuple[Path, Path, str]:
    origin_path = tmp_path / "origin.git"
    repo_path = tmp_path / "repo"
    subprocess.run(
        ["git", "init", "--bare", "-b", "main", str(origin_path)],
        check=True,
        capture_output=True,
    )
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi P3 E2E"),
        ("config", "user.email", "p3e2e@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "README.md").write_text("# P3 E2E Fixture\n", encoding="utf-8")
    (repo_path / "src").mkdir()
    (repo_path / "src" / "main.py").write_text("print('init')\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "init"], check=True, capture_output=True
    )
    subprocess.run(
        ["git", "-C", str(repo_path), "remote", "add", "origin", str(origin_path)],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "-C", str(repo_path), "push", "-u", "origin", "main"],
        check=True,
        capture_output=True,
    )
    base_sha = subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    return repo_path, origin_path, base_sha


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
        json={"trustStatus": TrustStatus.TRUSTED.value, "reason": "P3 E2E repo"},
    )
    assert trust.status_code == 200
    return cast("dict[str, object]", trust.json()["project"])


# Poll GET /api/v1/runs/{run_id} until run.status enters expected_statuses.
async def _wait_for_run_status(
    client: httpx.AsyncClient,
    run_id: str,
    expected_statuses: set[str],
    *,
    timeout: float = 12.0,
) -> dict[str, object]:
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        resp = await client.get(f"/api/v1/runs/{run_id}")
        assert resp.status_code == 200
        detail = cast("dict[str, object]", resp.json())
        status = str(cast("dict[str, object]", detail["run"])["status"])
        if status in expected_statuses:
            return detail
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError(
                f"Timed out waiting for run {run_id} in {expected_statuses}; got {status}"
            )
        await asyncio.sleep(0.02)


# Build §24.1 auth module PlannerProposalSchema with Database -> Backend [code] and Frontend.
def _auth_module_proposal(*, with_question: bool = True) -> PlannerProposalSchema:
    return PlannerProposalSchema(
        template_used=TemplateCategory.FEATURE,
        assumptions=(PlannerAssumption(id="A1", text="JWT stateless auth"),),
        questions=(
            (
                PlannerQuestion(
                    id="Q1",
                    question="Include refresh token rotation?",
                    default_answer="yes",
                ),
            )
            if with_question
            else ()
        ),
        workflow=WorkflowDefinition(
            name="auth-module-24-1",
            policy=WorkflowPolicy(max_active_tasks=3, approval_profile=ApprovalProfile.BALANCED),
            tasks=(
                WorkflowTaskTemplate(
                    logical_key="analyze",
                    title="Analyze auth requirements",
                    objective="ANALYZE_AUTH",
                    scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY),
                    gates=("schema",),
                    priority=90,
                ),
                WorkflowTaskTemplate(
                    logical_key="contract",
                    title="Architecture + API contract",
                    objective="CONTRACT_AUTH",
                    depends_on=(
                        TaskDependency(task_id="analyze", condition=DependencyCondition.ACCEPTED),
                    ),
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                        write_paths=("docs/**",),
                    ),
                    expected_artifacts=("task-report",),
                    gates=("scope", "schema"),
                    priority=85,
                ),
                WorkflowTaskTemplate(
                    logical_key="database",
                    title="Database migration",
                    objective="DB_AUTH",
                    depends_on=(
                        TaskDependency(
                            task_id="contract",
                            condition=DependencyCondition.ARTIFACT,
                            artifact_type="task-report",
                        ),
                    ),
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                        write_paths=("db/**",),
                    ),
                    gates=("scope",),
                    priority=80,
                ),
                WorkflowTaskTemplate(
                    logical_key="frontend",
                    title="Frontend login UI",
                    objective="FRONTEND_AUTH",
                    depends_on=(
                        TaskDependency(
                            task_id="contract",
                            condition=DependencyCondition.ARTIFACT,
                            artifact_type="task-report",
                        ),
                    ),
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                        write_paths=("web/**",),
                    ),
                    gates=("scope",),
                    priority=75,
                ),
                WorkflowTaskTemplate(
                    logical_key="backend",
                    title="Backend auth service",
                    objective="BACKEND_AUTH",
                    depends_on=(
                        TaskDependency(
                            task_id="contract",
                            condition=DependencyCondition.ARTIFACT,
                            artifact_type="task-report",
                        ),
                        TaskDependency(task_id="database", condition=DependencyCondition.CODE),
                    ),
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                        write_paths=("src/**",),
                    ),
                    gates=("scope",),
                    priority=75,
                ),
                WorkflowTaskTemplate(
                    logical_key="review",
                    title="Independent auth review",
                    objective="REVIEW_AUTH",
                    depends_on=(
                        TaskDependency(task_id="backend", condition=DependencyCondition.ACCEPTED),
                        TaskDependency(task_id="frontend", condition=DependencyCondition.ACCEPTED),
                    ),
                    scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY),
                    gates=("independent_review",),
                    priority=60,
                ),
            ),
        ),
        estimates=PlannerEstimate(
            max_parallel_writers=2,
            total_attempts_budget=8,
            total_turns_budget=12,
            soft_token_budget=80_000,
        ),
    )


# Build a FakeReplayAdapter handling §24.1 auth module tasks and planner turns.
def _build_24_1_adapter(*, include_agent_question: bool = False) -> FakeReplayAdapter:
    def _resolve(spec: ThreadSpec | None, turn_input: TurnInput) -> FakeTurnScript | None:
        if turn_input.output_schema is not None or spec is None:
            return None
        wt = Path(spec.cwd)
        if "CONTRACT_AUTH" in turn_input.text:
            (wt / "docs").mkdir(parents=True, exist_ok=True)
            (wt / "docs" / "auth-api.md").write_text("# Auth API\n", encoding="utf-8")
            contract_json = (
                '```json\n{"taskId":"contract","attemptId":"att_c",'
                '"outcome":"candidate_ready","summary":"Auth API contract ready",'
                '"changedPaths":["docs/auth-api.md"],'
                '"artifacts":[{"type":"task-report","ref":"docs/auth-api.md"}]}\n```'
            )
            return FakeTurnScript(
                usage_steps=(
                    FakeUsageStep(input_tokens=150, cached_input_tokens=30, output_tokens=20),
                ),
                agent_text=contract_json,
            )
        if "DB_AUTH" in turn_input.text:
            (wt / "db").mkdir(parents=True, exist_ok=True)
            (wt / "db" / "001_users.sql").write_text(
                "CREATE TABLE users(id TEXT PRIMARY KEY);\n", encoding="utf-8"
            )
        elif "FRONTEND_AUTH" in turn_input.text:
            (wt / "web").mkdir(parents=True, exist_ok=True)
            (wt / "web" / "login.ts").write_text("export const login = true;\n", encoding="utf-8")
        elif "BACKEND_AUTH" in turn_input.text:
            # Verify Backend executes on the snapshot that already includes db/001_users.sql.
            assert (wt / "db" / "001_users.sql").is_file()
            (wt / "src").mkdir(parents=True, exist_ok=True)
            (wt / "src" / "auth.py").write_text(
                "def login() -> bool:\n    return True\n", encoding="utf-8"
            )
            if include_agent_question:
                q_contract = (
                    '```json\n{"taskId":"backend","attemptId":"att_b",'
                    '"outcome":"candidate_ready","summary":"Backend auth implemented",'
                    '"changedPaths":["src/auth.py"],'
                    '"openQuestions":["Use JWT RS256?"]}\n```'
                )
                return FakeTurnScript(
                    usage_steps=(
                        FakeUsageStep(input_tokens=150, cached_input_tokens=30, output_tokens=20),
                    ),
                    agent_text=q_contract,
                )
        return FakeTurnScript(
            usage_steps=(
                FakeUsageStep(input_tokens=150, cached_input_tokens=30, output_tokens=20),
            ),
            agent_text="Done.",
        )

    return FakeReplayAdapter(
        config=FakeScenarioConfig(
            script_resolver=_resolve,
            default_planner_script=FakeTurnScript(structured_output=_auth_module_proposal()),
            default_review_script=FakeTurnScript(
                structured_output={"summary": "Auth module reviewed cleanly", "findings": []},
                wait_before_complete_seconds=1.5 if include_agent_question else 0.0,
            ),
        )
    )


@dataclass
class _LiveServerHandle:
    """Running uvicorn server handle for Playwright P3 E2E tests."""

    base_url: str
    pairing_url: str
    server: uvicorn.Server
    thread: threading.Thread
    ctx: AppContext


# Start FastAPI + built SPA app on an ephemeral loopback port for Playwright tests.
@contextlib.contextmanager
def _running_server(tmp_path: Path, adapter: FakeReplayAdapter) -> Generator[_LiveServerHandle]:
    port = _free_loopback_port()
    pairing_urls: list[str] = []
    cfg = DiacheirisiConfig(server=ServerConfig(host="127.0.0.1", port=port))
    app = create_app(
        cfg,
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )
    uv_cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(uv_cfg)
    thread = threading.Thread(target=server.run, name="diacheirisi-p3-e2e-uv", daemon=True)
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
            raise TimeoutError("Timed out waiting for uvicorn P3 E2E server startup")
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


# Verify §24.1 auth module E2E: Planner -> revise -> approve -> snapshot -> accept.
@pytest.mark.e2e
async def test_p3_e2e_scenario_24_1_auth_module_planner_snapshot_and_accept(
    tmp_path: Path,
) -> None:
    repo_path, origin_path, base_sha = _init_git_repo_with_origin(tmp_path)
    pairing_urls: list[str] = []
    adapter = _build_24_1_adapter()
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="s241")

        # 1. Create DRAFT run and run read-only Planner.
        draft = await client.post(
            "/api/v1/runs/draft",
            headers={"Idempotency-Key": "s241-draft"},
            json={
                "projectId": proj["id"],
                "goalRequest": "login, registration, refresh token",
                "templateCategory": "feature",
            },
        )
        assert draft.status_code == 201
        run_id = str(draft.json()["run"]["id"])

        gen = await client.post(
            f"/api/v1/runs/{run_id}/plan/generate",
            headers={"Idempotency-Key": "s241-gen"},
            json={},
        )
        assert gen.status_code == 200
        assert gen.json()["run"]["status"] == RunStatus.AWAITING_PLAN_APPROVAL.value

        # 2. Answer Planner question and create revision 2.
        revise = await client.post(
            f"/api/v1/runs/{run_id}/plan/revise",
            headers={"Idempotency-Key": "s241-rev"},
            json={"answers": {"Q1": "Yes, rotate refresh tokens"}},
        )
        assert revise.status_code == 200
        rev2 = revise.json()["revision"]
        assert rev2["revision"] == 2

        # 3. Approve plan rev 2 with matching hash and run to AWAITING_ACCEPTANCE.
        approve = await client.post(
            f"/api/v1/runs/{run_id}/approve-plan",
            headers={"Idempotency-Key": "s241-apr"},
            json={"expectedRevision": rev2["revision"], "expectedHash": rev2["planHash"]},
        )
        assert approve.status_code == 200
        detail = await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})
        tasks_list = cast("list[dict[str, object]]", detail["tasks"])
        assert all(t["status"] == TaskStatus.COMPLETED.value for t in tasks_list)

        # Verify Database -> Backend [code] executed on READY snapshot SHA.
        snaps = cast("list[dict[str, object]]", detail["snapshots"])
        assert len(snaps) == 1
        assert snaps[0]["state"] == IntegrationSnapshotState.READY.value
        tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        backend_att = (await ctx.tasks.list_attempts_for_task(tasks["backend"].id))[0]
        assert backend_att.base_sha == snaps[0]["snapshotSha"]

        # 4. Build and accept integration candidate; target branch and origin stay clean.
        build = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "s241-build"},
            json={},
        )
        assert build.status_code == 200
        cand = build.json()["candidate"]
        assert cand["status"] == IntegrationCandidateStatus.READY.value

        acc = await client.post(
            f"/api/v1/runs/{run_id}/candidate/accept",
            headers={"Idempotency-Key": "s241-acc", "If-Match": str(cand["version"])},
            json={"expectedCandidateSha": cand["candidateSha"], "reason": "Accept §24.1 auth"},
        )
        assert acc.status_code == 200
        assert acc.json()["candidate"]["status"] == IntegrationCandidateStatus.ACCEPTED.value

        for check_repo in (repo_path, origin_path):
            assert (
                subprocess.run(
                    ["git", "-C", str(check_repo), "rev-parse", "refs/heads/main"],
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()
                == base_sha
            )


# Verify §24.5 E2E: integration conflict -> replan -> upstream change -> STALE -> diverge 409.
@pytest.mark.e2e
async def test_p3_e2e_scenario_24_5_conflict_stale_replan_and_target_divergence(
    tmp_path: Path,
) -> None:
    repo_path, _origin_path, base_sha = _init_git_repo_with_origin(tmp_path)
    pairing_urls: list[str] = []

    def _resolve(spec: ThreadSpec | None, turn_input: TurnInput) -> FakeTurnScript | None:
        if turn_input.output_schema is not None or spec is None:
            return None
        wt = Path(spec.cwd)
        if "WRITER_ONE" in turn_input.text:
            (wt / "src" / "main.py").write_text("print('writer one')\n", encoding="utf-8")
        elif "WRITER_TWO_CLEAN" in turn_input.text:
            (wt / "src" / "other.py").write_text("print('writer two clean')\n", encoding="utf-8")
        elif "WRITER_TWO" in turn_input.text:
            (wt / "src" / "main.py").write_text("print('writer two')\n", encoding="utf-8")
        elif "INTEGRATOR_FIX" in turn_input.text:
            (wt / "src" / "integrated.py").write_text("INTEGRATED = True\n", encoding="utf-8")
        return FakeTurnScript(agent_text="Done.")

    replan_proposal = PlannerProposalSchema(
        workflow=WorkflowDefinition(
            name="conflict-stale-wf",
            policy=WorkflowPolicy(
                max_active_tasks=2,
                approval_profile=ApprovalProfile.BALANCED,
                allow_scope_overlap_override=True,
            ),
            tasks=(
                WorkflowTaskTemplate(
                    logical_key="w1",
                    title="Writer 1",
                    objective="WRITER_ONE",
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                        write_paths=("src/**",),
                    ),
                    gates=("scope",),
                ),
                WorkflowTaskTemplate(
                    logical_key="w2",
                    title="Writer 2",
                    objective="WRITER_TWO_CLEAN",
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                        write_paths=("src/other.py",),
                    ),
                    gates=("scope",),
                ),
                WorkflowTaskTemplate(
                    logical_key="integrator",
                    title="Integrator",
                    objective="INTEGRATOR_FIX",
                    depends_on=(TaskDependency(task_id="w1", condition=DependencyCondition.CODE),),
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                        write_paths=("src/integrated.py",),
                    ),
                    gates=("scope", "human_acceptance"),
                ),
            ),
        ),
        estimates=PlannerEstimate(
            max_parallel_writers=2, total_attempts_budget=4, total_turns_budget=6
        ),
    )

    adapter = FakeReplayAdapter(
        config=FakeScenarioConfig(
            script_resolver=_resolve,
            default_review_script=FakeTurnScript(
                structured_output={"summary": "Integrated cleanly", "findings": []}
            ),
        ),
        planner_scripts=[FakeTurnScript(structured_output=replan_proposal)],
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="s245")

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "s245-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "conflict-stale-wf",
                    "policy": {
                        "maxActiveTasks": 2,
                        "approvalProfile": "balanced",
                        "allowScopeOverlapOverride": True,
                    },
                    "tasks": [
                        {
                            "logicalKey": "w1",
                            "title": "Writer 1",
                            "objective": "WRITER_ONE",
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["src/**"]},
                            "gates": ["scope"],
                        },
                        {
                            "logicalKey": "w2",
                            "title": "Writer 2",
                            "objective": "WRITER_TWO",
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["src/**"]},
                            "gates": ["scope"],
                        },
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "s245-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test §24.5 conflict & candidate stale",
                "policyOverrides": {"allowScopeOverlapOverride": True},
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})

        # 1. Both tasks edited src/main.py -> candidate/build detects INTEGRATION_CONFLICT.
        build_conflict = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "s245-build-1"},
            json={},
        )
        assert build_conflict.status_code == 409
        assert build_conflict.json()["error"]["code"] == "INTEGRATION_CONFLICT"
        cand_after_conflict = (await client.get(f"/api/v1/runs/{run_id}/candidate")).json()
        assert (
            cand_after_conflict["candidate"]["status"] == IntegrationCandidateStatus.CONFLICT.value
        )

        # 2. Propose & approve replan adding integrator task.
        rep = await client.post(
            f"/api/v1/runs/{run_id}/replan",
            headers={"Idempotency-Key": "s245-replan"},
            json={"triggerType": "integration_conflict", "reason": "Add integrator task"},
        )
        assert rep.status_code == 200
        prop = rep.json()["proposal"]
        assert prop["status"] == ReplanProposalStatus.PENDING.value

        # Replan marks w2 STALE (scope/objective changed) and adds integrator; restart w2.
        apr_rep = await client.post(
            f"/api/v1/runs/{run_id}/replan/{prop['id']}/approve",
            headers={"Idempotency-Key": "s245-replan-apr"},
            json={"reason": "Approve integrator"},
        )
        assert apr_rep.status_code == 200
        tasks_mid = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        assert tasks_mid["w2"].status is TaskStatus.STALE
        await client.post(
            f"/api/v1/tasks/{tasks_mid['w2'].id}/stale-resolve",
            headers={"Idempotency-Key": "s245-w2-rst"},
            json={"action": "restart", "reason": "Run w2 with disjoint path"},
        )
        deadline = asyncio.get_running_loop().time() + 10.0
        while asyncio.get_running_loop().time() < deadline:
            tmap = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
            if (
                tmap["w2"].status is TaskStatus.COMPLETED
                and tmap["integrator"].status is TaskStatus.AWAITING_ACCEPTANCE
            ):
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("Timed out waiting for integrator AWAITING_ACCEPTANCE")

        # 3. Upstream CONTRACT_CHANGED marks snapshot, candidate, and integrator STALE.
        tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        await client.post(
            f"/api/v1/runs/{run_id}/messages",
            headers={"Idempotency-Key": "s245-msg"},
            json={
                "type": MessageType.CONTRACT_CHANGED.value,
                "recipientScope": f"task:{tasks['w1'].id}",
                "taskId": tasks["w1"].id,
                "content": {"summary": "w1 contract changed"},
            },
        )
        tasks_after = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        assert tasks_after["integrator"].status is TaskStatus.STALE

        # 4. Resolve STALE integrator, accept, rebuild candidate, accept, check 409 TARGET_DIVERGED.
        await client.post(
            f"/api/v1/tasks/{tasks['integrator'].id}/stale-resolve",
            headers={"Idempotency-Key": "s245-stale-rst"},
            json={"action": "restart", "reason": "Rebuild after contract change"},
        )
        deadline = asyncio.get_running_loop().time() + 10.0
        while asyncio.get_running_loop().time() < deadline:
            tmap = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
            if tmap["integrator"].status is TaskStatus.AWAITING_ACCEPTANCE:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("Timed out waiting for restarted integrator AWAITING_ACCEPTANCE")

        acc_int = await client.post(
            f"/api/v1/tasks/{tmap['integrator'].id}/actions",
            headers={
                "Idempotency-Key": "s245-acc-int",
                "If-Match": str(tmap["integrator"].version),
            },
            json={"action": "accept", "reason": "Accept rebuilt integrator"},
        )
        assert acc_int.status_code == 200
        await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})

        rebuilt = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "s245-build-2"},
            json={},
        )
        assert rebuilt.status_code == 200
        cand_ready = rebuilt.json()["candidate"]
        assert cand_ready["status"] == IntegrationCandidateStatus.READY.value

        accepted = await client.post(
            f"/api/v1/runs/{run_id}/candidate/accept",
            headers={"Idempotency-Key": "s245-acc", "If-Match": str(cand_ready["version"])},
            json={"expectedCandidateSha": cand_ready["candidateSha"], "reason": "Accept rebuilt"},
        )
        assert accepted.status_code == 200
        acc_cand = accepted.json()["candidate"]

        # Advance main externally so candidate/apply rejects with 409 TARGET_DIVERGED.
        (repo_path / "EXTERNAL.txt").write_text("moved main\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
        subprocess.run(
            ["git", "-C", str(repo_path), "commit", "-m", "external move"],
            check=True,
            capture_output=True,
        )
        new_main_sha = subprocess.run(
            ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        assert new_main_sha != base_sha

        apply_div = await client.post(
            f"/api/v1/runs/{run_id}/candidate/apply",
            headers={"Idempotency-Key": "s245-apply", "If-Match": str(acc_cand["version"])},
            json={"expectedTargetSha": base_sha, "reason": "Try apply on diverged main"},
        )
        assert apply_div.status_code == 409
        assert apply_div.json()["error"]["code"] == "TARGET_DIVERGED"


# Verify Playwright UI flows across /plan, /runs, and /agents.
@pytest.mark.e2e
async def test_p3_e2e_playwright_plan_editor_control_room_and_console(tmp_path: Path) -> None:
    repo_path, _origin_path, _base_sha = _init_git_repo_with_origin(tmp_path)
    adapter = _build_24_1_adapter(include_agent_question=True)

    with _running_server(tmp_path, adapter) as srv:
        async with async_playwright() as pw:
            try:
                browser = await pw.chromium.launch(headless=True)
            except Exception as exc:
                raise RuntimeError(
                    "Playwright Chromium browser binary is missing or failed to launch "
                    "(run `uv run playwright install chromium` to enable full browser E2E): "
                    f"{exc}"
                ) from exc

            try:
                context = await browser.new_context()
                page = await context.new_page()

                await page.goto(srv.pairing_url)
                await page.wait_for_url(f"{srv.base_url}/overview")

                # 1. Register and trust project on /projects.
                await page.goto(f"{srv.base_url}/projects")
                await page.get_by_placeholder("/path/to/local/git-repo").fill(str(repo_path))
                await page.get_by_label("approval profile").select_option("balanced")
                await page.get_by_role("button", name="[ register project ]").click()
                await page.get_by_role("button", name="[ trust project ]").click()
                await page.get_by_role("button", name="[ confirm trust ]").click()
                await page.get_by_text("TRUSTED").wait_for()

                # 2. PlanEditorPage (/plan): create draft, generate, answer Q1, revise, approve.
                await page.goto(f"{srv.base_url}/plan")
                await page.get_by_text("── create draft goal & generate plan ──").wait_for(
                    timeout=5_000
                )
                goal_input = page.get_by_placeholder(
                    "Describe the goal verbatim for the read-only Codex planner..."
                )
                await goal_input.fill("login, registration, refresh token")
                await page.get_by_role("button", name="[ create draft & generate plan ]").click()

                await page.get_by_text("── goal (verbatim) ──").wait_for(timeout=10_000)
                await page.get_by_text("── assumptions / questions ──").wait_for(timeout=10_000)
                await page.get_by_text("Include refresh token rotation?").wait_for()
                await page.get_by_role("button", name="[ ask planner to revise ]").click()
                await page.get_by_role("button", name=re.compile(r"^\[ approve rev")).click()

                # 3. RunControlRoomPage (/runs): snapshot node, legend, messages, replan & STALE.
                await page.wait_for_url(re.compile(r".*/runs.*"))
                await page.get_by_text("[code] runs on integration snapshot").wait_for(
                    timeout=10_000
                )
                await page.get_by_text(re.compile(r"snap-")).first.wait_for(timeout=15_000)
                await page.get_by_role("button", name="messages", exact=True).click()
                await page.get_by_text("Use JWT RS256?").wait_for(timeout=15_000)

                # Request a scope-changing replan while run is RUNNING and verify banner.
                base_proposal = _auth_module_proposal()
                replan_proposal = base_proposal.model_copy(
                    update={
                        "workflow": base_proposal.workflow.model_copy(
                            update={
                                "tasks": (
                                    *base_proposal.workflow.tasks,
                                    WorkflowTaskTemplate(
                                        logical_key="audit",
                                        title="Extra audit check",
                                        objective="Verify auth invariants",
                                        scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY),
                                        gates=("schema",),
                                    ),
                                )
                            }
                        )
                    }
                )
                adapter.enqueue_planner_script(FakeTurnScript(structured_output=replan_proposal))
                await page.get_by_role("button", name="[ request replan ]").click()
                await page.get_by_label("Replan reason").fill("Add extra auth audit step")
                await page.get_by_role("button", name="[ submit replan request ]").click()
                replan_banner = page.get_by_label("Pending replan proposals")
                await replan_banner.wait_for(timeout=10_000)
                await replan_banner.get_by_role("button", name="[ approve replan ]").wait_for()
                await replan_banner.get_by_role("button", name="[ reject replan ]").wait_for()

                # Trigger STALE on database -> verify Stale tasks banner on RunControlRoomPage.
                runs = await srv.ctx.projects.list_runs()
                assert len(runs) == 1
                run_id = runs[0].id
                run_tasks = {
                    t.logical_key: t for t in await srv.ctx.tasks.list_tasks(run_id=run_id)
                }
                await srv.ctx.replan_service.invalidate_downstream(
                    run_id,
                    changed_task_ids=(run_tasks["database"].id,),
                    reason="DB schema changed in E2E check",
                )
                await page.reload()
                stale_banner = page.get_by_label("Stale tasks banner")
                await stale_banner.wait_for(timeout=10_000)
                await stale_banner.get_by_text("[STALE]").wait_for()
                await stale_banner.get_by_role("button", name="[ continue ]").first.wait_for()
                await stale_banner.get_by_role("button", name="[ restart ]").first.wait_for()

                # 4. AgentConsolePage (/agents): Turns, attempt total, zero alerts, Q&A flow.
                await page.goto(f"{srv.base_url}/agents")
                turns_section = page.get_by_label("Turns")
                await turns_section.wait_for(timeout=10_000)
                await page.get_by_label("Attempt total usage").wait_for()
                await page.get_by_text(re.compile(r"── attempt total ·")).wait_for()
                assert await page.locator('[role="alert"]').count() == 0

                backend_suffix = run_tasks["backend"].id[-6:]
                await turns_section.get_by_role(
                    "button", name=re.compile(rf"worker-{re.escape(backend_suffix)}")
                ).click()
                qa_section = page.get_by_label("Task questions and blockers")
                await qa_section.wait_for(timeout=10_000)
                await qa_section.get_by_text("QUESTION", exact=True).wait_for()
                await qa_section.get_by_text("untrusted_agent", exact=True).wait_for()
                await qa_section.get_by_text("Use JWT RS256?").wait_for()
                await qa_section.get_by_placeholder("type answer...").fill("Yes, use RS256")
                await qa_section.get_by_role("button", name="[ answer ]").click()
                await qa_section.get_by_text(re.compile(r"^answered QUESTION")).wait_for(
                    timeout=5_000
                )
            finally:
                await browser.close()
