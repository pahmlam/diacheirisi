"""Server tests for Phase 3 Planner (AC-07), Snapshots (AC-60), readonly, and Security/Contract."""

from __future__ import annotations

import asyncio
import json
import subprocess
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
from diacheirisi.codex_adapter.protocol import (
    CommandResult,
    ThreadSpec,
    TurnInput,
)
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.domain import TaskDependency, TaskScope
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    BlockingReason,
    DependencyCondition,
    GateResult,
    GateType,
    IntegrationSnapshotState,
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


# Initialize a clean local Git repository and return its initial HEAD SHA.
def _init_git_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi Test"),
        ("config", "user.email", "test@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "README.md").write_text("# P3 Test Repo\n", encoding="utf-8")
    (repo_path / "src").mkdir(exist_ok=True)
    (repo_path / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "init"], check=True, capture_output=True
    )
    return subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


# Exchange pairing token for an authenticated AsyncClient session cookie.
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
        json={"trustStatus": TrustStatus.TRUSTED.value, "reason": "Test repo"},
    )
    assert trust.status_code == 200
    return cast("dict[str, object]", trust.json()["project"])


# Poll GET /api/v1/runs/{run_id} until run.status enters expected_statuses.
async def _wait_for_run_status(
    client: httpx.AsyncClient,
    run_id: str,
    expected_statuses: set[str],
    *,
    timeout: float = 10.0,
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


# Build a valid PlannerProposalSchema for planner integration tests.
def _valid_proposal(*, with_question: bool = True) -> PlannerProposalSchema:
    questions = (
        (PlannerQuestion(id="Q1", question="Enable strict mode?", default_answer="yes"),)
        if with_question
        else ()
    )
    return PlannerProposalSchema(
        template_used=TemplateCategory.FEATURE,
        assumptions=(PlannerAssumption(id="A1", text="SQLite backend"),),
        questions=questions,
        workflow=WorkflowDefinition(
            name="planned-wf",
            policy=WorkflowPolicy(max_active_tasks=2, approval_profile=ApprovalProfile.BALANCED),
            tasks=(
                WorkflowTaskTemplate(
                    logical_key="analyze",
                    title="Analyze",
                    objective="Read src/app.py",
                    scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY),
                    gates=("schema",),
                ),
                WorkflowTaskTemplate(
                    logical_key="implement",
                    title="Implement",
                    objective="Update src/out.py",
                    depends_on=(
                        TaskDependency(task_id="analyze", condition=DependencyCondition.ACCEPTED),
                    ),
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                        write_paths=("src/**",),
                    ),
                    gates=("scope",),
                ),
            ),
        ),
        estimates=PlannerEstimate(
            max_parallel_writers=1,
            total_attempts_budget=2,
            total_turns_budget=4,
            soft_token_budget=20_000,
        ),
    )


# Verify AC-07 bounded <=2 repair turns succeed on 3rd turn and escalate invalid plans.
async def test_ac07_planner_bounded_repair_loop_and_escalation(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    invalid_policy_proposal = _valid_proposal().model_copy(
        update={
            "workflow": WorkflowDefinition(
                name="bad-scope",
                tasks=(
                    WorkflowTaskTemplate(
                        logical_key="leak",
                        title="Denied write",
                        objective="Touch .env",
                        scope=TaskScope(
                            workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                            write_paths=(".env*",),
                        ),
                        gates=(),
                    ),
                ),
            )
        }
    )

    adapter = FakeReplayAdapter(
        planner_scripts=[
            # Run 1: invalid JSON -> policy violation -> valid proposal (2 repairs).
            FakeTurnScript(agent_text="not json at all"),
            FakeTurnScript(structured_output=invalid_policy_proposal),
            FakeTurnScript(structured_output=_valid_proposal()),
            # Run 2: 3 consecutive invalid turns -> escalated in DRAFT, never dispatched.
            FakeTurnScript(agent_text="{invalid"),
            FakeTurnScript(structured_output=invalid_policy_proposal),
            FakeTurnScript(structured_output=invalid_policy_proposal),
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="ac07rep")

        # Run 1: succeeds on 3rd turn (repairTurnsUsed == 2).
        draft1 = await client.post(
            "/api/v1/runs/draft",
            headers={"Idempotency-Key": "ac07-d1"},
            json={"projectId": proj["id"], "goalRequest": "Build feature"},
        )
        assert draft1.status_code == 201
        run1_id = str(draft1.json()["run"]["id"])

        gen1 = await client.post(
            f"/api/v1/runs/{run1_id}/plan/generate",
            headers={"Idempotency-Key": "ac07-g1"},
            json={"templateCategory": "feature"},
        )
        assert gen1.status_code == 200
        rev1 = gen1.json()["revision"]
        assert rev1["repairTurnsUsed"] == 2
        assert rev1["validation"]["valid"] is True
        assert gen1.json()["run"]["status"] == RunStatus.AWAITING_PLAN_APPROVAL.value

        # Planner thread must have been strictly read-only.
        planner_threads = [
            t for t in adapter.started_threads if t.spec and t.spec.sandbox == "read-only"
        ]
        assert len(planner_threads) >= 1

        # Run 2: remains invalid after 2 repair turns -> stays DRAFT + MANUAL_ACTION, 0 tasks.
        draft2 = await client.post(
            "/api/v1/runs/draft",
            headers={"Idempotency-Key": "ac07-d2"},
            json={"projectId": proj["id"], "goalRequest": "Broken goal"},
        )
        run2_id = str(draft2.json()["run"]["id"])
        gen2 = await client.post(
            f"/api/v1/runs/{run2_id}/plan/generate",
            headers={"Idempotency-Key": "ac07-g2"},
            json={},
        )
        assert gen2.status_code == 200
        rev2 = gen2.json()["revision"]
        assert rev2["repairTurnsUsed"] == 2
        assert rev2["validation"]["valid"] is False
        assert gen2.json()["run"]["status"] == RunStatus.DRAFT.value
        db_run2 = await ctx.projects.get_run(run2_id)
        assert db_run2 is not None
        assert BlockingReason.MANUAL_ACTION in db_run2.blocking_reasons
        _, run2_events = await ctx.events_repo.list_events(
            project_id=str(proj["id"]), event_type="plan.validation_failed", limit=50
        )
        assert any(ev.scope.run_id == run2_id for ev in run2_events)
        assert await ctx.tasks.list_tasks(run_id=run2_id) == []

        # Approving invalid revision fails with 422 INVALID_WORKFLOW.
        bad_approve = await client.post(
            f"/api/v1/runs/{run2_id}/approve-plan",
            headers={"Idempotency-Key": "ac07-bad-apr"},
            json={"expectedRevision": rev2["revision"], "expectedHash": rev2["planHash"]},
        )
        assert bad_approve.status_code == 422
        assert bad_approve.json()["error"]["code"] == "INVALID_WORKFLOW"


# Verify AC-07 plan revision Q&A answers, hash-checked approval, and execution start.
async def test_ac07_planner_qa_revise_and_hash_checked_approval(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    def _worker_resolve(spec: ThreadSpec | None, turn_input: TurnInput) -> FakeTurnScript | None:
        if turn_input.output_schema is not None or spec is None:
            return None
        if "Update src/out.py" in turn_input.text:
            wt = Path(spec.cwd)
            (wt / "src").mkdir(parents=True, exist_ok=True)
            (wt / "src" / "out.py").write_text("OK = True\n", encoding="utf-8")
        return FakeTurnScript(
            usage_steps=(
                FakeUsageStep(input_tokens=100, cached_input_tokens=10, output_tokens=10),
            ),
            agent_text="Done.",
        )

    adapter = FakeReplayAdapter(
        config=FakeScenarioConfig(script_resolver=_worker_resolve),
        planner_scripts=[
            FakeTurnScript(structured_output=_valid_proposal(with_question=True)),
            FakeTurnScript(structured_output=_valid_proposal(with_question=True)),
        ],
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="ac07qa")
        draft = await client.post(
            "/api/v1/runs/draft",
            headers={"Idempotency-Key": "ac07qa-d"},
            json={"projectId": proj["id"], "goalRequest": "Implement feature"},
        )
        run_id = str(draft.json()["run"]["id"])
        gen = await client.post(
            f"/api/v1/runs/{run_id}/plan/generate",
            headers={"Idempotency-Key": "ac07qa-g"},
            json={},
        )
        assert gen.status_code == 200

        revise = await client.post(
            f"/api/v1/runs/{run_id}/plan/revise",
            headers={"Idempotency-Key": "ac07qa-rev"},
            json={"answers": {"Q1": "Yes, enable strict"}, "instruction": "Apply answer"},
        )
        assert revise.status_code == 200
        rev2 = revise.json()["revision"]
        assert rev2["revision"] == 2
        assert rev2["answers"] == {"Q1": "Yes, enable strict"}
        assert rev2["proposal"]["questions"][0]["answer"] == "Yes, enable strict"

        # Stale hash mismatch returns 409 STALE_VERSION.
        stale = await client.post(
            f"/api/v1/runs/{run_id}/approve-plan",
            headers={"Idempotency-Key": "ac07qa-stale"},
            json={"expectedRevision": 2, "expectedHash": "sha256:wrong"},
        )
        assert stale.status_code == 409
        assert stale.json()["error"]["code"] == "STALE_VERSION"

        approve = await client.post(
            f"/api/v1/runs/{run_id}/approve-plan",
            headers={"Idempotency-Key": "ac07qa-apr"},
            json={"expectedRevision": 2, "expectedHash": rev2["planHash"]},
        )
        assert approve.status_code == 200
        detail = await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})
        tasks_list = cast("list[dict[str, object]]", detail["tasks"])
        assert all(t["status"] == TaskStatus.COMPLETED.value for t in tasks_list)


# Verify AC-60 condition='code' builds/reuses snapshots, runs Q-09 gates, sets attempt.base_sha.
@pytest.mark.parametrize("with_build_gate", [False, True])
async def test_ac60_code_dependency_snapshot_reuse_q09_gates_and_base_sha(
    tmp_path: Path,
    with_build_gate: bool,
) -> None:
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    seen_backend_snapshot_files: list[bool] = []

    def _resolve(spec: ThreadSpec | None, turn_input: TurnInput) -> FakeTurnScript | None:
        if turn_input.output_schema is not None or spec is None:
            return None
        wt = Path(spec.cwd)
        if "DB_TASK" in turn_input.text:
            (wt / "db").mkdir(parents=True, exist_ok=True)
            (wt / "db" / "schema.sql").write_text("CREATE TABLE auth(id TEXT);\n", encoding="utf-8")
        elif "BACKEND_A" in turn_input.text:
            seen_backend_snapshot_files.append((wt / "db" / "schema.sql").is_file())
            (wt / "src").mkdir(parents=True, exist_ok=True)
            (wt / "src" / "a.py").write_text("A = 1\n", encoding="utf-8")
        elif "BACKEND_B" in turn_input.text:
            seen_backend_snapshot_files.append((wt / "db" / "schema.sql").is_file())
            (wt / "src").mkdir(parents=True, exist_ok=True)
            (wt / "src" / "b.py").write_text("B = 2\n", encoding="utf-8")
        return FakeTurnScript(agent_text="Done")

    adapter = FakeReplayAdapter(
        config=FakeScenarioConfig(
            script_resolver=_resolve,
            exec_handler=lambda _s: CommandResult(
                exit_code=0, stdout="BUILD OK", stderr="", executor="runtime-sandboxed"
            ),
        )
    )
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / f"data_{with_build_gate}",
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
            client, repo_path, key_prefix=f"ac60-{with_build_gate}"
        )

        if with_build_gate:
            bg = await client.post(
                f"/api/v1/projects/{proj['id']}/gates",
                headers={"Idempotency-Key": "ac60-bg"},
                json={"name": "build", "type": "build", "command": ["python3", "-m", "compileall"]},
            )
            assert bg.status_code == 201

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": f"ac60-wf-{with_build_gate}"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": f"code-snap-{with_build_gate}",
                    "policy": {"maxActiveTasks": 2, "approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "database",
                            "title": "Database",
                            "objective": "DB_TASK",
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["db/**"]},
                            "gates": ["scope"],
                        },
                        {
                            "logicalKey": "backend_a",
                            "title": "Backend A",
                            "objective": "BACKEND_A",
                            "dependsOn": [{"taskId": "database", "condition": "code"}],
                            "scope": {
                                "workspaceMode": "isolated-write",
                                "writePaths": ["src/a.py"],
                            },
                            "gates": ["scope"],
                        },
                        {
                            "logicalKey": "backend_b",
                            "title": "Backend B",
                            "objective": "BACKEND_B",
                            "dependsOn": [{"taskId": "database", "condition": "code"}],
                            "scope": {
                                "workspaceMode": "isolated-write",
                                "writePaths": ["src/b.py"],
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
            headers={"Idempotency-Key": f"ac60-run-{with_build_gate}"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Run code dependency on snapshot",
                "autoStart": True,
            },
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])

        detail = await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})
        tasks_list = cast("list[dict[str, object]]", detail["tasks"])
        assert all(t["status"] == TaskStatus.COMPLETED.value for t in tasks_list)
        assert seen_backend_snapshot_files == [True, True]

        # Single snapshot reused by both backend_a and backend_b (AC-60).
        snaps = (await client.get(f"/api/v1/runs/{run_id}/snapshots")).json()["snapshots"]
        assert len(snaps) == 1
        snap = snaps[0]
        assert snap["state"] == IntegrationSnapshotState.READY.value
        assert snap["baseSha"] == base_sha
        assert snap["snapshotSha"] is not None

        snap_detail = (await client.get(f"/api/v1/snapshots/{snap['id']}")).json()
        snap_gate_types = {g["gateType"] for g in snap_detail["gateRuns"]}
        assert GateType.SCOPE.value in snap_gate_types
        if with_build_gate:
            assert GateType.BUILD.value in snap_gate_types
        else:
            assert GateType.MERGEABILITY.value in snap_gate_types

        tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        att_a = (await ctx.tasks.list_attempts_for_task(tasks["backend_a"].id))[0]
        att_b = (await ctx.tasks.list_attempts_for_task(tasks["backend_b"].id))[0]
        assert att_a.base_sha == snap["snapshotSha"]
        assert att_b.base_sha == snap["snapshotSha"]


# Verify autonomous-readonly denies write tasks/approvals while permitting read-only tasks.
async def test_autonomous_readonly_runtime_enforcement(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(
                approval_required=True,
                approval_method="item/fileChange/requestApproval",
                agent_text="Handled denied approval",
            )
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
            client,
            repo_path,
            key_prefix="auro",
            approval_profile=ApprovalProfile.AUTONOMOUS_READONLY,
        )
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "auro-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "ro-mixed",
                    "tasks": [
                        {
                            "logicalKey": "ro_task",
                            "title": "Read only",
                            "objective": "Read files",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        },
                        {
                            "logicalKey": "wr_task",
                            "title": "Write task",
                            "objective": "Write files",
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["src/**"]},
                            "gates": ["scope"],
                        },
                    ],
                },
            },
        )
        assert wf.status_code == 201
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "auro-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test autonomous-readonly runtime",
                "autoStart": True,
            },
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])

        deadline = asyncio.get_running_loop().time() + 6.0
        while asyncio.get_running_loop().time() < deadline:
            tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
            if tasks["ro_task"].status is TaskStatus.AWAITING_ACCEPTANCE:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("Timed out waiting for ro_task to reach AWAITING_ACCEPTANCE")

        tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        assert await ctx.tasks.list_attempts_for_task(tasks["wr_task"].id) == []
        # Runtime fileChange approval was auto-denied (never left PENDING for human).
        pending_aprs = (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]
        assert pending_aprs == []

        # Explicit human accept completes ro_task while wr_task remains un-dispatched.
        acc_ro = await client.post(
            f"/api/v1/tasks/{tasks['ro_task'].id}/actions",
            headers={
                "Idempotency-Key": "auro-accept",
                "If-Match": str(tasks["ro_task"].version),
            },
            json={"action": "accept", "reason": "Accept read-only output"},
        )
        assert acc_ro.status_code == 200
        assert acc_ro.json()["status"] == TaskStatus.COMPLETED.value


# Verify security gate hides raw secrets, is non-waivable, and contract gate catches breaks.
async def test_security_and_contract_gates_end_to_end_with_non_waivable_security(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    (repo_path / "docs" / "api").mkdir(parents=True, exist_ok=True)
    (repo_path / "docs" / "api" / "openapi.json").write_text(
        json.dumps(
            {
                "openapi": "3.0.3",
                "paths": {
                    "/items": {
                        "get": {
                            "responses": {
                                "200": {
                                    "description": "OK",
                                    "content": {
                                        "application/json": {
                                            "schema": {
                                                "type": "object",
                                                "required": ["id"],
                                                "properties": {"id": {"type": "string"}},
                                            }
                                        }
                                    },
                                }
                            }
                        }
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "add openapi"],
        check=True,
        capture_output=True,
    )
    pairing_urls: list[str] = []

    leaked_secret = "sk-proj-TestLeakSecretToken9876543210"

    def _resolve(spec: ThreadSpec | None, turn_input: TurnInput) -> FakeTurnScript | None:
        if turn_input.output_schema is not None or spec is None:
            return None
        wt = Path(spec.cwd)
        if "LEAK_SECRET" in turn_input.text:
            (wt / "src" / "secret.py").write_text(
                f'API_KEY = "{leaked_secret}"\n', encoding="utf-8"
            )
        elif "BREAK_API" in turn_input.text:
            (wt / "docs" / "api" / "openapi.json").write_text(
                json.dumps({"openapi": "3.0.3", "paths": {}}), encoding="utf-8"
            )
        return FakeTurnScript(agent_text="Done")

    adapter = FakeReplayAdapter(config=FakeScenarioConfig(script_resolver=_resolve))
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="sec-con")

        assert (
            await client.post(
                f"/api/v1/projects/{proj['id']}/gates",
                headers={"Idempotency-Key": "g-sec"},
                json={"name": "sec-check", "type": "security", "waiveAllowed": True},
            )
        ).status_code == 201
        assert (
            await client.post(
                f"/api/v1/projects/{proj['id']}/gates",
                headers={"Idempotency-Key": "g-con"},
                json={"name": "api-check", "type": "contract", "mode": "schema_diff"},
            )
        ).status_code == 201

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "sc-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "sec-and-contract",
                    "policy": {"maxActiveTasks": 2, "approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "sec_task",
                            "title": "Secret leak task",
                            "objective": "LEAK_SECRET",
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["src/**"]},
                            "gates": ["scope", "sec-check"],
                            "budget": {"maxAttempts": 1},
                        },
                        {
                            "logicalKey": "con_task",
                            "title": "Breaking API task",
                            "objective": "BREAK_API",
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["docs/**"]},
                            "gates": ["scope", "api-check"],
                            "budget": {"maxAttempts": 1},
                        },
                    ],
                },
            },
        )
        assert wf.status_code == 201
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "sc-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test security & contract gates",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])

        deadline = asyncio.get_running_loop().time() + 8.0
        while asyncio.get_running_loop().time() < deadline:
            tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
            if (
                tasks["sec_task"].status is TaskStatus.RETRY_WAIT
                and tasks["con_task"].status is TaskStatus.RETRY_WAIT
            ):
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("Timed out waiting for security/contract gate failures")

        gates = (await client.get(f"/api/v1/gates?runId={run_id}")).json()["gateRuns"]
        sec_gate = next(g for g in gates if g["gateType"] == GateType.SECURITY.value)
        con_gate = next(g for g in gates if g["gateType"] == GateType.CONTRACT.value)
        assert sec_gate["result"] == GateResult.FAIL.value
        assert con_gate["result"] == GateResult.FAIL.value
        assert leaked_secret not in json.dumps(sec_gate)

        # Security invariant gate is non-waivable.
        waive_resp = await client.post(
            f"/api/v1/gates/{sec_gate['id']}/waive",
            headers={"Idempotency-Key": "waive-sec"},
            json={"reason": "Try to bypass security"},
        )
        assert waive_resp.status_code == 403
        assert waive_resp.json()["error"]["code"] == "POLICY_DENIED"
