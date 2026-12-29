"""Post-fix Gate 2 challenger regression tests for Phase 3 findings and review repairs."""

from __future__ import annotations

import asyncio
import json
import subprocess
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest

from diacheirisi.codex_adapter._fake_scenarios import FakeScenarioConfig, FakeTurnScript
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import ThreadSpec, TurnInput
from diacheirisi.core.dag import BUILT_IN_GATE_NAMES
from diacheirisi.core.planner import extract_planner_proposal_json, validate_planner_proposal
from diacheirisi.core.policy import PolicyLayer, intersect_policy_layers
from diacheirisi.core.redaction import redact_text
from diacheirisi.core.workflow_io import MAX_WORKFLOW_BYTES
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.security_gate import evaluate_security_gate
from diacheirisi.schemas.config import (
    BudgetConfig,
    DiacheirisiConfig,
    PolicyConfig,
    SchedulerConfig,
    StorageConfig,
    WorkspaceConfig,
)
from diacheirisi.schemas.domain import TaskBudget, TaskDependency, TaskScope
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    BlockingReason,
    DependencyCondition,
    ExecutionTrust,
    GateResult,
    IntegrationSnapshotState,
    RunStatus,
    TaskStatus,
    TemplateCategory,
    WorkspaceMode,
)
from diacheirisi.schemas.planner import PlannerEstimate, PlannerProposalSchema
from diacheirisi.schemas.workflow import (
    WorkflowDefinition,
    WorkflowPolicy,
    WorkflowTaskTemplate,
)
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext


# Initialize a Git repository with an initial commit on main and return (repo_path, base_sha).
def _init_git_repo(tmp_path: Path, name: str = "repo") -> tuple[Path, str]:
    repo_path = tmp_path / name
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi Challenger"),
        ("config", "user.email", "challenger@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "src").mkdir(exist_ok=True)
    (repo_path / "src" / "main.py").write_text("print('init')\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "init"],
        check=True,
        capture_output=True,
    )
    base_sha = subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    return repo_path, base_sha


# Commit a file in repo_path and return the new HEAD SHA.
def _git_commit_file(repo_path: Path, rel_path: str, content: str, message: str) -> str:
    target = repo_path / rel_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content, encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", rel_path], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", message],
        check=True,
        capture_output=True,
    )
    return subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


# Build a test DiacheirisiConfig anchored under tmp_path.
def _make_config(
    tmp_path: Path,
    *,
    approval_profile: ApprovalProfile = ApprovalProfile.BALANCED,
    max_replan_proposals_per_run: int = 3,
    replan_cooldown_seconds: int = 0,
) -> DiacheirisiConfig:
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    return DiacheirisiConfig(
        storage=StorageConfig(
            database=str(data_dir / "diacheirisi.sqlite"),
            artifacts=str(data_dir / "artifacts"),
        ),
        policy=PolicyConfig(
            approval_profile=approval_profile,
            default_execution_trust=ExecutionTrust.TRUSTED_HOST,
        ),
        scheduler=SchedulerConfig(
            max_active_managed_attempts=4,
            max_active_per_project=4,
            max_replan_proposals_per_run=max_replan_proposals_per_run,
            replan_cooldown_seconds=replan_cooldown_seconds,
        ),
        budget=BudgetConfig(admission_headroom_percent=0, unknown_usage_tolerance=1_000_000),
        workspace=WorkspaceConfig(root=str(tmp_path / "worktrees")),
    )


# Exchange the pairing callback token for an authenticated session cookie.
async def _pair_client(client: httpx.AsyncClient, pairing_urls: list[str]) -> None:
    raw_token = pairing_urls[-1].split("#token=", 1)[1]
    resp = await client.post("/api/v1/auth/pair", json={"token": raw_token})
    assert resp.status_code == 200


# Register and explicitly trust a project via HTTP API.
async def _register_trusted_project(
    client: httpx.AsyncClient,
    repo_path: Path,
    *,
    approval_profile: ApprovalProfile = ApprovalProfile.BALANCED,
) -> str:
    reg = await client.post(
        "/api/v1/projects",
        json={
            "path": str(repo_path),
            "approvalProfile": approval_profile.value,
            "executionTrust": ExecutionTrust.TRUSTED_HOST.value,
        },
        headers={"Idempotency-Key": f"reg-{repo_path.name}-{approval_profile.value}"},
    )
    assert reg.status_code == 201, reg.text
    proj = reg.json()["project"]
    proj_id = str(proj["id"])
    trust = await client.post(
        f"/api/v1/projects/{proj_id}/trust",
        json={"trustStatus": "trusted", "reason": "Challenger regression test"},
        headers={
            "Idempotency-Key": f"trust-{proj_id}",
            "If-Match": str(proj["revision"]),
        },
    )
    assert trust.status_code == 200, trust.text
    return proj_id


# Poll an async predicate until truthy or raise AssertionError on timeout.
async def _wait_until(
    predicate: Callable[[], Awaitable[bool]],
    *,
    timeout: float = 10.0,
    interval: float = 0.05,
    desc: str = "condition",
) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        if await predicate():
            return
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError(f"Timed out waiting for {desc}")
        await asyncio.sleep(interval)


# Construct a minimal PlannerProposalSchema for regression tests.
def _make_proposal(
    *,
    name: str = "p3-probe-wf",
    approval_profile: ApprovalProfile | None = None,
    tasks: tuple[WorkflowTaskTemplate, ...] | None = None,
) -> PlannerProposalSchema:
    effective_tasks = tasks or (
        WorkflowTaskTemplate(
            logical_key="task-w",
            title="Writer Task",
            objective="Write src/out.py",
            agent_profile_id="coder@v1",
            scope=TaskScope(
                workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                write_paths=("src/**",),
            ),
            gates=("scope", "schema"),
        ),
    )
    return PlannerProposalSchema(
        schema_version=1,
        template_used=TemplateCategory.FEATURE,
        workflow=WorkflowDefinition(
            name=name,
            version=1,
            description="Challenger regression workflow",
            policy=WorkflowPolicy(approval_profile=approval_profile, max_active_tasks=2),
            tasks=effective_tasks,
        ),
        estimates=PlannerEstimate(
            max_parallel_writers=2,
            total_attempts_budget=3,
            total_turns_budget=5,
        ),
    )


# Verify CHAL-P3-01: redact_text and evaluate_security_gate finish 512 KiB payloads under 0.5s.
@pytest.mark.asyncio
async def test_chal_p3_01_redact_and_security_gate_no_redos_on_512kib_payload(
    tmp_path: Path,
) -> None:
    big_alnum = "x" * MAX_WORKFLOW_BYTES
    payload = '{"pad":"' + big_alnum + '"}'

    t0 = time.monotonic()
    redacted = redact_text(payload)
    redact_elapsed = time.monotonic() - t0
    assert redacted == payload
    assert redact_elapsed < 0.5, f"redact_text took {redact_elapsed:.3f}s (expected < 0.5s)"

    repo_path, base_sha = _init_git_repo(tmp_path)
    cand_sha = _git_commit_file(repo_path, "src/big_bundle.txt", payload + "\n", "add 512KiB text")
    git = GitCli()

    t1 = time.monotonic()
    sec_res = await evaluate_security_gate(
        git,
        repo_path=repo_path,
        base_sha=base_sha,
        candidate_sha=cand_sha,
    )
    gate_elapsed = time.monotonic() - t1
    assert sec_res.result is GateResult.PASS
    assert gate_elapsed < 0.5, f"evaluate_security_gate took {gate_elapsed:.3f}s (< 0.5s)"


# Verify CHAL-P3-02 & Review #4: autonomous-readonly denies ISOLATED_WRITE under strict/balanced.
@pytest.mark.asyncio
async def test_chal_p3_02_autonomous_readonly_denies_write_under_strict_and_planner_proposal(
    tmp_path: Path,
) -> None:
    # Part 1: Pure planner validation rejects planner-proposed autonomous-readonly + ISOLATED_WRITE.
    balanced_policy = intersect_policy_layers(
        [PolicyLayer(layer_name="project", approval_profile=ApprovalProfile.BALANCED)]
    )
    ro_proposal = _make_proposal(approval_profile=ApprovalProfile.AUTONOMOUS_READONLY)
    val_res = validate_planner_proposal(ro_proposal, balanced_policy, BUILT_IN_GATE_NAMES)
    assert not val_res.valid
    assert any(err.code == "POLICY_DENIED_WRITE_TASK" for err in val_res.errors)

    # Part 2: Run created with autonomous-readonly under strict project preserves allowWrite=False.
    repo_path, _ = _init_git_repo(tmp_path)
    cfg = _make_config(tmp_path, approval_profile=ApprovalProfile.BALANCED)
    adapter = FakeReplayAdapter(config=FakeScenarioConfig())
    pairing_urls: list[str] = []
    app = create_app(
        cfg,
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )

    write_proposal_json = _make_proposal().model_dump_json(by_alias=True)
    for _ in range(3):
        adapter.enqueue_planner_script(FakeTurnScript(agent_text=write_proposal_json))

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
            headers={"Origin": "http://127.0.0.1:8765"},
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        strict_proj = await _register_trusted_project(
            client, repo_path, approval_profile=ApprovalProfile.STRICT
        )
        draft_resp = await client.post(
            "/api/v1/runs/draft",
            json={
                "projectId": strict_proj,
                "goalRequest": "Readonly under strict project",
                "approvalProfile": ApprovalProfile.AUTONOMOUS_READONLY.value,
            },
            headers={"Idempotency-Key": "draft-ro-strict"},
        )
        assert draft_resp.status_code == 201, draft_resp.text
        run_id = str(draft_resp.json()["run"]["id"])

        gen_resp = await client.post(
            f"/api/v1/runs/{run_id}/plan/generate",
            json={},
            headers={"Idempotency-Key": "gen-ro-strict"},
        )
        assert gen_resp.status_code == 200, gen_resp.text
        rev = gen_resp.json()["revision"]
        assert rev["repairTurnsUsed"] == 2
        assert rev["validation"]["valid"] is False
        assert any(err["code"] == "POLICY_DENIED_WRITE_TASK" for err in rev["validation"]["errors"])

        # Also verify RunService.create_run preserves allowWrite=False under strict project.
        ro_wf = WorkflowDefinition(
            name="strict-ro-wf",
            version=1,
            policy=WorkflowPolicy(approval_profile=ApprovalProfile.AUTONOMOUS_READONLY),
            tasks=(
                WorkflowTaskTemplate(
                    logical_key="write-t",
                    title="Forbidden writer",
                    objective="Should stay blocked",
                    agent_profile_id="coder@v1",
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                        write_paths=("src/**",),
                    ),
                    gates=("scope", "schema"),
                ),
            ),
        )
        wf_resp = await client.post(
            "/api/v1/workflows",
            json={
                "projectId": strict_proj,
                "definition": ro_wf.model_dump(by_alias=True, mode="json"),
            },
            headers={"Idempotency-Key": "wf-ro-strict"},
        )
        assert wf_resp.status_code == 201, wf_resp.text
        run2_resp = await client.post(
            "/api/v1/runs",
            json={
                "projectId": strict_proj,
                "workflowDefinitionId": wf_resp.json()["workflow"]["id"],
                "goalRequest": "Verify scheduler denies write",
                "approvalProfile": ApprovalProfile.AUTONOMOUS_READONLY.value,
                "autoStart": True,
            },
            headers={"Idempotency-Key": "run-ro-strict"},
        )
        assert run2_resp.status_code == 201, run2_resp.text
        run2_id = str(run2_resp.json()["run"]["id"])
        await asyncio.sleep(0.2)
        ctx: AppContext = app.state.ctx
        run2_tasks = await ctx.tasks.list_tasks(run_id=run2_id)
        assert len(run2_tasks) == 1
        assert len(await ctx.tasks.list_attempts_for_task(run2_tasks[0].id)) == 0


# Verify CHAL-P3-03 & Review #5: multi-secret single lines leak zero secrets anywhere.
@pytest.mark.asyncio
async def test_chal_p3_03_security_gate_redacts_all_secrets_on_multi_secret_lines(
    tmp_path: Path,
) -> None:
    repo_path, _ = _init_git_repo(tmp_path)
    cfg = _make_config(tmp_path, approval_profile=ApprovalProfile.BALANCED)
    secrets_list = [
        "FirstPasswordValue99",
        "SecondSecretToken88",
        "ThirdPrivateHeaderSecret",
        "sk-proj-TestMultiSecret1234567890abcd",
        "s3cr3tUrlP4ssword",
    ]

    hold_post_replan = False

    def _script_resolver(spec: ThreadSpec | None, turn_input: TurnInput) -> FakeTurnScript | None:
        if turn_input.output_schema is not None:
            return None
        if hold_post_replan:
            return FakeTurnScript(wait_before_complete_seconds=10.0)
        cwd = Path(turn_input.cwd or (spec.cwd if spec is not None else repo_path))
        (cwd / "src" / "multi_leak.py").write_text(
            (
                f'password="{secrets_list[0]}" token="{secrets_list[1]}"\n'
                f'password="{secrets_list[2]}" -----BEGIN EC PRIVATE KEY-----\n'
                f'API="{secrets_list[3]}" URL="https://admin:{secrets_list[4]}@db.example.com/app"\n'
            ),
            encoding="utf-8",
        )
        return FakeTurnScript(agent_text="wrote multi_leak.py")

    adapter = FakeReplayAdapter(config=FakeScenarioConfig(), script_resolver=_script_resolver)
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
            headers={"Origin": "http://127.0.0.1:8765"},
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        proj_id = await _register_trusted_project(client, repo_path)
        ctx: AppContext = app.state.ctx

        wf_def = WorkflowDefinition(
            name="multi-secret-wf",
            version=1,
            tasks=(
                WorkflowTaskTemplate(
                    logical_key="sec-task",
                    title="Security Scan Task",
                    objective="Write file",
                    agent_profile_id="coder@v1",
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                        write_paths=("src/**",),
                    ),
                    gates=("scope", "security"),
                    budget=TaskBudget(max_attempts=1, max_turns_per_attempt=2),
                ),
            ),
        )
        wf_resp = await client.post(
            "/api/v1/workflows",
            json={
                "projectId": proj_id,
                "definition": wf_def.model_dump(by_alias=True, mode="json"),
            },
            headers={"Idempotency-Key": "wf-multi-sec"},
        )
        assert wf_resp.status_code == 201
        run_resp = await client.post(
            "/api/v1/runs",
            json={
                "projectId": proj_id,
                "workflowDefinitionId": wf_resp.json()["workflow"]["id"],
                "goalRequest": "Test multi-secret redaction",
                "autoStart": True,
            },
            headers={"Idempotency-Key": "run-multi-sec"},
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])

        async def _sec_gate_done() -> bool:
            gruns = await ctx.gates_repo.list_gate_runs(run_id=run_id)
            return any(g.gate_type == "security" for g in gruns)

        await _wait_until(_sec_gate_done, desc="security gate completed")
        sec_grun = next(
            g
            for g in await ctx.gates_repo.list_gate_runs(run_id=run_id)
            if g.gate_type == "security"
        )
        assert sec_grun.result == GateResult.FAIL.value
        assert len(sec_grun.findings) >= 6

        serialized_gate = json.dumps({"reason": sec_grun.reason, "findings": sec_grun.findings})
        assert "-----BEGIN EC PRIVATE KEY-----" not in serialized_gate
        for secret in secrets_list:
            assert secret not in serialized_gate

        assert sec_grun.evidence_artifact_id is not None
        art_meta = await ctx.artifacts.get_metadata(ctx.db, sec_grun.evidence_artifact_id)
        assert art_meta is not None
        art_text = await ctx.artifacts.read_text(art_meta.sha256)
        assert "-----BEGIN EC PRIVATE KEY-----" not in art_text
        for secret in secrets_list:
            assert secret not in art_text


# Verify CHAL-P3-04: RunSummary.blockingReasons preserves MANUAL_ACTION on planner/replan failure.
@pytest.mark.asyncio
async def test_chal_p3_04_run_summary_preserves_manual_action_blocking_reason(
    tmp_path: Path,
) -> None:
    repo_path, _ = _init_git_repo(tmp_path)
    cfg = _make_config(
        tmp_path,
        approval_profile=ApprovalProfile.BALANCED,
        max_replan_proposals_per_run=1,
        replan_cooldown_seconds=0,
    )
    adapter = FakeReplayAdapter(config=FakeScenarioConfig())
    pairing_urls: list[str] = []
    app = create_app(
        cfg,
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )

    for _ in range(3):
        adapter.enqueue_planner_script(FakeTurnScript(agent_text="{not valid json"))

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
            headers={"Origin": "http://127.0.0.1:8765"},
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        proj_id = await _register_trusted_project(client, repo_path)

        draft = await client.post(
            "/api/v1/runs/draft",
            json={"projectId": proj_id, "goalRequest": "Trigger failed repair loop"},
            headers={"Idempotency-Key": "draft-ma"},
        )
        assert draft.status_code == 201
        run_id = str(draft.json()["run"]["id"])

        gen = await client.post(
            f"/api/v1/runs/{run_id}/plan/generate",
            json={},
            headers={"Idempotency-Key": "gen-ma"},
        )
        assert gen.status_code == 200
        assert gen.json()["run"]["status"] == RunStatus.DRAFT.value
        assert BlockingReason.MANUAL_ACTION.value in gen.json()["run"]["blockingReasons"]

        detail = await client.get(f"/api/v1/runs/{run_id}")
        assert detail.status_code == 200
        assert BlockingReason.MANUAL_ACTION.value in detail.json()["run"]["blockingReasons"]


# Verify CHAL-P3-05 & Review #1: SnapshotService deduplicates same hash and isolates distinct.
@pytest.mark.asyncio
async def test_chal_p3_05_concurrent_snapshot_builds_deduplicate_and_avoid_branch_collision(
    tmp_path: Path,
) -> None:
    repo_path, base_sha = _init_git_repo(tmp_path)
    cfg = _make_config(tmp_path, approval_profile=ApprovalProfile.BALANCED)

    hold_post_replan = False

    def _script_resolver(spec: ThreadSpec | None, turn_input: TurnInput) -> FakeTurnScript | None:
        if turn_input.output_schema is not None:
            return None
        if hold_post_replan:
            return FakeTurnScript(wait_before_complete_seconds=10.0)
        cwd = Path(turn_input.cwd or (spec.cwd if spec is not None else repo_path))
        if "Task A" in turn_input.text:
            (cwd / "src" / "a.py").write_text("A = 1\n", encoding="utf-8")
            return FakeTurnScript(agent_text="a")
        if "Task B" in turn_input.text:
            (cwd / "src" / "b.py").write_text("B = 2\n", encoding="utf-8")
            return FakeTurnScript(agent_text="b")
        return FakeTurnScript(agent_text="d")

    adapter = FakeReplayAdapter(config=FakeScenarioConfig(), script_resolver=_script_resolver)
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
            headers={"Origin": "http://127.0.0.1:8765"},
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        proj_id = await _register_trusted_project(client, repo_path)
        ctx: AppContext = app.state.ctx

        wf_def = WorkflowDefinition(
            name="snap-conc-wf",
            version=1,
            tasks=(
                WorkflowTaskTemplate(
                    logical_key="task-a",
                    title="Task A",
                    objective="Write src/a.py",
                    agent_profile_id="coder@v1",
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                        write_paths=("src/a.py",),
                    ),
                    gates=("scope", "schema"),
                ),
                WorkflowTaskTemplate(
                    logical_key="task-b",
                    title="Task B",
                    objective="Write src/b.py",
                    agent_profile_id="coder@v1",
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                        write_paths=("src/b.py",),
                    ),
                    gates=("scope", "schema"),
                ),
                WorkflowTaskTemplate(
                    logical_key="task-d",
                    title="Task D",
                    objective="Consume A and B",
                    agent_profile_id="coder@v1",
                    depends_on=(
                        TaskDependency(task_id="task-a", condition=DependencyCondition.CODE),
                        TaskDependency(task_id="task-b", condition=DependencyCondition.CODE),
                    ),
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                        write_paths=("src/d.py",),
                    ),
                    gates=("scope", "schema"),
                ),
            ),
        )
        wf_resp = await client.post(
            "/api/v1/workflows",
            json={
                "projectId": proj_id,
                "definition": wf_def.model_dump(by_alias=True, mode="json"),
            },
            headers={"Idempotency-Key": "wf-snap-conc"},
        )
        run_resp = await client.post(
            "/api/v1/runs",
            json={
                "projectId": proj_id,
                "workflowDefinitionId": wf_resp.json()["workflow"]["id"],
                "goalRequest": "Concurrent snapshot probes",
                "autoStart": True,
            },
            headers={"Idempotency-Key": "run-snap-conc"},
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])

        async def _all_done() -> bool:
            tasks = await ctx.tasks.list_tasks(run_id=run_id)
            return bool(tasks) and all(t.status is TaskStatus.COMPLETED for t in tasks)

        await _wait_until(_all_done, desc="initial workflow completion")
        tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        initial_snaps = await ctx.snapshots_repo.list_snapshots_for_run(run_id)
        assert len(initial_snaps) == 1
        snap0 = initial_snaps[0]

        # Mark initial snapshot STALE, then invoke ensure_snapshot concurrently with identical hash.
        async with ctx.db.write_tx() as tx:
            await ctx.snapshots_repo.mark_snapshots_stale(tx, [snap0.id], reason="probe dedup")
        run_obj = await ctx.projects.get_run(run_id)
        assert run_obj is not None

        res1, res2 = await asyncio.gather(
            ctx.snapshot_service.ensure_snapshot(
                run=run_obj,
                upstream_set_hash=snap0.upstream_set_hash,
                upstream_tasks=[tasks["task-a"], tasks["task-b"]],
            ),
            ctx.snapshot_service.ensure_snapshot(
                run=run_obj,
                upstream_set_hash=snap0.upstream_set_hash,
                upstream_tasks=[tasks["task-a"], tasks["task-b"]],
            ),
        )
        assert res1.id == res2.id
        assert res1.state == IntegrationSnapshotState.READY.value

        # Now invoke concurrent builds with DISTINCT upstream_set_hash values on the same run.
        hash_x = "sha256:" + ("1" * 64)
        hash_y = "sha256:" + ("2" * 64)
        snap_x, snap_y = await asyncio.gather(
            ctx.snapshot_service.ensure_snapshot(
                run=run_obj,
                upstream_set_hash=hash_x,
                upstream_tasks=[tasks["task-a"]],
            ),
            ctx.snapshot_service.ensure_snapshot(
                run=run_obj,
                upstream_set_hash=hash_y,
                upstream_tasks=[tasks["task-b"]],
            ),
        )
        assert snap_x.id != snap_y.id
        assert snap_x.branch_ref != snap_y.branch_ref
        assert snap_x.state == IntegrationSnapshotState.READY.value
        assert snap_y.state == IntegrationSnapshotState.READY.value
        assert snap_x.base_sha == base_sha


# Verify CHAL-P3-06: extract_planner_proposal_json skips earlier python fenced block with braces.
def test_chal_p3_06_extract_planner_json_handles_earlier_python_block() -> None:
    valid_json = _make_proposal(name="fenced-ok").model_dump_json(by_alias=True)
    mixed = (
        "Here is an example:\n"
        "```python\n"
        "evil = {'cmd': 'rm -rf /'}\n"
        "```\n\n"
        "And here is the validated plan:\n"
        f"```json\n{valid_json}\n```\n"
    )
    parsed = extract_planner_proposal_json(mixed)
    assert parsed.workflow.name == "fenced-ok"


# Verify Review #2: approve_replan modifying COMPLETED upstream marks downstream & snapshots STALE.
@pytest.mark.asyncio
async def test_review_2_approve_replan_modifying_completed_upstream_propagates_stale(
    tmp_path: Path,
) -> None:
    repo_path, _ = _init_git_repo(tmp_path)
    cfg = _make_config(tmp_path, approval_profile=ApprovalProfile.BALANCED)

    hold_post_replan = False

    def _script_resolver(spec: ThreadSpec | None, turn_input: TurnInput) -> FakeTurnScript | None:
        if turn_input.output_schema is not None:
            return None
        if hold_post_replan:
            return FakeTurnScript(wait_before_complete_seconds=10.0)
        cwd = Path(turn_input.cwd or (spec.cwd if spec is not None else repo_path))
        if "Task A" in turn_input.text:
            (cwd / "src" / "a.py").write_text("A = 1\n", encoding="utf-8")
            return FakeTurnScript(agent_text="a")
        if "Task B" in turn_input.text:
            (cwd / "src" / "b.py").write_text("B = 1\n", encoding="utf-8")
            return FakeTurnScript(agent_text="b")
        return FakeTurnScript(agent_text="ok")

    adapter = FakeReplayAdapter(config=FakeScenarioConfig(), script_resolver=_script_resolver)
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
            headers={"Origin": "http://127.0.0.1:8765"},
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        proj_id = await _register_trusted_project(client, repo_path)
        ctx: AppContext = app.state.ctx

        task_a_v1 = WorkflowTaskTemplate(
            logical_key="task-a",
            title="Task A",
            objective="Write src/a.py v1",
            agent_profile_id="coder@v1",
            scope=TaskScope(workspace_mode=WorkspaceMode.ISOLATED_WRITE, write_paths=("src/a.py",)),
            gates=("scope", "schema"),
        )
        task_b_unchanged = WorkflowTaskTemplate(
            logical_key="task-b",
            title="Task B",
            objective="Consume A via code",
            agent_profile_id="coder@v1",
            depends_on=(TaskDependency(task_id="task-a", condition=DependencyCondition.CODE),),
            scope=TaskScope(workspace_mode=WorkspaceMode.ISOLATED_WRITE, write_paths=("src/b.py",)),
            gates=("scope", "schema"),
        )
        wf_def = WorkflowDefinition(
            name="replan-stale-wf",
            version=1,
            tasks=(task_a_v1, task_b_unchanged),
        )
        wf_resp = await client.post(
            "/api/v1/workflows",
            json={
                "projectId": proj_id,
                "definition": wf_def.model_dump(by_alias=True, mode="json"),
            },
            headers={"Idempotency-Key": "wf-rep-stale"},
        )
        run_resp = await client.post(
            "/api/v1/runs",
            json={
                "projectId": proj_id,
                "workflowDefinitionId": wf_resp.json()["workflow"]["id"],
                "goalRequest": "Test replan stale cascade",
                "autoStart": True,
            },
            headers={"Idempotency-Key": "run-rep-stale"},
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])

        async def _both_done() -> bool:
            tasks = await ctx.tasks.list_tasks(run_id=run_id)
            return bool(tasks) and all(t.status is TaskStatus.COMPLETED for t in tasks)

        await _wait_until(_both_done, desc="task-a and task-b completed")

        # Replan proposal modifies ONLY task-a's objective; task-b stays unchanged.
        task_a_v2 = task_a_v1.model_copy(update={"objective": "Write src/a.py v2 with new API"})
        prop_v2 = _make_proposal(name="replan-stale-wf", tasks=(task_a_v2, task_b_unchanged))
        adapter.enqueue_planner_script(
            FakeTurnScript(agent_text=prop_v2.model_dump_json(by_alias=True))
        )

        # Keep new runs of task-a waiting so we can observe task-b & snapshot STALE state cleanly.
        hold_post_replan = True

        replan_resp = await client.post(
            f"/api/v1/runs/{run_id}/replan",
            json={"triggerType": "user_request", "reason": "Update task-a objective"},
            headers={"Idempotency-Key": "replan-up"},
        )
        assert replan_resp.status_code == 200, replan_resp.text
        prop_id = str(replan_resp.json()["proposal"]["id"])

        approve_resp = await client.post(
            f"/api/v1/runs/{run_id}/replan/{prop_id}/approve",
            json={"reason": "Apply upstream modification"},
            headers={"Idempotency-Key": "approve-replan-up"},
        )
        assert approve_resp.status_code == 200, approve_resp.text

        tasks_after = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        assert tasks_after["task-a"].status in {
            TaskStatus.STALE,
            TaskStatus.READY,
            TaskStatus.RESERVED,
            TaskStatus.RUNNING,
        }
        assert tasks_after["task-b"].status is TaskStatus.STALE
        snaps_after = await ctx.snapshots_repo.list_snapshots_for_run(run_id)
        assert snaps_after and all(
            s.state == IntegrationSnapshotState.STALE.value for s in snaps_after
        )


# Verify Review #3: Handoff transfers remaining wall-time to attempt.deadline_at and rejects 0s.
@pytest.mark.asyncio
async def test_review_3_handoff_propagates_remaining_wall_time_and_rejects_expired(
    tmp_path: Path,
) -> None:
    repo_path, _ = _init_git_repo(tmp_path)
    cfg = _make_config(tmp_path, approval_profile=ApprovalProfile.BALANCED)

    turn_counter = 0

    def _script_resolver(spec: ThreadSpec | None, turn_input: TurnInput) -> FakeTurnScript | None:
        nonlocal turn_counter
        if turn_input.output_schema is not None:
            return None
        turn_counter += 1
        if turn_counter == 1:
            return FakeTurnScript(wait_before_complete_seconds=15.0)
        return FakeTurnScript(agent_text="handoff done")

    adapter = FakeReplayAdapter(config=FakeScenarioConfig(), script_resolver=_script_resolver)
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
            headers={"Origin": "http://127.0.0.1:8765"},
        ) as client,
    ):
        await _pair_client(client, pairing_urls)
        proj_id = await _register_trusted_project(client, repo_path)
        ctx: AppContext = app.state.ctx

        wf_def = WorkflowDefinition(
            name="wall-handoff-wf",
            version=1,
            tasks=(
                WorkflowTaskTemplate(
                    logical_key="task-1",
                    title="Wall Time Task",
                    objective="Run with remaining wall time",
                    agent_profile_id="coder@v1",
                    scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY),
                    gates=("schema",),
                    budget=TaskBudget(
                        max_attempts=3,
                        max_turns_per_attempt=4,
                        max_wall_time_seconds=100,
                    ),
                ),
            ),
        )
        wf_resp = await client.post(
            "/api/v1/workflows",
            json={
                "projectId": proj_id,
                "definition": wf_def.model_dump(by_alias=True, mode="json"),
            },
            headers={"Idempotency-Key": "wf-wall"},
        )
        run_resp = await client.post(
            "/api/v1/runs",
            json={
                "projectId": proj_id,
                "workflowDefinitionId": wf_resp.json()["workflow"]["id"],
                "goalRequest": "Test wall time handoff",
                "autoStart": True,
            },
            headers={"Idempotency-Key": "run-wall"},
        )
        run_id = str(run_resp.json()["run"]["id"])

        async def _t1_running() -> bool:
            tasks = await ctx.tasks.list_tasks(run_id=run_id)
            return bool(tasks) and tasks[0].status is TaskStatus.RUNNING

        await _wait_until(_t1_running, desc="task-1 running")
        task_1 = (await ctx.tasks.list_tasks(run_id=run_id))[0]
        att_1 = (await ctx.tasks.list_attempts_for_task(task_1.id))[0]

        # Backdate att_1.created_at by 60s so remaining wall time is ~40s (well below 100s).
        created_ms = int((datetime.now(UTC) - timedelta(seconds=60)).timestamp() * 1000)
        async with ctx.db.write_tx() as tx:
            await tx.execute(
                "UPDATE attempts SET created_at_ms = ? WHERE id = ?",
                (created_ms, att_1.id),
            )

        hnd_resp = await client.post(
            f"/api/v1/tasks/{task_1.id}/handoff",
            json={"reason": "Verify wall-time propagation"},
            headers={"Idempotency-Key": "hnd-wall-1"},
        )
        assert hnd_resp.status_code == 200, hnd_resp.text
        rem_wall = int(
            hnd_resp.json()["handoff"]["bundle"]["remainingBudget"]["wallTimeRemainingSeconds"]
        )
        assert 30 <= rem_wall <= 45

        async def _att2_created() -> bool:
            atts = await ctx.tasks.list_attempts_for_task(task_1.id)
            return len(atts) >= 2

        await _wait_until(_att2_created, desc="attempt 2 created")
        att_2 = (await ctx.tasks.list_attempts_for_task(task_1.id))[1]
        assert att_2.deadline_at is not None
        att2_budget_secs = (att_2.deadline_at - att_2.created_at).total_seconds()
        assert 25.0 <= att2_budget_secs <= 50.0, (
            f"Expected deadline_at ~{rem_wall}s from created_at, got {att2_budget_secs:.1f}s"
        )

        # Wait for att_2 to settle, then backdate total elapsed >= 100s and verify handoff rejects.
        async def _t1_done() -> bool:
            t = await ctx.tasks.get_task(task_1.id)
            return t is not None and t.status is TaskStatus.COMPLETED

        await _wait_until(_t1_done, desc="task-1 completed")
        expired_ms = int((datetime.now(UTC) - timedelta(seconds=120)).timestamp() * 1000)
        async with ctx.db.write_tx() as tx:
            await tx.execute(
                "UPDATE attempts SET created_at_ms = ? WHERE id = ?",
                (expired_ms, att_1.id),
            )
            t_cur = await ctx.tasks.get_task(task_1.id)
            assert t_cur is not None
            await ctx.tasks.update_task_status(
                tx, t_cur.id, expected_version=t_cur.version, status=TaskStatus.STALE
            )

        hnd_expired = await client.post(
            f"/api/v1/tasks/{task_1.id}/handoff",
            json={"reason": "Wall time exhausted"},
            headers={"Idempotency-Key": "hnd-wall-expired"},
        )
        assert hnd_expired.status_code in {409, 422, 429}, hnd_expired.text
        assert hnd_expired.json()["error"]["code"] == "BUDGET_EXCEEDED"
