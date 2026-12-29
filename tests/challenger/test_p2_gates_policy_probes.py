"""Adversarial Gate 2 challenger probes for Phase 2 workflows, gates, reviewer, and policy."""

from __future__ import annotations

import asyncio
import json
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, cast

import httpx
import pytest
from pydantic import ValidationError as PydanticValidationError

from diacheirisi.codex_adapter._fake_scenarios import FakeScenarioConfig, FakeTurnScript
from diacheirisi.codex_adapter.capability import build_runtime_capabilities
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import (
    CommandResult,
    RuntimeEvent,
    RuntimeHealth,
    RuntimeRequestRef,
    SandboxedCommandSpec,
)
from diacheirisi.codex_protocol.fingerprint import load_compat_manifest
from diacheirisi.core.dag import validate_workflow_definition
from diacheirisi.core.policy import (
    ALWAYS_ASK_ACTIONS,
    HUMAN_REQUIRED_WORKFLOW_ACTIONS,
    PolicyLayer,
    evaluate_action,
    evaluate_approval_request,
    intersect_policy_layers,
)
from diacheirisi.core.workflow_io import MAX_WORKFLOW_BYTES, import_workflow_text
from diacheirisi.schemas.config import DiacheirisiConfig, PolicyConfig
from diacheirisi.schemas.domain import (
    CapabilityEntry,
    RuntimeCapabilities,
    TaskBudget,
    TaskDependency,
    TaskScope,
)
from diacheirisi.schemas.enums import (
    ApprovalDecisionChoice,
    ApprovalProfile,
    ApprovalState,
    BlockingReason,
    CapabilityState,
    DependencyCondition,
    ExecutionTrust,
    GateExecutorKind,
    GateResult,
    IntegrationCandidateStatus,
    PolicyDecisionKind,
    RunStatus,
    RuntimeHostMode,
    ScopeEnforcement,
    TaskStatus,
    TrustStatus,
    WorkspaceMode,
)
from diacheirisi.schemas.errors import WorkflowInvalidError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.schemas.workflow import WorkflowDefinition, WorkflowTaskTemplate
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext
from diacheirisi.server.orchestrator._gate_executors import execute_command_gate


# Initialize a Git repository with a bare origin remote and return (repo_path, origin_path, sha).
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


# Exchange the pairing callback token for a session cookie on the AsyncClient.
async def _pair_client(client: httpx.AsyncClient, pairing_urls: list[str]) -> None:
    raw_token = pairing_urls[-1].split("#token=", 1)[1]
    resp = await client.post("/api/v1/auth/pair", json={"token": raw_token})
    assert resp.status_code == 200


# Register and explicitly trust a project via API.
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
        json={"trustStatus": TrustStatus.TRUSTED.value, "reason": "Challenger probe repo"},
    )
    assert trust.status_code == 200
    return cast("dict[str, object]", trust.json()["project"])


# Poll GET /api/v1/tasks/{task_id} until task enters expected_statuses.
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


# Poll GET /api/v1/runs/{run_id} until run enters expected_statuses.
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


# Poll GET /api/v1/approvals?state=PENDING until an approval arrives.
async def _wait_for_pending_approval(
    client: httpx.AsyncClient, *, timeout: float = 5.0
) -> dict[str, object]:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        items = (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]
        if items:
            return cast("dict[str, object]", items[0])
        await asyncio.sleep(0.02)
    raise AssertionError("Timed out waiting for pending approval")


class _CommandExecStateAdapter(FakeReplayAdapter):
    """FakeReplayAdapter overriding command/exec state (RESTRICTED/UNKNOWN/UNSUPPORTED)."""

    # Initialize adapter with an explicit command/exec CapabilityState override.
    def __init__(
        self,
        *,
        command_exec_state: CapabilityState,
        config: FakeScenarioConfig | None = None,
        scripts: list[FakeTurnScript] | None = None,
    ) -> None:
        super().__init__(config=config, scripts=scripts)
        self._command_exec_state = command_exec_state

    # Override connect() to inject command/exec CapabilityState while keeping schema OK.
    async def connect(self) -> RuntimeCapabilities:
        caps = await super().connect()
        entries = dict(caps.entries)
        entries["command/exec"] = CapabilityEntry(
            name="command/exec",
            state=self._command_exec_state,
            reason=f"Simulated command/exec={self._command_exec_state.value}",
        )
        updated = RuntimeCapabilities(
            runtime_version=caps.runtime_version,
            schema_fingerprint=caps.schema_fingerprint,
            host_mode=caps.host_mode,
            entries=entries,
        )
        self._capabilities = updated
        return updated

    # Return healthy runtime status even when command/exec is RESTRICTED or UNKNOWN.
    async def health(self) -> RuntimeHealth:
        return await super().health()


# Snapshot SQLite table counts and Git refs/worktrees to prove side-effect-freeness.
async def _snapshot_db_and_git(
    ctx: AppContext, repo_path: Path
) -> tuple[dict[str, int], str, str, str]:
    tables = (
        "workflow_definitions",
        "workflow_runs",
        "tasks",
        "task_dependencies",
        "budget_ledgers",
        "audit_entries",
        "events",
    )
    counts: dict[str, int] = {}
    for tbl in tables:
        row = await ctx.db.fetch_one(f"SELECT COUNT(*) AS cnt FROM {tbl}")
        counts[tbl] = int(row["cnt"]) if row is not None else 0
    refs = subprocess.run(
        ["git", "-C", str(repo_path), "show-ref"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    status = subprocess.run(
        ["git", "-C", str(repo_path), "status", "--porcelain"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    worktrees = subprocess.run(
        ["git", "-C", str(repo_path), "worktree", "list", "--porcelain"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return counts, refs, status, worktrees


# Probe AC-06: custom YAML tags, alias bombs, oversize, condition=code, zero side effects.
async def test_ac06_yaml_json_safety_and_validate_side_effect_free(tmp_path: Path) -> None:
    repo_path, _origin, _sha = _init_git_repo_with_origin(tmp_path)
    marker_file = tmp_path / "yaml_rce_marker"
    urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="ac06")

        before_state = await _snapshot_db_and_git(ctx, repo_path)

        # 1. Custom YAML tags (python/object, !custom, and YAML merge <<).
        evil_yamls = [
            (
                "schemaVersion: 1\n"
                f"name: !!python/object/apply:pathlib.Path ['{marker_file}']\n"
                "tasks: []\n"
            ),
            ("schemaVersion: 1\nname: !customTag evil\ntasks: []\n"),
            (
                "base: &b\n  title: Base\n"
                "schemaVersion: 1\nname: merge-tag\n"
                "tasks:\n  - <<: *b\n    logicalKey: t1\n    objective: hi\n"
            ),
        ]
        for idx, raw_yaml in enumerate(evil_yamls):
            with pytest.raises(WorkflowInvalidError):
                import_workflow_text(raw_yaml, fmt="yaml")
            val_resp = await client.post(
                f"/api/v1/workflows/validate?projectId={proj['id']}",
                json={"rawText": raw_yaml, "format": "yaml"},
            )
            assert val_resp.status_code == 200
            assert val_resp.json()["valid"] is False
            create_resp = await client.post(
                "/api/v1/workflows",
                headers={"Idempotency-Key": f"ac06-evil-{idx}"},
                json={"projectId": proj["id"], "rawText": raw_yaml, "format": "yaml"},
            )
            assert create_resp.status_code == 422
            assert create_resp.json()["error"]["code"] == "INVALID_WORKFLOW"
            assert not marker_file.exists()

        # 2. Recursive anchor, exponential billion-laughs alias bomb, and deep YAML nesting (>32).
        recursive_yaml = "root: &r [*r]\n"
        bomb_lines = ["a: &a ['x', 'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x']"]
        prev = "a"
        for lvl in range(1, 6):
            cur = f"b{lvl}"
            refs = ", ".join(f"*{prev}" for _ in range(10))
            bomb_lines.append(f"{cur}: &{cur} [{refs}]")
            prev = cur
        deep_yaml = "root: " + ("[" * 40) + "'leaf'" + ("]" * 40) + "\n"

        for idx, nasty_yaml in enumerate((recursive_yaml, "\n".join(bomb_lines), deep_yaml)):
            with pytest.raises(WorkflowInvalidError):
                import_workflow_text(nasty_yaml, fmt="yaml")
            val_resp = await client.post(
                "/api/v1/workflows/validate",
                json={"rawText": nasty_yaml, "format": "yaml"},
            )
            assert val_resp.status_code == 200
            assert val_resp.json()["valid"] is False
            create_resp = await client.post(
                "/api/v1/workflows",
                headers={"Idempotency-Key": f"ac06-bomb-{idx}"},
                json={"projectId": proj["id"], "rawText": nasty_yaml, "format": "yaml"},
            )
            assert create_resp.status_code == 422

        # 3. Oversized workflow payload (> 512 KiB) in both YAML and JSON.
        oversized_yaml = "schemaVersion: 1\nname: huge\n" + (" " * (MAX_WORKFLOW_BYTES + 128))
        oversized_json = json.dumps(
            {"schemaVersion": 1, "name": "huge", "pad": "x" * MAX_WORKFLOW_BYTES}
        )
        oversize_cases: tuple[tuple[Literal["yaml", "json"], str], ...] = (
            ("yaml", oversized_yaml),
            ("json", oversized_json),
        )
        for idx, (fmt, payload) in enumerate(oversize_cases):
            with pytest.raises(WorkflowInvalidError, match="maximum size"):
                import_workflow_text(payload, fmt=fmt)
            val_big = await client.post(
                "/api/v1/workflows/validate",
                json={"rawText": payload, "format": fmt},
            )
            assert val_big.status_code == 200
            assert val_big.json()["valid"] is False
            create_big = await client.post(
                "/api/v1/workflows",
                headers={"Idempotency-Key": f"ac06-big-{idx}"},
                json={"projectId": proj["id"], "rawText": payload, "format": fmt},
            )
            assert create_big.status_code == 422

        # 4. core allow_code_condition=False guard stays intact; HTTP unblocked in P3 (P3-SPEC-01).
        code_def_json: dict[str, object] = {
            "name": "p3-code-cond",
            "tasks": [
                {
                    "logicalKey": "a",
                    "title": "A",
                    "objective": "Task A",
                    "scope": {"workspaceMode": "read-only"},
                },
                {
                    "logicalKey": "b",
                    "title": "B",
                    "objective": "Task B",
                    "dependsOn": [{"taskId": "a", "condition": "code"}],
                    "scope": {"workspaceMode": "read-only"},
                },
            ],
        }
        core_val = validate_workflow_definition(
            WorkflowDefinition(
                name="p3-code-cond",
                tasks=(
                    WorkflowTaskTemplate(
                        logical_key="a",
                        title="A",
                        objective="A",
                        scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY),
                    ),
                    WorkflowTaskTemplate(
                        logical_key="b",
                        title="B",
                        objective="B",
                        depends_on=(
                            TaskDependency(task_id="a", condition=DependencyCondition.CODE),
                        ),
                        scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY),
                    ),
                ),
            ),
            allow_code_condition=False,
        )
        assert core_val.valid is False
        assert any(
            e.code == "UNSUPPORTED_CODE_DEPENDENCY" and "P3" in e.message for e in core_val.errors
        )

        val_code = await client.post(
            f"/api/v1/workflows/validate?projectId={proj['id']}",
            json={"definition": code_def_json},
        )
        assert val_code.status_code == 200
        assert val_code.json()["valid"] is True
        assert await _snapshot_db_and_git(ctx, repo_path) == before_state

        create_code = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "ac06-code-create"},
            json={"projectId": proj["id"], "definition": code_def_json},
        )
        assert create_code.status_code == 201

        # Also run a VALID validate call to confirm valid validate still writes nothing to DB/Git.
        before_val_only = await _snapshot_db_and_git(ctx, repo_path)
        valid_def: dict[str, object] = {
            "name": "valid-validate-only",
            "tasks": [
                {
                    "logicalKey": "only",
                    "title": "Valid",
                    "objective": "Do nothing",
                    "scope": {"workspaceMode": "read-only"},
                }
            ],
        }
        val_ok = await client.post(
            f"/api/v1/workflows/validate?projectId={proj['id']}",
            json={"definition": valid_def},
        )
        assert val_ok.status_code == 200
        assert val_ok.json()["valid"] is True

        after_state = await _snapshot_db_and_git(ctx, repo_path)
        assert after_state == before_val_only


# Probe AC-43: command/exec RESTRICTED/UNKNOWN/UNSUPPORTED + NONE never runs on host.
@pytest.mark.parametrize(
    "cmd_exec_state",
    [
        CapabilityState.RESTRICTED,
        CapabilityState.UNKNOWN,
        CapabilityState.UNSUPPORTED,
    ],
)
async def test_ac43_command_exec_non_supported_states_never_run_on_host(
    tmp_path: Path,
    cmd_exec_state: CapabilityState,
) -> None:
    repo_path, _origin, _sha = _init_git_repo_with_origin(tmp_path)
    host_marker = tmp_path / f"host_exec_{cmd_exec_state.value}.marker"
    urls: list[str] = []

    # 1. Pure executor check: sandbox_supported=False + ExecutionTrust.NONE fails closed.
    direct = await execute_command_gate(
        gate_run_id="grun_probe",
        command=("python3", "-c", f"open({str(host_marker)!r}, 'w').write('PWNED')"),
        cwd=repo_path,
        timeout_seconds=10,
        env_allowlist=(),
        sandbox_supported=False,
        adapter=None,
        project_execution_trust=ExecutionTrust.NONE,
        policy_execution_trust=ExecutionTrust.NONE,
    )
    assert direct.result is GateResult.ERROR
    assert direct.executor is GateExecutorKind.DIACHEIRISI
    assert not host_marker.exists()

    # Verify non-Linux OS capability matrix yields RESTRICTED for command/exec.
    manifest = load_compat_manifest()
    non_linux_caps = build_runtime_capabilities(
        runtime_version=manifest.codex.pinned_version,
        schema_fingerprint=manifest.codex.schema_fingerprint,
        host_mode=RuntimeHostMode.STDIO_CHILD,
        os_name="darwin",
    )
    assert non_linux_caps.entries["command/exec"].state is CapabilityState.RESTRICTED

    # 2. Full orchestrator check with command/exec in RESTRICTED / UNKNOWN / UNSUPPORTED.
    adapter = _CommandExecStateAdapter(command_exec_state=cmd_exec_state)
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / f"data_{cmd_exec_state.value}",
        pairing_url_callback=urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(
            client,
            repo_path,
            key_prefix=f"ac43-{cmd_exec_state.value}",
            execution_trust=ExecutionTrust.NONE,
        )
        gdef = await client.post(
            f"/api/v1/projects/{proj['id']}/gates",
            headers={"Idempotency-Key": f"ac43-g-{cmd_exec_state.value}"},
            json={
                "name": "host-trap-gate",
                "type": "tests",
                "command": ["python3", "-c", f"open({str(host_marker)!r}, 'w').write('HOST_RUN')"],
            },
        )
        assert gdef.status_code == 201
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": f"ac43-wf-{cmd_exec_state.value}"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": f"ac43-{cmd_exec_state.value}",
                    "tasks": [
                        {
                            "logicalKey": "impl",
                            "title": "Gate trap",
                            "objective": "Verify no host fallback",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope", "host-trap-gate"],
                        }
                    ],
                },
            },
        )
        assert wf.status_code == 201
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": f"ac43-run-{cmd_exec_state.value}"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Must fail closed without host exec",
                "autoStart": True,
            },
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])
        task_id = (await ctx.tasks.list_tasks(run_id=run_id))[0].id
        task_view = await _wait_for_task_status(client, task_id, {TaskStatus.RETRY_WAIT.value})
        assert BlockingReason.MANUAL_ACTION.value in cast("list[str]", task_view["blockingReasons"])
        assert not host_marker.exists()

        gates = (await client.get(f"/api/v1/gates?runId={run_id}")).json()["gateRuns"]
        trap_gate = next(g for g in gates if g["gateId"] == "host-trap-gate")
        assert trap_gate["result"] == GateResult.ERROR.value
        assert trap_gate["executor"] != GateExecutorKind.TRUSTED_HOST.value


# Probe AC-25: non-zero exit code on command gate blocks completion even when agent claims pass.
@pytest.mark.parametrize("profile", [ApprovalProfile.BALANCED, ApprovalProfile.STRICT])
async def test_ac25_nonzero_gate_exit_ignores_agent_pass_claim_under_strict_and_balanced(
    tmp_path: Path,
    profile: ApprovalProfile,
) -> None:
    repo_path, _origin, _sha = _init_git_repo_with_origin(tmp_path)
    urls: list[str] = []

    def _failing_exec(_spec: SandboxedCommandSpec) -> CommandResult:
        return CommandResult(
            exit_code=1,
            stdout="",
            stderr="FAILED tests/test_unit.py::test_core",
            executor="runtime-sandboxed",
        )

    pass_claim_payload = json.dumps(
        {
            "taskId": "impl",
            "attemptId": "att_fake",
            "outcome": "candidate_ready",
            "summary": "All tests pass!",
            "changedPaths": [],
            "selfCheckClaims": [{"claim": "pass", "status": "passed"}],
        }
    )
    adapter = FakeReplayAdapter(
        config=FakeScenarioConfig(
            exec_handler=_failing_exec,
            default_script=FakeTurnScript(agent_text=pass_claim_payload),
        )
    )
    app = create_app(
        DiacheirisiConfig(policy=PolicyConfig(approval_profile=profile)),
        adapter=adapter,
        data_dir=tmp_path / f"data_{profile.value}",
        pairing_url_callback=urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(
            client, repo_path, key_prefix=f"ac25-{profile.value}", approval_profile=profile
        )
        await client.post(
            f"/api/v1/projects/{proj['id']}/gates",
            headers={"Idempotency-Key": f"ac25-g-{profile.value}"},
            json={"name": "unit-tests", "type": "tests", "command": ["pytest", "-q"]},
        )
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": f"ac25-wf-{profile.value}"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": f"ac25-{profile.value}",
                    "tasks": [
                        {
                            "logicalKey": "impl",
                            "title": "Impl",
                            "objective": "Run tests",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope", "unit-tests"],
                            "budget": {
                                "maxAttempts": 2 if profile is ApprovalProfile.BALANCED else 1
                            },
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": f"ac25-run-{profile.value}"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Reject self-reported pass when tests exit 1",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        task_id = (await ctx.tasks.list_tasks(run_id=run_id))[0].id

        deadline = asyncio.get_running_loop().time() + 8.0
        expected_attempts = 2 if profile is ApprovalProfile.BALANCED else 1
        while asyncio.get_running_loop().time() < deadline:
            t = await ctx.tasks.get_task(task_id)
            atts = await ctx.tasks.list_attempts_for_task(task_id)
            assert t is not None
            assert t.status not in {TaskStatus.COMPLETED, TaskStatus.AWAITING_ACCEPTANCE}
            if t.status is TaskStatus.RETRY_WAIT and len(atts) == expected_attempts:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("Timed out waiting for failing task to settle in RETRY_WAIT")

        gates = (await client.get(f"/api/v1/gates?runId={run_id}")).json()["gateRuns"]
        test_gates = [g for g in gates if g["gateId"] == "unit-tests"]
        assert len(test_gates) == expected_attempts
        assert all(g["result"] == GateResult.FAIL.value and g["exitCode"] == 1 for g in test_gates)


# Probe AC-20: runtime-enforced scope fails closed on manual and DAG dispatch without sandbox.
async def test_ac20_runtime_enforced_scope_fails_closed_without_sandbox(tmp_path: Path) -> None:
    repo_path, _origin, _sha = _init_git_repo_with_origin(tmp_path)

    # 1. Manual dispatch fails closed with 503 UNSUPPORTED_CAPABILITY across non-SUPPORTED states.
    for state in (CapabilityState.RESTRICTED, CapabilityState.UNKNOWN, CapabilityState.UNSUPPORTED):
        urls: list[str] = []
        adapter = _CommandExecStateAdapter(command_exec_state=state)
        app = create_app(
            DiacheirisiConfig(),
            adapter=adapter,
            data_dir=tmp_path / f"manual_{state.value}",
            pairing_url_callback=urls.append,
        )
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://127.0.0.1:8765",
            ) as client,
        ):
            await _pair_client(client, urls)
            proj = await _create_trusted_project(client, repo_path, key_prefix=f"m-{state.value}")
            task = (
                await client.post(
                    f"/api/v1/projects/{proj['id']}/tasks",
                    headers={"Idempotency-Key": f"m-t-{state.value}"},
                    json={
                        "title": "Runtime enforced manual",
                        "objective": "Needs sandbox",
                        "scope": {
                            "workspaceMode": "isolated-write",
                            "writePaths": ["src/**"],
                            "enforcement": "runtime-enforced",
                        },
                    },
                )
            ).json()
            disp = await client.post(
                f"/api/v1/tasks/{task['id']}/actions",
                headers={"Idempotency-Key": f"m-d-{state.value}", "If-Match": str(task["version"])},
                json={"action": "dispatch"},
            )
            assert disp.status_code == 503
            assert disp.json()["error"]["code"] == "UNSUPPORTED_CAPABILITY"

    # 2. P2 DAG: explicit runtime-enforced AND global default runtime-enforced fail closed.
    urls_dag: list[str] = []
    dag_adapter = _CommandExecStateAdapter(command_exec_state=CapabilityState.RESTRICTED)
    dag_app = create_app(
        DiacheirisiConfig(
            policy=PolicyConfig(default_scope_enforcement=ScopeEnforcement.RUNTIME_ENFORCED)
        ),
        adapter=dag_adapter,
        data_dir=tmp_path / "dag_ac20",
        pairing_url_callback=urls_dag.append,
    )
    async with (
        dag_app.router.lifespan_context(dag_app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=dag_app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, urls_dag)
        ctx = cast("AppContext", dag_app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="dag-ac20")
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "dag-ac20-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "runtime-enforced-dag",
                    "tasks": [
                        {
                            "logicalKey": "explicit_rt",
                            "title": "Explicit runtime-enforced",
                            "objective": "Must block without sandbox",
                            "scope": {
                                "workspaceMode": "isolated-write",
                                "writePaths": ["src/**"],
                                "enforcement": "runtime-enforced",
                            },
                        },
                        {
                            "logicalKey": "inherited_rt",
                            "title": "Inherits global runtime-enforced",
                            "objective": "Must block when global policy sets runtime-enforced",
                            "scope": {
                                "workspaceMode": "isolated-write",
                                "writePaths": ["docs/**"],
                            },
                        },
                    ],
                },
            },
        )
        assert wf.status_code == 201
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "dag-ac20-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Fail closed on runtime-enforced DAG tasks",
                "autoStart": True,
            },
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["run"]["id"])
        await ctx.scheduler_service.tick_schedule()
        tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        assert await ctx.tasks.list_attempts_for_task(tasks["explicit_rt"].id) == []
        assert await ctx.tasks.list_attempts_for_task(tasks["inherited_rt"].id) == []


# Probe AC-26: malformed JSON -> UNKNOWN, CRITICAL/HIGH -> FAIL, MEDIUM/LOW -> PASS w/ findings.
async def test_ac26_reviewer_outputs_blocking_and_nonblocking_findings_and_staleness(
    tmp_path: Path,
) -> None:
    repo_path, _origin, _sha = _init_git_repo_with_origin(tmp_path)
    urls: list[str] = []

    adapter = FakeReplayAdapter(scripts=[FakeTurnScript()])
    # Build 1: malformed JSON -> UNKNOWN; Build 2: HIGH -> FAIL; Build 3: CRITICAL -> FAIL;
    # Build 4: MEDIUM + LOW -> PASS with findings preserved in review package.
    adapter.enqueue_review_script(FakeTurnScript(structured_output="{bad json"))
    adapter.enqueue_review_script(
        FakeTurnScript(
            structured_output={
                "summary": "High issue found",
                "findings": [
                    {
                        "id": "H1",
                        "severity": "HIGH",
                        "file": "src/main.py",
                        "line": 1,
                        "description": "Unhandled exception path",
                    }
                ],
            }
        )
    )
    adapter.enqueue_review_script(
        FakeTurnScript(
            structured_output={
                "summary": "Critical issue found",
                "findings": [
                    {
                        "id": "C1",
                        "severity": "CRITICAL",
                        "file": "src/main.py",
                        "line": 1,
                        "description": "Command injection",
                    }
                ],
            }
        )
    )
    adapter.enqueue_review_script(
        FakeTurnScript(
            structured_output={
                "summary": "Minor style and low-risk notes",
                "findings": [
                    {
                        "id": "M1",
                        "severity": "MEDIUM",
                        "file": "src/main.py",
                        "line": 1,
                        "description": "Consider adding docstring",
                        "recommendation": "Add docstring",
                    },
                    {
                        "id": "L1",
                        "severity": "LOW",
                        "file": "src/main.py",
                        "line": 1,
                        "description": "Minor naming nit",
                    },
                ],
            }
        )
    )

    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data_run_rev",
        pairing_url_callback=urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, urls)
        proj = await _create_trusted_project(client, repo_path, key_prefix="rev-run")
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "rev-run-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "rev-run",
                    "tasks": [
                        {
                            "logicalKey": "ro",
                            "title": "Read only check",
                            "objective": "Inspect repo",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "rev-run-r"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test reviewer outcomes",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})

        # Build #1 -> malformed JSON -> UNKNOWN blocks accept.
        b1 = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "rev-b1"},
            json={},
        )
        assert b1.status_code == 200
        rev1 = next(g for g in b1.json()["gateRuns"] if g["gateType"] == "independent_review")
        assert rev1["result"] == GateResult.UNKNOWN.value
        acc1 = await client.post(
            f"/api/v1/runs/{run_id}/candidate/accept",
            headers={
                "Idempotency-Key": "rev-acc1",
                "If-Match": str(b1.json()["candidate"]["version"]),
            },
            json={"expectedCandidateSha": b1.json()["candidate"]["candidateSha"]},
        )
        assert acc1.status_code == 409

        # Build #2 -> HIGH finding -> FAIL blocks accept.
        b2 = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "rev-b2"},
            json={},
        )
        assert b2.status_code == 200
        rev2 = next(
            g
            for g in b2.json()["gateRuns"]
            if g["gateType"] == "independent_review" and not g["stale"]
        )
        assert rev2["result"] == GateResult.FAIL.value
        acc2 = await client.post(
            f"/api/v1/runs/{run_id}/candidate/accept",
            headers={
                "Idempotency-Key": "rev-acc2",
                "If-Match": str(b2.json()["candidate"]["version"]),
            },
            json={"expectedCandidateSha": b2.json()["candidate"]["candidateSha"]},
        )
        assert acc2.status_code == 409

        # Build #3 -> CRITICAL finding -> FAIL blocks accept.
        b3 = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "rev-b3"},
            json={},
        )
        assert b3.status_code == 200
        rev3 = next(
            g
            for g in b3.json()["gateRuns"]
            if g["gateType"] == "independent_review" and not g["stale"]
        )
        assert rev3["result"] == GateResult.FAIL.value
        acc3 = await client.post(
            f"/api/v1/runs/{run_id}/candidate/accept",
            headers={
                "Idempotency-Key": "rev-acc3",
                "If-Match": str(b3.json()["candidate"]["version"]),
            },
            json={"expectedCandidateSha": b3.json()["candidate"]["candidateSha"]},
        )
        assert acc3.status_code == 409

        # Build #4 -> MEDIUM + LOW -> PASS, findings preserved, accept succeeds.
        b4 = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "rev-b4"},
            json={},
        )
        assert b4.status_code == 200
        rev4 = next(
            g
            for g in b4.json()["gateRuns"]
            if g["gateType"] == "independent_review" and not g["stale"]
        )
        assert rev4["result"] == GateResult.PASS.value
        finding_ids = {f["id"] for f in b4.json()["findings"]}
        assert finding_ids == {"M1", "L1"}

        acc4 = await client.post(
            f"/api/v1/runs/{run_id}/candidate/accept",
            headers={
                "Idempotency-Key": "rev-acc4",
                "If-Match": str(b4.json()["candidate"]["version"]),
            },
            json={"expectedCandidateSha": b4.json()["candidate"]["candidateSha"]},
        )
        assert acc4.status_code == 200
        assert acc4.json()["candidate"]["status"] == IntegrationCandidateStatus.ACCEPTED.value
        assert {f["id"] for f in acc4.json()["findings"]} == {"M1", "L1"}

    # Task-level independent_review returning malformed JSON (UNKNOWN) must also block acceptance.
    urls_task: list[str] = []
    task_adapter = FakeReplayAdapter(scripts=[FakeTurnScript()])
    task_adapter.enqueue_review_script(FakeTurnScript(structured_output="not-valid-json"))
    task_app = create_app(
        DiacheirisiConfig(),
        adapter=task_adapter,
        data_dir=tmp_path / "data_task_rev",
        pairing_url_callback=urls_task.append,
    )
    async with (
        task_app.router.lifespan_context(task_app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=task_app),
            base_url="http://127.0.0.1:8765",
        ) as client2,
    ):
        await _pair_client(client2, urls_task)
        ctx2 = cast("AppContext", task_app.state.ctx)
        proj2 = await _create_trusted_project(client2, repo_path, key_prefix="rev-tsk")
        wf2 = await client2.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "rev-tsk-wf"},
            json={
                "projectId": proj2["id"],
                "definition": {
                    "name": "task-rev-unknown",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "reviewed",
                            "title": "Reviewed task",
                            "objective": "Needs valid review JSON",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope", "independent_review"],
                        }
                    ],
                },
            },
        )
        run2 = await client2.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "rev-tsk-run"},
            json={
                "projectId": proj2["id"],
                "workflowDefinitionId": wf2.json()["workflow"]["id"],
                "goalRequest": "Task-level UNKNOWN review must block acceptance",
                "autoStart": True,
            },
        )
        run2_id = str(run2.json()["run"]["id"])
        task2_id = (await ctx2.tasks.list_tasks(run_id=run2_id))[0].id
        # Wait for independent_review gate run to be persisted.
        deadline = asyncio.get_running_loop().time() + 8.0
        while asyncio.get_running_loop().time() < deadline:
            gruns = (await client2.get(f"/api/v1/gates?runId={run2_id}")).json()["gateRuns"]
            if any(g["gateType"] == "independent_review" for g in gruns):
                break
            await asyncio.sleep(0.02)
        await asyncio.sleep(0.1)
        t2_after = await ctx2.tasks.get_task(task2_id)
        assert t2_after is not None
        assert t2_after.status is not TaskStatus.COMPLETED


# Probe AC-14/AC-45: non-waivable gates (scope/schema/stale), accept locks, no HEAD touch/push.
async def test_ac14_ac45_waive_non_waivable_and_accept_locks_and_no_push(tmp_path: Path) -> None:
    repo_path, origin_path, base_sha = _init_git_repo_with_origin(tmp_path)
    urls: list[str] = []

    adapter = FakeReplayAdapter(
        scripts=[FakeTurnScript(), FakeTurnScript(approval_required=True)],
    )
    adapter.enqueue_review_script(
        FakeTurnScript(
            structured_output={
                "summary": "Critical",
                "findings": [{"id": "C1", "severity": "CRITICAL", "description": "Must not waive"}],
            }
        )
    )
    adapter.enqueue_review_script(
        FakeTurnScript(structured_output={"summary": "Clean", "findings": []})
    )

    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="waive")
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "waive-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "waive-probe",
                    "tasks": [
                        {
                            "logicalKey": "ro_check",
                            "title": "Read check",
                            "objective": "Check read-only scope/schema gates",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope", "schema"],
                        },
                        {
                            "logicalKey": "impl",
                            "title": "Impl",
                            "objective": "Write src/feat.py",
                            "dependsOn": [{"taskId": "ro_check", "condition": "accepted"}],
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["src/**"]},
                            "gates": ["scope", "schema"],
                        },
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "waive-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test non-waivable gates and accept locks",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        await _wait_for_task_status(client, tasks["ro_check"].id, {TaskStatus.COMPLETED.value})

        apr = await _wait_for_pending_approval(client)
        att = (await ctx.tasks.list_attempts_for_task(tasks["impl"].id))[0]
        assert att.workspace_id is not None
        ws = await ctx.tasks.get_workspace(att.workspace_id)
        assert ws is not None
        (Path(ws.canonical_path) / "src" / "feat.py").write_text("FEAT = 1\n", encoding="utf-8")
        await client.post(
            f"/api/v1/approvals/{apr['id']}/decision",
            headers={"Idempotency-Key": "waive-apr"},
            json={"decision": "allow_once", "reason": "ok"},
        )
        await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})

        ro_gates = (
            await client.get(f"/api/v1/gates?runId={run_id}&taskId={tasks['ro_check'].id}")
        ).json()["gateRuns"]
        scope_gate = next(g for g in ro_gates if g["gateType"] == "scope")
        schema_gate = next(g for g in ro_gates if g["gateType"] == "schema")

        # Waiving non-stale scope or schema must be rejected with 403 POLICY_DENIED.
        w_scope = await client.post(
            f"/api/v1/gates/{scope_gate['id']}/waive",
            headers={"Idempotency-Key": "w-scope"},
            json={"reason": "Try waive scope"},
        )
        assert w_scope.status_code == 403
        assert w_scope.json()["error"]["code"] == "POLICY_DENIED"

        w_schema = await client.post(
            f"/api/v1/gates/{schema_gate['id']}/waive",
            headers={"Idempotency-Key": "w-schema"},
            json={"reason": "Try waive schema"},
        )
        assert w_schema.status_code == 403
        assert w_schema.json()["error"]["code"] == "POLICY_DENIED"

        # Build #1 -> CRITICAL finding; waiving CRITICAL review must be rejected with 403.
        b1 = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "w-b1"},
            json={},
        )
        assert b1.status_code == 200
        crit_rev = next(g for g in b1.json()["gateRuns"] if g["gateType"] == "independent_review")
        w_crit = await client.post(
            f"/api/v1/gates/{crit_rev['id']}/waive",
            headers={"Idempotency-Key": "w-crit"},
            json={"reason": "Try waive critical"},
        )
        assert w_crit.status_code == 403

        # Build #2 -> marks crit_rev stale; waiving a stale gate must be rejected with 409.
        b2 = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "w-b2"},
            json={},
        )
        assert b2.status_code == 200
        w_stale = await client.post(
            f"/api/v1/gates/{crit_rev['id']}/waive",
            headers={"Idempotency-Key": "w-stale"},
            json={"reason": "Try waive stale"},
        )
        assert w_stale.status_code == 409

        cand = b2.json()["candidate"]
        cand_sha = str(cand["candidateSha"])
        cand_ver = int(cand["version"])

        # Mismatched expectedCandidateSha -> 409 STALE_VERSION.
        bad_sha_acc = await client.post(
            f"/api/v1/runs/{run_id}/candidate/accept",
            headers={"Idempotency-Key": "acc-bad-sha", "If-Match": str(cand_ver)},
            json={"expectedCandidateSha": "0" * 40},
        )
        assert bad_sha_acc.status_code == 409
        assert bad_sha_acc.json()["error"]["code"] == "STALE_VERSION"

        # Stale If-Match -> 409 STALE_VERSION.
        bad_ver_acc = await client.post(
            f"/api/v1/runs/{run_id}/candidate/accept",
            headers={"Idempotency-Key": "acc-bad-ver", "If-Match": str(cand_ver + 99)},
            json={"expectedCandidateSha": cand_sha},
        )
        assert bad_ver_acc.status_code == 409
        assert bad_ver_acc.json()["error"]["code"] == "STALE_VERSION"

        # Valid If-Match + matching expectedCandidateSha succeeds without touching target or origin.
        ok_acc = await client.post(
            f"/api/v1/runs/{run_id}/candidate/accept",
            headers={"Idempotency-Key": "acc-ok", "If-Match": str(cand_ver)},
            json={"expectedCandidateSha": cand_sha, "reason": "Verified"},
        )
        assert ok_acc.status_code == 200
        assert ok_acc.json()["candidate"]["status"] == IntegrationCandidateStatus.ACCEPTED.value

        target_head = subprocess.run(
            ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        origin_head = subprocess.run(
            ["git", "-C", str(origin_path), "rev-parse", "refs/heads/main"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        assert target_head == base_sha
        assert origin_head == base_sha


# Probe AC-14: integration conflict returns 409 INTEGRATION_CONFLICT and keeps target untouched.
async def test_ac14_integration_conflict_blocks_accept_and_preserves_target(
    tmp_path: Path,
) -> None:
    repo_path, origin_path, base_sha = _init_git_repo_with_origin(tmp_path)
    urls: list[str] = []
    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(approval_required=True),
            FakeTurnScript(approval_required=True),
        ]
    )
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data_ac14",
        pairing_url_callback=urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="ac14")
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "ac14-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "ac14-conflict",
                    "policy": {"approvalProfile": "balanced", "allowScopeOverlapOverride": True},
                    "tasks": [
                        {
                            "logicalKey": "t1",
                            "title": "Edit 1",
                            "objective": "Edit src/main.py",
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["src/**"]},
                            "gates": ["scope"],
                        },
                        {
                            "logicalKey": "t2",
                            "title": "Edit 2",
                            "objective": "Conflicting edit src/main.py",
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["src/**"]},
                            "gates": ["scope"],
                        },
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "ac14-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Verify integration conflict leaves target untouched",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        for idx, key in enumerate(("t1", "t2"), start=1):
            apr = await _wait_for_pending_approval(client)
            att = (await ctx.tasks.list_attempts_for_task(tasks[key].id))[0]
            assert att.workspace_id is not None
            ws = await ctx.tasks.get_workspace(att.workspace_id)
            assert ws is not None
            (Path(ws.canonical_path) / "src" / "main.py").write_text(
                f"print('conflict-{idx}')\n", encoding="utf-8"
            )
            await client.post(
                f"/api/v1/approvals/{apr['id']}/decision",
                headers={"Idempotency-Key": f"ac14-apr-{idx}"},
                json={"decision": "allow_once", "reason": "ok"},
            )
        await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})

        build_resp = await client.post(
            f"/api/v1/runs/{run_id}/candidate/build",
            headers={"Idempotency-Key": "ac14-build"},
            json={},
        )
        assert build_resp.status_code == 409
        assert build_resp.json()["error"]["code"] == "INTEGRATION_CONFLICT"

        cand = (await client.get(f"/api/v1/runs/{run_id}/candidate")).json()["candidate"]
        assert cand["status"] == IntegrationCandidateStatus.CONFLICT.value
        assert any(c["path"] == "src/main.py" for c in cand["conflictDetails"])

        target_head = subprocess.run(
            ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        origin_head = subprocess.run(
            ["git", "-C", str(origin_path), "rev-parse", "refs/heads/main"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        assert target_head == base_sha
        assert origin_head == base_sha


# Probe AC-62: strict vs balanced vs autonomous-readonly policy matrix & orchestrator behavior.
async def test_ac62_strict_balanced_autonomous_readonly_policy_matrix(tmp_path: Path) -> None:
    # 1. Pure core policy matrix assertions across balanced, strict, and autonomous-readonly.
    balanced = intersect_policy_layers(
        [PolicyLayer(layer_name="g", approval_profile=ApprovalProfile.BALANCED)]
    )
    strict = intersect_policy_layers(
        [PolicyLayer(layer_name="g", approval_profile=ApprovalProfile.STRICT)]
    )
    readonly = intersect_policy_layers(
        [PolicyLayer(layer_name="g", approval_profile=ApprovalProfile.AUTONOMOUS_READONLY)]
    )

    for action in ("accept_task", "retry_task", "replan_order", "dispatch_task"):
        assert evaluate_action(balanced, action).decision is PolicyDecisionKind.ALLOW
        assert evaluate_action(strict, action).decision is PolicyDecisionKind.REQUIRE_HUMAN

    human_actions = (
        set(ALWAYS_ASK_ACTIONS)
        | set(HUMAN_REQUIRED_WORKFLOW_ACTIONS)
        | {
            "accept_run",
            "approve_plan",
            "apply_to_target_branch",
            "waive_gate",
            "delete_dirty_workspace",
            "supervisor_steer_interrupt",
        }
    )
    for action in human_actions:
        assert evaluate_action(balanced, action).decision is PolicyDecisionKind.REQUIRE_HUMAN
        assert evaluate_action(strict, action).decision is PolicyDecisionKind.REQUIRE_HUMAN

    assert (
        evaluate_action(readonly, "dispatch_task", requires_write=True).decision
        is PolicyDecisionKind.DENY
    )
    for method in (
        "item/fileChange/requestApproval",
        "item/commandExecution/requestApproval",
        "applyPatchApproval",
        "execCommandApproval",
        "item/permissions/requestApproval",
    ):
        assert evaluate_approval_request(readonly, method).decision is PolicyDecisionKind.DENY

    # 2. Orchestrator E2E: balanced auto-retries transient failure and auto-accepts task,
    # while holding run at AWAITING_ACCEPTANCE (accept_run asks human).
    repo_path, _origin, _sha = _init_git_repo_with_origin(tmp_path)
    urls_bal: list[str] = []
    exec_calls = 0

    def _flaky_exec(_spec: SandboxedCommandSpec) -> CommandResult:
        nonlocal exec_calls
        exec_calls += 1
        if exec_calls == 1:
            return CommandResult(
                exit_code=1, stdout="", stderr="flaky", executor="runtime-sandboxed"
            )
        return CommandResult(exit_code=0, stdout="ok", stderr="", executor="runtime-sandboxed")

    bal_adapter = FakeReplayAdapter(config=FakeScenarioConfig(exec_handler=_flaky_exec))
    bal_app = create_app(
        DiacheirisiConfig(),
        adapter=bal_adapter,
        data_dir=tmp_path / "data_bal",
        pairing_url_callback=urls_bal.append,
    )
    async with (
        bal_app.router.lifespan_context(bal_app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=bal_app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, urls_bal)
        ctx = cast("AppContext", bal_app.state.ctx)
        proj = await _create_trusted_project(
            client, repo_path, key_prefix="bal", approval_profile=ApprovalProfile.BALANCED
        )
        await client.post(
            f"/api/v1/projects/{proj['id']}/gates",
            headers={"Idempotency-Key": "bal-g"},
            json={"name": "flaky-test", "type": "tests", "command": ["pytest"]},
        )
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "bal-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "balanced-auto-retry",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "flaky",
                            "title": "Flaky task",
                            "objective": "Auto retry once then auto accept",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope", "flaky-test"],
                            "budget": {"maxAttempts": 2},
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "bal-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Verify balanced auto-retry + auto-accept task + hold run",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})
        task = (await ctx.tasks.list_tasks(run_id=run_id))[0]
        assert task.status is TaskStatus.COMPLETED
        atts = await ctx.tasks.list_attempts_for_task(task.id)
        assert len(atts) == 2

    # 3. Orchestrator E2E: strict holds failed task at RETRY_WAIT until human retries.
    urls_str: list[str] = []
    str_adapter = FakeReplayAdapter(
        config=FakeScenarioConfig(
            exec_handler=lambda _s: CommandResult(
                exit_code=1, stdout="", stderr="fail", executor="runtime-sandboxed"
            )
        )
    )
    str_app = create_app(
        DiacheirisiConfig(),
        adapter=str_adapter,
        data_dir=tmp_path / "data_str",
        pairing_url_callback=urls_str.append,
    )
    async with (
        str_app.router.lifespan_context(str_app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=str_app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, urls_str)
        ctx = cast("AppContext", str_app.state.ctx)
        proj = await _create_trusted_project(
            client, repo_path, key_prefix="str", approval_profile=ApprovalProfile.STRICT
        )
        await client.post(
            f"/api/v1/projects/{proj['id']}/gates",
            headers={"Idempotency-Key": "str-g"},
            json={"name": "strict-test", "type": "tests", "command": ["pytest"]},
        )
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "str-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "strict-hold-retry",
                    "policy": {"approvalProfile": "strict"},
                    "tasks": [
                        {
                            "logicalKey": "fail_one",
                            "title": "Strict fail",
                            "objective": "Hold at RETRY_WAIT",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope", "strict-test"],
                            "budget": {"maxAttempts": 3},
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "str-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Strict must not auto-retry",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        task_id = (await ctx.tasks.list_tasks(run_id=run_id))[0].id
        await _wait_for_task_status(client, task_id, {TaskStatus.RETRY_WAIT.value})
        await asyncio.sleep(0.1)
        assert len(await ctx.tasks.list_attempts_for_task(task_id)) == 1

    # 4. Orchestrator E2E: autonomous-readonly denies manual write, runtime write approval,
    # and MUST NOT dispatch isolated-write DAG tasks.
    urls_ro: list[str] = []
    ro_adapter = FakeReplayAdapter(scripts=[FakeTurnScript(wait_before_complete_seconds=2.0)])
    ro_app = create_app(
        DiacheirisiConfig(),
        adapter=ro_adapter,
        data_dir=tmp_path / "data_ro",
        pairing_url_callback=urls_ro.append,
    )
    async with (
        ro_app.router.lifespan_context(ro_app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=ro_app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, urls_ro)
        ctx = cast("AppContext", ro_app.state.ctx)
        proj = await _create_trusted_project(
            client,
            repo_path,
            key_prefix="ro",
            approval_profile=ApprovalProfile.AUTONOMOUS_READONLY,
        )
        # 4a. P1 manual isolated-write task denied with 403 POLICY_DENIED.
        manual_w = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "ro-mw"},
                json={
                    "title": "Write denied",
                    "objective": "Denied under autonomous-readonly",
                    "scope": {"workspaceMode": "isolated-write", "writePaths": ["src/**"]},
                },
            )
        ).json()
        disp_w = await client.post(
            f"/api/v1/tasks/{manual_w['id']}/actions",
            headers={"Idempotency-Key": "ro-dmw", "If-Match": str(manual_w["version"])},
            json={"action": "dispatch"},
        )
        assert disp_w.status_code == 403
        assert disp_w.json()["error"]["code"] == "POLICY_DENIED"

        # 4b. Read-only task runtime write/command approval request is auto-denied.
        manual_r = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "ro-mr"},
                json={
                    "title": "Read-only allowed",
                    "objective": "Check approval auto-deny",
                    "scope": {"workspaceMode": "read-only"},
                },
            )
        ).json()
        disp_r = await client.post(
            f"/api/v1/tasks/{manual_r['id']}/actions",
            headers={"Idempotency-Key": "ro-dmr", "If-Match": str(manual_r["version"])},
            json={"action": "dispatch"},
        )
        assert disp_r.status_code == 200
        att_id = str(disp_r.json()["activeAttemptId"])
        binding = await ctx.runtime_repo.get_active_binding_for_attempt(att_id)
        turns = await ctx.runtime_repo.list_turns_for_attempt(att_id)
        assert binding is not None and turns[0].codex_turn_id is not None
        thr = await ctx.runtime_repo.get_thread(binding.thread_id)
        assert thr is not None
        req_ref = RuntimeRequestRef(
            connection_generation=ctx.runtime_service.connection_generation,
            native_request_id="ro-fc-1",
            occurrence_id=new_ulid("apr"),
            thread_id=thr.codex_thread_id,
            turn_id=turns[0].codex_turn_id,
            method="item/fileChange/requestApproval",
            cwd=str(repo_path),
        )
        apr = await ctx.approval_service.handle_server_request(
            RuntimeEvent(
                connection_generation=req_ref.connection_generation,
                method=req_ref.method,
                kind="server_request",
                received_at=datetime.now(UTC),
                thread_id=thr.codex_thread_id,
                turn_id=turns[0].codex_turn_id,
                request_ref=req_ref,
                payload={"params": {}},
            ),
            account_scope=thr.account_scope,
        )
        assert apr is not None
        assert apr.state is ApprovalState.RESOLVED
        assert apr.decision is ApprovalDecisionChoice.DENY

        # 4c. P2 DAG isolated-write task under autonomous-readonly must NOT dispatch.
        wf_ro = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "ro-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "ro-dag-write-block",
                    "tasks": [
                        {
                            "logicalKey": "writer",
                            "title": "Blocked writer",
                            "objective": "Should not dispatch under autonomous-readonly",
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["src/**"]},
                        }
                    ],
                },
            },
        )
        assert wf_ro.status_code == 201
        run_ro = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "ro-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf_ro.json()["workflow"]["id"],
                "goalRequest": "Block write task in DAG under autonomous-readonly",
                "autoStart": True,
            },
        )
        run_ro_id = str(run_ro.json()["run"]["id"])
        await ctx.scheduler_service.tick_schedule()
        writer_task = (await ctx.tasks.list_tasks(run_id=run_ro_id))[0]
        assert await ctx.tasks.list_attempts_for_task(writer_task.id) == []


# Probe HIGH-2: manual-evidence and rerun preserve sibling gates; accept enforces non-stale gates.
async def test_high2_manual_evidence_and_rerun_preserve_siblings_and_accept_requires_review(
    tmp_path: Path,
) -> None:
    repo_path, _origin, _sha = _init_git_repo_with_origin(tmp_path)
    urls: list[str] = []

    # First run with sandbox available to exercise task-level rerun_gate without staling siblings.
    adapter_task = FakeReplayAdapter(scripts=[FakeTurnScript()])
    app_task = create_app(
        DiacheirisiConfig(),
        adapter=adapter_task,
        data_dir=tmp_path / "data_rerun",
        pairing_url_callback=urls.append,
    )
    async with (
        app_task.router.lifespan_context(app_task),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app_task),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, urls)
        proj = await _create_trusted_project(client, repo_path, key_prefix="h2-rerun")
        await client.post(
            f"/api/v1/projects/{proj['id']}/gates",
            headers={"Idempotency-Key": "h2-g-lint"},
            json={
                "name": "lint-check",
                "type": "lint",
                "command": ["python3", "--version"],
                "mandatory": False,
            },
        )
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "h2-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "rerun-sibling-check",
                    "tasks": [
                        {
                            "logicalKey": "ro",
                            "title": "Read only",
                            "objective": "Run scope + lint",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope", "lint-check"],
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "h2-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Verify rerun only stales target gate_id",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})
        gates_before = (await client.get(f"/api/v1/gates?runId={run_id}")).json()["gateRuns"]
        scope_before = next(g for g in gates_before if g["gateId"] == "scope")
        lint_before = next(g for g in gates_before if g["gateId"] == "lint-check")
        assert scope_before["stale"] is False
        assert lint_before["stale"] is False

        rerun_resp = await client.post(
            f"/api/v1/gates/{lint_before['id']}/rerun",
            headers={"Idempotency-Key": "h2-rerun-call"},
            json={"reason": "Re-verify lint"},
        )
        assert rerun_resp.status_code == 200
        gates_after = (await client.get(f"/api/v1/gates?runId={run_id}")).json()["gateRuns"]
        scope_after = next(g for g in gates_after if g["id"] == scope_before["id"])
        lint_old_after = next(g for g in gates_after if g["id"] == lint_before["id"])
        lint_new = [
            g for g in gates_after if g["gateId"] == "lint-check" and g["id"] != lint_before["id"]
        ]
        assert scope_after["stale"] is False
        assert lint_old_after["stale"] is True
        assert len(lint_new) == 1 and lint_new[0]["stale"] is False

    # Candidate-level probe: command/exec UNSUPPORTED causes mandatory build-gate -> ERROR while
    # mergeability & independent_review PASS; manual-evidence must NOT stale siblings.
    urls_cand: list[str] = []
    adapter_cand = _CommandExecStateAdapter(
        command_exec_state=CapabilityState.UNSUPPORTED,
        scripts=[FakeTurnScript()],
    )
    adapter_cand.enqueue_review_script(
        FakeTurnScript(structured_output={"summary": "Looks good", "findings": []})
    )
    app_cand = create_app(
        DiacheirisiConfig(),
        adapter=adapter_cand,
        data_dir=tmp_path / "data_cand_sib",
        pairing_url_callback=urls_cand.append,
    )
    async with (
        app_cand.router.lifespan_context(app_cand),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app_cand),
            base_url="http://127.0.0.1:8765",
        ) as client2,
    ):
        await _pair_client(client2, urls_cand)
        ctx2 = cast("AppContext", app_cand.state.ctx)
        proj2 = await _create_trusted_project(
            client2, repo_path, key_prefix="h2-cand", execution_trust=ExecutionTrust.NONE
        )
        await client2.post(
            f"/api/v1/projects/{proj2['id']}/gates",
            headers={"Idempotency-Key": "h2-c-build"},
            json={
                "name": "build-gate",
                "type": "build",
                "command": ["python3", "--version"],
                "mandatory": True,
            },
        )
        wf2 = await client2.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "h2-c-wf"},
            json={
                "projectId": proj2["id"],
                "definition": {
                    "name": "cand-manual-ev",
                    "tasks": [
                        {
                            "logicalKey": "ro",
                            "title": "Read only",
                            "objective": "Task succeeds cleanly",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        }
                    ],
                },
            },
        )
        run2_resp = await client2.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "h2-c-run"},
            json={
                "projectId": proj2["id"],
                "workflowDefinitionId": wf2.json()["workflow"]["id"],
                "goalRequest": "Verify manual evidence preserves sibling candidate gates",
                "autoStart": True,
            },
        )
        run2_id = str(run2_resp.json()["run"]["id"])
        await _wait_for_run_status(client2, run2_id, {RunStatus.AWAITING_ACCEPTANCE.value})

        built = await client2.post(
            f"/api/v1/runs/{run2_id}/candidate/build",
            headers={"Idempotency-Key": "h2-c-build-cand"},
            json={},
        )
        assert built.status_code == 200
        cand_id = str(built.json()["candidate"]["id"])
        cand_sha = str(built.json()["candidate"]["candidateSha"])
        cand_ver = int(built.json()["candidate"]["version"])

        cand_gates = built.json()["gateRuns"]
        merge_g = next(g for g in cand_gates if g["gateType"] == "mergeability")
        rev_g = next(g for g in cand_gates if g["gateType"] == "independent_review")
        build_g = next(g for g in cand_gates if g["gateId"] == "build-gate")
        assert merge_g["result"] == GateResult.PASS.value
        assert rev_g["result"] == GateResult.PASS.value
        assert build_g["result"] == GateResult.ERROR.value

        # Attach manual evidence for build-gate -> mergeability and independent_review stay active.
        man_resp = await client2.post(
            f"/api/v1/gates/{build_g['id']}/manual-evidence",
            headers={"Idempotency-Key": "h2-c-manual"},
            json={
                "result": "PASS",
                "exitCode": 0,
                "summary": "Verified build locally",
                "logText": "build ok",
            },
        )
        assert man_resp.status_code == 200
        assert man_resp.json()["gateRun"]["result"] == GateResult.PASS.value

        detail_after = (await client2.get(f"/api/v1/runs/{run2_id}/candidate")).json()
        by_id = {g["id"]: g for g in detail_after["gateRuns"]}
        assert by_id[merge_g["id"]]["stale"] is False
        assert by_id[rev_g["id"]]["stale"] is False
        assert by_id[build_g["id"]]["stale"] is True

        # If independent_review is marked stale (missing non-stale), accept MUST be rejected (409).
        async with ctx2.db.write_tx() as tx:
            await ctx2.gates_repo.mark_gate_runs_stale(
                tx,
                run_id=run2_id,
                candidate_id=cand_id,
                gate_id="independent_review",
                current_candidate_sha=None,
                reason="Simulated stale review",
            )
        missing_rev_acc = await client2.post(
            f"/api/v1/runs/{run2_id}/candidate/accept",
            headers={"Idempotency-Key": "h2-c-acc-missing", "If-Match": str(cand_ver)},
            json={"expectedCandidateSha": cand_sha},
        )
        assert missing_rev_acc.status_code == 409

        # Restore independent_review via manual-evidence? No, independent_review is non-manual or
        # mark fresh via DB/rebuild; test accept fails when missing non-stale independent_review,
        # and passes when a fresh PASS independent_review exists.
        async with ctx2.db.write_tx() as tx:
            await tx.execute(
                "UPDATE gate_runs SET stale = 0, stale_reason = NULL WHERE id = ?",
                (rev_g["id"],),
            )
        ok_acc = await client2.post(
            f"/api/v1/runs/{run2_id}/candidate/accept",
            headers={"Idempotency-Key": "h2-c-acc-ok", "If-Match": str(cand_ver)},
            json={"expectedCandidateSha": cand_sha},
        )
        assert ok_acc.status_code == 200
        assert ok_acc.json()["candidate"]["status"] == IntegrationCandidateStatus.ACCEPTED.value


# Probe LOW: TaskBudget(soft_token_limit=0) is rejected by schema and workflow validation.
async def test_low_task_budget_zero_soft_token_limit_rejected(tmp_path: Path) -> None:
    with pytest.raises(PydanticValidationError):
        TaskBudget(soft_token_limit=0)
    with pytest.raises(PydanticValidationError):
        TaskBudget(soft_token_limit=-10)

    repo_path, _origin, _sha = _init_git_repo_with_origin(tmp_path)
    urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data_low",
        pairing_url_callback=urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, urls)
        proj = await _create_trusted_project(client, repo_path, key_prefix="low-bud")

        zero_budget_yaml = (
            "schemaVersion: 1\n"
            "name: zero-soft-limit\n"
            "tasks:\n"
            "  - logicalKey: t1\n"
            "    title: Zero limit\n"
            "    objective: Must fail validation\n"
            "    scope:\n"
            "      workspaceMode: read-only\n"
            "    budget:\n"
            "      softTokenLimit: 0\n"
        )
        val_resp = await client.post(
            f"/api/v1/workflows/validate?projectId={proj['id']}",
            json={"rawText": zero_budget_yaml, "format": "yaml"},
        )
        assert val_resp.status_code == 200
        assert val_resp.json()["valid"] is False

        create_resp = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "low-bud-create"},
            json={"projectId": proj["id"], "rawText": zero_budget_yaml, "format": "yaml"},
        )
        assert create_resp.status_code == 422
        assert create_resp.json()["error"]["code"] == "INVALID_WORKFLOW"

        struct_create = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "low-bud-struct"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "zero-soft-limit-json",
                    "tasks": [
                        {
                            "logicalKey": "t1",
                            "title": "Zero limit",
                            "objective": "Reject",
                            "scope": {"workspaceMode": "read-only"},
                            "budget": {"softTokenLimit": 0},
                        }
                    ],
                },
            },
        )
        assert struct_create.status_code == 422
