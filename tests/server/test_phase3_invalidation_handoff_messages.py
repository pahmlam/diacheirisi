"""Server tests for Phase 3 Invalidation (AC-27), Handoff (AC-40), Message Bus, and Replanning."""

from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path
from typing import cast

import httpx

from diacheirisi.codex_adapter._fake_scenarios import FakeScenarioConfig, FakeTurnScript
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import ThreadSpec, TurnInput
from diacheirisi.schemas.config import DiacheirisiConfig, SchedulerConfig
from diacheirisi.schemas.domain import TaskDependency, TaskScope
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    BlockingReason,
    DependencyCondition,
    IntegrationSnapshotState,
    MessageDeliveryState,
    MessageTrustLevel,
    MessageType,
    ReplanChangeKind,
    ReplanProposalStatus,
    RunStatus,
    TaskStatus,
    TrustStatus,
    WorkspaceMode,
)
from diacheirisi.schemas.planner import PlannerEstimate, PlannerProposalSchema
from diacheirisi.schemas.workflow import WorkflowDefinition, WorkflowPolicy, WorkflowTaskTemplate
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext


# Initialize a clean local Git repository and return its HEAD SHA.
def _init_git_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi Test"),
        ("config", "user.email", "test@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "src").mkdir(exist_ok=True)
    (repo_path / "src" / "main.py").write_text("V = 1\n", encoding="utf-8")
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
    timeout: float = 8.0,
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


# Verify AC-27 STALE propagation on CONTRACT_CHANGED, active halt + continue/restart, evidence.
async def test_ac27_stale_invalidation_and_continue_restart_resolution(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    def _resolve(spec: ThreadSpec | None, turn_input: TurnInput) -> FakeTurnScript | None:
        if turn_input.output_schema is not None or spec is None:
            return None
        wt = Path(spec.cwd)
        if "DB_STEP" in turn_input.text:
            (wt / "db").mkdir(parents=True, exist_ok=True)
            (wt / "db" / "schema.sql").write_text("CREATE TABLE t(id TEXT);\n", encoding="utf-8")
            return FakeTurnScript(agent_text="DB done")
        if "CONSUMER_STEP" in turn_input.text:
            (wt / "src" / "consumer.py").write_text("C = 1\n", encoding="utf-8")
            return FakeTurnScript(agent_text="Consumer done")
        if "LEAF_STEP" in turn_input.text:
            return FakeTurnScript(approval_required=True, agent_text="Leaf done")
        return FakeTurnScript()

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
        proj = await _create_trusted_project(client, repo_path, key_prefix="ac27")

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "ac27-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "stale-prop",
                    "policy": {"maxActiveTasks": 2, "approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "db",
                            "title": "DB",
                            "objective": "DB_STEP",
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["db/**"]},
                            "gates": ["scope", "schema"],
                        },
                        {
                            "logicalKey": "consumer",
                            "title": "Consumer",
                            "objective": "CONSUMER_STEP",
                            "dependsOn": [{"taskId": "db", "condition": "code"}],
                            "scope": {"workspaceMode": "isolated-write", "writePaths": ["src/**"]},
                            "gates": ["scope"],
                        },
                        {
                            "logicalKey": "leaf",
                            "title": "Leaf",
                            "objective": "LEAF_STEP",
                            "dependsOn": [{"taskId": "db", "condition": "artifact"}],
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        },
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "ac27-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test STALE invalidation",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])

        # Wait until consumer is COMPLETED and leaf is RUNNING (blocked on approval).
        tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        deadline = asyncio.get_running_loop().time() + 8.0
        while asyncio.get_running_loop().time() < deadline:
            tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
            if (
                tasks["consumer"].status is TaskStatus.COMPLETED
                and tasks["leaf"].status is TaskStatus.RUNNING
            ):
                break
            await asyncio.sleep(0.02)
        else:
            diag = {
                k: (t.status.value, [r.value for r in t.blocking_reasons], t.last_error_code)
                for k, t in tasks.items()
            }
            raise AssertionError(
                f"Timed out waiting for consumer COMPLETED and leaf RUNNING: {diag}"
            )

        old_gates = await ctx.gates_repo.list_gate_runs(
            run_id=run_id, task_id=tasks["consumer"].id, include_stale=True
        )
        assert len(old_gates) >= 1

        # Send CONTRACT_CHANGED on db -> snapshot + consumer STALE, leaf flagged affectedAttemptId.
        msg_resp = await client.post(
            f"/api/v1/runs/{run_id}/messages",
            headers={"Idempotency-Key": "ac27-contract-changed"},
            json={
                "type": MessageType.CONTRACT_CHANGED.value,
                "recipientScope": f"task:{tasks['db'].id}",
                "taskId": tasks["db"].id,
                "content": {"summary": "DB schema column renamed"},
            },
        )
        assert msg_resp.status_code == 201

        snaps = (await client.get(f"/api/v1/runs/{run_id}/snapshots")).json()["snapshots"]
        assert snaps[0]["state"] == IntegrationSnapshotState.STALE.value

        tasks_after = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
        assert tasks_after["consumer"].status is TaskStatus.STALE
        assert tasks_after["leaf"].status is TaskStatus.RUNNING
        assert tasks_after["leaf"].affected_attempt_id is not None
        assert BlockingReason.MANUAL_ACTION in tasks_after["leaf"].blocking_reasons

        # Old gate evidence is preserved (never deleted).
        preserved_gates = await ctx.gates_repo.list_gate_runs(
            run_id=run_id, task_id=tasks["consumer"].id, include_stale=True
        )
        assert len(preserved_gates) >= len(old_gates)
        assert all(g.stale for g in preserved_gates)

        # Resolve running leaf via 'continue' -> clears affectedAttemptId and allows completion.
        cont_resp = await client.post(
            f"/api/v1/tasks/{tasks['leaf'].id}/stale-resolve",
            headers={"Idempotency-Key": "ac27-cont"},
            json={"action": "continue", "reason": "Safe to finish current attempt"},
        )
        assert cont_resp.status_code == 200
        # Resolve pending approval so leaf finishes.
        aprs = (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]
        assert len(aprs) == 1
        await client.post(
            f"/api/v1/approvals/{aprs[0]['id']}/decision",
            headers={"Idempotency-Key": "ac27-apr"},
            json={"decision": "allow_once", "reason": "Allow"},
        )

        # Resolve STALE consumer via 'restart' -> transitions to READY/PENDING and finishes.
        rst_resp = await client.post(
            f"/api/v1/tasks/{tasks['consumer'].id}/stale-resolve",
            headers={"Idempotency-Key": "ac27-rst"},
            json={"action": "restart", "reason": "Re-run on fresh snapshot"},
        )
        assert rst_resp.status_code == 200

        detail = await _wait_for_run_status(client, run_id, {RunStatus.AWAITING_ACCEPTANCE.value})
        tasks_list = cast("list[dict[str, object]]", detail["tasks"])
        assert all(t["status"] == TaskStatus.COMPLETED.value for t in tasks_list)


# Verify AC-40 handoff creates SHA-256 bundle, new attempt/thread, budget, and expires steers.
async def test_ac40_handoff_bundle_new_thread_budget_and_expired_steers(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    captured_prompts: list[str] = []

    def _resolve(_spec: ThreadSpec | None, turn_input: TurnInput) -> FakeTurnScript | None:
        if turn_input.output_schema is not None:
            return None
        captured_prompts.append(turn_input.text)
        if len(captured_prompts) == 1:
            return FakeTurnScript(
                approval_required=True,
                agent_text=json.dumps(
                    {
                        "taskId": "worker",
                        "attemptId": "att_1",
                        "outcome": "blocked",
                        "summary": "Need handoff",
                        "blockers": ["Waiting for DBA"],
                    }
                ),
            )
        return FakeTurnScript(agent_text="Completed via handoff")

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
        proj = await _create_trusted_project(client, repo_path, key_prefix="ac40")

        task_resp = await client.post(
            f"/api/v1/projects/{proj['id']}/tasks",
            headers={"Idempotency-Key": "ac40-task"},
            json={
                "title": "Handoff target",
                "objective": "Implement module carefully",
                "scope": {"workspaceMode": "read-only"},
                "budget": {
                    "maxAttempts": 3,
                    "maxTurnsPerAttempt": 4,
                    "maxWallTimeSeconds": 600,
                    "softTokenLimit": 50_000,
                },
            },
        )
        assert task_resp.status_code == 201
        task_obj = task_resp.json()
        task_id = str(task_obj["id"])
        run_id = str(task_obj["runId"])

        disp = await client.post(
            f"/api/v1/tasks/{task_id}/actions",
            headers={"Idempotency-Key": "ac40-disp", "If-Match": str(task_obj["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code == 200

        # Wait until attempt 1 is ACTIVE and holding pending approval.
        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            aprs = (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]
            if aprs:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("Timed out waiting for attempt 1 active approval")

        att1 = (await ctx.tasks.list_attempts_for_task(task_id))[0]
        att1_turns = await ctx.runtime_repo.list_turns_for_attempt(att1.id)

        # Create a PENDING message bound to att1 that must be EXPIRED by handoff.
        async with ctx.db.write_tx() as tx:
            old_msg = await ctx.messages_repo.create_message(
                tx,
                run_id=run_id,
                producer_ref="local_user",
                recipient_scope=f"task:{task_id}",
                recipient_task_id=task_id,
                task_id=task_id,
                attempt_id=att1.id,
                msg_type=MessageType.ANSWER.value,
                content={"text": "Old steer should expire"},
                trust_level=MessageTrustLevel.USER.value,
                state=MessageDeliveryState.PENDING.value,
                delivery_attempt_id=att1.id,
            )

        handoff_resp = await client.post(
            f"/api/v1/tasks/{task_id}/handoff",
            headers={"Idempotency-Key": "ac40-hnd"},
            json={
                "reason": "Switch to specialist profile",
                "toProfileId": "specialist@1",
                "handoffNotes": "Pick up from step 2",
            },
        )
        assert handoff_resp.status_code == 200
        hnd = handoff_resp.json()["handoff"]
        assert hnd["bundleHash"].startswith("sha256:")
        assert hnd["fromAttemptId"] == att1.id
        assert hnd["bundle"]["inheritApprovalGrants"] is False
        assert hnd["bundle"]["invalidatePriorSteers"] is True
        assert hnd["bundle"]["remainingBudget"]["attemptsRemaining"] == 2
        assert hnd["bundle"]["handoffNotes"] == "Pick up from step 2"

        # Old message bound to att1 is EXPIRED (AC-40).
        old_msg_after = await ctx.messages_repo.get_message(old_msg.id)
        assert (
            old_msg_after is not None and old_msg_after.state == MessageDeliveryState.EXPIRED.value
        )

        # Wait for attempt 2 to settle into VALIDATING/AWAITING_ACCEPTANCE.
        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            atts = await ctx.tasks.list_attempts_for_task(task_id)
            if len(atts) == 2 and atts[1].handoff_bundle_id == hnd["id"]:
                att2_turns = await ctx.runtime_repo.list_turns_for_attempt(atts[1].id)
                if att2_turns and att2_turns[0].thread_id != att1_turns[0].thread_id:
                    break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("Timed out waiting for handoff attempt 2 on distinct thread")

        assert len(captured_prompts) >= 2
        assert "Pick up from step 2" in captured_prompts[-1], (
            f"len={len(captured_prompts)} prompts={captured_prompts}"
        )


# Verify message bus extracts BLOCKER/QUESTION, delivers ANSWER, records UNKNOWN cleanly.
async def test_message_bus_extraction_answer_delivery_and_unknown_outcome(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    contract_text = json.dumps(
        {
            "taskId": "worker",
            "attemptId": "att_1",
            "outcome": "blocked",
            "summary": "Need input",
            "blockers": ["Waiting on DB port"],
            "openQuestions": ["Should port be 5432?"],
        }
    )
    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(agent_text=contract_text),
            FakeTurnScript(
                agent_text="Proceeding with 5432",
                wait_before_complete_seconds=0.8,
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="msgbus")

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "msg-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "msg-bus",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "worker",
                            "title": "Worker",
                            "objective": "Ask question",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope", "human_acceptance"],
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "msg-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test message bus",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])

        deadline = asyncio.get_running_loop().time() + 6.0
        while asyncio.get_running_loop().time() < deadline:
            msgs = (await client.get(f"/api/v1/runs/{run_id}/messages")).json()["messages"]
            if len(msgs) >= 2:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("Timed out waiting for BLOCKER/QUESTION message extraction")

        q_msg = next(m for m in msgs if m["type"] == MessageType.QUESTION.value)
        assert q_msg["trustLevel"] == MessageTrustLevel.UNTRUSTED_AGENT.value

        # Answering the question marks QUESTION ACKNOWLEDGED and delivers follow-up to idle thread.
        ans = await client.post(
            f"/api/v1/runs/{run_id}/messages",
            headers={"Idempotency-Key": "msg-ans"},
            json={
                "type": MessageType.ANSWER.value,
                "recipientScope": f"task:{q_msg['taskId']}",
                "replyToMessageId": q_msg["id"],
                "content": {"text": "Yes, use 5432"},
            },
        )
        assert ans.status_code == 201
        assert ans.json()["message"]["state"] == MessageDeliveryState.SENT.value
        q_after = await ctx.messages_repo.get_message(q_msg["id"])
        assert q_after is not None and q_after.state == MessageDeliveryState.ACKNOWLEDGED.value

        # Simulated RPC ambiguity on active steer records UNKNOWN without blind retry.
        adapter._config = FakeScenarioConfig(timeout_methods=frozenset({"turn/steer"}))  # pyright: ignore[reportPrivateUsage]
        ambig = await client.post(
            f"/api/v1/runs/{run_id}/messages",
            headers={"Idempotency-Key": "msg-ambig"},
            json={
                "type": MessageType.ANSWER.value,
                "recipientScope": f"task:{q_msg['taskId']}",
                "content": {"text": "Second note"},
            },
        )
        assert ambig.status_code == 201
        assert ambig.json()["message"]["state"] == MessageDeliveryState.UNKNOWN.value


# Verify replanning: REORDER_ONLY auto-apply, FK-safe in-place reconcile, cooldown, max limit.
async def test_replanning_reorder_auto_apply_fk_safe_reconcile_and_limits(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    base_a = WorkflowTaskTemplate(
        logical_key="task_a",
        title="Task A",
        objective="Read A",
        priority=50,
        scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY),
        gates=("schema",),
    )
    base_b = WorkflowTaskTemplate(
        logical_key="task_b",
        title="Task B",
        objective="Read B",
        priority=40,
        depends_on=(TaskDependency(task_id="task_a", condition=DependencyCondition.ACCEPTED),),
        scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY),
        gates=("schema", "human_acceptance"),
    )
    reordered_proposal = PlannerProposalSchema(
        workflow=WorkflowDefinition(
            name="replan-wf",
            policy=WorkflowPolicy(max_active_tasks=2, approval_profile=ApprovalProfile.BALANCED),
            tasks=(base_a.model_copy(update={"priority": 80}), base_b),
        ),
        estimates=PlannerEstimate(
            max_parallel_writers=1, total_attempts_budget=4, total_turns_budget=8
        ),
    )
    # Scope/gate change: keep task_a, remove task_b (skip), add task_c.
    scoped_proposal = PlannerProposalSchema(
        workflow=WorkflowDefinition(
            name="replan-wf",
            policy=WorkflowPolicy(max_active_tasks=2, approval_profile=ApprovalProfile.BALANCED),
            tasks=(
                base_a.model_copy(update={"priority": 80}),
                WorkflowTaskTemplate(
                    logical_key="task_c",
                    title="Task C",
                    objective="New C",
                    depends_on=(
                        TaskDependency(task_id="task_a", condition=DependencyCondition.ACCEPTED),
                    ),
                    scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY),
                    gates=("schema",),
                ),
            ),
        ),
        estimates=PlannerEstimate(
            max_parallel_writers=1, total_attempts_budget=4, total_turns_budget=8
        ),
    )

    adapter = FakeReplayAdapter(
        config=FakeScenarioConfig(
            default_script=FakeTurnScript(approval_required=True, agent_text="Running")
        ),
        planner_scripts=[
            FakeTurnScript(structured_output=reordered_proposal),
            FakeTurnScript(structured_output=scoped_proposal),
        ],
    )
    cfg = DiacheirisiConfig(
        scheduler=SchedulerConfig(max_replan_proposals_per_run=2, replan_cooldown_seconds=0)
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="replan")

        wf_resp = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "rep-wf"},
            json={
                "projectId": proj["id"],
                "definition": WorkflowDefinition(
                    name="replan-wf",
                    policy=WorkflowPolicy(
                        max_active_tasks=2, approval_profile=ApprovalProfile.BALANCED
                    ),
                    tasks=(base_a, base_b),
                ).model_dump(by_alias=True, mode="json"),
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "rep-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf_resp.json()["workflow"]["id"],
                "goalRequest": "Test replanning",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])

        # Wait for task_a to have an active attempt.
        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            tasks = {t.logical_key: t for t in await ctx.tasks.list_tasks(run_id=run_id)}
            if tasks["task_a"].status is TaskStatus.RUNNING:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("Timed out waiting for task_a RUNNING")

        # 1. REORDER_ONLY auto-applies under balanced policy.
        rep1 = await client.post(
            f"/api/v1/runs/{run_id}/replan",
            headers={"Idempotency-Key": "rep-1"},
            json={"triggerType": "user_request", "reason": "Prioritize task_a"},
        )
        assert rep1.status_code == 200
        prop1 = rep1.json()["proposal"]
        assert prop1["changeKind"] == ReplanChangeKind.REORDER_ONLY.value
        assert prop1["status"] == ReplanProposalStatus.AUTO_APPLIED.value

        # 2. SCOPE_OR_GATE_CHANGE requires human approval and reconciles DAG in-place safely.
        rep2 = await client.post(
            f"/api/v1/runs/{run_id}/replan",
            headers={"Idempotency-Key": "rep-2"},
            json={"triggerType": "blocker", "reason": "Replace task_b with task_c"},
        )
        assert rep2.status_code == 200
        prop2 = rep2.json()["proposal"]
        assert prop2["changeKind"] == ReplanChangeKind.SCOPE_OR_GATE_CHANGE.value
        assert prop2["status"] == ReplanProposalStatus.PENDING.value

        apr_rep2 = await client.post(
            f"/api/v1/runs/{run_id}/replan/{prop2['id']}/approve",
            headers={"Idempotency-Key": "rep-2-apr"},
            json={"reason": "Approve new task_c"},
        )
        assert apr_rep2.status_code == 200
        by_key = {t["logicalKey"]: t for t in apr_rep2.json()["tasks"]}
        assert by_key["task_b"]["status"] == TaskStatus.SKIPPED.value
        assert "task_c" in by_key

        # 3. Third replan hits maxReplanProposalsPerRun == 2.
        rep3 = await client.post(
            f"/api/v1/runs/{run_id}/replan",
            headers={"Idempotency-Key": "rep-3"},
            json={"triggerType": "user_request", "reason": "Exceed limit"},
        )
        assert rep3.status_code == 409
