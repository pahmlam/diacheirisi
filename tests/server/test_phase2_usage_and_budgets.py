"""Integration tests for Phase 2 budgets and usage durability (AC-29/49/50/51/56/64)."""

from __future__ import annotations

import asyncio
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import httpx

from diacheirisi.codex_adapter._fake_scenarios import FakeTurnScript, FakeUsageStep
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import RuntimeEvent
from diacheirisi.core.usage import TokenUsageSnapshot
from diacheirisi.schemas.config import BudgetConfig, DiacheirisiConfig
from diacheirisi.schemas.domain import TurnUsageRecord, UsageBreakdown
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    BlockingReason,
    BudgetDimension,
    BudgetScopeType,
    RunStatus,
    TaskStatus,
    TrustStatus,
    UsageSource,
    UsageStatus,
)
from diacheirisi.schemas.events import EventScope
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext
from diacheirisi.store.repos.usage import UsageSampleRecord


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


# Register and trust a project via the HTTP API.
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
        json={"trustStatus": TrustStatus.TRUSTED.value, "reason": "Verified test repo"},
    )
    assert trust.status_code == 200
    return cast("dict[str, object]", trust.json()["project"])


# Wait until task_id reaches one of expected_statuses.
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


# Verify AC-64 budget headroom, unknown tolerance, and AC-29 80% warn / 100% exceed halts.
async def test_ac29_ac64_budget_headroom_80_warn_and_100_exceed_halt(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)

    # Scenario 1: 920/1000 tokens triggers 80% warning and blocks next task via 10% headroom.
    pairing1: list[str] = []
    adapter1 = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(
                usage_steps=(
                    FakeUsageStep(input_tokens=800, cached_input_tokens=200, output_tokens=120),
                )
            )
        ]
    )
    cfg = DiacheirisiConfig(
        budget=BudgetConfig(
            warn_percent=80,
            admission_headroom_percent=10,
            unknown_usage_tolerance=0,
        )
    )
    app1 = create_app(
        cfg,
        adapter=adapter1,
        data_dir=tmp_path / "d1",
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
        proj1 = await _create_trusted_project(client1, repo_path, key_prefix="b1")
        wf1 = await client1.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "b1-wf"},
            json={
                "projectId": proj1["id"],
                "definition": {
                    "name": "budget-headroom",
                    "policy": {"approvalProfile": "balanced", "softTokenLimit": 1000},
                    "tasks": [
                        {
                            "logicalKey": "step1",
                            "title": "Step 1",
                            "objective": "Use 920 tokens",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        },
                        {
                            "logicalKey": "step2",
                            "title": "Step 2",
                            "objective": "Blocked by headroom",
                            "dependsOn": [{"taskId": "step1", "condition": "accepted"}],
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        },
                    ],
                },
            },
        )
        run1 = await client1.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "b1-run"},
            json={
                "projectId": proj1["id"],
                "workflowDefinitionId": wf1.json()["workflow"]["id"],
                "goalRequest": "Test 80% warn + headroom block",
                "autoStart": True,
            },
        )
        run1_id = str(run1.json()["run"]["id"])
        t_map1 = {t.logical_key: t for t in await ctx1.tasks.list_tasks(run_id=run1_id)}
        await _wait_for_task_status(client1, t_map1["step1"].id, {TaskStatus.COMPLETED.value})
        await _wait_for_task_status(client1, t_map1["step2"].id, {TaskStatus.READY.value})
        await ctx1.scheduler_service.tick_schedule()

        # step2 must stay READY with 0 attempts because 1000 - 920 = 80 < 100 headroom.
        assert await ctx1.tasks.list_attempts_for_task(t_map1["step2"].id) == []
        adm1 = await ctx1.budget_service.check_admission_budget(
            project_id=str(proj1["id"]), run_id=run1_id, task_id=t_map1["step2"].id
        )
        assert adm1.allowed is False
        assert adm1.blocking_reason is BlockingReason.BUDGET
        assert adm1.reason_code == "insufficient_token_headroom"

        run_ledger = await ctx1.budgets_repo.get_ledger(
            BudgetScopeType.RUN.value, run1_id, BudgetDimension.TOKENS.value
        )
        assert run_ledger is not None
        assert run_ledger.consumed == 920
        assert run_ledger.warned_at is not None
        assert run_ledger.halted_at is None
        _, evs1 = await ctx1.events_repo.list_events(event_type="budget.warning")
        run_warn_evs = [ev for ev in evs1 if ev.scope.run_id == run1_id]
        assert len(run_warn_evs) == 1

    # Scenario 2: 1150/1000 tokens triggers budget.exceeded (overshoot=True) & unknown blocks.
    pairing2: list[str] = []
    adapter2 = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(
                usage_steps=(
                    FakeUsageStep(input_tokens=1000, cached_input_tokens=100, output_tokens=150),
                )
            )
        ]
    )
    app2 = create_app(
        cfg,
        adapter=adapter2,
        data_dir=tmp_path / "d2",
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
        proj2 = await _create_trusted_project(client2, repo_path, key_prefix="b2")
        wf2 = await client2.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "b2-wf"},
            json={
                "projectId": proj2["id"],
                "definition": {
                    "name": "budget-exceed",
                    "policy": {"approvalProfile": "balanced", "softTokenLimit": 1000},
                    "tasks": [
                        {
                            "logicalKey": "step1",
                            "title": "Step 1",
                            "objective": "Overshoot 1150 tokens",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        },
                        {
                            "logicalKey": "step2",
                            "title": "Step 2",
                            "objective": "Halted after overshoot",
                            "dependsOn": [{"taskId": "step1", "condition": "accepted"}],
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        },
                    ],
                },
            },
        )
        run2 = await client2.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "b2-run"},
            json={
                "projectId": proj2["id"],
                "workflowDefinitionId": wf2.json()["workflow"]["id"],
                "goalRequest": "Test 100% exceed overshoot halt",
                "autoStart": True,
            },
        )
        run2_id = str(run2.json()["run"]["id"])
        t_map2 = {t.logical_key: t for t in await ctx2.tasks.list_tasks(run_id=run2_id)}
        await _wait_for_task_status(client2, t_map2["step1"].id, {TaskStatus.COMPLETED.value})
        await _wait_for_task_status(client2, t_map2["step2"].id, {TaskStatus.READY.value})
        await ctx2.scheduler_service.tick_schedule()
        assert await ctx2.tasks.list_attempts_for_task(t_map2["step2"].id) == []

        ledger2 = await ctx2.budgets_repo.get_ledger(
            BudgetScopeType.RUN.value, run2_id, BudgetDimension.TOKENS.value
        )
        assert ledger2 is not None and ledger2.consumed == 1150 and ledger2.halted_at is not None
        _, exc_evs = await ctx2.events_repo.list_events(event_type="budget.exceeded")
        run_exc_evs = [ev for ev in exc_evs if ev.scope.run_id == run2_id]
        assert len(run_exc_evs) == 1 and run_exc_evs[0].payload["overshoot"] is True

        # Unknown usage > unknownUsageTolerance also blocks admission via BUDGET.
        async with ctx2.db.write_tx() as tx:
            await ctx2.budgets_repo.apply_token_delta(
                tx,
                scopes=((BudgetScopeType.TASK.value, t_map2["step2"].id),),
                delta_consumed=0,
                delta_unknown=1,
            )
        task2_tok_ledger = await ctx2.budgets_repo.get_ledger(
            BudgetScopeType.TASK.value, t_map2["step2"].id, BudgetDimension.TOKENS.value
        )
        assert task2_tok_ledger is not None and task2_tok_ledger.unknown_amount == 1
        adm_unknown = await ctx2.budget_service.check_admission_budget(
            project_id=str(proj2["id"]), run_id=run2_id, task_id=t_map2["step2"].id
        )
        assert adm_unknown.allowed is False
        assert adm_unknown.blocking_reason is BlockingReason.BUDGET
        assert adm_unknown.reason_code == "unknown_usage_exceeds_tolerance"


# Verify AC-49/50/51/56 usage rehydration, late revisions, unallocated gaps, attach, idempotency.
async def test_ac49_ac50_ac51_ac56_usage_rehydration_revisions_gaps_and_idempotency(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    data_dir = tmp_path / "data"
    pairing1: list[str] = []

    adapter1 = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(
                usage_steps=(
                    FakeUsageStep(input_tokens=500, cached_input_tokens=100, output_tokens=50),
                )
            )
        ]
    )
    app1 = create_app(
        DiacheirisiConfig(),
        adapter=adapter1,
        data_dir=data_dir,
        pairing_url_callback=pairing1.append,
    )

    internal_thread_id = ""
    codex_thread_id = ""
    internal_turn1_id = ""
    codex_turn1_id = ""
    run_id = ""
    project_id = ""
    task_id = ""

    async with (
        app1.router.lifespan_context(app1),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app1),
            base_url="http://127.0.0.1:8765",
        ) as client1,
    ):
        await _pair_client(client1, pairing1)
        ctx1 = cast("AppContext", app1.state.ctx)
        proj = await _create_trusted_project(client1, repo_path, key_prefix="usg")
        project_id = str(proj["id"])
        wf = await client1.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "usg-wf"},
            json={
                "projectId": project_id,
                "definition": {
                    "name": "usage-durability",
                    "policy": {"approvalProfile": "balanced", "softTokenLimit": 5000},
                    "tasks": [
                        {
                            "logicalKey": "u1",
                            "title": "Usage 1",
                            "objective": "Run turn 1",
                            "scope": {"workspaceMode": "read-only"},
                            "gates": ["scope"],
                        }
                    ],
                },
            },
        )
        run_resp = await client1.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "usg-run"},
            json={
                "projectId": project_id,
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test usage durability",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        task = (await ctx1.tasks.list_tasks(run_id=run_id))[0]
        task_id = task.id
        await _wait_for_task_status(client1, task_id, {TaskStatus.COMPLETED.value})

        att = (await ctx1.tasks.list_attempts_for_task(task_id))[0]
        turns = await ctx1.runtime_repo.list_turns_for_attempt(att.id)
        internal_turn1_id = turns[0].id
        assert turns[0].codex_turn_id is not None
        codex_turn1_id = turns[0].codex_turn_id
        internal_thread_id = turns[0].thread_id
        thr_rec = await ctx1.runtime_repo.get_thread(internal_thread_id)
        assert thr_rec is not None
        codex_thread_id = thr_rec.codex_thread_id

        # AC-50: simulate in-memory cache eviction and send late sample -> usage_revisions row.
        ctx1.usage_service._turn_states.clear()  # pyright: ignore[reportPrivateUsage]
        ctx1.usage_service._internal_turn_ids.clear()  # pyright: ignore[reportPrivateUsage]
        ctx1.usage_service._turn_scopes.clear()  # pyright: ignore[reportPrivateUsage]

        late_event = RuntimeEvent(
            connection_generation=ctx1.runtime_service.connection_generation,
            method="thread/tokenUsage/updated",
            kind="notification",
            received_at=datetime.now(UTC),
            thread_id=codex_thread_id,
            turn_id=codex_turn1_id,
            payload={
                "params": {
                    "threadId": codex_thread_id,
                    "turnId": codex_turn1_id,
                    "tokenUsage": {
                        "total": {
                            "inputTokens": 700,
                            "cachedInputTokens": 150,
                            "outputTokens": 80,
                            "totalTokens": 780,
                        }
                    },
                }
            },
        )
        await ctx1.usage_service.handle_usage_event(late_event, account_scope="acct_fake_01")

        updated_usage = await ctx1.usage_repo.get_turn_usage(internal_thread_id, internal_turn1_id)
        assert updated_usage is not None
        assert updated_usage.breakdown.total_tokens == 780
        assert updated_usage.status is UsageStatus.FINAL
        revisions = await ctx1.usage_repo.list_usage_revisions(updated_usage.id)
        assert len(revisions) >= 2
        assert any(rev.reason == "late_correction" for rev in revisions)

        run_ledger = await ctx1.budgets_repo.get_ledger(
            BudgetScopeType.RUN.value, run_id, BudgetDimension.TOKENS.value
        )
        assert run_ledger is not None and run_ledger.consumed == 780

        # AC-56: re-ingesting identical sample/status/breakdown produces 0 delta (idempotent).
        async with ctx1.db.write_tx() as tx:
            dup_sample = UsageSampleRecord(
                sample_id=updated_usage.end_sample_id or "smp_dup",
                account_namespace="acct_fake_01",
                thread_id=internal_thread_id,
                turn_id=codex_turn1_id,
                counter_epoch=0,
                connection_generation=1,
                scope="thread_total",
                raw_counter={"inputTokens": 700, "outputTokens": 80},
                native_event_ref="thread/tokenUsage/updated:dup",
                observed_at=datetime.now(UTC),
                validation_state="valid",
            )
            _, delta_dup, _ = await ctx1.usage_repo.ingest_turn_usage_and_update_ledgers(
                tx,
                sample=dup_sample,
                record=TurnUsageRecord(
                    id=updated_usage.id,
                    thread_id=internal_thread_id,
                    turn_id=internal_turn1_id,
                    counter_epoch=0,
                    revision=updated_usage.revision,
                    end_sample_id=updated_usage.end_sample_id,
                    breakdown=UsageBreakdown(
                        input_tokens=700,
                        cached_input_tokens=150,
                        uncached_input_tokens=550,
                        output_tokens=80,
                        total_tokens=780,
                        runtime_reported_total_tokens=780,
                        cache_hit_rate=150 / 700,
                    ),
                    status=UsageStatus.FINAL,
                    source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
                    observed_at=updated_usage.observed_at,
                ),
                budget_scopes=((BudgetScopeType.RUN.value, run_id),),
            )
            assert delta_dup == 0

        # AC-51: missing intermediate turn boundaries write to usage_unallocated without splitting.
        gap = await ctx1.usage_service.reconcile_thread_usage_gap(
            account_namespace="acct_fake_01",
            internal_thread_id=internal_thread_id,
            counter_epoch=0,
            interval_start_turn_id="trn_a",
            interval_end_turn_id="trn_b",
            baseline_total=TokenUsageSnapshot(input_tokens=700, output_tokens=80),
            end_total=TokenUsageSnapshot(input_tokens=1700, output_tokens=280),
            scope=EventScope(project_id=project_id, run_id=run_id, task_id=task_id),
        )
        assert gap.delta["totalTokens"] == "1200"
        unalloc_rows = await ctx1.usage_repo.list_usage_unallocated(thread_id=internal_thread_id)
        assert len(unalloc_rows) == 1
        ledger_after_gap = await ctx1.budgets_repo.get_ledger(
            BudgetScopeType.RUN.value, run_id, BudgetDimension.TOKENS.value
        )
        assert ledger_after_gap is not None and ledger_after_gap.unknown_amount == 1200

    # AC-49: restart app against same data_dir and verify rehydrate_from_db restores baseline!
    pairing2: list[str] = []
    app2 = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=data_dir,
        pairing_url_callback=pairing2.append,
    )
    async with app2.router.lifespan_context(app2):
        ctx2 = cast("AppContext", app2.state.ctx)
        rehydrated_base, _ = ctx2.usage_service.get_baseline(internal_thread_id)
        assert rehydrated_base.input_tokens == 700
        assert rehydrated_base.output_tokens == 80

        # Resume/fork attach snapshot seeds baseline without inflating the next turn's delta.
        ctx2.usage_service.mark_thread_attaching(
            internal_thread_id,
            expected_historical_codex_turn_id=codex_turn1_id,
        )
        attach_ev = RuntimeEvent(
            connection_generation=ctx2.runtime_service.connection_generation,
            method="thread/tokenUsage/updated",
            kind="notification",
            received_at=datetime.now(UTC),
            thread_id=codex_thread_id,
            turn_id=codex_turn1_id,
            payload={
                "params": {
                    "threadId": codex_thread_id,
                    "turnId": codex_turn1_id,
                    "tokenUsage": {
                        "total": {
                            "inputTokens": 2000,
                            "cachedInputTokens": 500,
                            "outputTokens": 400,
                            "totalTokens": 2400,
                        }
                    },
                }
            },
        )
        await ctx2.usage_service.handle_usage_event(attach_ev, account_scope="acct_fake_01")
        seeded_base, _ = ctx2.usage_service.get_baseline(internal_thread_id)
        assert seeded_base.input_tokens == 2000 and seeded_base.output_tokens == 400

        # Register a follow-up turn and emit 2500/500 -> turn delta must be 500/100 (total 600).
        att2 = (await ctx2.tasks.list_attempts_for_task(task_id))[0]
        async with ctx2.db.write_tx() as tx:
            t2 = await ctx2.runtime_repo.create_turn(
                tx, thread_id=internal_thread_id, attempt_id=att2.id, input_hash="h2" * 32
            )
            await ctx2.runtime_repo.update_turn_status(
                tx,
                t2.id,
                raw_status="inProgress",
                normalized_status=turns[0].normalized_status,
                codex_turn_id="codex_turn_post_resume",
            )
        await ctx2.usage_service.register_turn_started(
            account_scope="acct_fake_01",
            internal_thread_id=internal_thread_id,
            internal_turn_id=t2.id,
            codex_turn_id="codex_turn_post_resume",
            prompt_id=None,
            scope=EventScope(
                project_id=project_id, run_id=run_id, task_id=task_id, attempt_id=att2.id
            ),
        )
        next_ev = RuntimeEvent(
            connection_generation=ctx2.runtime_service.connection_generation,
            method="thread/tokenUsage/updated",
            kind="notification",
            received_at=datetime.now(UTC),
            thread_id=codex_thread_id,
            turn_id="codex_turn_post_resume",
            payload={
                "params": {
                    "threadId": codex_thread_id,
                    "turnId": "codex_turn_post_resume",
                    "tokenUsage": {
                        "total": {
                            "inputTokens": 2500,
                            "cachedInputTokens": 600,
                            "outputTokens": 500,
                            "totalTokens": 3000,
                        }
                    },
                }
            },
        )
        await ctx2.usage_service.handle_usage_event(next_ev, account_scope="acct_fake_01")
        post_resume = await ctx2.usage_repo.get_turn_usage(internal_thread_id, t2.id)
        assert post_resume is not None
        assert post_resume.breakdown.input_tokens == 500
        assert post_resume.breakdown.output_tokens == 100
        assert post_resume.breakdown.total_tokens == 600
        _ = RunStatus.COMPLETED
