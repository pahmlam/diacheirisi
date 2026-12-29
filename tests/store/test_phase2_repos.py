"""Tests for Phase 2 repositories: Workflow, Lease, Gate, Budget, Integration, and Usage."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from diacheirisi.schemas.domain import TaskContract, TurnUsageRecord, UsageBreakdown
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    DependencyCondition,
    RuntimeHostMode,
    UsageSource,
    UsageStatus,
)
from diacheirisi.schemas.errors import StaleVersionError, StateConflictError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.database import Database
from diacheirisi.store.migrator import apply_migrations
from diacheirisi.store.repos.budgets import BudgetRepository
from diacheirisi.store.repos.gates import GateRepository
from diacheirisi.store.repos.integration import IntegrationRepository
from diacheirisi.store.repos.leases import LeaseRepository
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.tasks import TaskRepository
from diacheirisi.store.repos.usage import UsageRepository, UsageSampleRecord
from diacheirisi.store.repos.workflows import TaskDependencyInput, WorkflowRepository


# Seed project, run, agent, two tasks, thread, turn, and artifact for Phase 2 repo tests.
async def _seed_phase2_context(
    db: Database,
    tmp_path: Path,
) -> dict[str, str]:
    proj_repo = ProjectRepository(db)
    task_repo = TaskRepository(db)
    runtime_repo = RuntimeRepository(db)
    artifacts = ArtifactStore(tmp_path / "artifacts")
    blob = await artifacts.store_text("artifact content", redact=True)

    async with db.write_tx() as tx:
        project = await proj_repo.create_project(
            tx,
            repo_identity="/tmp/p2_repo/.git",
            canonical_root="/tmp/p2_repo",
            name="p2-demo",
        )
        goal = await proj_repo.create_goal(tx, project_id=project.id, user_request="Run DAG")
        run = await proj_repo.create_run(
            tx,
            project_id=project.id,
            goal_id=goal.id,
            base_sha="a" * 40,
            target_ref="main",
            approval_profile=ApprovalProfile.BALANCED,
        )
        await task_repo.ensure_profile(
            tx,
            profile_id="default@1",
            name="default",
            version=1,
            role="worker",
            instructions="Implement task",
        )
        agent = await task_repo.create_agent(
            tx,
            project_id=project.id,
            profile_id="default@1",
            logical_name="worker-1",
        )
        t1_id = new_ulid("task")
        t2_id = new_ulid("task")
        await task_repo.create_task(
            tx,
            project_id=project.id,
            logical_key="step1",
            contract=TaskContract(
                id=t1_id,
                workflow_run_id=run.id,
                title="Step 1",
                objective="Produce artifact",
            ),
        )
        await task_repo.create_task(
            tx,
            project_id=project.id,
            logical_key="step2",
            contract=TaskContract(
                id=t2_id,
                workflow_run_id=run.id,
                title="Step 2",
                objective="Consume artifact",
            ),
        )
        attempt = await task_repo.create_attempt(
            tx,
            task_id=t1_id,
            agent_id=agent.id,
            attempt_no=1,
            base_sha="a" * 40,
        )
        host = await runtime_repo.create_runtime_host(
            tx,
            mode=RuntimeHostMode.STDIO_CHILD,
            binary_version="0.179.0",
            protocol_fingerprint="sha256:test",
            pid=4321,
            socket_path=None,
            ownership_nonce="nonce_p2",
            account_scope="acct_p2",
        )
        thread = await runtime_repo.upsert_thread(
            tx,
            runtime_host_ref=host.id,
            account_scope="acct_p2",
            codex_thread_id="codex_thr_p2",
        )
        await runtime_repo.bind_thread(tx, attempt_id=attempt.id, thread_id=thread.id, generation=1)
        turn = await runtime_repo.create_turn(
            tx, thread_id=thread.id, attempt_id=attempt.id, input_hash="h" * 64
        )
        art = await artifacts.record_metadata(
            tx,
            blob=blob,
            producer_ref=t1_id,
            artifact_type="contract_spec",
        )

    return {
        "project_id": project.id,
        "run_id": run.id,
        "task1_id": t1_id,
        "task2_id": t2_id,
        "attempt_id": attempt.id,
        "thread_id": thread.id,
        "turn_id": turn.id,
        "artifact_id": art.id,
        "artifact_sha256": art.sha256,
    }


# Verify WorkflowRepository definitions, task dependencies, manual sign-off, and artifact deps.
async def test_workflow_repository_definitions_and_dependencies(tmp_path: Path) -> None:
    async with Database(tmp_path / "wf.sqlite") as db:
        await apply_migrations(db)
        ids = await _seed_phase2_context(db, tmp_path)
        wf_repo = WorkflowRepository(db)
        now = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)

        async with db.write_tx() as tx:
            d1 = await wf_repo.create_definition(
                tx,
                project_id=ids["project_id"],
                name="deploy-check",
                version=1,
                definition_json='{"name":"deploy-check"}',
                definition_hash="sha256:111",
                created_by="local_user",
                now=now,
            )
            with pytest.raises(StateConflictError):
                await wf_repo.create_definition(
                    tx,
                    project_id=ids["project_id"],
                    name="deploy-check",
                    version=1,
                    definition_json='{"name":"deploy-check"}',
                    definition_hash="sha256:111",
                    created_by="local_user",
                )
            d2 = await wf_repo.create_definition(
                tx,
                project_id=ids["project_id"],
                name="deploy-check",
                version=2,
                definition_json='{"name":"deploy-check","version":2}',
                definition_hash="sha256:222",
                created_by="local_user",
                now=now,
            )

        assert (await wf_repo.get_definition(d1.id)) == d1
        latest = await wf_repo.get_latest_definition(ids["project_id"], "deploy-check")
        assert latest == d2
        assert len(await wf_repo.list_definitions(project_id=ids["project_id"])) == 2

        async with db.write_tx() as tx:
            deps = await wf_repo.create_task_dependencies(
                tx,
                run_id=ids["run_id"],
                dependencies=(
                    TaskDependencyInput(
                        task_id=ids["task2_id"],
                        predecessor_id=ids["task1_id"],
                        condition=DependencyCondition.MANUAL,
                    ),
                    TaskDependencyInput(
                        task_id=ids["task2_id"],
                        predecessor_id=ids["task1_id"],
                        condition=DependencyCondition.ARTIFACT,
                        required_artifact_type="contract_spec",
                    ),
                ),
            )
            with pytest.raises(StateConflictError):
                await wf_repo.create_task_dependencies(
                    tx,
                    run_id=ids["run_id"],
                    dependencies=(
                        TaskDependencyInput(
                            task_id=ids["task2_id"],
                            predecessor_id=ids["task1_id"],
                            condition=DependencyCondition.MANUAL,
                        ),
                    ),
                )
            manual_done = await wf_repo.mark_manual_dependency_satisfied(
                tx, deps[0].id, actor="local_user"
            )
            assert manual_done.manual_satisfied is True
            assert manual_done.manual_satisfied_by == "local_user"
            with pytest.raises(StateConflictError):
                await wf_repo.mark_manual_dependency_satisfied(tx, deps[1].id, actor="local_user")

            adep1 = await wf_repo.record_artifact_dependency(
                tx,
                run_id=ids["run_id"],
                consumer_task_id=ids["task2_id"],
                consumer_task_revision=1,
                artifact_id=ids["artifact_id"],
                expected_hash=ids["artifact_sha256"],
            )
            adep_dup = await wf_repo.record_artifact_dependency(
                tx,
                run_id=ids["run_id"],
                consumer_task_id=ids["task2_id"],
                consumer_task_revision=1,
                artifact_id=ids["artifact_id"],
                expected_hash=ids["artifact_sha256"],
            )
            assert adep_dup.id == adep1.id

        listed_deps = await wf_repo.list_task_dependencies(ids["run_id"], task_id=ids["task2_id"])
        assert len(listed_deps) == 2
        assert len(await wf_repo.list_artifact_dependencies(ids["task2_id"])) == 1


# Verify LeaseRepository enforces uq_leases_active_resource, monotonic generations, and locks.
async def test_lease_repository_uniqueness_generation_and_path_reservations(tmp_path: Path) -> None:
    async with Database(tmp_path / "leases.sqlite") as db:
        await apply_migrations(db)
        ids = await _seed_phase2_context(db, tmp_path)
        lease_repo = LeaseRepository(db)
        t0 = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)

        async with db.write_tx() as tx:
            l1 = await lease_repo.acquire_lease(
                tx,
                resource_type="attempt",
                resource_key=ids["attempt_id"],
                owner_id="sched_1",
                ttl_seconds=30,
                now=t0,
            )
            assert l1.generation == 1
            with pytest.raises(StateConflictError) as dup_exc:
                await lease_repo.acquire_lease(
                    tx,
                    resource_type="attempt",
                    resource_key=ids["attempt_id"],
                    owner_id="sched_2",
                    ttl_seconds=30,
                    now=t0,
                )
            assert dup_exc.value.code == "RESOURCE_LEASE_HELD"

            renewed = await lease_repo.renew_active_leases(
                tx, owner_ids=("sched_1",), now=t0 + timedelta(seconds=10)
            )
            assert len(renewed) == 1
            assert renewed[0].expires_at == t0 + timedelta(seconds=40)

            await lease_repo.create_path_reservations(
                tx,
                lease_id=l1.id,
                run_id=ids["run_id"],
                task_id=ids["task1_id"],
                attempt_id=ids["attempt_id"],
                repo_identity="/tmp/p2_repo/.git",
                scopes=("*",),
                access_mode="exclusive_integration",
                now=t0,
            )
            with pytest.raises(StateConflictError) as scope_exc:
                await lease_repo.create_path_reservations(
                    tx,
                    lease_id=l1.id,
                    run_id=ids["run_id"],
                    task_id=ids["task2_id"],
                    attempt_id=ids["attempt_id"],
                    repo_identity="/tmp/p2_repo/.git",
                    scopes=("*",),
                    access_mode="exclusive_integration",
                    now=t0,
                )
            assert scope_exc.value.code == "SCOPE_CONFLICT"

            reconciling = await lease_repo.mark_expired_leases_reconciling(
                tx, now=t0 + timedelta(seconds=45)
            )
            assert len(reconciling) == 1 and reconciling[0].state == "RECONCILING"

            with pytest.raises(StaleVersionError):
                await lease_repo.release_lease(tx, l1.id, expected_generation=99)

            released = await lease_repo.release_lease(
                tx, l1.id, expected_generation=1, now=t0 + timedelta(seconds=50)
            )
            assert released.state == "RELEASED"

        assert await lease_repo.list_active_path_reservations("/tmp/p2_repo/.git") == []

        async with db.write_tx() as tx:
            l2 = await lease_repo.acquire_lease(
                tx,
                resource_type="attempt",
                resource_key=ids["attempt_id"],
                owner_id="sched_2",
                ttl_seconds=30,
                now=t0 + timedelta(seconds=60),
            )
            assert l2.generation == 2


# Verify GateRepository, BudgetRepository, and IntegrationRepository CRUD and locking.
async def test_gate_budget_and_integration_repositories(tmp_path: Path) -> None:
    async with Database(tmp_path / "repos.sqlite") as db:
        await apply_migrations(db)
        ids = await _seed_phase2_context(db, tmp_path)
        gate_repo = GateRepository(db)
        budget_repo = BudgetRepository(db)
        integ_repo = IntegrationRepository(db)

        # GateRepository: upsert def, create/complete run, stale marking, waiver guard.
        async with db.write_tx() as tx:
            gdef = await gate_repo.upsert_gate_definition(
                tx,
                project_id=ids["project_id"],
                name="unit-tests",
                version=1,
                gate_type="tests",
                config={"command": ["pytest"]},
                config_hash="sha256:cfg1",
                waive_allowed=True,
                approved_by="local_user",
                approved_at=datetime.now(UTC),
            )
            grun1 = await gate_repo.create_gate_run(
                tx,
                project_id=ids["project_id"],
                run_id=ids["run_id"],
                task_id=ids["task1_id"],
                attempt_id=ids["attempt_id"],
                gate_definition_id=gdef.id,
                gate_id="unit-tests",
                gate_version=1,
                gate_type="tests",
                executor="runtime-sandboxed",
                candidate_sha="b" * 40,
                base_sha="a" * 40,
                config_hash="sha256:cfg1",
            )
            completed = await gate_repo.complete_gate_run(
                tx, grun1.id, result="FAIL", exit_code=1, reason="1 failed"
            )
            assert completed.result == "FAIL"
            with pytest.raises(StateConflictError):
                await gate_repo.complete_gate_run(tx, grun1.id, result="PASS", exit_code=0)

            stale_count = await gate_repo.mark_gate_runs_stale(
                tx,
                run_id=ids["run_id"],
                task_id=ids["task1_id"],
                current_candidate_sha="c" * 40,
            )
            assert stale_count == 1
            with pytest.raises(StateConflictError):
                await gate_repo.waive_gate_run(tx, grun1.id, actor="user", reason="old")

            grun2 = await gate_repo.create_gate_run(
                tx,
                project_id=ids["project_id"],
                run_id=ids["run_id"],
                task_id=ids["task1_id"],
                gate_id="unit-tests",
                gate_version=1,
                gate_type="tests",
                executor="runtime-sandboxed",
                candidate_sha="c" * 40,
                config_hash="sha256:cfg1",
                result="FAIL",
            )
            waived = await gate_repo.waive_gate_run(
                tx, grun2.id, actor="local_user", reason="known flake"
            )
            assert waived.result == "WAIVED"

        assert len(await gate_repo.list_gate_runs(run_id=ids["run_id"], include_stale=False)) == 1

        # BudgetRepository: slots reserve/release, consumed, tokens, and threshold flags.
        async with db.write_tx() as tx:
            await budget_repo.ensure_ledger(
                tx,
                scope_type="run",
                scope_id=ids["run_id"],
                dimension="slots",
                limit_value=2,
            )
            res_slot = await budget_repo.reserve_slot(tx, "run", ids["run_id"])
            assert res_slot.reserved == 1
            rel_slot = await budget_repo.release_slot(tx, "run", ids["run_id"])
            assert rel_slot is not None and rel_slot.reserved == 0
            inc = await budget_repo.increment_consumed(
                tx, scope_type="run", scope_id=ids["run_id"], dimension="attempts", delta=1
            )
            assert inc.consumed == 1

        # IntegrationRepository: create candidate and optimistic version locking.
        now_ms = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)
        async with db.write_tx() as tx:
            cand = await integ_repo.create_candidate(
                tx,
                run_id=ids["run_id"],
                project_id=ids["project_id"],
                branch_ref="refs/heads/diacheirisi/int-1",
                base_sha="a" * 40,
                target_ref="main",
                target_head_sha_at_build="a" * 40,
                now=now_ms,
            )
            updated_cand = await integ_repo.update_candidate(
                tx,
                cand.id,
                expected_version=1,
                status="READY",
                candidate_sha="d" * 40,
                diff_summary={"filesChanged": 2},
                now=now_ms,
            )
            assert updated_cand.version == 2
            with pytest.raises(StaleVersionError):
                await integ_repo.update_candidate(
                    tx, cand.id, expected_version=1, status="ACCEPTED"
                )
        assert (await integ_repo.get_latest_candidate_for_run(ids["run_id"])) == updated_cand


# Verify AC-10/AC-56 atomic usage ingestion + budget ledger updates + unallocated gaps.
async def test_ac10_ac56_atomic_usage_ingest_ledgers_and_unallocated(tmp_path: Path) -> None:
    async with Database(tmp_path / "usage_p2.sqlite") as db:
        await apply_migrations(db)
        ids = await _seed_phase2_context(db, tmp_path)
        usage_repo = UsageRepository(db)
        budget_repo = BudgetRepository(db)
        scopes = (("global", "global"), ("project", ids["project_id"]), ("run", ids["run_id"]))
        now = datetime.now(UTC)

        async with db.write_tx() as tx:
            for scope_type, scope_id in scopes:
                await budget_repo.ensure_ledger(
                    tx,
                    scope_type=scope_type,
                    scope_id=scope_id,
                    dimension="tokens",
                    limit_value=10_000,
                )

            smp1 = UsageSampleRecord(
                sample_id="smp_1",
                account_namespace="acct_p2",
                thread_id=ids["thread_id"],
                turn_id=ids["turn_id"],
                counter_epoch=0,
                connection_generation=1,
                scope="thread_total",
                raw_counter={"inputTokens": 400, "outputTokens": 100},
                native_event_ref="thread/tokenUsage/updated:t1",
                observed_at=now,
                validation_state="valid",
            )
            rec1 = TurnUsageRecord(
                id="u_1",
                thread_id=ids["thread_id"],
                turn_id=ids["turn_id"],
                counter_epoch=0,
                revision=1,
                end_sample_id="smp_1",
                breakdown=UsageBreakdown(input_tokens=400, output_tokens=100, total_tokens=500),
                status=UsageStatus.LIVE,
                source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
                observed_at=now,
            )
            _, delta1, ledgers1 = await usage_repo.ingest_turn_usage_and_update_ledgers(
                tx, sample=smp1, record=rec1, budget_scopes=scopes, now=now
            )
            assert delta1 == 500
            assert all(ledger.consumed == 500 for ledger in ledgers1)

            # Re-ingesting identical sample/status/breakdown is idempotent with 0 ledger delta.
            _, delta_dup, ledgers_dup = await usage_repo.ingest_turn_usage_and_update_ledgers(
                tx, sample=smp1, record=rec1, budget_scopes=scopes, now=now
            )
            assert delta_dup == 0
            assert ledgers_dup == []

            # Updating the same turn to 900 total adds only the +400 delta to ledgers.
            smp2 = UsageSampleRecord(
                sample_id="smp_2",
                account_namespace="acct_p2",
                thread_id=ids["thread_id"],
                turn_id=ids["turn_id"],
                counter_epoch=0,
                connection_generation=1,
                scope="thread_total",
                raw_counter={"inputTokens": 700, "outputTokens": 200},
                native_event_ref="thread/tokenUsage/updated:t1",
                observed_at=now + timedelta(seconds=1),
                validation_state="valid",
            )
            rec2 = rec1.model_copy(
                update={
                    "revision": 2,
                    "end_sample_id": "smp_2",
                    "breakdown": UsageBreakdown(
                        input_tokens=700, output_tokens=200, total_tokens=900
                    ),
                }
            )
            _, delta2, ledgers2 = await usage_repo.ingest_turn_usage_and_update_ledgers(
                tx, sample=smp2, record=rec2, budget_scopes=scopes, now=now
            )
            assert delta2 == 400
            assert all(ledger.consumed == 900 for ledger in ledgers2)

            unalloc = await usage_repo.record_usage_unallocated(
                tx,
                account_namespace="acct_p2",
                thread_id=ids["thread_id"],
                counter_epoch=0,
                delta={"inputTokens": 250, "outputTokens": 50, "totalTokens": 300},
                reason="missing_intermediate_turn_snapshots",
            )
            resolved = await usage_repo.resolve_usage_unallocated(
                tx, unalloc.id, state="RECONCILED"
            )
            assert resolved.state == "RECONCILED"

        protected = await usage_repo.list_protected_sample_ids()
        assert "smp_2" in protected
        assert len(await usage_repo.list_usage_unallocated(thread_id=ids["thread_id"])) == 1
