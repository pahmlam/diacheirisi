"""Tests for SQLite WAL Database, migrations, partial unique constraints, and AC-44 fail-closed."""

import os
import shutil
import sqlite3
import stat
from pathlib import Path

import pytest

from diacheirisi.schemas.domain import TaskContract
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    AttemptState,
    RuntimeHostMode,
    TaskStatus,
)
from diacheirisi.schemas.errors import StaleVersionError, StateConflictError, StorageError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store.database import Database
from diacheirisi.store.migrator import apply_migrations, get_schema_version
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.tasks import TaskRepository


# Helper creating a project, goal, run, profile, agent, and task inside an empty migrated DB.
async def _seed_task_fixtures(
    db: Database,
    *,
    repo_root: str = "/tmp/repo",
) -> tuple[str, str, str, str]:
    proj_repo = ProjectRepository(db)
    task_repo = TaskRepository(db)
    async with db.write_tx() as tx:
        project = await proj_repo.create_project(
            tx,
            repo_identity=f"{repo_root}/.git",
            canonical_root=repo_root,
            name="demo",
        )
        goal = await proj_repo.create_goal(tx, project_id=project.id, user_request="Run task")
        run = await proj_repo.create_run(
            tx,
            project_id=project.id,
            goal_id=goal.id,
            base_sha="a" * 40,
            target_ref="main",
            approval_profile=ApprovalProfile.STRICT,
        )
        await task_repo.ensure_profile(
            tx,
            profile_id="default@1",
            name="default",
            version=1,
            role="implementer",
            instructions="Implement changes",
        )
        agent = await task_repo.create_agent(
            tx,
            project_id=project.id,
            profile_id="default@1",
            logical_name="agent-1",
        )
        task_id = new_ulid("task")
        contract = TaskContract(
            id=task_id,
            workflow_run_id=run.id,
            title="Test task",
            objective="Verify store behavior",
        )
        await task_repo.create_task(tx, project_id=project.id, contract=contract)
    return project.id, run.id, agent.id, task_id


# Verify migrations run from empty DB, set PRAGMA user_version, WAL mode, and foreign_keys=ON.
async def test_migration_from_empty_db_sets_user_version_and_pragmas(tmp_path: Path) -> None:
    db_path = tmp_path / "diacheirisi.sqlite"
    async with Database(db_path) as db:
        assert await get_schema_version(db) == 0
        applied = await apply_migrations(db)
        assert applied == [1, 2, 3, 4, 5]
        assert await get_schema_version(db) == 5
        # Second migration run is a no-op.
        assert await apply_migrations(db) == []

        journal_row = await db.fetch_one("PRAGMA journal_mode")
        fk_row = await db.fetch_one("PRAGMA foreign_keys")
        assert journal_row is not None and str(journal_row[0]).lower() == "wal"
        assert fk_row is not None and int(fk_row[0]) == 1

        async with db.write_tx() as tx:
            writer_fk = await tx.fetch_one("PRAGMA foreign_keys")
            assert writer_fk is not None and int(writer_fk[0]) == 1

        tables = await db.fetch_all(
            "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"
        )
        table_names = {str(row["name"]) for row in tables}
        assert {
            "projects",
            "goals",
            "workflow_runs",
            "tasks",
            "attempts",
            "threads",
            "thread_bindings",
            "turns",
            "approvals",
            "commands",
            "idempotency_keys",
            "events",
            "audit_entries",
            "settings",
            "workflow_definitions",
            "task_dependencies",
            "artifact_dependencies",
            "leases",
            "path_reservations",
            "integration_candidates",
            "gate_definitions",
            "gate_runs",
            "budget_ledgers",
            "usage_unallocated",
            "workflow_templates",
            "plan_revisions",
            "replan_proposals",
            "integration_snapshots",
            "messages",
            "handoff_bundles",
            "alerts",
            "recommendations",
            "external_sessions",
            "observed_log_cursors",
            "os_notifications",
            "backup_records",
            "retention_runs",
        }.issubset(table_names)


# Verify write_tx rolls back all changes cleanly when an exception is raised inside the block.
async def test_write_transaction_rolls_back_on_exception(tmp_path: Path) -> None:
    db_path = tmp_path / "rollback.sqlite"
    async with Database(db_path) as db:
        await apply_migrations(db)
        proj_repo = ProjectRepository(db)

        with pytest.raises(RuntimeError, match="boom"):
            async with db.write_tx() as tx:
                await proj_repo.create_project(
                    tx,
                    repo_identity="/tmp/repo/.git",
                    canonical_root="/tmp/repo",
                    name="rolled-back",
                )
                raise RuntimeError("boom")

        assert await proj_repo.list_projects() == []


# Verify partial unique indexes on active attempts and thread_bindings plus FK enforcement.
async def test_partial_unique_indexes_and_foreign_key_constraints(tmp_path: Path) -> None:
    db_path = tmp_path / "constraints.sqlite"
    async with Database(db_path) as db:
        await apply_migrations(db)
        _project_id, _run_id, agent_id, task_id = await _seed_task_fixtures(db)
        task_repo = TaskRepository(db)
        runtime_repo = RuntimeRepository(db)

        # Active attempt partial unique index prevents concurrent active attempts per task.
        async with db.write_tx() as tx:
            att1 = await task_repo.create_attempt(
                tx,
                task_id=task_id,
                agent_id=agent_id,
                attempt_no=1,
                base_sha="a" * 40,
            )
            with pytest.raises(StateConflictError):
                await task_repo.create_attempt(
                    tx,
                    task_id=task_id,
                    agent_id=agent_id,
                    attempt_no=2,
                    base_sha="a" * 40,
                )

        # After att1 transitions to terminal FAILED, attempt 2 is allowed.
        async with db.write_tx() as tx:
            await task_repo.update_attempt_state(tx, att1.id, state=AttemptState.FAILED)
            att2 = await task_repo.create_attempt(
                tx,
                task_id=task_id,
                agent_id=agent_id,
                attempt_no=2,
                base_sha="a" * 40,
            )

        # Active thread_bindings partial unique indexes block double-binding thread or attempt.
        async with db.write_tx() as tx:
            host = await runtime_repo.create_runtime_host(
                tx,
                mode=RuntimeHostMode.STDIO_CHILD,
                binary_version="0.179.0",
                protocol_fingerprint="sha256:abc",
                pid=1234,
                socket_path=None,
                ownership_nonce="nonce_1",
                account_scope="acct_1",
            )
            thread = await runtime_repo.upsert_thread(
                tx,
                runtime_host_ref=host.id,
                account_scope="acct_1",
                codex_thread_id="codex_thr_1",
            )
            await runtime_repo.bind_thread(
                tx, attempt_id=att2.id, thread_id=thread.id, generation=1
            )
            with pytest.raises(StateConflictError):
                await runtime_repo.bind_thread(
                    tx, attempt_id=att1.id, thread_id=thread.id, generation=1
                )

        async with db.write_tx() as tx:
            await runtime_repo.release_thread_binding(tx, att2.id)
            rebound = await runtime_repo.bind_thread(
                tx, attempt_id=att1.id, thread_id=thread.id, generation=2
            )
            assert rebound.attempt_id == att1.id

        # Foreign-key violation surfaces as StorageError rather than silent ignore.
        with pytest.raises(StorageError):
            async with db.write_tx() as tx:
                await tx.execute(
                    """
                    INSERT INTO goals (
                        id, project_id, revision, user_request, constraints_json,
                        criteria_json, approved_by, created_at_ms, updated_at_ms
                    ) VALUES ('goal_bad', 'proj_missing', 1, 'x', '[]', '[]', NULL, 1, 1)
                    """
                )


# Verify optimistic locking raises StaleVersionError on stale project/task versions.
async def test_optimistic_locking_raises_stale_version_error(tmp_path: Path) -> None:
    db_path = tmp_path / "optimistic.sqlite"
    async with Database(db_path) as db:
        await apply_migrations(db)
        project_id, _run_id, _agent_id, task_id = await _seed_task_fixtures(db)
        proj_repo = ProjectRepository(db)
        task_repo = TaskRepository(db)

        async with db.write_tx() as tx:
            updated_proj = await proj_repo.update_project(
                tx,
                project_id,
                expected_revision=1,
                name="renamed",
            )
            assert updated_proj.revision == 2
            with pytest.raises(StaleVersionError) as proj_exc:
                await proj_repo.update_project(tx, project_id, expected_revision=1, name="stale")
            assert proj_exc.value.code == "STALE_VERSION"
            assert proj_exc.value.http_status == 409

            updated_task = await task_repo.update_task_status(
                tx,
                task_id,
                expected_version=1,
                status=TaskStatus.READY,
            )
            assert updated_task.version == 2
            with pytest.raises(StaleVersionError) as task_exc:
                await task_repo.update_task_status(
                    tx,
                    task_id,
                    expected_version=1,
                    status=TaskStatus.RESERVED,
                )
            assert task_exc.value.code == "STALE_VERSION"
            assert task_exc.value.details["currentVersion"] == 2


# Verify AC-44 Database fails closed with StorageError on invalid paths or closed DB access.
async def test_ac44_storage_error_fails_closed(tmp_path: Path) -> None:
    blocking_file = tmp_path / "not_a_dir"
    blocking_file.write_text("occupied", encoding="utf-8")

    bad_db = Database(blocking_file / "nested.sqlite")
    with pytest.raises(StorageError) as open_exc:
        await bad_db.open()
    assert open_exc.value.code == "STORAGE_ERROR"
    assert open_exc.value.http_status == 503

    unopened = Database(tmp_path / "unopened.sqlite")
    with pytest.raises(StorageError):
        await unopened.fetch_one("SELECT 1")
    with pytest.raises(StorageError):
        async with unopened.write_tx():
            pass


# Verify upgrading a populated v1 database to v2 preserves P1 rows with NULL-safe decoding.
async def test_migration_v1_to_v2_preserves_p1_rows_with_null_safe_decoding(
    tmp_path: Path,
) -> None:
    v1_dir = tmp_path / "v1_migrations"
    v1_dir.mkdir()
    src_migrations = (
        Path(__file__).resolve().parents[2] / "src" / "diacheirisi" / "store" / "migrations"
    )
    shutil.copy2(src_migrations / "0001_initial.sql", v1_dir / "0001_initial.sql")

    db_path = tmp_path / "upgrade_v1_to_v2.sqlite"
    async with Database(db_path) as db:
        assert await apply_migrations(db, migrations_dir=v1_dir) == [1]
        assert await get_schema_version(db) == 1

        project_id = new_ulid("proj")
        goal_id = new_ulid("goal")
        run_id = new_ulid("run")
        agent_id = new_ulid("agt")
        task_id = new_ulid("task")
        attempt_id = new_ulid("att")
        ws_id = new_ulid("ws")
        contract = TaskContract(
            id=task_id,
            workflow_run_id=run_id,
            title="V1 Task",
            objective="Verify v1 to v2 upgrade",
        )
        async with db.write_tx() as tx:
            await tx.execute(
                """
                INSERT INTO projects (
                    id, repo_identity, canonical_root, name, trust_status,
                    execution_trust, approval_profile, default_base_ref,
                    revision, created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, ?, 'trusted', 'none', 'strict', 'main', 1, 1000, 1000)
                """,
                (project_id, "/tmp/v1_repo/.git", "/tmp/v1_repo", "demo"),
            )
            await tx.execute(
                """
                INSERT INTO goals (
                    id, project_id, revision, user_request, constraints_json,
                    criteria_json, approved_by, created_at_ms, updated_at_ms
                ) VALUES (?, ?, 1, 'Run v1', '[]', '[]', NULL, 1000, 1000)
                """,
                (goal_id, project_id),
            )
            await tx.execute(
                """
                INSERT INTO workflow_runs (
                    id, project_id, goal_id, definition_id, definition_version,
                    plan_revision, status, blocking_reasons_json, base_sha,
                    target_ref, policy_snapshot_id, approval_profile, version,
                    created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, NULL, NULL, 1, 'RUNNING', '[]', ?, 'main',
                          NULL, 'strict', 1, 1000, 1000)
                """,
                (run_id, project_id, goal_id, "a" * 40),
            )
            await tx.execute(
                """
                INSERT INTO agent_profiles (
                    id, name, version, role, instructions, config_json, enabled, created_at_ms
                ) VALUES ('default@1', 'default', 1, 'worker', 'Implement', '{}', 1, 1000)
                """
            )
            await tx.execute(
                """
                INSERT INTO agents (
                    id, project_id, profile_id, logical_name, state, managed_mode,
                    created_at_ms, updated_at_ms
                ) VALUES (?, ?, 'default@1', 'agent-v1', 'IDLE', 'MANAGED', 1000, 1000)
                """,
                (agent_id, project_id),
            )
            await tx.execute(
                """
                INSERT INTO tasks (
                    id, project_id, run_id, logical_key, revision, profile_id,
                    title, type, objective, contract_json, status,
                    blocking_reasons_json, version, created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, ?, 1, 'default@1', 'V1 Task', 'implementation',
                          'Verify v1 to v2 upgrade', ?, 'READY', '[]', 1, 1000, 1000)
                """,
                (task_id, project_id, run_id, task_id, contract.model_dump_json(by_alias=True)),
            )
            await tx.execute(
                """
                INSERT INTO attempts (
                    id, task_id, agent_id, attempt_no, state, lease_generation,
                    workspace_id, base_sha, policy_snapshot_id, failure_code,
                    created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, 1, 'CREATED', 1, NULL, ?, NULL, NULL, 1000, 1000)
                """,
                (attempt_id, task_id, agent_id, "a" * 40),
            )
            await tx.execute(
                (
                    """
                    INSERT INTO workspaces (
                        id, project_id, owner_attempt_id, owner_run_id, kind,
                        canonical_path, branch_ref, base_sha, candidate_sha, state,
                        created_at_ms, updated_at_ms
                    ) VALUES (?, ?, ?, ?, 'writer', ?, 'refs/heads/diacheirisi/v1',
                              ?, NULL, 'READY', 1000, 1000)
                    """
                ),
                (ws_id, project_id, attempt_id, run_id, str(tmp_path / "wt1"), "a" * 40),
            )

        assert await apply_migrations(db) == [2, 3, 4, 5]
        assert await get_schema_version(db) == 5

        proj_repo = ProjectRepository(db)
        task_repo = TaskRepository(db)
        proj = await proj_repo.get_project(project_id)
        run = await proj_repo.get_run(run_id)
        task = await task_repo.get_task(task_id)
        att_after = await task_repo.get_attempt(attempt_id)
        ws_after = await task_repo.get_workspace(ws_id)

        assert proj is not None and proj.name == "demo"
        assert (
            run is not None
            and run.goal_revision == 1
            and run.policy_overrides == {}
            and run.replan_count == 0
            and run.current_plan_hash is None
        )
        assert (
            task is not None
            and task.ready_at is None
            and task.last_error_code is None
            and task.stale_reason is None
        )
        assert (
            att_after is not None
            and att_after.deadline_at is None
            and att_after.handoff_bundle_id is None
        )
        assert (
            ws_after is not None
            and ws_after.expected_head_sha is None
            and ws_after.external_modified is False
        )


# Verify upgrading a populated v3 database to v4 preserves turns, usage, and runtime rows under FKs.
async def test_migration_v3_to_v4_preserves_turns_usage_and_runtime_rows(
    tmp_path: Path,
) -> None:
    v3_dir = tmp_path / "v3_migrations"
    v3_dir.mkdir()
    src_migrations = (
        Path(__file__).resolve().parents[2] / "src" / "diacheirisi" / "store" / "migrations"
    )
    for fname in ("0001_initial.sql", "0002_phase2.sql", "0003_phase3.sql"):
        shutil.copy2(src_migrations / fname, v3_dir / fname)

    db_path = tmp_path / "upgrade_v3_to_v4.sqlite"
    async with Database(db_path) as db:
        assert await apply_migrations(db, migrations_dir=v3_dir) == [1, 2, 3]
        assert await get_schema_version(db) == 3

        _project_id, _run_id, agent_id, task_id = await _seed_task_fixtures(db)
        task_repo = TaskRepository(db)
        runtime_repo = RuntimeRepository(db)

        host_id = new_ulid("host")
        conn_id = new_ulid("conn")
        thr_id = new_ulid("thr")
        trn_id = new_ulid("trn")
        itm_id = new_ulid("itm")
        apr_id = new_ulid("apr")
        pmt_id = new_ulid("pmt")
        smp_id = new_ulid("smp")
        tu_id = new_ulid("smp")
        rev_id = new_ulid("smp")

        async with db.write_tx() as tx:
            fk_check = await tx.fetch_one("PRAGMA foreign_keys")
            assert fk_check is not None and int(fk_check[0]) == 1

            att = await task_repo.create_attempt(
                tx,
                task_id=task_id,
                agent_id=agent_id,
                attempt_no=1,
                base_sha="a" * 40,
            )
            await tx.execute(
                """
                INSERT INTO runtime_hosts (
                    id, mode, binary_version, protocol_fingerprint, pid,
                    started_at_ms, socket_path, ownership_nonce, account_scope, health
                ) VALUES (?, 'stdio-child', '0.179.0', 'sha256:fp', 4242, 1000,
                          NULL, 'nonce_v3', 'acct_v3', 'HEALTHY')
                """,
                (host_id,),
            )
            await tx.execute(
                """
                INSERT INTO connections (
                    id, runtime_host_id, connection_generation, opened_at_ms
                ) VALUES (?, ?, 1, 1000)
                """,
                (conn_id, host_id),
            )
            await tx.execute(
                """
                INSERT INTO threads (
                    id, runtime_host_ref, account_scope, codex_thread_id, origin,
                    ownership, parent_thread_id, snapshot_json, created_at_ms, updated_at_ms
                ) VALUES (?, ?, 'acct_v3', 'codex_thr_v3', 'MANAGED', 'MANAGED',
                          NULL, '{}', 1000, 1000)
                """,
                (thr_id, host_id),
            )
            await tx.execute(
                """
                INSERT INTO turns (
                    id, thread_id, attempt_id, codex_turn_id, raw_status,
                    normalized_status, started_at_ms, ended_at_ms, input_hash
                ) VALUES (?, ?, ?, 'codex_trn_v3', 'completed', 'COMPLETED',
                          1000, 2000, 'sha256:in')
                """,
                (trn_id, thr_id, att.id),
            )
            await tx.execute(
                """
                INSERT INTO items (
                    id, turn_id, native_item_id, item_type, status, summary,
                    artifact_ref, created_at_ms, updated_at_ms
                ) VALUES (?, ?, 'native_itm_1', 'agentMessage', 'completed', 'ok',
                          NULL, 1000, 2000)
                """,
                (itm_id, trn_id),
            )
            await tx.execute(
                """
                INSERT INTO approvals (
                    id, connection_ref, connection_generation, native_request_id,
                    occurrence_id, thread_id, turn_id, item_id, method, command, cwd,
                    available_decisions_json, state, decision, decision_json,
                    policy_decision_id, reason, expires_at_ms, created_at_ms, resolved_at_ms
                ) VALUES (?, ?, 1, 'req_1', 'occ_1', ?, ?, ?,
                          'item/commandExecution/requestApproval',
                          'ls', '/tmp/repo', '["accept","decline"]', 'RESOLVED', 'allow_once',
                          '{"decision":"accept"}', NULL, 'ok', NULL, 1000, 1500)
                """,
                (apr_id, conn_id, thr_id, trn_id, itm_id),
            )
            await tx.execute(
                """
                INSERT INTO prompt_records (
                    prompt_id, source, input_kind, prompt_hash, redacted_preview_ref,
                    project_id, run_id, task_id, attempt_id, agent_id, thread_id, turn_id,
                    dispatch_state, shared_turn_usage, submitted_at_ms
                ) VALUES (?, 'scheduler', 'start', 'sha256:pmt', NULL,
                          NULL, NULL, ?, ?, ?, ?, ?, 'dispatched', 0, 1000)
                """,
                (pmt_id, task_id, att.id, agent_id, thr_id, trn_id),
            )
            await tx.execute(
                """
                INSERT INTO usage_samples (
                    sample_id, account_namespace, thread_id, turn_id, counter_epoch,
                    connection_generation, scope, raw_counter_json, native_event_ref,
                    observed_at_ms, validation_state
                ) VALUES (?, 'acct_v3', ?, 'codex_trn_v3', 0, 1, 'turn',
                          '{"inputTokens":100,"outputTokens":20}', 'evt_1', 2000, 'valid')
                """,
                (smp_id, thr_id),
            )
            await tx.execute(
                """
                INSERT INTO turn_usage (
                    id, thread_id, turn_id, prompt_id, counter_epoch, revision,
                    baseline_sample_id, end_sample_id, input_tokens, cached_input_tokens,
                    uncached_input_tokens, cache_write_input_tokens, output_tokens,
                    reasoning_output_tokens, total_tokens, runtime_reported_total_tokens,
                    cache_hit_rate, model, effort, status, source, shared_turn_usage,
                    coverage_reason, observed_at_ms, finalized_at_ms
                ) VALUES (?, ?, ?, ?, 0, 2, NULL, ?, 100, 40, 60, 0, 20, 5, 120, 120,
                          0.4, 'gpt-5', 'medium', 'final', 'app_server_cumulative_delta',
                          0, NULL, 2000, 2000)
                """,
                (tu_id, thr_id, trn_id, pmt_id, smp_id),
            )
            await tx.execute(
                """
                INSERT INTO usage_revisions (
                    id, turn_usage_id, revision, prior_values_json, new_values_json,
                    evidence_refs_json, reason, created_at_ms
                ) VALUES (?, ?, 2, '{}', '{"totalTokens":"120"}', '[]', 'finalized', 2000)
                """,
                (rev_id, tu_id),
            )

        assert await apply_migrations(db) == [4, 5]
        assert await get_schema_version(db) == 5
        fk_violations = await db.fetch_all("PRAGMA foreign_key_check")
        assert fk_violations == []

        host_after = await runtime_repo.get_runtime_host(host_id)
        thr_after = await runtime_repo.get_thread(thr_id)
        trn_after = await runtime_repo.get_turn(trn_id)
        itm_row = await db.fetch_one("SELECT * FROM items WHERE id = ?", (itm_id,))
        apr_row = await db.fetch_one("SELECT * FROM approvals WHERE id = ?", (apr_id,))
        pmt_row = await db.fetch_one("SELECT * FROM prompt_records WHERE prompt_id = ?", (pmt_id,))
        tu_row = await db.fetch_one("SELECT * FROM turn_usage WHERE id = ?", (tu_id,))
        rev_row = await db.fetch_one("SELECT * FROM usage_revisions WHERE id = ?", (rev_id,))

        assert host_after is not None and host_after.process_start_time_ticks is None
        assert host_after.stopped_at is None
        assert thr_after is not None
        assert thr_after.depth == 0
        assert thr_after.completeness == "complete"
        assert thr_after.usage_scope == "self_only"
        assert trn_after is not None
        assert trn_after.attempt_id == att.id
        assert trn_after.turn_kind == "managed"
        assert itm_row is not None and str(itm_row["turn_id"]) == trn_id
        assert apr_row is not None and str(apr_row["turn_id"]) == trn_id
        assert pmt_row is not None and str(pmt_row["turn_id"]) == trn_id
        assert tu_row is not None
        assert int(tu_row["input_tokens"]) == 100
        assert str(tu_row["usage_scope"]) == "self_only"
        assert tu_row["parent_turn_usage_id"] is None
        assert rev_row is not None and str(rev_row["turn_usage_id"]) == tu_id


# Verify v4 -> v5 migration creates 0600 pre-migration backup, adds indexes, and preserves data.
async def test_migration_v4_to_v5_preserves_data_creates_backup_and_adds_indexes(
    tmp_path: Path,
) -> None:
    v4_dir = tmp_path / "v4_migrations"
    v4_dir.mkdir()
    src_migrations = (
        Path(__file__).resolve().parents[2] / "src" / "diacheirisi" / "store" / "migrations"
    )
    for fname in ("0001_initial.sql", "0002_phase2.sql", "0003_phase3.sql", "0004_phase4.sql"):
        shutil.copy2(src_migrations / fname, v4_dir / fname)

    db_path = tmp_path / "upgrade_v4_to_v5.sqlite"
    async with Database(db_path) as db:
        assert await apply_migrations(db, migrations_dir=v4_dir) == [1, 2, 3, 4]
        assert await get_schema_version(db) == 4
        # Initial 0 -> 4 creation must NOT leave a pre-migration backup.
        assert not (tmp_path / "backups").exists()

        project_id, run_id, _agent_id, task_id = await _seed_task_fixtures(db)
        async with db.write_tx() as tx:
            await tx.execute(
                """
                INSERT INTO events (
                    event_id, schema_version, type, source, occurred_at_ms, received_at_ms,
                    project_id, run_id, task_id, severity, provenance_json, payload_json
                ) VALUES ('evt_v4', 1, 'run.started', 'test', 1000, 1000,
                          ?, ?, ?, 'info', '{}', '{}')
                """,
                (project_id, run_id, task_id),
            )

        assert await apply_migrations(db) == [5]
        assert await get_schema_version(db) == 5

        backups = sorted((tmp_path / "backups").glob("pre-migration-v4-to-v5-*.sqlite"))
        assert len(backups) == 1
        backup_file = backups[0]
        if os.name == "posix":
            assert stat.S_IMODE(os.stat(backup_file).st_mode) == 0o600

        # Pre-migration backup holds v4 schema and pre-upgrade event row.
        bkp_conn = sqlite3.connect(str(backup_file))
        try:
            ver_row = bkp_conn.execute("PRAGMA user_version").fetchone()
            assert ver_row is not None and int(ver_row[0]) == 4
            evt_row = bkp_conn.execute(
                "SELECT event_id FROM events WHERE event_id = 'evt_v4'"
            ).fetchone()
            assert evt_row is not None and str(evt_row[0]) == "evt_v4"
        finally:
            bkp_conn.close()

        # Upgraded DB preserves rows, adds Phase 5 indexes, and keeps tables intact.
        surviving = await db.fetch_one("SELECT event_id FROM events WHERE event_id = 'evt_v4'")
        assert surviving is not None and str(surviving["event_id"]) == "evt_v4"
        idx_rows = await db.fetch_all(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND name LIKE 'idx_%'"
        )
        idx_names = {str(row["name"]) for row in idx_rows}
        assert {
            "idx_events_received_at",
            "idx_events_run_seq",
            "idx_audit_created_at",
            "idx_artifacts_created_at",
            "idx_prompt_records_submitted",
        }.issubset(idx_names)

        # Subsequent no-op migration run does not create another backup.
        assert await apply_migrations(db) == []
        assert len(list((tmp_path / "backups").glob("pre-migration-*.sqlite"))) == 1
