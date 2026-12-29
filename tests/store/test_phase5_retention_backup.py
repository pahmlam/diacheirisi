"""Tests for Phase 5 retention export/prune (AC-36) and backup/restore/corrupt DB (AC-37)."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import stat
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from diacheirisi.core.retention import (
    RetentionPolicy,
    classify_artifact_retention,
    compute_retention_cutoffs,
    extract_artifact_ids,
)
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.project_repo import inspect_project_repo
from diacheirisi.schemas.config import StorageConfig
from diacheirisi.schemas.domain import CommandIntent, TaskContract
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    AttemptState,
    CommandState,
    RunStatus,
    RuntimeHostMode,
    TaskStatus,
    TurnStatus,
)
from diacheirisi.schemas.errors import StateConflictError, StorageError, ValidationError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import dt_to_ms
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.backup import (
    BackupManifest,
    create_backup,
    diagnose_sqlite_integrity,
    restore_backup,
)
from diacheirisi.store.database import Database
from diacheirisi.store.journal import CommandJournal
from diacheirisi.store.migrator import apply_migrations
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.sessions import SessionRepository
from diacheirisi.store.repos.tasks import TaskRepository
from diacheirisi.store.retention import RetentionManager


# Initialize a real local Git repository with a deterministic initial commit.
async def _init_git_repo(repo_dir: Path) -> tuple[str, str, str]:
    repo_dir.mkdir(parents=True, exist_ok=True)
    git = GitCli()
    try:
        await git.run(repo_dir, ("init", "-b", "main"), discover_filters=False)
        await git.run(repo_dir, ("config", "user.name", "Test User"), discover_filters=False)
        await git.run(
            repo_dir, ("config", "user.email", "test@example.com"), discover_filters=False
        )
        (repo_dir / "README.md").write_text("hello\n", encoding="utf-8")
        await git.run(repo_dir, ("add", "README.md"), discover_filters=False)
        await git.run(repo_dir, ("commit", "-m", "initial commit"), discover_filters=False)
        info = await inspect_project_repo(git, repo_dir)
        return info.canonical_root, info.repo_identity, info.head_sha
    finally:
        git.close()


# Verify pure RetentionPolicy, cutoffs, artifact classification, and soft-ref extraction.
def test_core_retention_policy_cutoffs_and_classification() -> None:
    policy = RetentionPolicy.from_storage_config(
        StorageConfig(
            diagnostics_retention_days=7,
            event_retention_days=30,
            audit_retention_days=90,
        )
    )
    now_ms = 100 * 86_400_000
    cutoffs = compute_retention_cutoffs(now_ms, policy)
    assert cutoffs.diagnostics_before_ms == 93 * 86_400_000
    assert cutoffs.events_before_ms == 70 * 86_400_000
    assert cutoffs.audit_before_ms == 10 * 86_400_000

    assert classify_artifact_retention("raw_diagnostics") == "diagnostics"
    assert classify_artifact_retention("invalid_result_contract") == "diagnostics"
    assert classify_artifact_retention("item_output") == "event"
    assert classify_artifact_retention("prompt_preview") == "event"
    assert classify_artifact_retention("scope_gate_report") == "audit"
    assert classify_artifact_retention("handoff_bundle") == "audit"

    art1 = new_ulid("art")
    art2 = new_ulid("art")
    assert extract_artifact_ids(f'{{"refs":["{art1}","{art2}"]}}') == frozenset({art1, art2})

    with pytest.raises(ValueError):
        RetentionPolicy(diagnostics_days=0)


# Verify AC-36 export-before-prune protects active entities, usage baselines, FKs, and soft refs.
async def test_ac36_retention_prune_exports_and_protects_active_fks_and_soft_refs(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    db_path = data_dir / "diacheirisi.sqlite"
    artifacts_dir = data_dir / "artifacts"
    now = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)
    old_40d = now - timedelta(days=40)
    old_100d = now - timedelta(days=100)
    recent_2d = now - timedelta(days=2)

    async with Database(db_path) as db:
        await apply_migrations(db)
        proj_repo = ProjectRepository(db)
        task_repo = TaskRepository(db)
        runtime_repo = RuntimeRepository(db)
        artifacts = ArtifactStore(artifacts_dir)
        audit = AuditRepository(db)
        journal = CommandJournal(db)
        retention = RetentionManager(db, artifacts, audit, data_dir)

        blob_diag_prune = await artifacts.store_text("old diagnostic", redact=False)
        blob_diag_soft = await artifacts.store_text("alert-referenced diagnostic", redact=False)
        blob_item_prune = await artifacts.store_text("old terminal item output", redact=False)
        blob_item_apr = await artifacts.store_text("approval item output", redact=False)
        blob_gate_keep = await artifacts.store_text("gate evidence 100d", redact=False)
        blob_gate_prune = await artifacts.store_text("unreferenced old gate log", redact=False)
        blob_active_prod = await artifacts.store_text("active attempt diag", redact=False)

        art_diag_prune = new_ulid("art")
        art_diag_soft = new_ulid("art")
        art_item_prune = new_ulid("art")
        art_item_apr = new_ulid("art")
        art_gate_keep = new_ulid("art")
        art_gate_prune = new_ulid("art")
        art_active_prod = new_ulid("art")

        async with db.write_tx() as tx:
            proj = await proj_repo.create_project(
                tx,
                repo_identity="/tmp/ret_repo/.git",
                canonical_root="/tmp/ret_repo",
                name="ret",
            )
            goal = await proj_repo.create_goal(tx, project_id=proj.id, user_request="Retention")
            await task_repo.ensure_profile(
                tx,
                profile_id="default@1",
                name="default",
                version=1,
                role="worker",
                instructions="Do work",
            )
            agt = await task_repo.create_agent(
                tx, project_id=proj.id, profile_id="default@1", logical_name="a1"
            )
            host = await runtime_repo.create_runtime_host(
                tx,
                mode=RuntimeHostMode.STDIO_CHILD,
                binary_version="0.180.0",
                protocol_fingerprint="sha256:fp",
                pid=111,
                socket_path=None,
                ownership_nonce="n1",
                account_scope="acct_1",
            )
            conn = await runtime_repo.create_connection(
                tx, runtime_host_id=host.id, connection_generation=1
            )
            thr = await runtime_repo.upsert_thread(
                tx, runtime_host_ref=host.id, account_scope="acct_1", codex_thread_id="t1"
            )

            # Completed run older than 30 days.
            done_run = await proj_repo.create_run(
                tx,
                project_id=proj.id,
                goal_id=goal.id,
                base_sha="a" * 40,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
                status=RunStatus.COMPLETED,
                now=old_40d,
            )
            await tx.execute(
                "UPDATE workflow_runs SET updated_at_ms = ? WHERE id = ?",
                (dt_to_ms(old_40d), done_run.id),
            )
            done_task_id = new_ulid("task")
            await task_repo.create_task(
                tx,
                project_id=proj.id,
                contract=TaskContract(
                    id=done_task_id, workflow_run_id=done_run.id, title="Done", objective="Done"
                ),
                now=old_40d,
            )
            await tx.execute(
                "UPDATE tasks SET status = ?, updated_at_ms = ? WHERE id = ?",
                (TaskStatus.COMPLETED.value, dt_to_ms(old_40d), done_task_id),
            )
            done_att = await task_repo.create_attempt(
                tx, task_id=done_task_id, agent_id=agt.id, attempt_no=1, base_sha="a" * 40
            )
            await task_repo.update_attempt_state(tx, done_att.id, state=AttemptState.ACCEPTED)
            done_turn = await runtime_repo.create_turn(
                tx,
                thread_id=thr.id,
                attempt_id=done_att.id,
                codex_turn_id="ct_done",
                input_hash="h1",
                started_at=old_40d,
            )
            await runtime_repo.update_turn_status(
                tx,
                done_turn.id,
                raw_status="completed",
                normalized_status=TurnStatus.COMPLETED,
                ended_at=old_40d,
            )

            # Active run with old timestamps/events + active usage_samples baseline.
            active_run = await proj_repo.create_run(
                tx,
                project_id=proj.id,
                goal_id=goal.id,
                base_sha="a" * 40,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
                status=RunStatus.RUNNING,
                now=old_40d,
            )
            active_task_id = new_ulid("task")
            await task_repo.create_task(
                tx,
                project_id=proj.id,
                contract=TaskContract(
                    id=active_task_id,
                    workflow_run_id=active_run.id,
                    title="Active",
                    objective="Active",
                ),
                now=old_40d,
            )
            await tx.execute(
                "UPDATE tasks SET status = ? WHERE id = ?",
                (TaskStatus.RUNNING.value, active_task_id),
            )
            active_att = await task_repo.create_attempt(
                tx, task_id=active_task_id, agent_id=agt.id, attempt_no=1, base_sha="a" * 40
            )
            await task_repo.update_attempt_state(tx, active_att.id, state=AttemptState.DISPATCHING)
            await task_repo.update_attempt_state(tx, active_att.id, state=AttemptState.ACTIVE)
            active_turn = await runtime_repo.create_turn(
                tx,
                thread_id=thr.id,
                attempt_id=active_att.id,
                codex_turn_id="ct_active",
                input_hash="h2",
                started_at=old_40d,
            )
            await runtime_repo.update_turn_status(
                tx,
                active_turn.id,
                raw_status="inProgress",
                normalized_status=TurnStatus.IN_PROGRESS,
            )

            # Unresolved command protecting an otherwise old task in done_run.
            cmd_protected_task_id = new_ulid("task")
            await task_repo.create_task(
                tx,
                project_id=proj.id,
                contract=TaskContract(
                    id=cmd_protected_task_id,
                    workflow_run_id=done_run.id,
                    title="CmdProtected",
                    objective="CmdProtected",
                ),
                now=old_40d,
            )
            await tx.execute(
                "UPDATE tasks SET status = ?, updated_at_ms = ? WHERE id = ?",
                (TaskStatus.COMPLETED.value, dt_to_ms(old_40d), cmd_protected_task_id),
            )
            cmd_op = new_ulid("op")
            await journal.record_intent(
                tx,
                CommandIntent(
                    operation_id=cmd_op,
                    idempotency_key="k_cmd",
                    actor="user",
                    target=f"task:{cmd_protected_task_id}",
                    target_generation=1,
                    expected_version=1,
                    intent_hash="ih1",
                    created_at=old_40d,
                    updated_at=old_40d,
                ),
            )
            await journal.transition_state(tx, cmd_op, CommandState.IN_FLIGHT)

            # Record artifacts across categories and timestamps.
            await artifacts.record_metadata(
                tx,
                blob=blob_diag_prune,
                producer_ref="old_proc",
                artifact_type="raw_diagnostics",
                artifact_id=art_diag_prune,
                created_at=old_40d,
            )
            await artifacts.record_metadata(
                tx,
                blob=blob_diag_soft,
                producer_ref="old_proc",
                artifact_type="raw_diagnostics",
                artifact_id=art_diag_soft,
                created_at=old_40d,
            )
            await artifacts.record_metadata(
                tx,
                blob=blob_item_prune,
                producer_ref="old_proc",
                artifact_type="item_output",
                artifact_id=art_item_prune,
                created_at=old_40d,
            )
            await artifacts.record_metadata(
                tx,
                blob=blob_item_apr,
                producer_ref="old_proc",
                artifact_type="item_output",
                artifact_id=art_item_apr,
                created_at=old_40d,
            )
            await artifacts.record_metadata(
                tx,
                blob=blob_gate_keep,
                producer_ref="old_proc",
                artifact_type="scope_gate_report",
                artifact_id=art_gate_keep,
                created_at=old_100d,
            )
            await artifacts.record_metadata(
                tx,
                blob=blob_gate_prune,
                producer_ref="old_proc",
                artifact_type="gate_log",
                artifact_id=art_gate_prune,
                created_at=old_100d,
            )
            await artifacts.record_metadata(
                tx,
                blob=blob_active_prod,
                producer_ref=active_att.id,
                artifact_type="raw_diagnostics",
                artifact_id=art_active_prod,
                created_at=old_40d,
            )

            # Items: one prunable, one protected by approvals.item_id.
            itm_prune = new_ulid("itm")
            itm_apr = new_ulid("itm")
            await tx.execute(
                """
                INSERT INTO items (
                    id, turn_id, native_item_id, item_type, status, summary,
                    artifact_ref, created_at_ms, updated_at_ms
                ) VALUES (?, ?, 'ni1', 'agentMessage', 'completed', 'old', ?, ?, ?)
                """,
                (itm_prune, done_turn.id, art_item_prune, dt_to_ms(old_40d), dt_to_ms(old_40d)),
            )
            await tx.execute(
                """
                INSERT INTO items (
                    id, turn_id, native_item_id, item_type, status, summary,
                    artifact_ref, created_at_ms, updated_at_ms
                ) VALUES (?, ?, 'ni2', 'commandExecution', 'completed', 'apr', ?, ?, ?)
                """,
                (itm_apr, done_turn.id, art_item_apr, dt_to_ms(old_40d), dt_to_ms(old_40d)),
            )
            await tx.execute(
                """
                INSERT INTO approvals (
                    id, connection_ref, connection_generation, native_request_id,
                    occurrence_id, thread_id, turn_id, item_id, method, state, created_at_ms
                ) VALUES (?, ?, 1, 'req_1', 'occ_1', ?, ?, ?, 'cmd/exec', 'RESOLVED', ?)
                """,
                (new_ulid("apr"), conn.id, thr.id, done_turn.id, itm_apr, dt_to_ms(old_40d)),
            )

            # Soft ref in alert + FK in gate_runs.
            await tx.execute(
                """
                INSERT INTO alerts (
                    id, fingerprint, detector_key, detector_version, project_id, run_id,
                    target_ref, severity, state, confidence, title, summary,
                    evidence_refs_json, first_seen_at_ms, last_seen_at_ms
                ) VALUES (?, 'fp_1', 'repeated_failure', '1', ?, ?, 'target',
                          'WARNING', 'OPEN', 'high', 'Alert', 'Sum', ?, ?, ?)
                """,
                (
                    new_ulid("alrt"),
                    proj.id,
                    done_run.id,
                    json.dumps([art_diag_soft]),
                    dt_to_ms(old_40d),
                    dt_to_ms(old_40d),
                ),
            )
            await tx.execute(
                """
                INSERT INTO gate_runs (
                    id, project_id, run_id, task_id, gate_id, gate_version, gate_type,
                    executor, config_hash, result, evidence_artifact_id, created_at_ms
                ) VALUES (?, ?, ?, ?, 'scope', 1, 'scope', 'diacheirisi', 'cfg',
                          'PASS', ?, ?)
                """,
                (
                    new_ulid("grun"),
                    proj.id,
                    done_run.id,
                    done_task_id,
                    art_gate_keep,
                    dt_to_ms(old_100d),
                ),
            )

            # Active usage baseline sample.
            base_smp = new_ulid("smp")
            await tx.execute(
                """
                INSERT INTO usage_samples (
                    sample_id, account_namespace, thread_id, turn_id, counter_epoch,
                    connection_generation, scope, raw_counter_json, observed_at_ms,
                    validation_state
                ) VALUES (?, 'acct_1', ?, ?, 0, 1, 'turn', '{}', ?, 'valid')
                """,
                (base_smp, thr.id, active_turn.id, dt_to_ms(old_40d)),
            )
            await tx.execute(
                """
                INSERT INTO turn_usage (
                    id, thread_id, turn_id, counter_epoch, baseline_sample_id,
                    status, source, observed_at_ms
                ) VALUES (?, ?, ?, 0, ?, 'live', 'app_server_cumulative_delta', ?)
                """,
                (new_ulid("smp"), thr.id, active_turn.id, base_smp, dt_to_ms(old_40d)),
            )

            # Events: old prunable (seq=1), old on active run (seq=2), recent (seq=3).
            await tx.execute(
                """
                INSERT INTO events (
                    event_id, schema_version, type, source, occurred_at_ms, received_at_ms,
                    project_id, run_id, severity, provenance_json, payload_json
                ) VALUES (?, 1, 'run.completed', 'test', ?, ?, ?, ?, 'info', '{}', '{}')
                """,
                (new_ulid("evt"), dt_to_ms(old_40d), dt_to_ms(old_40d), proj.id, done_run.id),
            )
            await tx.execute(
                """
                INSERT INTO events (
                    event_id, schema_version, type, source, occurred_at_ms, received_at_ms,
                    project_id, run_id, severity, provenance_json, payload_json
                ) VALUES (?, 1, 'run.started', 'test', ?, ?, ?, ?, 'info', '{}', '{}')
                """,
                (new_ulid("evt"), dt_to_ms(old_40d), dt_to_ms(old_40d), proj.id, active_run.id),
            )
            await tx.execute(
                """
                INSERT INTO events (
                    event_id, schema_version, type, source, occurred_at_ms, received_at_ms,
                    project_id, run_id, severity, provenance_json, payload_json
                ) VALUES (?, 1, 'run.tick', 'test', ?, ?, ?, ?, 'info', '{}', '{}')
                """,
                (new_ulid("evt"), dt_to_ms(recent_2d), dt_to_ms(recent_2d), proj.id, done_run.id),
            )

            # Audits: one 100d old with secret, one 2d recent.
            await audit.append(
                tx,
                actor="user",
                action="old.action",
                target="t1",
                reason="secret Bearer super_secret_token_xyz",
                created_at=old_100d,
            )
            await audit.append(
                tx,
                actor="user",
                action="recent.action",
                target="t2",
                reason="keep recent",
                created_at=recent_2d,
            )

        policy = RetentionPolicy()
        dry = await retention.prune(policy, actor="admin", now=now, dry_run=True)
        assert dry.dry_run is True
        assert dry.export_path is None
        assert dry.pruned_events == 1
        assert dry.pruned_items == 1
        assert dry.pruned_diagnostics == 1
        assert dry.pruned_audit_entries == 1
        assert dry.pruned_artifacts == 3

        summary = await retention.prune(policy, actor="admin", now=now, dry_run=False)
        assert summary.dry_run is False
        assert summary.pruned_events == 1
        assert summary.pruned_items == 1
        assert summary.pruned_diagnostics == 1
        assert summary.pruned_audit_entries == 1
        assert summary.pruned_artifacts == 3
        assert summary.preserved_active_count >= 5
        assert summary.min_retained_seq == 2
        assert summary.export_path is not None
        assert summary.export_sha256 is not None

        exp_file = Path(summary.export_path)
        assert exp_file.is_file()
        if os.name == "posix":
            assert stat.S_IMODE(os.stat(exp_file).st_mode) == 0o600
        raw_export = exp_file.read_text(encoding="utf-8")
        assert hashlib.sha256(raw_export.encode("utf-8")).hexdigest() == summary.export_sha256
        assert "super_secret_token_xyz" not in raw_export

        # Surviving artifacts and blobs check.
        assert await artifacts.get_metadata(db, art_diag_prune) is None
        assert await artifacts.get_metadata(db, art_item_prune) is None
        assert await artifacts.get_metadata(db, art_gate_prune) is None
        assert not (artifacts.root / blob_diag_prune.storage_key).exists()
        assert not (artifacts.root / blob_item_prune.storage_key).exists()
        assert not (artifacts.root / blob_gate_prune.storage_key).exists()

        for keep_id in (art_diag_soft, art_item_apr, art_gate_keep, art_active_prod):
            assert await artifacts.get_metadata(db, keep_id) is not None
        assert (artifacts.root / blob_diag_soft.storage_key).is_file()
        assert (artifacts.root / blob_item_apr.storage_key).is_file()
        assert (artifacts.root / blob_gate_keep.storage_key).is_file()
        assert (artifacts.root / blob_active_prod.storage_key).is_file()

        assert await db.fetch_all("PRAGMA foreign_key_check") == []
        ret_rows = await db.fetch_all("SELECT * FROM retention_runs")
        assert len(ret_rows) == 1
        assert int(ret_rows[0]["pruned_artifacts"]) == 3
        aud_rows = await audit.list_entries()
        assert any(e.action == "retention.prune" for e in aud_rows)
        assert all(e.action != "old.action" for e in aud_rows)


# Verify RetentionManager.export_scope writes 0600 redacted JSON and audits data.export.
async def test_retention_export_scope_filters_and_redacts(tmp_path: Path) -> None:
    data_dir = tmp_path / "exp_data"
    db_path = data_dir / "diacheirisi.sqlite"
    async with Database(db_path) as db:
        await apply_migrations(db)
        audit = AuditRepository(db)
        artifacts = ArtifactStore(data_dir / "artifacts")
        retention = RetentionManager(db, artifacts, audit, data_dir)

        async with db.write_tx() as tx:
            await audit.append(
                tx,
                actor="user",
                action="probe.secret",
                target="proj_1",
                reason="token=sk-proj-abcdefghijklmnopqrstuvwxyz123456",
            )

        res = await retention.export_scope(actor="tester")
        assert res.export_path.is_file()
        if os.name == "posix":
            assert stat.S_IMODE(os.stat(res.export_path).st_mode) == 0o600
        text = res.export_path.read_text(encoding="utf-8")
        assert "sk-proj-" not in text
        assert "[REDACTED]" in text
        assert hashlib.sha256(text.encode("utf-8")).hexdigest() == res.sha256
        entries = await audit.list_entries()
        assert entries[0].action == "data.export"


# Verify AC-37 backup strips sessions, verifies hashes, archives WAL/SHM, and normalizes state.
async def test_ac37_backup_and_offline_restore_normalizes_state(tmp_path: Path) -> None:
    repo_root, repo_identity, head_sha = await _init_git_repo(tmp_path / "repo")
    data_dir = tmp_path / "data"
    db_path = data_dir / "diacheirisi.sqlite"
    artifacts_dir = data_dir / "artifacts"

    async with Database(db_path) as db:
        await apply_migrations(db)
        proj_repo = ProjectRepository(db)
        task_repo = TaskRepository(db)
        runtime_repo = RuntimeRepository(db)
        sessions_repo = SessionRepository(db)
        journal = CommandJournal(db)
        artifacts = ArtifactStore(artifacts_dir)
        audit = AuditRepository(db)

        blob = await artifacts.store_text("artifact payload", redact=False)
        async with db.write_tx() as tx:
            await sessions_repo.create_token_record(
                tx,
                raw_token="secret_session_token_never_backup",
                kind="session",
                expires_at=datetime.now(UTC) + timedelta(hours=1),
            )
            proj = await proj_repo.create_project(
                tx,
                repo_identity=repo_identity,
                canonical_root=repo_root,
                name="demo",
                default_base_ref="main",
            )
            goal = await proj_repo.create_goal(tx, project_id=proj.id, user_request="Build")
            await task_repo.ensure_profile(
                tx,
                profile_id="default@1",
                name="default",
                version=1,
                role="worker",
                instructions="Do work",
            )
            agt = await task_repo.create_agent(
                tx, project_id=proj.id, profile_id="default@1", logical_name="a1"
            )
            host = await runtime_repo.create_runtime_host(
                tx,
                mode=RuntimeHostMode.STDIO_CHILD,
                binary_version="0.180.0",
                protocol_fingerprint="sha256:fp",
                pid=999,
                socket_path=None,
                ownership_nonce="n1",
                account_scope="acct_alpha",
            )
            conn = await runtime_repo.create_connection(
                tx, runtime_host_id=host.id, connection_generation=1
            )
            thr = await runtime_repo.upsert_thread(
                tx, runtime_host_ref=host.id, account_scope="acct_alpha", codex_thread_id="t1"
            )

            # Run 1: RUNNING with an ACTIVE attempt -> RECONCILING + PAUSED reason.
            run_active = await proj_repo.create_run(
                tx,
                project_id=proj.id,
                goal_id=goal.id,
                base_sha=head_sha,
                target_ref="main",
                approval_profile=ApprovalProfile.STRICT,
                status=RunStatus.RUNNING,
            )
            task_run = new_ulid("task")
            await task_repo.create_task(
                tx,
                project_id=proj.id,
                contract=TaskContract(
                    id=task_run, workflow_run_id=run_active.id, title="T1", objective="O1"
                ),
            )
            await tx.execute(
                "UPDATE tasks SET status = ? WHERE id = ?",
                (TaskStatus.RUNNING.value, task_run),
            )
            att_active = await task_repo.create_attempt(
                tx, task_id=task_run, agent_id=agt.id, attempt_no=1, base_sha=head_sha
            )
            await task_repo.update_attempt_state(tx, att_active.id, state=AttemptState.DISPATCHING)
            await task_repo.update_attempt_state(tx, att_active.id, state=AttemptState.ACTIVE)
            await runtime_repo.bind_thread(
                tx, attempt_id=att_active.id, thread_id=thr.id, generation=1
            )
            trn = await runtime_repo.create_turn(
                tx,
                thread_id=thr.id,
                attempt_id=att_active.id,
                codex_turn_id="ct1",
                input_hash="ih",
            )
            await tx.execute(
                """
                INSERT INTO approvals (
                    id, connection_ref, connection_generation, native_request_id,
                    occurrence_id, thread_id, turn_id, method, state, created_at_ms
                ) VALUES (?, ?, 1, 'r1', 'o1', ?, ?, 'cmd/exec', 'PENDING', 1000)
                """,
                (new_ulid("apr"), conn.id, thr.id, trn.id),
            )

            # Task in VALIDATING -> RETRY_WAIT; attempt in CREATED -> FAILED.
            task_val = new_ulid("task")
            await task_repo.create_task(
                tx,
                project_id=proj.id,
                contract=TaskContract(
                    id=task_val, workflow_run_id=run_active.id, title="T2", objective="O2"
                ),
            )
            await tx.execute(
                "UPDATE tasks SET status = ? WHERE id = ?",
                (TaskStatus.VALIDATING.value, task_val),
            )
            await task_repo.create_attempt(
                tx, task_id=task_val, agent_id=agt.id, attempt_no=1, base_sha=head_sha
            )

            # Run 2: RUNNING without active attempts -> PAUSED; Run 3: AWAITING_PLAN_APPROVAL.
            run_idle = await proj_repo.create_run(
                tx,
                project_id=proj.id,
                goal_id=goal.id,
                base_sha=head_sha,
                target_ref="main",
                approval_profile=ApprovalProfile.STRICT,
                status=RunStatus.RUNNING,
            )
            run_plan = await proj_repo.create_run(
                tx,
                project_id=proj.id,
                goal_id=goal.id,
                base_sha=head_sha,
                target_ref="main",
                approval_profile=ApprovalProfile.STRICT,
                status=RunStatus.AWAITING_PLAN_APPROVAL,
            )
            await tx.execute(
                """
                INSERT INTO leases (
                    id, resource_type, resource_key, owner_id, generation,
                    ttl_seconds, expires_at_ms, renewed_at_ms, state,
                    created_at_ms, updated_at_ms
                ) VALUES (?, 'attempt', ?, ?, 1, 60, 999999, 1000, 'ACTIVE', 1000, 1000)
                """,
                (new_ulid("lease"), task_run, att_active.id),
            )
            op_pending = new_ulid("op")
            now_cmd = datetime.now(UTC)
            await journal.record_intent(
                tx,
                CommandIntent(
                    operation_id=op_pending,
                    idempotency_key="k_p",
                    actor="user",
                    target="run:r1",
                    target_generation=1,
                    expected_version=1,
                    intent_hash="ih_p",
                    created_at=now_cmd,
                    updated_at=now_cmd,
                ),
            )
            await artifacts.record_metadata(
                tx, blob=blob, producer_ref=att_active.id, artifact_type="task-report"
            )

        bkp = await create_backup(
            db_path=db_path,
            artifacts_dir=artifacts_dir,
            data_dir=data_dir,
            db=db,
            audit=audit,
            actor="user",
        )
        assert bkp.manifest.contains_credentials is False
        assert bkp.artifact_count == 1
        assert bkp.manifest.account_scopes == ("acct_alpha",)
        assert len(bkp.manifest.projects) == 1
        assert (await db.fetch_all("SELECT * FROM backup_records"))[0]["manifest_sha256"] == (
            bkp.manifest_sha256
        )

        # Backup DB copy must contain zero session rows.
        bkp_conn = sqlite3.connect(str(bkp.backup_dir / "diacheirisi.sqlite"))
        try:
            sess_count = bkp_conn.execute("SELECT COUNT(*) FROM sessions").fetchone()[0]
            assert int(sess_count) == 0
        finally:
            bkp_conn.close()

    # Simulate stale WAL/SHM sidecars and missing live artifact before offline restore.
    wal_file = db_path.parent / f"{db_path.name}-wal"
    shm_file = db_path.parent / f"{db_path.name}-shm"
    wal_file.write_bytes(b"stale wal bytes")
    shm_file.write_bytes(b"stale shm bytes")
    (artifacts_dir / blob.storage_key).unlink()

    report = await restore_backup(
        bkp.backup_dir,
        db_path=db_path,
        artifacts_dir=artifacts_dir,
        data_dir=data_dir,
        expected_account_scope="acct_alpha",
        actor="cli",
    )
    assert report.archived_pre_restore_dir is not None
    assert (report.archived_pre_restore_dir / db_path.name).is_file()
    assert (report.archived_pre_restore_dir / wal_file.name).is_file()
    assert (report.archived_pre_restore_dir / shm_file.name).is_file()
    assert not wal_file.exists()
    assert not shm_file.exists()
    assert (artifacts_dir / blob.storage_key).is_file()

    async with Database(db_path) as restored_db:
        r_active = await restored_db.fetch_one(
            "SELECT status, blocking_reasons_json FROM workflow_runs WHERE id = ?",
            (run_active.id,),
        )
        r_idle = await restored_db.fetch_one(
            "SELECT status, blocking_reasons_json FROM workflow_runs WHERE id = ?",
            (run_idle.id,),
        )
        r_plan = await restored_db.fetch_one(
            "SELECT status, blocking_reasons_json FROM workflow_runs WHERE id = ?",
            (run_plan.id,),
        )
        assert r_active is not None and str(r_active["status"]) == "RECONCILING"
        assert "PAUSED" in str(r_active["blocking_reasons_json"])
        assert r_idle is not None and str(r_idle["status"]) == "PAUSED"
        assert "PAUSED" in str(r_idle["blocking_reasons_json"])
        assert r_plan is not None and str(r_plan["status"]) == "AWAITING_PLAN_APPROVAL"
        assert "PAUSED" in str(r_plan["blocking_reasons_json"])

        t1_row = await restored_db.fetch_one("SELECT status FROM tasks WHERE id = ?", (task_run,))
        t2_row = await restored_db.fetch_one("SELECT status FROM tasks WHERE id = ?", (task_val,))
        assert t1_row is not None and str(t1_row["status"]) == "RECONCILING"
        assert t2_row is not None and str(t2_row["status"]) == "RETRY_WAIT"

        host_row = await restored_db.fetch_one(
            "SELECT health, stopped_at_ms FROM runtime_hosts WHERE id = ?", (host.id,)
        )
        conn_row = await restored_db.fetch_one(
            "SELECT closed_at_ms, close_reason FROM connections WHERE id = ?", (conn.id,)
        )
        apr_row = await restored_db.fetch_one("SELECT state FROM approvals")
        cmd_row = await restored_db.fetch_one(
            "SELECT state FROM commands WHERE operation_id = ?", (op_pending,)
        )
        assert host_row is not None and str(host_row["health"]) == "STOPPED"
        assert host_row["stopped_at_ms"] is not None
        assert conn_row is not None and str(conn_row["close_reason"]) == "backup_restored"
        assert apr_row is not None and str(apr_row["state"]) == "UNKNOWN"
        assert cmd_row is not None and str(cmd_row["state"]) == "FAILED"


# Verify restore_backup rejects tampering, active daemon lock, repo mismatch, and account mismatch.
async def test_backup_restore_validation_and_corrupt_db_diagnostics(tmp_path: Path) -> None:
    repo_root, repo_identity, head_sha = await _init_git_repo(tmp_path / "repo")
    data_dir = tmp_path / "data"
    db_path = data_dir / "diacheirisi.sqlite"
    artifacts_dir = data_dir / "artifacts"

    async with Database(db_path) as db:
        await apply_migrations(db)
        proj_repo = ProjectRepository(db)
        runtime_repo = RuntimeRepository(db)
        artifacts = ArtifactStore(artifacts_dir)
        blob = await artifacts.store_text("blob", redact=False)
        async with db.write_tx() as tx:
            await proj_repo.create_project(
                tx,
                repo_identity=repo_identity,
                canonical_root=repo_root,
                name="demo",
                default_base_ref="main",
            )
            await runtime_repo.create_runtime_host(
                tx,
                mode=RuntimeHostMode.STDIO_CHILD,
                binary_version="0.180.0",
                protocol_fingerprint="sha256:fp",
                pid=101,
                socket_path=None,
                ownership_nonce="n",
                account_scope="acct_a",
            )
            await artifacts.record_metadata(
                tx, blob=blob, producer_ref="att_1", artifact_type="task-report"
            )
        _ = head_sha

    bkp = await create_backup(
        db_path=db_path, artifacts_dir=artifacts_dir, data_dir=data_dir, actor="cli"
    )

    # 1. Account mismatch rejected unless allow_account_mismatch=True.
    with pytest.raises(StateConflictError):
        await restore_backup(
            bkp.backup_dir,
            db_path=db_path,
            artifacts_dir=artifacts_dir,
            data_dir=data_dir,
            expected_account_scope="acct_b",
        )
    warn_report = await restore_backup(
        bkp.backup_dir,
        db_path=db_path,
        artifacts_dir=artifacts_dir,
        data_dir=data_dir,
        expected_account_scope="acct_b",
        allow_account_mismatch=True,
    )
    assert len(warn_report.warnings) == 1

    # 2. Tampered artifact hash fails restore.
    tampered_dir = tmp_path / "tampered_bkp"
    manifest_data = BackupManifest.model_validate_json(
        (bkp.backup_dir / "manifest.json").read_text(encoding="utf-8")
    )
    tampered_dir.mkdir()
    (tampered_dir / "diacheirisi.sqlite").write_bytes(
        (bkp.backup_dir / "diacheirisi.sqlite").read_bytes()
    )
    (tampered_dir / "manifest.json").write_text(
        manifest_data.model_dump_json(by_alias=True), encoding="utf-8"
    )
    art_dst = tampered_dir / "artifacts" / blob.storage_key
    art_dst.parent.mkdir(parents=True)
    art_dst.write_bytes(b"corrupted artifact")
    with pytest.raises(StorageError, match="SHA-256"):
        await restore_backup(
            tampered_dir, db_path=db_path, artifacts_dir=artifacts_dir, data_dir=data_dir
        )

    # 3. Missing repo root fails environment validation.
    (Path(repo_root) / ".git").rename(Path(repo_root) / ".git_moved")
    with pytest.raises(ValidationError):
        await restore_backup(
            bkp.backup_dir, db_path=db_path, artifacts_dir=artifacts_dir, data_dir=data_dir
        )

    # 4. Corrupt DB bytes are preserved untouched by diagnose_sqlite_integrity.
    corrupt_bytes = b"NOT_A_VALID_SQLITE_HEADER_CORRUPT_DATA"
    db_path.write_bytes(corrupt_bytes)
    corrupt_sha = hashlib.sha256(corrupt_bytes).hexdigest()
    diag = diagnose_sqlite_integrity(db_path, data_dir=data_dir)
    assert diag.exists is True
    assert diag.healthy is False
    assert bkp.backup_dir in diag.available_backups
    assert hashlib.sha256(db_path.read_bytes()).hexdigest() == corrupt_sha
