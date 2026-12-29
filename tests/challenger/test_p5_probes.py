"""Adversarial Gate 2 challenger probes for Phase 5 (AC-36, AC-37, SEC-08, NFR-03)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import sqlite3
from datetime import UTC, datetime, timedelta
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
from diacheirisi.codex_adapter.protocol import AccountSummary, RuntimeEvent
from diacheirisi.core._state_tables import (
    APPROVAL_TRANSITIONS,
    ATTEMPT_TRANSITIONS,
    LEASE_TRANSITIONS,
    RUN_TRANSITIONS,
    TASK_TRANSITIONS,
)
from diacheirisi.core.analytics import format_usage_export_json
from diacheirisi.core.retention import RetentionPolicy
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.project_repo import inspect_project_repo
from diacheirisi.schemas.analytics import (
    PromptUsageHistoryRow,
    UsageCoverageSummary,
    UsageTotalsSummary,
)
from diacheirisi.schemas.config import DiacheirisiConfig, ServerConfig
from diacheirisi.schemas.domain import CommandIntent, TaskContract
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    ApprovalState,
    AttemptState,
    CommandState,
    LeaseState,
    RunStatus,
    RuntimeHostMode,
    TaskStatus,
    TurnStatus,
    UsageSource,
    UsageStatus,
)
from diacheirisi.schemas.errors import StateConflictError, StorageError, ValidationError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext
from diacheirisi.server.orchestrator._runtime_events import RuntimeEventProcessor
from diacheirisi.server.orchestrator.approval_service import ApprovalService
from diacheirisi.server.orchestrator.usage_service import UsageService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store._row_decode import dt_to_ms
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.backup import (
    create_backup,
    diagnose_sqlite_integrity,
    restore_backup,
)
from diacheirisi.store.database import Database
from diacheirisi.store.journal import CommandJournal
from diacheirisi.store.migrator import apply_migrations
from diacheirisi.store.repos.approvals import ApprovalRepository
from diacheirisi.store.repos.budgets import BudgetRepository
from diacheirisi.store.repos.events import EventRepository
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.sessions import SessionRepository
from diacheirisi.store.repos.settings import SettingsRepository
from diacheirisi.store.repos.tasks import TaskRepository
from diacheirisi.store.repos.usage import UsageRepository
from diacheirisi.store.retention import RetentionManager


# Initialize a real Git repo in repo_dir and return (canonical_root, repo_identity, head_sha).
async def _init_git_repo(repo_dir: Path) -> tuple[str, str, str]:
    repo_dir.mkdir(parents=True, exist_ok=True)
    git = GitCli()
    try:
        await git.run(repo_dir, ("init", "-b", "main"), discover_filters=False)
        await git.run(repo_dir, ("config", "user.name", "Probe User"), discover_filters=False)
        await git.run(
            repo_dir, ("config", "user.email", "probe@diacheirisi.local"), discover_filters=False
        )
        (repo_dir / "README.md").write_text("probe\n", encoding="utf-8")
        await git.run(repo_dir, ("add", "README.md"), discover_filters=False)
        await git.run(repo_dir, ("commit", "-m", "init"), discover_filters=False)
        info = await inspect_project_repo(git, repo_dir)
        return info.canonical_root, info.repo_identity, info.head_sha
    finally:
        git.close()


# Pair an async HTTPX client using the app's fragment pairing URL.
async def _pair_client(client: httpx.AsyncClient, pairing_urls: list[str]) -> None:
    raw_token = pairing_urls[-1].split("#token=", 1)[1]
    resp = await client.post("/api/v1/auth/pair", json={"token": raw_token})
    assert resp.status_code == 200


# Bug 1: RetentionManager.prune must protect items whose native_item_id is in approvals.item_id.
async def test_p5_ac36_retention_protects_items_matched_by_approval_native_item_id(
    tmp_path: Path,
) -> None:
    """Approvals store Codex native_item_id in item_id; prune must not delete matching items."""
    data_dir = tmp_path / "data_apr_native"
    db_path = data_dir / "diacheirisi.sqlite"
    now = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)
    old_40d = now - timedelta(days=40)

    async with Database(db_path) as db:
        await apply_migrations(db)
        proj_repo = ProjectRepository(db)
        task_repo = TaskRepository(db)
        runtime_repo = RuntimeRepository(db)
        artifacts = ArtifactStore(data_dir / "artifacts")
        audit = AuditRepository(db)
        retention = RetentionManager(db, artifacts, audit, data_dir)

        blob = await artifacts.store_text("command output linked to approval", redact=False)
        art_id = new_ulid("art")
        async with db.write_tx() as tx:
            proj = await proj_repo.create_project(
                tx, repo_identity="/tmp/r1/.git", canonical_root="/tmp/r1", name="r1"
            )
            goal = await proj_repo.create_goal(tx, project_id=proj.id, user_request="p1")
            await task_repo.ensure_profile(
                tx,
                profile_id="default@1",
                name="default",
                version=1,
                role="worker",
                instructions="x",
            )
            agt = await task_repo.create_agent(
                tx, project_id=proj.id, profile_id="default@1", logical_name="a1"
            )
            host = await runtime_repo.create_runtime_host(
                tx,
                mode=RuntimeHostMode.STDIO_CHILD,
                binary_version="0.180.0",
                protocol_fingerprint="fp",
                pid=1,
                socket_path=None,
                ownership_nonce="n",
                account_scope="acct_1",
            )
            conn = await runtime_repo.create_connection(
                tx, runtime_host_id=host.id, connection_generation=1
            )
            thr = await runtime_repo.upsert_thread(
                tx, runtime_host_ref=host.id, account_scope="acct_1", codex_thread_id="ct1"
            )
            run = await proj_repo.create_run(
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
                (dt_to_ms(old_40d), run.id),
            )
            tid = new_ulid("task")
            await task_repo.create_task(
                tx,
                project_id=proj.id,
                contract=TaskContract(id=tid, workflow_run_id=run.id, title="t", objective="o"),
                now=old_40d,
            )
            await tx.execute(
                "UPDATE tasks SET status = 'COMPLETED', updated_at_ms = ? WHERE id = ?",
                (dt_to_ms(old_40d), tid),
            )
            att = await task_repo.create_attempt(
                tx, task_id=tid, agent_id=agt.id, attempt_no=1, base_sha="a" * 40
            )
            await task_repo.update_attempt_state(tx, att.id, state=AttemptState.ACCEPTED)
            trn = await runtime_repo.create_turn(
                tx,
                thread_id=thr.id,
                attempt_id=att.id,
                codex_turn_id="cturn",
                input_hash="h",
                started_at=old_40d,
            )
            await runtime_repo.update_turn_status(
                tx,
                trn.id,
                raw_status="completed",
                normalized_status=TurnStatus.COMPLETED,
                ended_at=old_40d,
            )
            await artifacts.record_metadata(
                tx,
                blob=blob,
                producer_ref=trn.id,
                artifact_type="item_output",
                artifact_id=art_id,
                created_at=old_40d,
            )
            itm = await runtime_repo.upsert_item(
                tx,
                turn_id=trn.id,
                native_item_id="codex_call_999",
                item_type="commandExecution",
                status="completed",
                summary="ls",
                artifact_ref=art_id,
            )
            await tx.execute(
                "UPDATE items SET created_at_ms = ?, updated_at_ms = ? WHERE id = ?",
                (dt_to_ms(old_40d), dt_to_ms(old_40d), itm.id),
            )
            # Real runtime flow: ApprovalService stores Codex's native_item_id in approvals.item_id.
            await tx.execute(
                """
                INSERT INTO approvals (
                    id, connection_ref, connection_generation, native_request_id,
                    occurrence_id, thread_id, turn_id, item_id, method, state, created_at_ms
                ) VALUES (?, ?, 1, 'nr1', 'occ1', ?, ?, 'codex_call_999',
                          'item/commandExecution/requestApproval', 'RESOLVED', ?)
                """,
                (new_ulid("apr"), conn.id, thr.id, trn.id, dt_to_ms(old_40d)),
            )

        summary = await retention.prune(RetentionPolicy(), actor="admin", now=now, dry_run=False)
        assert summary.pruned_items == 0
        surviving = await db.fetch_all("SELECT id FROM items WHERE id = ?", (itm.id,))
        assert len(surviving) == 1
        assert await artifacts.get_metadata(db, art_id) is not None


# Bug 2: RetentionManager.prune must protect artifacts whose producer_ref is an active turn ID.
async def test_p5_ac36_retention_protects_artifacts_produced_by_active_turns(
    tmp_path: Path,
) -> None:
    """Artifacts recorded with producer_ref=turn.id must not be pruned while turn is active."""
    data_dir = tmp_path / "data_active_turn_art"
    db_path = data_dir / "diacheirisi.sqlite"
    now = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)
    old_10d = now - timedelta(days=10)

    async with Database(db_path) as db:
        await apply_migrations(db)
        proj_repo = ProjectRepository(db)
        task_repo = TaskRepository(db)
        runtime_repo = RuntimeRepository(db)
        artifacts = ArtifactStore(data_dir / "artifacts")
        audit = AuditRepository(db)
        retention = RetentionManager(db, artifacts, audit, data_dir)

        blob = await artifacts.store_text("invalid contract on active turn", redact=False)
        art_id = new_ulid("art")
        async with db.write_tx() as tx:
            proj = await proj_repo.create_project(
                tx, repo_identity="/tmp/r2/.git", canonical_root="/tmp/r2", name="r2"
            )
            goal = await proj_repo.create_goal(tx, project_id=proj.id, user_request="p2")
            await task_repo.ensure_profile(
                tx,
                profile_id="default@1",
                name="default",
                version=1,
                role="worker",
                instructions="x",
            )
            agt = await task_repo.create_agent(
                tx, project_id=proj.id, profile_id="default@1", logical_name="a1"
            )
            host = await runtime_repo.create_runtime_host(
                tx,
                mode=RuntimeHostMode.STDIO_CHILD,
                binary_version="0.180.0",
                protocol_fingerprint="fp",
                pid=1,
                socket_path=None,
                ownership_nonce="n",
                account_scope="acct_1",
            )
            thr = await runtime_repo.upsert_thread(
                tx, runtime_host_ref=host.id, account_scope="acct_1", codex_thread_id="ct1"
            )
            run = await proj_repo.create_run(
                tx,
                project_id=proj.id,
                goal_id=goal.id,
                base_sha="a" * 40,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
                status=RunStatus.RUNNING,
                now=old_10d,
            )
            tid = new_ulid("task")
            await task_repo.create_task(
                tx,
                project_id=proj.id,
                contract=TaskContract(id=tid, workflow_run_id=run.id, title="t", objective="o"),
                now=old_10d,
            )
            await tx.execute("UPDATE tasks SET status = 'RUNNING' WHERE id = ?", (tid,))
            att = await task_repo.create_attempt(
                tx, task_id=tid, agent_id=agt.id, attempt_no=1, base_sha="a" * 40
            )
            await task_repo.update_attempt_state(tx, att.id, state=AttemptState.DISPATCHING)
            await task_repo.update_attempt_state(tx, att.id, state=AttemptState.ACTIVE)
            trn = await runtime_repo.create_turn(
                tx,
                thread_id=thr.id,
                attempt_id=att.id,
                codex_turn_id="cturn",
                input_hash="h",
                started_at=old_10d,
            )
            await runtime_repo.update_turn_status(
                tx,
                trn.id,
                raw_status="inProgress",
                normalized_status=TurnStatus.IN_PROGRESS,
            )
            await artifacts.record_metadata(
                tx,
                blob=blob,
                producer_ref=trn.id,
                artifact_type="invalid_result_contract",
                artifact_id=art_id,
                created_at=old_10d,
            )

        summary = await retention.prune(
            RetentionPolicy(diagnostics_days=7), actor="admin", now=now, dry_run=False
        )
        assert summary.pruned_diagnostics == 0
        assert await artifacts.get_metadata(db, art_id) is not None


# Bug 3: Prune min_retained_seq must trigger stream.gap when active seq=1 precedes pruned seq=2.
async def test_p5_ac36_retention_min_retained_seq_signals_stream_gap_for_pruned_middle_seq(
    tmp_path: Path,
) -> None:
    """When seq=1 survives (active run) and seq=2 is pruned, cursor=1 must get stream.gap."""
    data_dir = tmp_path / "data_seq_gap"
    db_path = data_dir / "diacheirisi.sqlite"
    now = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)
    old_40d = now - timedelta(days=40)
    prov = json.dumps({"method": "test", "confidence": "authoritative", "redacted": True})

    async with Database(db_path) as db:
        await apply_migrations(db)
        proj_repo = ProjectRepository(db)
        artifacts = ArtifactStore(data_dir / "artifacts")
        audit = AuditRepository(db)
        events_repo = EventRepository(db)
        broker = EventBroker(db, events_repo)
        retention = RetentionManager(db, artifacts, audit, data_dir)

        async with db.write_tx() as tx:
            proj = await proj_repo.create_project(
                tx, repo_identity="/tmp/r3/.git", canonical_root="/tmp/r3", name="r3"
            )
            goal = await proj_repo.create_goal(tx, project_id=proj.id, user_request="p3")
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
            # seq=1: old event belonging to active run (survives).
            await tx.execute(
                """
                INSERT INTO events (
                    event_id, schema_version, type, source, occurred_at_ms, received_at_ms,
                    project_id, run_id, severity, provenance_json, payload_json
                ) VALUES (?, 1, 'run.started', 't', ?, ?, ?, ?, 'info', ?, '{}')
                """,
                (
                    new_ulid("evt"),
                    dt_to_ms(old_40d),
                    dt_to_ms(old_40d),
                    proj.id,
                    active_run.id,
                    prov,
                ),
            )
            # seq=2: old event belonging to completed run (pruned).
            await tx.execute(
                """
                INSERT INTO events (
                    event_id, schema_version, type, source, occurred_at_ms, received_at_ms,
                    project_id, run_id, severity, provenance_json, payload_json
                ) VALUES (?, 1, 'run.completed', 't', ?, ?, ?, ?, 'info', ?, '{}')
                """,
                (new_ulid("evt"), dt_to_ms(old_40d), dt_to_ms(old_40d), proj.id, done_run.id, prov),
            )
            # seq=3: recent event (survives).
            await tx.execute(
                """
                INSERT INTO events (
                    event_id, schema_version, type, source, occurred_at_ms, received_at_ms,
                    project_id, run_id, severity, provenance_json, payload_json
                ) VALUES (?, 1, 'run.tick', 't', ?, ?, ?, ?, 'info', ?, '{}')
                """,
                (new_ulid("evt"), dt_to_ms(now), dt_to_ms(now), proj.id, done_run.id, prov),
            )

        summary = await retention.prune(RetentionPolicy(), actor="admin", now=now, dry_run=False)
        assert summary.pruned_events == 1
        assert summary.min_retained_seq is not None
        broker.set_min_retained_seq(summary.min_retained_seq)

        frames: list[str] = []
        async for frame in broker.subscribe(last_event_id=1, heartbeat_seconds=0.1):
            frames.append(frame["event"])
            break
        assert frames[0] == "stream.gap"


# Bug 4: format_usage_export_json must redact all string fields, matching format_usage_export_csv.
def test_p5_sec08_format_usage_export_json_redacts_all_string_fields() -> None:
    """JSON usage export must redact secrets and home paths across all string metadata fields."""
    row = PromptUsageHistoryRow(
        row_number=1,
        prompt_id="prm_1",
        submitted_at=datetime.now(UTC),
        local_time_label="2026-12-01 12:00:00",
        agent_label="worker /home/alice/repo sk-proj-1234567890abcdef1234",
        source="user sk-proj-1234567890abcdef1234",
        input_kind="start",
        prompt_hash="h",
        prompt_preview="preview ghp_123456789012345678901234567890",
        usage_status=UsageStatus.FINAL,
        usage_source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
        model="gpt-5 Bearer secret_tok_999",
        coverage_reason="reason https://user:pass@example.com/path",
    )
    resp = format_usage_export_json(
        exported_at=datetime.now(UTC),
        timezone_name="UTC",
        rows=[row],
        known_subtotal=UsageTotalsSummary(turn_count=1),
        coverage=UsageCoverageSummary(total_prompts=1, total_turns=1, full_turns=1),
    )
    dumped = resp.model_dump_json()
    assert "sk-proj-" not in dumped
    assert "ghp_" not in dumped
    assert "secret_tok_999" not in dumped
    assert "user:pass" not in dumped
    assert "/home/alice" not in dumped


# Bug 5: restore_backup must reject a tampered manifest.json that drops DB-referenced artifacts.
async def test_p5_ac37_restore_rejects_manifest_dropping_db_referenced_artifacts(
    tmp_path: Path,
) -> None:
    """Tampering manifest.json to drop artifactHashes entries must fail closed on restore."""
    data_dir = tmp_path / "data_tamper_manifest"
    db_path = data_dir / "diacheirisi.sqlite"
    art_dir = data_dir / "artifacts"

    async with Database(db_path) as db:
        await apply_migrations(db)
        artifacts = ArtifactStore(art_dir)
        audit = AuditRepository(db)
        blob = await artifacts.store_text("critical artifact", redact=False)
        async with db.write_tx() as tx:
            await artifacts.record_metadata(
                tx, blob=blob, producer_ref="att_1", artifact_type="task-report"
            )
        bkp = await create_backup(
            db_path=db_path, artifacts_dir=art_dir, data_dir=data_dir, db=db, audit=audit
        )

    manifest_path = bkp.backup_dir / "manifest.json"
    manifest_data = cast("dict[str, object]", json.loads(manifest_path.read_text(encoding="utf-8")))
    manifest_data["artifactHashes"] = {}
    manifest_path.write_text(json.dumps(manifest_data), encoding="utf-8")

    with pytest.raises((ValidationError, StorageError)):
        await restore_backup(
            bkp.backup_dir, db_path=db_path, artifacts_dir=art_dir, data_dir=data_dir
        )


# Bug 6: RuntimeEventProcessor.set_p2_hooks must wire account_updated_cb and mismatch hooks.
async def test_p5_runtime_event_processor_set_p2_hooks_wires_account_callbacks(
    tmp_path: Path,
) -> None:
    """Calling set_p2_hooks(account_updated_cb=...) must actually bind the callback."""
    async with Database(tmp_path / "p2_hooks.sqlite") as db:
        await apply_migrations(db)
        events_repo = EventRepository(db)
        broker = EventBroker(db, events_repo)
        artifacts = ArtifactStore(tmp_path / "art")
        audit = AuditRepository(db)
        tasks_repo = TaskRepository(db)
        runtime_repo = RuntimeRepository(db)
        usage_svc = UsageService(
            db=db,
            usage_repo=UsageRepository(db),
            runtime_repo=runtime_repo,
            artifacts=artifacts,
            broker=broker,
            tasks_repo=tasks_repo,
            budgets_repo=BudgetRepository(db),
        )
        apr_svc = ApprovalService(
            db=db,
            approvals_repo=ApprovalRepository(db),
            runtime_repo=runtime_repo,
            settings_repo=SettingsRepository(db),
            audit_repo=audit,
            broker=broker,
            adapter_getter=lambda: None,
            policy_getter=lambda _tid: cast("object", None),  # type: ignore[arg-type,return-value]
            halt_admission_cb=lambda _r: None,
        )
        proc = RuntimeEventProcessor(
            db=db,
            runtime_repo=runtime_repo,
            tasks_repo=tasks_repo,
            artifacts=artifacts,
            audit_repo=audit,
            broker=broker,
            usage_service=usage_svc,
            approval_service=apr_svc,
            git=GitCli(),
        )

        called: list[RuntimeEvent] = []

        async def _cb(ev: RuntimeEvent) -> None:
            called.append(ev)

        proc.set_p2_hooks(
            account_updated_cb=_cb,
            halt_admission_cb=lambda _r: None,
            account_mismatch_getter=lambda: True,
        )
        await proc.process_event(
            RuntimeEvent(
                connection_generation=1,
                method="account/updated",
                kind="notification",
                received_at=datetime.now(UTC),
                payload={"params": {}},
            ),
            account_scope="acct_A",
        )
        assert len(called) == 1


# Probe: Restore with real uncheckpointed SQLite WAL frames + tampered bundles + state transitions.
async def test_p5_ac37_restore_wal_isolation_fail_closed_and_state_transitions(
    tmp_path: Path,
) -> None:
    """Verify real WAL frames are never replayed, bad backups fail closed, and transitions match."""
    repo_root, repo_identity, head_sha = await _init_git_repo(tmp_path / "repo_wal")
    data_dir = tmp_path / "data_wal"
    db_path = data_dir / "diacheirisi.sqlite"
    art_dir = data_dir / "artifacts"

    async with Database(db_path) as db:
        await apply_migrations(db)
        proj_repo = ProjectRepository(db)
        task_repo = TaskRepository(db)
        runtime_repo = RuntimeRepository(db)
        sessions_repo = SessionRepository(db)
        journal = CommandJournal(db)
        artifacts = ArtifactStore(art_dir)
        audit = AuditRepository(db)
        blob = await artifacts.store_text("backup artifact payload", redact=False)

        async with db.write_tx() as tx:
            await sessions_repo.create_token_record(
                tx,
                raw_token="secret_token_must_be_stripped",
                kind="session",
                expires_at=datetime.now(UTC) + timedelta(hours=1),
            )
            proj = await proj_repo.create_project(
                tx,
                repo_identity=repo_identity,
                canonical_root=repo_root,
                name="wal-proj",
                default_base_ref="main",
            )
            goal = await proj_repo.create_goal(tx, project_id=proj.id, user_request="g")
            await task_repo.ensure_profile(
                tx,
                profile_id="default@1",
                name="default",
                version=1,
                role="worker",
                instructions="x",
            )
            agt = await task_repo.create_agent(
                tx, project_id=proj.id, profile_id="default@1", logical_name="a1"
            )
            h_start = await runtime_repo.create_runtime_host(
                tx,
                mode=RuntimeHostMode.STDIO_CHILD,
                binary_version="0.180.0",
                protocol_fingerprint="fp",
                pid=10,
                socket_path=None,
                ownership_nonce="n1",
                account_scope="acct_A",
                health="STARTING",
            )
            h_deg = await runtime_repo.create_runtime_host(
                tx,
                mode=RuntimeHostMode.STDIO_CHILD,
                binary_version="0.180.0",
                protocol_fingerprint="fp",
                pid=11,
                socket_path=None,
                ownership_nonce="n2",
                account_scope="acct_A",
                health="DEGRADED",
            )
            conn = await runtime_repo.create_connection(
                tx, runtime_host_id=h_start.id, connection_generation=1
            )
            thr = await runtime_repo.upsert_thread(
                tx, runtime_host_ref=h_start.id, account_scope="acct_A", codex_thread_id="ct1"
            )

            run_active = await proj_repo.create_run(
                tx,
                project_id=proj.id,
                goal_id=goal.id,
                base_sha=head_sha,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
                status=RunStatus.RUNNING,
            )
            run_pausing = await proj_repo.create_run(
                tx,
                project_id=proj.id,
                goal_id=goal.id,
                base_sha=head_sha,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
                status=RunStatus.PAUSING,
            )
            run_plan = await proj_repo.create_run(
                tx,
                project_id=proj.id,
                goal_id=goal.id,
                base_sha=head_sha,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
                status=RunStatus.AWAITING_PLAN_APPROVAL,
            )
            t_run = new_ulid("task")
            t_val = new_ulid("task")
            t_rev = new_ulid("task")
            for tid, st in (
                (t_run, TaskStatus.RUNNING),
                (t_val, TaskStatus.VALIDATING),
                (t_rev, TaskStatus.REVIEWING),
            ):
                await task_repo.create_task(
                    tx,
                    project_id=proj.id,
                    contract=TaskContract(
                        id=tid, workflow_run_id=run_active.id, title=tid, objective="o"
                    ),
                )
                await tx.execute("UPDATE tasks SET status = ? WHERE id = ?", (st.value, tid))

            att_active = await task_repo.create_attempt(
                tx, task_id=t_run, agent_id=agt.id, attempt_no=1, base_sha=head_sha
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
                codex_turn_id="cturn",
                input_hash="h",
            )
            att_created = await task_repo.create_attempt(
                tx, task_id=t_val, agent_id=agt.id, attempt_no=1, base_sha=head_sha
            )
            lease_id = new_ulid("lease")
            await tx.execute(
                """
                INSERT INTO leases (
                    id, resource_type, resource_key, owner_id, generation, ttl_seconds,
                    expires_at_ms, renewed_at_ms, state, created_at_ms, updated_at_ms
                ) VALUES (?, 'attempt', ?, ?, 1, 60, 9999999999999, 1000, 'ACTIVE', 1000, 1000)
                """,
                (lease_id, t_run, att_active.id),
            )
            for idx, st in enumerate(("PENDING", "DECISION_RECORDED", "SENT")):
                await tx.execute(
                    """
                    INSERT INTO approvals (
                        id, connection_ref, connection_generation, native_request_id,
                        occurrence_id, thread_id, turn_id, method, state, created_at_ms
                    ) VALUES (?, ?, 1, ?, ?, ?, ?, 'cmd/exec', ?, 1000)
                    """,
                    (new_ulid("apr"), conn.id, f"nr{idx}", f"occ{idx}", thr.id, trn.id, st),
                )
            now = datetime.now(UTC)
            for idx, cst in enumerate(
                (CommandState.PENDING, CommandState.IN_FLIGHT, CommandState.ACKNOWLEDGED)
            ):
                op = new_ulid("op")
                await journal.record_intent(
                    tx,
                    CommandIntent(
                        operation_id=op,
                        idempotency_key=f"k{idx}",
                        actor="u",
                        target="t",
                        target_generation=1,
                        expected_version=1,
                        intent_hash="h",
                        created_at=now,
                        updated_at=now,
                    ),
                )
                if cst is not CommandState.PENDING:
                    await journal.transition_state(tx, op, CommandState.IN_FLIGHT)
                if cst is CommandState.ACKNOWLEDGED:
                    await journal.transition_state(tx, op, CommandState.ACKNOWLEDGED)
            await artifacts.record_metadata(
                tx, blob=blob, producer_ref=att_active.id, artifact_type="task-report"
            )

        bkp = await create_backup(
            db_path=db_path, artifacts_dir=art_dir, data_dir=data_dir, db=db, audit=audit
        )

    # Create real uncheckpointed WAL frames in live DB + sidecars before restore.
    raw_conn = sqlite3.connect(str(db_path))
    raw_conn.execute("PRAGMA journal_mode = WAL")
    raw_conn.execute("PRAGMA wal_autocheckpoint = 0")
    raw_conn.execute(
        """
        INSERT INTO audit_entries (id, actor, action, target, reason, created_at_ms)
        VALUES ('aud_STALE_WAL', 'u', 'stale.wal.frame', 't', 'must_never_replay', 999999)
        """
    )
    raw_conn.commit()
    wal_path = db_path.parent / f"{db_path.name}-wal"
    shm_path = db_path.parent / f"{db_path.name}-shm"
    wal_bytes = wal_path.read_bytes()
    shm_bytes = shm_path.read_bytes()
    raw_conn.close()
    wal_path.write_bytes(wal_bytes)
    shm_path.write_bytes(shm_bytes)

    live_marker_sha = hashlib.sha256(db_path.read_bytes()).hexdigest()

    # Tampered artifact SHA-256 and account mismatch must fail closed without overwriting live DB.
    tampered_art = bkp.backup_dir / "artifacts" / blob.storage_key
    orig_blob = tampered_art.read_bytes()
    tampered_art.write_bytes(b"corrupted artifact")
    with pytest.raises(StorageError):
        await restore_backup(
            bkp.backup_dir, db_path=db_path, artifacts_dir=art_dir, data_dir=data_dir
        )
    assert hashlib.sha256(db_path.read_bytes()).hexdigest() == live_marker_sha
    tampered_art.write_bytes(orig_blob)

    with pytest.raises(StateConflictError):
        await restore_backup(
            bkp.backup_dir,
            db_path=db_path,
            artifacts_dir=art_dir,
            data_dir=data_dir,
            expected_account_scope="acct_OTHER",
        )
    assert hashlib.sha256(db_path.read_bytes()).hexdigest() == live_marker_sha

    await restore_backup(
        bkp.backup_dir,
        db_path=db_path,
        artifacts_dir=art_dir,
        data_dir=data_dir,
        expected_account_scope="acct_A",
    )

    async with Database(db_path) as db:
        assert await db.fetch_all("SELECT * FROM audit_entries WHERE id = 'aud_STALE_WAL'") == []
        assert await db.fetch_all("SELECT * FROM sessions") == []
        r_act = await db.fetch_one(
            "SELECT status, blocking_reasons_json FROM workflow_runs WHERE id = ?",
            (run_active.id,),
        )
        r_pau = await db.fetch_one(
            "SELECT status, blocking_reasons_json FROM workflow_runs WHERE id = ?",
            (run_pausing.id,),
        )
        r_pln = await db.fetch_one(
            "SELECT status, blocking_reasons_json FROM workflow_runs WHERE id = ?",
            (run_plan.id,),
        )
        assert (
            r_act is not None
            and RunStatus(str(r_act["status"])) in RUN_TRANSITIONS[RunStatus.RUNNING]
        )
        assert (
            r_pau is not None
            and RunStatus(str(r_pau["status"])) in RUN_TRANSITIONS[RunStatus.PAUSING]
        )
        assert r_pln is not None and str(r_pln["status"]) == RunStatus.AWAITING_PLAN_APPROVAL.value
        assert "PAUSED" in json.loads(str(r_pln["blocking_reasons_json"]))

        for tid, orig_task in (
            (t_run, TaskStatus.RUNNING),
            (t_val, TaskStatus.VALIDATING),
            (t_rev, TaskStatus.REVIEWING),
        ):
            t_row = await db.fetch_one("SELECT status FROM tasks WHERE id = ?", (tid,))
            assert (
                t_row is not None
                and TaskStatus(str(t_row["status"])) in TASK_TRANSITIONS[orig_task]
            )

        a_act = await db.fetch_one("SELECT state FROM attempts WHERE id = ?", (att_active.id,))
        a_crt = await db.fetch_one("SELECT state FROM attempts WHERE id = ?", (att_created.id,))
        assert (
            a_act is not None
            and AttemptState(str(a_act["state"])) in ATTEMPT_TRANSITIONS[AttemptState.ACTIVE]
        )
        assert (
            a_crt is not None
            and AttemptState(str(a_crt["state"])) in ATTEMPT_TRANSITIONS[AttemptState.CREATED]
        )

        l_row = await db.fetch_one("SELECT state FROM leases WHERE id = ?", (lease_id,))
        assert (
            l_row is not None
            and LeaseState(str(l_row["state"])) in LEASE_TRANSITIONS[LeaseState.ACTIVE]
        )

        for apr in await db.fetch_all("SELECT state FROM approvals"):
            assert ApprovalState(str(apr["state"])) in APPROVAL_TRANSITIONS[ApprovalState.SENT]

        for host_id in (h_start.id, h_deg.id):
            h_row = await db.fetch_one(
                "SELECT health, stopped_at_ms FROM runtime_hosts WHERE id = ?", (host_id,)
            )
            assert h_row is not None and str(h_row["health"]) == "STOPPED"
            assert h_row["stopped_at_ms"] is not None

        c_row = await db.fetch_one("SELECT closed_at_ms FROM connections WHERE id = ?", (conn.id,))
        assert c_row is not None and c_row["closed_at_ms"] is not None
        tb_row = await db.fetch_one(
            "SELECT released_at_ms FROM thread_bindings WHERE attempt_id = ?", (att_active.id,)
        )
        assert tb_row is not None and tb_row["released_at_ms"] is not None


# Probe: Missing project repo on restore fails closed without overwriting live DB.
async def test_p5_ac37_restore_missing_project_repo_fails_closed(tmp_path: Path) -> None:
    """Restore must fail closed when a backed-up project Git repository is missing."""
    repo_root, repo_identity, _head = await _init_git_repo(tmp_path / "repo_gone")
    data_dir = tmp_path / "data_gone"
    db_path = data_dir / "diacheirisi.sqlite"
    art_dir = data_dir / "artifacts"

    async with Database(db_path) as db:
        await apply_migrations(db)
        proj_repo = ProjectRepository(db)
        audit = AuditRepository(db)
        async with db.write_tx() as tx:
            await proj_repo.create_project(
                tx,
                repo_identity=repo_identity,
                canonical_root=repo_root,
                name="gone",
                default_base_ref="main",
            )
        bkp = await create_backup(
            db_path=db_path, artifacts_dir=art_dir, data_dir=data_dir, db=db, audit=audit
        )

    import shutil

    shutil.rmtree(repo_root)
    live_sha = hashlib.sha256(db_path.read_bytes()).hexdigest()
    with pytest.raises(ValidationError):
        await restore_backup(
            bkp.backup_dir, db_path=db_path, artifacts_dir=art_dir, data_dir=data_dir
        )
    assert hashlib.sha256(db_path.read_bytes()).hexdigest() == live_sha


# Probe: Corrupt DB bytes + WAL preserved untouched and --diagnostic-readonly blocks mutations 503.
async def test_p5_corrupt_db_preserves_bytes_and_diagnostic_readonly_blocks_mutations(
    tmp_path: Path,
) -> None:
    """Corrupt DB diagnostics must never mutate DB/WAL bytes and block all mutating APIs 503."""
    data_dir = tmp_path / "corrupt_diag"
    data_dir.mkdir(parents=True, exist_ok=True)
    db_path = data_dir / "diacheirisi.sqlite"
    wal_path = data_dir / "diacheirisi.sqlite-wal"
    db_path.write_bytes(b"SQLite format 3\x00" + b"\xff" * 4096)
    wal_path.write_bytes(b"\x37\x7f\x06\x82" + b"\xaa" * 1024)
    orig_db_sha = hashlib.sha256(db_path.read_bytes()).hexdigest()
    orig_wal_sha = hashlib.sha256(wal_path.read_bytes()).hexdigest()

    diag = diagnose_sqlite_integrity(db_path, data_dir=data_dir)
    assert diag.healthy is False
    assert hashlib.sha256(db_path.read_bytes()).hexdigest() == orig_db_sha
    assert hashlib.sha256(wal_path.read_bytes()).hexdigest() == orig_wal_sha

    app = create_app(
        DiacheirisiConfig(server=ServerConfig(host="127.0.0.1", port=8765)),
        data_dir=data_dir,
        diagnostic_readonly=True,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        assert (await client.get("/api/v1/health")).status_code == 200
        assert (await client.get("/api/v1/setup")).status_code == 200
        for method, path in (
            ("POST", "/api/v1/backups"),
            ("POST", "/api/v1/retention/prune"),
            ("POST", "/api/v1/exports"),
            ("POST", "/api/v1/control/emergency-stop"),
            ("GET", "/api/v1/backups"),
            ("GET", "/api/v1/usage/export"),
        ):
            resp = await client.request(method, path, json={})
            assert resp.status_code == 503
            assert resp.json()["error"]["code"] == "STORAGE_ERROR"

    assert hashlib.sha256(db_path.read_bytes()).hexdigest() == orig_db_sha
    assert hashlib.sha256(wal_path.read_bytes()).hexdigest() == orig_wal_sha


# Probe: All 5 protected JSON soft-ref tables survive prune and PRAGMA foreign_key_check is clean.
async def test_p5_ac36_retention_protects_all_json_soft_ref_tables(tmp_path: Path) -> None:
    """Surviving messages/alerts/recommendations/gate_runs/events JSON soft refs protect blobs."""
    data_dir = tmp_path / "soft_refs_all"
    db_path = data_dir / "diacheirisi.sqlite"
    now = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)
    old_100d = now - timedelta(days=100)
    prov = json.dumps({"method": "test", "confidence": "authoritative", "redacted": True})

    async with Database(db_path) as db:
        await apply_migrations(db)
        proj_repo = ProjectRepository(db)
        task_repo = TaskRepository(db)
        artifacts = ArtifactStore(data_dir / "artifacts")
        audit = AuditRepository(db)
        retention = RetentionManager(db, artifacts, audit, data_dir)

        art_ids: dict[str, str] = {}
        for key in ("msg", "alert", "rec", "gate", "event"):
            blob = await artifacts.store_text(f"soft_ref_{key}", redact=False)
            aid = new_ulid("art")
            art_ids[key] = aid
            async with db.write_tx() as tx:
                await artifacts.record_metadata(
                    tx,
                    blob=blob,
                    producer_ref="old_proc",
                    artifact_type="raw_diagnostics",
                    artifact_id=aid,
                    created_at=old_100d,
                )

        async with db.write_tx() as tx:
            proj = await proj_repo.create_project(
                tx, repo_identity="/tmp/r11/.git", canonical_root="/tmp/r11", name="r11"
            )
            goal = await proj_repo.create_goal(tx, project_id=proj.id, user_request="p11")
            await task_repo.ensure_profile(
                tx,
                profile_id="default@1",
                name="default",
                version=1,
                role="worker",
                instructions="x",
            )
            run = await proj_repo.create_run(
                tx,
                project_id=proj.id,
                goal_id=goal.id,
                base_sha="a" * 40,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
                status=RunStatus.COMPLETED,
                now=old_100d,
            )
            tid = new_ulid("task")
            await task_repo.create_task(
                tx,
                project_id=proj.id,
                contract=TaskContract(id=tid, workflow_run_id=run.id, title="t", objective="o"),
                now=old_100d,
            )
            await tx.execute(
                """
                INSERT INTO messages (
                    id, run_id, producer_ref, recipient_scope, task_id, type, content_json,
                    artifact_refs_json, trust_level, sensitivity, state,
                    created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, 'run', ?, 'QUESTION', '{}', ?, 'system', 'internal',
                          'SENT', ?, ?)
                """,
                (
                    new_ulid("msg"),
                    run.id,
                    tid,
                    tid,
                    json.dumps([art_ids["msg"]]),
                    dt_to_ms(old_100d),
                    dt_to_ms(old_100d),
                ),
            )
            alrt_id = new_ulid("alrt")
            await tx.execute(
                """
                INSERT INTO alerts (
                    id, fingerprint, detector_key, detector_version, project_id, run_id,
                    target_ref, severity, state, confidence, title, summary,
                    evidence_refs_json, first_seen_at_ms, last_seen_at_ms
                ) VALUES (?, 'fp11', 'no_progress', '1', ?, ?, 't', 'INFO', 'OPEN', 'high',
                          't', 's', ?, ?, ?)
                """,
                (
                    alrt_id,
                    proj.id,
                    run.id,
                    json.dumps([art_ids["alert"]]),
                    dt_to_ms(old_100d),
                    dt_to_ms(old_100d),
                ),
            )
            await tx.execute(
                """
                INSERT INTO recommendations (
                    id, alert_id, run_id, task_id, recommendation_type, assessment, confidence,
                    evidence_refs_json, payload_json, status, created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, ?, 'NO_ACTION', 'ok', 'high', ?, '{}', 'PENDING', ?, ?)
                """,
                (
                    new_ulid("rec"),
                    alrt_id,
                    run.id,
                    tid,
                    json.dumps([art_ids["rec"]]),
                    dt_to_ms(old_100d),
                    dt_to_ms(old_100d),
                ),
            )
            await tx.execute(
                """
                INSERT INTO gate_runs (
                    id, project_id, run_id, task_id, gate_id, gate_version, gate_type,
                    executor, config_hash, result, findings_json, created_at_ms
                ) VALUES (?, ?, ?, ?, 'g1', 1, 'scope', 'diacheirisi', 'cfg', 'FAIL', ?, ?)
                """,
                (
                    new_ulid("grun"),
                    proj.id,
                    run.id,
                    tid,
                    json.dumps([{"artifactId": art_ids["gate"]}]),
                    dt_to_ms(old_100d),
                ),
            )
            await tx.execute(
                """
                INSERT INTO events (
                    event_id, schema_version, type, source, occurred_at_ms, received_at_ms,
                    project_id, run_id, severity, provenance_json, payload_json
                ) VALUES (?, 1, 'gate.completed', 't', ?, ?, ?, ?, 'info', ?, ?)
                """,
                (
                    new_ulid("evt"),
                    dt_to_ms(now),
                    dt_to_ms(now),
                    proj.id,
                    run.id,
                    prov,
                    json.dumps({"artifactId": art_ids["event"]}),
                ),
            )

        summary = await retention.prune(RetentionPolicy(), actor="admin", now=now, dry_run=False)
        assert summary.pruned_artifacts == 0
        for aid in art_ids.values():
            assert await artifacts.get_metadata(db, aid) is not None
        assert await db.fetch_all("PRAGMA foreign_key_check") == []


# Probe: Concurrent POST /backups & POST /retention/prune Idempotency-Key serialization.
async def test_p5_concurrent_backups_and_prune_idempotency_keys(tmp_path: Path) -> None:
    """Concurrent identical Idempotency-Keys replay one result; differing bodies return 409."""
    cfg = DiacheirisiConfig(server=ServerConfig(host="127.0.0.1", port=8765))
    pairing_urls: list[str] = []
    app = create_app(
        cfg,
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "conc_data",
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

        same_resps = await asyncio.gather(
            *[
                client.post("/api/v1/backups", headers={"Idempotency-Key": "bkp-conc"}, json={})
                for _ in range(5)
            ]
        )
        assert all(r.status_code == 201 for r in same_resps)
        assert len({str(r.json()["id"]) for r in same_resps}) == 1

        diff_resps = await asyncio.gather(
            client.post("/api/v1/backups", headers={"Idempotency-Key": "bkp-diff"}, json={}),
            client.post(
                "/api/v1/backups",
                headers={"Idempotency-Key": "bkp-diff"},
                json={"outputDir": str(tmp_path / "other")},
            ),
        )
        assert sorted(r.status_code for r in diff_resps) == [201, 409]

        prune_resps = await asyncio.gather(
            *[
                client.post(
                    "/api/v1/retention/prune",
                    headers={"Idempotency-Key": "prune-conc"},
                    json={"dryRun": True},
                )
                for _ in range(5)
            ]
        )
        assert all(r.status_code == 200 for r in prune_resps)


# Probe: Mid-run account/updated (Codex authMode payload) halts without mixing usage/dispatch.
async def test_p5_mid_run_account_updated_codex_payload_prevents_usage_mixing(
    tmp_path: Path,
) -> None:
    """Mid-run account switch halts admission and blocks subsequent usage and dispatch."""
    repo_root, _identity, _head = await _init_git_repo(tmp_path / "repo_acct")

    class _SwitchAdapter(FakeReplayAdapter):
        scope: str = "acct_A"

        # Return dynamic account summary simulating runtime auth switch.
        async def account_info(self) -> AccountSummary:
            return AccountSummary(
                authenticated=True,
                auth_type="chatgpt",
                account_scope=self.scope,
                plan_type="pro",
                requires_openai_auth=True,
            )

    adapter = _SwitchAdapter(
        config=FakeScenarioConfig(account_scope="acct_A"),
        scripts=[
            FakeTurnScript(
                approval_required=True,
                usage_steps=(
                    FakeUsageStep(input_tokens=100, cached_input_tokens=0, output_tokens=20),
                ),
            )
        ],
    )
    cfg = DiacheirisiConfig(server=ServerConfig(host="127.0.0.1", port=8765))
    pairing_urls: list[str] = []
    app = create_app(
        cfg,
        adapter=adapter,
        data_dir=tmp_path / "acct_data",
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
        proj = (
            await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "p-acct"},
                json={"path": repo_root},
            )
        ).json()["project"]
        await client.post(
            f"/api/v1/projects/{proj['id']}/trust",
            headers={"Idempotency-Key": "tr-acct", "If-Match": str(proj["revision"])},
            json={"trustStatus": "trusted", "reason": "ok"},
        )
        t1 = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "t1"},
                json={"title": "T1", "objective": "O1"},
            )
        ).json()
        t2 = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "t2"},
                json={"title": "T2", "objective": "O2"},
            )
        ).json()
        await client.post(
            f"/api/v1/tasks/{t1['id']}/actions",
            headers={"Idempotency-Key": "d1", "If-Match": str(t1["version"])},
            json={"action": "dispatch"},
        )
        await asyncio.sleep(0.1)

        adapter.scope = "acct_B"
        await adapter._events.put(  # pyright: ignore[reportPrivateUsage]
            RuntimeEvent(
                connection_generation=1,
                method="account/updated",
                kind="notification",
                received_at=datetime.now(UTC),
                payload={"params": {"authMode": "chatgpt", "planType": "pro"}},
            )
        )
        await adapter._events.put(  # pyright: ignore[reportPrivateUsage]
            RuntimeEvent(
                connection_generation=1,
                method="thread/tokenUsage/updated",
                kind="notification",
                received_at=datetime.now(UTC),
                thread_id="thr_fake_1",
                turn_id="turn_fake_1",
                payload={
                    "params": {
                        "threadId": "thr_fake_1",
                        "turnId": "turn_fake_1",
                        "tokenUsage": {
                            "total": {
                                "inputTokens": 9999,
                                "outputTokens": 9999,
                                "totalTokens": 19998,
                            }
                        },
                    }
                },
            )
        )

        for _ in range(50):
            if ctx.control_service.admission_halted_reason is not None:
                break
            await asyncio.sleep(0.02)

        assert ctx.control_service.admission_halted_reason is not None
        assert "acct_A" in ctx.control_service.admission_halted_reason
        assert "acct_B" in ctx.control_service.admission_halted_reason
        assert (
            await ctx.db.fetch_all("SELECT * FROM usage_samples WHERE account_namespace = 'acct_B'")
        ) == []
        d2 = await client.post(
            f"/api/v1/tasks/{t2['id']}/actions",
            headers={"Idempotency-Key": "d2", "If-Match": str(t2["version"])},
            json={"action": "dispatch"},
        )
        assert d2.status_code in {409, 503}
