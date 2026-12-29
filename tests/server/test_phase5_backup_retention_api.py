"""Tests for Phase 5 backup/retention/export APIs, audit, diagnostic mode, and account guard."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import stat
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import httpx
import pytest
from typer.testing import CliRunner

from diacheirisi.cli import main as cli_main
from diacheirisi.codex_adapter._fake_scenarios import FakeScenarioConfig
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import AccountSummary, ThreadRef, ThreadSnapshot
from diacheirisi.schemas.config import DiacheirisiConfig, ServerConfig
from diacheirisi.schemas.domain import TaskContract
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    AttemptState,
    ExecutionTrust,
    RunStatus,
    TaskStatus,
    TaskType,
    TrustStatus,
    TurnStatus,
)
from diacheirisi.schemas.errors import SetupRequiredError
from diacheirisi.schemas.events import EventScope
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext
from diacheirisi.server.daemon import ensure_secure_data_dir
from diacheirisi.server.orchestrator.recovery_service import RecoveryService

_RUNNER = CliRunner()


# Create a minimal clean Git repository in repo_path and return its initial HEAD SHA.
def _init_git_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi P5 Test"),
        ("config", "user.email", "p5test@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "src").mkdir()
    (repo_path / "src" / "main.py").write_text("print('p5')\n", encoding="utf-8")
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


# Exchange the captured pairing fragment token for an authenticated session cookie.
async def _pair_client(client: httpx.AsyncClient, pairing_urls: list[str]) -> None:
    raw_token = pairing_urls[-1].split("#token=", 1)[1]
    resp = await client.post("/api/v1/auth/pair", json={"token": raw_token})
    assert resp.status_code == 200


# Verify backup/retention/export endpoints, usage/export audit entry, and SSE min_retained_seq.
async def test_backup_retention_export_and_usage_export_audit_api(tmp_path: Path) -> None:
    repo_path = tmp_path / "sample-repo"
    _init_git_repo(repo_path)
    data_dir = tmp_path / "data"
    pairing_urls: list[str] = []
    adapter = FakeReplayAdapter()
    cfg = DiacheirisiConfig(server=ServerConfig(host="127.0.0.1", port=8765))
    app = create_app(
        cfg,
        adapter=adapter,
        data_dir=data_dir,
        pairing_url_callback=pairing_urls.append,
    )

    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await _pair_client(client, pairing_urls)

            # Register project without explicit name to verify Path(...).name derivation.
            proj_resp = await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "proj-1"},
                json={"path": str(repo_path)},
            )
            assert proj_resp.status_code == 201
            assert proj_resp.json()["project"]["name"] == "sample-repo"
            project_id = str(proj_resp.json()["project"]["id"])

            # POST /api/v1/backups (201 + Idempotency-Key replay) and GET /api/v1/backups.
            bkp_resp = await client.post(
                "/api/v1/backups",
                headers={"Idempotency-Key": "bkp-1"},
                json={},
            )
            assert bkp_resp.status_code == 201, bkp_resp.text
            bkp_body = bkp_resp.json()
            assert Path(str(bkp_body["backupPath"])).joinpath("manifest.json").is_file()

            bkp_replay = await client.post(
                "/api/v1/backups",
                headers={"Idempotency-Key": "bkp-1"},
                json={},
            )
            assert bkp_replay.status_code == 201
            assert bkp_replay.json()["id"] == bkp_body["id"]

            list_resp = await client.get("/api/v1/backups")
            assert list_resp.status_code == 200
            assert len(list_resp.json()["backups"]) == 1
            assert list_resp.json()["backups"][0]["manifestSha256"] == bkp_body["manifestSha256"]

            # Never expose an online restore HTTP mutation route.
            restore_resp = await client.post(
                "/api/v1/restore",
                headers={"Idempotency-Key": "rst-1"},
                json={},
            )
            assert restore_resp.status_code in {404, 405}

            # POST /api/v1/exports (201 + 0600 file + audit).
            exp_resp = await client.post(
                "/api/v1/exports",
                headers={"Idempotency-Key": "exp-1"},
                json={"projectId": project_id},
            )
            assert exp_resp.status_code == 201, exp_resp.text
            exp_path = Path(str(exp_resp.json()["exportPath"]))
            assert exp_path.is_file()
            if os.name == "posix":
                assert stat.S_IMODE(os.stat(exp_path).st_mode) == 0o600

            # Seed old events (>40d) including seq=1 so oldest seqs prune and stream.gap fires.
            old_ts = datetime.now(UTC) - timedelta(days=45)
            for idx in range(3):
                await ctx.broker.emit(
                    event_type="test.old_event",
                    source="test",
                    scope=EventScope(project_id=project_id),
                    payload={"idx": idx},
                    occurred_at=old_ts,
                )
            old_ms = int(old_ts.timestamp() * 1000)
            async with ctx.db.write_tx() as tx:
                await tx.execute(
                    "UPDATE events SET received_at_ms = ? WHERE seq <= 3",
                    (old_ms,),
                )

            dry_resp = await client.post(
                "/api/v1/retention/prune",
                headers={"Idempotency-Key": "prune-dry"},
                json={"dryRun": True, "eventDays": 30},
            )
            assert dry_resp.status_code == 200
            assert dry_resp.json()["dryRun"] is True
            assert dry_resp.json()["prunedEvents"] == 3

            prune_resp = await client.post(
                "/api/v1/retention/prune",
                headers={"Idempotency-Key": "prune-exec"},
                json={"dryRun": False, "eventDays": 30},
            )
            assert prune_resp.status_code == 200, prune_resp.text
            prune_body = prune_resp.json()
            assert prune_body["dryRun"] is False
            assert prune_body["prunedEvents"] == 3
            assert Path(str(prune_body["exportPath"])).is_file()
            assert int(prune_body["minRetainedSeq"]) >= 4

            # Verify EventBroker emits stream.gap for an expired Last-Event-ID cursor.
            frames: list[dict[str, str]] = []
            async for frame in ctx.broker.subscribe(last_event_id=1):
                frames.append(frame)
                break
            assert frames[0]["event"] == "stream.gap"

            # GET /api/v1/usage/export records audit_entries (action="usage.export").
            usage_json = await client.get("/api/v1/usage/export", params={"format": "json"})
            assert usage_json.status_code == 200
            usage_csv = await client.get("/api/v1/usage/export", params={"format": "csv"})
            assert usage_csv.status_code == 200

            audits = await ctx.audit.list_entries(limit=50)
            actions = [entry.action for entry in audits]
            assert "backup.create" in actions
            assert "data.export" in actions
            assert "retention.prune" in actions
            assert actions.count("usage.export") == 2


# Verify corrupt DB blocks normal `start` without modifying bytes and enables diagnostic mode.
async def test_corrupt_db_diagnostic_readonly_mode_and_cli_refusal(tmp_path: Path) -> None:
    data_dir = ensure_secure_data_dir(tmp_path / "corrupt_data")
    db_path = data_dir / "diacheirisi.sqlite"
    corrupt_bytes = b"CORRUPT_SQLITE_DO_NOT_MODIFY_OR_DELETE"
    db_path.write_bytes(corrupt_bytes)
    corrupt_sha = hashlib.sha256(corrupt_bytes).hexdigest()

    # Normal `diacheirisi start` refuses startup (exit 1) and leaves corrupt DB untouched.
    refuse_res = _RUNNER.invoke(
        cli_main.app,
        ["start", "--foreground", "--data-dir", str(data_dir)],
    )
    assert refuse_res.exit_code == 1
    assert "diagnostic-readonly" in refuse_res.output
    assert hashlib.sha256(db_path.read_bytes()).hexdigest() == corrupt_sha

    # Diagnostic read-only FastAPI mode serves /health + /setup degraded and blocks mutations 503.
    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(server=ServerConfig(host="127.0.0.1", port=8765)),
        data_dir=data_dir,
        pairing_url_callback=pairing_urls.append,
        diagnostic_readonly=True,
    )
    async with app.router.lifespan_context(app):
        assert pairing_urls and pairing_urls[0].endswith("/setup")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            health = await client.get("/api/v1/health")
            assert health.status_code == 200
            assert health.json() == {
                "status": "degraded",
                "version": "0.1.0",
                "emergencyStopActive": False,
                "runtimeConnected": False,
                "setupReason": "Database integrity check failed; read-only diagnostic mode",
            }

            setup = await client.get("/api/v1/setup")
            assert setup.status_code == 200
            setup_body = setup.json()
            assert setup_body["status"] == "degraded"
            assert setup_body["diagnosticReadonly"] is True
            assert setup_body["dbHealthy"] is False
            assert (
                setup_body["setupReason"]
                == "Database integrity check failed; read-only diagnostic mode"
            )

            probes: list[tuple[str, str, dict[str, object] | None]] = [
                ("POST", "/api/v1/projects", {"path": str(tmp_path)}),
                ("POST", "/api/v1/backups", {}),
                ("PATCH", "/api/v1/settings", {"config": {}}),
                ("POST", "/api/v1/auth/pair", {"token": "x" * 20}),
                ("GET", "/api/v1/projects", None),
            ]
            for method, path, payload in probes:
                resp = await client.request(method, path, json=payload)
                assert resp.status_code == 503
                assert resp.json()["error"]["code"] == "STORAGE_ERROR"

    assert hashlib.sha256(db_path.read_bytes()).hexdigest() == corrupt_sha


# Verify mid-run account_scope switches fail closed on reconnect, account/updated, and recovery.
async def test_mid_run_account_scope_switch_guard(tmp_path: Path) -> None:
    repo_path = tmp_path / "acct-repo"
    head_sha = _init_git_repo(repo_path)

    class _SwitchableAdapter(FakeReplayAdapter):
        active_account_scope: str = "acct_A"

        # Return simulated account summary reflecting dynamic mid-run scope switches.
        async def account_info(self) -> AccountSummary:
            return AccountSummary(
                authenticated=True,
                auth_type="chatgpt",
                account_scope=self.active_account_scope,
                plan_type="pro",
                requires_openai_auth=True,
            )

    # 1. Reconnect mismatch: acct_A -> acct_B halts admission and blocks dispatch (SETUP_REQUIRED).
    data_a = tmp_path / "data_reconnect"
    cfg = DiacheirisiConfig(server=ServerConfig(host="127.0.0.1", port=8765))
    adapter_a = _SwitchableAdapter(config=FakeScenarioConfig(account_scope="acct_A"))
    pairing_a: list[str] = []
    app_a = create_app(
        cfg,
        adapter=adapter_a,
        data_dir=data_a,
        pairing_url_callback=pairing_a.append,
    )
    async with app_a.router.lifespan_context(app_a):
        ctx_a = cast("AppContext", app_a.state.ctx)
        assert ctx_a.runtime_service.account_scope == "acct_A"

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app_a),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await _pair_client(client, pairing_a)
            proj_r = await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "p-acct"},
                json={"path": str(repo_path)},
            )
            project_id = str(proj_r.json()["project"]["id"])
            trust_r = await client.post(
                f"/api/v1/projects/{project_id}/trust",
                headers={"Idempotency-Key": "t-acct", "If-Match": "1"},
                json={"trustStatus": "trusted", "reason": "test"},
            )
            assert trust_r.status_code == 200
            task_r = await client.post(
                f"/api/v1/projects/{project_id}/tasks",
                headers={"Idempotency-Key": "tk-acct"},
                json={"title": "t1", "objective": "obj"},
            )
            task_id = str(task_r.json()["id"])

            # Simulate account switch before reconnect.
            adapter_a.active_account_scope = "acct_B"
            reconn_r = await client.post(
                "/api/v1/runtime/reconnect",
                headers={"Idempotency-Key": "reconn-1"},
            )
            assert reconn_r.status_code == 200
            assert reconn_r.json()["connected"] is False
            assert ctx_a.control_service.admission_halted_reason is not None
            assert "acct_A" in ctx_a.control_service.admission_halted_reason
            assert "acct_B" in ctx_a.control_service.admission_halted_reason

            health_r = await client.get("/api/v1/health")
            assert health_r.status_code == 200
            assert health_r.json()["status"] == "degraded"
            assert health_r.json()["runtimeConnected"] is False

            dispatch_r = await client.post(
                f"/api/v1/tasks/{task_id}/actions",
                headers={"Idempotency-Key": "disp-1", "If-Match": "1"},
                json={"action": "dispatch"},
            )
            assert dispatch_r.status_code in {409, 503}
            assert dispatch_r.json()["error"]["code"] in {
                "INVALID_STATE_TRANSITION",
                "SETUP_REQUIRED",
            }
            assert "Account scope mismatch" in dispatch_r.json()["error"]["message"]

            _seq, events = await ctx_a.events_repo.list_events(
                after_seq=0, event_type="runtime.account.mismatch"
            )
            assert len(events) == 1
            assert events[0].payload["expectedAccountScope"] == "acct_A"
            assert events[0].payload["actualAccountScope"] == "acct_B"

    # 2. Mid-run account/updated notification + refusal to record usage for mismatched scope.
    data_b = tmp_path / "data_notif"
    adapter_b = FakeReplayAdapter(config=FakeScenarioConfig(account_scope="acct_A"))
    notif_fixture = tmp_path / "account_updated.jsonl"
    notif_fixture.write_text(
        json.dumps(
            {
                "recordType": "message",
                "direction": "in",
                "messageKind": "notification",
                "message": {
                    "method": "account/updated",
                    "params": {"accountScope": "acct_B"},
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    app_b = create_app(cfg, adapter=adapter_b, data_dir=data_b)
    async with app_b.router.lifespan_context(app_b):
        ctx_b = cast("AppContext", app_b.state.ctx)
        await adapter_b.replay_fixture(notif_fixture)
        for _ in range(50):
            if ctx_b.control_service.admission_halted_reason is not None:
                break
            await asyncio.sleep(0.02)
        assert ctx_b.control_service.admission_halted_reason is not None
        with pytest.raises(SetupRequiredError):
            await ctx_b.runtime_service.import_external_threads()
        _seq, notif_events = await ctx_b.events_repo.list_events(
            after_seq=0, event_type="runtime.account.mismatch"
        )
        assert len(notif_events) == 1

    # 3. Startup reconcile guard: active acct_A thread/attempt must NEVER attach to acct_B.
    data_c = tmp_path / "data_recovery"
    app_seed = create_app(
        cfg,
        adapter=FakeReplayAdapter(config=FakeScenarioConfig(account_scope="acct_A")),
        data_dir=data_c,
    )
    async with app_seed.router.lifespan_context(app_seed):
        ctx_c = cast("AppContext", app_seed.state.ctx)
        async with ctx_c.db.write_tx() as tx:
            await ctx_c.tasks.ensure_profile(
                tx,
                profile_id="default@1",
                name="default",
                version=1,
                role="worker",
                instructions="follow contract",
            )
            proj = await ctx_c.projects.create_project(
                tx,
                repo_identity=str(repo_path / ".git"),
                canonical_root=str(repo_path),
                name="acct-repo",
                trust_status=TrustStatus.TRUSTED,
                execution_trust=ExecutionTrust.NONE,
                approval_profile=ApprovalProfile.BALANCED,
                default_base_ref="HEAD",
            )
            goal = await ctx_c.projects.create_goal(
                tx, project_id=proj.id, user_request="rec", constraints=(), criteria=()
            )
            run = await ctx_c.projects.create_run(
                tx,
                project_id=proj.id,
                goal_id=goal.id,
                base_sha=head_sha,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
                status=RunStatus.RUNNING,
            )
            task = await ctx_c.tasks.create_task(
                tx,
                project_id=proj.id,
                contract=TaskContract(
                    id=new_ulid("task"),
                    workflow_run_id=run.id,
                    title="t",
                    type=TaskType.IMPLEMENTATION,
                    objective="o",
                    status=TaskStatus.RUNNING,
                ),
            )
            agent = await ctx_c.tasks.create_agent(
                tx, project_id=proj.id, profile_id="default@1", logical_name="w1", state="ACTIVE"
            )
            att = await ctx_c.tasks.create_attempt(
                tx,
                task_id=task.id,
                agent_id=agent.id,
                attempt_no=1,
                base_sha=head_sha,
            )
            await ctx_c.tasks.update_attempt_state(tx, att.id, state=AttemptState.ACTIVE)
            host_id = ctx_c.runtime_service.runtime_host_id
            assert host_id is not None
            thr = await ctx_c.runtime_repo.upsert_thread(
                tx,
                runtime_host_ref=host_id,
                account_scope="acct_A",
                codex_thread_id="codex_thr_acct_a",
            )
            await ctx_c.runtime_repo.bind_thread(
                tx, attempt_id=att.id, thread_id=thr.id, generation=1
            )
            await ctx_c.runtime_repo.create_turn(
                tx,
                thread_id=thr.id,
                attempt_id=att.id,
                codex_turn_id="codex_trn_acct_a",
                raw_status="inProgress",
                normalized_status=TurnStatus.IN_PROGRESS,
                input_hash="h",
            )

    # Restart app under acct_B: startup connect + recovery must fail closed without mixing threads.
    class _SpyAdapter(FakeReplayAdapter):
        read_called: bool = False
        resume_called: bool = False

        # Spy on read_thread to verify mismatched-account threads are never queried.
        async def read_thread(
            self, ref: ThreadRef, *, include_turns: bool = False
        ) -> ThreadSnapshot:
            self.read_called = True
            return await super().read_thread(ref, include_turns=include_turns)

        # Spy on resume_thread to verify mismatched-account threads are never resumed.
        async def resume_thread(self, ref: ThreadRef) -> ThreadSnapshot:
            self.resume_called = True
            return await super().resume_thread(ref)

    # Verify RecoveryService directly against seeded active acct_A attempt while live on acct_B.
    from diacheirisi.gitops.git_cli import GitCli
    from diacheirisi.server.sse import EventBroker
    from diacheirisi.store.audit import AuditRepository
    from diacheirisi.store.database import Database
    from diacheirisi.store.journal import CommandJournal
    from diacheirisi.store.repos.approvals import ApprovalRepository
    from diacheirisi.store.repos.events import EventRepository
    from diacheirisi.store.repos.projects import ProjectRepository
    from diacheirisi.store.repos.runtime import RuntimeRepository
    from diacheirisi.store.repos.settings import SettingsRepository
    from diacheirisi.store.repos.tasks import TaskRepository

    direct_spy = _SpyAdapter(config=FakeScenarioConfig(account_scope="acct_B"))
    await direct_spy.connect()
    halted_reasons: list[str] = []
    async with Database(data_c / "diacheirisi.sqlite") as direct_db:
        direct_events = EventRepository(direct_db)
        direct_recovery = RecoveryService(
            db=direct_db,
            journal=CommandJournal(direct_db),
            approvals_repo=ApprovalRepository(direct_db),
            projects_repo=ProjectRepository(direct_db),
            tasks_repo=TaskRepository(direct_db),
            runtime_repo=RuntimeRepository(direct_db),
            settings_repo=SettingsRepository(direct_db),
            audit_repo=AuditRepository(direct_db),
            broker=EventBroker(direct_db, direct_events),
            git=GitCli(),
            worktrees_root=data_c / "worktrees",
            adapter_getter=lambda: direct_spy,
            halt_admission_cb=halted_reasons.append,
            account_scope_getter=lambda: "acct_B",
        )
        await direct_recovery.reconcile_startup(current_generation=2)
    await direct_spy.disconnect()
    assert halted_reasons and "acct_A" in halted_reasons[0]
    assert "acct_B" in halted_reasons[0]
    assert direct_spy.read_called is False
    assert direct_spy.resume_called is False

    spy_b = _SpyAdapter(config=FakeScenarioConfig(account_scope="acct_B"))
    app_rec = create_app(cfg, adapter=spy_b, data_dir=data_c)
    async with app_rec.router.lifespan_context(app_rec):
        ctx_rec = cast("AppContext", app_rec.state.ctx)
        assert ctx_rec.control_service.admission_halted_reason is not None
        assert "acct_A" in ctx_rec.control_service.admission_halted_reason
        assert "acct_B" in ctx_rec.control_service.admission_halted_reason
        assert spy_b.read_called is False
        assert spy_b.resume_called is False
        _seq, rec_events = await ctx_rec.events_repo.list_events(
            after_seq=0, event_type="runtime.account.mismatch"
        )
        assert len(rec_events) >= 2
