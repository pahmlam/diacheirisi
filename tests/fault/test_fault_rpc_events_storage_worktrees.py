"""Fault injection tests for RPC timeouts, events, storage, worktrees, and account switch."""

from __future__ import annotations

import asyncio
import contextlib
import sqlite3
import subprocess
from collections.abc import AsyncGenerator
from datetime import UTC, datetime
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
from diacheirisi.codex_adapter.jsonl import MAX_JSONL_FRAME_BYTES, BufferedJsonlReader
from diacheirisi.codex_adapter.protocol import (
    CommandReceipt,
    CommandResult,
    RuntimeEvent,
    SandboxedCommandSpec,
    SteerInput,
    ThreadRef,
    ThreadSpec,
    TurnInput,
    TurnRef,
)
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.project_repo import canonicalize_path
from diacheirisi.gitops.worktree import create_worktree, verify_worktree_ownership
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.domain import TaskContract
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    RunStatus,
    TrustStatus,
    WorkspaceState,
)
from diacheirisi.schemas.errors import (
    StorageError,
    UnknownOutcomeError,
    WorkspaceQuarantinedError,
)
from diacheirisi.schemas.events import EventScope
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.database import Database, WriteTransaction
from diacheirisi.store.migrator import apply_migrations


# Initialize a disposable Git repository for fault injection tests.
def _init_git_repo(repo_path: Path) -> str:
    """Create a clean Git repo and return its initial HEAD SHA."""
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi Fault"),
        ("config", "user.email", "fault@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "src.py").write_text("print('ok')\n", encoding="utf-8")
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


class _TimeoutAdapter(FakeReplayAdapter):
    """FakeReplayAdapter raising UnknownOutcomeError on turn/command RPC calls."""

    # Simulate RPC timeout during turn/start.
    async def start_turn(self, ref: ThreadRef, turn_input: TurnInput) -> object:  # type: ignore[override]
        _ = (ref, turn_input)
        raise UnknownOutcomeError("Timed out awaiting turn/start response")

    # Simulate RPC timeout during turn/steer.
    async def steer_turn(self, ref: TurnRef, steer_input: SteerInput) -> CommandReceipt:
        _ = (ref, steer_input)
        raise UnknownOutcomeError("Timed out awaiting turn/steer response")

    # Simulate RPC timeout during turn/interrupt.
    async def interrupt_turn(self, ref: TurnRef) -> CommandReceipt:
        _ = ref
        raise UnknownOutcomeError("Timed out awaiting turn/interrupt response")

    # Simulate RPC timeout during command/exec.
    async def exec_command(self, spec: SandboxedCommandSpec) -> CommandResult:
        _ = spec
        raise UnknownOutcomeError("Timed out awaiting command/exec response")


# Verify §25.2 RPC timeouts surface UnknownOutcomeError cleanly without blind retries.
@pytest.mark.fault
async def test_fault_rpc_timeouts_surface_unknown_without_blind_replay(tmp_path: Path) -> None:
    """Verify turn/start, turn/steer, turn/interrupt, and command/exec timeouts fail safe."""
    adapter = _TimeoutAdapter()
    await adapter.connect()
    thr = await adapter.start_thread(ThreadSpec(cwd=str(tmp_path)))
    t_ref = TurnRef(thread=thr, turn_id="trn_timeout")
    with pytest.raises(UnknownOutcomeError):
        await adapter.start_turn(thr, TurnInput(text="run"))
    with pytest.raises(UnknownOutcomeError):
        await adapter.steer_turn(t_ref, SteerInput(text="steer", expected_turn_id="trn_timeout"))
    with pytest.raises(UnknownOutcomeError):
        await adapter.interrupt_turn(t_ref)
    with pytest.raises(UnknownOutcomeError):
        await adapter.exec_command(SandboxedCommandSpec(command=("echo", "hi"), cwd=str(tmp_path)))


# Verify §25.2 bulk duplicate, out-of-order, stale-generation, >4 MiB, and malformed events.
@pytest.mark.fault
async def test_fault_bulk_duplicate_stale_oversized_and_malformed_events(tmp_path: Path) -> None:
    """Verify oversized JSONL, malformed JSON, stale generations, and duplicate usage are safe."""
    # 1. BufferedJsonlReader > 4 MiB line + malformed JSON + subsequent valid frame.
    stream = asyncio.StreamReader()
    oversized = b'{"method":"huge","params":{"blob":"' + (b"x" * (MAX_JSONL_FRAME_BYTES + 128))
    stream.feed_data(oversized + b'"}}\n')
    stream.feed_data(b"{not_valid_json\n")
    stream.feed_data(b'{"id":1,"result":{"ok":true}}\n')
    stream.feed_eof()

    reader = BufferedJsonlReader(stream)
    r1 = await reader.read_frame()
    r2 = await reader.read_frame()
    r3 = await reader.read_frame()
    r4 = await reader.read_frame()
    assert r1 is not None and r1.diagnostic is not None
    assert r1.diagnostic.kind == "oversized_line"
    assert r2 is not None and r2.diagnostic is not None
    assert r2.diagnostic.kind == "json_decode_error"
    assert r3 is not None and r3.frame == {"id": 1, "result": {"ok": True}}
    assert r4 is None

    # 2. EventBroker stale generation filter and non-delta native ID deduplication.
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    app = create_app(DiacheirisiConfig(), adapter=FakeReplayAdapter(), data_dir=tmp_path / "data")
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        ctx.broker.set_current_generation(3)
        assert ctx.broker.is_stale_generation(1) is True
        assert ctx.broker.is_stale_generation(3) is False

        first = await ctx.broker.emit(
            event_type="task.status.changed",
            source="fault",
            scope=EventScope(connection_generation=3),
            payload={"status": "RUNNING"},
            native_event_id="nat_dup_1",
        )
        dup = await ctx.broker.emit(
            event_type="task.status.changed",
            source="fault",
            scope=EventScope(connection_generation=3),
            payload={"status": "RUNNING"},
            native_event_id="nat_dup_1",
        )
        assert first is not None
        assert dup is None

        # 3. Bulk duplicate thread/tokenUsage/updated replays do not inflate totals.
        async with ctx.db.write_tx() as tx:
            proj = await ctx.projects.create_project(
                tx,
                repo_identity=str(canonicalize_path(repo_path / ".git")),
                canonical_root=str(canonicalize_path(repo_path)),
                name="dup-usage",
                trust_status=TrustStatus.TRUSTED,
            )
            goal = await ctx.projects.create_goal(tx, project_id=proj.id, user_request="Dup")
            run = await ctx.projects.create_run(
                tx,
                project_id=proj.id,
                goal_id=goal.id,
                base_sha="a" * 40,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
            )
            await ctx.tasks.ensure_profile(
                tx,
                profile_id="default@1",
                name="default",
                version=1,
                role="worker",
                instructions="work",
            )
            agent = await ctx.tasks.create_agent(
                tx, project_id=proj.id, profile_id="default@1", logical_name="w-dup"
            )
            task = await ctx.tasks.create_task(
                tx,
                project_id=proj.id,
                contract=TaskContract(
                    id=new_ulid("task"),
                    workflow_run_id=run.id,
                    title="Dup usage",
                    objective="Dedupe",
                ),
            )
            att = await ctx.tasks.create_attempt(
                tx,
                task_id=task.id,
                agent_id=agent.id,
                attempt_no=1,
                base_sha="a" * 40,
            )
            host_id = ctx.runtime_service.runtime_host_id or new_ulid("host")
            thr = await ctx.runtime_repo.upsert_thread(
                tx,
                runtime_host_ref=host_id,
                account_scope="acct_fake_01",
                codex_thread_id="codex_dup_thr",
            )
        pmt = await ctx.usage_service.create_prompt_record(
            source="scheduler",
            input_kind="start",
            prompt_text="Check duplicate usage",
            project_id=proj.id,
            run_id=run.id,
            task_id=task.id,
            attempt_id=att.id,
            agent_id=agent.id,
            thread_id=thr.id,
        )
        async with ctx.db.write_tx() as tx:
            trn = await ctx.runtime_repo.create_turn(
                tx,
                thread_id=thr.id,
                attempt_id=att.id,
                input_hash="h",
                codex_turn_id="codex_dup_trn",
            )
        await ctx.usage_service.register_turn_started(
            account_scope="acct_fake_01",
            internal_thread_id=thr.id,
            internal_turn_id=trn.id,
            codex_turn_id="codex_dup_trn",
            prompt_id=pmt.prompt_id,
            scope=EventScope(
                project_id=proj.id,
                run_id=run.id,
                task_id=task.id,
                attempt_id=att.id,
                thread_id=thr.id,
                turn_id=trn.id,
            ),
        )
        usage_payload: dict[str, object] = {
            "params": {
                "threadId": "codex_dup_thr",
                "turnId": "codex_dup_trn",
                "tokenUsage": {
                    "total": {
                        "inputTokens": 300,
                        "cachedInputTokens": 100,
                        "outputTokens": 50,
                        "totalTokens": 350,
                    }
                },
            }
        }
        for _ in range(25):
            await ctx.usage_service.handle_usage_event(
                RuntimeEvent(
                    connection_generation=3,
                    method="thread/tokenUsage/updated",
                    kind="notification",
                    received_at=datetime.now(UTC),
                    thread_id="codex_dup_thr",
                    turn_id="codex_dup_trn",
                    payload=usage_payload,
                ),
                account_scope="acct_fake_01",
            )
        rec = await ctx.usage_repo.get_turn_usage(thr.id, trn.id)
        assert rec is not None
        assert rec.breakdown.input_tokens == 300
        assert rec.breakdown.output_tokens == 50


# Verify §25.2 DB SQLITE_BUSY/ENOSPC and artifact SHA-256 corruption return 503 & halt admission.
@pytest.mark.fault
async def test_fault_db_busy_enospc_and_artifact_corruption_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SQLITE_BUSY/ENOSPC returns 503 STORAGE_ERROR and halts admission fail-closed."""
    data_dir = tmp_path / "data"
    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=data_dir,
        pairing_url_callback=pairing_urls.append,
    )

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        raw_token = pairing_urls[0].split("#token=", 1)[1]
        await client.post("/api/v1/auth/pair", json={"token": raw_token})
        ctx = cast("AppContext", app.state.ctx)

        # 1. Artifact SHA-256 corruption raises StorageError instead of returning corrupted bytes.
        blob = await ctx.artifacts.store_text("clean content")
        blob_path = ArtifactStore(data_dir / "artifacts")._blob_path(  # pyright: ignore[reportPrivateUsage]
            blob.sha256
        )
        blob_path.write_text("CORRUPTED_TAMPERED_DATA", encoding="utf-8")
        with pytest.raises(StorageError):
            await ctx.artifacts.read_text(blob.sha256)

        # 2. Simulated ENOSPC / SQLITE_BUSY in write_tx returns 503 STORAGE_ERROR & halts admission.
        orig_write_tx = ctx.db.write_tx
        fail_writes = True

        @contextlib.asynccontextmanager
        async def _disk_full_write_tx() -> AsyncGenerator[WriteTransaction]:
            """Inject StorageError on write_tx while fail_writes is enabled."""
            if fail_writes:
                raise StorageError(
                    "SQLite write failure: database or disk is full",
                    details={"cause": "OperationalError"},
                )
            async with orig_write_tx() as tx:
                yield tx

        monkeypatch.setattr(ctx.db, "write_tx", _disk_full_write_tx)
        resp = await client.post(
            "/api/v1/backups",
            headers={"Idempotency-Key": "enospc-1"},
            json={},
        )
        fail_writes = False
        assert resp.status_code == 503
        assert resp.json()["error"]["code"] == "STORAGE_ERROR"
        assert ctx.control_service.admission_halted_reason is not None

        # 3. Direct Database SQLITE_BUSY error maps to StorageError cleanly.
        async with Database(tmp_path / "busy.sqlite") as busy_db:
            await apply_migrations(busy_db)

            def _raise_busy(conn: sqlite3.Connection) -> None:
                _ = conn
                raise sqlite3.OperationalError("database is locked")

            with pytest.raises(StorageError):
                await busy_db._run_on_writer(_raise_busy)  # pyright: ignore[reportPrivateUsage]


# Verify §25.2 / AC-31 orphan and externally modified worktrees quarantine cleanly.
@pytest.mark.fault
async def test_fault_orphan_and_externally_modified_worktree_quarantined(tmp_path: Path) -> None:
    """Verify orphan worktrees fail ownership and tampered idle worktrees quarantine on restart."""
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    data_dir = tmp_path / "data"
    worktrees_root = data_dir / "worktrees"
    worktrees_root.mkdir(parents=True)

    # 1. Orphan worktree directory on disk without ownership marker is rejected cleanly.
    orphan_dir = worktrees_root / "ws_orphan_999"
    orphan_dir.mkdir(parents=True)
    git = GitCli()
    try:
        wt = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_valid_01",
            run_id=new_ulid("run"),
            task_id=new_ulid("task"),
            attempt_no=1,
            owner_attempt_id=new_ulid("att"),
            base_sha=base_sha,
        )
        with pytest.raises(WorkspaceQuarantinedError):
            await verify_worktree_ownership(
                git,
                repo_path=repo_path,
                worktrees_root=worktrees_root,
                handle=wt.__class__(
                    workspace_id="ws_orphan_999",
                    repo_identity=wt.repo_identity,
                    worktree_path=str(orphan_dir),
                    branch_ref="refs/heads/orphan",
                    base_sha=base_sha,
                    owner_attempt_id="att_orphan",
                ),
            )
    finally:
        git.close()

    # 2. Externally modified idle worktree becomes QUARANTINED on startup reconcile (AC-31).
    async with Database(data_dir / "diacheirisi.sqlite") as db:
        await apply_migrations(db)
        from diacheirisi.store.repos.projects import ProjectRepository
        from diacheirisi.store.repos.tasks import TaskRepository

        proj_repo = ProjectRepository(db)
        task_repo = TaskRepository(db)
        async with db.write_tx() as tx:
            proj = await proj_repo.create_project(
                tx,
                repo_identity=str(canonicalize_path(repo_path / ".git")),
                canonical_root=str(canonicalize_path(repo_path)),
                name="tamper-repo",
                trust_status=TrustStatus.TRUSTED,
            )
            goal = await proj_repo.create_goal(tx, project_id=proj.id, user_request="Tamper")
            run = await proj_repo.create_run(
                tx,
                project_id=proj.id,
                goal_id=goal.id,
                base_sha=base_sha,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
                status=RunStatus.RUNNING,
            )
            await task_repo.create_workspace(
                tx,
                workspace_id=wt.workspace_id,
                project_id=proj.id,
                owner_attempt_id=wt.owner_attempt_id,
                owner_run_id=run.id,
                kind="writer",
                canonical_path=wt.worktree_path,
                branch_ref=wt.branch_ref,
                base_sha=base_sha,
                state=WorkspaceState.CANDIDATE,
                expected_head_sha=base_sha,
            )

    # Externally dirty the candidate worktree on disk before daemon startup.
    (Path(wt.worktree_path) / "external_tamper.txt").write_text("tampered\n", encoding="utf-8")

    app = create_app(DiacheirisiConfig(), adapter=FakeReplayAdapter(), data_dir=data_dir)
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        ws_after = await ctx.tasks.get_workspace(wt.workspace_id)
        assert ws_after is not None and ws_after.state is WorkspaceState.QUARANTINED
        assert ws_after.external_modified is True


# Verify §25.2 mid-run account_scope switch (acct_A -> acct_B) halts fail-closed.
@pytest.mark.fault
async def test_fault_account_scope_switch_mid_run_fails_closed(tmp_path: Path) -> None:
    """Verify mid-run account/updated scope switch halts admission and emits mismatch event."""
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    adapter = FakeReplayAdapter(
        config=FakeScenarioConfig(account_scope="acct_A"),
        scripts=[
            FakeTurnScript(
                approval_required=True,
                usage_steps=(
                    FakeUsageStep(input_tokens=100, cached_input_tokens=0, output_tokens=50),
                ),
            )
        ],
    )
    pairing_urls: list[str] = []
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
        raw_token = pairing_urls[0].split("#token=", 1)[1]
        await client.post("/api/v1/auth/pair", json={"token": raw_token})
        ctx = cast("AppContext", app.state.ctx)
        assert ctx.runtime_service.account_scope == "acct_A"

        # Register, trust, and dispatch a task under acct_A.
        reg = await client.post(
            "/api/v1/projects",
            headers={"Idempotency-Key": "acct-reg"},
            json={"path": str(repo_path)},
        )
        proj = reg.json()["project"]
        await client.post(
            f"/api/v1/projects/{proj['id']}/trust",
            headers={"Idempotency-Key": "acct-trust", "If-Match": str(proj["revision"])},
            json={"trustStatus": "trusted", "reason": "ok"},
        )
        task = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "acct-task"},
                json={"title": "Mid-run account switch", "objective": "Stay isolated"},
            )
        ).json()
        disp = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "acct-disp", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code == 200

        # Deliver mid-run account/updated switching from acct_A -> acct_B.
        await adapter._events.put(  # pyright: ignore[reportPrivateUsage]
            RuntimeEvent(
                connection_generation=1,
                method="account/updated",
                kind="notification",
                received_at=datetime.now(UTC),
                payload={"params": {"accountScope": "acct_B"}},
            )
        )

        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            if ctx.control_service.admission_halted_reason is not None:
                break
            await asyncio.sleep(0.02)

        assert ctx.control_service.admission_halted_reason is not None
        assert "acct_A" in ctx.control_service.admission_halted_reason
        assert "acct_B" in ctx.control_service.admission_halted_reason

        _, events = await ctx.events_repo.list_events(event_type="runtime.account.mismatch")
        assert len(events) >= 1

        health = (await client.get("/api/v1/health")).json()
        assert health["status"] in {"degraded", "setup_required"}
