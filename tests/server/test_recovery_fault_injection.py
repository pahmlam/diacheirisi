"""Tests for startup reconciliation, crash fault injection (AC-30, AC-57), and AC-44."""

from __future__ import annotations

import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import httpx
import pytest

from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import (
    ThreadRef,
    ThreadSnapshot,
    TurnInput,
    TurnSummary,
)
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.project_repo import canonicalize_path
from diacheirisi.gitops.worktree import create_worktree
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.domain import ApprovalRecord, CommandIntent, TaskContract
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    ApprovalState,
    AttemptState,
    CommandState,
    RuntimeHostMode,
    TaskStatus,
    TrustStatus,
    TurnStatus,
    WorkspaceState,
)
from diacheirisi.schemas.errors import StorageError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext
from diacheirisi.server.orchestrator.runtime_service import RESTART_WARNING_TEXT
from diacheirisi.store.database import Database
from diacheirisi.store.journal import CommandJournal
from diacheirisi.store.migrator import apply_migrations
from diacheirisi.store.repos.approvals import ApprovalRepository
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.tasks import TaskRepository


# Create a minimal clean Git repository in repo_path and return its initial HEAD SHA.
def _init_git_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi Test"),
        ("config", "user.email", "test@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "app.py").write_text("print('ok')\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "init"],
        check=True,
        capture_output=True,
    )
    res = subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    )
    return res.stdout.strip()


class _CountingRestartAdapter(FakeReplayAdapter):
    """FakeReplayAdapter subclass counting start_turn calls and returning scripted thread reads."""

    def __init__(self, *, snapshots_by_thread: dict[str, ThreadSnapshot] | None = None) -> None:
        super().__init__()
        self.start_turn_calls = 0
        self._snapshots = snapshots_by_thread or {}

    async def start_turn(self, ref: ThreadRef, turn_input: TurnInput) -> object:  # type: ignore[override]
        self.start_turn_calls += 1
        return await super().start_turn(ref, turn_input)

    async def read_thread(self, ref: ThreadRef, *, include_turns: bool = False) -> ThreadSnapshot:
        if ref.thread_id in self._snapshots:
            return self._snapshots[ref.thread_id]
        return ThreadSnapshot(ref=ref, status="notLoaded", cwd=None, turns=())


# Verify AC-30 crash after PENDING/IN_FLIGHT command intents reconciles without duplicate dispatch.
async def test_ac30_crash_after_rpc_intent_does_not_duplicate_dispatch(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    db_path = data_dir / "diacheirisi.sqlite"
    now = datetime.now(UTC)

    op_pending = new_ulid("op")
    op_inflight = new_ulid("op")

    async with Database(db_path) as db:
        await apply_migrations(db)
        journal = CommandJournal(db)
        async with db.write_tx() as tx:
            await journal.record_intent(
                tx,
                CommandIntent(
                    operation_id=op_pending,
                    idempotency_key="k-pend",
                    actor="user",
                    target="task:t1",
                    target_generation=1,
                    expected_version=1,
                    intent_hash="h1",
                    created_at=now,
                    updated_at=now,
                ),
            )
            await journal.record_intent(
                tx,
                CommandIntent(
                    operation_id=op_inflight,
                    idempotency_key="k-inf",
                    actor="user",
                    target="task:t2",
                    target_generation=1,
                    expected_version=1,
                    intent_hash="h2",
                    created_at=now,
                    updated_at=now,
                ),
            )
            await journal.transition_state(tx, op_inflight, CommandState.IN_FLIGHT)

    adapter = _CountingRestartAdapter()
    app = create_app(DiacheirisiConfig(), adapter=adapter, data_dir=data_dir)
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        cmd_pending = await ctx.journal.get_operation(op_pending)
        cmd_inflight = await ctx.journal.get_operation(op_inflight)

        assert cmd_pending is not None and cmd_pending.state is CommandState.FAILED
        assert cmd_inflight is not None and cmd_inflight.state is CommandState.UNKNOWN
        assert cmd_inflight.result_ref == "reconciled_unknown_on_restart"
        assert adapter.start_turn_calls == 0


# Verify AC-57 stdio-child restart reconciles attempts (VALIDATING/RETRY_WAIT/QUARANTINED).
async def test_ac57_stdio_child_restart_reconciles_active_attempts(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    data_dir = tmp_path / "data"
    worktrees_root = data_dir / "worktrees"
    db_path = data_dir / "diacheirisi.sqlite"
    now = datetime.now(UTC)

    t_completed_id = new_ulid("task")
    t_interrupted_id = new_ulid("task")
    t_quarantined_id = new_ulid("task")
    codex_thr_done = "codex_thr_done"
    codex_trn_done = "codex_trn_done"
    pairing_urls: list[str] = []

    git = GitCli()
    try:
        async with Database(db_path) as db:
            await apply_migrations(db)
            proj_repo = ProjectRepository(db)
            task_repo = TaskRepository(db)
            runtime_repo = RuntimeRepository(db)
            approvals_repo = ApprovalRepository(db)

            async with db.write_tx() as tx:
                proj = await proj_repo.create_project(
                    tx,
                    repo_identity=str(canonicalize_path(repo_path / ".git")),
                    canonical_root=str(canonicalize_path(repo_path)),
                    name="reconcile-repo",
                    trust_status=TrustStatus.TRUSTED,
                )
                goal = await proj_repo.create_goal(tx, project_id=proj.id, user_request="Recover")
                run = await proj_repo.create_run(
                    tx,
                    project_id=proj.id,
                    goal_id=goal.id,
                    base_sha=base_sha,
                    target_ref="main",
                    approval_profile=ApprovalProfile.STRICT,
                )
                await task_repo.ensure_profile(
                    tx,
                    profile_id="default@1",
                    name="default",
                    version=1,
                    role="worker",
                    instructions="work",
                )
                agent = await task_repo.create_agent(
                    tx, project_id=proj.id, profile_id="default@1", logical_name="a1"
                )
                host = await runtime_repo.create_runtime_host(
                    tx,
                    mode=RuntimeHostMode.STDIO_CHILD,
                    binary_version="0.179.0",
                    protocol_fingerprint="sha256:abc",
                    pid=1111,
                    socket_path=None,
                    ownership_nonce="n1",
                    account_scope="acct_fake_01",
                )
                conn = await runtime_repo.create_connection(
                    tx, runtime_host_id=host.id, connection_generation=1
                )

                for tid, title in (
                    (t_completed_id, "Task completed before crash"),
                    (t_interrupted_id, "Task interrupted by crash"),
                    (t_quarantined_id, "Task missing worktree"),
                ):
                    await task_repo.create_task(
                        tx,
                        project_id=proj.id,
                        contract=TaskContract(
                            id=tid,
                            workflow_run_id=run.id,
                            title=title,
                            objective=title,
                            status=TaskStatus.RUNNING,
                        ),
                    )

            # Create real valid worktrees for tasks 1 & 2, and a broken workspace for task 3.
            att1_id = new_ulid("att")
            att2_id = new_ulid("att")
            att3_id = new_ulid("att")
            ws1_id = new_ulid("ws")
            ws2_id = new_ulid("ws")
            ws3_id = new_ulid("ws")

            wt1 = await create_worktree(
                git,
                repo_path=repo_path,
                worktrees_root=worktrees_root,
                workspace_id=ws1_id,
                run_id=run.id,
                task_id=t_completed_id,
                attempt_no=1,
                owner_attempt_id=att1_id,
                base_sha=base_sha,
            )
            wt2 = await create_worktree(
                git,
                repo_path=repo_path,
                worktrees_root=worktrees_root,
                workspace_id=ws2_id,
                run_id=run.id,
                task_id=t_interrupted_id,
                attempt_no=1,
                owner_attempt_id=att2_id,
                base_sha=base_sha,
            )

            async with db.write_tx() as tx:
                await task_repo.create_workspace(
                    tx,
                    workspace_id=ws1_id,
                    project_id=proj.id,
                    owner_attempt_id=att1_id,
                    owner_run_id=run.id,
                    kind="writer",
                    canonical_path=wt1.worktree_path,
                    branch_ref=wt1.branch_ref,
                    base_sha=base_sha,
                    state=WorkspaceState.IN_USE,
                )
                await task_repo.create_workspace(
                    tx,
                    workspace_id=ws2_id,
                    project_id=proj.id,
                    owner_attempt_id=att2_id,
                    owner_run_id=run.id,
                    kind="writer",
                    canonical_path=wt2.worktree_path,
                    branch_ref=wt2.branch_ref,
                    base_sha=base_sha,
                    state=WorkspaceState.IN_USE,
                )
                await task_repo.create_workspace(
                    tx,
                    workspace_id=ws3_id,
                    project_id=proj.id,
                    owner_attempt_id=att3_id,
                    owner_run_id=run.id,
                    kind="writer",
                    canonical_path=str(worktrees_root / "missing_dir"),
                    branch_ref="refs/heads/missing",
                    base_sha=base_sha,
                    state=WorkspaceState.IN_USE,
                )

                for tid, aid, wid in (
                    (t_completed_id, att1_id, ws1_id),
                    (t_interrupted_id, att2_id, ws2_id),
                    (t_quarantined_id, att3_id, ws3_id),
                ):
                    await task_repo.create_attempt(
                        tx,
                        attempt_id=aid,
                        task_id=tid,
                        agent_id=agent.id,
                        attempt_no=1,
                        base_sha=base_sha,
                        workspace_id=wid,
                    )
                    await task_repo.update_attempt_state(tx, aid, state=AttemptState.ACTIVE)

                thr1 = await runtime_repo.upsert_thread(
                    tx,
                    runtime_host_ref=host.id,
                    account_scope="acct_fake_01",
                    codex_thread_id=codex_thr_done,
                )
                await runtime_repo.bind_thread(
                    tx, attempt_id=att1_id, thread_id=thr1.id, generation=1
                )
                trn1 = await runtime_repo.create_turn(
                    tx,
                    thread_id=thr1.id,
                    attempt_id=att1_id,
                    input_hash="h1",
                    codex_turn_id=codex_trn_done,
                )
                await runtime_repo.update_turn_status(
                    tx, trn1.id, raw_status="inProgress", normalized_status=TurnStatus.IN_PROGRESS
                )

                # Pending approval from crashed process must become UNKNOWN (never replayed).
                await approvals_repo.create_approval(
                    tx,
                    connection_ref=conn.id,
                    record=ApprovalRecord(
                        id=new_ulid("apr"),
                        connection_generation=1,
                        native_request_id="99",
                        occurrence_id=new_ulid("apr"),
                        thread_id=thr1.id,
                        turn_id=trn1.id,
                        method="item/commandExecution/requestApproval",
                        command="ls",
                        cwd=wt1.worktree_path,
                        state=ApprovalState.PENDING,
                        created_at=now,
                    ),
                )
    finally:
        git.close()

    snap_done = ThreadSnapshot(
        ref=ThreadRef(
            runtime_identity="codex-stdio",
            account_scope="acct_fake_01",
            thread_id=codex_thr_done,
            connection_generation=1,
        ),
        status="idle",
        turns=(TurnSummary(turn_id=codex_trn_done, status="completed", items=()),),
    )
    restart_adapter = _CountingRestartAdapter(snapshots_by_thread={codex_thr_done: snap_done})
    app = create_app(
        DiacheirisiConfig(),
        adapter=restart_adapter,
        data_dir=data_dir,
        pairing_url_callback=pairing_urls.append,
    )

    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)

        t1 = await ctx.tasks.get_task(t_completed_id)
        t2 = await ctx.tasks.get_task(t_interrupted_id)
        t3 = await ctx.tasks.get_task(t_quarantined_id)
        a1 = await ctx.tasks.get_attempt(att1_id)
        a2 = await ctx.tasks.get_attempt(att2_id)
        a3 = await ctx.tasks.get_attempt(att3_id)
        w3 = await ctx.tasks.get_workspace(ws3_id)

        assert t1 is not None and t1.status is TaskStatus.VALIDATING
        assert a1 is not None and a1.state is AttemptState.EXECUTION_ENDED
        assert t2 is not None and t2.status is TaskStatus.RETRY_WAIT
        assert a2 is not None and a2.state is AttemptState.FAILED
        assert t3 is not None and t3.status is TaskStatus.RETRY_WAIT
        assert a3 is not None and a3.state is AttemptState.QUARANTINED
        assert w3 is not None and w3.state is WorkspaceState.QUARANTINED

        assert await ctx.approvals_repo.list_approvals(state=ApprovalState.PENDING) == []
        assert len(await ctx.approvals_repo.list_approvals(state=ApprovalState.UNKNOWN)) == 1

        # Runtime endpoint advertises stdio-child restart warning (AC-57).
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            raw_token = pairing_urls[0].split("#token=", 1)[1]
            await client.post("/api/v1/auth/pair", json={"token": raw_token})
            rt = await client.get("/api/v1/runtime")
            assert rt.status_code == 200
            assert rt.json()["restartWarning"] == RESTART_WARNING_TEXT


# Verify AC-44 DB/storage errors during reconcile halt admission fail-closed and surface degraded.
async def test_ac44_db_error_fails_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )

    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)

        async def _broken_reconcile(*, current_generation: int) -> object:
            _ = current_generation
            raise StorageError("disk full during reconcile")

        monkeypatch.setattr(ctx.recovery_service, "_reconcile_inner", _broken_reconcile)
        with pytest.raises(StorageError):
            await ctx.recovery_service.reconcile_startup(current_generation=1)

        assert ctx.control_service.admission_halted_reason is not None
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            raw_token = pairing_urls[0].split("#token=", 1)[1]
            await client.post("/api/v1/auth/pair", json={"token": raw_token})
            health = await client.get("/api/v1/health")
            assert health.status_code == 200
            assert health.json()["status"] == "degraded"

            # Task dispatch is refused fail-closed when admission is halted.
            proj = (
                await client.post(
                    "/api/v1/projects",
                    headers={"Idempotency-Key": "ac44-p"},
                    json={"path": str(repo_path)},
                )
            ).json()["project"]
            await client.post(
                f"/api/v1/projects/{proj['id']}/trust",
                headers={"Idempotency-Key": "ac44-t", "If-Match": str(proj["revision"])},
                json={"trustStatus": "trusted", "reason": "ok"},
            )
            task = (
                await client.post(
                    f"/api/v1/projects/{proj['id']}/tasks",
                    headers={"Idempotency-Key": "ac44-task"},
                    json={"title": "Should fail closed", "objective": "No dispatch"},
                )
            ).json()
            disp = await client.post(
                f"/api/v1/tasks/{task['id']}/actions",
                headers={"Idempotency-Key": "ac44-disp", "If-Match": str(task["version"])},
                json={"action": "dispatch"},
            )
            assert disp.status_code == 409
            assert disp.json()["error"]["code"] == "INVALID_STATE_TRANSITION"
