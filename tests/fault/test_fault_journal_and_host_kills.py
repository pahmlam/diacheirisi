"""Fault injection tests for command journal crashes and runtime host kills (§25.2)."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import httpx
import pytest
from websockets.asyncio.server import ServerConnection, unix_serve

from diacheirisi.codex_adapter._fake_scenarios import FakeScenarioConfig, FakeTurnScript
from diacheirisi.codex_adapter._socket_transport import DetachedHostOwnershipMarker
from diacheirisi.codex_adapter._wire import derive_account_scope
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import ThreadRef, ThreadSnapshot, TurnInput
from diacheirisi.codex_adapter.socket_adapter import SocketCodexAdapter
from diacheirisi.codex_protocol.fingerprint import load_compat_manifest
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.project_repo import canonicalize_path
from diacheirisi.gitops.worktree import create_worktree
from diacheirisi.schemas.config import DiacheirisiConfig, RuntimeConfig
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
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext
from diacheirisi.store.database import Database
from diacheirisi.store.journal import CommandJournal
from diacheirisi.store.migrator import apply_migrations
from diacheirisi.store.repos.approvals import ApprovalRepository
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.tasks import TaskRepository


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
    (repo_path / "main.py").write_text("print('fault')\n", encoding="utf-8")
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


# Create synthetic /proc/<pid> files for offline detached-socket ownership verification.
def _write_fake_proc(
    proc_root: Path,
    *,
    pid: int,
    ticks: str,
    socket_path: Path,
) -> None:
    """Populate fake /proc/<pid>/stat and cmdline matching codex app-server."""
    pid_dir = proc_root / str(pid)
    pid_dir.mkdir(parents=True, exist_ok=True)
    fields_after_comm = ["S", *["0"] * 18, ticks, "0", "0"]
    (pid_dir / "stat").write_text(
        f"{pid} (codex) {' '.join(fields_after_comm)}\n",
        encoding="utf-8",
    )
    (pid_dir / "cmdline").write_bytes(
        b"\x00".join([b"codex", b"app-server", b"--listen", f"unix://{socket_path}".encode()])
        + b"\x00"
    )


class _CountingAdapter(FakeReplayAdapter):
    """FakeReplayAdapter counting start_turn invocations across crash recovery."""

    # Initialize counting adapter with optional scripted snapshots.
    def __init__(self, *, snapshots: dict[str, ThreadSnapshot] | None = None) -> None:
        super().__init__()
        self.start_turn_calls = 0
        self._snapshots = snapshots or {}

    # Count start_turn invocations to assert zero duplicate dispatches on restart.
    async def start_turn(self, ref: ThreadRef, turn_input: TurnInput) -> object:  # type: ignore[override]
        self.start_turn_calls += 1
        return await super().start_turn(ref, turn_input)

    # Return scripted thread snapshot on recovery read_thread calls.
    async def read_thread(self, ref: ThreadRef, *, include_turns: bool = False) -> ThreadSnapshot:
        _ = include_turns
        if ref.thread_id in self._snapshots:
            return self._snapshots[ref.thread_id]
        return ThreadSnapshot(ref=ref, status="notLoaded", cwd=None, turns=())


# Verify §25.2 command journal crash at PENDING, IN_FLIGHT, ACKNOWLEDGED, and OBSERVED phases.
@pytest.mark.fault
async def test_fault_command_journal_termination_at_every_phase(tmp_path: Path) -> None:
    """Verify restart marks PENDING->FAILED, IN_FLIGHT/ACK->UNKNOWN, and keeps OBSERVED."""
    data_dir = tmp_path / "data"
    db_path = data_dir / "diacheirisi.sqlite"
    now = datetime.now(UTC)

    op_pending = new_ulid("op")
    op_inflight = new_ulid("op")
    op_acked = new_ulid("op")
    op_observed = new_ulid("op")

    async with Database(db_path) as db:
        await apply_migrations(db)
        journal = CommandJournal(db)
        async with db.write_tx() as tx:
            for op_id, key, target in (
                (op_pending, "k-pend", "task:t1"),
                (op_inflight, "k-inf", "task:t2"),
                (op_acked, "k-ack", "task:t3"),
                (op_observed, "k-obs", "task:t4"),
            ):
                await journal.record_intent(
                    tx,
                    CommandIntent(
                        operation_id=op_id,
                        idempotency_key=key,
                        actor="user",
                        target=target,
                        target_generation=1,
                        expected_version=1,
                        intent_hash=f"h-{key}",
                        created_at=now,
                        updated_at=now,
                    ),
                )
            await journal.transition_state(tx, op_inflight, CommandState.IN_FLIGHT)
            await journal.transition_state(tx, op_acked, CommandState.IN_FLIGHT)
            await journal.transition_state(tx, op_acked, CommandState.ACKNOWLEDGED)
            await journal.transition_state(tx, op_observed, CommandState.IN_FLIGHT)
            await journal.transition_state(tx, op_observed, CommandState.ACKNOWLEDGED)
            await journal.transition_state(tx, op_observed, CommandState.OBSERVED)

    adapter = _CountingAdapter()
    app = create_app(DiacheirisiConfig(), adapter=adapter, data_dir=data_dir)
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        c_pend = await ctx.journal.get_operation(op_pending)
        c_inf = await ctx.journal.get_operation(op_inflight)
        c_ack = await ctx.journal.get_operation(op_acked)
        c_obs = await ctx.journal.get_operation(op_observed)

        assert c_pend is not None and c_pend.state is CommandState.FAILED
        assert c_inf is not None and c_inf.state is CommandState.UNKNOWN
        assert c_ack is not None and c_ack.state is CommandState.UNKNOWN
        assert c_obs is not None and c_obs.state is CommandState.OBSERVED
        assert adapter.start_turn_calls == 0


# Verify §25.2 stdio-child runtime host kill mid-turn and mid-approval never auto-allows.
@pytest.mark.fault
async def test_fault_stdio_host_kill_mid_turn_and_mid_approval(tmp_path: Path) -> None:
    """Verify live runtime EOF mid-approval marks runtime disconnected without auto-allowing."""
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []
    adapter = FakeReplayAdapter(scripts=[FakeTurnScript(approval_required=True)])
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

        reg = await client.post(
            "/api/v1/projects",
            headers={"Idempotency-Key": "kill-reg"},
            json={"path": str(repo_path)},
        )
        proj = reg.json()["project"]
        await client.post(
            f"/api/v1/projects/{proj['id']}/trust",
            headers={"Idempotency-Key": "kill-trust", "If-Match": str(proj["revision"])},
            json={"trustStatus": "trusted", "reason": "ok"},
        )
        task = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "kill-task"},
                json={"title": "Kill mid approval", "objective": "Wait on approval then kill host"},
            )
        ).json()
        disp = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "kill-disp", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code == 200

        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            if await ctx.approvals_repo.list_approvals(state=ApprovalState.PENDING):
                break
            await asyncio.sleep(0.02)

        pending = await ctx.approvals_repo.list_approvals(state=ApprovalState.PENDING)
        assert len(pending) == 1

        # Simulate abrupt stdio-child process death (EOF).
        await adapter.disconnect()
        await asyncio.sleep(0.1)

        health = await adapter.health()
        assert health.healthy is False
        # Pending approval must NEVER become RESOLVED/allow_once on host crash.
        after_apr = await ctx.approvals_repo.get_approval(pending[0].id)
        assert after_apr is not None
        assert after_apr.state is not ApprovalState.RESOLVED


# Verify §25.2 detached-socket host death on restart marks pending approval UNKNOWN & reconciles.
@pytest.mark.fault
async def test_fault_detached_socket_host_kill_mid_turn_reconciles_safely(tmp_path: Path) -> None:
    """Verify dead detached host PID on restart reconciles attempts and marks approvals UNKNOWN."""
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    data_dir = tmp_path / "data"
    worktrees_root = data_dir / "worktrees"
    db_path = data_dir / "diacheirisi.sqlite"
    now = datetime.now(UTC)

    task_id = new_ulid("task")
    att_id = new_ulid("att")
    ws_id = new_ulid("ws")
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
                    name="dead-detached",
                    trust_status=TrustStatus.TRUSTED,
                )
                goal = await proj_repo.create_goal(tx, project_id=proj.id, user_request="Dead host")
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
                    tx, project_id=proj.id, profile_id="default@1", logical_name="w1"
                )
                host = await runtime_repo.create_runtime_host(
                    tx,
                    mode=RuntimeHostMode.DETACHED_SOCKET,
                    binary_version="0.180.0",
                    protocol_fingerprint="sha256:abc",
                    pid=999_999_991,
                    socket_path=str(data_dir / "runtime" / "codex.sock"),
                    ownership_nonce="dead_nonce",
                    account_scope="acct_fake_01",
                )
                conn = await runtime_repo.create_connection(
                    tx, runtime_host_id=host.id, connection_generation=1
                )
                await task_repo.create_task(
                    tx,
                    project_id=proj.id,
                    contract=TaskContract(
                        id=task_id,
                        workflow_run_id=run.id,
                        title="Dead detached task",
                        objective="Recover after host kill",
                        status=TaskStatus.RUNNING,
                    ),
                )
            wt = await create_worktree(
                git,
                repo_path=repo_path,
                worktrees_root=worktrees_root,
                workspace_id=ws_id,
                run_id=run.id,
                task_id=task_id,
                attempt_no=1,
                owner_attempt_id=att_id,
                base_sha=base_sha,
            )
            async with db.write_tx() as tx:
                await task_repo.create_workspace(
                    tx,
                    workspace_id=ws_id,
                    project_id=proj.id,
                    owner_attempt_id=att_id,
                    owner_run_id=run.id,
                    kind="writer",
                    canonical_path=wt.worktree_path,
                    branch_ref=wt.branch_ref,
                    base_sha=base_sha,
                    state=WorkspaceState.IN_USE,
                )
                await task_repo.create_attempt(
                    tx,
                    attempt_id=att_id,
                    task_id=task_id,
                    agent_id=agent.id,
                    attempt_no=1,
                    base_sha=base_sha,
                    workspace_id=ws_id,
                )
                await task_repo.update_attempt_state(tx, att_id, state=AttemptState.ACTIVE)
                thr = await runtime_repo.upsert_thread(
                    tx,
                    runtime_host_ref=host.id,
                    account_scope="acct_fake_01",
                    codex_thread_id="codex_dead_thr",
                )
                await runtime_repo.bind_thread(
                    tx, attempt_id=att_id, thread_id=thr.id, generation=1
                )
                trn = await runtime_repo.create_turn(
                    tx,
                    thread_id=thr.id,
                    attempt_id=att_id,
                    input_hash="h1",
                    codex_turn_id="codex_dead_trn",
                )
                await runtime_repo.update_turn_status(
                    tx, trn.id, raw_status="inProgress", normalized_status=TurnStatus.IN_PROGRESS
                )
                await approvals_repo.create_approval(
                    tx,
                    connection_ref=conn.id,
                    record=ApprovalRecord(
                        id=new_ulid("apr"),
                        connection_generation=1,
                        native_request_id="77",
                        occurrence_id=new_ulid("apr"),
                        thread_id=thr.id,
                        turn_id=trn.id,
                        method="item/commandExecution/requestApproval",
                        command="pytest",
                        cwd=wt.worktree_path,
                        state=ApprovalState.PENDING,
                        created_at=now,
                    ),
                )
    finally:
        git.close()

    # Restart with stdio fallback adapter (detached host is dead, not reattached).
    app = create_app(
        DiacheirisiConfig(runtime=RuntimeConfig(host_mode=RuntimeHostMode.STDIO_CHILD)),
        adapter=_CountingAdapter(),
        data_dir=data_dir,
    )
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        t_after = await ctx.tasks.get_task(task_id)
        a_after = await ctx.tasks.get_attempt(att_id)
        assert t_after is not None and t_after.status is TaskStatus.RETRY_WAIT
        assert a_after is not None and a_after.state is AttemptState.FAILED
        assert await ctx.approvals_repo.list_approvals(state=ApprovalState.PENDING) == []
        assert len(await ctx.approvals_repo.list_approvals(state=ApprovalState.UNKNOWN)) == 1


# Verify §25.2 / AC-58 detached-socket daemon restart reconnects surviving host and keeps ACTIVE.
@pytest.mark.fault
async def test_fault_detached_socket_daemon_restart_reconnects_surviving_host(
    tmp_path: Path,
) -> None:
    """Verify surviving detached-socket host reattaches on restart, keeping attempt ACTIVE."""
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    data_dir = tmp_path / "data"
    runtime_dir = data_dir / "runtime"
    runtime_dir.mkdir(parents=True, mode=0o700)
    socket_path = runtime_dir / "codex.sock"
    proc_root = tmp_path / "proc"
    pid = os.getpid()
    ticks = "5551234"
    _write_fake_proc(proc_root, pid=pid, ticks=ticks, socket_path=socket_path)

    account_raw: dict[str, object] = {
        "requiresOpenaiAuth": True,
        "account": {"type": "chatgpt", "planType": "team"},
        "workspaceRouting": {"chatgptAccountId": "ws_acct_survive"},
    }
    account_scope = derive_account_scope(account_raw)
    pinned_ver = load_compat_manifest().codex.pinned_version

    # Seed DB state as if daemon crashed while detached host kept running.
    task_id = new_ulid("task")
    att_id = new_ulid("att")
    ws_id = new_ulid("ws")
    codex_thr_id = "codex_surviving_thr"
    codex_trn_id = "codex_surviving_trn"
    git = GitCli()
    try:
        async with Database(data_dir / "diacheirisi.sqlite") as db:
            await apply_migrations(db)
            proj_repo = ProjectRepository(db)
            task_repo = TaskRepository(db)
            runtime_repo = RuntimeRepository(db)
            async with db.write_tx() as tx:
                proj = await proj_repo.create_project(
                    tx,
                    repo_identity=str(canonicalize_path(repo_path / ".git")),
                    canonical_root=str(canonicalize_path(repo_path)),
                    name="survive-repo",
                    trust_status=TrustStatus.TRUSTED,
                )
                goal = await proj_repo.create_goal(tx, project_id=proj.id, user_request="Survive")
                run = await proj_repo.create_run(
                    tx,
                    project_id=proj.id,
                    goal_id=goal.id,
                    base_sha=base_sha,
                    target_ref="main",
                    approval_profile=ApprovalProfile.BALANCED,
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
                    tx, project_id=proj.id, profile_id="default@1", logical_name="w1"
                )
                host = await runtime_repo.create_runtime_host(
                    tx,
                    mode=RuntimeHostMode.DETACHED_SOCKET,
                    binary_version=pinned_ver,
                    protocol_fingerprint=load_compat_manifest().codex.schema_fingerprint,
                    pid=pid,
                    socket_path=str(socket_path),
                    ownership_nonce="nonce_survive",
                    account_scope=account_scope,
                )
                await runtime_repo.create_connection(
                    tx, runtime_host_id=host.id, connection_generation=1
                )
                await task_repo.create_task(
                    tx,
                    project_id=proj.id,
                    contract=TaskContract(
                        id=task_id,
                        workflow_run_id=run.id,
                        title="Surviving detached task",
                        objective="Keep ACTIVE across daemon restart",
                        status=TaskStatus.RUNNING,
                    ),
                )
            wt = await create_worktree(
                git,
                repo_path=repo_path,
                worktrees_root=data_dir / "worktrees",
                workspace_id=ws_id,
                run_id=run.id,
                task_id=task_id,
                attempt_no=1,
                owner_attempt_id=att_id,
                base_sha=base_sha,
            )
            async with db.write_tx() as tx:
                await task_repo.create_workspace(
                    tx,
                    workspace_id=ws_id,
                    project_id=proj.id,
                    owner_attempt_id=att_id,
                    owner_run_id=run.id,
                    kind="writer",
                    canonical_path=wt.worktree_path,
                    branch_ref=wt.branch_ref,
                    base_sha=base_sha,
                    state=WorkspaceState.IN_USE,
                )
                await task_repo.create_attempt(
                    tx,
                    attempt_id=att_id,
                    task_id=task_id,
                    agent_id=agent.id,
                    attempt_no=1,
                    base_sha=base_sha,
                    workspace_id=ws_id,
                )
                await task_repo.update_attempt_state(tx, att_id, state=AttemptState.ACTIVE)
                thr = await runtime_repo.upsert_thread(
                    tx,
                    runtime_host_ref=host.id,
                    account_scope=account_scope,
                    codex_thread_id=codex_thr_id,
                )
                await runtime_repo.bind_thread(
                    tx, attempt_id=att_id, thread_id=thr.id, generation=1
                )
                trn = await runtime_repo.create_turn(
                    tx,
                    thread_id=thr.id,
                    attempt_id=att_id,
                    input_hash="h1",
                    codex_turn_id=codex_trn_id,
                )
                await runtime_repo.update_turn_status(
                    tx, trn.id, raw_status="inProgress", normalized_status=TurnStatus.IN_PROGRESS
                )
    finally:
        git.close()

    resumed_threads: list[str] = []

    async def _ws_handler(ws: ServerConnection) -> None:
        """Serve surviving detached Codex App Server JSON-RPC messages over UDS-WS."""
        async for raw in ws:
            text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
            msg = cast("dict[str, object]", json.loads(text))
            method = msg.get("method")
            req_id = msg.get("id")
            if method == "initialize" and req_id is not None:
                ua = f"codex/{pinned_ver}"
                await ws.send(json.dumps({"id": req_id, "result": {"userAgent": ua}}))
            elif method == "account/read" and req_id is not None:
                await ws.send(json.dumps({"id": req_id, "result": account_raw}))
            elif method == "account/rateLimits/read" and req_id is not None:
                await ws.send(json.dumps({"id": req_id, "result": {"rateLimits": {}}}))
            elif method in {"thread/read", "thread/resume"} and req_id is not None:
                if method == "thread/resume":
                    resumed_threads.append(codex_thr_id)
                await ws.send(
                    json.dumps(
                        {
                            "id": req_id,
                            "result": {
                                "thread": {
                                    "id": codex_thr_id,
                                    "status": "active",
                                    "cwd": str(wt.worktree_path),
                                    "turns": [
                                        {
                                            "id": codex_trn_id,
                                            "status": "inProgress",
                                            "items": [],
                                        }
                                    ],
                                }
                            },
                        }
                    )
                )
            elif req_id is not None:
                await ws.send(json.dumps({"id": req_id, "result": {}}))

    async with unix_serve(_ws_handler, str(socket_path)):
        os.chmod(socket_path, 0o600)
        marker = DetachedHostOwnershipMarker(
            pid=pid,
            process_start_time_ticks=ticks,
            socket_path=str(socket_path),
            ownership_nonce="nonce_survive",
            account_scope=account_scope,
        )
        socket_adapter = SocketCodexAdapter(
            data_dir=data_dir,
            socket_path=socket_path,
            probe_schema_on_connect=False,
            request_timeout_seconds=3.0,
            initial_generation=1,
            attach_marker=marker,
            expected_account_scope=account_scope,
            os_name="linux",
            proc_root=proc_root,
        )
        # Re-open DB & run startup reconciliation with surviving detached socket adapter.
        app = create_app(
            DiacheirisiConfig(runtime=RuntimeConfig(host_mode=RuntimeHostMode.DETACHED_SOCKET)),
            adapter=socket_adapter,
            data_dir=data_dir,
        )
        async with app.router.lifespan_context(app):
            ctx = cast("AppContext", app.state.ctx)
            att_after = await ctx.tasks.get_attempt(att_id)
            task_after = await ctx.tasks.get_task(task_id)
            assert att_after is not None and att_after.state is AttemptState.ACTIVE
            assert task_after is not None and task_after.status is TaskStatus.RUNNING
            assert codex_thr_id in resumed_threads
    _ = FakeScenarioConfig()
