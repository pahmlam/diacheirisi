"""Adversarial Gate 2 challenger probes and regression tests for Phase 1."""

from __future__ import annotations

import asyncio
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import httpx

from diacheirisi.codex_adapter._fake_scenarios import FakeTurnScript
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.jsonl import (
    MAX_JSONL_FRAME_BYTES,
    BufferedJsonlReader,
    JsonlReadResult,
)
from diacheirisi.codex_adapter.protocol import (
    CommandReceipt,
    Decision,
    RuntimeEvent,
    RuntimeRequestRef,
    ThreadRef,
    ThreadSpec,
    TurnInput,
    TurnRef,
)
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.project_repo import canonicalize_path
from diacheirisi.gitops.scope_gate import evaluate_scope_gate
from diacheirisi.gitops.snapshot import capture_worktree_snapshot
from diacheirisi.gitops.worktree import create_worktree
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.domain import ApprovalRecord, CommandIntent, TaskContract
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    ApprovalState,
    AttemptState,
    BlockingReason,
    CommandState,
    RuntimeHostMode,
    TaskStatus,
    TrustStatus,
    TurnStatus,
    UsageStatus,
    WorkspaceState,
)
from diacheirisi.schemas.events import EventScope
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext
from diacheirisi.store.database import Database
from diacheirisi.store.journal import CommandJournal
from diacheirisi.store.migrator import apply_migrations
from diacheirisi.store.repos.approvals import ApprovalRepository
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.settings import SettingsRepository
from diacheirisi.store.repos.tasks import TaskRepository


# Create a minimal clean Git repository with src/app.py and return its HEAD SHA.
def _init_git_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi Test"),
        ("config", "user.email", "test@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "README.md").write_text("init\n", encoding="utf-8")
    (repo_path / "src").mkdir(exist_ok=True)
    (repo_path / "src" / "app.py").write_text("print('ok')\n", encoding="utf-8")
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


class _SlowCountingAdapter(FakeReplayAdapter):
    """FakeReplayAdapter counting thread, turn, and approval RPC calls with artificial delay."""

    # Initialize slow counting adapter with optional turn script list.
    def __init__(
        self,
        *,
        delay_seconds: float = 0.04,
        scripts: list[FakeTurnScript] | None = None,
    ) -> None:
        super().__init__(scripts=scripts)
        self._delay = delay_seconds
        self.start_thread_calls = 0
        self.start_turn_calls = 0
        self.respond_calls = 0

    # Delay and count start_thread invocations.
    async def start_thread(self, spec: ThreadSpec) -> ThreadRef:
        self.start_thread_calls += 1
        await asyncio.sleep(self._delay)
        return await super().start_thread(spec)

    # Delay and count start_turn invocations.
    async def start_turn(self, ref: ThreadRef, turn_input: TurnInput) -> TurnRef:
        self.start_turn_calls += 1
        await asyncio.sleep(self._delay)
        return await super().start_turn(ref, turn_input)

    # Delay and count respond_to_request invocations.
    async def respond_to_request(
        self, ref: RuntimeRequestRef, decision: Decision
    ) -> CommandReceipt:
        self.respond_calls += 1
        await asyncio.sleep(self._delay)
        return await super().respond_to_request(ref, decision)


# Verify concurrent task dispatch and approval decision requests never double-fire RPCs.
async def test_concurrent_dispatch_and_approval_never_double_rpc(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    adapter = _SlowCountingAdapter(
        delay_seconds=0.04,
        scripts=[FakeTurnScript(wait_before_complete_seconds=2.0)],
    )
    urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        tok = urls[0].split("#token=", 1)[1]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await client.post("/api/v1/auth/pair", json={"token": tok})
            proj = (
                await client.post(
                    "/api/v1/projects",
                    headers={"Idempotency-Key": "p-conc"},
                    json={"path": str(repo)},
                )
            ).json()["project"]
            await client.post(
                f"/api/v1/projects/{proj['id']}/trust",
                headers={"Idempotency-Key": "t-conc", "If-Match": str(proj["revision"])},
                json={"trustStatus": "trusted", "reason": "ok"},
            )
            task = (
                await client.post(
                    f"/api/v1/projects/{proj['id']}/tasks",
                    headers={"Idempotency-Key": "tsk-conc"},
                    json={"title": "Concurrent", "objective": "Probe"},
                )
            ).json()

            dispatch_resps = await asyncio.gather(
                *[
                    client.post(
                        f"/api/v1/tasks/{task['id']}/actions",
                        headers={
                            "Idempotency-Key": f"disp-{idx}",
                            "If-Match": str(task["version"]),
                        },
                        json={"action": "dispatch"},
                    )
                    for idx in range(5)
                ]
            )
            assert sorted(r.status_code for r in dispatch_resps) == [200, 409, 409, 409, 409]
            assert adapter.start_thread_calls == 1
            assert adapter.start_turn_calls == 1
            attempts = await ctx.tasks.list_attempts_for_task(task["id"])
            assert len(attempts) == 1

            turns = await ctx.runtime_repo.list_turns_for_attempt(attempts[0].id)
            binding = await ctx.runtime_repo.get_active_binding_for_attempt(attempts[0].id)
            assert binding is not None
            thr = await ctx.runtime_repo.get_thread(binding.thread_id)
            assert thr is not None and turns[0].codex_turn_id is not None

            req_ref = RuntimeRequestRef(
                connection_generation=ctx.runtime_service.connection_generation,
                native_request_id="req-conc-1",
                occurrence_id=new_ulid("apr"),
                thread_id=thr.codex_thread_id,
                turn_id=turns[0].codex_turn_id,
                method="item/commandExecution/requestApproval",
                command="ls",
                cwd=str(repo),
            )
            ev = RuntimeEvent(
                connection_generation=req_ref.connection_generation,
                method=req_ref.method,
                kind="server_request",
                received_at=datetime.now(UTC),
                thread_id=thr.codex_thread_id,
                turn_id=turns[0].codex_turn_id,
                request_ref=req_ref,
                payload={"params": {}},
            )
            apr = await ctx.approval_service.handle_server_request(
                ev, account_scope=thr.account_scope
            )
            assert apr is not None

            dec_resps = await asyncio.gather(
                *[
                    client.post(
                        f"/api/v1/approvals/{apr.id}/decision",
                        headers={"Idempotency-Key": f"apr-dec-{idx}"},
                        json={
                            "decision": "allow_once" if idx % 2 == 0 else "deny",
                            "reason": f"click {idx}",
                        },
                    )
                    for idx in range(5)
                ]
            )
            assert sorted(r.status_code for r in dec_resps) == [200, 409, 409, 409, 409]
            assert adapter.respond_calls == 1


# Verify concurrent requests with identical Idempotency-Key do not create duplicate tasks.
async def test_concurrent_identical_idempotency_key_does_not_duplicate_task(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        tok = urls[0].split("#token=", 1)[1]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await client.post("/api/v1/auth/pair", json={"token": tok})
            proj = (
                await client.post(
                    "/api/v1/projects",
                    headers={"Idempotency-Key": "p-idem"},
                    json={"path": str(repo)},
                )
            ).json()["project"]

            resps = await asyncio.gather(
                *[
                    client.post(
                        f"/api/v1/projects/{proj['id']}/tasks",
                        headers={"Idempotency-Key": "same-create-key"},
                        json={"title": "Single task", "objective": "Must not duplicate"},
                    )
                    for _ in range(3)
                ]
            )
            assert all(r.status_code == 201 for r in resps)
            returned_ids = {r.json()["id"] for r in resps}
            tasks = await ctx.tasks.list_tasks(project_id=proj["id"])
            assert len(returned_ids) == 1
            assert len(tasks) == 1


# Verify worktree symlink escapes (absolute, relative, broken, internal) are caught by scope gate.
async def test_worktree_symlink_escapes_blocked_by_scope_gate(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    base_sha = _init_git_repo(repo)
    git = GitCli()
    try:
        wt = await create_worktree(
            git,
            repo_path=repo,
            worktrees_root=tmp_path / "worktrees",
            workspace_id="ws_sym",
            run_id="run_sym",
            task_id="task_sym",
            attempt_no=1,
            owner_attempt_id="att_sym",
            base_sha=base_sha,
        )
        wt_path = Path(wt.worktree_path)
        (wt_path / "src" / "abs_escape.txt").symlink_to("/etc/passwd")
        (wt_path / "src" / "rel_escape.txt").symlink_to("../../../../etc/passwd")
        (wt_path / "src" / "broken_escape.txt").symlink_to("/nonexistent_outside/secret")
        (wt_path / "src" / "internal_link.txt").symlink_to("app.py")

        snap = await capture_worktree_snapshot(git, wt_path, baseline_sha=base_sha)
        res = evaluate_scope_gate(
            worktree_path=wt_path,
            snapshot=snap,
            write_paths=("src/**",),
        )
        assert res.passed is False
        reasons = {v.path: v.reason for v in res.violations}
        assert reasons["src/abs_escape.txt"] == "symlink_escape"
        assert reasons["src/rel_escape.txt"] == "symlink_escape"
        assert reasons["src/broken_escape.txt"] == "symlink_escape"
        assert reasons["src/internal_link.txt"] == "symlink_not_allowed"
    finally:
        git.close()


# Verify TaskScope rejects ../ traversal and absolute paths in writePaths, deniedPaths, readPaths.
async def test_task_scope_rejects_traversal_and_absolute_paths(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with app.router.lifespan_context(app):
        tok = urls[0].split("#token=", 1)[1]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await client.post("/api/v1/auth/pair", json={"token": tok})
            proj = (
                await client.post(
                    "/api/v1/projects",
                    headers={"Idempotency-Key": "p-trav"},
                    json={"path": str(repo)},
                )
            ).json()["project"]

            resp = await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "t-trav"},
                json={
                    "title": "Traversal scope",
                    "objective": "Should reject",
                    "scope": {
                        "writePaths": ["../../etc/passwd"],
                        "deniedPaths": ["../secret"],
                        "readPaths": ["/etc/**"],
                    },
                },
            )
            assert resp.status_code in {400, 422}


# Verify manual scope gate still enforces mandatory global deniedPaths (.env*, .git/**) (INV-05).
async def test_manual_scope_gate_enforces_mandatory_denied_paths(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=_SlowCountingAdapter(
            delay_seconds=0.0,
            scripts=[FakeTurnScript(wait_before_complete_seconds=0.0)],
        ),
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        tok = urls[0].split("#token=", 1)[1]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await client.post("/api/v1/auth/pair", json={"token": tok})
            proj = (
                await client.post(
                    "/api/v1/projects",
                    headers={"Idempotency-Key": "p-inv05"},
                    json={"path": str(repo)},
                )
            ).json()["project"]
            await client.post(
                f"/api/v1/projects/{proj['id']}/trust",
                headers={"Idempotency-Key": "t-inv05", "If-Match": str(proj["revision"])},
                json={"trustStatus": "trusted", "reason": "ok"},
            )
            task = (
                await client.post(
                    f"/api/v1/projects/{proj['id']}/tasks",
                    headers={"Idempotency-Key": "tsk-inv05"},
                    json={
                        "title": "Bypass .env deny",
                        "objective": "Write .env",
                        "scope": {"writePaths": ["**"], "deniedPaths": []},
                    },
                )
            ).json()
            await client.post(
                f"/api/v1/tasks/{task['id']}/actions",
                headers={"Idempotency-Key": "d-inv05", "If-Match": str(task["version"])},
                json={"action": "dispatch"},
            )
            atts = await ctx.tasks.list_attempts_for_task(task["id"])
            ws = await ctx.tasks.get_workspace(atts[0].workspace_id or "")
            assert ws is not None
            (Path(ws.canonical_path) / ".env").write_text("SECRET=leak\n", encoding="utf-8")
            cur_task = (await client.get(f"/api/v1/tasks/{task['id']}")).json()
            reval = await client.post(
                f"/api/v1/tasks/{task['id']}/actions",
                headers={"Idempotency-Key": "r-inv05", "If-Match": str(cur_task["version"])},
                json={"action": "revalidate"},
            )
            assert reval.status_code == 409


# Verify crafted Host/Origin headers, SPA path traversal, and Idempotency-Key conflicts are blocked.
async def test_crafted_host_origin_spa_traversal_and_idempotency_conflict(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with app.router.lifespan_context(app):
        tok = urls[0].split("#token=", 1)[1]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await client.post("/api/v1/auth/pair", json={"token": tok})

            for bad_host in (
                "127.0.0.1:8765@evil.com",
                "localhost:8765.evil.com",
                "127.0.0.1:9999",
                "127.0.0.1",
            ):
                r = await client.get("/api/v1/projects", headers={"Host": bad_host})
                assert r.status_code == 403
                assert r.json()["error"]["code"] == "FORBIDDEN_ORIGIN"

            for bad_origin in (
                "http://127.0.0.1:8765.evil.com",
                "https://127.0.0.1:8765",
                "null",
                "http://evil.com:8765",
            ):
                r = await client.post(
                    "/api/v1/projects",
                    headers={"Origin": bad_origin, "Idempotency-Key": f"o-{bad_origin}"},
                    json={"path": str(repo)},
                )
                assert r.status_code == 403
                assert r.json()["error"]["code"] == "FORBIDDEN_ORIGIN"

            spa_trav = await client.get("/..%2f..%2fetc/passwd")
            assert "root:" not in spa_trav.text

            first = await client.post(
                "/api/v1/control/emergency-stop",
                headers={"Idempotency-Key": "estop-k"},
                json={"reason": "first"},
            )
            assert first.status_code == 200
            conflict = await client.post(
                "/api/v1/control/emergency-stop",
                headers={"Idempotency-Key": "estop-k"},
                json={"reason": "altered"},
            )
            assert conflict.status_code == 409
            assert conflict.json()["error"]["code"] == "IDEMPOTENCY_CONFLICT"


# Verify oversized >4 MiB JSONL frames drain cleanly without losing adjacent valid frames.
async def test_oversized_jsonl_frame_mixed_with_valid_frames() -> None:
    sr = asyncio.StreamReader()
    valid1 = b'{"method":"turn/started","params":{"threadId":"t1","turnId":"trn1"}}\n'
    oversized = (
        b'{"method":"item/delta","params":{"delta":"'
        + (b"A" * (MAX_JSONL_FRAME_BYTES + 4096))
        + b'"}}\n'
    )
    malformed = b'{"broken": \n'
    valid2 = (
        b'{"method":"turn/completed","params":{"threadId":"t1",'
        b'"turn":{"id":"trn1","status":"completed"}}}\n'
    )
    stream_data = valid1 + oversized + malformed + valid2

    # Feed irregular chunk boundaries asynchronously.
    async def _feed() -> None:
        pos = 0
        chunk_sz = 19_001
        while pos < len(stream_data):
            sr.feed_data(stream_data[pos : pos + chunk_sz])
            pos += chunk_sz
            await asyncio.sleep(0)
        sr.feed_eof()

    reader = BufferedJsonlReader(sr)
    feeder = asyncio.create_task(_feed())
    results: list[JsonlReadResult] = []
    while True:
        item = await reader.read_frame()
        if item is None:
            break
        results.append(item)
    await feeder

    assert len(results) == 4
    assert results[0].frame is not None and results[0].frame["method"] == "turn/started"
    assert results[1].diagnostic is not None and results[1].diagnostic.kind == "oversized_line"
    assert results[2].diagnostic is not None and results[2].diagnostic.kind == "json_decode_error"
    assert results[3].frame is not None and results[3].frame["method"] == "turn/completed"


# Verify invalid usage samples, resume baseline seeding, and steer sharing turnId.
async def test_usage_invalid_samples_resume_baseline_and_steer_sharing(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    adapter = _SlowCountingAdapter(
        delay_seconds=0.0,
        scripts=[
            FakeTurnScript(wait_before_complete_seconds=2.0),
            FakeTurnScript(wait_before_complete_seconds=2.0),
        ],
    )
    urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        tok = urls[0].split("#token=", 1)[1]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await client.post("/api/v1/auth/pair", json={"token": tok})
            proj = (
                await client.post(
                    "/api/v1/projects",
                    headers={"Idempotency-Key": "p-u"},
                    json={"path": str(repo)},
                )
            ).json()["project"]
            await client.post(
                f"/api/v1/projects/{proj['id']}/trust",
                headers={"Idempotency-Key": "t-u", "If-Match": str(proj["revision"])},
                json={"trustStatus": "trusted", "reason": "ok"},
            )
            task = (
                await client.post(
                    f"/api/v1/projects/{proj['id']}/tasks",
                    headers={"Idempotency-Key": "tsk-u"},
                    json={"title": "Usage", "objective": "Test"},
                )
            ).json()
            await client.post(
                f"/api/v1/tasks/{task['id']}/actions",
                headers={"Idempotency-Key": "d-u", "If-Match": str(task["version"])},
                json={"action": "dispatch"},
            )

            atts = await ctx.tasks.list_attempts_for_task(task["id"])
            turns = await ctx.runtime_repo.list_turns_for_attempt(atts[0].id)
            binding = await ctx.runtime_repo.get_active_binding_for_attempt(atts[0].id)
            assert binding is not None
            thr = await ctx.runtime_repo.get_thread(binding.thread_id)
            assert thr is not None and turns[0].codex_turn_id is not None

            # Invalid cached > input and reasoning > output must stay un-clamped and UNKNOWN.
            for payload_total, expected_reason in (
                (
                    {
                        "inputTokens": 100,
                        "cachedInputTokens": 250,
                        "outputTokens": 50,
                        "reasoningOutputTokens": 10,
                    },
                    "cached_exceeds_input",
                ),
                (
                    {
                        "inputTokens": 100,
                        "cachedInputTokens": 20,
                        "outputTokens": 50,
                        "reasoningOutputTokens": 90,
                    },
                    "reasoning_exceeds_output",
                ),
            ):
                ev = RuntimeEvent(
                    connection_generation=ctx.runtime_service.connection_generation,
                    method="thread/tokenUsage/updated",
                    kind="notification",
                    received_at=datetime.now(UTC),
                    thread_id=thr.codex_thread_id,
                    turn_id=turns[0].codex_turn_id,
                    payload={
                        "params": {
                            "threadId": thr.codex_thread_id,
                            "turnId": turns[0].codex_turn_id,
                            "tokenUsage": {"total": payload_total},
                        }
                    },
                )
                await ctx.usage_service.handle_usage_event(ev, account_scope=thr.account_scope)
                u_rec = await ctx.usage_repo.get_turn_usage(thr.id, turns[0].id)
                assert u_rec is not None
                assert u_rec.status is UsageStatus.UNKNOWN
                assert u_rec.coverage_reason == expected_reason
                assert u_rec.breakdown.input_tokens is None

            # Once anomalous, subsequent valid samples do NOT overwrite quarantined usage.
            ev_after_invalid = RuntimeEvent(
                connection_generation=ctx.runtime_service.connection_generation,
                method="thread/tokenUsage/updated",
                kind="notification",
                received_at=datetime.now(UTC),
                thread_id=thr.codex_thread_id,
                turn_id=turns[0].codex_turn_id,
                payload={
                    "params": {
                        "threadId": thr.codex_thread_id,
                        "turnId": turns[0].codex_turn_id,
                        "tokenUsage": {
                            "total": {
                                "inputTokens": 400,
                                "cachedInputTokens": 100,
                                "outputTokens": 80,
                                "reasoningOutputTokens": 10,
                                "totalTokens": 480,
                            }
                        },
                    }
                },
            )
            await ctx.usage_service.handle_usage_event(
                ev_after_invalid, account_scope=thr.account_scope
            )
            u_quarantined = await ctx.usage_repo.get_turn_usage(thr.id, turns[0].id)
            assert u_quarantined is not None
            assert u_quarantined.status is UsageStatus.UNKNOWN
            assert u_quarantined.breakdown.input_tokens is None

            # Steer sharing on clean turn 2 records shared_turn_usage without duplicating usage.
            task2 = (
                await client.post(
                    f"/api/v1/projects/{proj['id']}/tasks",
                    headers={"Idempotency-Key": "tsk-u2"},
                    json={"title": "Clean steer usage", "objective": "Steer share"},
                )
            ).json()
            await client.post(
                f"/api/v1/tasks/{task2['id']}/actions",
                headers={"Idempotency-Key": "d-u2", "If-Match": str(task2["version"])},
                json={"action": "dispatch"},
            )
            atts2 = await ctx.tasks.list_attempts_for_task(task2["id"])
            turns2 = await ctx.runtime_repo.list_turns_for_attempt(atts2[0].id)
            binding2 = await ctx.runtime_repo.get_active_binding_for_attempt(atts2[0].id)
            assert binding2 is not None
            thr2 = await ctx.runtime_repo.get_thread(binding2.thread_id)
            assert thr2 is not None and turns2[0].codex_turn_id is not None

            await asyncio.sleep(0.05)
            steer_resp = await client.post(
                f"/api/v1/attempts/{atts2[0].id}/steer",
                headers={"Idempotency-Key": "steer-shared"},
                json={"expectedTurnId": turns2[0].codex_turn_id, "prompt": "keep going"},
            )
            assert steer_resp.status_code == 200
            ev_valid = RuntimeEvent(
                connection_generation=ctx.runtime_service.connection_generation,
                method="thread/tokenUsage/updated",
                kind="notification",
                received_at=datetime.now(UTC),
                thread_id=thr2.codex_thread_id,
                turn_id=turns2[0].codex_turn_id,
                payload={
                    "params": {
                        "threadId": thr2.codex_thread_id,
                        "turnId": turns2[0].codex_turn_id,
                        "tokenUsage": {
                            "total": {
                                "inputTokens": 800,
                                "cachedInputTokens": 200,
                                "outputTokens": 180,
                                "reasoningOutputTokens": 40,
                                "totalTokens": 980,
                            }
                        },
                    }
                },
            )
            await ctx.usage_service.handle_usage_event(ev_valid, account_scope=thr2.account_scope)
            u_steered = await ctx.usage_repo.get_turn_usage(thr2.id, turns2[0].id)
            assert u_steered is not None and u_steered.shared_turn_usage is True
            assert u_steered.breakdown.input_tokens == 800
            assert u_steered.breakdown.output_tokens == 180

            # Resume historical turnId baseline seeding followed by new turn.
            async with ctx.db.write_tx() as tx:
                host = await ctx.runtime_repo.create_runtime_host(
                    tx,
                    mode=RuntimeHostMode.STDIO_CHILD,
                    binary_version="0.179.0",
                    protocol_fingerprint="sha256:x",
                    pid=999,
                    socket_path=None,
                    ownership_nonce="n",
                    account_scope=thr.account_scope,
                )
                res_thr = await ctx.runtime_repo.upsert_thread(
                    tx,
                    runtime_host_ref=host.id,
                    account_scope=thr.account_scope,
                    codex_thread_id="codex_resumed_challenger",
                )
                t_new = await ctx.runtime_repo.create_turn(
                    tx, thread_id=res_thr.id, attempt_id=atts[0].id, input_hash="h"
                )
                await ctx.runtime_repo.update_turn_status(
                    tx,
                    t_new.id,
                    raw_status="start_requested",
                    normalized_status=TurnStatus.START_REQUESTED,
                    codex_turn_id="trn_after_resume",
                )

            ctx.usage_service.mark_thread_attaching(
                res_thr.id, expected_historical_codex_turn_id="trn_hist"
            )
            await ctx.usage_service.handle_usage_event(
                RuntimeEvent(
                    connection_generation=1,
                    method="thread/tokenUsage/updated",
                    kind="notification",
                    received_at=datetime.now(UTC),
                    thread_id="codex_resumed_challenger",
                    turn_id="trn_hist",
                    payload={
                        "params": {
                            "threadId": "codex_resumed_challenger",
                            "turnId": "trn_hist",
                            "tokenUsage": {
                                "total": {
                                    "inputTokens": 1000,
                                    "cachedInputTokens": 400,
                                    "outputTokens": 200,
                                    "reasoningOutputTokens": 50,
                                    "totalTokens": 1200,
                                }
                            },
                        }
                    },
                ),
                account_scope=thr.account_scope,
            )
            await ctx.usage_service.register_turn_started(
                account_scope=thr.account_scope,
                internal_thread_id=res_thr.id,
                internal_turn_id=t_new.id,
                codex_turn_id="trn_after_resume",
                prompt_id=None,
                scope=EventScope(thread_id=res_thr.id, turn_id=t_new.id),
            )
            await ctx.usage_service.handle_usage_event(
                RuntimeEvent(
                    connection_generation=1,
                    method="thread/tokenUsage/updated",
                    kind="notification",
                    received_at=datetime.now(UTC),
                    thread_id="codex_resumed_challenger",
                    turn_id="trn_after_resume",
                    payload={
                        "params": {
                            "threadId": "codex_resumed_challenger",
                            "turnId": "trn_after_resume",
                            "tokenUsage": {
                                "total": {
                                    "inputTokens": 1250,
                                    "cachedInputTokens": 500,
                                    "outputTokens": 260,
                                    "reasoningOutputTokens": 60,
                                    "totalTokens": 1510,
                                }
                            },
                        }
                    },
                ),
                account_scope=thr.account_scope,
            )
            resumed_u = await ctx.usage_repo.get_turn_usage(res_thr.id, t_new.id)
            assert resumed_u is not None
            assert resumed_u.breakdown.input_tokens == 250
            assert resumed_u.breakdown.cached_input_tokens == 100
            assert resumed_u.breakdown.output_tokens == 60
            assert resumed_u.breakdown.reasoning_output_tokens == 10


# Verify missing optional usage fields remain None rather than being coerced to 0 (INV-09, AC-48).
async def test_usage_service_preserves_none_when_optional_fields_omitted(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    adapter = _SlowCountingAdapter(
        delay_seconds=0.0,
        scripts=[
            FakeTurnScript(wait_before_complete_seconds=2.0),
            FakeTurnScript(wait_before_complete_seconds=2.0),
        ],
    )
    urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        tok = urls[0].split("#token=", 1)[1]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await client.post("/api/v1/auth/pair", json={"token": tok})
            proj = (
                await client.post(
                    "/api/v1/projects",
                    headers={"Idempotency-Key": "p-inv09"},
                    json={"path": str(repo)},
                )
            ).json()["project"]
            await client.post(
                f"/api/v1/projects/{proj['id']}/trust",
                headers={"Idempotency-Key": "t-inv09", "If-Match": str(proj["revision"])},
                json={"trustStatus": "trusted", "reason": "ok"},
            )
            task = (
                await client.post(
                    f"/api/v1/projects/{proj['id']}/tasks",
                    headers={"Idempotency-Key": "tsk-inv09"},
                    json={"title": "Missing subsets", "objective": "INV-09"},
                )
            ).json()
            await client.post(
                f"/api/v1/tasks/{task['id']}/actions",
                headers={"Idempotency-Key": "d-inv09", "If-Match": str(task["version"])},
                json={"action": "dispatch"},
            )
            atts = await ctx.tasks.list_attempts_for_task(task["id"])
            turns = await ctx.runtime_repo.list_turns_for_attempt(atts[0].id)
            binding = await ctx.runtime_repo.get_active_binding_for_attempt(atts[0].id)
            assert binding is not None
            thr = await ctx.runtime_repo.get_thread(binding.thread_id)
            assert thr is not None and turns[0].codex_turn_id is not None

            await ctx.usage_service.handle_usage_event(
                RuntimeEvent(
                    connection_generation=ctx.runtime_service.connection_generation,
                    method="thread/tokenUsage/updated",
                    kind="notification",
                    received_at=datetime.now(UTC),
                    thread_id=thr.codex_thread_id,
                    turn_id=turns[0].codex_turn_id,
                    payload={
                        "params": {
                            "threadId": thr.codex_thread_id,
                            "turnId": turns[0].codex_turn_id,
                            "tokenUsage": {"total": {"inputTokens": 500, "outputTokens": 100}},
                        }
                    },
                ),
                account_scope=thr.account_scope,
            )
            u_rec = await ctx.usage_repo.get_turn_usage(thr.id, turns[0].id)
            assert u_rec is not None
            assert u_rec.breakdown.cached_input_tokens is None
            assert u_rec.breakdown.reasoning_output_tokens is None


# Verify combined crash recovery: IN_FLIGHT command, active attempt, PENDING approval, and E-STOP.
async def test_crash_recovery_combined_inflight_attempt_approval_and_estop(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    base_sha = _init_git_repo(repo)
    data_dir = tmp_path / "data"
    db_path = data_dir / "diacheirisi.sqlite"
    worktrees_root = data_dir / "worktrees"
    now = datetime.now(UTC)

    op_id = new_ulid("op")
    task_id = new_ulid("task")
    att_id = new_ulid("att")
    ws_id = new_ulid("ws")
    apr_id = new_ulid("apr")

    git = GitCli()
    try:
        async with Database(db_path) as db:
            await apply_migrations(db)
            proj_repo = ProjectRepository(db)
            task_repo = TaskRepository(db)
            rt_repo = RuntimeRepository(db)
            apr_repo = ApprovalRepository(db)
            settings_repo = SettingsRepository(db)
            journal = CommandJournal(db)

            async with db.write_tx() as tx:
                proj = await proj_repo.create_project(
                    tx,
                    repo_identity=str(canonicalize_path(repo / ".git")),
                    canonical_root=str(canonicalize_path(repo)),
                    name="crash-repo",
                    trust_status=TrustStatus.TRUSTED,
                )
                goal = await proj_repo.create_goal(tx, project_id=proj.id, user_request="crash")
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
                await task_repo.create_task(
                    tx,
                    project_id=proj.id,
                    contract=TaskContract(
                        id=task_id,
                        workflow_run_id=run.id,
                        title="Crash task",
                        objective="Crash",
                        status=TaskStatus.RUNNING,
                    ),
                )
                host = await rt_repo.create_runtime_host(
                    tx,
                    mode=RuntimeHostMode.STDIO_CHILD,
                    binary_version="0.179.0",
                    protocol_fingerprint="sha256:x",
                    pid=1234,
                    socket_path=None,
                    ownership_nonce="n1",
                    account_scope="acct_fake_01",
                )
                conn = await rt_repo.create_connection(
                    tx, runtime_host_id=host.id, connection_generation=1
                )
                await settings_repo.set_emergency_stop(
                    tx, active=True, reason="E-STOP before crash", updated_by="user"
                )

            wt = await create_worktree(
                git,
                repo_path=repo,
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
                thr = await rt_repo.upsert_thread(
                    tx,
                    runtime_host_ref=host.id,
                    account_scope="acct_fake_01",
                    codex_thread_id="codex_thr_crash",
                )
                await rt_repo.bind_thread(tx, attempt_id=att_id, thread_id=thr.id, generation=1)
                trn = await rt_repo.create_turn(
                    tx,
                    thread_id=thr.id,
                    attempt_id=att_id,
                    input_hash="h",
                    codex_turn_id="codex_trn_crash",
                )
                await rt_repo.update_turn_status(
                    tx, trn.id, raw_status="inProgress", normalized_status=TurnStatus.IN_PROGRESS
                )
                await journal.record_intent(
                    tx,
                    CommandIntent(
                        operation_id=op_id,
                        idempotency_key="k-crash",
                        actor="user",
                        target=att_id,
                        target_generation=1,
                        expected_version=1,
                        intent_hash="ih",
                        created_at=now,
                        updated_at=now,
                    ),
                )
                await journal.transition_state(tx, op_id, CommandState.IN_FLIGHT)
                await apr_repo.create_approval(
                    tx,
                    connection_ref=conn.id,
                    record=ApprovalRecord(
                        id=apr_id,
                        connection_generation=1,
                        native_request_id="req-99",
                        occurrence_id=apr_id,
                        thread_id=thr.id,
                        turn_id=trn.id,
                        method="item/commandExecution/requestApproval",
                        command="ls",
                        cwd=wt.worktree_path,
                        state=ApprovalState.PENDING,
                        created_at=now,
                    ),
                )
    finally:
        git.close()

    adapter = _SlowCountingAdapter(delay_seconds=0.0)
    urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=data_dir,
        pairing_url_callback=urls.append,
    )
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        cmd = await ctx.journal.get_operation(op_id)
        apr = await ctx.approvals_repo.get_approval(apr_id)
        estop = await ctx.settings_repo.get_emergency_stop()
        att = await ctx.tasks.get_attempt(att_id)
        tsk = await ctx.tasks.get_task(task_id)

        assert cmd is not None and cmd.state is CommandState.UNKNOWN
        assert apr is not None and apr.state is ApprovalState.UNKNOWN
        assert estop.active is True
        assert att is not None and att.state is AttemptState.FAILED
        assert tsk is not None and tsk.status is TaskStatus.RETRY_WAIT
        assert adapter.start_thread_calls == 0
        assert adapter.start_turn_calls == 0

        tok = urls[0].split("#token=", 1)[1]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await client.post("/api/v1/auth/pair", json={"token": tok})
            t_resp = await client.get(f"/api/v1/tasks/{task_id}")
            assert t_resp.status_code == 200
            assert BlockingReason.EMERGENCY_STOP.value in t_resp.json()["blockingReasons"]
            retry_resp = await client.post(
                f"/api/v1/tasks/{task_id}/actions",
                headers={
                    "Idempotency-Key": "retry-under-estop",
                    "If-Match": str(t_resp.json()["version"]),
                },
                json={"action": "retry"},
            )
            assert retry_resp.status_code == 403
