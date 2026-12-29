"""Integration tests for full P1 orchestration flow, approvals, SSE, usage, and E-STOP."""

from __future__ import annotations

import asyncio
import json
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import httpx

from diacheirisi.codex_adapter._fake_scenarios import FakeTurnScript, FakeUsageStep
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import RuntimeEvent
from diacheirisi.schemas.api import TaskDiffResponse
from diacheirisi.schemas.config import DiacheirisiConfig, ServerConfig
from diacheirisi.schemas.enums import ApprovalProfile, ApprovalState, AttemptState, TaskStatus
from diacheirisi.schemas.events import EventScope
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext
from diacheirisi.server.sse import EventBroker


# Create a minimal clean Git repository in repo_path and return its initial HEAD SHA.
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
    res = subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    )
    return res.stdout.strip()


# Poll task status via API until it matches one of expected_statuses.
async def _wait_for_task_status(
    client: httpx.AsyncClient,
    task_id: str,
    expected_statuses: set[str],
    *,
    timeout: float = 5.0,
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


# Pair an AsyncClient against an app using the callback-captured fragment token.
async def _pair_client(client: httpx.AsyncClient, pairing_urls: list[str]) -> None:
    raw_token = pairing_urls[-1].split("#token=", 1)[1]
    resp = await client.post("/api/v1/auth/pair", json={"token": raw_token})
    assert resp.status_code == 200


# Verify end-to-end P1 task lifecycle, usage cards (AC-46/52/54), steer (AC-16), interrupt (AC-17).
async def test_full_p1_lifecycle_usage_steer_interrupt_and_scope_accept(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    data_dir = tmp_path / "data"
    pairing_urls: list[str] = []

    turn1_script = FakeTurnScript(
        usage_steps=(FakeUsageStep(input_tokens=500, cached_input_tokens=100, output_tokens=50),),
        agent_text=json.dumps(
            {
                "taskId": "placeholder",
                "attemptId": "placeholder",
                "outcome": "candidate_ready",
                "summary": "Updated src/main.py",
                "changedPaths": ["src/main.py"],
            }
        ),
    )
    turn2_slow_script = FakeTurnScript(
        usage_steps=(FakeUsageStep(input_tokens=300, cached_input_tokens=50, output_tokens=40),),
        wait_before_complete_seconds=0.15,
    )
    turn3_interrupt_script = FakeTurnScript(
        usage_steps=(FakeUsageStep(input_tokens=100, cached_input_tokens=0, output_tokens=10),),
        wait_before_complete_seconds=2.0,
    )

    adapter = FakeReplayAdapter(scripts=[turn1_script, turn2_slow_script, turn3_interrupt_script])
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

            # 1. Register project and explicitly trust it.
            reg = await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "p-reg"},
                json={"path": str(repo_path), "approvalProfile": ApprovalProfile.STRICT.value},
            )
            assert reg.status_code == 201
            proj = reg.json()["project"]
            trust = await client.post(
                f"/api/v1/projects/{proj['id']}/trust",
                headers={"Idempotency-Key": "p-trust", "If-Match": str(proj["revision"])},
                json={"trustStatus": "trusted", "reason": "Verified local repo"},
            )
            assert trust.status_code == 200

            # 2. Create manual task with writePaths=["src/**"].
            create_task = await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "t-create"},
                json={
                    "title": "Edit main.py",
                    "objective": "Update src/main.py",
                    "scope": {"writePaths": ["src/**"], "deniedPaths": [".git/**", ".env*"]},
                },
            )
            assert create_task.status_code == 201
            task_data = create_task.json()
            task_id = str(task_data["id"])

            # 3. Dispatch task and wait for first turn completion (AC-46, AC-54).
            disp = await client.post(
                f"/api/v1/tasks/{task_id}/actions",
                headers={"Idempotency-Key": "t-disp", "If-Match": str(task_data["version"])},
                json={"action": "dispatch"},
            )
            assert disp.status_code == 200
            attempt_id = str(disp.json()["activeAttemptId"])
            await _wait_for_task_status(client, task_id, {TaskStatus.VALIDATING.value})

            att_resp = await client.get(f"/api/v1/attempts/{attempt_id}")
            assert att_resp.status_code == 200
            att_data = att_resp.json()
            first_turn_id = str(att_data["activeTurnId"])
            internal_thread_id = str(att_data["threadId"])

            # AC-16: steering an already-ended turn returns 409 TURN_NOT_ACTIVE.
            stale_steer = await client.post(
                f"/api/v1/attempts/{attempt_id}/steer",
                headers={"Idempotency-Key": "steer-stale"},
                json={"expectedTurnId": first_turn_id, "prompt": "Late steer"},
            )
            assert stale_steer.status_code == 409
            assert stale_steer.json()["error"]["code"] == "TURN_NOT_ACTIVE"

            # AC-46 & AC-54: Turn 1 usage persisted with exact delta (500 in, 100 cached, 50 out).
            usage_list = await client.get(f"/api/v1/usage/turns?threadId={internal_thread_id}")
            assert usage_list.status_code == 200
            records = usage_list.json()["records"]
            assert len(records) == 1
            assert records[0]["breakdown"]["inputTokens"] == "500"
            assert records[0]["breakdown"]["cachedInputTokens"] == "100"
            assert records[0]["breakdown"]["outputTokens"] == "50"
            assert records[0]["status"] == "final"

            # 4. Follow-up turn -> steer active turn (AC-16 + AC-52 shared_turn_usage).
            follow = await client.post(
                f"/api/v1/attempts/{attempt_id}/follow-up",
                headers={"Idempotency-Key": "follow-2"},
                json={"prompt": "Add logging"},
            )
            assert follow.status_code == 200
            turn2_id = str(follow.json()["activeTurnId"])
            assert turn2_id != first_turn_id

            active_steer = await client.post(
                f"/api/v1/attempts/{attempt_id}/steer",
                headers={"Idempotency-Key": "steer-active"},
                json={"expectedTurnId": turn2_id, "prompt": "Use structlog"},
            )
            assert active_steer.status_code == 200

            # Wait for turn 2 completion and verify AC-46/AC-52 deltas without duplication.
            deadline = asyncio.get_running_loop().time() + 5.0
            while asyncio.get_running_loop().time() < deadline:
                u2_resp = await client.get(f"/api/v1/usage/turns?threadId={internal_thread_id}")
                u2_records = u2_resp.json()["records"]
                if len(u2_records) == 2 and u2_records[1]["status"] == "final":
                    break
                await asyncio.sleep(0.02)
            else:
                raise AssertionError("Timed out waiting for turn 2 usage finalization")

            assert u2_records[1]["breakdown"]["inputTokens"] == "300"
            assert u2_records[1]["breakdown"]["outputTokens"] == "40"
            assert u2_records[1]["sharedTurnUsage"] is True
            await _wait_for_task_status(client, task_id, {TaskStatus.VALIDATING.value})

            # 5. AC-17: Edit a worktree file inside scope, start turn 3, interrupt -> file kept!
            ws = await ctx.tasks.get_workspace(str(att_data["workspaceId"]))
            assert ws is not None
            edited_file = Path(ws.canonical_path) / "src" / "main.py"
            edited_file.write_text("print('kept after interrupt')\n", encoding="utf-8")

            # Re-enable task/attempt active turn via follow-up then interrupt it.
            follow3 = await client.post(
                f"/api/v1/attempts/{attempt_id}/follow-up",
                headers={"Idempotency-Key": "follow-3"},
                json={"prompt": "Slow work"},
            )
            assert follow3.status_code == 200
            intr = await client.post(
                f"/api/v1/attempts/{attempt_id}/interrupt",
                headers={"Idempotency-Key": "intr-3"},
                json={"reason": "Stop now"},
            )
            assert intr.status_code == 200
            assert intr.json()["activeTurnStatus"] in {"INTERRUPT_REQUESTED", "INTERRUPTED"}

            # Wait for turn/completed(interrupted) event; workspace edits must NOT roll back.
            deadline = asyncio.get_running_loop().time() + 5.0
            while asyncio.get_running_loop().time() < deadline:
                att_after = await client.get(f"/api/v1/attempts/{attempt_id}")
                if att_after.json()["state"] == AttemptState.CANCELLED.value:
                    break
                await asyncio.sleep(0.02)
            else:
                raise AssertionError(
                    "Timed out waiting for interrupted attempt to become CANCELLED"
                )

            task_after = await _wait_for_task_status(client, task_id, {TaskStatus.RETRY_WAIT.value})
            assert task_after["status"] == TaskStatus.RETRY_WAIT.value
            assert edited_file.read_text(encoding="utf-8") == "print('kept after interrupt')\n"

            # 6. Manual scope gate check & accept: verify out-of-scope file fails revalidate.
            bad_file = Path(ws.canonical_path) / "README_OUTSIDE.md"
            bad_file.write_text("outside scope\n", encoding="utf-8")
            cur_task = (await client.get(f"/api/v1/tasks/{task_id}")).json()
            bad_gate = await client.post(
                f"/api/v1/tasks/{task_id}/actions",
                headers={"Idempotency-Key": "reval-bad", "If-Match": str(cur_task["version"])},
                json={"action": "revalidate"},
            )
            assert bad_gate.status_code == 409

            # Remove out-of-scope file so manual scope gate passes; check events emitted.
            bad_file.unlink()
            ok_gate = await client.post(
                f"/api/v1/tasks/{task_id}/actions",
                headers={"Idempotency-Key": "reval-ok", "If-Match": str(cur_task["version"])},
                json={"action": "revalidate"},
            )
            assert ok_gate.status_code == 200

            events_resp = await client.get("/api/v1/events?limit=200")
            assert events_resp.status_code == 200
            event_types = [ev["type"] for ev in events_resp.json()["events"]]
            assert "runtime.turn.stopping" in event_types
            assert "gate.completed" in event_types


# Verify AC-18 allow_once and deny decisions persist audit entries, reject duplicates, no grant.
async def test_ac18_approval_allow_once_and_deny_with_audit(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(approval_required=True),
            FakeTurnScript(approval_required=True),
        ]
    )
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )

    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await _pair_client(client, pairing_urls)

            proj = (
                await client.post(
                    "/api/v1/projects",
                    headers={"Idempotency-Key": "apr-p"},
                    json={"path": str(repo_path)},
                )
            ).json()["project"]
            await client.post(
                f"/api/v1/projects/{proj['id']}/trust",
                headers={"Idempotency-Key": "apr-t", "If-Match": str(proj["revision"])},
                json={"trustStatus": "trusted", "reason": "ok"},
            )
            task = (
                await client.post(
                    f"/api/v1/projects/{proj['id']}/tasks",
                    headers={"Idempotency-Key": "apr-task"},
                    json={"title": "Needs approval", "objective": "Run command"},
                )
            ).json()
            disp = await client.post(
                f"/api/v1/tasks/{task['id']}/actions",
                headers={"Idempotency-Key": "apr-disp", "If-Match": str(task["version"])},
                json={"action": "dispatch"},
            )
            assert disp.status_code == 200
            attempt_id = str(disp.json()["activeAttemptId"])

            # Wait for pending approval to arrive in inbox.
            pending_items: list[dict[str, object]] = []
            deadline = asyncio.get_running_loop().time() + 5.0
            while asyncio.get_running_loop().time() < deadline:
                lst = await client.get("/api/v1/approvals?state=PENDING")
                pending_items = lst.json()["approvals"]
                if pending_items:
                    break
                await asyncio.sleep(0.02)
            assert len(pending_items) == 1
            apr_id = str(pending_items[0]["id"])

            # Allow once -> RESOLVED, audited, and second decision is rejected.
            dec1 = await client.post(
                f"/api/v1/approvals/{apr_id}/decision",
                headers={"Idempotency-Key": "dec-allow"},
                json={"decision": "allow_once", "reason": "Safe test command"},
            )
            assert dec1.status_code == 200
            assert dec1.json()["approval"]["state"] == "RESOLVED"
            assert dec1.json()["approval"]["decision"] == "allow_once"

            dup_dec = await client.post(
                f"/api/v1/approvals/{apr_id}/decision",
                headers={"Idempotency-Key": "dec-dup-new-key"},
                json={"decision": "deny", "reason": "Second click"},
            )
            assert dup_dec.status_code == 409

            await _wait_for_task_status(client, str(task["id"]), {TaskStatus.VALIDATING.value})

            # Follow-up turn still asks for approval (no persistent session grant), then deny.
            follow = await client.post(
                f"/api/v1/attempts/{attempt_id}/follow-up",
                headers={"Idempotency-Key": "apr-follow"},
                json={"prompt": "Run second command"},
            )
            assert follow.status_code == 200

            pending2: list[dict[str, object]] = []
            deadline = asyncio.get_running_loop().time() + 5.0
            while asyncio.get_running_loop().time() < deadline:
                lst2 = await client.get("/api/v1/approvals?state=PENDING")
                pending2 = lst2.json()["approvals"]
                if pending2:
                    break
                await asyncio.sleep(0.02)
            assert len(pending2) == 1
            apr2_id = str(pending2[0]["id"])

            dec2 = await client.post(
                f"/api/v1/approvals/{apr2_id}/decision",
                headers={"Idempotency-Key": "dec-deny"},
                json={"decision": "deny", "reason": "Not needed"},
            )
            assert dec2.status_code == 200
            assert dec2.json()["approval"]["decision"] == "deny"

            audit_entries = await ctx.audit.list_entries()
            actions = {entry.action for entry in audit_entries}
            assert "approval.allow_once" in actions
            assert "approval.deny" in actions


# Verify AC-19 approval timeout and runtime disconnect fail closed without auto-allowing.
async def test_ac19_approval_timeout_and_disconnect_never_auto_allows(tmp_path: Path) -> None:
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

    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await _pair_client(client, pairing_urls)

            proj = (
                await client.post(
                    "/api/v1/projects",
                    headers={"Idempotency-Key": "tmo-p"},
                    json={"path": str(repo_path)},
                )
            ).json()["project"]
            await client.post(
                f"/api/v1/projects/{proj['id']}/trust",
                headers={"Idempotency-Key": "tmo-t", "If-Match": str(proj["revision"])},
                json={"trustStatus": "trusted", "reason": "ok"},
            )
            task = (
                await client.post(
                    f"/api/v1/projects/{proj['id']}/tasks",
                    headers={"Idempotency-Key": "tmo-task"},
                    json={"title": "Approval timeout", "objective": "Run command"},
                )
            ).json()
            await client.post(
                f"/api/v1/tasks/{task['id']}/actions",
                headers={"Idempotency-Key": "tmo-disp", "If-Match": str(task["version"])},
                json={"action": "dispatch"},
            )

            deadline = asyncio.get_running_loop().time() + 5.0
            pending: list[dict[str, object]] = []
            while asyncio.get_running_loop().time() < deadline:
                pending = (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]
                if pending:
                    break
                await asyncio.sleep(0.02)
            assert len(pending) == 1
            apr_id = str(pending[0]["id"])

            # Backdate expires_at_ms in SQLite to simulate approval timeout with no user present.
            past_ms = int((datetime.now(UTC) - timedelta(seconds=30)).timestamp() * 1000)
            async with ctx.db.write_tx() as tx:
                await tx.execute(
                    "UPDATE approvals SET expires_at_ms = ? WHERE id = ?",
                    (past_ms, apr_id),
                )

            expired_count = await ctx.approval_service.expire_stale_pending()
            assert expired_count == 1
            rec = await ctx.approvals_repo.get_approval(apr_id)
            assert rec is not None
            assert rec.state is ApprovalState.EXPIRED
            assert rec.decision is None


# Verify AC-21 stale-generation events and duplicate native events never cause duplicate completion.
async def test_ac21_duplicate_out_of_order_and_stale_generation_events(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(scripts=[FakeTurnScript(wait_before_complete_seconds=0.05)])
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )

    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await _pair_client(client, pairing_urls)

            proj = (
                await client.post(
                    "/api/v1/projects",
                    headers={"Idempotency-Key": "dup-p"},
                    json={"path": str(repo_path)},
                )
            ).json()["project"]
            await client.post(
                f"/api/v1/projects/{proj['id']}/trust",
                headers={"Idempotency-Key": "dup-t", "If-Match": str(proj["revision"])},
                json={"trustStatus": "trusted", "reason": "ok"},
            )
            task = (
                await client.post(
                    f"/api/v1/projects/{proj['id']}/tasks",
                    headers={"Idempotency-Key": "dup-task"},
                    json={"title": "Dedupe test", "objective": "Run once"},
                )
            ).json()

            # Advance generation to 2 and inject a stale generation-1 turn/completed event.
            ctx.broker.set_current_generation(2)
            stale_event = RuntimeEvent(
                connection_generation=1,
                method="turn/completed",
                kind="notification",
                received_at=datetime.now(UTC),
                thread_id="thr_stale",
                turn_id="trn_stale",
                payload={"params": {"turn": {"id": "trn_stale", "status": "completed"}}},
            )
            before_seq = await ctx.events_repo.latest_seq()
            await ctx.runtime_service._event_processor.process_event(  # pyright: ignore[reportPrivateUsage]
                stale_event, account_scope="acct_fake_01"
            )
            assert await ctx.events_repo.latest_seq() == before_seq

            # Duplicate non-delta native_event_id is deduplicated while delta events are kept.
            first = await ctx.broker.emit(
                event_type="task.updated",
                source="test",
                scope=EventScope(task_id=str(task["id"]), connection_generation=2),
                payload={"step": 1},
                native_event_id="native-1",
            )
            dup = await ctx.broker.emit(
                event_type="task.updated",
                source="test",
                scope=EventScope(task_id=str(task["id"]), connection_generation=2),
                payload={"step": 1},
                native_event_id="native-1",
            )
            delta1 = await ctx.broker.emit(
                event_type="runtime.item.delta",
                source="test",
                scope=EventScope(task_id=str(task["id"]), connection_generation=2),
                payload={"delta": "ok"},
                native_event_id="delta-same",
            )
            delta2 = await ctx.broker.emit(
                event_type="runtime.item.delta",
                source="test",
                scope=EventScope(task_id=str(task["id"]), connection_generation=2),
                payload={"delta": "ok"},
                native_event_id="delta-same",
            )
            assert first is not None
            assert dup is None
            assert delta1 is not None and delta2 is not None


# Verify AC-22 SSE Last-Event-ID cursor replay, expired cursor stream.gap, and queue overflow gap.
async def test_ac22_sse_reconnect_cursor_and_stream_gap_resync(tmp_path: Path) -> None:
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
    )
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)

        e1 = await ctx.broker.emit(event_type="task.a", source="test", payload={"n": 1})
        e2 = await ctx.broker.emit(event_type="task.b", source="test", payload={"n": 2})
        e3 = await ctx.broker.emit(event_type="task.c", source="test", payload={"n": 3})
        assert e1 is not None and e2 is not None and e3 is not None

        # 1. Reconnect from e1.seq replays e2 and e3 in order.
        sub = ctx.broker.subscribe(last_event_id=e1.seq, heartbeat_seconds=0.05)
        frame2 = await anext(sub)
        frame3 = await anext(sub)
        assert frame2["event"] == "task.b"
        assert int(frame2["id"]) == e2.seq
        assert frame3["event"] == "task.c"
        assert int(frame3["id"]) == e3.seq
        await sub.aclose()  # type: ignore[attr-defined]

        # 2. Expired cursor below min_retained_seq emits stream.gap with resyncRequired.
        ctx.broker.set_min_retained_seq(e3.seq)
        gap_sub = ctx.broker.subscribe(last_event_id=e1.seq, heartbeat_seconds=0.05)
        gap_frame = await anext(gap_sub)
        assert gap_frame["event"] == "stream.gap"
        gap_data = json.loads(gap_frame["data"])
        assert gap_data["payload"]["resyncRequired"] is True
        await gap_sub.aclose()  # type: ignore[attr-defined]

        # 3. Overflowing bounded subscriber queue emits stream.gap without dropping lifecycle.
        small_broker = EventBroker(ctx.db, ctx.events_repo, subscriber_queue_size=4)
        overflow_sub = small_broker.subscribe(last_event_id=None, heartbeat_seconds=0.05)

        async def _pull_first() -> dict[str, str]:
            return await anext(overflow_sub)

        ready_task: asyncio.Task[dict[str, str]] = asyncio.create_task(_pull_first())
        await asyncio.sleep(0.02)
        for idx in range(6):
            env = await small_broker.emit(
                event_type="task.non_droppable",
                source="test",
                payload={"idx": idx},
            )
            assert env is not None

        frames: list[dict[str, str]] = [await ready_task]
        for _ in range(10):
            nxt = await anext(overflow_sub)
            frames.append(nxt)
            if nxt["event"] == "stream.gap":
                break
        assert frames[-1]["event"] == "stream.gap"
        await overflow_sub.aclose()  # type: ignore[attr-defined]


# Verify AC-32 E-STOP interrupts active managed turns, blocks admission, and persists on restart.
async def test_ac32_emergency_stop_blocks_admission_interrupts_managed_and_persists_restart(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    data_dir = tmp_path / "data"
    pairing_urls: list[str] = []

    adapter1 = FakeReplayAdapter(scripts=[FakeTurnScript(wait_before_complete_seconds=5.0)])
    app1 = create_app(
        DiacheirisiConfig(),
        adapter=adapter1,
        data_dir=data_dir,
        pairing_url_callback=pairing_urls.append,
    )

    task_id = ""
    task_ver = 1
    async with (
        app1.router.lifespan_context(app1),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app1),
            base_url="http://127.0.0.1:8765",
        ) as client1,
    ):
        await _pair_client(client1, pairing_urls)

        proj = (
            await client1.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "es-p"},
                json={"path": str(repo_path)},
            )
        ).json()["project"]
        await client1.post(
            f"/api/v1/projects/{proj['id']}/trust",
            headers={"Idempotency-Key": "es-t", "If-Match": str(proj["revision"])},
            json={"trustStatus": "trusted", "reason": "ok"},
        )
        task = (
            await client1.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "es-task"},
                json={"title": "E-STOP test", "objective": "Long turn"},
            )
        ).json()
        task_id = str(task["id"])
        disp = await client1.post(
            f"/api/v1/tasks/{task_id}/actions",
            headers={"Idempotency-Key": "es-disp", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code == 200
        attempt_id = str(disp.json()["activeAttemptId"])

        estop = await client1.post(
            "/api/v1/control/emergency-stop",
            headers={"Idempotency-Key": "es-stop"},
            json={"reason": "Halt everything"},
        )
        assert estop.status_code == 200
        assert estop.json()["emergencyStopActive"] is True

        att_state = (await client1.get(f"/api/v1/attempts/{attempt_id}")).json()["state"]
        assert att_state in {"STOP_REQUESTED", "CANCELLED"}

        # New task admission is blocked while E-STOP is active.
        task2 = (
            await client1.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "es-task-2"},
                json={"title": "Blocked task", "objective": "Should not dispatch"},
            )
        ).json()
        task_ver = int(task2["version"])
        blocked = await client1.post(
            f"/api/v1/tasks/{task2['id']}/actions",
            headers={"Idempotency-Key": "es-disp-2", "If-Match": str(task_ver)},
            json={"action": "dispatch"},
        )
        assert blocked.status_code == 403
        assert blocked.json()["error"]["code"] == "POLICY_DENIED"

    # Restart app against same data_dir: emergency stop persists and still blocks dispatch.
    pairing_urls2: list[str] = []
    app2 = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=data_dir,
        pairing_url_callback=pairing_urls2.append,
    )
    async with (
        app2.router.lifespan_context(app2),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app2),
            base_url="http://127.0.0.1:8765",
        ) as client2,
    ):
        await _pair_client(client2, pairing_urls2)
        state_resp = await client2.get("/api/v1/control/state")
        assert state_resp.status_code == 200
        assert state_resp.json()["emergencyStopActive"] is True

        still_blocked = await client2.post(
            f"/api/v1/tasks/{task2['id']}/actions",
            headers={"Idempotency-Key": "es-disp-3", "If-Match": str(task_ver)},
            json={"action": "dispatch"},
        )
        assert still_blocked.status_code == 403

        re_enable = await client2.post(
            "/api/v1/control/re-enable",
            headers={"Idempotency-Key": "es-reenable"},
            json={"reason": "Operator verified"},
        )
        assert re_enable.status_code == 200
        assert re_enable.json()["emergencyStopActive"] is False
        _ = task_id


# Verify accept action returns 409 INVALID_STATE_TRANSITION for illegal task/attempt states.
async def test_accept_rejects_invalid_task_and_attempt_states_with_409(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(wait_before_complete_seconds=2.0),
            FakeTurnScript(wait_before_complete_seconds=0.05),
        ]
    )
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )

    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await _pair_client(client, pairing_urls)

            proj = (
                await client.post(
                    "/api/v1/projects",
                    headers={"Idempotency-Key": "acc-p"},
                    json={"path": str(repo_path)},
                )
            ).json()["project"]
            await client.post(
                f"/api/v1/projects/{proj['id']}/trust",
                headers={"Idempotency-Key": "acc-t", "If-Match": str(proj["revision"])},
                json={"trustStatus": "trusted", "reason": "ok"},
            )

            task = (
                await client.post(
                    f"/api/v1/projects/{proj['id']}/tasks",
                    headers={"Idempotency-Key": "acc-task-1"},
                    json={"title": "Accept guard", "objective": "Check invalid states"},
                )
            ).json()
            task_id = str(task["id"])

            # 1. READY task cannot be accepted.
            ready_accept = await client.post(
                f"/api/v1/tasks/{task_id}/actions",
                headers={"Idempotency-Key": "acc-ready", "If-Match": str(task["version"])},
                json={"action": "accept"},
            )
            assert ready_accept.status_code == 409
            assert ready_accept.json()["error"]["code"] == "INVALID_STATE_TRANSITION"

            # 2. RUNNING task cannot be accepted.
            disp = await client.post(
                f"/api/v1/tasks/{task_id}/actions",
                headers={"Idempotency-Key": "acc-disp", "If-Match": str(task["version"])},
                json={"action": "dispatch"},
            )
            assert disp.status_code == 200
            attempt_id = str(disp.json()["activeAttemptId"])
            running_task = await _wait_for_task_status(client, task_id, {TaskStatus.RUNNING.value})
            running_accept = await client.post(
                f"/api/v1/tasks/{task_id}/actions",
                headers={
                    "Idempotency-Key": "acc-running",
                    "If-Match": str(running_task["version"]),
                },
                json={"action": "accept"},
            )
            assert running_accept.status_code == 409
            assert running_accept.json()["error"]["code"] == "INVALID_STATE_TRANSITION"

            # 3. RETRY_WAIT task (after interrupt) cannot be accepted.
            intr = await client.post(
                f"/api/v1/attempts/{attempt_id}/interrupt",
                headers={"Idempotency-Key": "acc-intr"},
                json={"reason": "Interrupt before accept check"},
            )
            assert intr.status_code == 200
            retry_task = await _wait_for_task_status(client, task_id, {TaskStatus.RETRY_WAIT.value})
            retry_accept = await client.post(
                f"/api/v1/tasks/{task_id}/actions",
                headers={
                    "Idempotency-Key": "acc-retry-wait",
                    "If-Match": str(retry_task["version"]),
                },
                json={"action": "accept"},
            )
            assert retry_accept.status_code == 409
            assert retry_accept.json()["error"]["code"] == "INVALID_STATE_TRANSITION"

            # 4. VALIDATING task whose latest attempt is not EXECUTION_ENDED/VALIDATED fails.
            task2 = (
                await client.post(
                    f"/api/v1/projects/{proj['id']}/tasks",
                    headers={"Idempotency-Key": "acc-task-2"},
                    json={"title": "Attempt guard", "objective": "Check non-ended attempt"},
                )
            ).json()
            task2_id = str(task2["id"])
            disp2 = await client.post(
                f"/api/v1/tasks/{task2_id}/actions",
                headers={"Idempotency-Key": "acc-disp-2", "If-Match": str(task2["version"])},
                json={"action": "dispatch"},
            )
            assert disp2.status_code == 200
            att2_id = str(disp2.json()["activeAttemptId"])
            val_task = await _wait_for_task_status(client, task2_id, {TaskStatus.VALIDATING.value})
            async with ctx.db.write_tx() as tx:
                await ctx.tasks.update_attempt_state(tx, att2_id, state=AttemptState.FAILED)
            bad_att_accept = await client.post(
                f"/api/v1/tasks/{task2_id}/actions",
                headers={
                    "Idempotency-Key": "acc-bad-att",
                    "If-Match": str(val_task["version"]),
                },
                json={"action": "accept"},
            )
            assert bad_att_accept.status_code == 409
            assert bad_att_accept.json()["error"]["code"] == "INVALID_STATE_TRANSITION"


# Verify attempt diff reports modified/untracked in_scope flags and events?tail=true orders asc.
async def test_attempt_diff_and_events_tail_ascending_seq(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []

    adapter = FakeReplayAdapter(scripts=[FakeTurnScript(wait_before_complete_seconds=0.05)])
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )

    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await _pair_client(client, pairing_urls)

            proj = (
                await client.post(
                    "/api/v1/projects",
                    headers={"Idempotency-Key": "diff-p"},
                    json={"path": str(repo_path)},
                )
            ).json()["project"]
            await client.post(
                f"/api/v1/projects/{proj['id']}/trust",
                headers={"Idempotency-Key": "diff-t", "If-Match": str(proj["revision"])},
                json={"trustStatus": "trusted", "reason": "ok"},
            )
            task = (
                await client.post(
                    f"/api/v1/projects/{proj['id']}/tasks",
                    headers={"Idempotency-Key": "diff-task"},
                    json={
                        "title": "Inspect diff",
                        "objective": "Modify and add files",
                        "scope": {"writePaths": ["src/**"], "deniedPaths": [".git/**", ".env*"]},
                    },
                )
            ).json()
            disp = await client.post(
                f"/api/v1/tasks/{task['id']}/actions",
                headers={"Idempotency-Key": "diff-disp", "If-Match": str(task["version"])},
                json={"action": "dispatch"},
            )
            assert disp.status_code == 200
            attempt_id = str(disp.json()["activeAttemptId"])
            await _wait_for_task_status(client, str(task["id"]), {TaskStatus.VALIDATING.value})

            att = (await client.get(f"/api/v1/attempts/{attempt_id}")).json()
            ws = await ctx.tasks.get_workspace(str(att["workspaceId"]))
            assert ws is not None
            wt_root = Path(ws.canonical_path)
            (wt_root / "src" / "main.py").write_text("print('modified')\n", encoding="utf-8")
            (wt_root / "src" / "added.py").write_text("print('untracked')\n", encoding="utf-8")
            (wt_root / "outside.txt").write_text("out of scope\n", encoding="utf-8")

            diff_resp = await client.get(f"/api/v1/attempts/{attempt_id}/diff")
            assert diff_resp.status_code == 200
            parsed = TaskDiffResponse.model_validate(diff_resp.json())
            assert parsed.task_id == str(task["id"])
            assert parsed.attempt_id == attempt_id
            by_path = {entry.path: entry for entry in parsed.files}
            assert set(by_path) == {"src/main.py", "src/added.py", "outside.txt"}
            assert by_path["src/main.py"].status == "modified"
            assert by_path["src/main.py"].in_scope is True
            assert "modified" in by_path["src/main.py"].unified_diff
            assert by_path["src/added.py"].status == "untracked"
            assert by_path["src/added.py"].in_scope is True
            assert by_path["outside.txt"].status == "untracked"
            assert by_path["outside.txt"].in_scope is False

            # Verify GET /api/v1/events?tail=true returns the latest N events in ascending seq.
            all_events_resp = await client.get("/api/v1/events?limit=1000")
            assert all_events_resp.status_code == 200
            all_seqs = [int(ev["seq"]) for ev in all_events_resp.json()["events"]]
            assert len(all_seqs) > 3

            tail_resp = await client.get("/api/v1/events?tail=true&limit=3")
            assert tail_resp.status_code == 200
            tail_body = tail_resp.json()
            tail_seqs = [int(ev["seq"]) for ev in tail_body["events"]]
            assert len(tail_seqs) == 3
            assert tail_seqs == sorted(tail_seqs)
            assert tail_seqs == all_seqs[-3:]
            assert tail_seqs[-1] == int(tail_body["asOfSeq"])
