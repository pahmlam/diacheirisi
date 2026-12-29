"""Adversarial Gate 2 challenger resume probes for Phase 1 backend."""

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

from diacheirisi.codex_adapter._fake_scenarios import FakeTurnScript, FakeUsageStep
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import (
    CommandReceipt,
    RuntimeEvent,
    RuntimeRequestRef,
    SteerInput,
    TurnRef,
)
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.project_repo import canonicalize_path, inspect_project_repo
from diacheirisi.gitops.scope_gate import evaluate_scope_gate
from diacheirisi.gitops.snapshot import capture_worktree_snapshot
from diacheirisi.gitops.worktree import create_worktree
from diacheirisi.schemas.config import DiacheirisiConfig, PolicyConfig
from diacheirisi.schemas.domain import CommandIntent, TaskContract
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    ApprovalState,
    AttemptState,
    CommandState,
    DispatchState,
    RuntimeHostMode,
    ScopeEnforcement,
    TaskStatus,
    TrustStatus,
    TurnStatus,
    WorkspaceMode,
    WorkspaceState,
)
from diacheirisi.schemas.errors import StorageError, UnknownOutcomeError
from diacheirisi.schemas.events import EventEnvelope, EventScope
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.database import Database
from diacheirisi.store.journal import CommandJournal
from diacheirisi.store.migrator import apply_migrations
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.tasks import TaskRepository


# Create a minimal clean Git repository and return its initial HEAD SHA.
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


# Pair an HTTP client using the fragment bootstrap token captured from app startup.
async def _pair_client(client: httpx.AsyncClient, urls: list[str]) -> None:
    tok = urls[-1].split("#token=", 1)[1]
    resp = await client.post("/api/v1/auth/pair", json={"token": tok})
    assert resp.status_code == 200


# Poll task status until it enters one of expected_statuses.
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


class _ProbeSteerAdapter(FakeReplayAdapter):
    """FakeReplayAdapter with configurable steer delay or UnknownOutcomeError injection."""

    # Initialize probe steer adapter with optional delay and error toggle.
    def __init__(
        self,
        *,
        scripts: list[FakeTurnScript] | None = None,
        steer_delay: float = 0.0,
        raise_steer_unknown: bool = False,
    ) -> None:
        super().__init__(scripts=scripts)
        self._steer_delay = steer_delay
        self._raise_steer_unknown = raise_steer_unknown

    # Delay or inject UnknownOutcomeError during steer_turn.
    async def steer_turn(self, ref: TurnRef, steer_input: SteerInput) -> CommandReceipt:
        if self._steer_delay > 0:
            await asyncio.sleep(self._steer_delay)
        if self._raise_steer_unknown:
            raise UnknownOutcomeError("steer_turn RPC timed out")
        return await super().steer_turn(ref, steer_input)


# Surface 1a: effective_policy_for_thread preserves task overrides across cache clear & reconnect.
async def test_effective_policy_for_thread_preserves_task_overrides_across_reconnect(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    urls: list[str] = []
    adapter = FakeReplayAdapter(scripts=[FakeTurnScript(wait_before_complete_seconds=5.0)])
    cfg = DiacheirisiConfig(
        policy=PolicyConfig(approval_profile=ApprovalProfile.BALANCED),
    )
    app = create_app(
        cfg, adapter=adapter, data_dir=tmp_path / "data", pairing_url_callback=urls.append
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        ctx = cast("AppContext", app.state.ctx)
        await _pair_client(client, urls)

        proj = (
            await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "s1a-p"},
                json={
                    "path": str(repo),
                    "approvalProfile": ApprovalProfile.AUTONOMOUS_READONLY.value,
                },
            )
        ).json()["project"]
        await client.post(
            f"/api/v1/projects/{proj['id']}/trust",
            headers={"Idempotency-Key": "s1a-t", "If-Match": str(proj["revision"])},
            json={"trustStatus": "trusted", "reason": "ok"},
        )
        task = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "s1a-tsk"},
                json={
                    "title": "Policy override probe",
                    "objective": "Check policy intersection",
                    "scope": {
                        "writePaths": [],
                        "deniedPaths": ["secrets/**"],
                        "workspaceMode": WorkspaceMode.READ_ONLY.value,
                        "enforcement": ScopeEnforcement.RUNTIME_ENFORCED.value,
                    },
                },
            )
        ).json()
        disp = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "s1a-d", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code == 200
        att_id = str(disp.json()["activeAttemptId"])
        binding = await ctx.runtime_repo.get_active_binding_for_attempt(att_id)
        assert binding is not None
        thr = await ctx.runtime_repo.get_thread(binding.thread_id)
        turns = await ctx.runtime_repo.list_turns_for_attempt(att_id)
        assert thr is not None and turns[0].codex_turn_id is not None

        # Clear in-memory _thread_to_task cache and reconnect runtime to force DB fallback.
        ctx.runtime_service._thread_to_task.clear()  # pyright: ignore[reportPrivateUsage]
        reconn = await client.post(
            "/api/v1/runtime/reconnect",
            headers={"Idempotency-Key": "s1a-reconn"},
        )
        assert reconn.status_code == 200

        eff = await ctx.runtime_service.effective_policy_for_thread(thr.id)
        assert ".git/**" in eff.denied_paths
        assert ".env*" in eff.denied_paths
        assert "secrets/**" in eff.denied_paths
        assert eff.scope_enforcement is ScopeEnforcement.RUNTIME_ENFORCED
        # INV-05: project AUTONOMOUS_READONLY intersected with global BALANCED must forbid writes.
        assert eff.allow_write is False

        # Incoming file-change approval on reconnected generation must auto-deny.
        req_ref = RuntimeRequestRef(
            connection_generation=ctx.runtime_service.connection_generation,
            native_request_id="req-reconn-1",
            occurrence_id=new_ulid("apr"),
            thread_id=thr.codex_thread_id,
            turn_id=turns[0].codex_turn_id,
            method="item/fileChange/requestApproval",
            cwd=str(repo),
        )
        apr = await ctx.approval_service.handle_server_request(
            RuntimeEvent(
                connection_generation=req_ref.connection_generation,
                method=req_ref.method,
                kind="server_request",
                received_at=datetime.now(UTC),
                thread_id=thr.codex_thread_id,
                turn_id=turns[0].codex_turn_id,
                request_ref=req_ref,
                payload={"params": {}},
            ),
            account_scope=thr.account_scope,
        )
        assert apr is not None
        assert apr.state is ApprovalState.RESOLVED
        assert apr.decision is not None and apr.decision.value == "deny"


# Surface 1a-bis: effective_policy_for_thread preserves task overrides on reconnect (STRICT).
async def test_effective_policy_for_thread_resolves_task_overrides_on_reconnect_strict(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    urls: list[str] = []
    adapter = FakeReplayAdapter(scripts=[FakeTurnScript(wait_before_complete_seconds=5.0)])
    cfg = DiacheirisiConfig(
        policy=PolicyConfig(approval_profile=ApprovalProfile.STRICT),
    )
    app = create_app(
        cfg,
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        ctx = cast("AppContext", app.state.ctx)
        await _pair_client(client, urls)

        proj = (
            await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "s1ab-p"},
                json={
                    "path": str(repo),
                    "approvalProfile": ApprovalProfile.STRICT.value,
                },
            )
        ).json()["project"]
        await client.post(
            f"/api/v1/projects/{proj['id']}/trust",
            headers={"Idempotency-Key": "s1ab-t", "If-Match": str(proj["revision"])},
            json={"trustStatus": "trusted", "reason": "ok"},
        )
        task = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "s1ab-tsk"},
                json={
                    "title": "Task override reconnect",
                    "objective": "Verify deniedPaths + scope_enforcement after reconnect",
                    "scope": {
                        "writePaths": ["src/**"],
                        "deniedPaths": ["secrets/**", "custom.pem"],
                        "enforcement": ScopeEnforcement.RUNTIME_ENFORCED.value,
                    },
                },
            )
        ).json()
        disp = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "s1ab-d", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        att_id = str(disp.json()["activeAttemptId"])
        binding = await ctx.runtime_repo.get_active_binding_for_attempt(att_id)
        assert binding is not None
        thr = await ctx.runtime_repo.get_thread(binding.thread_id)
        assert thr is not None

        ctx.runtime_service._thread_to_task.clear()  # pyright: ignore[reportPrivateUsage]
        reconn = await client.post(
            "/api/v1/runtime/reconnect",
            headers={"Idempotency-Key": "s1ab-reconn"},
        )
        assert reconn.status_code == 200

        eff = await ctx.runtime_service.effective_policy_for_thread(thr.id)
        assert {".git/**", ".env*", "secrets/**", "custom.pem"} <= eff.denied_paths
        assert eff.scope_enforcement is ScopeEnforcement.RUNTIME_ENFORCED
        assert eff.approval_profile is ApprovalProfile.STRICT


# Surface 1b: follow-up turn must reactivate attempt/task so DB policy lookup & E-STOP apply.
async def test_followup_turn_reactivates_attempt_and_preserves_policy_and_estop(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    urls: list[str] = []
    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(wait_before_complete_seconds=0.0),
            FakeTurnScript(wait_before_complete_seconds=5.0),
        ]
    )
    cfg = DiacheirisiConfig(
        policy=PolicyConfig(approval_profile=ApprovalProfile.BALANCED),
    )
    app = create_app(
        cfg, adapter=adapter, data_dir=tmp_path / "data", pairing_url_callback=urls.append
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        ctx = cast("AppContext", app.state.ctx)
        await _pair_client(client, urls)

        proj = (
            await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "s1b-p"},
                json={
                    "path": str(repo),
                    "approvalProfile": ApprovalProfile.AUTONOMOUS_READONLY.value,
                },
            )
        ).json()["project"]
        await client.post(
            f"/api/v1/projects/{proj['id']}/trust",
            headers={"Idempotency-Key": "s1b-t", "If-Match": str(proj["revision"])},
            json={"trustStatus": "trusted", "reason": "ok"},
        )
        task = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "s1b-tsk"},
                json={
                    "title": "Follow-up reactivation probe",
                    "objective": "Verify follow-up transitions",
                    "scope": {
                        "writePaths": [],
                        "deniedPaths": ["secrets/**"],
                        "workspaceMode": WorkspaceMode.READ_ONLY.value,
                        "enforcement": ScopeEnforcement.RUNTIME_ENFORCED.value,
                    },
                },
            )
        ).json()
        disp = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "s1b-d", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        att_id = str(disp.json()["activeAttemptId"])
        await _wait_for_task_status(client, str(task["id"]), {TaskStatus.VALIDATING.value})

        follow = await client.post(
            f"/api/v1/attempts/{att_id}/follow-up",
            headers={"Idempotency-Key": "s1b-f"},
            json={"prompt": "Turn 2 active"},
        )
        assert follow.status_code == 200

        # Spec §9.5: follow-up turn reactivates attempt ACTIVE and task RUNNING.
        att_after_follow = await ctx.tasks.get_attempt(att_id)
        tsk_after_follow = await ctx.tasks.get_task(str(task["id"]))
        assert att_after_follow is not None and att_after_follow.state is AttemptState.ACTIVE
        assert tsk_after_follow is not None and tsk_after_follow.status is TaskStatus.RUNNING

        # Clearing in-memory cache must still resolve project/task policy during follow-up turn.
        binding = await ctx.runtime_repo.get_active_binding_for_attempt(att_id)
        assert binding is not None
        ctx.runtime_service._thread_to_task.clear()  # pyright: ignore[reportPrivateUsage]
        eff = await ctx.runtime_service.effective_policy_for_thread(binding.thread_id)
        assert eff.approval_profile is ApprovalProfile.AUTONOMOUS_READONLY
        assert "secrets/**" in eff.denied_paths

        # E-STOP must interrupt the active follow-up turn.
        estop = await client.post(
            "/api/v1/control/emergency-stop",
            headers={"Idempotency-Key": "s1b-es"},
            json={"reason": "Halt follow-up"},
        )
        assert estop.status_code == 200
        att_stopped = await ctx.tasks.get_attempt(att_id)
        assert att_stopped is not None and att_stopped.state in {
            AttemptState.STOP_REQUESTED,
            AttemptState.CANCELLED,
        }


# Surface 2a: steer/follow-up/interrupt state boundaries (stale vs active vs post-interrupt).
async def test_steer_followup_interrupt_edge_cases(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    urls: list[str] = []
    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(wait_before_complete_seconds=5.0),
            FakeTurnScript(wait_before_complete_seconds=5.0),
        ]
    )
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        await _pair_client(client, urls)
        proj = (
            await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "s2a-p"},
                json={"path": str(repo)},
            )
        ).json()["project"]
        await client.post(
            f"/api/v1/projects/{proj['id']}/trust",
            headers={"Idempotency-Key": "s2a-t", "If-Match": str(proj["revision"])},
            json={"trustStatus": "trusted", "reason": "ok"},
        )
        task = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "s2a-tsk"},
                json={"title": "Turn controls", "objective": "Edge cases"},
            )
        ).json()
        disp = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "s2a-d", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        att_id = str(disp.json()["activeAttemptId"])
        att_info = (await client.get(f"/api/v1/attempts/{att_id}")).json()
        active_turn_id = str(att_info["activeTurnId"])

        # Follow-up while a turn is active must fail with 409 TURN_NOT_ACTIVE.
        busy_follow = await client.post(
            f"/api/v1/attempts/{att_id}/follow-up",
            headers={"Idempotency-Key": "s2a-f-busy"},
            json={"prompt": "Too early"},
        )
        assert busy_follow.status_code == 409
        assert busy_follow.json()["error"]["code"] == "TURN_NOT_ACTIVE"

        # Steer with mismatched expectedTurnId must fail with 409 TURN_NOT_ACTIVE.
        wrong_steer = await client.post(
            f"/api/v1/attempts/{att_id}/steer",
            headers={"Idempotency-Key": "s2a-st-wrong"},
            json={"expectedTurnId": "trn_wrong_id", "prompt": "Wrong turn"},
        )
        assert wrong_steer.status_code == 409
        assert wrong_steer.json()["error"]["code"] == "TURN_NOT_ACTIVE"

        # Interrupt with wrong expectedTurnId must fail with 409 TURN_NOT_ACTIVE.
        wrong_intr = await client.post(
            f"/api/v1/attempts/{att_id}/interrupt",
            headers={"Idempotency-Key": "s2a-int-wrong"},
            json={"expectedTurnId": "trn_wrong_id", "reason": "Wrong turn"},
        )
        assert wrong_intr.status_code == 409

        # Interrupt active turn, then attempt post-interrupt steer -> 409 TURN_NOT_ACTIVE.
        ok_intr = await client.post(
            f"/api/v1/attempts/{att_id}/interrupt",
            headers={"Idempotency-Key": "s2a-int-ok"},
            json={"expectedTurnId": active_turn_id, "reason": "Stop"},
        )
        assert ok_intr.status_code == 200
        post_intr_steer = await client.post(
            f"/api/v1/attempts/{att_id}/steer",
            headers={"Idempotency-Key": "s2a-st-post"},
            json={"expectedTurnId": active_turn_id, "prompt": "Post-interrupt"},
        )
        assert post_intr_steer.status_code == 409
        assert post_intr_steer.json()["error"]["code"] == "TURN_NOT_ACTIVE"


# Surface 2b: concurrent steer + turn completion race and steer UnknownOutcomeError handling.
async def test_steer_turn_completion_race_and_unknown_outcome_prompt_state(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    urls: list[str] = []
    adapter = _ProbeSteerAdapter(
        scripts=[
            FakeTurnScript(
                usage_steps=(
                    FakeUsageStep(input_tokens=200, cached_input_tokens=50, output_tokens=20),
                ),
                wait_before_complete_seconds=0.04,
            ),
            FakeTurnScript(wait_before_complete_seconds=5.0),
        ],
        steer_delay=0.08,
    )
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        ctx = cast("AppContext", app.state.ctx)
        await _pair_client(client, urls)
        proj = (
            await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "s2b-p"},
                json={"path": str(repo)},
            )
        ).json()["project"]
        await client.post(
            f"/api/v1/projects/{proj['id']}/trust",
            headers={"Idempotency-Key": "s2b-t", "If-Match": str(proj["revision"])},
            json={"trustStatus": "trusted", "reason": "ok"},
        )
        task = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "s2b-tsk"},
                json={"title": "Race steer", "objective": "Concurrent turn end"},
            )
        ).json()
        disp = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "s2b-d", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        att_id = str(disp.json()["activeAttemptId"])
        att_info = (await client.get(f"/api/v1/attempts/{att_id}")).json()
        turn1_id = str(att_info["activeTurnId"])

        # Race steer_delay=0.08 against wait_before_complete_seconds=0.04: turn completes mid-steer.
        race_steer = await client.post(
            f"/api/v1/attempts/{att_id}/steer",
            headers={"Idempotency-Key": "s2b-race"},
            json={"expectedTurnId": turn1_id, "prompt": "Racing steer"},
        )
        assert race_steer.status_code == 409
        assert race_steer.json()["error"]["code"] == "TURN_NOT_ACTIVE"

        # Now test steer_turn raising UnknownOutcomeError: prompt_record must not stay PENDING.
        task2 = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "s2b-tsk2"},
                json={"title": "Unknown steer", "objective": "Timeout steer"},
            )
        ).json()
        adapter._steer_delay = 0.0  # pyright: ignore[reportPrivateUsage]
        adapter._raise_steer_unknown = True  # pyright: ignore[reportPrivateUsage]
        disp2 = await client.post(
            f"/api/v1/tasks/{task2['id']}/actions",
            headers={"Idempotency-Key": "s2b-d2", "If-Match": str(task2["version"])},
            json={"action": "dispatch"},
        )
        att2_id = str(disp2.json()["activeAttemptId"])
        att2_info = (await client.get(f"/api/v1/attempts/{att2_id}")).json()
        turn2_id = str(att2_info["activeTurnId"])

        timeout_steer = await client.post(
            f"/api/v1/attempts/{att2_id}/steer",
            headers={"Idempotency-Key": "s2b-tmo"},
            json={"expectedTurnId": turn2_id, "prompt": "Timeout steer"},
        )
        assert timeout_steer.status_code == 503
        assert timeout_steer.json()["error"]["code"] == "UNKNOWN_OUTCOME"

        rows = await ctx.db.fetch_all(
            "SELECT dispatch_state FROM prompt_records "
            "WHERE attempt_id = ? AND input_kind = 'steer'",
            (att2_id,),
        )
        assert len(rows) == 1
        assert str(rows[0]["dispatch_state"]) == DispatchState.AMBIGUOUS.value


# Surface 2c: manual scope gate blocks nested .env.local and hidden nested .git/ directories.
async def test_manual_scope_gate_blocks_nested_env_and_hidden_git_dir(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    urls: list[str] = []
    adapter = FakeReplayAdapter(scripts=[FakeTurnScript(wait_before_complete_seconds=0.0)])
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        ctx = cast("AppContext", app.state.ctx)
        await _pair_client(client, urls)
        proj = (
            await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "s2c-p"},
                json={"path": str(repo)},
            )
        ).json()["project"]
        await client.post(
            f"/api/v1/projects/{proj['id']}/trust",
            headers={"Idempotency-Key": "s2c-t", "If-Match": str(proj["revision"])},
            json={"trustStatus": "trusted", "reason": "ok"},
        )
        task = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "s2c-tsk"},
                json={
                    "title": "Hidden .git and nested .env",
                    "objective": "Scope gate probe",
                    "scope": {"writePaths": ["**"], "deniedPaths": [".git/**", ".env*"]},
                },
            )
        ).json()
        await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "s2c-d", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        await _wait_for_task_status(client, str(task["id"]), {TaskStatus.VALIDATING.value})
        atts = await ctx.tasks.list_attempts_for_task(str(task["id"]))
        ws = await ctx.tasks.get_workspace(atts[0].workspace_id or "")
        assert ws is not None
        wt = Path(ws.canonical_path)

        # 1. Nested .env.local must be blocked by manual scope gate.
        nested_env = wt / "src" / "nested" / ".env.local"
        nested_env.parent.mkdir(parents=True, exist_ok=True)
        nested_env.write_text("API_KEY=secret\n", encoding="utf-8")
        cur = (await client.get(f"/api/v1/tasks/{task['id']}")).json()
        reval_env = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "s2c-rev-env", "If-Match": str(cur["version"])},
            json={"action": "revalidate"},
        )
        assert reval_env.status_code == 409
        nested_env.unlink()

        # 2. Hidden nested .git/ directory (and nested git init) must ALSO be blocked by scope gate.
        hidden_git = wt / "src" / "sub" / ".git" / "hooks"
        hidden_git.mkdir(parents=True, exist_ok=True)
        (hidden_git / "pre-commit").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        reval_git = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "s2c-rev-git", "If-Match": str(cur["version"])},
            json={"action": "revalidate"},
        )
        assert reval_git.status_code == 409


# Surface 3a: SSE delta coalescing & burst must NEVER silently drop lifecycle/approval/audit events.
async def test_sse_delta_burst_never_drops_lifecycle_approval_audit(tmp_path: Path) -> None:
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
    )
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        small_broker = EventBroker(ctx.db, ctx.events_repo, subscriber_queue_size=4)
        sub = small_broker.subscribe(last_event_id=None, heartbeat_seconds=1.0)

        async def _pull_first() -> dict[str, str]:
            return await anext(sub)

        # Start subscriber coroutine so _Subscriber enters wait loop before burst.
        first_task: asyncio.Task[dict[str, str]] = asyncio.create_task(_pull_first())
        await asyncio.sleep(0.02)

        primed_env = await small_broker.emit(
            event_type="runtime.turn.started",
            source="test",
            payload={"n": 0},
        )
        assert primed_env is not None
        first_frame = await first_task
        assert first_frame["event"] == "runtime.turn.started"

        scope_itm = EventScope(thread_id="thr_1", turn_id="trn_1", item_id="itm_1")
        # Fill queue of size 4 with: [delta(itm_1), approval.requested, task.updated, audit.entry].
        e_d1 = await small_broker.emit(
            event_type="runtime.item.delta",
            source="test",
            scope=scope_itm,
            payload={"delta": "part1-"},
        )
        e_apr = await small_broker.emit(
            event_type="approval.requested",
            source="test",
            payload={"id": "apr_1"},
        )
        e_tsk = await small_broker.emit(
            event_type="task.updated",
            source="test",
            payload={"status": "RUNNING"},
        )
        e_aud = await small_broker.emit(
            event_type="audit.entry",
            source="test",
            payload={"action": "task.dispatch"},
        )
        # Emit another delta for itm_1 (triggers in-place coalescing) with NO overflow.
        e_d2 = await small_broker.emit(
            event_type="runtime.item.delta",
            source="test",
            scope=scope_itm,
            payload={"delta": "part2"},
        )
        assert all(x is not None for x in (e_d1, e_apr, e_tsk, e_aud, e_d2))

        received_types: list[str] = []
        for _ in range(5):
            try:
                frame = await asyncio.wait_for(anext(sub), timeout=0.2)
            except TimeoutError:
                break
            received_types.append(frame["event"])
            if {"approval.requested", "task.updated", "audit.entry"}.issubset(received_types):
                break
        await sub.aclose()  # type: ignore[attr-defined]

        assert "approval.requested" in received_types
        assert "task.updated" in received_types
        assert "audit.entry" in received_types


# Surface 3a-bis: burst of distinct deltas evicts oldest deltas to keep lifecycle/approval events.
async def test_sse_distinct_delta_overflow_evicts_deltas_preserves_lifecycle(
    tmp_path: Path,
) -> None:
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
    )
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        small_broker = EventBroker(ctx.db, ctx.events_repo, subscriber_queue_size=4)
        sub = small_broker.subscribe(last_event_id=None, heartbeat_seconds=1.0)

        async def _pull_first() -> dict[str, str]:
            return await anext(sub)

        first_task: asyncio.Task[dict[str, str]] = asyncio.create_task(_pull_first())
        await asyncio.sleep(0.02)
        await small_broker.emit(event_type="runtime.turn.started", source="test", payload={})
        await first_task

        for idx in range(4):
            await small_broker.emit(
                event_type="runtime.item.delta",
                source="test",
                scope=EventScope(thread_id="thr_1", turn_id="trn_1", item_id=f"itm_{idx}"),
                payload={"delta": f"d{idx}"},
            )
        await small_broker.emit(
            event_type="approval.requested", source="test", payload={"id": "apr_keep"}
        )
        await small_broker.emit(event_type="audit.entry", source="test", payload={"action": "keep"})

        received_types: list[str] = []
        for _ in range(4):
            frame = await anext(sub)
            received_types.append(frame["event"])
        await sub.aclose()  # type: ignore[attr-defined]

        assert "approval.requested" in received_types
        assert "audit.entry" in received_types
        assert "stream.gap" not in received_types


# Surface 3b: HTTP SSE Last-Event-ID older than retained history triggers stream.gap.
async def test_sse_last_event_id_older_than_history_triggers_stream_gap(tmp_path: Path) -> None:
    urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        ctx = cast("AppContext", app.state.ctx)
        await _pair_client(client, urls)

        emitted: list[EventEnvelope] = []
        for idx in range(5):
            ev = await ctx.broker.emit(
                event_type=f"probe.ev.{idx}",
                source="test",
                payload={"idx": idx},
            )
            assert ev is not None
            emitted.append(ev)

        ctx.broker.set_min_retained_seq(emitted[3].seq)
        async with client.stream(
            "GET",
            "/api/v1/events/stream",
            headers={"Last-Event-ID": str(emitted[0].seq)},
        ) as resp:
            assert resp.status_code == 200
            lines: list[str] = []
            async for line in resp.aiter_lines():
                lines.append(line)
                if line.startswith("data:"):
                    break
            data_line = next(ln for ln in lines if ln.startswith("data:"))
            payload = json.loads(data_line[len("data:") :].strip())
            assert payload["type"] == "stream.gap"
            assert payload["payload"]["resyncRequired"] is True
            assert payload["payload"]["asOfSeq"] == emitted[-1].seq


# Surface 4a: crash recovery mid-worktree-creation & after thread/start before turn/start.
async def test_crash_recovery_mid_worktree_and_post_thread_start_pre_turn_start(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    base_sha = _init_git_repo(repo)
    data_dir = tmp_path / "data"
    db_path = data_dir / "diacheirisi.sqlite"
    worktrees_root = data_dir / "worktrees"
    now = datetime.now(UTC)

    task_a_id = new_ulid("task")
    task_b_id = new_ulid("task")
    att_a_id = new_ulid("att")
    att_b_id = new_ulid("att")
    ws_b_id = new_ulid("ws")
    op_a_id = new_ulid("op")
    op_b_id = new_ulid("op")

    git = GitCli()
    try:
        async with Database(db_path) as db:
            await apply_migrations(db)
            proj_repo = ProjectRepository(db)
            task_repo = TaskRepository(db)
            rt_repo = RuntimeRepository(db)
            journal = CommandJournal(db)

            async with db.write_tx() as tx:
                proj = await proj_repo.create_project(
                    tx,
                    repo_identity=str(canonicalize_path(repo / ".git")),
                    canonical_root=str(canonicalize_path(repo)),
                    name="crash-phases",
                    trust_status=TrustStatus.TRUSTED,
                )
                goal = await proj_repo.create_goal(tx, project_id=proj.id, user_request="Crash")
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
                host = await rt_repo.create_runtime_host(
                    tx,
                    mode=RuntimeHostMode.STDIO_CHILD,
                    binary_version="0.179.0",
                    protocol_fingerprint="sha256:x",
                    pid=4242,
                    socket_path=None,
                    ownership_nonce="n",
                    account_scope="acct_fake_01",
                )

                # Task A: crashed mid-worktree (task=RESERVED, attempt=CREATED, cmd=PENDING).
                await task_repo.create_task(
                    tx,
                    project_id=proj.id,
                    contract=TaskContract(
                        id=task_a_id,
                        workflow_run_id=run.id,
                        title="Crash mid-worktree",
                        objective="A",
                        status=TaskStatus.RESERVED,
                    ),
                )
                await task_repo.create_attempt(
                    tx,
                    attempt_id=att_a_id,
                    task_id=task_a_id,
                    agent_id=agent.id,
                    attempt_no=1,
                    base_sha=base_sha,
                    workspace_id=None,
                )
                await journal.record_intent(
                    tx,
                    CommandIntent(
                        operation_id=op_a_id,
                        idempotency_key="k-a",
                        actor="user",
                        target=att_a_id,
                        target_generation=1,
                        expected_version=1,
                        intent_hash="ha",
                        state=CommandState.PENDING,
                        created_at=now,
                        updated_at=now,
                    ),
                )

            # Orphan worktree left on disk for Task A before DB workspace commit.
            await create_worktree(
                git,
                repo_path=repo,
                worktrees_root=worktrees_root,
                workspace_id="ws_orphan_a",
                run_id=run.id,
                task_id=task_a_id,
                attempt_no=1,
                owner_attempt_id=att_a_id,
                base_sha=base_sha,
            )

            # Task B: crashed after thread/start & create_turn(codex_turn_id=None).
            wt_b = await create_worktree(
                git,
                repo_path=repo,
                worktrees_root=worktrees_root,
                workspace_id=ws_b_id,
                run_id=run.id,
                task_id=task_b_id,
                attempt_no=1,
                owner_attempt_id=att_b_id,
                base_sha=base_sha,
            )
            async with db.write_tx() as tx:
                await task_repo.create_task(
                    tx,
                    project_id=proj.id,
                    contract=TaskContract(
                        id=task_b_id,
                        workflow_run_id=run.id,
                        title="Crash pre-turn-start",
                        objective="B",
                        status=TaskStatus.RESERVED,
                    ),
                )
                await task_repo.create_workspace(
                    tx,
                    workspace_id=ws_b_id,
                    project_id=proj.id,
                    owner_attempt_id=att_b_id,
                    owner_run_id=run.id,
                    kind="writer",
                    canonical_path=wt_b.worktree_path,
                    branch_ref=wt_b.branch_ref,
                    base_sha=base_sha,
                    state=WorkspaceState.IN_USE,
                )
                await task_repo.create_attempt(
                    tx,
                    attempt_id=att_b_id,
                    task_id=task_b_id,
                    agent_id=agent.id,
                    attempt_no=1,
                    base_sha=base_sha,
                    workspace_id=ws_b_id,
                )
                await task_repo.update_attempt_state(tx, att_b_id, state=AttemptState.DISPATCHING)
                await journal.record_intent(
                    tx,
                    CommandIntent(
                        operation_id=op_b_id,
                        idempotency_key="k-b",
                        actor="user",
                        target=att_b_id,
                        target_generation=1,
                        expected_version=1,
                        intent_hash="hb",
                        state=CommandState.PENDING,
                        created_at=now,
                        updated_at=now,
                    ),
                )
                await journal.transition_state(tx, op_b_id, CommandState.IN_FLIGHT)
                thr_b = await rt_repo.upsert_thread(
                    tx,
                    runtime_host_ref=host.id,
                    account_scope="acct_fake_01",
                    codex_thread_id="codex_thr_b",
                )
                await rt_repo.bind_thread(tx, attempt_id=att_b_id, thread_id=thr_b.id, generation=1)
                await rt_repo.create_turn(
                    tx,
                    thread_id=thr_b.id,
                    attempt_id=att_b_id,
                    input_hash="h_b",
                    codex_turn_id=None,
                )
    finally:
        git.close()

    urls: list[str] = []
    adapter = FakeReplayAdapter(
        scripts=[FakeTurnScript(wait_before_complete_seconds=0.0) for _ in range(2)]
    )
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=data_dir,
        pairing_url_callback=urls.append,
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        ctx = cast("AppContext", app.state.ctx)
        await _pair_client(client, urls)

        cmd_a = await ctx.journal.get_operation(op_a_id)
        cmd_b = await ctx.journal.get_operation(op_b_id)
        att_a = await ctx.tasks.get_attempt(att_a_id)
        att_b = await ctx.tasks.get_attempt(att_b_id)
        t_a = await ctx.tasks.get_task(task_a_id)
        t_b = await ctx.tasks.get_task(task_b_id)
        turns_b = await ctx.runtime_repo.list_turns_for_attempt(att_b_id)

        assert cmd_a is not None and cmd_a.state is CommandState.FAILED
        assert cmd_b is not None and cmd_b.state is CommandState.UNKNOWN
        assert att_a is not None and att_a.state is AttemptState.FAILED
        assert att_b is not None and att_b.state is AttemptState.FAILED
        assert t_a is not None and t_a.status is TaskStatus.RETRY_WAIT
        assert t_b is not None and t_b.status is TaskStatus.RETRY_WAIT
        assert turns_b[0].normalized_status is TurnStatus.UNKNOWN
        assert await ctx.runtime_repo.get_active_binding_for_attempt(att_b_id) is None

        # Both tasks can now be cleanly retried after recovery.
        for idx, tid in enumerate((task_a_id, task_b_id)):
            cur = (await client.get(f"/api/v1/tasks/{tid}")).json()
            retry_resp = await client.post(
                f"/api/v1/tasks/{tid}/actions",
                headers={"Idempotency-Key": f"retry-rec-{idx}", "If-Match": str(cur["version"])},
                json={"action": "retry"},
            )
            assert retry_resp.status_code == 200


# Surface 4b: StorageError during API mutation returns 503 STORAGE_ERROR and fails closed (INV-10).
async def test_storage_error_during_api_mutation_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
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
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        ctx = cast("AppContext", app.state.ctx)
        await _pair_client(client, urls)

        proj = (
            await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "s4b-p"},
                json={"path": str(repo)},
            )
        ).json()["project"]
        await client.post(
            f"/api/v1/projects/{proj['id']}/trust",
            headers={"Idempotency-Key": "s4b-t", "If-Match": str(proj["revision"])},
            json={"trustStatus": "trusted", "reason": "ok"},
        )
        task = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "s4b-tsk"},
                json={"title": "Storage fault", "objective": "Fail closed"},
            )
        ).json()

        orig_create_task = ctx.tasks.create_task

        async def _broken_create_task(*args: object, **kwargs: object) -> object:
            _ = args, kwargs
            raise StorageError("simulated SQLite disk I/O error")

        monkeypatch.setattr(ctx.tasks, "create_task", _broken_create_task)
        failed = await client.post(
            f"/api/v1/projects/{proj['id']}/tasks",
            headers={"Idempotency-Key": "s4b-fail"},
            json={"title": "Should 503", "objective": "Fail"},
        )
        assert failed.status_code == 503
        assert failed.json()["error"]["code"] == "STORAGE_ERROR"
        monkeypatch.setattr(ctx.tasks, "create_task", orig_create_task)

        # INV-10: storage fault halts admission fail-closed until cleared.
        health = await client.get("/api/v1/health")
        assert health.status_code == 200
        assert health.json()["status"] == "degraded"
        disp = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "s4b-disp", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code == 409


# Surface 5a: GitCli neutralizes malicious .git/hooks, diff.external, textconv, and filter drivers.
async def test_gitops_neutralizes_malicious_hooks_ext_diff_and_filters(tmp_path: Path) -> None:
    repo = tmp_path / "malicious_repo"
    base_sha = _init_git_repo(repo)
    marker_dir = tmp_path / "markers"
    marker_dir.mkdir()

    hooks_dir = repo / ".git" / "hooks"
    for hook_name in ("pre-commit", "post-checkout"):
        hook = hooks_dir / hook_name
        hook.write_text(
            f"#!/bin/sh\ntouch '{marker_dir / hook_name}'\nexit 1\n",
            encoding="utf-8",
        )
        os.chmod(hook, 0o755)

    (repo / ".gitattributes").write_text("*.txt diff=evil filter=evil\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", ".gitattributes"], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "--no-verify", "-m", "attrs"],
        check=True,
        capture_output=True,
    )
    base_sha = subprocess.check_output(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], text=True
    ).strip()

    for key, val in (
        ("diff.external", f"touch '{marker_dir / 'ext_diff'}'"),
        ("diff.evil.textconv", f"touch '{marker_dir / 'textconv'}'; cat"),
        ("filter.evil.clean", f"touch '{marker_dir / 'filter_clean'}'; cat"),
        ("filter.evil.smudge", f"touch '{marker_dir / 'filter_smudge'}'; cat"),
        ("filter.evil.required", "true"),
    ):
        subprocess.run(["git", "-C", str(repo), "config", "--local", key, val], check=True)

    git = GitCli()
    try:
        info = await inspect_project_repo(git, repo)
        assert info.head_sha == base_sha

        wt = await create_worktree(
            git,
            repo_path=repo,
            worktrees_root=tmp_path / "worktrees",
            workspace_id="ws_mal",
            run_id="run_mal",
            task_id="task_mal",
            attempt_no=1,
            owner_attempt_id="att_mal",
            base_sha=base_sha,
        )
        wt_path = Path(wt.worktree_path)
        (wt_path / "src" / "app.py").write_text("print('changed')\n", encoding="utf-8")
        (wt_path / "README.md").write_text("changed\n", encoding="utf-8")

        snap = await capture_worktree_snapshot(git, wt_path, baseline_sha=base_sha)
        assert len(snap.entries) == 2
        await git.run(wt_path, ("diff", base_sha))
        await git.run(wt_path, ("show", "HEAD"))
        assert list(marker_dir.iterdir()) == []
    finally:
        git.close()


# Surface 5b: snapshot & scope gate handle binary files, renames, spaces, and unicode paths.
async def test_gitops_snapshot_and_scope_gate_binary_renamed_spaces_unicode(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "unicode_repo"
    repo.mkdir()
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Test"),
        ("config", "user.email", "t@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)
    (repo / "src").mkdir()
    (repo / "docs").mkdir()
    (repo / "src" / "old name café.txt").write_text("hello café\n", encoding="utf-8")
    (repo / "docs" / "moved note.txt").write_text("move me\n", encoding="utf-8")
    (repo / "src" / "img bin.png").write_bytes(b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True
    )
    base_sha = subprocess.check_output(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], text=True
    ).strip()

    git = GitCli()
    try:
        wt = await create_worktree(
            git,
            repo_path=repo,
            worktrees_root=tmp_path / "worktrees",
            workspace_id="ws_uni",
            run_id="run_uni",
            task_id="task_uni",
            attempt_no=1,
            owner_attempt_id="att_uni",
            base_sha=base_sha,
        )
        wt_path = Path(wt.worktree_path)
        subprocess.run(
            ["git", "-C", str(wt_path), "mv", "src/old name café.txt", "src/new name naïve.txt"],
            check=True,
            capture_output=True,
        )
        (wt_path / "src" / "img bin.png").write_bytes(b"\x89PNG\r\n\x1a\n\x00\xff\xfe\xfd")
        nested_space = wt_path / "src" / "dir with spaces" / "über file.py"
        nested_space.parent.mkdir(parents=True, exist_ok=True)
        nested_space.write_text("x = 1\n", encoding="utf-8")

        snap = await capture_worktree_snapshot(git, wt_path, baseline_sha=base_sha)
        by_path = {e.path: e for e in snap.entries}
        assert "src/new name naïve.txt" in by_path
        renamed = by_path["src/new name naïve.txt"]
        assert renamed.status == "R"
        assert renamed.old_path == "src/old name café.txt"
        assert by_path["src/img bin.png"].is_binary is True
        assert by_path["src/dir with spaces/über file.py"].is_untracked is True

        ok_res = evaluate_scope_gate(
            worktree_path=wt_path,
            snapshot=snap,
            write_paths=("src/**",),
        )
        assert ok_res.passed is True

        # Moving a file out of docs/ into src/ must still fail because old_path is outside src/**.
        subprocess.run(
            ["git", "-C", str(wt_path), "mv", "docs/moved note.txt", "src/moved note.txt"],
            check=True,
            capture_output=True,
        )
        snap2 = await capture_worktree_snapshot(git, wt_path, baseline_sha=base_sha)
        bad_res = evaluate_scope_gate(
            worktree_path=wt_path,
            snapshot=snap2,
            write_paths=("src/**",),
        )
        assert bad_res.passed is False
        assert any(
            v.path == "docs/moved note.txt" and v.reason == "outside_write_scope"
            for v in bad_res.violations
        )
    finally:
        git.close()
