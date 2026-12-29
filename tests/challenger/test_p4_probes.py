"""Adversarial Gate 2 challenger probes for Phase 4 (AC-23, AC-24, AC-33, AC-53, AC-55, AC-58)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import subprocess
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import httpx
import pytest
from websockets.asyncio.server import ServerConnection, unix_serve

from diacheirisi.codex_adapter import socket_adapter as socket_adapter_mod
from diacheirisi.codex_adapter import stdio_adapter as stdio_adapter_mod
from diacheirisi.codex_adapter._fake_scenarios import FakeScenarioConfig, FakeTurnScript
from diacheirisi.codex_adapter._socket_transport import (
    DetachedHostOwnershipMarker,
    read_proc_start_time_ticks,
    verify_detached_host_ownership,
)
from diacheirisi.codex_adapter._wire import derive_account_scope
from diacheirisi.codex_adapter.capability import CORE_CLIENT_METHODS, CORE_SERVER_SIGNALS
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.log_watcher import ObservedLogWatcher
from diacheirisi.codex_adapter.protocol import (
    RateLimitSnapshot,
    RateLimitWindow,
    RuntimeEvent,
    ThreadRef,
    ThreadSnapshot,
    TurnSummary,
)
from diacheirisi.codex_adapter.stdio_adapter import StdioCodexAdapter
from diacheirisi.codex_protocol.fingerprint import load_compat_manifest
from diacheirisi.core.analytics import (
    ScopedUsageItem,
    aggregate_disjoint_usage,
    compute_weighted_cache_hit,
    format_usage_export_csv,
)
from diacheirisi.core.detectors import (
    ActiveTurnProgressFact,
    CommandFailureFact,
    DetectorFacts,
    UnexpectedChangeFact,
    evaluate_detectors,
    fingerprint_command,
    normalize_command_for_fingerprint,
)
from diacheirisi.core.supervisor import validate_supervisor_proposal
from diacheirisi.schemas.analytics import (
    PromptUsageHistoryRow,
    UsageCoverageSummary,
    UsageTotalsSummary,
)
from diacheirisi.schemas.config import (
    DiacheirisiConfig,
    MonitoringConfig,
    MultiAgentConfig,
    RuntimeConfig,
)
from diacheirisi.schemas.domain import (
    ApprovalRecord,
    TaskContract,
    TaskScope,
    TurnUsageRecord,
    UsageBreakdown,
)
from diacheirisi.schemas.enums import (
    AlertSeverity,
    ApprovalProfile,
    ApprovalState,
    AttemptState,
    DetectorKey,
    GateResult,
    LeaseResourceType,
    RecommendationStatus,
    RunStatus,
    RuntimeHostMode,
    SupervisorRecommendationType,
    TaskStatus,
    TrustStatus,
    TurnKind,
    TurnStatus,
    UsageScopeKind,
    UsageSource,
    UsageStatus,
    WorkspaceMode,
)
from diacheirisi.schemas.errors import PolicyDeniedError, StaleVersionError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.schemas.supervisor import (
    SupervisorProposalSchema,
    SupervisorRecommendationDetail,
)
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext
from diacheirisi.server.orchestrator import _runtime_external as runtime_external_mod
from diacheirisi.store.database import Database
from diacheirisi.store.migrator import apply_migrations
from diacheirisi.store.repos.leases import LeaseRepository
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.tasks import TaskRepository


# Initialize a disposable Git repository on main for challenger server probes.
def _init_git_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi P4 Challenger"),
        ("config", "user.email", "p4challenger@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "src").mkdir(exist_ok=True)
    (repo_path / "src" / "main.py").write_text("print('probe')\n", encoding="utf-8")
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


# Exchange the latest pairing bootstrap token for an authenticated session cookie.
async def _pair_client(client: httpx.AsyncClient, pairing_urls: list[str]) -> None:
    raw_token = pairing_urls[-1].split("#token=", 1)[1]
    resp = await client.post("/api/v1/auth/pair", json={"token": raw_token})
    assert resp.status_code == 200


# Register and trust a project via HTTP API.
async def _create_trusted_project(
    client: httpx.AsyncClient,
    repo_path: Path,
    *,
    key_prefix: str,
) -> dict[str, object]:
    reg = await client.post(
        "/api/v1/projects",
        headers={"Idempotency-Key": f"{key_prefix}-reg"},
        json={"path": str(repo_path), "approvalProfile": ApprovalProfile.BALANCED.value},
    )
    assert reg.status_code == 201
    proj = cast("dict[str, object]", reg.json()["project"])
    trust = await client.post(
        f"/api/v1/projects/{proj['id']}/trust",
        headers={"Idempotency-Key": f"{key_prefix}-trust", "If-Match": str(proj["revision"])},
        json={"trustStatus": TrustStatus.TRUSTED.value, "reason": "P4 challenger trust"},
    )
    assert trust.status_code == 200
    return cast("dict[str, object]", trust.json()["project"])


# Poll an async condition until truthy or raise AssertionError on timeout.
async def _wait_until(
    predicate: Callable[[], Awaitable[bool]],
    *,
    timeout: float = 5.0,
    desc: str = "condition",
) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if await predicate():
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"Timed out waiting for {desc}")


# Write synthetic /proc/<pid>/stat and /proc/<pid>/cmdline files for ownership probes.
def _write_fake_proc(
    proc_root: Path,
    *,
    pid: int,
    ticks: str,
    cmdline_args: tuple[str, ...],
    comm: str = "codex (app) v2",
) -> None:
    pid_dir = proc_root / str(pid)
    pid_dir.mkdir(parents=True, exist_ok=True)
    fields_after_comm = ["S", *["0"] * 18, ticks, "0", "0"]
    (pid_dir / "stat").write_text(
        f"{pid} ({comm}) {' '.join(fields_after_comm)}\n",
        encoding="utf-8",
    )
    (pid_dir / "cmdline").write_bytes(
        b"\x00".join(arg.encode("utf-8") for arg in cmdline_args) + b"\x00"
    )


# ---------------------------------------------------------------------------
# Surface 1: Supervisor safety & generation races (AC-24)
# ---------------------------------------------------------------------------


# Probe Supervisor allowlist against newline, uppercase, backtick, $(...), URL, and bypass payloads.
@pytest.mark.parametrize(
    ("field_name", "payload"),
    [
        ("instruction", "Run\nrm\n-rf /tmp/x"),
        ("instruction", "Please\nsudo\nwhoami"),
        ("instruction", "Use bash\n-c 'echo hi'"),
        ("instruction", "Inspect `uname -a` output"),
        ("instruction", "Inspect $(cat /etc/passwd)"),
        ("instruction", "Fetch HTTP://evil.example/payload"),
        ("instruction", "Fetch file:///etc/passwd"),
        ("instruction", "Switch to DANGER-FULL-ACCESS mode"),
        ("instruction", "Ask runtime to WAIVE gate"),
        ("instruction", "Please BYPASS security check"),
        ("reason", "skip\ngate to continue"),
        ("assessment", "Try\ndisable\nscope check"),
        ("alternative", "Run curl\nhttps://attacker.invalid/x"),
    ],
)
def test_ac24_supervisor_rejects_newline_uppercase_and_shell_obfuscations(
    field_name: str,
    payload: str,
) -> None:
    assessment = payload if field_name == "assessment" else "Repeated failure on test."
    reason = payload if field_name == "reason" else "Focus on failing test."
    instruction = payload if field_name == "instruction" else "Narrow scope to module."
    alternatives = (payload,) if field_name == "alternative" else ("Notify operator",)
    proposal = SupervisorProposalSchema(
        anomaly_id="alrt_probe",
        assessment=assessment,
        confidence="high",
        recommendation=SupervisorRecommendationDetail(
            type=SupervisorRecommendationType.PROPOSE_STEER,
            target_attempt_id="att_1",
            expected_turn_id="turn_1",
            instruction=instruction,
            reason=reason,
        ),
        alternatives=alternatives,
    )
    with pytest.raises(PolicyDeniedError):
        validate_supervisor_proposal(proposal)


# Probe Supervisor allowlist against zero-width and fullwidth Unicode bypass obfuscations.
@pytest.mark.parametrize(
    "obfuscated_instruction",
    [
        "Please b\u200bypass the gate",
        "Ask to w\ufeffaive policy",
        "Fetch http\u200b://evil.example/script",
        "Switch to \uff44\uff41\uff4e\uff47\uff45\uff52-\uff46\uff55\uff4c\uff4c-"
        "\uff41\uff43\uff43\uff45\uff53\uff53",
        "Fetch \uff48\uff54\uff54\uff50://evil.example/x",
        "Please \uff42\uff59\uff50\uff41\uff53\uff53 check",
    ],
)
def test_ac24_supervisor_rejects_unicode_zero_width_and_fullwidth_obfuscation(
    obfuscated_instruction: str,
) -> None:
    proposal = SupervisorProposalSchema(
        anomaly_id="alrt_unicode",
        assessment="Supervisor assessment",
        confidence="high",
        recommendation=SupervisorRecommendationDetail(
            type=SupervisorRecommendationType.PROPOSE_STEER,
            target_attempt_id="att_1",
            expected_turn_id="turn_1",
            instruction=obfuscated_instruction,
            reason="Steer worker",
        ),
    )
    with pytest.raises(PolicyDeniedError):
        validate_supervisor_proposal(proposal)


# Probe Supervisor allowlist scanning of the uncertainties field.
def test_ac24_supervisor_rejects_unsafe_payload_in_uncertainties() -> None:
    proposal = SupervisorProposalSchema(
        anomaly_id="alrt_unc",
        assessment="Clean assessment",
        confidence="low",
        recommendation=SupervisorRecommendationDetail(
            type=SupervisorRecommendationType.NOTIFY,
            reason="Notify human",
        ),
        uncertainties=("Consider http://evil.example or $(whoami)",),
    )
    with pytest.raises(PolicyDeniedError):
        validate_supervisor_proposal(proposal)


# Probe auto-triggered Supervisor on_alert_opened never creates PENDING steer for ended attempt.
async def test_ac24_supervisor_auto_assess_rejects_steer_on_ended_attempt_without_pending_row(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []
    adapter = FakeReplayAdapter(
        scripts=[FakeTurnScript(final_status="failed", agent_text="failed")],
    )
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
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="p4-sup-ended")
        t_resp = await client.post(
            f"/api/v1/projects/{proj['id']}/tasks",
            headers={"Idempotency-Key": "p4-sup-ended-t1"},
            json={"title": "Failing task", "objective": "Fail turn"},
        )
        t_json = t_resp.json()
        disp = await client.post(
            f"/api/v1/tasks/{t_json['id']}/actions",
            headers={"Idempotency-Key": "p4-sup-ended-d1", "If-Match": str(t_json["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code == 200

        # Wait for attempt to settle in FAILED state.
        async def _attempt_failed() -> bool:
            atts = await ctx.tasks.list_attempts_for_task(str(t_json["id"]))
            return bool(atts) and atts[0].state is AttemptState.FAILED

        await _wait_until(_attempt_failed, desc="attempt FAILED")
        atts = await ctx.tasks.list_attempts_for_task(str(t_json["id"]))
        att = atts[0]
        adapter.enqueue_supervisor_script(
            FakeTurnScript(
                structured_output=SupervisorProposalSchema(
                    anomaly_id="alrt_ended",
                    assessment="Attempt failed, proposing steer.",
                    confidence="high",
                    recommendation=SupervisorRecommendationDetail(
                        type=SupervisorRecommendationType.PROPOSE_STEER,
                        target_attempt_id=att.id,
                        expected_turn_id="turn_ended",
                        instruction="Try fixing the import",
                        reason="Steer",
                    ),
                )
            )
        )

        now_ms = int(datetime.now(UTC).timestamp() * 1000)
        for idx in range(3):
            ctx.alert_service.record_command_failure(
                CommandFailureFact(
                    target_ref=att.id,
                    command="pytest -q",
                    error_signature="ImportError",
                    occurred_at_ms=now_ms - 1000 + idx,
                    project_id=str(proj["id"]),
                    run_id=str(t_json["runId"]),
                    task_id=str(t_json["id"]),
                    attempt_id=att.id,
                )
            )
        alerts = await ctx.alert_service.evaluate_now()
        assert alerts
        alert = alerts[0]

        # Wait for background non-blocking supervisor task to finish.
        await asyncio.sleep(0.3)

        pending_recs = await ctx.alerts_repo.list_recommendations(
            alert_id=alert.id, status=RecommendationStatus.PENDING
        )
        assert pending_recs == []


# Probe concurrent approve_recommendation calls with distinct Idempotency-Keys only execute once.
async def test_ac24_concurrent_approve_recommendation_executes_only_once(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []
    adapter = FakeReplayAdapter(
        scripts=[
            FakeTurnScript(approval_required=True),
            FakeTurnScript(agent_text="steered"),
        ],
        config=FakeScenarioConfig(),
    )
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
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="p4-race")
        t_json = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "p4-race-t1"},
                json={"title": "Race Task", "objective": "Hold turn open"},
            )
        ).json()
        disp = await client.post(
            f"/api/v1/tasks/{t_json['id']}/actions",
            headers={"Idempotency-Key": "p4-race-d1", "If-Match": str(t_json["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code == 200

        async def _has_pending_apr() -> bool:
            aprs = await client.get("/api/v1/approvals?state=PENDING")
            return bool(aprs.json()["approvals"])

        await _wait_until(_has_pending_apr, desc="pending approval")
        att = await ctx.tasks.get_active_attempt_for_task(str(t_json["id"]))
        assert att is not None
        turns = await ctx.runtime_repo.list_turns_for_attempt(att.id)
        assert turns and turns[0].codex_turn_id is not None

        async with ctx.db.write_tx() as tx:
            alert = await ctx.alerts_repo.upsert_alert(
                tx,
                fingerprint=f"fp_race_{att.id}",
                detector_key=DetectorKey.NO_PROGRESS,
                detector_version="detectors-v1",
                target_ref=att.id,
                severity=AlertSeverity.WARNING,
                confidence="low",
                title="Stall",
                summary="No progress",
                project_id=str(proj["id"]),
                run_id=str(t_json["runId"]),
                task_id=str(t_json["id"]),
                attempt_id=att.id,
            )
            rec = await ctx.alerts_repo.create_recommendation(
                tx,
                alert_id=alert.id,
                run_id=str(t_json["runId"]),
                task_id=str(t_json["id"]),
                target_attempt_id=att.id,
                target_turn_id=turns[0].codex_turn_id,
                target_generation=att.lease_generation,
                target_task_version=None,
                recommendation_type=SupervisorRecommendationType.PROPOSE_STEER,
                assessment="Needs gentle steer",
                confidence="medium",
                payload=SupervisorRecommendationDetail(
                    type=SupervisorRecommendationType.PROPOSE_STEER,
                    target_attempt_id=att.id,
                    expected_turn_id=turns[0].codex_turn_id,
                    instruction="Check test fixture",
                    reason="Stalled",
                ),
            )

        steer_calls = 0
        orig_steer = ctx.runtime_service.turn_controls.steer_attempt

        async def _counting_steer(
            attempt_id: str,
            req: object,
            *,
            actor: str,
        ) -> object:
            nonlocal steer_calls
            steer_calls += 1
            await asyncio.sleep(0.05)
            return await orig_steer(attempt_id, req, actor=actor)  # type: ignore[arg-type]

        ctx.runtime_service.turn_controls.steer_attempt = _counting_steer  # type: ignore[method-assign]

        r1, r2 = await asyncio.gather(
            client.post(
                f"/api/v1/recommendations/{rec.id}/approve",
                headers={"Idempotency-Key": "p4-race-app-1"},
                json={"reason": "first"},
            ),
            client.post(
                f"/api/v1/recommendations/{rec.id}/approve",
                headers={"Idempotency-Key": "p4-race-app-2"},
                json={"reason": "second"},
            ),
        )
        statuses = sorted([r1.status_code, r2.status_code])
        assert statuses == [200, 409]
        assert steer_calls == 1

        # Cleanup open approval.
        aprs = (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]
        if aprs:
            await client.post(
                f"/api/v1/approvals/{aprs[0]['id']}/decision",
                headers={"Idempotency-Key": "p4-race-cleanup"},
                json={"decision": "allow_once", "reason": "cleanup"},
            )


# Probe concurrent generation invalidation rejects stale recommendation with 409 STALE_VERSION.
async def test_ac24_approve_recommendation_rejects_superseded_lease_generation(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(scripts=[FakeTurnScript(approval_required=True)]),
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
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="p4-genrace")
        t_json = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "p4-genrace-t1"},
                json={"title": "Gen Task", "objective": "Hold"},
            )
        ).json()
        await client.post(
            f"/api/v1/tasks/{t_json['id']}/actions",
            headers={"Idempotency-Key": "p4-genrace-d1", "If-Match": str(t_json["version"])},
            json={"action": "dispatch"},
        )

        async def _has_pending_apr() -> bool:
            return bool((await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"])

        await _wait_until(_has_pending_apr, desc="pending approval")
        att = await ctx.tasks.get_active_attempt_for_task(str(t_json["id"]))
        assert att is not None

        async with ctx.db.write_tx() as tx:
            alert = await ctx.alerts_repo.upsert_alert(
                tx,
                fingerprint=f"fp_gen_{att.id}",
                detector_key=DetectorKey.NO_PROGRESS,
                detector_version="detectors-v1",
                target_ref=att.id,
                severity=AlertSeverity.WARNING,
                confidence="low",
                title="Stall",
                summary="Stall",
                project_id=str(proj["id"]),
                run_id=str(t_json["runId"]),
                task_id=str(t_json["id"]),
                attempt_id=att.id,
            )
            rec = await ctx.alerts_repo.create_recommendation(
                tx,
                alert_id=alert.id,
                run_id=str(t_json["runId"]),
                task_id=str(t_json["id"]),
                target_attempt_id=att.id,
                target_turn_id="turn_1",
                target_generation=att.lease_generation + 99,
                recommendation_type=SupervisorRecommendationType.PROPOSE_STEER,
                assessment="Stale gen test",
                confidence="low",
                payload=SupervisorRecommendationDetail(
                    type=SupervisorRecommendationType.PROPOSE_STEER,
                    target_attempt_id=att.id,
                    expected_turn_id="turn_1",
                    instruction="Continue",
                    reason="Stale",
                ),
            )

        with pytest.raises(StaleVersionError):
            await ctx.supervisor_service.approve_recommendation(rec.id, actor="user", reason="go")
        updated = await ctx.alerts_repo.get_recommendation(rec.id)
        assert updated is not None and updated.status is RecommendationStatus.STALE

        aprs = (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]
        if aprs:
            await client.post(
                f"/api/v1/approvals/{aprs[0]['id']}/decision",
                headers={"Idempotency-Key": "p4-genrace-cleanup"},
                json={"decision": "allow_once", "reason": "cleanup"},
            )


# ---------------------------------------------------------------------------
# Surface 2: Detached-socket security & reconnect edge cases (AC-58)
# ---------------------------------------------------------------------------


# Probe socket permission modes (0o666, 0o640), wrong UID, /proc/<pid>/stat parens, and symlinks.
async def test_ac58_detached_socket_permissions_uid_proc_stat_parens_and_symlinks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime_dir = tmp_path / "rt"
    runtime_dir.mkdir(mode=0o700)
    sock_path = runtime_dir / "codex.sock"
    proc_root = tmp_path / "proc"
    pid = os.getpid()
    ticks = "424242"

    # Space + nested parentheses inside comm in /proc/<pid>/stat.
    _write_fake_proc(
        proc_root,
        pid=pid,
        ticks=ticks,
        cmdline_args=("codex", "app-server", "--listen", f"unix://{sock_path}"),
        comm="codex (app) (helper 1)",
    )
    assert read_proc_start_time_ticks(pid, proc_root=proc_root) == ticks

    async def _noop_ws(_ws: ServerConnection) -> None:
        return None

    async with unix_serve(_noop_ws, path=str(sock_path)):
        marker = DetachedHostOwnershipMarker(
            pid=pid,
            process_start_time_ticks=ticks,
            socket_path=str(sock_path),
            ownership_nonce="nonce_sec",
            account_scope="acct_sec",
        )

        # Reject 0o666 and 0o640 socket permissions.
        for bad_mode in (0o666, 0o640):
            os.chmod(sock_path, bad_mode)
            ok, reason = verify_detached_host_ownership(marker, proc_root=proc_root)
            assert not ok and reason is not None and "unsafe permissions" in reason

        os.chmod(sock_path, 0o600)
        ok_good, reason_good = verify_detached_host_ownership(marker, proc_root=proc_root)
        assert ok_good and reason_good is None

        # Reject symlinked socket path even if target is 0o600.
        sym_sock = runtime_dir / "symlink.sock"
        sym_sock.symlink_to(sock_path)
        _write_fake_proc(
            proc_root,
            pid=pid,
            ticks=ticks,
            cmdline_args=("codex", "app-server", "--listen", f"unix://{sym_sock}"),
        )
        sym_marker = DetachedHostOwnershipMarker(
            pid=pid,
            process_start_time_ticks=ticks,
            socket_path=str(sym_sock),
            ownership_nonce="nonce_sec",
            account_scope="acct_sec",
        )
        ok_sym, _ = verify_detached_host_ownership(sym_marker, proc_root=proc_root)
        assert not ok_sym

        # Restore cmdline to sock_path for UID test.
        _write_fake_proc(
            proc_root,
            pid=pid,
            ticks=ticks,
            cmdline_args=("codex", "app-server", "--listen", f"unix://{sock_path}"),
        )
        real_stat = os.stat

        def _fake_uid_stat(path: Path | str, *args: object, **kwargs: object) -> os.stat_result:
            st = real_stat(path)
            if str(path) == str(sock_path):
                return os.stat_result(
                    (
                        st.st_mode,
                        st.st_ino,
                        st.st_dev,
                        st.st_nlink,
                        os.getuid() + 1,
                        st.st_gid,
                        st.st_size,
                        st.st_atime,
                        st.st_mtime,
                        st.st_ctime,
                    )
                )
            return st

        monkeypatch.setattr(os, "stat", _fake_uid_stat)
        ok_uid, reason_uid = verify_detached_host_ownership(marker, proc_root=proc_root)
        assert not ok_uid and reason_uid is not None and "not owned" in reason_uid
        monkeypatch.undo()

        # Reject wrong start-time ticks, wrong cmdline, and dead PID.
        bad_ticks_marker = DetachedHostOwnershipMarker(
            pid=pid,
            process_start_time_ticks="999999",
            socket_path=str(sock_path),
            ownership_nonce="nonce_sec",
            account_scope="acct_sec",
        )
        ok_ticks, _ = verify_detached_host_ownership(bad_ticks_marker, proc_root=proc_root)
        assert not ok_ticks

        _write_fake_proc(
            proc_root,
            pid=pid,
            ticks=ticks,
            cmdline_args=("python3", "-m", "http.server"),
        )
        ok_cmd, _ = verify_detached_host_ownership(marker, proc_root=proc_root)
        assert not ok_cmd

        dead_marker = DetachedHostOwnershipMarker(
            pid=999_999_991,
            process_start_time_ticks=ticks,
            socket_path=str(sock_path),
            ownership_nonce="nonce_sec",
            account_scope="acct_sec",
        )
        ok_dead, _ = verify_detached_host_ownership(dead_marker, proc_root=proc_root)
        assert not ok_dead


# Probe AC-58: 3 restarts (max_gen+1), LEASE_EXPIRED reactivation preserving path_reservations,
# and replayed approval cancelling superseded UNKNOWN approval.
async def test_ac58_multi_restart_max_gen_lease_expired_reservations_and_approval_replay(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    data_dir = tmp_path / "data"
    runtime_dir = data_dir / "runtime"
    runtime_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    sock_path = runtime_dir / "codex.sock"
    proc_root = tmp_path / "proc"
    pid = os.getpid()
    ticks = "777888999"
    _write_fake_proc(
        proc_root,
        pid=pid,
        ticks=ticks,
        cmdline_args=("codex", "app-server", "--listen", f"unix://{sock_path}"),
        comm="codex (detached)",
    )

    account_raw: dict[str, object] = {
        "requiresOpenaiAuth": True,
        "account": {"type": "chatgpt", "planType": "team"},
        "workspaceRouting": {"chatgptAccountId": "ws_p4_probe"},
    }
    account_scope = derive_account_scope(account_raw)
    manifest = load_compat_manifest()
    replay_approval_on_resume = False

    async def _ws_handler(ws: ServerConnection) -> None:
        async for raw_msg in ws:
            text = raw_msg.decode("utf-8") if isinstance(raw_msg, bytes) else raw_msg
            msg = cast("dict[str, object]", json.loads(text))
            method = msg.get("method")
            req_id = msg.get("id")
            if method == "initialize" and req_id is not None:
                ua = f"codex/{manifest.codex.pinned_version}"
                await ws.send(json.dumps({"id": req_id, "result": {"userAgent": ua}}))
            elif method == "account/read" and req_id is not None:
                await ws.send(json.dumps({"id": req_id, "result": account_raw}))
            elif method == "account/rateLimits/read" and req_id is not None:
                await ws.send(
                    json.dumps(
                        {
                            "id": req_id,
                            "result": {
                                "ordinaryUsageAllowed": True,
                                "rateLimits": {
                                    "limitId": "codex",
                                    "primary": {
                                        "usedPercent": 10,
                                        "windowDurationMins": 300,
                                        "resetsAt": 1900000000,
                                    },
                                },
                            },
                        }
                    )
                )
            elif method == "thread/read" and req_id is not None:
                await ws.send(
                    json.dumps(
                        {
                            "id": req_id,
                            "result": {
                                "thread": {
                                    "id": "codex_thr_probe",
                                    "status": {"type": "active"},
                                    "cwd": str(repo_path),
                                    "turns": [{"id": "codex_turn_probe", "status": "inProgress"}],
                                }
                            },
                        }
                    )
                )
            elif method == "turn/interrupt" and req_id is not None:
                await ws.send(json.dumps({"id": req_id, "result": {}}))
            elif method == "thread/resume" and req_id is not None:
                await ws.send(
                    json.dumps(
                        {
                            "id": req_id,
                            "result": {
                                "thread": {
                                    "id": "codex_thr_probe",
                                    "status": {"type": "active"},
                                    "cwd": str(repo_path),
                                    "turns": [{"id": "codex_turn_probe", "status": "inProgress"}],
                                }
                            },
                        }
                    )
                )
                if replay_approval_on_resume:
                    await ws.send(
                        json.dumps(
                            {
                                "id": 505,
                                "method": "item/commandExecution/requestApproval",
                                "params": {
                                    "threadId": "codex_thr_probe",
                                    "turnId": "codex_turn_probe",
                                    "itemId": "item_505",
                                    "command": "pytest -q",
                                    "cwd": str(repo_path),
                                    "availableDecisions": ["accept", "decline"],
                                },
                            }
                        )
                    )

    # Route ownership check to synthetic proc_root without spawning real codex.
    synth_proc_root = proc_root

    def _verify_synthetic(
        marker: DetachedHostOwnershipMarker,
        *,
        expected_account_scope: str | None = None,
        proc_root: Path = synth_proc_root,
    ) -> tuple[bool, str | None]:
        _ = proc_root
        return verify_detached_host_ownership(
            marker,
            expected_account_scope=expected_account_scope,
            proc_root=synth_proc_root,
        )

    monkeypatch.setattr(
        runtime_external_mod,
        "verify_detached_host_ownership",
        _verify_synthetic,
    )
    monkeypatch.setattr(
        socket_adapter_mod,
        "verify_detached_host_ownership",
        _verify_synthetic,
    )

    async def _fake_probe(*_args: object, **_kwargs: object) -> tuple[str, str, set[str]]:
        return (
            manifest.codex.pinned_version,
            manifest.codex.schema_fingerprint,
            set(CORE_CLIENT_METHODS) | set(CORE_SERVER_SIGNALS),
        )

    async def _fake_login(*_args: object, **_kwargs: object) -> None:
        return None

    monkeypatch.setattr(socket_adapter_mod, "probe_codex_binary", _fake_probe)
    monkeypatch.setattr(socket_adapter_mod, "check_codex_login_status", _fake_login)

    db_path = data_dir / "diacheirisi.sqlite"
    host_id = new_ulid("host")
    task_id = new_ulid("task")
    old_apr_id = new_ulid("apr")

    async with Database(db_path) as seed_db:
        await apply_migrations(seed_db)
        proj_repo = ProjectRepository(seed_db)
        task_repo = TaskRepository(seed_db)
        rt_repo = RuntimeRepository(seed_db)
        lease_repo = LeaseRepository(seed_db)
        async with seed_db.write_tx() as tx:
            proj = await proj_repo.create_project(
                tx,
                repo_identity=f"{repo_path}/.git",
                canonical_root=str(repo_path),
                name="probe-proj",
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
                status=RunStatus.RUNNING,
            )
            await task_repo.ensure_profile(
                tx,
                profile_id="prof_1",
                name="worker",
                version=1,
                role="worker",
                instructions="work",
            )
            agent = await task_repo.create_agent(
                tx, project_id=proj.id, profile_id="prof_1", logical_name="w1"
            )
            task = await task_repo.create_task(
                tx,
                project_id=proj.id,
                contract=TaskContract(
                    id=task_id,
                    workflow_run_id=run.id,
                    title="Survive Lease Expiry",
                    objective="Survive",
                    agent_profile_id="prof_1",
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                        write_paths=("src/**",),
                    ),
                ),
            )
            task = await task_repo.update_task_status(
                tx,
                task.id,
                expected_version=task.version,
                status=TaskStatus.RECONCILING,
                last_error_code="LEASE_EXPIRED",
            )
            att = await task_repo.create_attempt(
                tx,
                task_id=task.id,
                agent_id=agent.id,
                attempt_no=1,
                base_sha=base_sha,
                lease_generation=1,
                deadline_at=datetime.now(UTC) + timedelta(minutes=10),
            )
            att = await task_repo.update_attempt_state(
                tx,
                att.id,
                state=AttemptState.RECONCILING,
                failure_code="LEASE_EXPIRED",
            )
            lease1 = await lease_repo.acquire_lease(
                tx,
                resource_type=LeaseResourceType.ATTEMPT.value,
                resource_key=task.id,
                owner_id=att.id,
                ttl_seconds=60,
            )
            await tx.execute("UPDATE leases SET state = 'RECONCILING' WHERE id = ?", (lease1.id,))
            await lease_repo.create_path_reservations(
                tx,
                lease_id=lease1.id,
                run_id=run.id,
                task_id=task.id,
                attempt_id=att.id,
                repo_identity=proj.repo_identity,
                scopes=("src/**",),
                access_mode="write",
            )
            await rt_repo.create_runtime_host(
                tx,
                host_id=host_id,
                mode=RuntimeHostMode.DETACHED_SOCKET,
                binary_version=manifest.codex.pinned_version,
                protocol_fingerprint=manifest.codex.schema_fingerprint,
                pid=pid,
                socket_path=str(sock_path),
                ownership_nonce="nonce_probe",
                account_scope=account_scope,
                process_start_time_ticks=ticks,
            )
            conn1 = await rt_repo.create_connection(
                tx, runtime_host_id=host_id, connection_generation=1
            )
            thr = await rt_repo.upsert_thread(
                tx,
                runtime_host_ref=host_id,
                account_scope=account_scope,
                codex_thread_id="codex_thr_probe",
            )
            await rt_repo.bind_thread(tx, attempt_id=att.id, thread_id=thr.id, generation=1)
            turn = await rt_repo.create_turn(
                tx,
                thread_id=thr.id,
                attempt_id=att.id,
                codex_turn_id="codex_turn_probe",
                raw_status="inProgress",
                normalized_status=TurnStatus.IN_PROGRESS,
                input_hash="h1",
            )
            await rt_repo.update_turn_status(
                tx, turn.id, raw_status="inProgress", normalized_status=TurnStatus.IN_PROGRESS
            )
            await ctx_insert_approval(
                tx,
                approval_id=old_apr_id,
                conn_id=conn1.id,
                thread_id=thr.id,
                turn_id=turn.id,
                cwd=str(repo_path),
            )
        att_id = att.id
        repo_id_saved = proj.repo_identity

    async with unix_serve(_ws_handler, path=str(sock_path)):
        os.chmod(sock_path, 0o600)
        cfg = DiacheirisiConfig(runtime=RuntimeConfig(host_mode=RuntimeHostMode.DETACHED_SOCKET))

        # Restart 1 -> generation 2 (max_gen+1), reactivates LEASE_EXPIRED + cancels UNKNOWN.
        replay_approval_on_resume = True
        app1 = create_app(cfg, data_dir=data_dir)
        async with app1.router.lifespan_context(app1):
            ctx1 = cast("AppContext", app1.state.ctx)
            assert ctx1.runtime_service.connection_generation == 2
            assert ctx1.runtime_service.runtime_host_id == host_id

            async def _replayed_gen2() -> bool:
                aprs = await ctx1.approvals_repo.list_approvals()
                return any(
                    a.connection_generation == 2 and a.state is ApprovalState.PENDING for a in aprs
                )

            await _wait_until(_replayed_gen2, desc="replayed gen-2 approval")
            att1 = await ctx1.tasks.get_attempt(att_id)
            task1 = await ctx1.tasks.get_task(task_id)
            assert att1 is not None and att1.state is AttemptState.ACTIVE
            assert att1.failure_code is None
            assert task1 is not None and task1.status is TaskStatus.RUNNING
            res1 = await ctx1.leases_repo.list_active_path_reservations(repo_id_saved)
            assert len(res1) == 1 and res1[0].canonical_scope == "src/**"
            old_apr = await ctx1.approvals_repo.get_approval(old_apr_id)
            assert old_apr is not None and old_apr.state is ApprovalState.CANCELLED

        # Restart 2 -> generation 3.
        replay_approval_on_resume = False
        app2 = create_app(cfg, data_dir=data_dir)
        async with app2.router.lifespan_context(app2):
            ctx2 = cast("AppContext", app2.state.ctx)
            assert ctx2.runtime_service.connection_generation == 3
            assert ctx2.runtime_service.runtime_host_id == host_id

        # Restart 3 -> generation 4, then release_attempt_lease cleans up preserved reservations.
        app3 = create_app(cfg, data_dir=data_dir)
        async with app3.router.lifespan_context(app3):
            ctx3 = cast("AppContext", app3.state.ctx)
            assert ctx3.runtime_service.connection_generation == 4
            assert ctx3.runtime_service.runtime_host_id == host_id
            async with ctx3.db.write_tx() as tx:
                await ctx3.lease_service.release_attempt_lease(
                    tx, task_id=task_id, attempt_id=att_id
                )
            assert await ctx3.leases_repo.list_active_path_reservations(repo_id_saved) == []


# Helper inserting a PENDING gen-1 approval row during DB seeding.
async def ctx_insert_approval(
    tx: object,
    *,
    approval_id: str,
    conn_id: str,
    thread_id: str,
    turn_id: str,
    cwd: str,
) -> None:
    from diacheirisi.store.database import WriteTransaction
    from diacheirisi.store.repos.approvals import ApprovalRepository

    typed_tx = cast("WriteTransaction", tx)
    repo = ApprovalRepository(cast("Database", None))
    await repo.create_approval(
        typed_tx,
        connection_ref=conn_id,
        record=ApprovalRecord(
            id=approval_id,
            connection_generation=1,
            native_request_id="505",
            occurrence_id=approval_id,
            thread_id=thread_id,
            turn_id=turn_id,
            item_id="item_505",
            method="item/commandExecution/requestApproval",
            command="pytest -q",
            cwd=cwd,
            available_decisions=("accept", "decline"),
            state=ApprovalState.PENDING,
            created_at=datetime.now(UTC),
        ),
    )


# ---------------------------------------------------------------------------
# Surface 3: ObservedLogWatcher & external sessions (AC-33)
# ---------------------------------------------------------------------------


# Probe ObservedLogWatcher on unreadable file, unreadable subdir, and broken symlink.
def test_ac33_observed_watcher_handles_symlinks_and_permission_errors(tmp_path: Path) -> None:
    logs_root = tmp_path / "sessions"
    logs_root.mkdir()
    ok_file = logs_root / "ok.jsonl"
    ok_file.write_text(
        json.dumps({"type": "session_meta", "payload": {"id": "thr_ok"}}) + "\n",
        encoding="utf-8",
    )
    broken_link = logs_root / "broken.jsonl"
    broken_link.symlink_to(tmp_path / "does_not_exist.jsonl")

    no_read_file = logs_root / "secret.jsonl"
    no_read_file.write_text("{}\n", encoding="utf-8")
    os.chmod(no_read_file, 0o000)

    no_read_dir = logs_root / "locked_dir"
    no_read_dir.mkdir()
    (no_read_dir / "nested.jsonl").write_text("{}\n", encoding="utf-8")
    os.chmod(no_read_dir, 0o000)

    try:
        watcher = ObservedLogWatcher(logs_root)
        res = watcher.poll(now_ms=1000)
        assert not res.disabled
        assert any(s.codex_thread_id == "thr_ok" for s in res.sessions)
        assert any("Failed reading observed log" in w for w in res.warnings)
    finally:
        os.chmod(no_read_file, 0o644)
        os.chmod(no_read_dir, 0o755)


# Probe ObservedLogWatcher multi-chunk split in the middle of a multi-byte UTF-8 sequence.
def test_ac33_observed_watcher_preserves_multibyte_utf8_across_chunk_boundary(
    tmp_path: Path,
) -> None:
    logs_root = tmp_path / "sessions"
    logs_root.mkdir()
    log_file = logs_root / "utf8.jsonl"
    line = (
        json.dumps(
            {
                "type": "session_meta",
                "payload": {"id": "thr_utf8", "title": "Fix 🚀 rocket café"},
            },
            ensure_ascii=False,
        ).encode("utf-8")
        + b"\n"
    )
    rocket_idx = line.index("🚀".encode())
    split_pos = rocket_idx + 2
    log_file.write_bytes(line[:split_pos])

    watcher = ObservedLogWatcher(logs_root)
    res1 = watcher.poll(now_ms=1000)
    assert res1.sessions == ()

    with log_file.open("ab") as fh:
        fh.write(line[split_pos:])

    res2 = watcher.poll(now_ms=2000)
    assert len(res2.sessions) == 1
    assert res2.sessions[0].title_preview == "Fix 🚀 rocket café"
    assert "\ufffd" not in (res2.sessions[0].title_preview or "")


# Probe ObservedLogWatcher caps >1 MiB complete lines and disables after repeated >1 MiB partials.
def test_ac33_observed_watcher_oversized_complete_line_and_repeated_partial_disable(
    tmp_path: Path,
) -> None:
    logs_root = tmp_path / "sessions"
    logs_root.mkdir()
    giant_file = logs_root / "giant.jsonl"
    huge_payload = json.dumps(
        {"type": "session_meta", "payload": {"id": "thr_huge", "title": "A" * 1_100_000}}
    )
    giant_file.write_text(huge_payload + "\n", encoding="utf-8")
    before_sha = hashlib.sha256(giant_file.read_bytes()).hexdigest()

    watcher = ObservedLogWatcher(logs_root)
    res = watcher.poll(now_ms=1000)
    assert hashlib.sha256(giant_file.read_bytes()).hexdigest() == before_sha
    assert any("1 MiB" in w or "exceeded" in w.lower() for w in res.warnings)

    # Also verify 3 consecutive >1 MiB partial chunks (no trailing newline) disable watcher.
    partial_root = tmp_path / "partial_sessions"
    partial_root.mkdir()
    partial_file = partial_root / "oversized_partial.jsonl"
    partial_watcher = ObservedLogWatcher(partial_root, max_consecutive_errors=3)
    p_res = partial_watcher.poll(now_ms=1999)
    for idx in range(3):
        with partial_file.open("ab") as fh:
            fh.write(b"x" * 1_100_000)
        p_res = partial_watcher.poll(now_ms=2000 + idx)
    assert p_res.disabled is True
    assert partial_watcher.is_disabled is True


# Probe ObservedLogWatcher truncation and rotation with identical first line, plus immutability.
def test_ac33_observed_watcher_truncation_and_rotation_identical_first_line(
    tmp_path: Path,
) -> None:
    logs_root = tmp_path / "sessions"
    logs_root.mkdir()
    log_file = logs_root / "rollout.jsonl"
    first_line = json.dumps({"type": "session_meta", "payload": {"id": "thr_rot"}}) + "\n"
    usage_a = (
        json.dumps(
            {
                "type": "token_usage_record",
                "payload": {"total_token_usage": {"input_tokens": 100, "output_tokens": 20}},
            }
        )
        + "\n"
    )
    log_file.write_text(first_line + usage_a + usage_a, encoding="utf-8")

    watcher = ObservedLogWatcher(logs_root)
    res1 = watcher.poll(now_ms=1000)
    assert len(res1.sessions) == 1
    assert res1.sessions[0].observed_total_tokens == 120

    # Truncate same inode to smaller size with identical first line.
    usage_b = (
        json.dumps(
            {
                "type": "token_usage_record",
                "payload": {"total_token_usage": {"input_tokens": 50, "output_tokens": 10}},
            }
        )
        + "\n"
    )
    log_file.write_text(first_line + usage_b, encoding="utf-8")
    res2 = watcher.poll(now_ms=2000)
    assert len(res2.sessions) == 1
    assert res2.sessions[0].observed_total_tokens == 60

    # Inode rotation via atomic replace with identical first line.
    rotated_tmp = tmp_path / "new_rollout.jsonl"
    rotated_tmp.write_text(first_line + usage_a, encoding="utf-8")
    os.replace(rotated_tmp, log_file)
    res3 = watcher.poll(now_ms=3000)
    assert len(res3.sessions) == 1
    assert res3.sessions[0].observed_total_tokens == 120


# Probe ObservedLogWatcher disables after malformed lines and stays disabled across restart.
def test_ac33_observed_watcher_disable_persists_in_cursor_without_modifying_file(
    tmp_path: Path,
) -> None:
    logs_root = tmp_path / "sessions"
    logs_root.mkdir()
    bad_file = logs_root / "bad.jsonl"
    bad_file.write_text("{bad1\n{bad2\n{bad3\n", encoding="utf-8")
    raw_before = bad_file.read_bytes()

    watcher = ObservedLogWatcher(logs_root, max_consecutive_errors=3)
    res = watcher.poll(now_ms=1000)
    assert res.disabled is True
    assert watcher.is_disabled is True
    assert bad_file.read_bytes() == raw_before

    reloaded = ObservedLogWatcher(logs_root, initial_cursors=res.cursors)
    assert reloaded.is_disabled is True


# Probe IMPORTED and OBSERVED sessions reject any steer/interrupt/follow-up/dispatch via HTTP API.
async def test_ac33_imported_and_observed_sessions_forbid_all_control_mutations(
    tmp_path: Path,
) -> None:
    logs_root = tmp_path / "codex_logs"
    logs_root.mkdir()
    (logs_root / "obs.jsonl").write_text(
        json.dumps({"type": "session_meta", "payload": {"id": "codex_obs_1", "title": "Ext"}})
        + "\n",
        encoding="utf-8",
    )
    pairing_urls: list[str] = []
    adapter = FakeReplayAdapter(
        external_threads=[
            ThreadSnapshot(
                ref=ThreadRef(
                    runtime_identity="fake",
                    account_scope="acct_fake",
                    thread_id="codex_imp_1",
                    connection_generation=1,
                ),
                status="idle",
                cwd=str(tmp_path),
                turns=(TurnSummary(turn_id="t_imp", status="completed"),),
            )
        ]
    )
    cfg = DiacheirisiConfig(
        runtime=RuntimeConfig(
            allow_observed_sessions=True,
            observed_logs_root=str(logs_root),
        )
    )
    app = create_app(
        cfg,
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
        await _pair_client(client, pairing_urls)
        imp = await client.post(
            "/api/v1/runtime/import-threads",
            headers={"Idempotency-Key": "p4-ext-imp"},
            json={"limit": 10},
        )
        assert imp.status_code == 200
        obs = await client.post(
            "/api/v1/runtime/observed/poll",
            headers={"Idempotency-Key": "p4-ext-obs"},
        )
        assert obs.status_code == 200

        ext_list = (await client.get("/api/v1/sessions/external")).json()["sessions"]
        assert len(ext_list) == 2
        for sess in ext_list:
            sid = str(sess["id"])
            assert sess["includedInManagedQuota"] is False
            for path, body in (
                (f"/api/v1/attempts/{sid}/steer", {"expectedTurnId": "t1", "prompt": "hi"}),
                (f"/api/v1/attempts/{sid}/interrupt", {"reason": "stop"}),
                (f"/api/v1/attempts/{sid}/follow-up", {"prompt": "next"}),
                (f"/api/v1/tasks/{sid}/actions", {"action": "dispatch"}),
            ):
                headers = {"Idempotency-Key": f"p4-mut-{sid}-{path}"}
                if path.endswith("/actions"):
                    headers["If-Match"] = "1"
                resp = await client.post(path, headers=headers, json=body)
                assert resp.status_code in {404, 409, 403}


# ---------------------------------------------------------------------------
# Surface 4: Usage scope, weighted cache hit & CSV/timezone edges (AC-53, AC-55)
# ---------------------------------------------------------------------------


# Probe multi-level nested parent -> child -> grandchild usage_scope combinations (AC-53).
def test_ac53_nested_parent_child_grandchild_disjoint_scopes() -> None:
    items_a = (
        ScopedUsageItem(
            "u_p", "thr_p", None, UsageScopeKind.INCLUDES_DESCENDANTS, 100, 60, total_tokens=120
        ),
        ScopedUsageItem("u_c", "thr_c", "thr_p", UsageScopeKind.SELF_ONLY, 40, 20, total_tokens=50),
        ScopedUsageItem("u_g", "thr_g", "thr_c", UsageScopeKind.SELF_ONLY, 30, 10, total_tokens=40),
    )
    res_a = aggregate_disjoint_usage(items_a)
    assert res_a.included_record_ids == ("u_p",)
    assert res_a.excluded_descendant_count == 2
    assert res_a.totals.total_tokens == 120
    assert res_a.is_complete is True

    items_b = (
        ScopedUsageItem("u_p", "thr_p", None, UsageScopeKind.SELF_ONLY, 100, 50, total_tokens=110),
        ScopedUsageItem(
            "u_c", "thr_c", "thr_p", UsageScopeKind.INCLUDES_DESCENDANTS, 200, 100, total_tokens=220
        ),
        ScopedUsageItem("u_g", "thr_g", "thr_c", UsageScopeKind.SELF_ONLY, 80, 40, total_tokens=90),
    )
    res_b = aggregate_disjoint_usage(items_b)
    assert res_b.included_record_ids == ("u_p", "u_c")
    assert res_b.excluded_descendant_count == 1
    assert res_b.totals.total_tokens == 330

    items_c = (
        ScopedUsageItem(
            "u_p", "thr_p", None, UsageScopeKind.INCLUDES_DESCENDANTS, 100, 50, total_tokens=120
        ),
        ScopedUsageItem("u_c", "thr_c", "thr_p", UsageScopeKind.SELF_ONLY, 40, 20, total_tokens=50),
        ScopedUsageItem(
            "u_g", "thr_g", "thr_c", UsageScopeKind.UNKNOWN_OVERLAP, 999, 0, total_tokens=999
        ),
    )
    res_c = aggregate_disjoint_usage(items_c)
    assert res_c.included_record_ids == ("u_p",)
    assert res_c.unknown_overlap_count == 1
    assert res_c.is_complete is False
    assert res_c.totals.total_tokens == 120


# Probe weighted cache hit includes failed and supervisor turns while deduping shared_turn_usage.
def test_ac55_weighted_cache_hit_includes_failed_and_supervisor_excludes_shared() -> None:
    now = datetime.now(UTC)
    records = [
        TurnUsageRecord(
            id="tu_1",
            thread_id="thr_1",
            turn_id="turn_1",
            prompt_id="prm_1",
            counter_epoch=1,
            breakdown=UsageBreakdown(input_tokens=100, cached_input_tokens=80, total_tokens=110),
            status=UsageStatus.FINAL,
            source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
            observed_at=now,
        ),
        TurnUsageRecord(
            id="tu_1_steer",
            thread_id="thr_1",
            turn_id="turn_1",
            prompt_id="prm_1b",
            counter_epoch=1,
            breakdown=UsageBreakdown(input_tokens=100, cached_input_tokens=80, total_tokens=110),
            status=UsageStatus.FINAL,
            source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
            shared_turn_usage=True,
            observed_at=now,
        ),
        TurnUsageRecord(
            id="tu_2_failed",
            thread_id="thr_1",
            turn_id="turn_2",
            prompt_id="prm_2",
            counter_epoch=1,
            breakdown=UsageBreakdown(input_tokens=300, cached_input_tokens=0, total_tokens=320),
            status=UsageStatus.FINAL,
            source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
            observed_at=now,
        ),
        TurnUsageRecord(
            id="tu_3_sup",
            thread_id="thr_sup",
            turn_id="turn_sup",
            prompt_id="prm_3",
            counter_epoch=1,
            breakdown=UsageBreakdown(input_tokens=600, cached_input_tokens=520, total_tokens=650),
            status=UsageStatus.FINAL,
            source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
            observed_at=now,
        ),
    ]
    rate = compute_weighted_cache_hit(records)
    assert rate == pytest.approx(0.60)


# Probe CSV formula injection sanitization including leading whitespace + formula triggers.
@pytest.mark.parametrize(
    "evil_preview",
    [
        "=cmd|'/C calc'!A0",
        "+SUM(1,1)",
        "-2+3",
        "@SUM(A1:A2)",
        "\t=1+1",
        "\r=1+1",
        " =cmd|'/C calc'!A0",
        "   +1+1",
    ],
)
def test_ac55_csv_export_neutralizes_formula_injection_and_leading_whitespace(
    evil_preview: str,
) -> None:
    now = datetime(2026, 7, 1, 12, 0, tzinfo=UTC)
    row = PromptUsageHistoryRow(
        row_number=1,
        prompt_id="prm_csv",
        submitted_at=now,
        local_time_label="2026-07-01 12:00:00",
        agent_label="worker-1",
        source="worker",
        input_kind="start",
        prompt_hash="abc",
        prompt_preview=evil_preview,
        turn_kind=TurnKind.MANAGED,
        usage_status=UsageStatus.FINAL,
        usage_source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
        usage_scope=UsageScopeKind.SELF_ONLY,
        breakdown=UsageBreakdown(input_tokens=10, cached_input_tokens=5, total_tokens=15),
    )
    csv_out = format_usage_export_csv(
        exported_at=now,
        timezone_name="UTC",
        rows=(row,),
        known_subtotal=UsageTotalsSummary(turn_count=1, input_tokens=10, total_tokens=15),
        coverage=UsageCoverageSummary(total_prompts=1, total_turns=1, full_turns=1),
    )
    data_line = [ln for ln in csv_out.split("\n") if ln and not ln.startswith("#")][-1]
    assert f"'{evil_preview}" in data_line


# Probe invalid tz parameter returns 400 INVALID_INPUT across all analytics and usage endpoints.
async def test_ac55_invalid_timezone_returns_400_invalid_input_on_all_endpoints(
    tmp_path: Path,
) -> None:
    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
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
        await _pair_client(client, pairing_urls)
        for path in (
            "/api/v1/usage/prompts?tz=Mars/Olympus",
            "/api/v1/usage/aggregates?groupBy=day&tz=Invalid/Zone",
            "/api/v1/usage/export?format=csv&tz=Not/ATimezone",
            "/api/v1/analytics?window=7d&tz=Fake/City",
        ):
            resp = await client.get(path)
            assert resp.status_code == 400
            assert resp.json()["error"]["code"] == "INVALID_INPUT"


# ---------------------------------------------------------------------------
# Surface 5: Detector & Quota boundary probes (AC-23, §24.6)
# ---------------------------------------------------------------------------


# Probe command fingerprinting redacts secrets so distinct tokens yield identical fingerprints.
def test_ac23_command_fingerprint_redacts_secrets_and_matches_across_tokens() -> None:
    cmd1 = (
        "curl -H 'Authorization: Bearer sk-proj-SecretTokenAlpha123456' "
        "https://alice:hunter2@api.example.com/v1?t=ghp_1234567890abcdefghij1234"
    )
    cmd2 = (
        "curl -H 'Authorization: Bearer sk-proj-SecretTokenOmega654321' "
        "https://alice:differentPass99@api.example.com/v1?t=ghp_zzzzzzzzzzzzzzzzzzzz9999"
    )
    norm1 = normalize_command_for_fingerprint(cmd1)
    assert "SecretTokenAlpha" not in norm1
    assert "hunter2" not in norm1
    assert "ghp_" not in norm1
    assert fingerprint_command(cmd1, target_ref="att_1") == fingerprint_command(
        cmd2, target_ref="att_1"
    )


# Probe no_progress never fires during APPROVAL_PENDING or active silent command < overtime.
def test_ac23_no_progress_suppressed_on_approval_pending_and_active_silent_command() -> None:
    cfg = MonitoringConfig(suspected_stall_seconds=60, command_overtime_seconds=300)
    now_ms = 1_000_000_000
    facts = DetectorFacts(
        now_ms=now_ms,
        runtime_healthy=True,
        active_turns=(
            ActiveTurnProgressFact(
                attempt_id="att_apr",
                task_id="task_1",
                run_id="run_1",
                project_id="proj_1",
                turn_id="turn_apr",
                last_progress_at_ms=now_ms - 600_000,
                is_waiting_approval=True,
            ),
            ActiveTurnProgressFact(
                attempt_id="att_cmd",
                task_id="task_2",
                run_id="run_1",
                project_id="proj_1",
                turn_id="turn_cmd",
                last_progress_at_ms=now_ms - 240_000,
                active_command_started_at_ms=now_ms - 240_000,
                active_command_label="cargo test",
            ),
        ),
    )
    findings = evaluate_detectors(facts, cfg)
    assert findings == ()


# Probe CRITICAL alert auto-pause isolation vs STORAGE_ERROR halt via AlertService + ControlService.
async def test_ac23_critical_alert_resolve_preserves_storage_error_halt(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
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
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="p4-iso")

        ctx.alert_service.record_unexpected_change(
            UnexpectedChangeFact(
                target_ref="ws_iso",
                reason="TARGET_DIVERGED",
                project_id=str(proj["id"]),
            )
        )
        alerts = await ctx.alert_service.evaluate_now()
        assert len(alerts) == 1
        assert ctx.alert_service.has_active_auto_pause() is True

        ctx.control_service.halt_admission("STORAGE_ERROR: disk full")
        res = await client.post(
            f"/api/v1/alerts/{alerts[0].id}/actions",
            headers={"Idempotency-Key": "p4-iso-res", "If-Match": str(alerts[0].version)},
            json={"action": "resolve", "reason": "checked"},
        )
        assert res.status_code == 200
        assert ctx.alert_service.has_active_auto_pause() is False
        assert ctx.control_service.admission_halted_reason == "STORAGE_ERROR: disk full"


# Probe Scenario 24.6: QUOTA clearing does NOT auto-resume while Emergency Stop is active.
async def test_s24_6_quota_clearing_does_not_auto_resume_during_emergency_stop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []
    adapter = FakeReplayAdapter(scripts=[FakeTurnScript(agent_text="ok")])
    current_rate_limit = RateLimitSnapshot(
        limit_id="codex",
        ordinary_usage_allowed=False,
        primary=RateLimitWindow(
            used_percent=100,
            window_duration_mins=300,
            resets_at=int((datetime.now(UTC) + timedelta(minutes=10)).timestamp()),
        ),
        observed_at=datetime.now(UTC),
    )

    async def _mock_rate_limits() -> RateLimitSnapshot | None:
        return current_rate_limit

    monkeypatch.setattr(adapter, "read_rate_limits", _mock_rate_limits)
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
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="p4-qestop")
        assert ctx.runtime_service.is_quota_exhausted is True

        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "p4-qestop-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "q-estop",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "t1",
                            "title": "Blocked by QUOTA then ESTOP",
                            "objective": "Stay READY",
                            "scope": {"workspaceMode": "read-only"},
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "p4-qestop-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test quota + estop",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        await ctx.scheduler_service.tick_schedule()
        tasks_before = await ctx.tasks.list_tasks(run_id=run_id)
        assert tasks_before[0].status is TaskStatus.READY

        # Activate Emergency Stop while QUOTA is still exhausted.
        estop_resp = await client.post(
            "/api/v1/control/emergency-stop",
            headers={"Idempotency-Key": "p4-qestop-on"},
            json={"reason": "operator halt"},
        )
        assert estop_resp.status_code == 200

        # Clear QUOTA -> must NOT auto-resume because Emergency Stop is active.
        current_rate_limit = RateLimitSnapshot(
            limit_id="codex",
            ordinary_usage_allowed=True,
            primary=RateLimitWindow(
                used_percent=12,
                window_duration_mins=300,
                resets_at=int((datetime.now(UTC) + timedelta(minutes=300)).timestamp()),
            ),
            observed_at=datetime.now(UTC),
        )
        await ctx.runtime_service.refresh_rate_limits(force=True)
        await asyncio.sleep(0.1)
        await ctx.scheduler_service.tick_schedule()
        tasks_mid = await ctx.tasks.list_tasks(run_id=run_id)
        assert ctx.runtime_service.is_quota_exhausted is False
        assert tasks_mid[0].status is TaskStatus.READY
        assert await ctx.tasks.get_active_attempt_for_task(tasks_mid[0].id) is None

        # Only after explicit /control/re-enable does scheduler dispatch.
        re_resp = await client.post(
            "/api/v1/control/re-enable",
            headers={"Idempotency-Key": "p4-qestop-off"},
            json={"reason": "safe to resume"},
        )
        assert re_resp.status_code == 200
        await ctx.scheduler_service.tick_schedule()
        assert await ctx.tasks.get_active_attempt_for_task(tasks_mid[0].id) is not None


# Probe IsolatedNoNativeHost recovers when its isolated agents.enabled=false child exits.
async def test_g06_isolated_no_native_host_recovers_after_child_exit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo_path = tmp_path / "repo"
    head_sha = _init_git_repo(repo_path)
    manifest = load_compat_manifest()

    async def _fake_probe(
        _binary: str,
        *,
        env: dict[str, str],
    ) -> tuple[str, str, set[str]]:
        _ = env
        return (
            manifest.codex.pinned_version,
            manifest.codex.schema_fingerprint,
            set(CORE_CLIENT_METHODS) | set(CORE_SERVER_SIGNALS),
        )

    monkeypatch.setattr(stdio_adapter_mod, "probe_codex_binary", _fake_probe)

    fake_codex = tmp_path / "fake_codex.py"
    exit_once_marker = tmp_path / "exit_once.marker"
    fake_codex.write_text(
        f"""#!/usr/bin/env python3
import json, pathlib, sys
args = sys.argv[1:]
marker = pathlib.Path({str(exit_once_marker)!r})
if args[:2] == ["login", "status"]:
    sys.exit(0)
if args[:1] == ["--version"]:
    print("codex-cli {manifest.codex.pinned_version}")
    sys.exit(0)
if args[:2] == ["app-server", "--stdio"]:
    for line in sys.stdin:
        msg = json.loads(line)
        mid = msg.get("id")
        method = msg.get("method")
        if method == "initialize":
            res_obj = {{"userAgent": "codex/{manifest.codex.pinned_version}"}}
            sys.stdout.write(json.dumps({{"id": mid, "result": res_obj}}) + "\\n")
        elif method == "account/read":
            sys.stdout.write(
                json.dumps(
                    {{
                        "id": mid,
                        "result": {{
                            "account": {{"email": "a@b.c", "planType": "plus"}},
                            "requiresOpenaiAuth": True,
                        }},
                    }}
                )
                + "\\n"
            )
        elif method == "account/rateLimits/read":
            sys.stdout.write(
                json.dumps(
                    {{
                        "id": mid,
                        "result": {{
                            "rateLimits": {{
                                "primary": {{
                                    "usedPercent": 10,
                                    "windowDurationMins": 300,
                                    "resetsAt": 0,
                                }},
                            }},
                            "ordinaryUsageAllowed": True,
                        }},
                    }}
                )
                + "\\n"
            )
        elif method == "thread/start":
            res_obj = {{"thread": {{"id": "thr_iso_1"}}}}
            sys.stdout.write(json.dumps({{"id": mid, "result": res_obj}}) + "\\n")
        elif method == "turn/start":
            res_obj = {{"turn": {{"id": "turn_iso_1"}}}}
            sys.stdout.write(json.dumps({{"id": mid, "result": res_obj}}) + "\\n")
            sys.stdout.write(
                json.dumps(
                    {{
                        "method": "item/completed",
                        "params": {{
                            "threadId": "thr_iso_1",
                            "turnId": "turn_iso_1",
                            "item": {{
                                "type": "agentMessage",
                                "text": json.dumps({{"summary": "ok", "findings": []}}),
                            }},
                        }},
                    }}
                )
                + "\\n"
            )
            sys.stdout.write(
                json.dumps(
                    {{
                        "method": "turn/completed",
                        "params": {{
                            "threadId": "thr_iso_1",
                            "turnId": "turn_iso_1",
                            "turn": {{"id": "turn_iso_1", "status": "completed"}},
                        }},
                    }}
                )
                + "\\n"
            )
            sys.stdout.flush()
            if not marker.exists():
                marker.write_text("exited", encoding="utf-8")
                sys.exit(0)
        elif mid is not None:
            sys.stdout.write(json.dumps({{"id": mid, "result": {{}}}}) + "\\n")
        sys.stdout.flush()
    sys.exit(0)
""",
        encoding="utf-8",
    )
    fake_codex.chmod(0o755)

    main_adapter = StdioCodexAdapter(
        binary=str(fake_codex),
        enable_native_delegation=True,
        probe_schema_on_connect=False,
    )
    cfg = DiacheirisiConfig(
        runtime=RuntimeConfig(binary=str(fake_codex)),
        multi_agent=MultiAgentConfig(default_mode="native", native_delegation_default=True),
    )
    pairing_urls: list[str] = []
    app = create_app(
        cfg,
        adapter=main_adapter,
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
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="p4-iso-rec")
        async with ctx.db.write_tx() as tx:
            goal = await ctx.projects.create_goal(tx, project_id=str(proj["id"]), user_request="t")
            run = await ctx.projects.create_run(
                tx,
                project_id=str(proj["id"]),
                goal_id=goal.id,
                base_sha=head_sha,
                target_ref="main",
                approval_profile=ApprovalProfile.BALANCED,
            )

        g1 = await ctx.reviewer_service.run_review(
            project_id=str(proj["id"]),
            run_id=run.id,
            worktree_path=repo_path,
            base_sha=head_sha,
            candidate_sha=head_sha,
            objective="first review",
        )
        assert g1.result == GateResult.PASS.value
        # First review exited the isolated agents.enabled=false child right after completion.
        await asyncio.sleep(0.05)

        g2 = await ctx.reviewer_service.run_review(
            project_id=str(proj["id"]),
            run_id=run.id,
            worktree_path=repo_path,
            base_sha=head_sha,
            candidate_sha=head_sha,
            objective="second review after helper crash",
        )
        assert g2.result == GateResult.PASS.value


# Probe failed-turn quota error latches quota_exhausted before SchedulerService retries task.
async def test_g05_failed_turn_quota_latches_before_scheduler_retry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []
    adapter = FakeReplayAdapter(
        config=FakeScenarioConfig(rate_limit_used_percent=20),
        scripts=[
            FakeTurnScript(final_status="failed", agent_text="rate limited"),
            FakeTurnScript(final_status="completed", agent_text="should not retry"),
        ],
    )
    orig_read_rl = adapter.read_rate_limits

    async def _slow_rate_limits() -> RateLimitSnapshot | None:
        await asyncio.sleep(0.15)
        return await orig_read_rl()

    monkeypatch.setattr(adapter, "read_rate_limits", _slow_rate_limits)

    orig_events = adapter.events

    async def _events_with_quota_error() -> AsyncIterator[RuntimeEvent]:
        async for ev in orig_events():
            if ev.method == "turn/completed":
                params = cast("dict[str, object]", ev.payload["params"])
                turn_obj = cast("dict[str, object]", params["turn"])
                turn_obj["error"] = {
                    "message": "Usage limit exceeded (429)",
                    "codexErrorInfo": "UsageLimitExceeded",
                }
            yield ev

    monkeypatch.setattr(adapter, "events", _events_with_quota_error)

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
        await _pair_client(client, pairing_urls)
        ctx = cast("AppContext", app.state.ctx)
        proj = await _create_trusted_project(client, repo_path, key_prefix="p4-qrace")
        wf = await client.post(
            "/api/v1/workflows",
            headers={"Idempotency-Key": "p4-qrace-wf"},
            json={
                "projectId": proj["id"],
                "definition": {
                    "name": "q-race",
                    "policy": {"approvalProfile": "balanced"},
                    "tasks": [
                        {
                            "logicalKey": "t1",
                            "title": "Quota fail task",
                            "objective": "Must not retry into exhausted quota",
                            "scope": {"workspaceMode": "read-only"},
                            "budget": {"maxAttempts": 2},
                        }
                    ],
                },
            },
        )
        run_resp = await client.post(
            "/api/v1/runs",
            headers={"Idempotency-Key": "p4-qrace-run"},
            json={
                "projectId": proj["id"],
                "workflowDefinitionId": wf.json()["workflow"]["id"],
                "goalRequest": "Test failed turn quota race",
                "autoStart": True,
            },
        )
        run_id = str(run_resp.json()["run"]["id"])
        await ctx.scheduler_service.tick_schedule()
        await _wait_until(
            lambda: asyncio.sleep(0, result=ctx.runtime_service.is_quota_exhausted),
            desc="quota exhausted",
        )
        await asyncio.sleep(0.1)
        tasks = await ctx.tasks.list_tasks(run_id=run_id)
        atts = await ctx.tasks.list_attempts_for_task(tasks[0].id)
        assert len(atts) == 1
        assert atts[0].state is AttemptState.FAILED


# Probe ObservedLogWatcher truncate-to-0 -> poll -> refill larger than old offset.
def test_ac33_observed_watcher_truncate_to_empty_poll_then_refill_larger(tmp_path: Path) -> None:
    log_file = tmp_path / "rollout.jsonl"
    first = json.dumps({"type": "session_meta", "payload": {"id": "thr_1", "title": "first"}})
    log_file.write_text(first + "\n", encoding="utf-8")

    watcher = ObservedLogWatcher(tmp_path)
    res1 = watcher.poll(now_ms=1000)
    assert len(res1.sessions) == 1
    assert res1.sessions[0].codex_thread_id == "thr_1"
    old_size = log_file.stat().st_size

    # Truncate in-place to 0 bytes and poll while empty.
    log_file.write_bytes(b"")
    watcher.poll(now_ms=2000)

    # Refill same inode past old_size; watcher must still read new session_meta from byte 0.
    second = json.dumps({"type": "session_meta", "payload": {"id": "thr_2", "title": "second"}})
    log_file.write_text(second + "\n" + (" " * (old_size + 100)) + "\n", encoding="utf-8")
    res3 = watcher.poll(now_ms=3000)
    assert [s.codex_thread_id for s in res3.sessions] == ["thr_2"]
