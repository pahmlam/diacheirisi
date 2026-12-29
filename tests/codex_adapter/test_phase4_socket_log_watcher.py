"""Contract and unit tests for SocketCodexAdapter (AC-58), ObservedLogWatcher, and wire."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import cast

import pytest
from websockets.asyncio.server import ServerConnection, unix_serve

from diacheirisi.codex_adapter._socket_transport import (
    DetachedHostOwnershipMarker,
    read_proc_start_time_ticks,
    verify_detached_host_ownership,
)
from diacheirisi.codex_adapter._wire import (
    build_native_delegation_cli_args,
    derive_account_scope,
    extract_collab_agent_tool_call,
    extract_subagent_activity,
    summarize_thread_snapshot_usage,
)
from diacheirisi.codex_adapter.capability import build_runtime_capabilities, require_capability
from diacheirisi.codex_adapter.log_watcher import ObservedLogWatcher
from diacheirisi.codex_adapter.protocol import (
    Decision,
    ThreadRef,
    ThreadSnapshot,
    TurnSummary,
)
from diacheirisi.codex_adapter.socket_adapter import SocketCodexAdapter
from diacheirisi.codex_protocol.fingerprint import load_compat_manifest
from diacheirisi.schemas.enums import (
    ApprovalDecisionChoice,
    CapabilityState,
    ExternalSessionOrigin,
    RuntimeHostMode,
    SessionCompleteness,
)
from diacheirisi.schemas.errors import StateConflictError, UnsupportedCapabilityError


# Create a synthetic /proc/<pid> tree matching a detached `codex app-server` process.
def _write_fake_proc(
    proc_root: Path,
    *,
    pid: int,
    ticks: str,
    cmdline_args: tuple[str, ...],
    comm: str = "codex (app)",
) -> None:
    pid_dir = proc_root / str(pid)
    pid_dir.mkdir(parents=True, exist_ok=True)
    # 19 fields after `)` before starttime (index 19).
    fields_after_comm = ["S", *["0"] * 18, ticks, "0", "0"]
    (pid_dir / "stat").write_text(
        f"{pid} ({comm}) {' '.join(fields_after_comm)}\n",
        encoding="utf-8",
    )
    (pid_dir / "cmdline").write_bytes(
        b"\x00".join(a.encode("utf-8") for a in cmdline_args) + b"\x00"
    )


# Verify AC-58 offline RFC 6455 UDS-WebSocket connect, disconnect, reconnect, resume, and replay.
async def test_ac58_socket_adapter_uds_ws_contract_reconnect_and_approval_replay(
    tmp_path: Path,
) -> None:
    runtime_dir = tmp_path / "runtime"
    runtime_dir.mkdir(mode=0o700)
    socket_path = runtime_dir / "codex.sock"
    proc_root = tmp_path / "proc"
    pid = os.getpid()
    ticks = "987654321"
    _write_fake_proc(
        proc_root,
        pid=pid,
        ticks=ticks,
        cmdline_args=("codex", "app-server", "--listen", f"unix://{socket_path}"),
    )

    account_raw: dict[str, object] = {
        "requiresOpenaiAuth": True,
        "account": {"type": "chatgpt", "planType": "team"},
        "workspaceRouting": {"chatgptAccountId": "ws_acct_p4"},
    }
    account_scope = derive_account_scope(account_raw)
    manifest = load_compat_manifest()
    pinned_ver = manifest.codex.pinned_version

    connections_seen = 0
    methods_seen: list[str] = []
    approval_replies: list[dict[str, object]] = []
    server_alive = True

    async def _handler(ws: ServerConnection) -> None:
        nonlocal connections_seen
        connections_seen += 1
        conn_no = connections_seen
        async for raw_msg in ws:
            text = raw_msg.decode("utf-8") if isinstance(raw_msg, bytes) else raw_msg
            msg = cast("dict[str, object]", json.loads(text))
            method = msg.get("method")
            req_id = msg.get("id")
            if isinstance(method, str):
                methods_seen.append(method)
            elif isinstance(req_id, int | str) and req_id == "srv_apr_99":
                approval_replies.append(msg)
                continue

            if method == "initialize" and req_id is not None:
                ua = f"codex/{pinned_ver}"
                await ws.send(json.dumps({"id": req_id, "result": {"userAgent": ua}}))
            elif method == "account/read" and req_id is not None:
                await ws.send(json.dumps({"id": req_id, "result": account_raw}))
            elif method == "thread/read" and req_id is not None:
                await ws.send(
                    json.dumps(
                        {
                            "id": req_id,
                            "result": {
                                "thread": {
                                    "id": "codex_thr_surviving",
                                    "status": "active",
                                    "cwd": "/tmp/wt",
                                    "turns": [
                                        {
                                            "id": "codex_trn_live",
                                            "status": "inProgress",
                                            "items": [],
                                        }
                                    ],
                                }
                            },
                        }
                    )
                )
            elif method == "thread/resume" and req_id is not None:
                await ws.send(
                    json.dumps(
                        {
                            "id": req_id,
                            "result": {
                                "thread": {
                                    "id": "codex_thr_surviving",
                                    "status": "active",
                                    "cwd": "/tmp/wt",
                                    "turns": [
                                        {
                                            "id": "codex_trn_live",
                                            "status": "inProgress",
                                            "items": [],
                                        }
                                    ],
                                }
                            },
                        }
                    )
                )
                if conn_no >= 2:
                    await ws.send(
                        json.dumps(
                            {
                                "id": "srv_apr_99",
                                "method": "item/commandExecution/requestApproval",
                                "params": {
                                    "threadId": "codex_thr_surviving",
                                    "turnId": "codex_trn_live",
                                    "itemId": "itm_99",
                                    "command": "pytest -q",
                                    "cwd": "/tmp/wt",
                                    "availableDecisions": ["accept", "decline"],
                                },
                            }
                        )
                    )

    async with unix_serve(_handler, path=str(socket_path)):
        os.chmod(socket_path, 0o600)
        marker = DetachedHostOwnershipMarker(
            pid=pid,
            process_start_time_ticks=ticks,
            socket_path=str(socket_path),
            ownership_nonce="nonce_p4_01",
            account_scope=account_scope,
        )

        # 1. First connection seeds generation 1 and verifies 5-point ownership marker.
        adapter1 = SocketCodexAdapter(
            data_dir=tmp_path,
            socket_path=socket_path,
            probe_schema_on_connect=False,
            compat_manifest=manifest,
            initial_generation=0,
            attach_marker=marker,
            expected_account_scope=account_scope,
            os_name="linux",
            proc_root=proc_root,
        )
        caps = await adapter1.connect()
        assert caps.host_mode is RuntimeHostMode.DETACHED_SOCKET
        assert caps.entries["host.detachedSocket"].state is CapabilityState.SUPPORTED
        health1 = await adapter1.health()
        assert health1.healthy is True
        assert health1.connection_generation == 1

        # 2. disconnect() closes WS client ONLY; server remains alive for reconnect.
        await adapter1.disconnect()
        assert server_alive is True
        assert socket_path.exists()

        # 3. Reconnect with initial_generation=1 -> generation becomes 2 (max_gen + 1).
        adapter2 = SocketCodexAdapter(
            data_dir=tmp_path,
            socket_path=socket_path,
            probe_schema_on_connect=False,
            compat_manifest=manifest,
            initial_generation=1,
            attach_marker=marker,
            expected_account_scope=account_scope,
            os_name="linux",
            proc_root=proc_root,
        )
        await adapter2.connect()
        health2 = await adapter2.health()
        assert health2.healthy is True
        assert health2.connection_generation == 2

        ref = ThreadRef(
            runtime_identity=adapter2.runtime_identity,
            account_scope=account_scope,
            thread_id="codex_thr_surviving",
            connection_generation=2,
        )
        read_snap = await adapter2.read_thread(ref, include_turns=True)
        assert read_snap.turns[0].turn_id == "codex_trn_live"
        assert read_snap.turns[0].status == "inProgress"

        resume_snap = await adapter2.resume_thread(ref)
        assert resume_snap.turns[0].status == "inProgress"

        # 4. Await replayed approval server request on generation 2 and respond.
        replayed_req = None
        async for ev in adapter2.events():
            if ev.kind == "server_request":
                replayed_req = ev.request_ref
                break
        assert replayed_req is not None
        assert replayed_req.connection_generation == 2
        assert replayed_req.native_request_id == "srv_apr_99"
        await adapter2.respond_to_request(
            replayed_req, Decision(choice=ApprovalDecisionChoice.ALLOW_ONCE)
        )
        await asyncio.sleep(0.05)
        assert approval_replies == [{"id": "srv_apr_99", "result": {"decision": "accept"}}]
        assert "thread/read" in methods_seen
        assert "thread/resume" in methods_seen
        await adapter2.disconnect()


# Verify AC-58 marker mismatch and non-Linux rejection fail closed before attaching.
async def test_ac58_ownership_marker_mismatch_and_non_linux_rejection(tmp_path: Path) -> None:
    runtime_dir = tmp_path / "runtime"
    runtime_dir.mkdir(mode=0o700)
    socket_path = runtime_dir / "codex.sock"
    proc_root = tmp_path / "proc"
    pid = os.getpid()
    _write_fake_proc(
        proc_root,
        pid=pid,
        ticks="55555",
        cmdline_args=("codex", "app-server", "--listen", f"unix://{socket_path}"),
        comm="codex (v1) helper",
    )
    # Parentheses/spaces in comm must parse starttime accurately.
    assert read_proc_start_time_ticks(pid, proc_root=proc_root) == "55555"

    async def _noop(ws: ServerConnection) -> None:
        await ws.wait_closed()

    async with unix_serve(_noop, path=str(socket_path)):
        os.chmod(socket_path, 0o600)
        good = DetachedHostOwnershipMarker(
            pid=pid,
            process_start_time_ticks="55555",
            socket_path=str(socket_path),
            ownership_nonce="nonce_ok",
            account_scope="acct_ok",
        )
        assert verify_detached_host_ownership(good, proc_root=proc_root) == (True, None)

        bad_ticks = DetachedHostOwnershipMarker(
            pid=pid,
            process_start_time_ticks="99999",
            socket_path=str(socket_path),
            ownership_nonce="nonce_ok",
            account_scope="acct_ok",
        )
        ok_ticks, reason_ticks = verify_detached_host_ownership(bad_ticks, proc_root=proc_root)
        assert ok_ticks is False and reason_ticks is not None and "start time" in reason_ticks

        bad_scope = DetachedHostOwnershipMarker(
            pid=pid,
            process_start_time_ticks="55555",
            socket_path=str(socket_path),
            ownership_nonce="nonce_ok",
            account_scope="acct_other",
        )
        ok_scope, _ = verify_detached_host_ownership(
            bad_scope, expected_account_scope="acct_ok", proc_root=proc_root
        )
        assert ok_scope is False

        adapter_bad = SocketCodexAdapter(
            data_dir=tmp_path,
            socket_path=socket_path,
            probe_schema_on_connect=False,
            compat_manifest=load_compat_manifest(),
            attach_marker=bad_ticks,
            expected_account_scope="acct_ok",
            os_name="linux",
            proc_root=proc_root,
        )
        with pytest.raises(StateConflictError):
            await adapter_bad.connect()

        # Unsafe group-readable permissions on Unix socket fail closed.
        os.chmod(socket_path, 0o644)
        ok_perm, reason_perm = verify_detached_host_ownership(good, proc_root=proc_root)
        assert ok_perm is False and reason_perm is not None and "permissions" in reason_perm

        adapter_darwin = SocketCodexAdapter(
            data_dir=tmp_path,
            socket_path=socket_path,
            probe_schema_on_connect=False,
            os_name="darwin",
        )
        with pytest.raises(UnsupportedCapabilityError):
            await adapter_darwin.connect()


# Verify AC-33 ObservedLogWatcher tails incrementally, handles partial/rotation/truncation/errors.
def test_ac33_observed_log_watcher_tailing_rotation_truncation_and_parse_disable(
    tmp_path: Path,
) -> None:
    logs_root = tmp_path / "sessions"
    day_dir = logs_root / "2026" / "07" / "01"
    day_dir.mkdir(parents=True)
    log_file = day_dir / "rollout-001.jsonl"

    line_meta = json.dumps(
        {
            "type": "session_meta",
            "timestamp": "2026-07-01T10:00:00Z",
            "payload": {
                "id": "obs_thr_1",
                "cwd": "/tmp/ext",
                "title": "Bearer sk-proj-1234567890abcdef123456 external work",
            },
        }
    )
    line_start = json.dumps(
        {
            "type": "event_msg",
            "timestamp": "2026-07-01T10:00:05Z",
            "payload": {"type": "task_started", "turn_id": "t_1"},
        }
    )
    line_usage = json.dumps(
        {
            "type": "event_msg",
            "timestamp": "2026-07-01T10:00:10Z",
            "payload": {
                "type": "token_count",
                "info": {
                    "total_token_usage": {
                        "input_tokens": 400,
                        "cached_input_tokens": 100,
                        "output_tokens": 50,
                        "total_tokens": 450,
                    },
                    "last_token_usage": {
                        "input_tokens": 400,
                        "cached_input_tokens": 100,
                        "output_tokens": 50,
                        "total_tokens": 450,
                    },
                },
            },
        }
    )
    line_end = json.dumps(
        {
            "type": "event_msg",
            "timestamp": "2026-07-01T10:00:12Z",
            "payload": {"type": "task_complete", "turn_id": "t_1"},
        }
    )

    # Write partial line without trailing newline first; buffer without failing.
    partial_prefix = line_meta[:25]
    partial_rest = line_meta[25:]
    log_file.write_text(partial_prefix, encoding="utf-8")

    watcher = ObservedLogWatcher(logs_root, max_partial_line_bytes=1024, max_consecutive_errors=2)
    res1 = watcher.poll(now_ms=10_000)
    assert res1.sessions == ()
    assert watcher.cursors[str(log_file)].partial_line_buffer == partial_prefix

    # Append remainder + start + usage + duplicate usage + end.
    with log_file.open("a", encoding="utf-8") as fh:
        fh.write(f"{partial_rest}\n{line_start}\n{line_usage}\n{line_usage}\n{line_end}\n")

    res2 = watcher.poll(now_ms=20_000)
    assert len(res2.sessions) == 1
    snap = res2.sessions[0]
    assert snap.origin is ExternalSessionOrigin.OBSERVED
    assert snap.included_in_managed_quota is False
    assert snap.codex_thread_id == "obs_thr_1"
    assert snap.completeness is SessionCompleteness.COMPLETE
    assert snap.turn_count == 1
    assert snap.observed_total_tokens == 450
    assert "sk-proj-" not in (snap.title_preview or "")
    assert "[REDACTED]" in (snap.title_preview or "")

    # File truncation (smaller st_size than byte_offset) resets offset cleanly.
    log_file.write_text(f"{line_meta}\n", encoding="utf-8")
    res_trunc = watcher.poll(now_ms=30_000)
    assert len(res_trunc.sessions) == 1
    assert res_trunc.sessions[0].completeness is SessionCompleteness.PARTIAL

    # Inode rotation resets cursor cleanly.
    line_meta_2 = json.dumps(
        {
            "type": "session_meta",
            "timestamp": "2026-07-01T10:05:00Z",
            "payload": {"id": "obs_thr_2", "cwd": "/tmp/ext", "title": "Rotated session"},
        }
    )
    rotated_tmp = day_dir / "rollout-new.jsonl"
    rotated_tmp.write_text(
        f"{line_meta_2}\n{line_start}\n{line_usage}\n{line_end}\n", encoding="utf-8"
    )
    os.replace(rotated_tmp, log_file)
    res_rot = watcher.poll(now_ms=40_000)
    assert len(res_rot.sessions) == 1
    assert res_rot.sessions[0].codex_thread_id == "obs_thr_2"
    assert res_rot.sessions[0].completeness is SessionCompleteness.COMPLETE

    # Oversized partial line (> max_partial_line_bytes) sets PARSE_ERROR without mutating file.
    oversized_content = log_file.read_text(encoding="utf-8") + ("x" * 2048)
    log_file.write_text(oversized_content, encoding="utf-8")
    size_before = log_file.stat().st_size
    res_big = watcher.poll(now_ms=50_000)
    assert log_file.stat().st_size == size_before
    assert watcher.cursors[str(log_file)].parser_status == "PARSE_ERROR"
    assert res_big.sessions[0].completeness is SessionCompleteness.UNRELIABLE

    # Consecutive malformed JSON lines disable watcher cleanly without mutating the file.
    with log_file.open("a", encoding="utf-8") as fh:
        fh.write("\n{bad_json_1\n{bad_json_2\n")
    size_malformed = log_file.stat().st_size
    res_err = watcher.poll(now_ms=60_000)
    assert log_file.stat().st_size == size_malformed
    assert res_err.disabled is True
    assert watcher.is_disabled is True
    assert watcher.cursors[str(log_file)].parser_status == "DISABLED"


# Verify AC-33 ObservedLogWatcher rehydrates state from byte_offset > 0 and persists DISABLED.
def test_ac33_observed_log_watcher_rehydrates_on_restart_and_persists_disabled(
    tmp_path: Path,
) -> None:
    logs_root = tmp_path / "sessions"
    logs_root.mkdir(parents=True)
    active_file = logs_root / "rollout-active.jsonl"
    untouched_file = logs_root / "rollout-untouched.jsonl"

    meta = json.dumps(
        {
            "type": "session_meta",
            "timestamp": "2026-07-01T10:00:00Z",
            "payload": {"id": "obs_thr_rehydrate", "cwd": "/tmp/ext", "title": "Persistent work"},
        }
    )
    t1_start = json.dumps(
        {
            "type": "event_msg",
            "timestamp": "2026-07-01T10:00:05Z",
            "payload": {"type": "task_started", "turn_id": "t_1"},
        }
    )
    t1_usage = json.dumps(
        {
            "type": "event_msg",
            "timestamp": "2026-07-01T10:00:08Z",
            "payload": {
                "type": "token_count",
                "info": {
                    "total_token_usage": {
                        "input_tokens": 300,
                        "cached_input_tokens": 50,
                        "output_tokens": 100,
                        "total_tokens": 400,
                    }
                },
            },
        }
    )
    t1_end = json.dumps(
        {
            "type": "event_msg",
            "timestamp": "2026-07-01T10:00:10Z",
            "payload": {"type": "task_complete", "turn_id": "t_1"},
        }
    )
    untouched_meta = json.dumps(
        {
            "type": "session_meta",
            "timestamp": "2026-07-01T09:00:00Z",
            "payload": {"id": "obs_thr_untouched", "title": "Idle log"},
        }
    )

    active_file.write_text(f"{meta}\n{t1_start}\n{t1_usage}\n{t1_end}\n", encoding="utf-8")
    untouched_file.write_text(f"{untouched_meta}\n", encoding="utf-8")

    watcher1 = ObservedLogWatcher(logs_root)
    res1 = watcher1.poll(now_ms=10_000)
    assert len(res1.sessions) == 2
    active_cursor = watcher1.cursors[str(active_file)]
    assert active_cursor.byte_offset > 0

    # Restart with persisted cursors; untouched files with matching size/inode are skipped.
    watcher2 = ObservedLogWatcher(logs_root, initial_cursors=res1.cursors)
    res_idle = watcher2.poll(now_ms=15_000)
    assert res_idle.sessions == ()

    # Append a second turn; watcher2 replays from byte 0 to preserve session_meta and turn 1.
    t2_start = json.dumps(
        {
            "type": "event_msg",
            "timestamp": "2026-07-01T10:01:00Z",
            "payload": {"type": "task_started", "turn_id": "t_2"},
        }
    )
    t2_usage = json.dumps(
        {
            "type": "event_msg",
            "timestamp": "2026-07-01T10:01:05Z",
            "payload": {
                "type": "token_count",
                "info": {
                    "total_token_usage": {
                        "input_tokens": 700,
                        "cached_input_tokens": 200,
                        "output_tokens": 200,
                        "total_tokens": 900,
                    }
                },
            },
        }
    )
    t2_end = json.dumps(
        {
            "type": "event_msg",
            "timestamp": "2026-07-01T10:01:10Z",
            "payload": {"type": "task_complete", "turn_id": "t_2"},
        }
    )
    with active_file.open("a", encoding="utf-8") as fh:
        fh.write(f"{t2_start}\n{t2_usage}\n{t2_end}\n")

    res2 = watcher2.poll(now_ms=20_000)
    assert len(res2.sessions) == 1
    snap2 = res2.sessions[0]
    assert snap2.codex_thread_id == "obs_thr_rehydrate"
    assert snap2.title_preview == "Persistent work"
    assert snap2.turn_count == 2
    assert snap2.observed_total_tokens == 900
    assert snap2.completeness is SessionCompleteness.COMPLETE

    # Consecutive parse errors persist parser_status="DISABLED" across watcher re-instantiation.
    with active_file.open("a", encoding="utf-8") as fh:
        fh.write("{bad_1\n{bad_2\n{bad_3\n")
    res_disabled = watcher2.poll(now_ms=30_000)
    assert res_disabled.disabled is True
    assert watcher2.is_disabled is True
    assert watcher2.cursors[str(active_file)].parser_status == "DISABLED"

    watcher3 = ObservedLogWatcher(logs_root, initial_cursors=res_disabled.cursors)
    assert watcher3.is_disabled is True
    res3 = watcher3.poll(now_ms=40_000)
    assert res3.disabled is True
    assert res3.sessions == ()


# Verify _wire subagent/collab extractors, CLI flags, and capability states (including OFF).
def test_wire_subagent_extractors_and_capability_matrix() -> None:
    sub = extract_subagent_activity(
        {
            "id": "itm_sub",
            "type": "subAgentActivity",
            "agentThreadId": "codex_sub_1",
            "agentPath": "root/worker-a",
            "kind": "started",
            "model": "gpt-5",
            "reasoningEffort": "medium",
            "startedAtMs": 1000,
        }
    )
    assert sub is not None
    assert sub.agent_thread_id == "codex_sub_1"
    assert sub.agent_path == "root/worker-a"
    assert sub.kind == "started"

    collab = extract_collab_agent_tool_call(
        {
            "id": "itm_col",
            "type": "collabAgentToolCall",
            "senderThreadId": "codex_root",
            "receiverThreadIds": ["codex_sub_1", "codex_sub_2"],
            "tool": "spawn_agent",
            "status": "completed",
            "agentsStates": {"codex_sub_1": {"status": "completed"}},
        }
    )
    assert collab is not None
    assert collab.receiver_thread_ids == ("codex_sub_1", "codex_sub_2")
    assert collab.tool == "spawn_agent"

    snap_usage = summarize_thread_snapshot_usage(
        ThreadSnapshot(
            ref=ThreadRef(
                runtime_identity="codex-fake",
                account_scope="acct_1",
                thread_id="t1",
                connection_generation=1,
            ),
            status="idle",
            turns=(
                TurnSummary(
                    turn_id="trn_1",
                    status="completed",
                    items=(
                        {
                            "type": "tokenUsage",
                            "tokenUsage": {
                                "last": {
                                    "inputTokens": 200,
                                    "cachedInputTokens": 80,
                                    "outputTokens": 40,
                                    "totalTokens": 240,
                                }
                            },
                        },
                    ),
                ),
            ),
        )
    )
    assert snap_usage == {
        "turn_count": 1,
        "input_tokens": 200,
        "cached_input_tokens": 80,
        "output_tokens": 40,
        "total_tokens": 240,
    }

    assert build_native_delegation_cli_args(enable_native_delegation=False) == [
        "-c",
        "agents.enabled=false",
    ]
    assert build_native_delegation_cli_args(
        enable_native_delegation=True, max_concurrent_threads=3, max_depth=2
    ) == [
        "-c",
        "agents.enabled=true",
        "-c",
        "agents.max_concurrent_threads_per_session=3",
        "-c",
        "agents.max_depth=2",
    ]

    manifest = load_compat_manifest()
    caps_off = build_runtime_capabilities(
        runtime_version=manifest.codex.pinned_version,
        schema_fingerprint=manifest.codex.schema_fingerprint,
        host_mode=RuntimeHostMode.STDIO_CHILD,
        manifest=manifest,
        os_name="linux",
        allow_observed_sessions=False,
        os_notifications_enabled=False,
    )
    assert caps_off.entries["host.detachedSocket"].state is CapabilityState.SUPPORTED
    assert caps_off.entries["sessions.imported"].state is CapabilityState.SUPPORTED
    assert caps_off.entries["nativeDelegation.enforceLimits"].state is CapabilityState.SUPPORTED
    assert caps_off.entries["sessions.observed"].state is CapabilityState.OFF
    assert caps_off.entries["notifications.os"].state is CapabilityState.OFF
    with pytest.raises(UnsupportedCapabilityError):
        require_capability(caps_off, "sessions.observed")

    caps_macos = build_runtime_capabilities(
        runtime_version=manifest.codex.pinned_version,
        schema_fingerprint=manifest.codex.schema_fingerprint,
        host_mode=RuntimeHostMode.STDIO_CHILD,
        manifest=manifest,
        os_name="darwin",
        allow_observed_sessions=True,
        os_notifications_enabled=True,
        os_notifier_available=False,
    )
    assert caps_macos.entries["host.detachedSocket"].state is CapabilityState.UNSUPPORTED
    assert caps_macos.entries["sessions.observed"].state is CapabilityState.SUPPORTED
    assert caps_macos.entries["notifications.os"].state is CapabilityState.RESTRICTED


# Verify ObservedLogWatcher skips symlinks pointing outside observed_logs_root.
def test_observed_log_watcher_blocks_symlink_escape_outside_root(tmp_path: Path) -> None:
    logs_root = tmp_path / "observed_logs"
    logs_root.mkdir()
    outside_dir = tmp_path / "outside"
    outside_dir.mkdir()
    outside_log = outside_dir / "secret.jsonl"
    outside_log.write_text(
        json.dumps(
            {
                "type": "session_meta",
                "timestamp": "2026-07-01T10:00:00Z",
                "payload": {"id": "obs_escape_attempt", "title": "Should not read"},
            }
        )
        + "\n",
        encoding="utf-8",
    )

    escape_link = logs_root / "escape.jsonl"
    escape_link.symlink_to(outside_log)

    inside_log = logs_root / "inside.jsonl"
    inside_log.write_text(
        json.dumps(
            {
                "type": "session_meta",
                "timestamp": "2026-07-01T10:00:01Z",
                "payload": {"id": "obs_inside_ok", "title": "Safe inside log"},
            }
        )
        + "\n",
        encoding="utf-8",
    )

    watcher = ObservedLogWatcher(logs_root)
    result = watcher.poll(now_ms=10_000)

    assert [s.codex_thread_id for s in result.sessions] == ["obs_inside_ok"]
    assert str(escape_link) not in watcher.cursors
    assert any("escaping root" in warning for warning in result.warnings)
