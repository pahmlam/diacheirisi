"""Manual on-demand Phase 4 live smoke test against real Codex App Server (`codex 0.180.0`)."""

from __future__ import annotations

import asyncio
import os
import subprocess
from pathlib import Path

import pytest

from diacheirisi.codex_adapter.protocol import ThreadQuery, ThreadSpec, TurnInput
from diacheirisi.codex_adapter.socket_adapter import SocketCodexAdapter
from diacheirisi.codex_adapter.stdio_adapter import StdioCodexAdapter
from diacheirisi.codex_protocol.fingerprint import load_compat_manifest
from diacheirisi.schemas.enums import CapabilityState


# Initialize a tiny disposable Git repository for Phase 4 live smoke checks.
def _init_disposable_repo(repo_path: Path) -> None:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi P4 Live Smoke"),
        ("config", "user.email", "p4smoke@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "README.md").write_text("# P4 Live Fixture\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "initial fixture"],
        check=True,
        capture_output=True,
    )


# Verify detached-socket WS-UDS, low-quota turn, and IMPORTED thread/read + thread/list on 0.180.0.
@pytest.mark.live_smoke
async def test_p4_live_smoke_detached_socket_and_imported_read(tmp_path: Path) -> None:
    codex_bin = os.environ.get("DIACHEIRISI_CODEX_BIN", "/home/pahmlam/.local/bin/codex")
    manifest = load_compat_manifest()
    repo_path = tmp_path / "live_p4_repo"
    _init_disposable_repo(repo_path)
    data_dir = tmp_path / "data"

    socket_adapter = SocketCodexAdapter(
        data_dir=data_dir,
        binary=codex_bin,
        request_timeout_seconds=30.0,
        compat_manifest=manifest,
    )
    try:
        caps1 = await socket_adapter.connect()
        assert caps1.runtime_version == manifest.codex.pinned_version
        assert caps1.entries["protocol.schemaMatch"].state is CapabilityState.SUPPORTED
        assert caps1.entries["host.detachedSocket"].state is CapabilityState.SUPPORTED
        assert caps1.entries["sessions.imported"].state is CapabilityState.SUPPORTED

        account1 = await socket_adapter.account_info()
        assert account1.authenticated is True
        assert socket_adapter.host_marker is not None

        thread_ref = await socket_adapter.start_thread(
            ThreadSpec(
                cwd=str(repo_path),
                sandbox="read-only",
                approval_policy="on-request",
                approvals_reviewer="user",
            )
        )
        turn_ref = await socket_adapter.start_turn(
            thread_ref,
            TurnInput(
                text="Reply with the single word OK and do not edit any files.",
                effort="low",
                approvals_reviewer="user",
            ),
        )

        async def _wait_completed() -> None:
            async for event in socket_adapter.events():
                if event.method == "turn/completed" and event.turn_id == turn_ref.turn_id:
                    return

        await asyncio.wait_for(_wait_completed(), timeout=45.0)
        health1 = await socket_adapter.health()
        assert health1.healthy is True
        assert health1.connection_generation >= 1

        # Disconnect client cleanly while detached host remains alive, then terminate it cleanly.
        await socket_adapter.disconnect()
    finally:
        await socket_adapter.terminate_host()

    # Verify IMPORTED read-only capabilities across a fresh runtime connection.
    # Note: codex 0.180.0 `--listen unix://` creates a symlink to /tmp/codex-daemon-<uid>/<hash>,
    # which verify_detached_host_ownership rejects by design, so cross-restart IMPORTED reads
    # are verified via a fresh StdioCodexAdapter session.
    stdio_adapter = StdioCodexAdapter(
        binary=codex_bin,
        request_timeout_seconds=30.0,
        compat_manifest=manifest,
    )
    try:
        caps2 = await stdio_adapter.connect()
        assert caps2.entries["sessions.imported"].state is CapabilityState.SUPPORTED

        snap = await stdio_adapter.read_thread(thread_ref, include_turns=True)
        assert snap.ref.thread_id == thread_ref.thread_id
        assert len(snap.turns) >= 1

        listed_ids: set[str] = set()
        async for item in stdio_adapter.list_threads(ThreadQuery(limit=20, cwd=str(repo_path))):
            listed_ids.add(item.ref.thread_id)
        assert thread_ref.thread_id in listed_ids
    finally:
        await stdio_adapter.disconnect()
