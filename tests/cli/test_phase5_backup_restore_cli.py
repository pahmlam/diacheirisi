"""Tests for Phase 5 `backup`/`restore` CLI, corrupt DB doctor diagnostics, and OS guards."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sqlite3
import stat
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from typer.testing import CliRunner

from diacheirisi.cli import doctor as doctor_mod
from diacheirisi.cli import main as cli_main
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.server.daemon import ensure_secure_data_dir, write_daemon_state
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.database import Database
from diacheirisi.store.migrator import apply_migrations

_RUNNER = CliRunner()


# Verify `diacheirisi backup` and `diacheirisi restore` honor --config custom storage paths.
def test_cli_backup_and_restore_with_custom_config_paths(tmp_path: Path) -> None:
    data_dir = ensure_secure_data_dir(tmp_path / "data")
    custom_db = tmp_path / "custom_storage" / "custom.sqlite"
    custom_art = tmp_path / "custom_storage" / "blobs"
    cfg_path = tmp_path / "diacheirisi.yaml"
    cfg_path.write_text(
        f"schemaVersion: 2\nstorage:\n  database: '{custom_db}'\n  artifacts: '{custom_art}'\n",
        encoding="utf-8",
    )

    async def _seed() -> str:
        async with Database(custom_db) as db:
            await apply_migrations(db)
            store = ArtifactStore(custom_art)
            blob = await store.store_text("cli backup blob", redact=False)
            async with db.write_tx() as tx:
                await store.record_metadata(
                    tx, blob=blob, producer_ref="att_cli", artifact_type="task-report"
                )
            return blob.storage_key

    storage_key = asyncio.run(_seed())

    bkp_res = _RUNNER.invoke(
        cli_main.app,
        ["backup", "--config", str(cfg_path), "--data-dir", str(data_dir), "--json"],
    )
    assert bkp_res.exit_code == 0, bkp_res.output
    bkp_payload = json.loads(bkp_res.stdout)
    backup_dir = Path(str(bkp_payload["backupDir"]))
    assert (backup_dir / "manifest.json").is_file()
    assert int(bkp_payload["artifactCount"]) == 1

    # Corrupt custom DB and wipe blob, then restore via CLI.
    custom_db.write_bytes(b"corrupted bytes")
    (custom_art / storage_key).unlink()

    # Live daemon state must block `diacheirisi restore`.
    write_daemon_state(data_dir, pid=os.getpid(), host="127.0.0.1", port=8765)
    blocked_res = _RUNNER.invoke(
        cli_main.app,
        ["restore", str(backup_dir), "--config", str(cfg_path), "--data-dir", str(data_dir)],
    )
    assert blocked_res.exit_code == 1
    assert "stop" in blocked_res.output.lower()

    (data_dir / "daemon.json").unlink()
    rst_res = _RUNNER.invoke(
        cli_main.app,
        [
            "restore",
            str(backup_dir),
            "--config",
            str(cfg_path),
            "--data-dir",
            str(data_dir),
            "--json",
        ],
    )
    assert rst_res.exit_code == 0, rst_res.output
    rst_payload = json.loads(rst_res.stdout)
    assert Path(str(rst_payload["restoredDbPath"])) == custom_db
    assert int(rst_payload["restoredArtifactCount"]) == 1
    assert (custom_art / storage_key).is_file()


# Verify `doctor` detects corrupt DB, reports available backup, and leaves corrupt bytes untouched.
def test_doctor_reports_corrupt_db_without_mutating_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from diacheirisi.codex_protocol.fingerprint import load_compat_manifest

    manifest = load_compat_manifest()
    data_dir = ensure_secure_data_dir(tmp_path / "doc_data")
    db_path = data_dir / "diacheirisi.sqlite"

    async def _init_db() -> None:
        async with Database(db_path) as db:
            await apply_migrations(db)

    asyncio.run(_init_db())

    bkp_res = _RUNNER.invoke(cli_main.app, ["backup", "--data-dir", str(data_dir), "--json"])
    assert bkp_res.exit_code == 0
    backup_dir = json.loads(bkp_res.stdout)["backupDir"]

    corrupt_bytes = b"CORRUPTED_SQLITE_BYTES_DO_NOT_DELETE"
    db_path.write_bytes(corrupt_bytes)
    corrupt_sha = hashlib.sha256(corrupt_bytes).hexdigest()

    async def _fake_probe(binary: str, *, env: dict[str, str]) -> tuple[str, str, set[str]]:
        _ = (binary, env)
        return (
            manifest.codex.pinned_version,
            manifest.codex.schema_fingerprint,
            {"initialize", "command/exec"},
        )

    async def _fake_argv(argv: list[str], *, timeout: float = 10.0) -> tuple[int, str, str]:
        _ = timeout
        if argv[:2] == ["codex", "login"]:
            return 0, "Logged in", ""
        if argv == ["git", "--version"]:
            return 0, "git version 2.43.0", ""
        return 1, "", "unexpected"

    monkeypatch.setattr(doctor_mod, "probe_codex_binary", _fake_probe)
    monkeypatch.setattr(doctor_mod, "_run_argv", _fake_argv)

    report = asyncio.run(doctor_mod.run_doctor(DiacheirisiConfig(), data_dir=data_dir))
    assert report.healthy is False
    by_name = {c.name: c for c in report.checks}
    assert by_name["storage.sqlite"].status == "ok"
    assert by_name["storage.integrity"].status == "fail"
    assert "diacheirisi restore" in by_name["storage.integrity"].detail
    assert str(backup_dir) in by_name["storage.integrity"].detail
    assert hashlib.sha256(db_path.read_bytes()).hexdigest() == corrupt_sha


# Verify `doctor` fails storage.sqlite when SQLite version is below MIN_SQLITE_VERSION.
async def test_doctor_fails_on_old_sqlite_version(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from diacheirisi.codex_protocol.fingerprint import load_compat_manifest

    manifest = load_compat_manifest()
    data_dir = ensure_secure_data_dir(tmp_path / "old_sqlite_data")

    async def _fake_probe(binary: str, *, env: dict[str, str]) -> tuple[str, str, set[str]]:
        _ = (binary, env)
        return (
            manifest.codex.pinned_version,
            manifest.codex.schema_fingerprint,
            {"initialize", "command/exec"},
        )

    async def _fake_argv(argv: list[str], *, timeout: float = 10.0) -> tuple[int, str, str]:
        _ = timeout
        if argv[:2] == ["codex", "login"]:
            return 0, "Logged in", ""
        if argv == ["git", "--version"]:
            return 0, "git version 2.43.0", ""
        return 1, "", "unexpected"

    monkeypatch.setattr(doctor_mod, "probe_codex_binary", _fake_probe)
    monkeypatch.setattr(doctor_mod, "_run_argv", _fake_argv)
    monkeypatch.setattr(doctor_mod.sqlite3, "sqlite_version_info", (3, 30, 0))
    monkeypatch.setattr(doctor_mod.sqlite3, "sqlite_version", "3.30.0")

    report = await doctor_mod.run_doctor(DiacheirisiConfig(), data_dir=data_dir)
    assert report.healthy is False
    by_name = {c.name: c for c in report.checks}
    assert by_name["storage.sqlite"].status == "fail"
    assert by_name["storage.sqlite"].critical is True
    _ = sqlite3


# Verify detached daemon opens daemon.stderr.log with 0600 permissions and Windows guards work.
def test_detached_daemon_stderr_0600_and_windows_guards(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data_dir = ensure_secure_data_dir(tmp_path / "spawn_data")
    captured_kwargs: dict[str, object] = {}

    class _FakeStdout:
        def __init__(self) -> None:
            self._lines = ["PAIRING_URL=http://127.0.0.1:8765/#token=abc\n"]

        def readline(self) -> str:
            return self._lines.pop(0) if self._lines else ""

        def close(self) -> None:
            return None

    class _FakeProc:
        pid = 43210
        returncode = 0

        def __init__(self) -> None:
            self.stdout = _FakeStdout()

        def poll(self) -> int | None:
            return None

    def _fake_popen(argv: list[str], **kwargs: object) -> _FakeProc:
        _ = argv
        captured_kwargs.update(kwargs)
        return _FakeProc()

    monkeypatch.setattr(cli_main.subprocess, "Popen", _fake_popen)
    start_res = _RUNNER.invoke(cli_main.app, ["start", "--data-dir", str(data_dir)])
    assert start_res.exit_code == 0, start_res.output

    stderr_log = data_dir / "daemon.stderr.log"
    assert stderr_log.is_file()
    if os.name == "posix":
        assert stat.S_IMODE(os.stat(stderr_log).st_mode) == 0o600
    assert captured_kwargs["start_new_session"] is (sys.platform != "win32")

    # Simulate Windows process guards for stop() and detached spawn flags.
    monkeypatch.setattr(cli_main.sys, "platform", "win32")
    monkeypatch.setattr(cli_main.subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200, raising=False)

    kill_calls: list[tuple[int, int]] = []

    def _win_kill(pid: int, sig: int) -> None:
        kill_calls.append((pid, sig))
        if sig == 0 and len(kill_calls) == 1:
            raise PermissionError("access denied -> process exists")
        if sig == 0:
            raise OSError("process exited")

    write_daemon_state(data_dir, pid=1234, host="127.0.0.1", port=8765)
    monkeypatch.setattr(cli_main.os, "kill", _win_kill)
    stop_res = _RUNNER.invoke(cli_main.app, ["stop", "--data-dir", str(data_dir)])
    assert stop_res.exit_code == 0, stop_res.output
    assert "Stopped Diacheirisi daemon" in stop_res.stdout

    win_start_res = _RUNNER.invoke(cli_main.app, ["start", "--data-dir", str(data_dir)])
    assert win_start_res.exit_code == 0, win_start_res.output
    assert captured_kwargs["start_new_session"] is False
    assert captured_kwargs["creationflags"] == 0x00000200
    _ = SimpleNamespace
