"""Tests for Typer CLI commands, doctor checks, filelock, and 0700 data directory."""

from __future__ import annotations

import json
import os
import stat
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest
from typer.testing import CliRunner

from diacheirisi.cli import doctor as doctor_mod
from diacheirisi.cli import main as cli_main
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.errors import StateConflictError, StorageError
from diacheirisi.server.daemon import (
    acquire_instance_lock,
    ensure_secure_data_dir,
    is_data_dir_mode_secure,
    write_daemon_state,
)

_RUNNER = CliRunner()


# Verify `diacheirisi config validate` accepts valid YAML and rejects unknown keys with path.
def test_cli_config_validate_accepts_valid_and_rejects_unknown_keys(tmp_path: Path) -> None:
    valid_cfg = tmp_path / "valid.yaml"
    valid_cfg.write_text(
        "schemaVersion: 2\nbudget:\n  warnPercent: 75\n",
        encoding="utf-8",
    )
    ok_res = _RUNNER.invoke(cli_main.app, ["config", "validate", str(valid_cfg)])
    assert ok_res.exit_code == 0
    assert "Valid Diacheirisi configuration" in ok_res.stdout

    invalid_cfg = tmp_path / "invalid.yaml"
    invalid_cfg.write_text(
        "schemaVersion: 2\nserver:\n  unknownOption: true\n",
        encoding="utf-8",
    )
    bad_res = _RUNNER.invoke(cli_main.app, ["config", "validate", str(invalid_cfg)])
    assert bad_res.exit_code == 1
    assert "server.unknownOption" in bad_res.output


# Verify `diacheirisi config diff` classifies hot, drain, and locked configuration changes.
def test_cli_config_diff_reports_reload_modes(tmp_path: Path) -> None:
    cfg_path = tmp_path / "diff.yaml"
    cfg_path.write_text(
        "schemaVersion: 2\n"
        "server:\n  port: 9999\n"
        "scheduler:\n  maxActiveManagedAttempts: 2\n"
        "budget:\n  warnPercent: 90\n",
        encoding="utf-8",
    )
    res = _RUNNER.invoke(cli_main.app, ["config", "diff", str(cfg_path)])
    assert res.exit_code == 0
    assert "[locked] server.port" in res.stdout
    assert "[drain] scheduler.maxActiveManagedAttempts" in res.stdout
    assert "[hot] budget.warnPercent" in res.stdout


# Verify single-instance filelock rejects a second concurrent acquire and data dir enforces 0700.
def test_single_instance_filelock_and_0700_data_dir(tmp_path: Path) -> None:
    data_dir = tmp_path / "secure_data"
    ensure_secure_data_dir(data_dir)
    assert is_data_dir_mode_secure(data_dir) is True
    assert stat.S_IMODE(os.stat(data_dir).st_mode) == 0o700

    first_lock = acquire_instance_lock(data_dir)
    try:
        with pytest.raises(StateConflictError) as exc_info:
            acquire_instance_lock(data_dir)
        assert exc_info.value.code == "INVALID_STATE_TRANSITION"
    finally:
        first_lock.release()

    # Overly permissive directory permissions are detected and repaired back to 0700.
    os.chmod(data_dir, 0o755)
    assert is_data_dir_mode_secure(data_dir) is False
    ensure_secure_data_dir(data_dir)
    assert is_data_dir_mode_secure(data_dir) is True

    # A regular file at the data_dir path fails closed with StorageError.
    blocking_file = tmp_path / "occupied_file"
    blocking_file.write_text("x", encoding="utf-8")
    with pytest.raises(StorageError):
        ensure_secure_data_dir(blocking_file)


# Verify `diacheirisi doctor --json` evaluates codex, schema, auth, git, data dir, and lock.
async def test_doctor_reports_healthy_and_detects_insecure_data_dir(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from diacheirisi.codex_protocol.fingerprint import load_compat_manifest

    manifest = load_compat_manifest()
    data_dir = ensure_secure_data_dir(tmp_path / "doctor_data")

    async def _fake_probe(binary: str, *, env: dict[str, str]) -> tuple[str, str, set[str]]:
        _ = (binary, env)
        return (
            manifest.codex.pinned_version,
            manifest.codex.schema_fingerprint,
            {
                "initialize",
                "thread/start",
                "thread/resume",
                "thread/read",
                "thread/list",
                "thread/fork",
                "turn/start",
                "turn/steer",
                "turn/interrupt",
                "review/start",
                "account/read",
                "account/rateLimits/read",
                "command/exec",
                "thread/tokenUsage/updated",
                "item/commandExecution/requestApproval",
                "item/fileChange/requestApproval",
                "serverRequest/resolved",
            },
        )

    async def _fake_argv(argv: list[str], *, timeout: float = 10.0) -> tuple[int, str, str]:
        _ = timeout
        if argv[:2] == ["codex", "login"]:
            return 0, "Logged in using ChatGPT", ""
        if argv == ["git", "--version"]:
            return 0, "git version 2.43.0", ""
        return 1, "", "unexpected"

    monkeypatch.setattr(doctor_mod, "probe_codex_binary", _fake_probe)
    monkeypatch.setattr(doctor_mod, "_run_argv", _fake_argv)

    healthy_report = await doctor_mod.run_doctor(DiacheirisiConfig(), data_dir=data_dir)
    assert healthy_report.healthy is True
    statuses = {c.name: c.status for c in healthy_report.checks}
    assert statuses["codex.binary"] == "ok"
    assert statuses["codex.schema"] == "ok"
    assert statuses["codex.auth"] == "ok"
    assert statuses["git.version"] == "ok"
    assert statuses["storage.dataDir"] == "ok"
    assert statuses["storage.sqlite"] == "ok"
    assert statuses["storage.integrity"] == "ok"

    # Insecure data directory causes doctor to fail critically.
    os.chmod(data_dir, 0o755)
    bad_report = await doctor_mod.run_doctor(DiacheirisiConfig(), data_dir=data_dir)
    assert bad_report.healthy is False
    bad_statuses = {c.name: c.status for c in bad_report.checks}
    assert bad_statuses["storage.dataDir"] == "fail"


# Verify `diacheirisi doctor --json` CLI command emits valid JSON and exits 0 when healthy.
def test_cli_doctor_json_invocation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data_dir = ensure_secure_data_dir(tmp_path / "cli_doctor_data")

    async def _fake_run_doctor(
        config: DiacheirisiConfig,
        *,
        data_dir: Path,
    ) -> doctor_mod.DoctorReport:
        _ = (config, data_dir)
        return doctor_mod.DoctorReport(
            healthy=True,
            checks=(
                doctor_mod.DoctorCheck("codex.binary", "ok", "codex 0.179.0"),
                doctor_mod.DoctorCheck("git.version", "ok", "git version 2.43.0"),
            ),
        )

    monkeypatch.setattr(cli_main, "run_doctor", _fake_run_doctor)
    res = _RUNNER.invoke(
        cli_main.app,
        ["doctor", "--json", "--data-dir", str(data_dir)],
    )
    assert res.exit_code == 0
    parsed = json.loads(res.stdout)
    assert parsed["healthy"] is True
    assert len(parsed["checks"]) == 2


# Verify `status` and `stop` handle stopped, stale PID, and healthy daemon states cleanly.
def test_cli_status_and_stop_lifecycle(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data_dir = ensure_secure_data_dir(tmp_path / "daemon_data")

    stopped_status = _RUNNER.invoke(cli_main.app, ["status", "--data-dir", str(data_dir)])
    assert stopped_status.exit_code == 1
    assert "stopped" in stopped_status.stdout

    stopped_stop = _RUNNER.invoke(cli_main.app, ["stop", "--data-dir", str(data_dir)])
    assert stopped_stop.exit_code == 0
    assert "not running" in stopped_stop.stdout

    # Stale PID state is cleaned up safely by `stop`.
    write_daemon_state(data_dir, pid=999_999_999, host="127.0.0.1", port=8765)
    stale_stop = _RUNNER.invoke(cli_main.app, ["stop", "--data-dir", str(data_dir)])
    assert stale_stop.exit_code == 0
    assert "Cleaned up stale daemon state" in stale_stop.stdout

    # Live PID queries local health endpoint.
    write_daemon_state(data_dir, pid=os.getpid(), host="127.0.0.1", port=8765)

    class _FakeResp:
        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict[str, object]:
            return {"status": "ok", "emergencyStopActive": False, "runtimeConnected": True}

    def _fake_get(url: str, *, timeout: float = 3.0) -> _FakeResp:
        _ = (url, timeout)
        return _FakeResp()

    monkeypatch.setattr(httpx, "get", _fake_get)
    live_status = _RUNNER.invoke(cli_main.app, ["status", "--data-dir", str(data_dir)])
    assert live_status.exit_code == 0
    assert '"status": "ok"' in live_status.stdout
    _ = AsyncMock
