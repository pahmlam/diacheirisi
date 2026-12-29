"""Typer CLI commands for managing the local Diacheirisi control plane."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Annotated

import httpx
import typer
import uvicorn

from diacheirisi.cli.doctor import run_doctor
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.errors import DiacheirisiError, StateConflictError
from diacheirisi.server.app import create_app
from diacheirisi.server.daemon import (
    acquire_instance_lock,
    clear_daemon_state,
    ensure_secure_data_dir,
    load_yaml_config,
    read_daemon_state,
    resolve_data_dir,
    resolve_storage_paths,
    write_daemon_state,
)
from diacheirisi.server.routes.control_settings import diff_configs
from diacheirisi.store.backup import create_backup, diagnose_sqlite_integrity, restore_backup

app = typer.Typer(name="diacheirisi", no_args_is_help=True, add_completion=False)
config_app = typer.Typer(name="config", no_args_is_help=True)
app.add_typer(config_app, name="config")

_PAIRING_PREFIX = "PAIRING_URL="


def _load_effective_config(config_path: Path | None, port: int | None) -> DiacheirisiConfig:
    """Load YAML configuration and apply optional CLI port override."""
    cfg = load_yaml_config(config_path)
    if port is not None:
        updated_server = cfg.server.model_copy(update={"port": port})
        cfg = cfg.model_copy(update={"server": updated_server})
    return cfg


def _is_pid_running(pid: int) -> bool:
    """Return True if a local OS process with pid is currently alive."""
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except PermissionError:
        return True
    except OSError, SystemError:
        return False
    return True


def _terminate_process(pid: int) -> None:
    """Terminate a local daemon process safely across POSIX and Windows."""
    sig = getattr(signal, "SIGTERM", 15)
    try:
        os.kill(pid, sig)
    except ProcessLookupError:
        return
    except OSError as exc:
        if sys.platform == "win32" and not _is_pid_running(pid):
            return
        raise StateConflictError(f"Failed to stop process pid={pid}: {exc}") from exc


@app.command()
def start(
    config: Annotated[
        Path | None, typer.Option("--config", help="Path to YAML config file.")
    ] = None,
    data_dir: Annotated[
        Path | None, typer.Option("--data-dir", help="Override data directory.")
    ] = None,
    port: Annotated[
        int | None, typer.Option("--port", min=1, max=65535, help="Override HTTP port.")
    ] = None,
    foreground: Annotated[
        bool, typer.Option("--foreground", help="Run server in the foreground.")
    ] = False,
    diagnostic_readonly: Annotated[
        bool,
        typer.Option(
            "--diagnostic-readonly",
            help="Serve read-only diagnostics when database integrity check fails.",
        ),
    ] = False,
) -> None:
    """Start the local Diacheirisi control-plane daemon and print the one-time pairing URL."""
    try:
        cfg = _load_effective_config(config, port)
        resolved_dir = ensure_secure_data_dir(resolve_data_dir(data_dir))
    except DiacheirisiError as exc:
        typer.secho(f"Error [{exc.code}]: {exc.message}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1) from exc

    db_path, _, _ = resolve_storage_paths(cfg, resolved_dir)
    diag = diagnose_sqlite_integrity(db_path, data_dir=resolved_dir)
    if diag.exists and not diag.healthy and not diagnostic_readonly:
        backup_hint = (
            f" Latest valid backup: '{diag.available_backups[0]}' "
            f'(run `diacheirisi restore "{diag.available_backups[0]}"`).'
            if diag.available_backups
            else " No valid backups found."
        )
        typer.secho(
            f"Error [STORAGE_ERROR]: {diag.detail}.{backup_hint} "
            "Pass --diagnostic-readonly for read-only diagnostics.",
            fg=typer.colors.RED,
            err=True,
        )
        raise typer.Exit(code=1)

    if not foreground:
        _start_detached_daemon(
            config=config,
            data_dir=resolved_dir,
            port=cfg.server.port,
            diagnostic_readonly=diagnostic_readonly,
        )
        return

    try:
        lock = acquire_instance_lock(resolved_dir)
    except DiacheirisiError as exc:
        typer.secho(f"Error [{exc.code}]: {exc.message}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1) from exc

    def _emit_pairing_url(url: str) -> None:
        """Print single-use fragment URL to stdout once; never write to logs."""
        sys.stdout.write(f"{_PAIRING_PREFIX}{url}\n")
        sys.stdout.flush()

    fastapi_app = create_app(
        cfg,
        data_dir=resolved_dir,
        pairing_url_callback=_emit_pairing_url,
        diagnostic_readonly=diagnostic_readonly,
    )
    write_daemon_state(
        resolved_dir,
        pid=os.getpid(),
        host=cfg.server.host,
        port=cfg.server.port,
    )
    try:
        uvicorn.run(
            fastapi_app,
            host=cfg.server.host,
            port=cfg.server.port,
            log_config=None,
            access_log=False,
        )
    finally:
        clear_daemon_state(resolved_dir)
        lock.release()


def _start_detached_daemon(
    *,
    config: Path | None,
    data_dir: Path,
    port: int,
    diagnostic_readonly: bool = False,
) -> None:
    """Spawn `diacheirisi start --foreground` in a detached session and print its pairing URL."""
    # Pre-check lock before spawning so duplicate starts fail fast without spawning a child.
    try:
        probe = acquire_instance_lock(data_dir)
    except DiacheirisiError as exc:
        typer.secho(f"Error [{exc.code}]: {exc.message}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1) from exc
    probe.release()

    argv = [
        sys.executable,
        "-m",
        "diacheirisi.cli.main",
        "start",
        "--foreground",
        "--data-dir",
        str(data_dir),
        "--port",
        str(port),
    ]
    if config is not None:
        argv.extend(["--config", str(config)])
    if diagnostic_readonly:
        argv.append("--diagnostic-readonly")

    log_path = data_dir / "daemon.stderr.log"
    if os.name == "posix":
        err_fd = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        os.chmod(log_path, 0o600)
        err_fh = os.fdopen(err_fd, "ab")
    else:
        err_fh = log_path.open("ab")
    is_windows = sys.platform == "win32"
    creation_flags = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) if is_windows else 0
    try:
        proc = subprocess.Popen(
            argv,
            stdout=subprocess.PIPE,
            stderr=err_fh,
            stdin=subprocess.DEVNULL,
            start_new_session=not is_windows,
            creationflags=creation_flags,
            text=True,
        )
    finally:
        err_fh.close()

    pairing_url: str | None = None
    deadline = time.monotonic() + 15.0
    assert proc.stdout is not None
    try:
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                typer.secho(
                    f"Daemon exited unexpectedly (code {proc.returncode}); see {log_path}",
                    fg=typer.colors.RED,
                    err=True,
                )
                raise typer.Exit(code=1)
            line = proc.stdout.readline()
            if line.startswith(_PAIRING_PREFIX):
                pairing_url = line[len(_PAIRING_PREFIX) :].strip()
                break
            time.sleep(0.05)
    finally:
        proc.stdout.close()

    if pairing_url is None:
        typer.secho("Timed out waiting for daemon startup", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1)

    typer.echo(f"Diacheirisi started (pid={proc.pid}, url=http://127.0.0.1:{port})")
    typer.echo(f"Pair browser once: {pairing_url}")


@app.command()
def stop(
    data_dir: Annotated[
        Path | None, typer.Option("--data-dir", help="Override data directory.")
    ] = None,
    timeout: Annotated[
        float, typer.Option("--timeout", min=1.0, help="Shutdown wait timeout (s).")
    ] = 10.0,
) -> None:
    """Stop the running local Diacheirisi daemon cleanly."""
    resolved_dir = resolve_data_dir(data_dir)
    state = read_daemon_state(resolved_dir)
    if state is None:
        typer.echo("Diacheirisi is not running (no daemon state found).")
        return
    if not _is_pid_running(state.pid):
        clear_daemon_state(resolved_dir)
        typer.echo("Cleaned up stale daemon state; process was not running.")
        return

    try:
        _terminate_process(state.pid)
    except DiacheirisiError as exc:
        typer.secho(f"Error [{exc.code}]: {exc.message}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1) from exc
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _is_pid_running(state.pid):
            clear_daemon_state(resolved_dir)
            typer.echo(f"Stopped Diacheirisi daemon (pid={state.pid}).")
            return
        time.sleep(0.1)

    typer.secho(f"Timed out waiting for pid {state.pid} to stop", fg=typer.colors.RED, err=True)
    raise typer.Exit(code=1)


@app.command()
def status(
    data_dir: Annotated[
        Path | None, typer.Option("--data-dir", help="Override data directory.")
    ] = None,
) -> None:
    """Query local daemon PID state and `/api/v1/health`."""
    resolved_dir = resolve_data_dir(data_dir)
    state = read_daemon_state(resolved_dir)
    if state is None or not _is_pid_running(state.pid):
        typer.echo("status: stopped")
        raise typer.Exit(code=1)

    url = f"http://{state.host}:{state.port}/api/v1/health"
    try:
        resp = httpx.get(url, timeout=3.0)
        resp.raise_for_status()
        payload = resp.json()
    except httpx.HTTPError as exc:
        typer.secho(f"status: unreachable (pid={state.pid}, error={exc})", fg=typer.colors.RED)
        raise typer.Exit(code=1) from exc

    typer.echo(
        json.dumps(
            {"pid": state.pid, "host": state.host, "port": state.port, "health": payload},
            indent=2,
        )
    )


@app.command()
def doctor(
    config: Annotated[
        Path | None, typer.Option("--config", help="Path to YAML config file.")
    ] = None,
    data_dir: Annotated[
        Path | None, typer.Option("--data-dir", help="Override data directory.")
    ] = None,
    json_output: Annotated[bool, typer.Option("--json", help="Emit JSON diagnostics.")] = False,
) -> None:
    """Check Codex CLI, schema fingerprint, login status, Git, data dir, and sandbox."""
    try:
        cfg = load_yaml_config(config)
    except DiacheirisiError as exc:
        typer.secho(f"Error [{exc.code}]: {exc.message}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1) from exc

    resolved_dir = resolve_data_dir(data_dir)
    report = asyncio.run(run_doctor(cfg, data_dir=resolved_dir))
    if json_output:
        typer.echo(
            json.dumps(
                {
                    "healthy": report.healthy,
                    "checks": [
                        {
                            "name": c.name,
                            "status": c.status,
                            "detail": c.detail,
                            "critical": c.critical,
                        }
                        for c in report.checks
                    ],
                },
                indent=2,
            )
        )
    else:
        for chk in report.checks:
            tag = f"[{chk.status.upper()}]"
            typer.echo(f"{tag:7} {chk.name}: {chk.detail}")
    if not report.healthy:
        raise typer.Exit(code=1)


@app.command()
def backup(
    config: Annotated[
        Path | None, typer.Option("--config", help="Path to YAML config file.")
    ] = None,
    data_dir: Annotated[
        Path | None, typer.Option("--data-dir", help="Override data directory.")
    ] = None,
    output: Annotated[
        Path | None, typer.Option("--output", help="Destination backup directory.")
    ] = None,
    json_output: Annotated[bool, typer.Option("--json", help="Emit JSON backup summary.")] = False,
) -> None:
    """Create a credential-free SQLite and artifact backup bundle with SHA-256 manifest."""
    try:
        cfg = load_yaml_config(config)
        resolved_dir = resolve_data_dir(data_dir)
        db_path, artifacts_dir, _ = resolve_storage_paths(cfg, resolved_dir)
        result = asyncio.run(
            create_backup(
                db_path=db_path,
                artifacts_dir=artifacts_dir,
                data_dir=resolved_dir,
                output_dir=output,
                codex_pinned_version=None,
                actor="cli",
            )
        )
    except DiacheirisiError as exc:
        typer.secho(f"Error [{exc.code}]: {exc.message}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1) from exc

    if json_output:
        typer.echo(
            json.dumps(
                {
                    "id": result.id,
                    "backupDir": str(result.backup_dir),
                    "manifestSha256": result.manifest_sha256,
                    "dbSha256": result.manifest.db_sha256,
                    "schemaVersion": result.manifest.db_schema_version,
                    "artifactCount": result.artifact_count,
                    "totalBytes": result.total_bytes,
                },
                indent=2,
            )
        )
        return
    typer.echo(f"Backup created: {result.backup_dir}")
    typer.echo(f"Manifest SHA-256: {result.manifest_sha256}")
    typer.echo(f"Artifacts: {result.artifact_count} ({result.total_bytes} bytes)")


@app.command()
def restore(
    backup_dir: Annotated[
        Path, typer.Argument(help="Path to backup directory containing manifest.json.")
    ],
    config: Annotated[
        Path | None, typer.Option("--config", help="Path to YAML config file.")
    ] = None,
    data_dir: Annotated[
        Path | None, typer.Option("--data-dir", help="Override data directory.")
    ] = None,
    expected_account_scope: Annotated[
        str | None,
        typer.Option("--expected-account-scope", help="Verify backup matches expected account."),
    ] = None,
    allow_account_mismatch: Annotated[
        bool,
        typer.Option(
            "--allow-account-mismatch",
            help="Allow restore even if expected account scope differs.",
        ),
    ] = False,
    json_output: Annotated[bool, typer.Option("--json", help="Emit JSON restore summary.")] = False,
) -> None:
    """Restore SQLite DB and artifacts offline while daemon is stopped (AC-37)."""
    try:
        cfg = load_yaml_config(config)
        resolved_dir = resolve_data_dir(data_dir)
        daemon_state = read_daemon_state(resolved_dir)
        if daemon_state is not None and _is_pid_running(daemon_state.pid):
            raise StateConflictError(
                f"Daemon is running (pid={daemon_state.pid}); run `diacheirisi stop` before restore"
            )
        db_path, artifacts_dir, _ = resolve_storage_paths(cfg, resolved_dir)
        report = asyncio.run(
            restore_backup(
                backup_dir,
                db_path=db_path,
                artifacts_dir=artifacts_dir,
                data_dir=resolved_dir,
                expected_account_scope=expected_account_scope,
                allow_account_mismatch=allow_account_mismatch,
                actor="cli",
            )
        )
    except DiacheirisiError as exc:
        typer.secho(f"Error [{exc.code}]: {exc.message}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1) from exc

    if json_output:
        typer.echo(
            json.dumps(
                {
                    "backupDir": str(report.backup_dir),
                    "restoredDbPath": str(report.restored_db_path),
                    "archivedPreRestoreDir": (
                        str(report.archived_pre_restore_dir)
                        if report.archived_pre_restore_dir is not None
                        else None
                    ),
                    "restoredArtifactCount": report.restored_artifact_count,
                    "normalizedRuns": report.normalized_runs,
                    "normalizedTasks": report.normalized_tasks,
                    "normalizedAttempts": report.normalized_attempts,
                    "normalizedApprovals": report.normalized_approvals,
                    "normalizedCommands": report.normalized_commands,
                    "warnings": list(report.warnings),
                },
                indent=2,
            )
        )
        return
    typer.echo(f"Restored database: {report.restored_db_path}")
    if report.archived_pre_restore_dir is not None:
        typer.echo(f"Archived previous DB/WAL/SHM: {report.archived_pre_restore_dir}")
    typer.echo(
        "Normalized state (PAUSED/RECONCILING): "
        f"runs={report.normalized_runs}, tasks={report.normalized_tasks}, "
        f"attempts={report.normalized_attempts}, approvals={report.normalized_approvals}"
    )
    for warning in report.warnings:
        typer.secho(f"Warning: {warning}", fg=typer.colors.YELLOW, err=True)


@config_app.command("validate")
def config_validate(
    path: Annotated[Path, typer.Argument(help="Path to YAML configuration file to validate.")],
) -> None:
    """Validate a YAML configuration file strictly, rejecting unknown keys (AC-42)."""
    try:
        cfg = load_yaml_config(path)
    except DiacheirisiError as exc:
        typer.secho(f"INVALID [{exc.code}]: {exc.message}", fg=typer.colors.RED, err=True)
        if exc.details:
            typer.echo(json.dumps(exc.details, indent=2), err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(f"Valid Diacheirisi configuration (schemaVersion={cfg.schema_version}).")


@config_app.command("diff")
def config_diff(
    path: Annotated[Path, typer.Argument(help="Path to YAML configuration file to diff.")],
) -> None:
    """Show differences between a YAML config file and defaults with reload modes."""
    try:
        candidate = load_yaml_config(path)
    except DiacheirisiError as exc:
        typer.secho(f"INVALID [{exc.code}]: {exc.message}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1) from exc
    diffs = diff_configs(DiacheirisiConfig(), candidate)
    if not diffs:
        typer.echo("No differences from default configuration.")
        return
    for item in diffs:
        typer.echo(f"[{item.reload_mode}] {item.path}: {item.old_value!r} -> {item.new_value!r}")


if __name__ == "__main__":
    app()
