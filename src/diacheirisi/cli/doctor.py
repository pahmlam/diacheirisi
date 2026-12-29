"""Environment and prerequisite diagnostics for `diacheirisi doctor`."""

from __future__ import annotations

import asyncio
import os
import platform
import re
import sqlite3
import tempfile
from dataclasses import dataclass
from pathlib import Path

from filelock import FileLock, Timeout

from diacheirisi.codex_adapter.capability import build_runtime_capabilities, probe_codex_binary
from diacheirisi.codex_protocol.fingerprint import load_compat_manifest
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.enums import CapabilityState, RuntimeHostMode
from diacheirisi.schemas.errors import DiacheirisiError
from diacheirisi.server.daemon import is_data_dir_mode_secure, resolve_storage_paths
from diacheirisi.store.backup import diagnose_sqlite_integrity

MIN_SQLITE_VERSION: tuple[int, int, int] = (3, 35, 0)
_VERSION_RE = re.compile(r"(\d+)\.(\d+)\.(\d+)")


@dataclass(frozen=True, slots=True)
class DoctorCheck:
    """Single diagnostic check result emitted by `diacheirisi doctor`."""

    name: str
    status: str
    detail: str
    critical: bool = True


@dataclass(frozen=True, slots=True)
class DoctorReport:
    """Aggregated diagnostic report for local Codex, Git, sandbox, and data directory."""

    healthy: bool
    checks: tuple[DoctorCheck, ...]


def _parse_semver(raw: str) -> tuple[int, int, int] | None:
    """Extract major.minor.patch tuple from a CLI version string."""
    match = _VERSION_RE.search(raw)
    if match is None:
        return None
    return (int(match.group(1)), int(match.group(2)), int(match.group(3)))


async def _run_argv(argv: list[str], *, timeout: float = 10.0) -> tuple[int, str, str]:
    """Run a diagnostic subprocess safely with an explicit argument list."""
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    except FileNotFoundError as exc:
        return 127, "", str(exc)
    try:
        out_b, err_b = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except TimeoutError:
        proc.kill()
        await proc.wait()
        return 124, "", "timed out"
    return (
        proc.returncode or 0,
        out_b.decode("utf-8", errors="replace").strip(),
        err_b.decode("utf-8", errors="replace").strip(),
    )


def _check_sqlite_capabilities(
    min_version: tuple[int, int, int] = MIN_SQLITE_VERSION,
) -> DoctorCheck:
    """Verify bundled SQLite version >= min_version, WAL mode, and backup API."""
    version_tuple = sqlite3.sqlite_version_info[:3]
    min_str = ".".join(str(part) for part in min_version)
    if version_tuple < min_version:
        return DoctorCheck(
            "storage.sqlite",
            "fail",
            f"SQLite {sqlite3.sqlite_version} < required {min_str}",
            critical=True,
        )
    if not hasattr(sqlite3.Connection, "backup"):
        return DoctorCheck(
            "storage.sqlite",
            "fail",
            f"SQLite {sqlite3.sqlite_version} lacks Connection.backup() API",
            critical=True,
        )
    try:
        with tempfile.TemporaryDirectory(prefix="diacheirisi_sqlite_probe_") as tmp_dir:
            probe_db = Path(tmp_dir) / "probe.sqlite"
            backup_db = Path(tmp_dir) / "backup.sqlite"
            src_conn = sqlite3.connect(str(probe_db))
            dst_conn = sqlite3.connect(str(backup_db))
            try:
                mode_row = src_conn.execute("PRAGMA journal_mode = WAL").fetchone()
                mode = str(mode_row[0]).lower() if mode_row is not None else ""
                if mode != "wal":
                    return DoctorCheck(
                        "storage.sqlite",
                        "fail",
                        f"SQLite {sqlite3.sqlite_version} WAL mode unavailable (got '{mode}')",
                        critical=True,
                    )
                src_conn.execute("CREATE TABLE probe (id INTEGER PRIMARY KEY)")
                src_conn.commit()
                src_conn.backup(dst_conn)
            finally:
                dst_conn.close()
                src_conn.close()
    except sqlite3.Error as exc:
        return DoctorCheck(
            "storage.sqlite",
            "fail",
            f"SQLite {sqlite3.sqlite_version} capability probe failed: {exc}",
            critical=True,
        )
    return DoctorCheck(
        "storage.sqlite",
        "ok",
        f"SQLite {sqlite3.sqlite_version} (WAL + backup API supported)",
        critical=True,
    )


async def run_doctor(config: DiacheirisiConfig, *, data_dir: Path) -> DoctorReport:
    """Execute Codex, schema, login, Git, data-dir, lock, and sandbox diagnostics."""
    checks: list[DoctorCheck] = []
    manifest = load_compat_manifest()
    binary = config.runtime.binary

    # 1. Codex binary, version, and schema fingerprint vs compat.json
    env = {
        k: v
        for k, v in os.environ.items()
        if k in {"PATH", "HOME", "USER", "LANG", "LC_ALL", "TMPDIR", "CODEX_HOME"}
    }
    schema_matched = False
    try:
        version, fingerprint, methods = await probe_codex_binary(binary, env=env)
        checks.append(DoctorCheck("codex.binary", "ok", f"{binary} {version}"))
        caps = build_runtime_capabilities(
            runtime_version=version,
            schema_fingerprint=fingerprint,
            host_mode=config.runtime.host_mode,
            manifest=manifest,
            available_methods=methods,
            allow_observed_sessions=config.runtime.allow_observed_sessions,
            os_notifications_enabled=config.monitoring.os_notifications_enabled,
        )
        schema_entry = caps.entries["protocol.schemaMatch"]
        schema_matched = schema_entry.state is CapabilityState.SUPPORTED
        checks.append(
            DoctorCheck(
                "codex.schema",
                "ok" if schema_matched else "fail",
                schema_entry.reason or fingerprint,
            )
        )
        cmd_exec_entry = caps.entries.get("command/exec")
        sandbox_ok = (
            cmd_exec_entry is not None and cmd_exec_entry.state is CapabilityState.SUPPORTED
        )
        sandbox_detail = (
            (cmd_exec_entry.reason or "command/exec available")
            if cmd_exec_entry is not None
            else "command/exec unavailable"
        )
        checks.append(
            DoctorCheck(
                "codex.sandbox",
                "ok" if sandbox_ok else "warn",
                sandbox_detail,
                critical=False,
            )
        )
        if config.runtime.host_mode is RuntimeHostMode.DETACHED_SOCKET:
            detached_entry = caps.entries.get("host.detachedSocket")
            detached_ok = (
                detached_entry is not None and detached_entry.state is CapabilityState.SUPPORTED
            )
            checks.append(
                DoctorCheck(
                    "host.detachedSocket",
                    "ok" if detached_ok else "fail",
                    (
                        detached_entry.reason or "Linux detached Unix socket supported"
                        if detached_entry is not None
                        else "host.detachedSocket unavailable"
                    ),
                )
            )
        if config.runtime.allow_observed_sessions:
            obs_entry = caps.entries.get("sessions.observed")
            obs_ok = obs_entry is not None and obs_entry.state is CapabilityState.SUPPORTED
            checks.append(
                DoctorCheck(
                    "sessions.observed",
                    "ok" if obs_ok else "warn",
                    obs_entry.reason or "Observed session tailer"
                    if obs_entry is not None
                    else "sessions.observed unavailable",
                    critical=False,
                )
            )
        if config.monitoring.os_notifications_enabled:
            notif_entry = caps.entries.get("notifications.os")
            notif_ok = notif_entry is not None and notif_entry.state is CapabilityState.SUPPORTED
            checks.append(
                DoctorCheck(
                    "notifications.os",
                    "ok" if notif_ok else "warn",
                    notif_entry.reason or "OS notifications"
                    if notif_entry is not None
                    else "notifications.os unavailable",
                    critical=False,
                )
            )
    except DiacheirisiError as exc:
        checks.append(DoctorCheck("codex.binary", "fail", exc.message))
        checks.append(DoctorCheck("codex.schema", "fail", "Skipped (codex binary failed)"))
        checks.append(
            DoctorCheck("codex.sandbox", "warn", "Skipped (codex binary failed)", critical=False)
        )

    # 2. Codex login status (never reads auth files directly; INV-04)
    rc_login, out_login, err_login = await _run_argv([binary, "login", "status"])
    if rc_login == 0:
        checks.append(DoctorCheck("codex.auth", "ok", out_login or "Authenticated"))
    else:
        checks.append(
            DoctorCheck("codex.auth", "fail", err_login or out_login or "Run `codex login`")
        )

    # 3. Git version check against compat.json minVersion
    rc_git, out_git, err_git = await _run_argv(["git", "--version"])
    min_git = _parse_semver(manifest.git.min_version)
    actual_git = _parse_semver(out_git)
    if rc_git == 0 and actual_git is not None and min_git is not None and actual_git >= min_git:
        checks.append(DoctorCheck("git.version", "ok", out_git))
    else:
        checks.append(
            DoctorCheck(
                "git.version",
                "fail",
                err_git or f"Expected Git >= {manifest.git.min_version}, got '{out_git}'",
            )
        )

    # 4. Data directory permissions (0700 on POSIX)
    if not data_dir.exists():
        checks.append(
            DoctorCheck(
                "storage.dataDir",
                "warn",
                f"Not yet created ({data_dir}); will be created with 0700 on start",
                critical=False,
            )
        )
    elif is_data_dir_mode_secure(data_dir):
        checks.append(DoctorCheck("storage.dataDir", "ok", f"{data_dir} (owner-only)"))
    else:
        checks.append(
            DoctorCheck(
                "storage.dataDir",
                "fail",
                f"Insecure permissions on {data_dir}; expected 0700 on {platform.system()}",
            )
        )

    # 5. SQLite version/WAL/backup capability & database integrity check
    min_sqlite = MIN_SQLITE_VERSION
    if manifest.sqlite is not None:
        parsed_sqlite = _parse_semver(manifest.sqlite.min_version)
        if parsed_sqlite is not None:
            min_sqlite = parsed_sqlite
    checks.append(_check_sqlite_capabilities(min_sqlite))
    db_path, _, _ = resolve_storage_paths(config, data_dir)
    diag = diagnose_sqlite_integrity(db_path, data_dir=data_dir)
    if not diag.exists:
        checks.append(DoctorCheck("storage.integrity", "ok", diag.detail, critical=False))
    elif diag.healthy:
        checks.append(DoctorCheck("storage.integrity", "ok", diag.detail, critical=True))
    else:
        backup_hint = (
            f"latest backup: '{diag.available_backups[0]}'; "
            f'run `diacheirisi restore "{diag.available_backups[0]}"`'
            if diag.available_backups
            else "no backups found in backups/ directory"
        )
        checks.append(
            DoctorCheck(
                "storage.integrity",
                "fail",
                f"{diag.detail} ({backup_hint})",
                critical=True,
            )
        )

    # 6. Single-instance lock status
    lock_path = data_dir / "diacheirisi.lock"
    if not data_dir.exists():
        checks.append(DoctorCheck("daemon.lock", "ok", "Unlocked (not started)", critical=False))
    else:
        probe_lock = FileLock(str(lock_path), timeout=0)
        try:
            probe_lock.acquire()
            probe_lock.release()
            checks.append(DoctorCheck("daemon.lock", "ok", "Unlocked", critical=False))
        except Timeout:
            checks.append(
                DoctorCheck(
                    "daemon.lock",
                    "warn",
                    f"Held by running instance ({lock_path})",
                    critical=False,
                )
            )

    healthy = all(c.status == "ok" or not c.critical for c in checks)
    return DoctorReport(healthy=healthy, checks=tuple(checks))
