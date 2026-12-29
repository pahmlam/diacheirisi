"""Data directory security, single-instance filelock, PID state, and YAML config loader."""

from __future__ import annotations

import json
import os
import platform
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import cast

import yaml
from filelock import FileLock, Timeout

from diacheirisi.schemas.config import DiacheirisiConfig, validate_config_dict
from diacheirisi.schemas.errors import StateConflictError, StorageError, ValidationError

_LOCK_FILENAME = "diacheirisi.lock"
_PID_FILENAME = "diacheirisi.pid"
_STATE_FILENAME = "daemon.json"


@dataclass(frozen=True, slots=True)
class DaemonState:
    """Persisted local daemon PID and loopback bind address metadata."""

    pid: int
    host: str
    port: int


def resolve_data_dir(explicit: Path | None = None) -> Path:
    """Resolve Diacheirisi data directory from explicit path, env var, or OS convention."""
    if explicit is not None:
        return explicit.expanduser().resolve()
    env_dir = os.environ.get("DIACHEIRISI_DATA_DIR")
    if env_dir:
        return Path(env_dir).expanduser().resolve()
    system = platform.system().lower()
    if system == "windows":
        local_app = os.environ.get("LOCALAPPDATA")
        base = Path(local_app) if local_app else Path.home() / "AppData" / "Local"
        return (base / "diacheirisi").resolve()
    if system == "darwin":
        return (Path.home() / "Library" / "Application Support" / "diacheirisi").resolve()
    xdg = os.environ.get("XDG_DATA_HOME")
    base = Path(xdg) if xdg else Path.home() / ".local" / "share"
    return (base / "diacheirisi").resolve()


def ensure_secure_data_dir(data_dir: Path) -> Path:
    """Create data_dir with 0700 permissions on POSIX and reject group/other permissions."""
    try:
        data_dir.mkdir(parents=True, exist_ok=True)
        if os.name == "posix":
            os.chmod(data_dir, 0o700)
            mode = stat.S_IMODE(os.stat(data_dir).st_mode)
            if mode & 0o077:
                raise StorageError(
                    f"Data directory '{data_dir}' has overly permissive mode {oct(mode)}"
                )
    except OSError as exc:
        raise StorageError(
            f"Cannot secure data directory '{data_dir}': {exc}",
            details={"path": str(data_dir)},
        ) from exc
    return data_dir


def is_data_dir_mode_secure(data_dir: Path) -> bool:
    """Return True if data_dir exists and restricts access to owner-only (0700 on POSIX)."""
    if not data_dir.is_dir():
        return False
    if os.name != "posix":
        return True
    mode = stat.S_IMODE(os.stat(data_dir).st_mode)
    return (mode & 0o077) == 0


def acquire_instance_lock(data_dir: Path) -> FileLock:
    """Acquire non-blocking single-instance FileLock in data_dir or fail clearly."""
    ensure_secure_data_dir(data_dir)
    lock_path = data_dir / _LOCK_FILENAME
    lock = FileLock(str(lock_path), timeout=0)
    try:
        lock.acquire()
    except Timeout as exc:
        raise StateConflictError(
            f"Another Diacheirisi instance is already running (lock: '{lock_path}')",
            details={"lockPath": str(lock_path)},
        ) from exc
    if os.name == "posix" and lock_path.exists():
        os.chmod(lock_path, 0o600)
    return lock


def resolve_storage_paths(config: DiacheirisiConfig, data_dir: Path) -> tuple[Path, Path, Path]:
    """Resolve database, artifacts, and worktrees paths replacing <DIACHEIRISI_DATA_DIR>."""
    token = "<DIACHEIRISI_DATA_DIR>"
    db_path = Path(config.storage.database.replace(token, str(data_dir)))
    artifacts_dir = Path(config.storage.artifacts.replace(token, str(data_dir)))
    worktrees_dir = Path(config.workspace.root.replace(token, str(data_dir)))
    return db_path, artifacts_dir, worktrees_dir


def load_yaml_config(config_path: Path | None) -> DiacheirisiConfig:
    """Load YAML config via yaml.safe_load and validate strictly against DiacheirisiConfig."""
    if config_path is None:
        return DiacheirisiConfig()
    if not config_path.is_file():
        raise ValidationError(
            f"Configuration file not found: '{config_path}'",
            details={"path": str(config_path)},
        )
    try:
        raw_text = config_path.read_text(encoding="utf-8")
        loaded: object = yaml.safe_load(raw_text)
    except (OSError, yaml.YAMLError) as exc:
        raise ValidationError(
            f"Failed parsing YAML configuration '{config_path}': {exc}",
            details={"path": str(config_path)},
        ) from exc

    if loaded is None:
        return DiacheirisiConfig()
    if not isinstance(loaded, dict):
        raise ValidationError("Configuration root must be a YAML mapping")
    typed = cast("dict[object, object]", loaded)
    return validate_config_dict({str(k): v for k, v in typed.items()})


def write_daemon_state(data_dir: Path, *, pid: int, host: str, port: int) -> None:
    """Atomically persist local daemon PID and loopback bind port with 0600 permissions."""
    ensure_secure_data_dir(data_dir)
    pid_path = data_dir / _PID_FILENAME
    state_path = data_dir / _STATE_FILENAME
    payload = json.dumps({"pid": pid, "host": host, "port": port}, sort_keys=True)

    tmp_pid = pid_path.with_suffix(".tmp")
    tmp_pid.write_text(f"{pid}\n", encoding="utf-8")
    if os.name == "posix":
        os.chmod(tmp_pid, 0o600)
    os.replace(tmp_pid, pid_path)

    tmp_state = state_path.with_suffix(".tmp")
    tmp_state.write_text(payload, encoding="utf-8")
    if os.name == "posix":
        os.chmod(tmp_state, 0o600)
    os.replace(tmp_state, state_path)


def read_daemon_state(data_dir: Path) -> DaemonState | None:
    """Read persisted daemon PID/host/port metadata if present and valid."""
    state_path = data_dir / _STATE_FILENAME
    if not state_path.is_file():
        return None
    try:
        raw: object = json.loads(state_path.read_text(encoding="utf-8"))
    except OSError, ValueError:
        return None
    if not isinstance(raw, dict):
        return None
    data = cast("dict[object, object]", raw)
    pid = data.get("pid")
    host = data.get("host")
    port = data.get("port")
    if isinstance(pid, int) and isinstance(host, str) and isinstance(port, int):
        return DaemonState(pid=pid, host=host, port=port)
    return None


def clear_daemon_state(data_dir: Path) -> None:
    """Remove PID and daemon metadata files on clean shutdown."""
    (data_dir / _PID_FILENAME).unlink(missing_ok=True)
    (data_dir / _STATE_FILENAME).unlink(missing_ok=True)
