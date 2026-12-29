"""SQLite backup, manifest sanitization, offline restore, and corrupt-DB diagnostics (AC-37)."""

from __future__ import annotations

import asyncio
import hashlib
import importlib.metadata
import os
import re
import secrets
import shutil
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, cast

from filelock import FileLock, Timeout
from pydantic import Field

from diacheirisi.codex_protocol.fingerprint import load_compat_manifest
from diacheirisi.gitops.git_cli import GitCli, GitCommandError
from diacheirisi.gitops.project_repo import canonicalize_path, resolve_commit_sha
from diacheirisi.schemas._base import StrictCamelModel, UtcDatetime
from diacheirisi.schemas.errors import StateConflictError, StorageError, ValidationError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import dt_to_ms, dumps_json, loads_str_tuple
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database

_STORAGE_KEY_RE = re.compile(r"^[0-9a-f]{2}/[0-9a-f]{64}$")


class BackupProjectRef(StrictCamelModel):
    """Project Git identity and baseline references captured in a backup manifest."""

    id: str
    name: str
    canonical_root: str
    repo_identity: str
    default_base_ref: str
    base_shas: tuple[str, ...] = ()


class BackupManifest(StrictCamelModel):
    """Strict, credential-free manifest stored alongside a Diacheirisi backup."""

    backup_schema_version: Literal[1] = 1
    created_at: UtcDatetime
    diacheirisi_version: str
    db_schema_version: int = Field(ge=0)
    codex_pinned_version: str
    db_filename: str = "diacheirisi.sqlite"
    db_sha256: str
    artifact_hashes: dict[str, str] = Field(default_factory=dict)
    projects: tuple[BackupProjectRef, ...] = ()
    account_scopes: tuple[str, ...] = ()
    contains_credentials: Literal[False] = False


@dataclass(frozen=True, slots=True)
class BackupCreateResult:
    """Result returned after creating and verifying a backup bundle."""

    id: str
    backup_dir: Path
    manifest: BackupManifest
    manifest_sha256: str
    artifact_count: int
    total_bytes: int


@dataclass(frozen=True, slots=True)
class RestoreReport:
    """Summary of an offline backup restoration and initial state normalization."""

    backup_dir: Path
    restored_db_path: Path
    archived_pre_restore_dir: Path | None
    restored_artifact_count: int
    normalized_runs: int
    normalized_tasks: int
    normalized_attempts: int
    normalized_approvals: int
    normalized_commands: int
    warnings: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class DbDiagnosticReport:
    """Read-only SQLite integrity diagnostic report (never mutates corrupt DBs)."""

    db_path: Path
    exists: bool
    healthy: bool
    schema_version: int | None
    integrity_messages: tuple[str, ...]
    available_backups: tuple[Path, ...]
    detail: str


def _sha256_file_sync(path: Path) -> str:
    """Compute lowercase SHA-256 hex digest of a file in bounded chunks."""
    hasher = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(65_536):
            hasher.update(chunk)
    return hasher.hexdigest()


def _write_atomic_bytes_sync(dest: Path, data: bytes, *, mode: int = 0o600) -> None:
    """Write bytes atomically via temp file in dest.parent -> fsync -> os.replace."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if os.name == "posix":
        os.chmod(dest.parent, 0o700)
    tmp_path = dest.parent / f".{dest.name}.tmp.{os.getpid()}.{secrets.token_hex(6)}"
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    try:
        view = memoryview(data)
        written = 0
        while written < len(view):
            written += os.write(fd, view[written:])
        os.fsync(fd)
    except BaseException:
        os.close(fd)
        tmp_path.unlink(missing_ok=True)
        raise
    os.close(fd)
    os.replace(tmp_path, dest)
    if os.name == "posix":
        os.chmod(dest, mode)


def _copy_verified_file_sync(src: Path, dest: Path, *, expected_sha256: str) -> int:
    """Read src, verify SHA-256, and atomically write to dest with 0600 permissions."""
    if not src.is_file():
        raise StorageError(f"Missing artifact blob '{src}'")
    data = src.read_bytes()
    actual = hashlib.sha256(data).hexdigest()
    if actual != expected_sha256.lower():
        raise StorageError(
            f"SHA-256 mismatch for '{src.name}'",
            details={"expected": expected_sha256.lower(), "actual": actual},
        )
    _write_atomic_bytes_sync(dest, data, mode=0o600)
    return len(data)


def _default_diacheirisi_version() -> str:
    """Return installed Diacheirisi package version or fallback 0.1.0."""
    try:
        return importlib.metadata.version("diacheirisi")
    except importlib.metadata.PackageNotFoundError:
        return "0.1.0"


def _offline_sqlite_backup_sync(src_path: Path, dst_path: Path) -> None:
    """Copy src_path to dst_path using SQLite's online backup API."""
    if not src_path.is_file():
        raise StorageError(f"Database file does not exist: '{src_path}'")
    dst_path.parent.mkdir(parents=True, exist_ok=True)
    if os.name == "posix":
        os.chmod(dst_path.parent, 0o700)
        fd = os.open(dst_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        os.close(fd)
    src_conn = sqlite3.connect(str(src_path), timeout=5.0)
    dst_conn = sqlite3.connect(str(dst_path))
    try:
        src_conn.backup(dst_conn)
    except sqlite3.Error as exc:
        raise StorageError(f"SQLite backup failed: {exc}") from exc
    finally:
        dst_conn.close()
        src_conn.close()
    if os.name == "posix":
        os.chmod(dst_path, 0o600)


def _sanitize_and_inspect_backup_db_sync(
    backup_db_path: Path,
) -> tuple[int, list[tuple[str, str]], tuple[BackupProjectRef, ...], tuple[str, ...]]:
    """Strip ephemeral auth sessions from backup DB and extract manifest metadata."""
    conn = sqlite3.connect(str(backup_db_path))
    conn.row_factory = sqlite3.Row
    try:
        # SEC-07/SEC-14: never persist bootstrap/session token hashes inside backups.
        conn.execute("DELETE FROM sessions")
        conn.commit()
        ver_row = conn.execute("PRAGMA user_version").fetchone()
        schema_version = int(ver_row[0]) if ver_row is not None else 0

        art_rows = conn.execute(
            "SELECT storage_key, sha256 FROM artifacts ORDER BY created_at_ms ASC, id ASC"
        ).fetchall()
        artifacts = [(str(r["storage_key"]), str(r["sha256"]).lower()) for r in art_rows]

        run_shas_by_proj: dict[str, list[str]] = {}
        for r in conn.execute("SELECT DISTINCT project_id, base_sha FROM workflow_runs").fetchall():
            run_shas_by_proj.setdefault(str(r["project_id"]), []).append(str(r["base_sha"]))

        proj_rows = conn.execute(
            """
            SELECT id, name, canonical_root, repo_identity, default_base_ref
              FROM projects
             ORDER BY created_at_ms ASC
            """
        ).fetchall()
        projects = tuple(
            BackupProjectRef(
                id=str(r["id"]),
                name=str(r["name"]),
                canonical_root=str(r["canonical_root"]),
                repo_identity=str(r["repo_identity"]),
                default_base_ref=str(r["default_base_ref"]),
                base_shas=tuple(sorted(run_shas_by_proj.get(str(r["id"]), ()))),
            )
            for r in proj_rows
        )

        scopes = sorted(
            {
                str(r[0])
                for r in conn.execute(
                    """
                    SELECT DISTINCT account_scope FROM runtime_hosts
                    UNION
                    SELECT DISTINCT account_scope FROM threads
                    """
                ).fetchall()
                if r[0] is not None and str(r[0]).strip()
            }
        )
        return schema_version, artifacts, projects, tuple(scopes)
    except sqlite3.Error as exc:
        raise StorageError(f"Failed inspecting backup database: {exc}") from exc
    finally:
        conn.close()


async def create_backup(
    *,
    db_path: Path,
    artifacts_dir: Path,
    data_dir: Path,
    output_dir: Path | None = None,
    db: Database | None = None,
    audit: AuditRepository | None = None,
    actor: str = "cli",
    diacheirisi_version: str | None = None,
    codex_pinned_version: str | None = None,
    now: datetime | None = None,
) -> BackupCreateResult:
    """Create a credential-free SQLite + artifact backup bundle with SHA-256 manifest."""
    ts = datetime.now(UTC) if now is None else now
    ts_str = ts.strftime("%Y%m%dT%H%M%SZ")
    backup_id = new_ulid("op")
    target_dir = (
        output_dir
        if output_dir is not None
        else data_dir / "backups" / f"backup-{ts_str}-{backup_id}"
    )
    if (target_dir / "manifest.json").exists():
        raise StorageError(f"Backup destination already contains manifest: '{target_dir}'")
    target_dir.mkdir(parents=True, exist_ok=True)
    if os.name == "posix":
        os.chmod(target_dir, 0o700)

    dest_db = target_dir / "diacheirisi.sqlite"
    if db is not None:
        await db.backup_to(dest_db)
        if os.name == "posix":
            os.chmod(dest_db, 0o600)
    else:
        await asyncio.to_thread(_offline_sqlite_backup_sync, db_path, dest_db)

    schema_version, artifacts, projects, account_scopes = await asyncio.to_thread(
        _sanitize_and_inspect_backup_db_sync, dest_db
    )
    db_sha256 = await asyncio.to_thread(_sha256_file_sync, dest_db)
    total_bytes = dest_db.stat().st_size

    def _copy_all_artifacts() -> tuple[dict[str, str], int]:
        """Verify and copy all DB-referenced artifact blobs into the backup bundle."""
        hashes: dict[str, str] = {}
        copied_bytes = 0
        for storage_key, expected_sha in artifacts:
            if _STORAGE_KEY_RE.match(storage_key) is None:
                raise StorageError(f"Invalid artifact storage key '{storage_key}'")
            if storage_key in hashes:
                continue
            src_blob = artifacts_dir / storage_key
            dst_blob = target_dir / "artifacts" / storage_key
            copied_bytes += _copy_verified_file_sync(
                src_blob, dst_blob, expected_sha256=expected_sha
            )
            hashes[storage_key] = expected_sha
        return hashes, copied_bytes

    artifact_hashes, art_bytes = await asyncio.to_thread(_copy_all_artifacts)
    total_bytes += art_bytes

    pinned_ver = (
        codex_pinned_version
        if codex_pinned_version is not None
        else load_compat_manifest().codex.pinned_version
    )
    pkg_ver = _default_diacheirisi_version() if diacheirisi_version is None else diacheirisi_version
    manifest = BackupManifest(
        created_at=ts,
        diacheirisi_version=pkg_ver,
        db_schema_version=schema_version,
        codex_pinned_version=pinned_ver,
        db_filename="diacheirisi.sqlite",
        db_sha256=db_sha256,
        artifact_hashes=artifact_hashes,
        projects=projects,
        account_scopes=account_scopes,
        contains_credentials=False,
    )
    manifest_bytes = (manifest.model_dump_json(by_alias=True, indent=2) + "\n").encode("utf-8")
    manifest_sha256 = hashlib.sha256(manifest_bytes).hexdigest()
    await asyncio.to_thread(
        _write_atomic_bytes_sync, target_dir / "manifest.json", manifest_bytes, mode=0o600
    )

    if db is not None:
        async with db.write_tx() as tx:
            await tx.execute(
                """
                INSERT INTO backup_records (
                    id, backup_path, manifest_sha256, db_sha256, schema_version,
                    artifact_count, total_bytes, created_by, created_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    backup_id,
                    str(target_dir),
                    manifest_sha256,
                    db_sha256,
                    max(1, schema_version),
                    len(artifact_hashes),
                    total_bytes,
                    actor,
                    dt_to_ms(ts),
                ),
            )
            if audit is not None:
                await audit.append(
                    tx,
                    actor=actor,
                    action="backup.create",
                    target=str(target_dir),
                    after_hash=manifest_sha256,
                    reason=f"Created backup with {len(artifact_hashes)} artifacts",
                    created_at=ts,
                )

    return BackupCreateResult(
        id=backup_id,
        backup_dir=target_dir,
        manifest=manifest,
        manifest_sha256=manifest_sha256,
        artifact_count=len(artifact_hashes),
        total_bytes=total_bytes,
    )


def _verify_backup_bundle_sync(backup_dir: Path) -> tuple[BackupManifest, Path]:
    """Validate backup manifest, DB SHA-256, PRAGMA integrity_check, and artifact hashes."""
    manifest_path = backup_dir / "manifest.json"
    if not manifest_path.is_file():
        raise ValidationError(f"Backup manifest not found: '{manifest_path}'")
    try:
        manifest = BackupManifest.model_validate_json(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValidationError(f"Invalid backup manifest '{manifest_path}': {exc}") from exc

    if Path(manifest.db_filename).name != manifest.db_filename or manifest.db_filename in ("", "."):
        raise ValidationError("Invalid dbFilename in backup manifest")
    backup_db_path = backup_dir / manifest.db_filename
    if not backup_db_path.is_file():
        raise StorageError(f"Backup database missing: '{backup_db_path}'")
    actual_db_sha = _sha256_file_sync(backup_db_path)
    if actual_db_sha != manifest.db_sha256.lower():
        raise StorageError(
            "Backup database SHA-256 mismatch",
            details={"expected": manifest.db_sha256.lower(), "actual": actual_db_sha},
        )

    conn = sqlite3.connect(f"{backup_db_path.resolve().as_uri()}?mode=ro", uri=True)
    try:
        rows = conn.execute("PRAGMA integrity_check").fetchall()
        messages = [str(r[0]) for r in rows]
        if messages != ["ok"]:
            raise StorageError(
                "Backup database failed PRAGMA integrity_check",
                details={"messages": messages},
            )
        ver_row = conn.execute("PRAGMA user_version").fetchone()
        actual_schema_version = int(ver_row[0]) if ver_row is not None else 0
        if actual_schema_version != manifest.db_schema_version:
            raise ValidationError(
                "Backup database schema version mismatch with manifest",
                details={
                    "expected": manifest.db_schema_version,
                    "actual": actual_schema_version,
                },
            )
        db_artifacts = conn.execute("SELECT storage_key, sha256 FROM artifacts").fetchall()
        for art_row in db_artifacts:
            storage_key = str(art_row[0])
            db_sha = str(art_row[1]).lower()
            manifest_sha = manifest.artifact_hashes.get(storage_key)
            if manifest_sha is None:
                raise ValidationError(
                    f"Backup manifest missing DB-referenced artifact '{storage_key}'"
                )
            if manifest_sha.lower() != db_sha:
                raise ValidationError(
                    f"Backup manifest artifact hash mismatch for '{storage_key}'",
                    details={"expected": db_sha, "actual": manifest_sha.lower()},
                )
    except sqlite3.Error as exc:
        raise StorageError(f"Backup database integrity check error: {exc}") from exc
    finally:
        conn.close()

    for storage_key, expected_sha in manifest.artifact_hashes.items():
        if _STORAGE_KEY_RE.match(storage_key) is None:
            raise ValidationError(f"Invalid artifact storage key '{storage_key}' in manifest")
        blob_path = backup_dir / "artifacts" / storage_key
        if not blob_path.is_file():
            raise StorageError(f"Missing artifact '{storage_key}' in backup")
        actual_sha = _sha256_file_sync(blob_path)
        if actual_sha != expected_sha.lower():
            raise StorageError(
                f"Backup artifact SHA-256 mismatch for '{storage_key}'",
                details={"expected": expected_sha.lower(), "actual": actual_sha},
            )
    return manifest, backup_db_path


async def _validate_restore_environment(
    manifest: BackupManifest,
    *,
    expected_account_scope: str | None,
    allow_account_mismatch: bool,
    git: GitCli | None,
) -> tuple[str, ...]:
    """Verify project roots, repo_identity, base refs/SHAs, and account scope compatibility."""
    warnings: list[str] = []
    if (
        expected_account_scope is not None
        and manifest.account_scopes
        and expected_account_scope not in manifest.account_scopes
    ):
        msg = (
            f"Account scope '{expected_account_scope}' does not match backup "
            f"scopes {list(manifest.account_scopes)}"
        )
        if not allow_account_mismatch:
            raise StateConflictError(msg)
        warnings.append(msg)

    if not manifest.projects:
        return tuple(warnings)

    owned_git = GitCli() if git is None else git
    try:
        for proj in manifest.projects:
            root = Path(proj.canonical_root)
            if not root.is_dir():
                raise ValidationError(f"Project root missing for '{proj.name}': '{root}'")
            canonical_root = canonicalize_path(root)
            try:
                common_res = await owned_git.run(canonical_root, ("rev-parse", "--git-common-dir"))
            except GitCommandError as exc:
                raise ValidationError(
                    f"Project root is not a valid Git repo: '{canonical_root}'"
                ) from exc
            raw_common = Path(common_res.stdout_text.strip())
            common_path = raw_common if raw_common.is_absolute() else (canonical_root / raw_common)
            if str(canonicalize_path(common_path)) != proj.repo_identity:
                raise ValidationError(
                    f"Git repoIdentity mismatch for '{proj.name}' at '{canonical_root}'"
                )
            await resolve_commit_sha(owned_git, canonical_root, proj.default_base_ref)
            for base_sha in proj.base_shas:
                await resolve_commit_sha(owned_git, canonical_root, base_sha)
    finally:
        if git is None:
            owned_git.close()
    return tuple(warnings)


def _normalize_restored_db_sync(
    db_path: Path,
    *,
    restore_ms: int,
    actor: str,
    backup_name: str,
    manifest_db_sha: str,
) -> tuple[int, int, int, int, int]:
    """Force restored active entities into PAUSED/RECONCILING/UNKNOWN matching _state_tables."""
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("BEGIN IMMEDIATE")

        # Normalize commands (PENDING -> FAILED; IN_FLIGHT/ACKNOWLEDGED -> UNKNOWN).
        c1 = conn.execute(
            "UPDATE commands SET state = 'FAILED', updated_at_ms = ? WHERE state = 'PENDING'",
            (restore_ms,),
        ).rowcount
        c2 = conn.execute(
            """
            UPDATE commands SET state = 'UNKNOWN', updated_at_ms = ?
             WHERE state IN ('IN_FLIGHT', 'ACKNOWLEDGED')
            """,
            (restore_ms,),
        ).rowcount
        norm_commands = c1 + c2

        # Normalize pending/sent approvals -> UNKNOWN (never auto-allow).
        norm_approvals = conn.execute(
            """
            UPDATE approvals SET state = 'UNKNOWN'
             WHERE state IN ('PENDING', 'DECISION_RECORDED', 'SENT')
            """
        ).rowcount

        # Close runtime hosts, open connections, and active thread bindings.
        conn.execute(
            """
            UPDATE runtime_hosts
               SET health = 'STOPPED', stopped_at_ms = ?
             WHERE health IN ('STARTING', 'HEALTHY', 'DEGRADED')
            """,
            (restore_ms,),
        )
        conn.execute(
            """
            UPDATE connections
               SET closed_at_ms = ?, close_reason = 'backup_restored'
             WHERE closed_at_ms IS NULL
            """,
            (restore_ms,),
        )
        conn.execute(
            "UPDATE thread_bindings SET released_at_ms = ? WHERE released_at_ms IS NULL",
            (restore_ms,),
        )
        conn.execute(
            "UPDATE leases SET state = 'RECONCILING', updated_at_ms = ? WHERE state = 'ACTIVE'",
            (restore_ms,),
        )

        # Normalize active attempts (CREATED -> FAILED; DISPATCHING/ACTIVE/STOP_REQUESTED ->
        # RECONCILING).
        a1 = conn.execute(
            """
            UPDATE attempts
               SET state = 'FAILED', failure_code = 'RESTORED_BEFORE_DISPATCH', updated_at_ms = ?
             WHERE state = 'CREATED'
            """,
            (restore_ms,),
        ).rowcount
        a2 = conn.execute(
            """
            UPDATE attempts SET state = 'RECONCILING', updated_at_ms = ?
             WHERE state IN ('DISPATCHING', 'ACTIVE', 'STOP_REQUESTED')
            """,
            (restore_ms,),
        ).rowcount
        norm_attempts = a1 + a2

        # Normalize tasks (RESERVED/RUNNING -> RECONCILING; VALIDATING/REVIEWING -> RETRY_WAIT).
        t1 = conn.execute(
            """
            UPDATE tasks SET status = 'RECONCILING', version = version + 1, updated_at_ms = ?
             WHERE status IN ('RESERVED', 'RUNNING')
            """,
            (restore_ms,),
        ).rowcount
        t2 = conn.execute(
            """
            UPDATE tasks SET status = 'RETRY_WAIT', version = version + 1, updated_at_ms = ?
             WHERE status IN ('VALIDATING', 'REVIEWING')
            """,
            (restore_ms,),
        ).rowcount
        norm_tasks = t1 + t2

        # Normalize workflow_runs matching RUN_TRANSITIONS + add PAUSED blocking reason.
        norm_runs = 0
        run_rows = conn.execute(
            """
            SELECT id, status, blocking_reasons_json
              FROM workflow_runs
             WHERE status IN (
                 'RUNNING', 'PAUSING', 'PAUSED', 'RECONCILING', 'AWAITING_PLAN_APPROVAL'
             )
            """
        ).fetchall()
        for row in run_rows:
            run_id = str(row["id"])
            status = str(row["status"])
            reasons = list(loads_str_tuple(str(row["blocking_reasons_json"])))
            if "PAUSED" not in reasons:
                reasons.append("PAUSED")
            active_attempt_row = conn.execute(
                """
                SELECT 1 FROM attempts a
                  JOIN tasks t ON t.id = a.task_id
                 WHERE t.run_id = ?
                   AND a.state IN (
                       'CREATED', 'DISPATCHING', 'ACTIVE', 'STOP_REQUESTED', 'RECONCILING'
                   )
                 LIMIT 1
                """,
                (run_id,),
            ).fetchone()
            if status == "RUNNING":
                new_status = "RECONCILING" if active_attempt_row is not None else "PAUSED"
            elif status == "PAUSING":
                new_status = "PAUSED"
            else:
                new_status = status
            conn.execute(
                """
                UPDATE workflow_runs
                   SET status = ?, blocking_reasons_json = ?,
                       version = version + 1, updated_at_ms = ?
                 WHERE id = ?
                """,
                (new_status, dumps_json(reasons), restore_ms, run_id),
            )
            if new_status != status or "PAUSED" not in loads_str_tuple(
                str(row["blocking_reasons_json"])
            ):
                norm_runs += 1

        conn.execute(
            """
            INSERT INTO audit_entries (
                id, actor, action, target, before_hash, after_hash,
                reason, operation_id, event_seq, created_at_ms
            ) VALUES (?, ?, 'backup.restore', ?, NULL, ?, ?, NULL, NULL, ?)
            """,
            (
                new_ulid("aud"),
                actor,
                str(db_path),
                manifest_db_sha,
                f"Restored backup {backup_name} in paused/reconciling state",
                restore_ms,
            ),
        )

        fk_violations = conn.execute("PRAGMA foreign_key_check").fetchall()
        if fk_violations:
            raise StorageError(
                "Restored database failed foreign_key_check",
                details={"violations": len(fk_violations)},
            )
        integrity = [str(r[0]) for r in conn.execute("PRAGMA integrity_check").fetchall()]
        if integrity != ["ok"]:
            raise StorageError("Restored database failed integrity_check")

        conn.commit()
        return norm_runs, norm_tasks, norm_attempts, norm_approvals, norm_commands
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()


async def restore_backup(
    backup_dir: Path,
    *,
    db_path: Path,
    artifacts_dir: Path,
    data_dir: Path,
    expected_account_scope: str | None = None,
    allow_account_mismatch: bool = False,
    git: GitCli | None = None,
    actor: str = "cli",
    now: datetime | None = None,
) -> RestoreReport:
    """Offline-only verified restore with WAL/SHM archival, EXDEV-safe swap, and PAUSED init."""
    data_dir.mkdir(parents=True, exist_ok=True)
    if os.name == "posix":
        os.chmod(data_dir, 0o700)
    lock_path = data_dir / "diacheirisi.lock"
    lock = FileLock(str(lock_path), timeout=0)
    try:
        lock.acquire()
    except Timeout as exc:
        raise StateConflictError(
            f"Cannot restore while Diacheirisi daemon is running (lock: '{lock_path}')"
        ) from exc
    if os.name == "posix" and lock_path.exists():
        os.chmod(lock_path, 0o600)

    try:
        manifest, backup_db_path = await asyncio.to_thread(_verify_backup_bundle_sync, backup_dir)
        warnings = await _validate_restore_environment(
            manifest,
            expected_account_scope=expected_account_scope,
            allow_account_mismatch=allow_account_mismatch,
            git=git,
        )
        ts = datetime.now(UTC) if now is None else now
        ts_str = ts.strftime("%Y%m%dT%H%M%SZ")
        restore_ms = dt_to_ms(ts)

        def _stage_and_swap() -> tuple[Path | None, int, tuple[int, int, int, int, int]]:
            """Archive existing DB+WAL/SHM, stage artifacts/DB in target dirs, normalize, swap."""
            db_path.parent.mkdir(parents=True, exist_ok=True)
            artifacts_dir.mkdir(parents=True, exist_ok=True)
            if os.name == "posix":
                os.chmod(db_path.parent, 0o700)
                os.chmod(artifacts_dir, 0o700)

            wal_path = db_path.parent / f"{db_path.name}-wal"
            shm_path = db_path.parent / f"{db_path.name}-shm"
            archive_dir: Path | None = None
            if db_path.exists() or wal_path.exists() or shm_path.exists():
                archive_dir = data_dir / "backups" / f"pre-restore-{ts_str}-{new_ulid('op')}"
                archive_dir.mkdir(parents=True, exist_ok=True)
                if os.name == "posix":
                    os.chmod(archive_dir, 0o700)
                for sidecar in (db_path, wal_path, shm_path):
                    if sidecar.exists():
                        archived = archive_dir / sidecar.name
                        shutil.move(str(sidecar), str(archived))
                        if os.name == "posix":
                            os.chmod(archived, 0o600)

            for storage_key, expected_sha in manifest.artifact_hashes.items():
                src_blob = backup_dir / "artifacts" / storage_key
                dst_blob = artifacts_dir / storage_key
                _copy_verified_file_sync(src_blob, dst_blob, expected_sha256=expected_sha)

            # Stage inside db_path.parent to prevent EXDEV across filesystems.
            nonce = secrets.token_hex(6)
            staged_db = db_path.parent / f".{db_path.name}.restore.{os.getpid()}.{nonce}"
            try:
                _copy_verified_file_sync(
                    backup_db_path, staged_db, expected_sha256=manifest.db_sha256
                )
                counts = _normalize_restored_db_sync(
                    staged_db,
                    restore_ms=restore_ms,
                    actor=actor,
                    backup_name=backup_dir.name,
                    manifest_db_sha=manifest.db_sha256,
                )
                fd = os.open(staged_db, os.O_RDONLY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
                os.replace(staged_db, db_path)
                if os.name == "posix":
                    os.chmod(db_path, 0o600)
            except BaseException:
                staged_db.unlink(missing_ok=True)
                raise
            return archive_dir, len(manifest.artifact_hashes), counts

        archive_dir, restored_arts, counts = await asyncio.to_thread(_stage_and_swap)
        return RestoreReport(
            backup_dir=backup_dir,
            restored_db_path=db_path,
            archived_pre_restore_dir=archive_dir,
            restored_artifact_count=restored_arts,
            normalized_runs=counts[0],
            normalized_tasks=counts[1],
            normalized_attempts=counts[2],
            normalized_approvals=counts[3],
            normalized_commands=counts[4],
            warnings=warnings,
        )
    finally:
        lock.release()


def _list_valid_backups_sync(backups_root: Path) -> tuple[Path, ...]:
    """List backup directories containing valid BackupManifest JSON sorted newest-first."""
    if not backups_root.is_dir():
        return ()
    valid: list[Path] = []
    for entry in sorted(backups_root.iterdir(), reverse=True):
        manifest_path = entry / "manifest.json"
        if not entry.is_dir() or not manifest_path.is_file():
            continue
        try:
            BackupManifest.model_validate_json(manifest_path.read_text(encoding="utf-8"))
        except OSError, ValueError:
            continue
        valid.append(entry)
    return tuple(valid)


def diagnose_sqlite_integrity(
    db_path: Path,
    *,
    data_dir: Path | None = None,
) -> DbDiagnosticReport:
    """Inspect SQLite integrity read-only without mutating or deleting corrupt files."""
    backups_root = (data_dir if data_dir is not None else db_path.parent) / "backups"
    available_backups = _list_valid_backups_sync(backups_root)
    if not db_path.exists():
        return DbDiagnosticReport(
            db_path=db_path,
            exists=False,
            healthy=True,
            schema_version=None,
            integrity_messages=(),
            available_backups=available_backups,
            detail=f"Database not yet created ({db_path})",
        )

    uri_base = db_path.resolve().as_uri()
    last_error: str | None = None
    for query in ("mode=ro", "mode=ro&immutable=1"):
        conn: sqlite3.Connection | None = None
        try:
            conn = sqlite3.connect(f"{uri_base}?{query}", uri=True)
            ver_row = conn.execute("PRAGMA user_version").fetchone()
            schema_version = int(cast("int", ver_row[0])) if ver_row is not None else None
            rows = conn.execute("PRAGMA quick_check(10)").fetchall()
            messages = tuple(str(r[0]) for r in rows)
            if messages == ("ok",):
                return DbDiagnosticReport(
                    db_path=db_path,
                    exists=True,
                    healthy=True,
                    schema_version=schema_version,
                    integrity_messages=messages,
                    available_backups=available_backups,
                    detail=f"SQLite integrity ok (schema v{schema_version})",
                )
            return DbDiagnosticReport(
                db_path=db_path,
                exists=True,
                healthy=False,
                schema_version=schema_version,
                integrity_messages=messages,
                available_backups=available_backups,
                detail=f"PRAGMA quick_check failed: {'; '.join(messages)}",
            )
        except sqlite3.Error as exc:
            last_error = str(exc)
        finally:
            if conn is not None:
                conn.close()

    return DbDiagnosticReport(
        db_path=db_path,
        exists=True,
        healthy=False,
        schema_version=None,
        integrity_messages=(last_error or "unreadable SQLite file",),
        available_backups=available_backups,
        detail=f"Database unreadable or corrupt: {last_error}",
    )
