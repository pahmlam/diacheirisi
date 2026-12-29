"""Numbered SQL migration runner backed by SQLite PRAGMA user_version."""

import os
import re
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from diacheirisi.schemas.errors import StorageError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store.database import Database

_MIGRATION_FILENAME_RE = re.compile(r"^(\d{4})_([a-z0-9_]+)\.sql$")
_DEFAULT_MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"


@dataclass(frozen=True, slots=True)
class MigrationFile:
    """Discovered numbered SQL migration file."""

    version: int
    name: str
    path: Path


def _discover_migrations(migrations_dir: Path) -> list[MigrationFile]:
    """Scan migrations_dir and return numbered .sql files sorted by version."""
    if not migrations_dir.is_dir():
        raise StorageError(f"Migrations directory does not exist: '{migrations_dir}'")
    discovered: list[MigrationFile] = []
    seen_versions: set[int] = set()
    for entry in sorted(migrations_dir.iterdir()):
        if not entry.is_file() or entry.suffix != ".sql":
            continue
        match = _MIGRATION_FILENAME_RE.match(entry.name)
        if match is None:
            raise StorageError(f"Invalid migration filename format: '{entry.name}'")
        version = int(match.group(1))
        if version <= 0 or version in seen_versions:
            raise StorageError(f"Invalid or duplicate migration version in '{entry.name}'")
        seen_versions.add(version)
        discovered.append(MigrationFile(version=version, name=match.group(2), path=entry))
    discovered.sort(key=lambda item: item.version)
    return discovered


def _split_sql_statements(sql_text: str) -> list[str]:
    """Split a SQL script into individual executable statements without implicit commits."""
    statements: list[str] = []
    buffer: list[str] = []
    for line in sql_text.splitlines(keepends=True):
        stripped = line.strip()
        if not buffer and (not stripped or stripped.startswith("--")):
            continue
        buffer.append(line)
        candidate = "".join(buffer)
        if sqlite3.complete_statement(candidate):
            cleaned = candidate.strip()
            if cleaned:
                statements.append(cleaned)
            buffer.clear()
    leftover = "".join(buffer).strip()
    if leftover and not all(
        ln.strip() == "" or ln.strip().startswith("--") for ln in leftover.splitlines()
    ):
        raise StorageError("Incomplete trailing SQL statement in migration script")
    return statements


def _apply_migration_sync(conn: sqlite3.Connection, migration: MigrationFile) -> None:
    """Execute all statements in a single migration and advance PRAGMA user_version."""
    sql_text = migration.path.read_text(encoding="utf-8")
    for statement in _split_sql_statements(sql_text):
        conn.execute(statement)
    # SQLite PRAGMA user_version accepts integer literals only, validated as positive int above.
    conn.execute(f"PRAGMA user_version = {migration.version}")


async def get_schema_version(db: Database) -> int:
    """Read the current SQLite schema version from PRAGMA user_version."""
    row = await db.fetch_one("PRAGMA user_version")
    if row is None:
        return 0
    return int(row[0])


def _prepare_pre_migration_backup_path(
    db_path: Path,
    *,
    current_version: int,
    target_version: int,
) -> Path:
    """Create a 0600 destination path for an automatic pre-migration SQLite backup."""
    backups_dir = db_path.parent / "backups"
    backups_dir.mkdir(parents=True, exist_ok=True)
    if os.name == "posix":
        os.chmod(backups_dir, 0o700)
    ts = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    stem = f"pre-migration-v{current_version}-to-v{target_version}-{ts}"
    candidate = backups_dir / f"{stem}.sqlite"
    if candidate.exists():
        candidate = backups_dir / f"{stem}-{new_ulid('op')[-6:]}.sqlite"
    if os.name == "posix":
        fd = os.open(candidate, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.close(fd)
        os.chmod(candidate, 0o600)
    return candidate


async def apply_migrations(
    db: Database,
    *,
    migrations_dir: Path | None = None,
) -> list[int]:
    """Apply all pending numbered SQL migrations atomically inside a write transaction."""
    target_dir = _DEFAULT_MIGRATIONS_DIR if migrations_dir is None else migrations_dir
    migrations = _discover_migrations(target_dir)
    if not migrations:
        return []

    target_version = migrations[-1].version
    current_before = await get_schema_version(db)
    # Spec WS-6: snapshot existing non-empty databases before applying schema upgrades.
    if 0 < current_before < target_version and str(db.db_path) != ":memory:":
        backup_path = _prepare_pre_migration_backup_path(
            db.db_path,
            current_version=current_before,
            target_version=target_version,
        )
        await db.backup_to(backup_path)
        if os.name == "posix":
            os.chmod(backup_path, 0o600)

    applied: list[int] = []

    async with db.write_tx() as tx:

        def _run_pending(conn: sqlite3.Connection) -> list[int]:
            """Apply all migrations newer than PRAGMA user_version inside the active transaction."""
            row = conn.execute("PRAGMA user_version").fetchone()
            current_version = int(row[0]) if row is not None else 0
            newly_applied: list[int] = []
            for migration in migrations:
                if migration.version <= current_version:
                    continue
                _apply_migration_sync(conn, migration)
                newly_applied.append(migration.version)
            return newly_applied

        applied = await tx.run(_run_pending)
    return applied
