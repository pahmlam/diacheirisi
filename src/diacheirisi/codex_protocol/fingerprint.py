"""Canonical schema fingerprint and compatibility manifest helpers."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field


class PythonCompat(BaseModel):
    """Supported Python runtime constraints."""

    model_config = ConfigDict(frozen=True, extra="forbid", populate_by_name=True)

    min_version: str = Field(alias="minVersion")
    tested_versions: list[str] = Field(alias="testedVersions")


class CodexCompat(BaseModel):
    """Pinned Codex App Server version and schema fingerprints."""

    model_config = ConfigDict(frozen=True, extra="forbid", populate_by_name=True)

    pinned_version: str = Field(alias="pinnedVersion")
    schema_fingerprint: str = Field(alias="schemaFingerprint")
    experimental_schema_fingerprint: str | None = Field(
        default=None,
        alias="experimentalSchemaFingerprint",
    )
    verified: dict[str, str] = Field(default_factory=dict)
    pending_platforms: list[str] = Field(default_factory=list, alias="pendingPlatforms")


class GitCompat(BaseModel):
    """Minimum Git version and OS verification tracking."""

    model_config = ConfigDict(frozen=True, extra="forbid", populate_by_name=True)

    min_version: str = Field(alias="minVersion")
    verified: dict[str, str] = Field(default_factory=dict)
    pending_platforms: list[str] = Field(default_factory=list, alias="pendingPlatforms")


class SqliteCompat(BaseModel):
    """Minimum SQLite version and OS verification tracking."""

    model_config = ConfigDict(frozen=True, extra="forbid", populate_by_name=True)

    min_version: str = Field(alias="minVersion")
    verified: dict[str, str] = Field(default_factory=dict)
    pending_platforms: list[str] = Field(default_factory=list, alias="pendingPlatforms")


class CompatManifest(BaseModel):
    """Root compatibility manifest stored in compat.json."""

    model_config = ConfigDict(frozen=True, extra="forbid", populate_by_name=True)

    schema_version: int = Field(alias="schemaVersion")
    python: PythonCompat
    codex: CodexCompat
    git: GitCompat
    sqlite: SqliteCompat | None = None


# Compute a deterministic SHA-256 fingerprint over sorted canonical JSON Schema files.
def compute_schema_fingerprint(schema_dir: Path) -> str:
    if not schema_dir.is_dir():
        msg = f"Schema directory does not exist: {schema_dir}"
        raise FileNotFoundError(msg)

    hasher = hashlib.sha256()
    json_files = sorted(
        (path for path in schema_dir.rglob("*.json") if path.is_file()),
        key=lambda item: item.relative_to(schema_dir).as_posix(),
    )
    if not json_files:
        msg = f"No JSON Schema files found in {schema_dir}"
        raise ValueError(msg)

    for json_file in json_files:
        rel_path = json_file.relative_to(schema_dir).as_posix()
        parsed: object = json.loads(json_file.read_text(encoding="utf-8"))
        # Canonical serialization eliminates key-order and whitespace variance across runs.
        canonical = json.dumps(parsed, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        hasher.update(rel_path.encode("utf-8"))
        hasher.update(b"\n")
        hasher.update(canonical.encode("utf-8"))
        hasher.update(b"\n")

    return f"sha256:{hasher.hexdigest()}"


# Resolve compat.json from the repo root in editable checkouts or wheel fallback.
def default_compat_path() -> Path:
    resolved = Path(__file__).resolve()
    if len(resolved.parents) > 3:
        repo_candidate = resolved.parents[3] / "compat.json"
        if repo_candidate.is_file():
            return repo_candidate
    return resolved.parent / "compat.json"


# Load and validate compat.json into a frozen CompatManifest model.
def load_compat_manifest(compat_path: Path | None = None) -> CompatManifest:
    target = compat_path if compat_path is not None else default_compat_path()
    raw: object = json.loads(target.read_text(encoding="utf-8"))
    return CompatManifest.model_validate(raw)


# Check whether a schema directory matches the pinned fingerprint in compat.json.
def verify_schema_fingerprint(
    schema_dir: Path,
    compat_path: Path | None = None,
) -> bool:
    manifest = load_compat_manifest(compat_path)
    actual = compute_schema_fingerprint(schema_dir)
    return actual == manifest.codex.schema_fingerprint
