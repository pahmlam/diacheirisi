"""Content-addressed SHA-256 artifact store with pre-write redaction and atomic durability."""

import asyncio
import hashlib
import os
import re
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from diacheirisi.core.redaction import redact_text
from diacheirisi.schemas.errors import NotFoundError, StorageError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import dumps_json, loads_dict, ms_to_dt, row_int, row_str
from diacheirisi.store.database import Database, WriteTransaction

_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")


@dataclass(frozen=True, slots=True)
class StoredArtifactBlob:
    """Result of writing a content-addressed artifact blob to disk."""

    sha256: str
    storage_key: str
    size_bytes: int
    sensitivity: str


@dataclass(frozen=True, slots=True)
class ArtifactMetadata:
    """Persisted artifact metadata row matching the `artifacts` SQLite table."""

    id: str
    producer_ref: str
    type: str
    sha256: str
    storage_key: str
    size_bytes: int
    sensitivity: str
    provenance: dict[str, object]
    created_at: datetime


def _validate_sha256(digest: str) -> str:
    """Validate that digest is a lowercase 64-character hex SHA-256 string."""
    normalized = digest.lower()
    if _SHA256_HEX_RE.match(normalized) is None:
        raise StorageError("Invalid SHA-256 artifact key")
    return normalized


class ArtifactStore:
    """Content-addressed artifact filesystem store under `<artifacts_dir>/<sha[:2]>/<sha>`."""

    def __init__(self, artifacts_dir: Path, *, extra_redact_paths: tuple[str, ...] = ()) -> None:
        """Initialize the artifact store directory and optional home/repo path redaction hints."""
        self._root = artifacts_dir
        self._extra_redact_paths = extra_redact_paths

    @property
    def root(self) -> Path:
        """Return the configured artifact root directory."""
        return self._root

    def _ensure_root(self) -> None:
        """Create the artifact root directory with restricted permissions if missing."""
        self._root.mkdir(parents=True, exist_ok=True)
        os.chmod(self._root, 0o700)

    def _blob_path(self, sha256: str) -> Path:
        """Resolve the shard path `<root>/<sha[:2]>/<sha>` safely."""
        valid_sha = _validate_sha256(sha256)
        return self._root / valid_sha[:2] / valid_sha

    def _write_bytes_sync(self, raw_bytes: bytes, *, sensitivity: str) -> StoredArtifactBlob:
        """Write bytes atomically via temp file -> fsync -> os.replace after hashing."""
        try:
            self._ensure_root()
            digest = hashlib.sha256(raw_bytes).hexdigest()
            storage_key = f"{digest[:2]}/{digest}"
            target = self._root / storage_key
            shard_dir = target.parent
            shard_dir.mkdir(parents=True, exist_ok=True)
            os.chmod(shard_dir, 0o700)

            if target.is_file():
                existing = target.read_bytes()
                if hashlib.sha256(existing).hexdigest() == digest:
                    return StoredArtifactBlob(
                        sha256=digest,
                        storage_key=storage_key,
                        size_bytes=len(existing),
                        sensitivity=sensitivity,
                    )

            tmp_name = f".{digest}.tmp.{os.getpid()}.{secrets.token_hex(6)}"
            tmp_path = shard_dir / tmp_name
            fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                view = memoryview(raw_bytes)
                written = 0
                while written < len(view):
                    written += os.write(fd, view[written:])
                os.fsync(fd)
            except BaseException:
                os.close(fd)
                if tmp_path.exists():
                    tmp_path.unlink(missing_ok=True)
                raise
            os.close(fd)
            os.replace(tmp_path, target)
            return StoredArtifactBlob(
                sha256=digest,
                storage_key=storage_key,
                size_bytes=len(raw_bytes),
                sensitivity=sensitivity,
            )
        except OSError as exc:
            raise StorageError(
                f"Failed to write artifact blob: {exc}",
                details={"cause": type(exc).__name__},
            ) from exc

    async def store_text(
        self,
        text: str,
        *,
        redact: bool = True,
        extra_paths: tuple[str, ...] = (),
    ) -> StoredArtifactBlob:
        """Redact secrets before hashing/writing UTF-8 artifact text atomically."""
        combined_paths = (*self._extra_redact_paths, *extra_paths)
        content = redact_text(text, extra_paths=combined_paths) if redact else text
        sensitivity = "redacted" if redact else "internal"
        encoded = content.encode("utf-8")
        return await asyncio.to_thread(self._write_bytes_sync, encoded, sensitivity=sensitivity)

    async def store_bytes(
        self,
        data: bytes,
        *,
        redact: bool = True,
        extra_paths: tuple[str, ...] = (),
    ) -> StoredArtifactBlob:
        """Store raw or UTF-8 redacted bytes atomically in the content-addressed store."""
        if redact:
            try:
                decoded = data.decode("utf-8")
            except UnicodeDecodeError:
                # Binary artifact cannot be text-redacted; store raw and mark internal.
                return await asyncio.to_thread(self._write_bytes_sync, data, sensitivity="internal")
            return await self.store_text(decoded, redact=True, extra_paths=extra_paths)
        return await asyncio.to_thread(self._write_bytes_sync, data, sensitivity="internal")

    def _read_bytes_sync(self, sha256: str) -> bytes:
        """Read an artifact blob and verify its SHA-256 checksum."""
        target = self._blob_path(sha256)
        if not target.is_file():
            raise NotFoundError(f"Artifact blob '{sha256}' not found")
        try:
            data = target.read_bytes()
        except OSError as exc:
            raise StorageError(
                f"Failed to read artifact '{sha256}': {exc}",
                details={"cause": type(exc).__name__},
            ) from exc
        actual = hashlib.sha256(data).hexdigest()
        if actual != sha256.lower():
            raise StorageError(
                f"Artifact '{sha256}' failed SHA-256 integrity verification",
                details={"expected": sha256.lower(), "actual": actual},
            )
        return data

    async def read_bytes(self, sha256: str) -> bytes:
        """Read and verify artifact bytes by SHA-256 digest."""
        return await asyncio.to_thread(self._read_bytes_sync, sha256)

    async def read_text(self, sha256: str) -> str:
        """Read and verify a UTF-8 artifact as text."""
        data = await self.read_bytes(sha256)
        try:
            return data.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise StorageError(f"Artifact '{sha256}' is not valid UTF-8") from exc

    def _sweep_orphans_sync(self, referenced_shas: frozenset[str]) -> int:
        """Remove leftover temp files and unreferenced artifact blobs on startup."""
        if not self._root.is_dir():
            return 0
        removed = 0
        try:
            for shard in list(self._root.iterdir()):
                if not shard.is_dir():
                    if shard.name.startswith(".") or ".tmp." in shard.name:
                        shard.unlink(missing_ok=True)
                        removed += 1
                    continue
                for entry in list(shard.iterdir()):
                    if entry.is_file() and (
                        entry.name.startswith(".")
                        or ".tmp." in entry.name
                        or _SHA256_HEX_RE.match(entry.name) is None
                        or entry.name not in referenced_shas
                    ):
                        entry.unlink(missing_ok=True)
                        removed += 1
                if not any(shard.iterdir()):
                    shard.rmdir()
        except OSError as exc:
            raise StorageError(
                f"Failed sweeping orphan artifacts: {exc}",
                details={"cause": type(exc).__name__},
            ) from exc
        return removed

    async def sweep_orphans(self, referenced_shas: set[str] | frozenset[str]) -> int:
        """Delete orphan temp files and unreferenced blobs not present in DB."""
        normalized = frozenset(sha.lower() for sha in referenced_shas)
        return await asyncio.to_thread(self._sweep_orphans_sync, normalized)

    async def record_metadata(
        self,
        tx: WriteTransaction,
        *,
        blob: StoredArtifactBlob,
        producer_ref: str,
        artifact_type: str,
        provenance: dict[str, object] | None = None,
        artifact_id: str | None = None,
        created_at: datetime | None = None,
    ) -> ArtifactMetadata:
        """Persist an artifact metadata row inside an active DB write transaction."""
        aid = new_ulid("art") if artifact_id is None else artifact_id
        now = datetime.now(UTC) if created_at is None else created_at
        prov = {} if provenance is None else provenance
        await tx.execute(
            """
            INSERT INTO artifacts (
                id, producer_ref, type, sha256, storage_key,
                size_bytes, sensitivity, provenance_json, created_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                aid,
                producer_ref,
                artifact_type,
                blob.sha256,
                blob.storage_key,
                blob.size_bytes,
                blob.sensitivity,
                dumps_json(prov),
                int(now.timestamp() * 1000),
            ),
        )
        return ArtifactMetadata(
            id=aid,
            producer_ref=producer_ref,
            type=artifact_type,
            sha256=blob.sha256,
            storage_key=blob.storage_key,
            size_bytes=blob.size_bytes,
            sensitivity=blob.sensitivity,
            provenance=prov,
            created_at=now,
        )

    async def get_metadata(self, db: Database, artifact_id: str) -> ArtifactMetadata | None:
        """Fetch persisted artifact metadata by ID from SQLite."""
        row = await db.fetch_one("SELECT * FROM artifacts WHERE id = ?", (artifact_id,))
        if row is None:
            return None
        return ArtifactMetadata(
            id=row_str(row, "id"),
            producer_ref=row_str(row, "producer_ref"),
            type=row_str(row, "type"),
            sha256=row_str(row, "sha256"),
            storage_key=row_str(row, "storage_key"),
            size_bytes=row_int(row, "size_bytes"),
            sensitivity=row_str(row, "sensitivity"),
            provenance=loads_dict(row_str(row, "provenance_json")),
            created_at=ms_to_dt(row_int(row, "created_at_ms")),
        )

    async def list_referenced_sha256s(self, db: Database) -> set[str]:
        """Return all SHA-256 digests currently referenced by the artifacts table."""
        rows = await db.fetch_all("SELECT DISTINCT sha256 FROM artifacts")
        return {str(row["sha256"]).lower() for row in rows}
