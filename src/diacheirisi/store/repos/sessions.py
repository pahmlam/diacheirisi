"""Typed repository for local pairing bootstrap tokens and HTTP session cookies."""

import hashlib
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime

from diacheirisi.schemas.errors import AuthRequiredError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import (
    dt_to_ms,
    ms_to_dt,
    opt_ms_to_dt,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, WriteTransaction


def hash_session_token(raw_token: str) -> str:
    """Compute SHA-256 hex digest so raw session/bootstrap secrets are never persisted."""
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class SessionRecord:
    """Persisted hashed local pairing token or authenticated session."""

    id: str
    token_hash: str
    kind: str
    consumed_at: datetime | None
    revoked_at: datetime | None
    expires_at: datetime
    created_at: datetime


def _decode_session(row: sqlite3.Row) -> SessionRecord:
    """Decode a sessions row into SessionRecord."""
    return SessionRecord(
        id=row_str(row, "id"),
        token_hash=row_str(row, "token_hash"),
        kind=row_str(row, "kind"),
        consumed_at=opt_ms_to_dt(row["consumed_at_ms"]),
        revoked_at=opt_ms_to_dt(row["revoked_at_ms"]),
        expires_at=ms_to_dt(row_int(row, "expires_at_ms")),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
    )


class SessionRepository:
    """SQLite repository for one-time pairing tokens and HttpOnly session records."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def create_token_record(
        self,
        tx: WriteTransaction,
        *,
        raw_token: str,
        kind: str,
        expires_at: datetime,
        now: datetime | None = None,
    ) -> SessionRecord:
        """Persist a hashed bootstrap or session token."""
        if kind not in {"bootstrap", "session"}:
            raise ValueError(f"Unsupported session kind '{kind}'")
        sid = new_ulid("op")
        ts = datetime.now(UTC) if now is None else now
        digest = hash_session_token(raw_token)
        await tx.execute(
            """
            INSERT INTO sessions (
                id, token_hash, kind, consumed_at_ms, revoked_at_ms, expires_at_ms, created_at_ms
            ) VALUES (?, ?, ?, NULL, NULL, ?, ?)
            """,
            (sid, digest, kind, dt_to_ms(expires_at), dt_to_ms(ts)),
        )
        return SessionRecord(
            id=sid,
            token_hash=digest,
            kind=kind,
            consumed_at=None,
            revoked_at=None,
            expires_at=expires_at,
            created_at=ts,
        )

    async def consume_bootstrap_token(
        self,
        tx: WriteTransaction,
        *,
        raw_token: str,
        now: datetime | None = None,
    ) -> SessionRecord:
        """Atomically consume a one-time bootstrap pairing token or raise AuthRequiredError."""
        ts = datetime.now(UTC) if now is None else now
        now_ms = dt_to_ms(ts)
        digest = hash_session_token(raw_token)
        cursor = await tx.execute(
            """
            UPDATE sessions
               SET consumed_at_ms = ?
             WHERE token_hash = ?
               AND kind = 'bootstrap'
               AND consumed_at_ms IS NULL
               AND revoked_at_ms IS NULL
               AND expires_at_ms > ?
            """,
            (now_ms, digest, now_ms),
        )
        if cursor.rowcount == 0:
            raise AuthRequiredError("Invalid, expired, or already-used pairing token")
        row = await tx.fetch_one("SELECT * FROM sessions WHERE token_hash = ?", (digest,))
        assert row is not None
        return _decode_session(row)

    async def get_valid_session(
        self,
        raw_token: str,
        *,
        now: datetime | None = None,
    ) -> SessionRecord | None:
        """Return an active, unrevoked, non-expired session record or None."""
        ts = datetime.now(UTC) if now is None else now
        now_ms = dt_to_ms(ts)
        digest = hash_session_token(raw_token)
        row = await self._db.fetch_one(
            """
            SELECT * FROM sessions
             WHERE token_hash = ?
               AND kind = 'session'
               AND revoked_at_ms IS NULL
               AND expires_at_ms > ?
            """,
            (digest, now_ms),
        )
        return None if row is None else _decode_session(row)

    async def revoke_session(
        self,
        tx: WriteTransaction,
        *,
        raw_token: str,
        now: datetime | None = None,
    ) -> None:
        """Revoke an active session cookie token."""
        ts = datetime.now(UTC) if now is None else now
        await tx.execute(
            "UPDATE sessions SET revoked_at_ms = ? WHERE token_hash = ?",
            (dt_to_ms(ts), hash_session_token(raw_token)),
        )

    async def prune_expired(self, tx: WriteTransaction, *, now: datetime | None = None) -> int:
        """Delete expired or consumed session/bootstrap records."""
        ts = datetime.now(UTC) if now is None else now
        cursor = await tx.execute(
            "DELETE FROM sessions WHERE expires_at_ms <= ? OR revoked_at_ms IS NOT NULL",
            (dt_to_ms(ts),),
        )
        return cursor.rowcount
