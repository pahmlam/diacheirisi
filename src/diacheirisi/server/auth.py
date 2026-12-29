"""Local one-time fragment pairing and HttpOnly SameSite=Strict session authentication."""

from __future__ import annotations

import secrets
from datetime import UTC, datetime, timedelta

from fastapi import Request, Response

from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.errors import AuthRequiredError
from diacheirisi.store.database import Database
from diacheirisi.store.repos.sessions import SessionRepository

SESSION_COOKIE_NAME = "diacheirisi_session"
_BOOTSTRAP_TTL_MINUTES = 15
_SESSION_TTL_HOURS = 24


def build_pairing_url(*, host: str, port: int, raw_token: str) -> str:
    """Build the local one-time pairing URL placing the secret strictly in the URL fragment."""
    # Spec §4.4 / SEC-01: keep bootstrap token in URL fragment (#token=) so logs never record it.
    display_host = "127.0.0.1" if host in {"127.0.0.1", "localhost", "::1"} else host
    return f"http://{display_host}:{port}/pair#token={raw_token}"


async def issue_bootstrap_token(
    db: Database,
    sessions: SessionRepository,
    *,
    now: datetime | None = None,
) -> tuple[str, datetime]:
    """Generate a high-entropy single-use pairing token and persist its SHA-256 hash."""
    raw_token = secrets.token_urlsafe(32)
    ts = datetime.now(UTC) if now is None else now
    expires_at = ts + timedelta(minutes=_BOOTSTRAP_TTL_MINUTES)
    async with db.write_tx() as tx:
        await sessions.create_token_record(
            tx,
            raw_token=raw_token,
            kind="bootstrap",
            expires_at=expires_at,
            now=ts,
        )
    return raw_token, expires_at


async def exchange_pairing_token(
    db: Database,
    sessions: SessionRepository,
    *,
    raw_token: str,
    now: datetime | None = None,
) -> tuple[str, datetime]:
    """Atomically consume a one-time pairing token and mint a new local session cookie token."""
    ts = datetime.now(UTC) if now is None else now
    session_token = secrets.token_urlsafe(32)
    expires_at = ts + timedelta(hours=_SESSION_TTL_HOURS)
    async with db.write_tx() as tx:
        await sessions.consume_bootstrap_token(tx, raw_token=raw_token, now=ts)
        await sessions.create_token_record(
            tx,
            raw_token=session_token,
            kind="session",
            expires_at=expires_at,
            now=ts,
        )
    return session_token, expires_at


def set_session_cookie(response: Response, *, session_token: str, expires_at: datetime) -> None:
    """Attach the HttpOnly SameSite=Strict session cookie to a pairing response."""
    max_age = max(1, int((expires_at - datetime.now(UTC)).total_seconds()))
    response.set_cookie(
        key=SESSION_COOKIE_NAME,
        value=session_token,
        max_age=max_age,
        httponly=True,
        samesite="strict",
        secure=False,
        path="/",
    )


async def authenticate_api_request(
    request: Request,
    *,
    config: DiacheirisiConfig,
    sessions: SessionRepository,
) -> str:
    """Validate local session cookie on protected API routes and return the actor label."""
    if not config.server.require_local_session:
        return "local-user"
    raw_cookie = request.cookies.get(SESSION_COOKIE_NAME)
    if not raw_cookie:
        raise AuthRequiredError("Missing local session cookie; pair via /pair#token=...")
    record = await sessions.get_valid_session(raw_cookie)
    if record is None:
        raise AuthRequiredError("Session cookie is invalid, expired, or revoked")
    return f"session:{record.id}"
