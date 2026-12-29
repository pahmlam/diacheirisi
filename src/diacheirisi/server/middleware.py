"""Security middleware, Host/Origin validation, CSP headers, and mutation guards."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Awaitable, Callable
from urllib.parse import urlsplit

from fastapi import Request, Response
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.types import ASGIApp

from diacheirisi.schemas.config import ServerConfig
from diacheirisi.schemas.errors import (
    DiacheirisiError,
    OriginRejectedError,
    StaleVersionError,
    ValidationError,
)
from diacheirisi.store.journal import IdempotencyRecord, IdempotencyStore

CSP_POLICY = (
    "default-src 'self'; "
    "script-src 'self'; "
    "style-src 'self'; "
    "font-src 'self'; "
    "connect-src 'self'; "
    "frame-ancestors 'none'"
)

_MUTATING_METHODS: frozenset[str] = frozenset({"POST", "PUT", "PATCH", "DELETE"})
_LOOPBACK_NETLOC_RE = re.compile(r"^(?:127\.0\.0\.1|localhost|\[::1\]):(\d+)$", re.IGNORECASE)


def _allowed_hosts(server_cfg: ServerConfig, active_port: int | None = None) -> frozenset[str]:
    """Compute exact allowed Host header values for the configured local port."""
    port = active_port if active_port is not None else server_cfg.port
    if port <= 0:
        return frozenset()
    hosts = {f"127.0.0.1:{port}", f"localhost:{port}", f"[::1]:{port}"}
    if port == 80:
        hosts.update({"127.0.0.1", "localhost", "[::1]"})
    return frozenset(hosts)


def _allowed_origins(server_cfg: ServerConfig, active_port: int | None = None) -> frozenset[str]:
    """Compute exact allowed Origin header values for the configured local port."""
    port = active_port if active_port is not None else server_cfg.port
    if port <= 0:
        return frozenset()
    origins = {
        f"http://127.0.0.1:{port}",
        f"http://localhost:{port}",
        f"http://[::1]:{port}",
    }
    if port == 80:
        origins.update({"http://127.0.0.1", "http://localhost", "http://[::1]"})
    return frozenset(origins)


def is_allowed_host(
    host_header: str | None, server_cfg: ServerConfig, active_port: int | None
) -> bool:
    """Validate Host header against the local loopback allowlist (blocks DNS rebinding)."""
    if not host_header:
        return False
    normalized = host_header.strip().lower()
    port = active_port if active_port is not None else server_cfg.port
    if port <= 0:
        return _LOOPBACK_NETLOC_RE.match(normalized) is not None
    return normalized in _allowed_hosts(server_cfg, port)


def is_allowed_origin(
    origin_or_referer: str,
    server_cfg: ServerConfig,
    active_port: int | None,
) -> bool:
    """Validate an Origin or Referer URL against the exact local origin allowlist."""
    cleaned = origin_or_referer.strip()
    if not cleaned or cleaned.lower() == "null":
        return False
    parsed = urlsplit(cleaned)
    if parsed.scheme.lower() != "http" or not parsed.netloc:
        return False
    origin = f"http://{parsed.netloc.lower()}"
    port = active_port if active_port is not None else server_cfg.port
    if port <= 0:
        return _LOOPBACK_NETLOC_RE.match(parsed.netloc.lower()) is not None
    return origin in _allowed_origins(server_cfg, port)


class SecurityMiddleware(BaseHTTPMiddleware):
    """Enforces Host allowlist, Origin/Referer CSRF checks on mutations, and strict CSP."""

    def __init__(self, app: ASGIApp, *, server_config: ServerConfig) -> None:
        """Bind middleware to the configured ServerConfig."""
        super().__init__(app)
        self._server_config = server_config

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        """Validate request origin/host headers and attach security headers to all responses."""
        active_port_obj: object = getattr(request.app.state, "bound_port", None)
        active_port = active_port_obj if isinstance(active_port_obj, int) else None

        host_header = request.headers.get("host")
        if not is_allowed_host(host_header, self._server_config, active_port):
            err = OriginRejectedError(
                "Rejected request with disallowed Host header",
                details={"host": host_header or ""},
            )
            return _error_json_response(err)

        if request.method.upper() in _MUTATING_METHODS:
            sec_fetch = request.headers.get("sec-fetch-site")
            if sec_fetch is not None and sec_fetch.strip().lower() not in {"same-origin", "none"}:
                err = OriginRejectedError(
                    "Rejected cross-site mutation request",
                    details={"secFetchSite": sec_fetch},
                )
                return _error_json_response(err)

            origin = request.headers.get("origin")
            if origin is not None:
                if not is_allowed_origin(origin, self._server_config, active_port):
                    err = OriginRejectedError(
                        "Rejected mutation with disallowed Origin header",
                        details={"origin": origin},
                    )
                    return _error_json_response(err)
            else:
                referer = request.headers.get("referer")
                if referer is not None and not is_allowed_origin(
                    referer, self._server_config, active_port
                ):
                    err = OriginRejectedError(
                        "Rejected mutation with disallowed Referer header",
                        details={"referer": referer},
                    )
                    return _error_json_response(err)

        response = await call_next(request)
        apply_security_headers(response)
        return response


def apply_security_headers(response: Response) -> None:
    """Attach strict CSP, anti-sniffing, and framing headers to HTTP responses."""
    response.headers["Content-Security-Policy"] = CSP_POLICY
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["X-Frame-Options"] = "DENY"


def _error_json_response(
    exc: DiacheirisiError, *, correlation_id: str | None = None
) -> JSONResponse:
    """Serialize a DiacheirisiError into a JSONResponse with security headers."""
    resp = JSONResponse(
        status_code=exc.http_status,
        content=exc.to_envelope(correlation_id=correlation_id).model_dump(by_alias=True),
    )
    apply_security_headers(resp)
    return resp


async def diacheirisi_exception_handler(request: Request, exc: Exception) -> Response:
    """Convert DiacheirisiError exceptions into structured ErrorEnvelope responses."""
    correlation_id = request.headers.get("x-correlation-id")
    if isinstance(exc, DiacheirisiError):
        return _error_json_response(exc, correlation_id=correlation_id)
    wrapped = DiacheirisiError("Unexpected internal server error")
    return _error_json_response(wrapped, correlation_id=correlation_id)


def compute_canonical_payload_hash(raw_body: bytes) -> str:
    """Compute a stable SHA-256 hash over canonicalized JSON or raw request bytes."""
    stripped = raw_body.strip()
    if not stripped:
        return hashlib.sha256(b"").hexdigest()
    try:
        parsed: object = json.loads(stripped)
    except ValueError:
        return hashlib.sha256(stripped).hexdigest()
    canonical = json.dumps(parsed, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


async def check_idempotency(
    request: Request,
    *,
    store: IdempotencyStore,
    actor: str,
    route: str,
) -> tuple[str, str, IdempotencyRecord | None]:
    """Validate required Idempotency-Key header and look up prior replay or 409 conflict."""
    key = request.headers.get("idempotency-key")
    if not key or not key.strip():
        raise ValidationError(
            "Missing required Idempotency-Key header",
            details={"header": "Idempotency-Key"},
        )
    clean_key = key.strip()
    raw_body = await request.body()
    payload_hash = compute_canonical_payload_hash(raw_body)
    existing = await store.lookup(
        actor=actor,
        route=route,
        key=clean_key,
        payload_hash=payload_hash,
    )
    return clean_key, payload_hash, existing


def parse_if_match_version(request: Request, *, fallback_version: int | None = None) -> int:
    """Extract optimistic version integer from If-Match header or fallback_version."""
    raw_header = request.headers.get("if-match")
    if raw_header is not None and raw_header.strip():
        cleaned = raw_header.strip()
        if cleaned.startswith("W/"):
            cleaned = cleaned[2:].strip()
        cleaned = cleaned.strip('"').strip()
        try:
            version = int(cleaned)
        except ValueError as exc:
            raise ValidationError(
                "Invalid If-Match version header; expected integer revision",
                details={"ifMatch": raw_header},
            ) from exc
        if version < 1:
            raise ValidationError(
                "If-Match version must be >= 1",
                details={"ifMatch": raw_header},
            )
        return version

    if fallback_version is not None:
        if fallback_version < 1:
            raise ValidationError("expectedVersion must be >= 1")
        return fallback_version

    raise StaleVersionError(
        "Missing required If-Match version header for mutable resource update",
        details={"header": "If-Match"},
    )
