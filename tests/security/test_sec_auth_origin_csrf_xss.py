"""Security tests for local auth, Origin/Host/CSRF, CSP, path traversal, and XSS (SEC-01, 02)."""

from __future__ import annotations

import os
import re
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import httpx
import pytest
from pydantic import ValidationError as PydanticValidationError

from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.schemas.config import DiacheirisiConfig, ServerConfig
from diacheirisi.server.app import create_app
from diacheirisi.server.auth import SESSION_COOKIE_NAME
from diacheirisi.server.context import AppContext


# Initialize a minimal Git repository for security API tests.
def _init_git_repo(repo_path: Path) -> None:
    """Create a disposable clean Git repository with one initial commit."""
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi Sec"),
        ("config", "user.email", "sec@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "README.md").write_text("sec-test\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "init"],
        check=True,
        capture_output=True,
    )


# Verify SEC-01 rejects non-loopback bind addresses in ServerConfig.
@pytest.mark.security
def test_sec01_non_loopback_server_host_rejected() -> None:
    """Ensure ServerConfig rejects wildcard and remote bind addresses."""
    for bad_host in ("0.0.0.0", "::", "192.168.1.10", "example.com"):
        with pytest.raises(PydanticValidationError):
            ServerConfig(host=bad_host)


# Verify SEC-01 enforces fragment-only pairing, single-use tokens, cookie expiry, and revocation.
@pytest.mark.security
async def test_sec01_auth_cookie_tamper_expiry_revocation_and_fragment_only(
    tmp_path: Path,
) -> None:
    """Verify missing, tampered, expired, and revoked cookies fail with 401 UNAUTHENTICATED."""
    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        assert len(pairing_urls) == 1
        assert "#token=" in pairing_urls[0]
        assert "?token=" not in pairing_urls[0]
        raw_token = pairing_urls[0].split("#token=", 1)[1]

        # 1. Missing cookie fails closed.
        missing = await client.get("/api/v1/projects")
        assert missing.status_code == 401
        assert missing.json()["error"]["code"] == "UNAUTHENTICATED"

        # 2. Tampered session cookie fails closed.
        tampered = await client.get(
            "/api/v1/projects",
            cookies={SESSION_COOKIE_NAME: "forged_session_token_value"},
        )
        assert tampered.status_code == 401
        assert tampered.json()["error"]["code"] == "UNAUTHENTICATED"

        # 3. Valid pairing sets HttpOnly SameSite=Strict cookie; bootstrap token cannot replay.
        pair = await client.post("/api/v1/auth/pair", json={"token": raw_token})
        assert pair.status_code == 200
        set_cookie = pair.headers.get("set-cookie", "")
        assert "HttpOnly" in set_cookie
        assert "samesite=strict" in set_cookie.lower()

        replay = await client.post("/api/v1/auth/pair", json={"token": raw_token})
        assert replay.status_code == 401

        assert (await client.get("/api/v1/projects")).status_code == 200

        # 4. Expired session token in DB is rejected.
        ctx = cast("AppContext", app.state.ctx)
        past_ms = int((datetime.now(UTC) - timedelta(hours=2)).timestamp() * 1000)
        async with ctx.db.write_tx() as tx:
            await tx.execute(
                "UPDATE sessions SET expires_at_ms = ? WHERE kind = 'session'",
                (past_ms,),
            )
        expired = await client.get("/api/v1/projects")
        assert expired.status_code == 401

        # 5. Revoked session token in DB is rejected even with future expiry.
        future_ms = int((datetime.now(UTC) + timedelta(hours=4)).timestamp() * 1000)
        rev_ms = int(datetime.now(UTC).timestamp() * 1000)
        async with ctx.db.write_tx() as tx:
            await tx.execute(
                "UPDATE sessions SET expires_at_ms = ?, revoked_at_ms = ? WHERE kind = 'session'",
                (future_ms, rev_ms),
            )
        revoked = await client.get("/api/v1/projects")
        assert revoked.status_code == 401


# Verify SEC-01 blocks DNS rebinding, CSRF Origin/Referer/Sec-Fetch-Site, and static traversal.
@pytest.mark.security
async def test_sec01_origin_host_csrf_csp_and_static_symlink_containment(
    tmp_path: Path,
) -> None:
    """Verify Host/Origin/Referer/Sec-Fetch-Site enforcement, CSP headers, and symlink escape."""
    static_dir = tmp_path / "static"
    static_dir.mkdir(parents=True)
    (static_dir / "index.html").write_text("<html><body>SPA</body></html>\n", encoding="utf-8")
    outside_secret = tmp_path / "host_secret.txt"
    outside_secret.write_text("TOP_SECRET_HOST_FILE\n", encoding="utf-8")
    escaped_link = static_dir / "leak.txt"
    os.symlink(outside_secret, escaped_link)

    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        static_dir=static_dir,
        pairing_url_callback=pairing_urls.append,
    )

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        raw_token = pairing_urls[0].split("#token=", 1)[1]
        pair = await client.post("/api/v1/auth/pair", json={"token": raw_token})
        assert pair.status_code == 200

        # Strict CSP & framing headers on all responses.
        csp = pair.headers.get("content-security-policy", "")
        assert "default-src 'self'" in csp
        assert "script-src 'self'" in csp
        assert "frame-ancestors 'none'" in csp
        assert pair.headers.get("x-content-type-options") == "nosniff"
        assert pair.headers.get("x-frame-options") == "DENY"
        assert pair.headers.get("referrer-policy") == "no-referrer"

        # Forged Host headers rejected with 403 FORBIDDEN_ORIGIN.
        for bad_host in ("evil.attacker:8765", "127.0.0.1:9999", "localhost.evil:8765"):
            res = await client.get("/api/v1/projects", headers={"Host": bad_host})
            assert res.status_code == 403
            assert res.json()["error"]["code"] == "FORBIDDEN_ORIGIN"

        # Forged Origin, null Origin, Referer, and Sec-Fetch-Site rejected on mutations.
        for bad_headers in (
            {"Origin": "http://evil.attacker", "Idempotency-Key": "o1"},
            {"Origin": "null", "Idempotency-Key": "o2"},
            {"Origin": "https://127.0.0.1:8765", "Idempotency-Key": "o3"},
            {"Referer": "http://evil.attacker/pwn.html", "Idempotency-Key": "r1"},
            {"Sec-Fetch-Site": "cross-site", "Idempotency-Key": "s1"},
        ):
            res = await client.post("/api/v1/projects", headers=bad_headers, json={"path": "/tmp"})
            assert res.status_code == 403
            assert res.json()["error"]["code"] == "FORBIDDEN_ORIGIN"

        # Static SPA symlink escape & traversal must never leak outside_secret.
        for probe in ("/leak.txt", "/../host_secret.txt", "/%2e%2e/host_secret.txt"):
            res = await client.get(probe)
            assert "TOP_SECRET_HOST_FILE" not in res.text


# Verify SEC-02 XSS payloads stay JSON/plain text and React UI has zero raw HTML sinks.
@pytest.mark.security
async def test_sec02_xss_payloads_json_only_and_no_dangerous_html_in_web(
    tmp_path: Path,
) -> None:
    """Verify XSS/ANSI payloads return strictly as JSON and web/src uses zero HTML sinks."""
    repo_root = Path(__file__).resolve().parents[2]
    web_src = repo_root / "web" / "src"
    comment_re = re.compile(r"/\*.*?\*/|//[^\n]*", re.DOTALL)
    dangerous_re = re.compile(r"dangerouslySetInnerHTML|\.innerHTML\s*=|document\.write\s*\(")
    for ts_file in list(web_src.rglob("*.tsx")) + list(web_src.rglob("*.ts")):
        content = comment_re.sub("", ts_file.read_text(encoding="utf-8"))
        assert dangerous_re.search(content) is None, f"Unsafe HTML sink in {ts_file}"

    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        raw_token = pairing_urls[0].split("#token=", 1)[1]
        await client.post("/api/v1/auth/pair", json={"token": raw_token})
        proj = (
            await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "xss-p"},
                json={"path": str(repo_path)},
            )
        ).json()["project"]

        xss_strings = (
            "<script>alert('xss')</script>",
            "<img src=x onerror=alert(document.cookie)>",
            "javascript:alert(1)",
            "\x1b[31mFAKE_TERMINAL_ESCAPE\x1b[0m",
        )
        for idx, payload in enumerate(xss_strings):
            resp = await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": f"xss-t-{idx}"},
                json={"title": payload, "objective": f"Notes: {payload}"},
            )
            assert resp.status_code == 201
            assert resp.headers["content-type"].startswith("application/json")
            assert resp.json()["title"] == payload
