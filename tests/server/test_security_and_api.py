"""Tests for local session pairing, Host/Origin/CSRF/CSP security (AC-34), and AC-41."""

from __future__ import annotations

import asyncio
import subprocess
from pathlib import Path

import httpx

from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.schemas.config import DiacheirisiConfig, ServerConfig
from diacheirisi.server.app import create_app


# Create a minimal clean Git repository in repo_path for API project tests.
def _init_git_repo(repo_path: Path) -> None:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi Test"),
        ("config", "user.email", "test@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "README.md").write_text("hello\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "init"],
        check=True,
        capture_output=True,
    )


# Verify pairing URL places secret strictly in URL fragment and exchanges once for HttpOnly cookie.
async def test_pairing_url_fragment_exchange_sets_httponly_samesite_cookie(
    tmp_path: Path,
) -> None:
    pairing_urls: list[str] = []
    cfg = DiacheirisiConfig(server=ServerConfig(host="127.0.0.1", port=8765))
    app = create_app(
        cfg,
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )

    async with app.router.lifespan_context(app):
        assert len(pairing_urls) == 1
        url = pairing_urls[0]
        assert "#token=" in url
        assert "?token=" not in url
        raw_token = url.split("#token=", 1)[1]

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            pair_resp = await client.post("/api/v1/auth/pair", json={"token": raw_token})
            assert pair_resp.status_code == 200
            assert pair_resp.json()["authenticated"] is True
            set_cookie = pair_resp.headers.get("set-cookie", "")
            assert "HttpOnly" in set_cookie
            assert "samesite=strict" in set_cookie.lower()

            # Paired cookie grants access to protected routes.
            authed = await client.get("/api/v1/projects")
            assert authed.status_code == 200

            # Bootstrap token is single-use and cannot be replayed.
            replay = await client.post("/api/v1/auth/pair", json={"token": raw_token})
            assert replay.status_code == 401
            assert replay.json()["error"]["code"] == "UNAUTHENTICATED"
    await asyncio.sleep(0)


# Verify AC-34 blocks unauthenticated calls, DNS rebinding, CSRF, XSS injection, and raw shell.
async def test_ac34_blocks_unauthenticated_foreign_host_origin_xss_and_shell(
    tmp_path: Path,
) -> None:
    pairing_urls: list[str] = []
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)

    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )

    async with app.router.lifespan_context(app):
        raw_token = pairing_urls[0].split("#token=", 1)[1]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            # 1. Unauthenticated request is rejected with 401 + CSP headers.
            unauth = await client.get("/api/v1/projects")
            assert unauth.status_code == 401
            assert unauth.json()["error"]["code"] == "UNAUTHENTICATED"
            csp = unauth.headers.get("content-security-policy", "")
            assert "default-src 'self'" in csp
            assert "script-src 'self'" in csp
            assert "frame-ancestors 'none'" in csp
            assert unauth.headers.get("x-content-type-options") == "nosniff"
            assert unauth.headers.get("x-frame-options") == "DENY"

            # Health endpoint remains accessible without session cookie.
            health = await client.get("/api/v1/health")
            assert health.status_code == 200

            # Pair local session.
            pair = await client.post("/api/v1/auth/pair", json={"token": raw_token})
            assert pair.status_code == 200

            # 2. DNS rebinding (foreign Host header) rejected with 403 FORBIDDEN_ORIGIN.
            forged_host = await client.get(
                "/api/v1/projects",
                headers={"Host": "evil.attacker:8765"},
            )
            assert forged_host.status_code == 403
            assert forged_host.json()["error"]["code"] == "FORBIDDEN_ORIGIN"

            # 3. Cross-origin CSRF attempts (Origin, Referer, Sec-Fetch-Site) rejected with 403.
            bad_origin = await client.post(
                "/api/v1/projects",
                headers={"Origin": "http://evil.attacker", "Idempotency-Key": "k1"},
                json={"path": str(repo_path)},
            )
            assert bad_origin.status_code == 403
            assert bad_origin.json()["error"]["code"] == "FORBIDDEN_ORIGIN"

            bad_referer = await client.post(
                "/api/v1/projects",
                headers={"Referer": "http://evil.attacker/attack.html", "Idempotency-Key": "k2"},
                json={"path": str(repo_path)},
            )
            assert bad_referer.status_code == 403

            bad_fetch = await client.post(
                "/api/v1/projects",
                headers={"Sec-Fetch-Site": "cross-site", "Idempotency-Key": "k3"},
                json={"path": str(repo_path)},
            )
            assert bad_fetch.status_code == 403

            # 4. No arbitrary shell or raw JSON-RPC endpoint exists.
            for forbidden_path in ("/api/v1/shell", "/api/v1/rpc", "/api/v1/exec"):
                res = await client.post(forbidden_path, json={"cmd": "whoami"})
                assert res.status_code in {404, 405}

            # 5. XSS payload in task title/objective is stored/returned strictly as JSON data.
            reg = await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "reg-1"},
                json={"path": str(repo_path)},
            )
            assert reg.status_code == 201
            proj_id = reg.json()["project"]["id"]
            xss_payload = "<script>alert('xss')</script><img src=x onerror=alert(1)>"
            task_resp = await client.post(
                f"/api/v1/projects/{proj_id}/tasks",
                headers={"Idempotency-Key": "task-xss"},
                json={"title": xss_payload, "objective": xss_payload},
            )
            assert task_resp.status_code == 201
            assert task_resp.headers["content-type"].startswith("application/json")
            assert task_resp.json()["title"] == xss_payload


# Verify AC-41 Idempotency-Key replays identical payloads and rejects conflicting payloads with 409.
async def test_ac41_idempotency_key_replay_and_conflict(tmp_path: Path) -> None:
    pairing_urls: list[str] = []
    repo_path = tmp_path / "repo"
    _init_git_repo(repo_path)

    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )

    async with app.router.lifespan_context(app):
        raw_token = pairing_urls[0].split("#token=", 1)[1]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await client.post("/api/v1/auth/pair", json={"token": raw_token})

            missing_key = await client.post("/api/v1/projects", json={"path": str(repo_path)})
            assert missing_key.status_code == 400
            assert missing_key.json()["error"]["code"] == "INVALID_INPUT"

            first = await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "idem-proj-1"},
                json={"path": str(repo_path), "name": "alpha"},
            )
            assert first.status_code == 201

            # Identical payload with reordered JSON keys replays stored response without error.
            replayed = await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "idem-proj-1"},
                json={"name": "alpha", "path": str(repo_path)},
            )
            assert replayed.status_code == 201
            assert replayed.json() == first.json()

            # Same key with different payload returns 409 IDEMPOTENCY_CONFLICT.
            conflict = await client.post(
                "/api/v1/projects",
                headers={"Idempotency-Key": "idem-proj-1"},
                json={"path": str(repo_path), "name": "beta"},
            )
            assert conflict.status_code == 409
            assert conflict.json()["error"]["code"] == "IDEMPOTENCY_CONFLICT"
