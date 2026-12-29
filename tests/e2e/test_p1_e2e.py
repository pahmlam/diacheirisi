"""End-to-end tests for the built FastAPI + SPA static bundle, SSE, and Playwright browser UI."""

from __future__ import annotations

import asyncio
import contextlib
import re
import socket
import subprocess
import threading
import time
from collections.abc import Generator
from dataclasses import dataclass
from pathlib import Path

import httpx
import pytest
import uvicorn
from playwright.async_api import async_playwright

from diacheirisi.codex_adapter._fake_scenarios import FakeTurnScript, FakeUsageStep
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.schemas.config import DiacheirisiConfig, ServerConfig
from diacheirisi.server.app import create_app


# Allocate an unused ephemeral loopback port on 127.0.0.1.
def _free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        addr = sock.getsockname()
        return int(addr[1])


# Initialize a disposable Git repository for E2E project registration tests.
def _init_git_repo(repo_path: Path) -> None:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi E2E"),
        ("config", "user.email", "e2e@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "src").mkdir()
    (repo_path / "src" / "main.py").write_text("print('e2e')\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "init"],
        check=True,
        capture_output=True,
    )


@dataclass
class _LiveServerHandle:
    """Running uvicorn server handle exposing base URL and bootstrap pairing URL."""

    base_url: str
    pairing_url: str
    server: uvicorn.Server
    thread: threading.Thread


# Start the real FastAPI + static SPA app on an ephemeral loopback port via uvicorn.
@contextlib.contextmanager
def _running_server(
    tmp_path: Path,
    *,
    scripts: list[FakeTurnScript],
) -> Generator[_LiveServerHandle]:
    port = _free_loopback_port()
    pairing_urls: list[str] = []
    cfg = DiacheirisiConfig(server=ServerConfig(host="127.0.0.1", port=port))
    adapter = FakeReplayAdapter(scripts=scripts)
    app = create_app(
        cfg,
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )
    uv_cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(uv_cfg)
    thread = threading.Thread(target=server.run, name="diacheirisi-e2e-uvicorn", daemon=True)
    thread.start()

    base_url = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + 15.0
    try:
        while time.monotonic() < deadline:
            if server.started and pairing_urls:
                try:
                    resp = httpx.get(f"{base_url}/api/v1/health", timeout=1.0)
                    if resp.status_code == 200:
                        break
                except httpx.HTTPError:
                    pass
            time.sleep(0.05)
        else:
            raise TimeoutError("Timed out waiting for uvicorn E2E server startup")
        yield _LiveServerHandle(
            base_url=base_url,
            pairing_url=pairing_urls[0],
            server=server,
            thread=thread,
        )
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)


# Verify live uvicorn serves built SPA, JetBrains Mono fonts, CSP, SSE, and P1 API E2E flow.
@pytest.mark.e2e
async def test_e2e_http_spa_static_bundle_and_sse_contract(tmp_path: Path) -> None:
    repo_path = tmp_path / "e2e_repo"
    _init_git_repo(repo_path)

    script = FakeTurnScript(
        usage_steps=(
            FakeUsageStep(input_tokens=12_376, cached_input_tokens=9_856, output_tokens=5),
        ),
        approval_required=True,
    )
    with _running_server(tmp_path, scripts=[script]) as srv:
        assert "#token=" in srv.pairing_url
        raw_token = srv.pairing_url.split("#token=", 1)[1]

        async with httpx.AsyncClient(base_url=srv.base_url, timeout=10.0) as client:
            # 1. Verify SPA HTML, bundled JS/CSS, JetBrains Mono font asset, and strict CSP.
            index_resp = await client.get("/")
            assert index_resp.status_code == 200
            assert "default-src 'self'" in index_resp.headers.get("content-security-policy", "")
            assert index_resp.headers.get("x-content-type-options") == "nosniff"
            assert index_resp.headers.get("x-frame-options") == "DENY"
            assert '<div id="root">' in index_resp.text

            asset_matches = re.findall(r'/(assets/[^"\']+)', index_resp.text)
            assert len(asset_matches) >= 2
            css_texts: list[str] = []
            for asset_rel in asset_matches:
                asset_resp = await client.get(f"/{asset_rel}")
                assert asset_resp.status_code == 200
                if asset_rel.endswith(".css"):
                    css_texts.append(asset_resp.text)

            font_matches = re.findall(r'/(assets/jetbrains-mono[^"\')]+)', "\n".join(css_texts))
            assert len(font_matches) >= 1
            font_resp = await client.get(f"/{font_matches[0]}")
            assert font_resp.status_code == 200
            assert len(font_resp.content) > 1000

            # 2. Pair via POST /api/v1/auth/pair and confirm HttpOnly SameSite=Strict cookie.
            pair_resp = await client.post("/api/v1/auth/pair", json={"token": raw_token})
            assert pair_resp.status_code == 200
            set_cookie = pair_resp.headers.get("set-cookie", "")
            assert "HttpOnly" in set_cookie
            assert "samesite=strict" in set_cookie.lower()

            # 3. Verify SSE stream works over real HTTP and run full project->task->approval->usage.
            proj = (
                await client.post(
                    "/api/v1/projects",
                    headers={"Idempotency-Key": "e2e-proj"},
                    json={"path": str(repo_path)},
                )
            ).json()["project"]
            await client.post(
                f"/api/v1/projects/{proj['id']}/trust",
                headers={"Idempotency-Key": "e2e-trust", "If-Match": str(proj["revision"])},
                json={"trustStatus": "trusted", "reason": "E2E trust"},
            )
            task = (
                await client.post(
                    f"/api/v1/projects/{proj['id']}/tasks",
                    headers={"Idempotency-Key": "e2e-task"},
                    json={"title": "E2E Task", "objective": "Run once with approval"},
                )
            ).json()
            disp = await client.post(
                f"/api/v1/tasks/{task['id']}/actions",
                headers={"Idempotency-Key": "e2e-disp", "If-Match": str(task["version"])},
                json={"action": "dispatch"},
            )
            assert disp.status_code == 200

            async with client.stream("GET", "/api/v1/events/stream?lastEventId=0") as sse:
                assert sse.status_code == 200
                seen_apr_event = False
                async for line in sse.aiter_lines():
                    if "approval.requested" in line:
                        seen_apr_event = True
                        break
                assert seen_apr_event is True

            approvals = (await client.get("/api/v1/approvals?state=PENDING")).json()["approvals"]
            assert len(approvals) == 1
            apr_id = approvals[0]["id"]
            dec = await client.post(
                f"/api/v1/approvals/{apr_id}/decision",
                headers={"Idempotency-Key": "e2e-dec"},
                json={"decision": "allow_once", "reason": "E2E allow"},
            )
            assert dec.status_code == 200

            usage_recs: list[dict[str, object]] = []
            deadline = asyncio.get_running_loop().time() + 5.0
            while asyncio.get_running_loop().time() < deadline:
                usage_recs = (await client.get("/api/v1/usage/turns")).json()["records"]
                if usage_recs and usage_recs[0]["status"] == "final":
                    break
                await asyncio.sleep(0.05)
            assert usage_recs
            breakdown = usage_recs[0]["breakdown"]
            assert isinstance(breakdown, dict)
            assert breakdown["inputTokens"] == "12376"
            assert breakdown["cachedInputTokens"] == "9856"


# Verify full Chromium browser UI flow across Pair, Setup, Projects, Overview, Agents, Approvals.
@pytest.mark.e2e
async def test_e2e_browser_ui_flow(tmp_path: Path) -> None:
    repo_path = tmp_path / "ui_repo"
    _init_git_repo(repo_path)

    scripts = [
        FakeTurnScript(
            usage_steps=(
                FakeUsageStep(input_tokens=12_376, cached_input_tokens=9_856, output_tokens=5),
            ),
        ),
        FakeTurnScript(
            usage_steps=(
                FakeUsageStep(input_tokens=500, cached_input_tokens=100, output_tokens=20),
            ),
            approval_required=True,
        ),
    ]
    with _running_server(tmp_path, scripts=scripts) as srv:
        async with async_playwright() as pw:
            try:
                browser = await pw.chromium.launch(headless=True)
            except Exception as exc:
                raise RuntimeError(
                    "Playwright Chromium browser binary is missing or failed to launch "
                    "(run `uv run playwright install chromium` to enable full browser E2E): "
                    f"{exc}"
                ) from exc

            try:
                context = await browser.new_context()
                page = await context.new_page()

                # 1. Pair via #token= URL and verify redirect to /overview.
                await page.goto(srv.pairing_url)
                await page.wait_for_url(f"{srv.base_url}/overview")

                # 2. Setup screen: verify stdio-child restart warning and capability matrix.
                await page.goto(f"{srv.base_url}/setup")
                await page.get_by_text("Restarting Diacheirisi stops running agents.").wait_for()
                await page.get_by_text("protocol.schemaMatch").wait_for()

                # 3. Projects screen: register repo and explicitly trust it.
                await page.goto(f"{srv.base_url}/projects")
                await page.get_by_placeholder("/path/to/local/git-repo").fill(str(repo_path))
                await page.get_by_role("button", name="[ register project ]").click()
                await page.get_by_role("button", name="[ trust project ]").click()
                await page.get_by_role("button", name="[ confirm trust ]").click()
                await page.get_by_text("TRUSTED").wait_for()

                # 4. Overview screen: create & dispatch manual task 1 -> check UsageCard on /agents.
                await page.goto(f"{srv.base_url}/overview")
                await page.get_by_placeholder("e.g. add health endpoint tests").fill("E2E Task 1")
                await page.get_by_placeholder(
                    "instruction for the managed agent in isolated worktree..."
                ).fill("Update main.py")
                await page.get_by_role("button", name="[ dispatch task ]").click()
                await page.get_by_text("receipt: dispatched task").wait_for()

                await page.goto(f"{srv.base_url}/agents")
                await page.get_by_label("Turn usage").get_by_text("12,376").wait_for()
                await page.locator(".dc-usage-meta").get_by_text("final", exact=True).wait_for()
                # AC-54: UsageCard persists across full browser reload.
                await page.reload()
                await page.get_by_label("Turn usage").get_by_text("12,376").wait_for()

                # 5. Dispatch task 2 requiring approval -> test /approvals disabled reason & 'a'.
                await page.goto(f"{srv.base_url}/overview")
                await page.get_by_placeholder("e.g. add health endpoint tests").fill("E2E Approval")
                await page.get_by_placeholder(
                    "instruction for the managed agent in isolated worktree..."
                ).fill("Run command needing approval")
                await page.get_by_role("button", name="[ dispatch task ]").click()
                await page.get_by_text("receipt: dispatched task").wait_for()

                await page.goto(f"{srv.base_url}/approvals")
                await page.get_by_role("button", name="[a] allow once").wait_for()
                await page.get_by_text("session grant disabled:").wait_for()
                await page.keyboard.press("j")
                await page.keyboard.press("a")
                await page.locator(".dc-box").get_by_text("decision allow_once recorded").wait_for()
                await (
                    page.get_by_role("status")
                    .get_by_text("decision allow_once recorded")
                    .wait_for()
                )

                # 6. Trigger global E-STOP via header control and verify E-STOP ACTIVE banner.
                await page.get_by_role("button", name="[ E-STOP ]").click()
                await page.get_by_role("button", name="[ confirm E-STOP ]").click()
                await page.locator("footer").get_by_text("E-STOP ACTIVE").wait_for()
            finally:
                await browser.close()
