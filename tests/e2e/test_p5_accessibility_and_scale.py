"""Playwright E2E tests for Phase 5 WCAG/keyboard accessibility, 375x812 viewport, and NFR-05."""

from __future__ import annotations

import contextlib
import socket
import subprocess
import threading
import time
from collections.abc import Generator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import httpx
import pytest
import uvicorn
from playwright.async_api import async_playwright

from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.schemas.config import DiacheirisiConfig, MonitoringConfig, ServerConfig
from diacheirisi.schemas.domain import ApprovalRecord, TaskContract
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    ApprovalState,
    AttemptState,
    RunStatus,
    TaskStatus,
    TrustStatus,
    TurnKind,
    TurnStatus,
)
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext
from tests.nfr.synthetic_workload import seed_scale_database


# Allocate an unused ephemeral loopback TCP port on 127.0.0.1.
def _free_loopback_port() -> int:
    """Return an ephemeral local TCP port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


# Initialize a disposable Git repository for Phase 5 E2E tests.
def _init_git_repo(repo_path: Path) -> str:
    """Create a clean Git repo and return its initial HEAD SHA."""
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi P5 E2E"),
        ("config", "user.email", "p5e2e@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "README.md").write_text("p5-e2e\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "init"],
        check=True,
        capture_output=True,
    )
    return subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


@dataclass
class _LiveServerHandle:
    """Running uvicorn server handle for Playwright Phase 5 E2E tests."""

    base_url: str
    pairing_url: str
    server: uvicorn.Server
    thread: threading.Thread
    ctx: AppContext


# Start FastAPI + SPA server on an ephemeral loopback port for Playwright tests.
@contextlib.contextmanager
def _running_server(
    data_dir: Path,
    adapter: FakeReplayAdapter,
    *,
    config: DiacheirisiConfig | None = None,
) -> Generator[_LiveServerHandle]:
    """Launch uvicorn in a background daemon thread and shut it down cleanly on exit."""
    port = _free_loopback_port()
    pairing_urls: list[str] = []
    base_cfg = config if config is not None else DiacheirisiConfig()
    cfg = base_cfg.model_copy(update={"server": ServerConfig(host="127.0.0.1", port=port)})
    app = create_app(
        cfg,
        adapter=adapter,
        data_dir=data_dir,
        pairing_url_callback=pairing_urls.append,
    )
    uv_cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(uv_cfg)
    thread = threading.Thread(target=server.run, name="diacheirisi-p5-e2e-uv", daemon=True)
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
            raise TimeoutError("Timed out waiting for uvicorn P5 E2E server startup")
        ctx = cast("AppContext", app.state.ctx)
        yield _LiveServerHandle(
            base_url=base_url,
            pairing_url=pairing_urls[0],
            server=server,
            thread=thread,
            ctx=ctx,
        )
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)


# Seed a trusted project, run, task, active attempt, and 2 pending approvals.
async def _seed_approval_and_agent_data(ctx: AppContext, repo_path: Path, base_sha: str) -> None:
    """Populate DB with an active attempt and two pending approvals for UI interaction tests."""
    now = datetime.now(UTC)
    async with ctx.db.write_tx() as tx:
        proj = await ctx.projects.create_project(
            tx,
            repo_identity=f"{repo_path}/.git",
            canonical_root=str(repo_path),
            name="p5-a11y-proj",
            trust_status=TrustStatus.TRUSTED,
        )
        goal = await ctx.projects.create_goal(tx, project_id=proj.id, user_request="A11y E2E")
        run = await ctx.projects.create_run(
            tx,
            project_id=proj.id,
            goal_id=goal.id,
            base_sha=base_sha,
            target_ref="main",
            approval_profile=ApprovalProfile.STRICT,
            status=RunStatus.RUNNING,
        )
        await ctx.tasks.ensure_profile(
            tx,
            profile_id="default@1",
            name="default",
            version=1,
            role="implementer",
            instructions="Work",
        )
        agent = await ctx.tasks.create_agent(
            tx, project_id=proj.id, profile_id="default@1", logical_name="worker-a11y"
        )
        task = await ctx.tasks.create_task(
            tx,
            project_id=proj.id,
            contract=TaskContract(
                id=new_ulid("task"),
                workflow_run_id=run.id,
                title="A11y Task",
                objective="Test keyboard and mobile layout",
                status=TaskStatus.RUNNING,
            ),
        )
        att = await ctx.tasks.create_attempt(
            tx,
            task_id=task.id,
            agent_id=agent.id,
            attempt_no=1,
            base_sha=base_sha,
        )
        await ctx.tasks.update_attempt_state(tx, att.id, state=AttemptState.ACTIVE)
        host_id = ctx.runtime_service.runtime_host_id or new_ulid("host")
        thr = await ctx.runtime_repo.upsert_thread(
            tx,
            runtime_host_ref=host_id,
            account_scope="acct_fake_01",
            codex_thread_id="codex_a11y_thr",
        )
        await ctx.runtime_repo.bind_thread(tx, attempt_id=att.id, thread_id=thr.id, generation=1)
        trn = await ctx.runtime_repo.create_turn(
            tx,
            thread_id=thr.id,
            attempt_id=att.id,
            turn_kind=TurnKind.MANAGED.value,
            codex_turn_id="codex_a11y_trn",
            input_hash="sha256:a11y",
            started_at=now,
        )
        await ctx.runtime_repo.update_turn_status(
            tx,
            trn.id,
            raw_status="inProgress",
            normalized_status=TurnStatus.IN_PROGRESS,
        )
        conn_id = ctx.runtime_service.current_connection_id
        assert conn_id is not None
        for idx, cmd in enumerate(("pytest -q", "ruff check .")):
            await ctx.approvals_repo.create_approval(
                tx,
                connection_ref=conn_id,
                record=ApprovalRecord(
                    id=new_ulid("apr"),
                    connection_generation=1,
                    native_request_id=f"req_a11y_{idx}",
                    occurrence_id=new_ulid("apr"),
                    thread_id=thr.id,
                    turn_id=trn.id,
                    method="item/commandExecution/requestApproval",
                    command=cmd,
                    cwd=str(repo_path),
                    state=ApprovalState.PENDING,
                    created_at=now,
                ),
            )


# Verify WS-7 keyboard navigation, skip link, ConfirmDialog Escape/focus restore, and ARIA tabs.
@pytest.mark.e2e
async def test_p5_e2e_keyboard_navigation_aria_and_confirm_dialog(tmp_path: Path) -> None:
    """Verify skip link, E-STOP dialog Escape/focus restore, Approvals j/k/a, and Console tabs."""
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    cfg = DiacheirisiConfig(monitoring=MonitoringConfig(os_notifications_enabled=False))

    with _running_server(tmp_path / "data", FakeReplayAdapter(), config=cfg) as srv:
        await _seed_approval_and_agent_data(srv.ctx, repo_path, base_sha)

        async with async_playwright() as pw:
            browser = await pw.chromium.launch(headless=True)
            try:
                context = await browser.new_context()
                page = await context.new_page()

                await page.goto(srv.pairing_url)
                await page.wait_for_url(f"{srv.base_url}/overview")

                # 1. Skip link activates and focuses #main-content.
                skip_link = page.get_by_role("link", name="skip to main content")
                await skip_link.focus()
                await page.keyboard.press("Enter")
                focused_id = await page.evaluate("document.activeElement?.id")
                assert focused_id == "main-content"

                # 2. ConfirmDialog opens from [ E-STOP ], closes on Escape, and restores focus.
                estop_btn = page.get_by_role("button", name="[ E-STOP ]")
                await estop_btn.focus()
                await page.keyboard.press("Enter")
                dialog = page.get_by_role("dialog")
                await dialog.wait_for(timeout=5_000)
                await page.keyboard.press("Escape")
                await dialog.wait_for(state="hidden", timeout=5_000)
                restored_text = await page.evaluate("document.activeElement?.textContent")
                assert restored_text is not None and "E-STOP" in restored_text

                # 3. ApprovalsPage keyboard shortcuts: j/k move selection, a allows once.
                await page.goto(f"{srv.base_url}/approvals")
                first_item = page.get_by_role("button", name=r"pytest -q")
                second_item = page.get_by_role("button", name=r"ruff check .")
                await first_item.wait_for(timeout=10_000)
                assert await first_item.get_attribute("aria-pressed") == "true"

                await page.keyboard.press("j")
                assert await second_item.get_attribute("aria-pressed") == "true"
                await page.keyboard.press("k")
                assert await first_item.get_attribute("aria-pressed") == "true"

                await page.keyboard.press("a")
                await (
                    page.get_by_role("status")
                    .filter(has_text="decision allow_once recorded")
                    .wait_for(timeout=5_000)
                )

                # 4. AgentConsolePage tablist ArrowRight / ArrowLeft switching.
                await page.goto(f"{srv.base_url}/agents")
                tablist = page.get_by_role("tablist", name="Attempt inspector tabs")
                await tablist.wait_for(timeout=10_000)
                out_tab = page.get_by_role("tab", name="output")
                diff_tab = page.get_by_role("tab", name="diff")
                files_tab = page.get_by_role("tab", name="files")

                await out_tab.focus()
                assert await out_tab.get_attribute("aria-selected") == "true"
                await page.keyboard.press("ArrowRight")
                assert await diff_tab.get_attribute("aria-selected") == "true"
                await page.keyboard.press("ArrowRight")
                assert await files_tab.get_attribute("aria-selected") == "true"
                await page.keyboard.press("ArrowLeft")
                assert await diff_tab.get_attribute("aria-selected") == "true"
            finally:
                await browser.close()


# Verify WS-7 375x812 small-viewport Approvals & [ E-STOP ] usability with zero horizontal overflow.
@pytest.mark.e2e
async def test_p5_e2e_mobile_375x812_approval_and_estop_no_overflow(tmp_path: Path) -> None:
    """Verify 375x812 viewport keeps approvals & E-STOP usable (>=44px) with zero overflow."""
    repo_path = tmp_path / "repo"
    base_sha = _init_git_repo(repo_path)
    cfg = DiacheirisiConfig(monitoring=MonitoringConfig(os_notifications_enabled=False))

    with _running_server(tmp_path / "data", FakeReplayAdapter(), config=cfg) as srv:
        await _seed_approval_and_agent_data(srv.ctx, repo_path, base_sha)

        async with async_playwright() as pw:
            browser = await pw.chromium.launch(headless=True)
            try:
                context = await browser.new_context(viewport={"width": 375, "height": 812})
                page = await context.new_page()
                await page.goto(srv.pairing_url)
                await page.wait_for_url(f"{srv.base_url}/overview")

                await page.goto(f"{srv.base_url}/approvals")
                allow_btn = page.get_by_role("button", name="[a] allow once")
                await allow_btn.wait_for(timeout=10_000)

                has_overflow = await page.evaluate(
                    "document.documentElement.scrollWidth > window.innerWidth"
                )
                assert has_overflow is False

                estop_btn = page.get_by_role("button", name="[ E-STOP ]")
                estop_box = await estop_btn.bounding_box()
                allow_box = await allow_btn.bounding_box()
                assert estop_box is not None and estop_box["height"] >= 44.0
                assert allow_box is not None and allow_box["height"] >= 44.0
                assert estop_box["x"] + estop_box["width"] <= 375.5
                assert allow_box["x"] + allow_box["width"] <= 375.5

                await allow_btn.click()
                await (
                    page.get_by_role("status")
                    .filter(has_text="decision allow_once recorded")
                    .wait_for(timeout=5_000)
                )
            finally:
                await browser.close()


# Verify NFR-05 UI renders 10 projects, 1,000 tasks, and 100k events cleanly without timeout/errors.
@pytest.mark.e2e
async def test_p5_e2e_nfr05_ui_scale_10_projects_1000_tasks_100k_events(tmp_path: Path) -> None:
    """Verify /overview, /runs, and virtualized /usage render cleanly against 100k-event DB."""
    data_dir = tmp_path / "data"
    await seed_scale_database(data_dir / "diacheirisi.sqlite", base_repo_dir=tmp_path / "repos")
    cfg = DiacheirisiConfig(monitoring=MonitoringConfig(os_notifications_enabled=False))

    with _running_server(data_dir, FakeReplayAdapter(), config=cfg) as srv:
        async with async_playwright() as pw:
            browser = await pw.chromium.launch(headless=True)
            try:
                context = await browser.new_context()
                page = await context.new_page()
                page_errors: list[str] = []
                page.on("pageerror", lambda err: page_errors.append(str(err)))

                await page.goto(srv.pairing_url)
                await page.wait_for_url(f"{srv.base_url}/overview")
                await page.get_by_role("link", name="nfr-project-00").wait_for(timeout=10_000)

                await page.goto(f"{srv.base_url}/runs")
                await page.get_by_text("nfr-project-00").first.wait_for(timeout=10_000)

                await page.goto(f"{srv.base_url}/usage")
                await page.get_by_text("500 prompts", exact=True).wait_for(timeout=10_000)
                rendered_rows = await page.locator("tbody tr").count()
                assert 1 <= rendered_rows <= 50
                assert page_errors == []
            finally:
                await browser.close()
