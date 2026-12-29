"""End-to-end Playwright UI tests for Phase 2 DAG workflows, Run Control Room, and Review."""

from __future__ import annotations

import contextlib
import re
import socket
import subprocess
import threading
import time
from collections.abc import Generator
from dataclasses import dataclass
from pathlib import Path
from typing import cast

import httpx
import pytest
import uvicorn
from playwright.async_api import async_playwright

from diacheirisi.codex_adapter._fake_scenarios import (
    FakeScenarioConfig,
    FakeTurnScript,
    FakeUsageStep,
)
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import ThreadSpec, TurnInput
from diacheirisi.schemas.config import DiacheirisiConfig, ServerConfig
from diacheirisi.server.app import create_app
from diacheirisi.server.context import AppContext

_WORKFLOW_YAML = """schemaVersion: 1
name: p2-diamond-e2e
version: 1
description: "4-task diamond DAG E2E"
policy:
  maxActiveTasks: 3
  integrationStrategy: cherry_pick
tasks:
  - logicalKey: contract
    title: API contract
    type: contract
    objective: "contract-task: define API schema in docs/contract.md"
    priority: 80
    dependsOn: []
    scope:
      workspaceMode: isolated-write
      enforcement: verify-and-gate
      readPaths: ["**"]
      writePaths: ["docs/**"]
      deniedPaths: [".git/**", ".env*"]
    gates: ["scope"]
  - logicalKey: backend
    title: Backend service
    type: implementation
    objective: "backend-task: implement service in src/backend.py"
    priority: 60
    dependsOn:
      - taskId: contract
        condition: accepted
    scope:
      workspaceMode: isolated-write
      enforcement: verify-and-gate
      readPaths: ["**"]
      writePaths: ["src/**"]
      deniedPaths: [".git/**", ".env*"]
    gates: ["scope"]
  - logicalKey: frontend
    title: Frontend widget
    type: implementation
    objective: "frontend-task: implement widget in web/frontend.ts"
    priority: 60
    dependsOn:
      - taskId: contract
        condition: accepted
    scope:
      workspaceMode: isolated-write
      enforcement: verify-and-gate
      readPaths: ["**"]
      writePaths: ["web/**"]
      deniedPaths: [".git/**", ".env*"]
    gates: ["scope"]
  - logicalKey: tests_integ
    title: Integration tests
    type: testing
    objective: "tests-task: add test coverage in tests/test_dag.py"
    priority: 50
    dependsOn:
      - taskId: backend
        condition: accepted
      - taskId: frontend
        condition: accepted
    scope:
      workspaceMode: isolated-write
      enforcement: verify-and-gate
      readPaths: ["**"]
      writePaths: ["tests/**"]
      deniedPaths: [".git/**", ".env*"]
    gates: ["scope"]
"""


# Allocate an unused ephemeral loopback port on 127.0.0.1.
def _free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        addr = sock.getsockname()
        return int(addr[1])


# Initialize a Git repo with a bare origin remote and return (repo_path, origin_path, base_sha).
def _init_git_repo_with_origin(tmp_path: Path) -> tuple[Path, Path, str]:
    origin_path = tmp_path / "origin.git"
    repo_path = tmp_path / "repo"
    subprocess.run(
        ["git", "init", "--bare", "-b", "main", str(origin_path)],
        check=True,
        capture_output=True,
    )
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi E2E"),
        ("config", "user.email", "e2e@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "README.md").write_text("# P2 E2E Fixture\n", encoding="utf-8")
    (repo_path / "src").mkdir()
    (repo_path / "src" / "main.py").write_text("print('init')\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "init"],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "-C", str(repo_path), "remote", "add", "origin", str(origin_path)],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "-C", str(repo_path), "push", "-u", "origin", "main"],
        check=True,
        capture_output=True,
    )
    base_sha = subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    return repo_path, origin_path, base_sha


# Build a FakeReplayAdapter that writes per-task files in worktrees and approves reviews.
def _build_p2_e2e_adapter() -> FakeReplayAdapter:
    def _resolve(spec: ThreadSpec | None, turn_input: TurnInput) -> FakeTurnScript | None:
        if turn_input.output_schema is not None or spec is None:
            return None
        wt = Path(spec.cwd)
        objective = turn_input.text.split("Objective:\n", 1)[-1]
        delay = 0.0
        if "contract-task:" in objective:
            (wt / "docs").mkdir(parents=True, exist_ok=True)
            (wt / "docs" / "contract.md").write_text("# API Contract\n", encoding="utf-8")
        elif "backend-task:" in objective:
            (wt / "src").mkdir(parents=True, exist_ok=True)
            (wt / "src" / "backend.py").write_text(
                "def backend() -> str:\n    return 'ok'\n", encoding="utf-8"
            )
            delay = 0.05
        elif "frontend-task:" in objective:
            (wt / "web").mkdir(parents=True, exist_ok=True)
            (wt / "web" / "frontend.ts").write_text(
                "export const widget = 'ok';\n", encoding="utf-8"
            )
            delay = 0.05
        elif "tests-task:" in objective:
            (wt / "tests").mkdir(parents=True, exist_ok=True)
            (wt / "tests" / "test_dag.py").write_text(
                "def test_dag() -> None:\n    assert True\n", encoding="utf-8"
            )
        return FakeTurnScript(
            usage_steps=(
                FakeUsageStep(input_tokens=200, cached_input_tokens=40, output_tokens=30),
            ),
            agent_text="Task completed cleanly.",
            wait_before_complete_seconds=delay,
        )

    review_script = FakeTurnScript(
        structured_output={
            "summary": "All 4 DAG tasks reviewed cleanly",
            "findings": [],
        }
    )
    return FakeReplayAdapter(
        config=FakeScenarioConfig(
            script_resolver=_resolve,
            default_review_script=review_script,
        )
    )


@dataclass
class _LiveServerHandle:
    """Running uvicorn server handle exposing base URL, pairing URL, and AppContext."""

    base_url: str
    pairing_url: str
    server: uvicorn.Server
    thread: threading.Thread
    ctx: AppContext


# Start the FastAPI + built static SPA app on an ephemeral loopback port via uvicorn.
@contextlib.contextmanager
def _running_server(tmp_path: Path) -> Generator[_LiveServerHandle]:
    port = _free_loopback_port()
    pairing_urls: list[str] = []
    cfg = DiacheirisiConfig(server=ServerConfig(host="127.0.0.1", port=port))
    adapter = _build_p2_e2e_adapter()
    app = create_app(
        cfg,
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )
    uv_cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(uv_cfg)
    thread = threading.Thread(target=server.run, name="diacheirisi-p2-e2e-uv", daemon=True)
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
            raise TimeoutError("Timed out waiting for uvicorn P2 E2E server startup")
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


# Verify 4-task DAG (2 parallel) through /projects, /runs, and /review to clean local apply.
@pytest.mark.e2e
async def test_p2_e2e_four_task_dag_control_room_and_review_apply(tmp_path: Path) -> None:
    repo_path, origin_path, base_sha = _init_git_repo_with_origin(tmp_path)

    with _running_server(tmp_path) as srv:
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

                # 1. Pair and verify /overview renders active runs section.
                await page.goto(srv.pairing_url)
                await page.wait_for_url(f"{srv.base_url}/overview")
                await page.get_by_text("── active runs ──").wait_for()

                # 2. Register and trust project with balanced profile on /projects.
                await page.goto(f"{srv.base_url}/projects")
                await page.get_by_placeholder("/path/to/local/git-repo").fill(str(repo_path))
                await page.get_by_label("default base ref").fill("main")
                await page.get_by_label("approval profile").select_option("balanced")
                await page.get_by_role("button", name="[ register project ]").click()
                await page.get_by_role("button", name="[ trust project ]").click()
                await page.get_by_role("button", name="[ confirm trust ]").click()
                await page.get_by_text("TRUSTED").wait_for()

                # 3. Open /runs -> Workflow Editor -> paste 4-task diamond DAG -> validate -> run.
                await page.goto(f"{srv.base_url}/runs")
                await page.get_by_role("button", name="[ + new workflow / run ]").first.click()
                editor = page.get_by_label("Workflow editor")
                await editor.wait_for()
                await editor.get_by_role("button", name="[ json / yaml ]").click()
                await editor.get_by_label("Import format").select_option("yaml")
                await editor.get_by_label("Workflow YAML or JSON").fill(_WORKFLOW_YAML)

                await editor.get_by_role("button", name="[ validate ]").click()
                await editor.get_by_text("[VALID]", exact=True).wait_for()

                await editor.get_by_role("button", name="[ save workflow ]").click()
                await editor.get_by_text("saved workflow p2-diamond-e2e").wait_for()

                await editor.locator("label", has_text="base ref").locator("input").fill("main")
                await editor.get_by_role("button", name="[ start run ]").click()

                # 4. Wait for all 4 tasks to complete and run to enter AWAITING_ACCEPTANCE.
                review_link = page.get_by_role("link", name="[ review candidate ]")
                await review_link.wait_for(timeout=15_000)

                # Verify DAG graph nodes, inspector reservation vs sandbox label, and list toggle.
                graph = page.get_by_label("Task graph")
                for key in ("contract", "backend", "frontend", "tests_integ"):
                    await graph.get_by_role("button", name=f"Select task {key}").wait_for()

                await graph.get_by_role("button", name="Select task backend").click()
                inspector = page.get_by_label("Selected task")
                await inspector.get_by_text("── selected: backend ──").wait_for()
                await inspector.get_by_text(
                    "path reservation (scheduler guard — not an OS sandbox)"
                ).wait_for()
                await inspector.get_by_text("scope", exact=True).wait_for()

                await graph.get_by_role("button", name="list", exact=True).click()
                await graph.locator("table").get_by_text("tests_integ").wait_for()
                await graph.get_by_role("button", name="[graph]", exact=True).click()

                # Exercise bottom tabs (gates, timeline, audit, and file changes).
                run_log = page.get_by_label("Run log")
                await run_log.get_by_role("button", name="gates", exact=True).click()
                await run_log.locator("table").get_by_text("scope").first.wait_for()
                await run_log.get_by_role("button", name="timeline", exact=True).click()
                await run_log.get_by_text("gate.completed").first.wait_for()
                await run_log.get_by_role("button", name="file changes", exact=True).click()
                await run_log.locator("pre, .dc-dim").first.wait_for()

                # 5. Navigate to /review -> build -> evidence -> accept -> export -> apply.
                await review_link.click()
                await page.wait_for_url(re.compile(r".*/review\?runId=.*"))
                await page.get_by_role("button", name="[ build candidate ]").click()
                await page.get_by_text("4 files ·").wait_for(timeout=10_000)
                await page.get_by_text("[READY]").wait_for()

                # Verify apply stays disabled before accept (AC-45).
                await page.get_by_text("apply unlocks after accept · never pushes").wait_for()

                # Open and close the gate evidence drawer.
                await page.get_by_role("button", name=re.compile(r"^view evidence")).first.click()
                drawer = page.get_by_role("dialog", name=re.compile(r"^Evidence for gate"))
                await drawer.wait_for()
                await drawer.get_by_text("candidate sha").wait_for()
                await drawer.get_by_role("button", name="[ close ]").click()

                # Accept candidate -> status becomes ACCEPTED, run COMPLETED, main unchanged.
                await page.get_by_role("button", name=re.compile(r"^\[ accept ")).click()
                await page.get_by_text("[ACCEPTED]").wait_for()
                await page.get_by_text("COMPLETED").first.wait_for()
                main_after_accept = subprocess.run(
                    ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()
                assert main_after_accept == base_sha

                # Export patch and verify all 4 task diffs appear in plain text.
                await page.get_by_role("button", name="export patch").click()
                await page.get_by_text("── exported unified patch ──").wait_for()
                patch_text = await page.locator("pre.dc-pre").inner_text()
                for rel in (
                    "docs/contract.md",
                    "src/backend.py",
                    "web/frontend.ts",
                    "tests/test_dag.py",
                ):
                    assert rel in patch_text

                # Apply accepted candidate explicitly to local main branch.
                await page.get_by_role("button", name="apply to main").click()
                await page.get_by_role("button", name="[ confirm apply ]").click()
                await page.get_by_text("[APPLIED]").wait_for()
                await page.get_by_text("applied to main @").wait_for()

                # Verify AC-04 distinct threads for parallel backend & frontend tasks.
                runs = await srv.ctx.projects.list_runs()
                assert len(runs) == 1
                run_tasks = await srv.ctx.tasks.list_tasks(run_id=runs[0].id)
                tasks = {t.logical_key: t for t in run_tasks}
                backend_att = (await srv.ctx.tasks.list_attempts_for_task(tasks["backend"].id))[0]
                frontend_att = (await srv.ctx.tasks.list_attempts_for_task(tasks["frontend"].id))[0]
                backend_turns = await srv.ctx.runtime_repo.list_turns_for_attempt(backend_att.id)
                frontend_turns = await srv.ctx.runtime_repo.list_turns_for_attempt(frontend_att.id)
                assert backend_turns[0].thread_id != frontend_turns[0].thread_id

                # Verify AC-45: local main updated cleanly and bare origin was never pushed to.
                main_after_apply = subprocess.run(
                    ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()
                assert main_after_apply != base_sha
                clean_status = subprocess.run(
                    ["git", "-C", str(repo_path), "status", "--porcelain"],
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()
                assert clean_status == ""
                for rel in (
                    "docs/contract.md",
                    "src/backend.py",
                    "web/frontend.ts",
                    "tests/test_dag.py",
                ):
                    assert (repo_path / rel).is_file()

                origin_main = subprocess.run(
                    ["git", "-C", str(origin_path), "rev-parse", "refs/heads/main"],
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()
                assert origin_main == base_sha
            finally:
                await browser.close()
