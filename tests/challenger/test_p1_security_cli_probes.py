"""Adversarial Gate 2 challenger probes: CLI, pairing/session security, OpenAPI, and DOM UX."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import platform
import re
import socket
import stat
import subprocess
import sys
import threading
import time
from collections.abc import Generator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import httpx
import pytest
import uvicorn
from playwright.async_api import async_playwright

from diacheirisi.codex_adapter._fake_scenarios import FakeTurnScript
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.codex_adapter.protocol import RuntimeEvent
from diacheirisi.codex_protocol.fingerprint import load_compat_manifest
from diacheirisi.schemas.config import (
    DiacheirisiConfig,
    PolicyConfig,
    ServerConfig,
    merge_project_config,
)
from diacheirisi.schemas.enums import ApprovalProfile
from diacheirisi.schemas.errors import PolicyDeniedError
from diacheirisi.server.app import create_app
from diacheirisi.server.auth import SESSION_COOKIE_NAME, issue_bootstrap_token
from diacheirisi.server.context import AppContext

_REPO_ROOT = Path(__file__).resolve().parents[2]
_WEB_SCHEMA_PATH = _REPO_ROOT / "web" / "src" / "api" / "schema.ts"


# Allocate an unused ephemeral loopback port on 127.0.0.1.
def _free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        addr = sock.getsockname()
        return int(addr[1])


# Initialize a minimal clean Git repository with src/app.py for challenger probes.
def _init_git_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi Challenger"),
        ("config", "user.email", "challenger@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "src").mkdir(exist_ok=True)
    (repo_path / "src" / "app.py").write_text("print('ok')\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "init"],
        check=True,
        capture_output=True,
    )
    res = subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    )
    return res.stdout.strip()


@dataclass
class _LiveServerHandle:
    """Running uvicorn server handle exposing base URL, pairing URL, and AppContext."""

    base_url: str
    pairing_url: str
    server: uvicorn.Server
    thread: threading.Thread
    ctx: AppContext


# Start the FastAPI + built static SPA server on an ephemeral loopback port via uvicorn.
@contextlib.contextmanager
def _running_server(
    tmp_path: Path,
    *,
    scripts: list[FakeTurnScript] | None = None,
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
    thread = threading.Thread(target=server.run, name="diacheirisi-challenger-uv", daemon=True)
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
            raise TimeoutError("Timed out waiting for uvicorn challenger server startup")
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


# Verify second process fails cleanly on filelock contention in both foreground and detached modes.
def test_cli_single_instance_filelock_contention_and_0700_data_dir(tmp_path: Path) -> None:
    data_dir = tmp_path / "cli_data"
    cfg_path = tmp_path / "fast_start.yaml"
    cfg_path.write_text(
        "schemaVersion: 2\nruntime:\n  binary: nonexistent-codex-for-lock-test\n",
        encoding="utf-8",
    )
    port1 = _free_loopback_port()
    proc1 = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "diacheirisi.cli.main",
            "start",
            "--foreground",
            "--config",
            str(cfg_path),
            "--data-dir",
            str(data_dir),
            "--port",
            str(port1),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc1.stdout is not None
        deadline = time.monotonic() + 15.0
        started_line = ""
        while time.monotonic() < deadline:
            line = proc1.stdout.readline()
            if line.startswith("PAIRING_URL="):
                started_line = line.strip()
                break
            if proc1.poll() is not None:
                break
        assert started_line.startswith("PAIRING_URL=http://127.0.0.1:")
        assert stat.S_IMODE(os.stat(data_dir).st_mode) == 0o700

        # Second --foreground process must fail cleanly without starting.
        fg_second = subprocess.run(
            [
                sys.executable,
                "-m",
                "diacheirisi.cli.main",
                "start",
                "--foreground",
                "--config",
                str(cfg_path),
                "--data-dir",
                str(data_dir),
                "--port",
                str(_free_loopback_port()),
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert fg_second.returncode == 1
        assert "INVALID_STATE_TRANSITION" in fg_second.stderr
        assert "Traceback" not in fg_second.stderr

        # Second detached process (without --foreground) must also fail cleanly, not crash.
        det_second = subprocess.run(
            [
                sys.executable,
                "-m",
                "diacheirisi.cli.main",
                "start",
                "--config",
                str(cfg_path),
                "--data-dir",
                str(data_dir),
                "--port",
                str(_free_loopback_port()),
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert det_second.returncode == 1
        assert "INVALID_STATE_TRANSITION" in det_second.stderr
        assert "Traceback" not in det_second.stderr
    finally:
        proc1.terminate()
        proc1.wait(timeout=5)


# Verify default DiacheirisiConfig connects StdioCodexAdapter without max_frame_bytes ValueError.
async def test_default_config_runtime_connect_does_not_crash_stdout_reader(
    tmp_path: Path,
) -> None:
    pinned_ver = load_compat_manifest().codex.pinned_version
    stub_codex = tmp_path / "codex_stub.py"
    stub_codex.write_text(
        "import json, pathlib, sys\n"
        "args = sys.argv[1:]\n"
        "if args == ['--version']:\n"
        f"    print('codex-cli {pinned_ver}')\n"
        "    sys.exit(0)\n"
        "if args[:2] == ['login', 'status']:\n"
        "    print('Logged in using ChatGPT')\n"
        "    sys.exit(0)\n"
        "if args[:2] == ['app-server', 'generate-json-schema']:\n"
        "    out = pathlib.Path(args[args.index('--out') + 1])\n"
        "    for fn in ('ClientRequest.json', 'ServerNotification.json', 'ServerRequest.json'):\n"
        "        (out / fn).write_text(json.dumps({'oneOf': []}), encoding='utf-8')\n"
        "    sys.exit(0)\n"
        "for raw in sys.stdin:\n"
        "    msg = json.loads(raw)\n"
        "    mid = msg.get('id')\n"
        "    method = msg.get('method')\n"
        "    if mid is None:\n"
        "        continue\n"
        "    if method == 'initialize':\n"
        f"        res = {{'userAgent': 'codex-stub/{pinned_ver}'}}\n"
        "    elif method == 'account/read':\n"
        "        res = {\n"
        "            'account': {'type': 'chatgpt', 'planType': 'team'},\n"
        "            'requiresOpenaiAuth': True,\n"
        "        }\n"
        "    elif method == 'account/rateLimits/read':\n"
        "        res = {'rateLimits': {'limitId': 'codex'}}\n"
        "    else:\n"
        "        res = {}\n"
        "    sys.stdout.write(json.dumps({'id': mid, 'result': res}) + '\\n')\n"
        "    sys.stdout.flush()\n",
        encoding="utf-8",
    )
    wrapper = tmp_path / "codex"
    wrapper.write_text(f'#!/bin/sh\nexec {sys.executable} {stub_codex} "$@"\n', encoding="utf-8")
    wrapper.chmod(0o755)

    cfg = DiacheirisiConfig()
    assert cfg.monitoring.output_max_bytes_per_item == 1_048_576
    cfg = cfg.model_copy(
        update={"runtime": cfg.runtime.model_copy(update={"binary": str(wrapper)})}
    )
    app = create_app(cfg, data_dir=tmp_path / "data")
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        rt_status = await ctx.runtime_service.runtime_status()
        health = await ctx.runtime_service.health_snapshot()
        assert ctx.runtime_service.adapter is not None
        assert rt_status.runtime_version == pinned_ver
        assert rt_status.account_type == "chatgpt"
        assert rt_status.connection_generation >= 1
        assert health.status in {"ok", "degraded"}
        assert health.setup_reason is None or "Runtime mismatch" in health.setup_reason


# Verify config validate/diff reject unknown keys, immutable overrides, and !!python/object tags.
def test_cli_config_validate_diff_rejects_unknown_immutable_and_yaml_tags(
    tmp_path: Path,
) -> None:
    pwn_marker = tmp_path / "pwned_marker"
    evil_yaml = tmp_path / "evil.yaml"
    evil_yaml.write_text(
        f"schemaVersion: 2\nserver:\n  host: !!python/object/apply:pathlib.Path ['{pwn_marker}']\n",
        encoding="utf-8",
    )
    val_evil = subprocess.run(
        [sys.executable, "-m", "diacheirisi.cli.main", "config", "validate", str(evil_yaml)],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert val_evil.returncode == 1
    assert "INVALID_INPUT" in val_evil.stderr
    assert not pwn_marker.exists()

    diff_evil = subprocess.run(
        [sys.executable, "-m", "diacheirisi.cli.main", "config", "diff", str(evil_yaml)],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert diff_evil.returncode == 1
    assert "INVALID_INPUT" in diff_evil.stderr

    # Non-mapping root and unknown top-level key fail cleanly.
    list_yaml = tmp_path / "list.yaml"
    list_yaml.write_text("- item1\n- item2\n", encoding="utf-8")
    val_list = subprocess.run(
        [sys.executable, "-m", "diacheirisi.cli.main", "config", "validate", str(list_yaml)],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert val_list.returncode == 1
    assert "YAML mapping" in val_list.stderr

    unknown_yaml = tmp_path / "unknown.yaml"
    unknown_yaml.write_text("schemaVersion: 2\ntopMysteryKey: 42\n", encoding="utf-8")
    val_unk = subprocess.run(
        [sys.executable, "-m", "diacheirisi.cli.main", "config", "validate", str(unknown_yaml)],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert val_unk.returncode == 1
    assert "topMysteryKey" in val_unk.stderr

    # Locked fields are flagged [locked] by diff and rejected as project overrides.
    locked_yaml = tmp_path / "locked.yaml"
    locked_yaml.write_text(
        "schemaVersion: 2\n"
        "server:\n  port: 9123\n"
        "storage:\n  database: /tmp/alt.sqlite\n"
        "runtime:\n  hostMode: detached-socket\n",
        encoding="utf-8",
    )
    diff_locked = subprocess.run(
        [sys.executable, "-m", "diacheirisi.cli.main", "config", "diff", str(locked_yaml)],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert diff_locked.returncode == 0
    assert "[locked] server.port" in diff_locked.stdout
    assert "[locked] storage.database" in diff_locked.stdout
    expected_host_mode_tag = (
        "[drain] runtime.hostMode"
        if platform.system().lower() == "linux"
        else "[locked] runtime.hostMode"
    )
    assert expected_host_mode_tag in diff_locked.stdout

    assert PolicyConfig().approval_profile is ApprovalProfile.BALANCED
    global_cfg = DiacheirisiConfig(
        policy=PolicyConfig(approval_profile=ApprovalProfile.STRICT),
    )
    for section in ("server", "runtime", "storage", "schemaVersion"):
        with pytest.raises(PolicyDeniedError):
            merge_project_config(global_cfg, {section: {}})
    with pytest.raises(PolicyDeniedError):
        merge_project_config(global_cfg, {"policy": {"approvalProfile": ApprovalProfile.BALANCED}})


# Verify `diacheirisi doctor` reports failures when codex or git is missing or broken in PATH.
def test_cli_doctor_reports_missing_and_broken_codex_or_git_in_temp_path(
    tmp_path: Path,
) -> None:
    empty_bin = tmp_path / "empty_bin"
    empty_bin.mkdir()
    env_empty = dict(os.environ)
    env_empty["PATH"] = str(empty_bin)
    missing_res = subprocess.run(
        [
            sys.executable,
            "-m",
            "diacheirisi.cli.main",
            "doctor",
            "--json",
            "--data-dir",
            str(tmp_path / "d_missing"),
        ],
        env=env_empty,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert missing_res.returncode == 1
    missing_json = json.loads(missing_res.stdout)
    assert missing_json["healthy"] is False
    missing_by_name = {c["name"]: c for c in missing_json["checks"]}
    assert missing_by_name["codex.binary"]["status"] == "fail"
    assert missing_by_name["codex.auth"]["status"] == "fail"
    assert missing_by_name["git.version"]["status"] == "fail"

    broken_bin = tmp_path / "broken_bin"
    broken_bin.mkdir()
    codex_stub = broken_bin / "codex"
    codex_stub.write_text("#!/bin/sh\necho 'broken codex' >&2\nexit 2\n", encoding="utf-8")
    codex_stub.chmod(0o755)
    git_stub = broken_bin / "git"
    git_stub.write_text("#!/bin/sh\necho 'git version 2.10.0'\n", encoding="utf-8")
    git_stub.chmod(0o755)
    env_broken = dict(os.environ)
    env_broken["PATH"] = str(broken_bin)
    broken_res = subprocess.run(
        [
            sys.executable,
            "-m",
            "diacheirisi.cli.main",
            "doctor",
            "--json",
            "--data-dir",
            str(tmp_path / "d_broken"),
        ],
        env=env_broken,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert broken_res.returncode == 1
    broken_json = json.loads(broken_res.stdout)
    assert broken_json["healthy"] is False
    broken_by_name = {c["name"]: c for c in broken_json["checks"]}
    assert broken_by_name["codex.binary"]["status"] == "fail"
    assert broken_by_name["codex.auth"]["status"] == "fail"
    assert broken_by_name["git.version"]["status"] == "fail"
    assert "2.10.0" in broken_by_name["git.version"]["detail"]


# Verify concurrent/expired pairing tokens, expired/tampered cookies, and CSP headers on all routes.
async def test_pairing_race_expired_tampered_cookies_and_csp_headers(tmp_path: Path) -> None:
    urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        raw_token = urls[0].split("#token=", 1)[1]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            # Concurrent double-use of the same one-time pairing token: strictly one 200.
            p1, p2 = await asyncio.gather(
                client.post("/api/v1/auth/pair", json={"token": raw_token}),
                client.post("/api/v1/auth/pair", json={"token": raw_token}),
            )
            assert sorted([p1.status_code, p2.status_code]) == [200, 401]

            # Expired pairing token rejected with 401.
            expired_pair_tok, _ = await issue_bootstrap_token(
                ctx.db,
                ctx.sessions_repo,
                now=datetime.now(UTC) - timedelta(hours=1),
            )
            exp_pair_resp = await client.post("/api/v1/auth/pair", json={"token": expired_pair_tok})
            assert exp_pair_resp.status_code == 401
            assert exp_pair_resp.json()["error"]["code"] == "UNAUTHENTICATED"

            # Expired session cookie rejected with 401.
            expired_cookie_val = "expired-session-cookie-secret"
            async with ctx.db.write_tx() as tx:
                await ctx.sessions_repo.create_token_record(
                    tx,
                    raw_token=expired_cookie_val,
                    kind="session",
                    expires_at=datetime.now(UTC) - timedelta(seconds=5),
                )
            exp_cookie_resp = await client.get(
                "/api/v1/projects",
                cookies={SESSION_COOKIE_NAME: expired_cookie_val},
            )
            assert exp_cookie_resp.status_code == 401
            assert exp_cookie_resp.json()["error"]["code"] == "UNAUTHENTICATED"

            # Tampered / unknown session cookie rejected with 401.
            tampered_resp = await client.get(
                "/api/v1/projects",
                cookies={SESSION_COOKIE_NAME: "tampered_forged_cookie_value"},
            )
            assert tampered_resp.status_code == 401
            assert tampered_resp.json()["error"]["code"] == "UNAUTHENTICATED"

            # CSP and hardening headers appear across HTML, static assets, 200, 401, 403, 404, 422.
            html_resp = await client.get("/")
            asset_matches = re.findall(r'/(assets/[^"\']+)', html_resp.text)
            assert asset_matches
            asset_resp = await client.get(f"/{asset_matches[0]}")
            health_resp = await client.get("/api/v1/health")
            host_err_resp = await client.get(
                "/api/v1/projects", headers={"Host": "evil.example:8765"}
            )
            not_found_resp = await client.get("/api/v1/no-such-route")
            validation_resp = await client.post("/api/v1/auth/pair", json={"token": "x"})

            for resp in (
                html_resp,
                asset_resp,
                health_resp,
                tampered_resp,
                host_err_resp,
                not_found_resp,
                validation_resp,
            ):
                csp = resp.headers.get("content-security-policy", "")
                assert "default-src 'self'" in csp
                assert "script-src 'self'" in csp
                assert "frame-ancestors 'none'" in csp
                assert resp.headers.get("x-content-type-options") == "nosniff"
                assert resp.headers.get("x-frame-options") == "DENY"


# Verify web/src/api/schema.ts matches current FastAPI app.openapi() output with zero drift.
def test_openapi_schema_matches_web_schema_ts_zero_drift(tmp_path: Path) -> None:
    openapi_path = tmp_path / "openapi.json"
    generated_ts_path = tmp_path / "schema_generated.ts"
    openapi_path.write_text(json.dumps(create_app().openapi(), indent=2), encoding="utf-8")

    proc = subprocess.run(
        [
            "pnpm",
            "--dir",
            str(_REPO_ROOT / "web"),
            "exec",
            "openapi-typescript",
            str(openapi_path),
            "-o",
            str(generated_ts_path),
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, f"openapi-typescript failed: {proc.stderr}"
    expected_ts = generated_ts_path.read_text(encoding="utf-8")
    actual_ts = _WEB_SCHEMA_PATH.read_text(encoding="utf-8")
    assert actual_ts == expected_ts, "web/src/api/schema.ts drifted from current app.openapi()"


# Verify token counts serialize as decimal strings and missing metrics serialize as null, never 0.
async def test_api_token_counts_are_decimal_strings_and_missing_metrics_are_null(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    adapter = FakeReplayAdapter(scripts=[FakeTurnScript(wait_before_complete_seconds=2.0)])
    urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=adapter,
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with app.router.lifespan_context(app):
        ctx = cast("AppContext", app.state.ctx)
        tok = urls[0].split("#token=", 1)[1]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await client.post("/api/v1/auth/pair", json={"token": tok})
            proj = (
                await client.post(
                    "/api/v1/projects",
                    headers={"Idempotency-Key": "p-json"},
                    json={"path": str(repo)},
                )
            ).json()["project"]
            await client.post(
                f"/api/v1/projects/{proj['id']}/trust",
                headers={"Idempotency-Key": "t-json", "If-Match": str(proj["revision"])},
                json={"trustStatus": "trusted", "reason": "ok"},
            )
            task = (
                await client.post(
                    f"/api/v1/projects/{proj['id']}/tasks",
                    headers={"Idempotency-Key": "tsk-json"},
                    json={
                        "title": "Large token JSON check",
                        "objective": "Verify int64 string serialization",
                        "budget": {"softTokenLimit": 9_007_199_254_740_993},
                    },
                )
            ).json()
            await client.post(
                f"/api/v1/tasks/{task['id']}/actions",
                headers={"Idempotency-Key": "d-json", "If-Match": str(task["version"])},
                json={"action": "dispatch"},
            )
            atts = await ctx.tasks.list_attempts_for_task(task["id"])
            turns = await ctx.runtime_repo.list_turns_for_attempt(atts[0].id)
            binding = await ctx.runtime_repo.get_active_binding_for_attempt(atts[0].id)
            assert binding is not None
            thr = await ctx.runtime_repo.get_thread(binding.thread_id)
            assert thr is not None and turns[0].codex_turn_id is not None

            # Emit cumulative usage above Number.MAX_SAFE_INTEGER with omitted optional fields.
            large_input = 9_007_199_254_740_993
            large_output = 9_007_199_254_740_995
            await ctx.usage_service.handle_usage_event(
                RuntimeEvent(
                    connection_generation=ctx.runtime_service.connection_generation,
                    method="thread/tokenUsage/updated",
                    kind="notification",
                    received_at=datetime.now(UTC),
                    thread_id=thr.codex_thread_id,
                    turn_id=turns[0].codex_turn_id,
                    payload={
                        "params": {
                            "threadId": thr.codex_thread_id,
                            "turnId": turns[0].codex_turn_id,
                            "tokenUsage": {
                                "total": {
                                    "inputTokens": large_input,
                                    "outputTokens": large_output,
                                }
                            },
                        }
                    },
                ),
                account_scope=thr.account_scope,
            )

            usage_list = (await client.get("/api/v1/usage/turns")).json()["records"]
            assert len(usage_list) == 1
            rec = (await client.get(f"/api/v1/threads/{thr.id}/turns/{turns[0].id}/usage")).json()
            bd = rec["breakdown"]
            assert bd["inputTokens"] == str(large_input)
            assert isinstance(bd["inputTokens"], str)
            assert bd["outputTokens"] == str(large_output)
            assert isinstance(bd["outputTokens"], str)
            assert bd["cachedInputTokens"] is None
            assert bd["uncachedInputTokens"] is None
            assert bd["cacheWriteInputTokens"] is None
            assert bd["reasoningOutputTokens"] is None
            assert bd["cacheHitRate"] is None

            # Settings budget defaultSoftTokenLimit is null by default, never 0.
            settings_json = (await client.get("/api/v1/settings")).json()
            assert settings_json["config"]["budget"]["defaultSoftTokenLimit"] is None


# Verify extra="forbid" rejects unknown fields across all mutating API request models.
async def test_extra_forbid_rejects_unknown_fields_across_all_request_bodies(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=urls.append,
    )
    async with app.router.lifespan_context(app):
        tok = urls[0].split("#token=", 1)[1]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client:
            await client.post("/api/v1/auth/pair", json={"token": tok})
            proj = (
                await client.post(
                    "/api/v1/projects",
                    headers={"Idempotency-Key": "p-extra"},
                    json={"path": str(repo)},
                )
            ).json()["project"]

            probe_cases: list[tuple[str, str, dict[str, object]]] = [
                ("POST", "/api/v1/auth/pair", {"token": "x" * 20, "extraField": 1}),
                ("POST", "/api/v1/projects", {"path": str(repo), "extraField": 1}),
                ("PATCH", f"/api/v1/projects/{proj['id']}", {"name": "x", "extraField": 1}),
                (
                    "POST",
                    f"/api/v1/projects/{proj['id']}/trust",
                    {"trustStatus": "trusted", "reason": "ok", "extraField": 1},
                ),
                (
                    "POST",
                    f"/api/v1/projects/{proj['id']}/tasks",
                    {"title": "T", "objective": "O", "extraField": 1},
                ),
                (
                    "POST",
                    f"/api/v1/projects/{proj['id']}/tasks",
                    {"title": "T", "objective": "O", "scope": {"extraField": 1}},
                ),
                (
                    "POST",
                    f"/api/v1/projects/{proj['id']}/tasks",
                    {"title": "T", "objective": "O", "budget": {"extraField": 1}},
                ),
                ("PATCH", "/api/v1/tasks/task_fake", {"title": "T", "extraField": 1}),
                (
                    "POST",
                    "/api/v1/tasks/task_fake/actions",
                    {"action": "dispatch", "extraField": 1},
                ),
                (
                    "POST",
                    "/api/v1/attempts/att_fake/steer",
                    {"expectedTurnId": "trn_1", "prompt": "p", "extraField": 1},
                ),
                ("POST", "/api/v1/attempts/att_fake/interrupt", {"reason": "r", "extraField": 1}),
                ("POST", "/api/v1/attempts/att_fake/follow-up", {"prompt": "p", "extraField": 1}),
                (
                    "POST",
                    "/api/v1/approvals/apr_fake/decision",
                    {"decision": "deny", "extraField": 1},
                ),
                ("POST", "/api/v1/control/emergency-stop", {"reason": "r", "extraField": 1}),
                ("POST", "/api/v1/control/re-enable", {"reason": "r", "extraField": 1}),
                ("PATCH", "/api/v1/settings", {"config": {}, "extraField": 1}),
                ("POST", "/api/v1/settings/validate", {"config": {}, "extraField": 1}),
            ]
            for idx, (method, path, payload) in enumerate(probe_cases):
                resp = await client.request(
                    method,
                    path,
                    headers={"Idempotency-Key": f"extra-{idx}", "If-Match": "1"},
                    json=payload,
                )
                assert resp.status_code == 422, f"{method} {path} accepted extraField: {resp.text}"

            # Settings validate & patch reject unknown nested config keys.
            val_nested = await client.post(
                "/api/v1/settings/validate",
                headers={"Idempotency-Key": "val-nested"},
                json={"config": {"budget": {"unknownBudgetKey": 1}}},
            )
            assert val_nested.status_code == 200
            assert val_nested.json()["valid"] is False

            patch_nested = await client.patch(
                "/api/v1/settings",
                headers={"Idempotency-Key": "patch-nested", "If-Match": "1"},
                json={"config": {"budget": {"unknownBudgetKey": 1}}},
            )
            assert patch_nested.status_code == 400
            assert patch_nested.json()["error"]["code"] == "INVALID_INPUT"


# Verify Playwright DOM: XSS neutralization, DisabledControl reasons, UsageCard N/A, and shortcuts.
@pytest.mark.e2e
async def test_playwright_xss_disabled_controls_usage_na_and_approval_shortcuts(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "ui_repo"
    _init_git_repo(repo)
    xss_title = '<script>window.__xss=1</script><img src=x onerror="window.__xss=2">'
    xss_output = '<img src=x onerror="window.__xss=3"><script>window.__xss=4</script>'
    xss_cmd = "echo <script>window.__xss=5</script>"

    scripts = [
        # Script 1: emits no usage steps so TurnUsageRecord remains UNKNOWN with all null fields,
        # and emits XSS payload in agent text (completed keeps thread binding attached for UI view).
        FakeTurnScript(usage_steps=(), agent_text=xss_output, final_status="completed"),
        # Script 2: triggers approval with XSS payload in command.
        FakeTurnScript(
            usage_steps=(),
            approval_required=True,
            approval_command=xss_cmd,
        ),
    ]

    with _running_server(tmp_path, scripts=scripts) as srv:
        async with async_playwright() as pw:
            browser = await pw.chromium.launch(headless=True)
            try:
                context = await browser.new_context()
                page = await context.new_page()

                await page.goto(srv.pairing_url)
                await page.wait_for_url(f"{srv.base_url}/overview")

                # 1. Verify DisabledControl on /overview always renders its reason.
                await page.get_by_role("button", name="[ dispatch task ]").wait_for()
                await page.get_by_text(
                    "disabled: register and trust a project on /projects first"
                ).wait_for()

                # 2. Register and trust project via API inside authenticated browser context.
                reg = await page.evaluate(
                    """async (repoPath) => {
                        const r = await fetch('/api/v1/projects', {
                            method: 'POST',
                            headers: {
                                'Content-Type': 'application/json',
                                'Idempotency-Key': 'pw-reg'
                            },
                            body: JSON.stringify({ path: repoPath })
                        });
                        const p = (await r.json()).project;
                        await fetch(`/api/v1/projects/${p.id}/trust`, {
                            method: 'POST',
                            headers: {
                                'Content-Type': 'application/json',
                                'Idempotency-Key': 'pw-trust',
                                'If-Match': String(p.revision)
                            },
                            body: JSON.stringify({ trustStatus: 'trusted', reason: 'ok' })
                        });
                        return p.id;
                    }""",
                    str(repo),
                )

                # 3. Create & dispatch Task 1 with XSS title/objective.
                await page.evaluate(
                    """async ({ pid, xss }) => {
                        const cr = await fetch(`/api/v1/projects/${pid}/tasks`, {
                            method: 'POST',
                            headers: {
                                'Content-Type': 'application/json',
                                'Idempotency-Key': 'pw-t1'
                            },
                            body: JSON.stringify({ title: xss, objective: xss })
                        });
                        const t = await cr.json();
                        await fetch(`/api/v1/tasks/${t.id}/actions`, {
                            method: 'POST',
                            headers: {
                                'Content-Type': 'application/json',
                                'Idempotency-Key': 'pw-d1',
                                'If-Match': String(t.version)
                            },
                            body: JSON.stringify({ action: 'dispatch' })
                        });
                    }""",
                    {"pid": reg, "xss": xss_title},
                )

                # Check /overview renders XSS title as plain text without executing.
                await page.reload()
                await page.get_by_text(xss_title).first.wait_for()
                assert await page.evaluate("() => window.__xss") is None
                assert await page.locator("main script, main img").count() == 0

                # Check /agents renders XSS agent output safely and UsageCard shows N/A (never 0).
                await page.goto(f"{srv.base_url}/agents")
                await page.get_by_text(xss_output).first.wait_for()
                assert await page.evaluate("() => window.__xss") is None
                assert await page.locator("main script, main img").count() == 0
                usage_card = page.get_by_label("Turn usage").first
                await usage_card.wait_for()
                card_text = await usage_card.inner_text()
                assert "N/A" in card_text
                assert "N/A ¹" in card_text
                assert re.search(r"(?<!\d)0(?!\d)", card_text) is None

                # 4. Dispatch Task 2 requiring approval with XSS command and test /approvals.
                await page.evaluate(
                    """async ({ pid }) => {
                        const cr = await fetch(`/api/v1/projects/${pid}/tasks`, {
                            method: 'POST',
                            headers: {
                                'Content-Type': 'application/json',
                                'Idempotency-Key': 'pw-t2'
                            },
                            body: JSON.stringify({ title: 'Apr task', objective: 'Need approval' })
                        });
                        const t = await cr.json();
                        await fetch(`/api/v1/tasks/${t.id}/actions`, {
                            method: 'POST',
                            headers: {
                                'Content-Type': 'application/json',
                                'Idempotency-Key': 'pw-d2',
                                'If-Match': String(t.version)
                            },
                            body: JSON.stringify({ action: 'dispatch' })
                        });
                    }""",
                    {"pid": reg},
                )

                # Wait until the async approval request is persisted before opening /approvals.
                await page.evaluate(
                    """async () => {
                        for (let i = 0; i < 50; i += 1) {
                            const r = await fetch('/api/v1/approvals?state=PENDING');
                            const data = await r.json();
                            if (Array.isArray(data.approvals) && data.approvals.length > 0) {
                                return;
                            }
                            await new Promise((res) => setTimeout(res, 50));
                        }
                        throw new Error('Timed out waiting for pending approval');
                    }"""
                )
                await page.goto(f"{srv.base_url}/approvals")
                await page.get_by_text(f"$ {xss_cmd}").wait_for()
                assert await page.evaluate("() => window.__xss") is None
                assert await page.locator("main script, main img").count() == 0
                await page.get_by_text(
                    "session grant disabled: allowPersistentPermissionGrant = false"
                ).wait_for()

                # Typing j/k/a/d inside #approval-note input must NOT trigger shortcuts.
                note_input = page.locator("#approval-note")
                await note_input.click()
                await note_input.type("jkad")
                assert await note_input.input_value() == "jkad"
                await page.get_by_role("button", name="[a] allow once").wait_for()
                assert await page.get_by_text("decision allow_once recorded").count() == 0

                # Pressing Ctrl+a outside inputs (Select All) must NOT accidentally approve.
                await page.locator("main").click(position={"x": 5, "y": 5})
                await page.keyboard.press("Control+a")
                await page.wait_for_timeout(150)
                assert await page.get_by_text("decision allow_once recorded").count() == 0

                # 5. Verify enabled [ backup now ] and DisabledControl restore on /settings.
                await page.goto(f"{srv.base_url}/settings")
                backup_btn = page.get_by_role("button", name="[ backup now ]")
                await backup_btn.wait_for()
                assert await backup_btn.is_enabled()
                await page.get_by_text(
                    "restore requires offline CLI: diacheirisi restore <backup_dir>"
                ).wait_for()
            finally:
                await browser.close()
