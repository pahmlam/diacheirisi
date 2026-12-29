"""Tests for AC-01: Diacheirisi makes zero outbound model API or telemetry network calls."""

from __future__ import annotations

import ast
import http.client
import socket
import subprocess
import urllib.request
from pathlib import Path
from typing import cast

import httpx
import pytest

from diacheirisi.codex_adapter._fake_scenarios import FakeTurnScript
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.server.app import create_app

_FORBIDDEN_IMPORTS: frozenset[str] = frozenset(
    {
        "openai",
        "anthropic",
        "litellm",
        "google.genai",
        "boto3",
        "requests",
        "aiohttp",
        "sentry_sdk",
        "posthog",
        "opentelemetry",
    }
)


# Check if a socket destination is local loopback or UNIX domain socket.
def _is_local_address(address: object) -> bool:
    if isinstance(address, str | bytes):
        return True
    if isinstance(address, tuple) and address:
        addr_tuple = cast("tuple[object, ...]", address)
        host = str(addr_tuple[0])
        return host in {"127.0.0.1", "::1", "localhost"}
    return False


# Verify AC-01 via static AST import check and runtime outbound network blocking.
async def test_ac01_diacheirisi_makes_no_outbound_model_or_telemetry_calls(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    src_root = Path(__file__).resolve().parents[2] / "src" / "diacheirisi"
    for py_file in src_root.rglob("*.py"):
        if "codex_protocol/generated" in py_file.as_posix():
            continue
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".", 1)[0]
                    assert top not in _FORBIDDEN_IMPORTS, (
                        f"Forbidden import {alias.name} in {py_file}"
                    )
            elif isinstance(node, ast.ImportFrom) and node.module:
                top = node.module.split(".", 1)[0]
                assert top not in _FORBIDDEN_IMPORTS, f"Forbidden import {node.module} in {py_file}"
                if top == "httpx":
                    assert "/cli/" in py_file.as_posix(), (
                        f"httpx must not be imported outside CLI ({py_file})"
                    )

    # Runtime check: intercept socket/HTTP outbound calls during full orchestration.
    outbound_attempts: list[str] = []
    orig_create_conn = socket.create_connection
    orig_socket_connect = socket.socket.connect

    def _guarded_create_connection(
        address: tuple[str, int],
        *args: object,
        **kwargs: object,
    ) -> socket.socket:
        if not _is_local_address(address):
            outbound_attempts.append(f"create_connection:{address!r}")
            raise AssertionError(f"Unexpected outbound connection to {address!r}")
        return orig_create_conn(address, *args, **kwargs)  # type: ignore[arg-type]

    def _guarded_socket_connect(self: socket.socket, address: object) -> None:
        if self.family in {socket.AF_INET, socket.AF_INET6} and not _is_local_address(address):
            outbound_attempts.append(f"socket.connect:{address!r}")
            raise AssertionError(f"Unexpected outbound socket connect to {address!r}")
        orig_socket_connect(self, address)  # type: ignore[arg-type]

    def _blocked_http(*args: object, **kwargs: object) -> object:
        outbound_attempts.append(f"http:{args!r}")
        raise AssertionError("Unexpected outbound HTTP call from Diacheirisi")

    monkeypatch.setattr(socket, "create_connection", _guarded_create_connection)
    monkeypatch.setattr(socket.socket, "connect", _guarded_socket_connect)
    monkeypatch.setattr(urllib.request, "urlopen", _blocked_http)
    monkeypatch.setattr(http.client.HTTPConnection, "connect", _blocked_http)
    monkeypatch.setattr(http.client.HTTPSConnection, "connect", _blocked_http)

    repo_path = tmp_path / "repo"
    repo_path.mkdir()
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi Test"),
        ("config", "user.email", "test@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "main.py").write_text("print('ok')\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "init"],
        check=True,
        capture_output=True,
    )

    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(scripts=[FakeTurnScript()]),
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
                headers={"Idempotency-Key": "ac01-p"},
                json={"path": str(repo_path)},
            )
        ).json()["project"]
        await client.post(
            f"/api/v1/projects/{proj['id']}/trust",
            headers={"Idempotency-Key": "ac01-t", "If-Match": str(proj["revision"])},
            json={"trustStatus": "trusted", "reason": "ok"},
        )
        task = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "ac01-task"},
                json={"title": "Network check", "objective": "Run local"},
            )
        ).json()
        disp = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "ac01-disp", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code == 200

    assert outbound_attempts == []
