"""Low-level stdio subprocess JSON-RPC transport for StdioCodexAdapter."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path

import structlog

from diacheirisi.codex_adapter._wire import (
    as_dict,
    build_native_delegation_cli_args,
    build_notification_event,
    build_server_request_event,
)
from diacheirisi.codex_adapter.jsonl import (
    BufferedJsonlReader,
    JsonlFrameKind,
    classify_jsonl_frame,
)
from diacheirisi.codex_adapter.protocol import RuntimeEvent
from diacheirisi.codex_adapter.redactor import AdapterRedactor
from diacheirisi.schemas.errors import SetupRequiredError, UnknownOutcomeError

_LOG = structlog.get_logger(__name__)

_SAFE_ENV_KEYS: tuple[str, ...] = (
    "PATH",
    "HOME",
    "USER",
    "USERNAME",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TERM",
    "TMPDIR",
    "TMP",
    "TEMP",
    "SYSTEMROOT",
    "COMSPEC",
)


# Build a minimal sanitized environment excluding unrelated API keys or tokens.
def build_sanitized_codex_env(codex_home: Path | None) -> dict[str, str]:
    env: dict[str, str] = {}
    for key in _SAFE_ENV_KEYS:
        val = os.environ.get(key)
        if val is not None:
            env[key] = val
    if codex_home is not None:
        env["CODEX_HOME"] = str(codex_home)
    return env


# Verify Codex CLI authentication via `codex login status` without reading auth files.
async def check_codex_login_status(
    binary: str,
    env: dict[str, str],
    redactor: AdapterRedactor,
) -> None:
    try:
        proc = await asyncio.create_subprocess_exec(
            binary,
            "login",
            "status",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
        )
    except FileNotFoundError as exc:
        raise SetupRequiredError(
            f"Codex binary not found: {binary}",
            details={"binary": binary},
        ) from exc

    try:
        _, stderr_b = await asyncio.wait_for(proc.communicate(), timeout=10.0)
    except TimeoutError as exc:
        proc.kill()
        await proc.wait()
        raise SetupRequiredError("Timed out checking `codex login status`") from exc

    if proc.returncode != 0:
        detail = redactor.redact_text(stderr_b.decode("utf-8", errors="replace").strip())
        raise SetupRequiredError(
            "Codex authentication required; run `codex login`.",
            details={"step": "login_status", "detail": detail},
        )


class RpcResponseError(RuntimeError):
    """Internal JSON-RPC error response surfaced by the Codex App Server."""

    # Store the JSON-RPC error code and message returned by the runtime.
    def __init__(self, code: int | str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class StdioJsonRpcTransport:
    """Manages `codex app-server --stdio` subprocess pipes and JSON-RPC correlation."""

    # Initialize the stdio JSON-RPC transport without launching a subprocess yet.
    def __init__(
        self,
        *,
        binary: str,
        codex_home: Path | None,
        disable_native_delegation: bool = True,
        enable_native_delegation: bool | None = None,
        max_concurrent_threads: int = 2,
        max_depth: int = 1,
        request_timeout_seconds: float,
        max_frame_bytes: int,
        redactor: AdapterRedactor,
    ) -> None:
        self._binary = binary
        self._codex_home = codex_home
        self._enable_native_delegation = (
            enable_native_delegation
            if enable_native_delegation is not None
            else not disable_native_delegation
        )
        self._disable_native_delegation = not self._enable_native_delegation
        self._max_concurrent_threads = max(1, max_concurrent_threads)
        self._max_depth = max(1, max_depth)
        self._request_timeout_seconds = request_timeout_seconds
        self._max_frame_bytes = max_frame_bytes
        self._redactor = redactor

        self.generation = 0
        self.connected = False
        self.last_error: str | None = None
        self._next_client_seq = 0
        self._proc: asyncio.subprocess.Process | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._pending: dict[tuple[int, str], asyncio.Future[dict[str, object]]] = {}
        self.raw_server_req_ids: dict[str, int | str] = {}
        self._events: asyncio.Queue[RuntimeEvent] = asyncio.Queue()

    # Return True when the underlying child process is alive.
    @property
    def is_process_alive(self) -> bool:
        return self._proc is not None and self._proc.returncode is None

    # Build a minimal sanitized environment excluding unrelated API keys or tokens.
    def build_sanitized_env(self) -> dict[str, str]:
        return build_sanitized_codex_env(self._codex_home)

    # Verify Codex CLI authentication via `codex login status` without reading auth files.
    async def check_login_status(self, env: dict[str, str]) -> None:
        await check_codex_login_status(self._binary, env, self._redactor)

    # Spawn `codex app-server --stdio` and launch bounded stdout/stderr reader tasks.
    async def spawn(self, env: dict[str, str]) -> int:
        self.generation += 1
        argv = [
            self._binary,
            "app-server",
            "--stdio",
            # P0 D-6: agents.enabled=false is required to disable spawn_agent; otherwise set bounds.
            *build_native_delegation_cli_args(
                enable_native_delegation=self._enable_native_delegation,
                max_concurrent_threads=self._max_concurrent_threads,
                max_depth=self._max_depth,
            ),
        ]

        try:
            self._proc = await asyncio.create_subprocess_exec(
                *argv,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
            )
        except FileNotFoundError as exc:
            raise SetupRequiredError(
                f"Codex binary not found: {self._binary}",
                details={"binary": self._binary},
            ) from exc

        if self._proc.stdout is None or self._proc.stdin is None:
            await self.close()
            raise SetupRequiredError("Codex App Server stdio pipes unavailable")

        gen = self.generation
        self._reader_task = asyncio.create_task(self._read_stdout_loop(self._proc.stdout, gen))
        if self._proc.stderr is not None:
            self._stderr_task = asyncio.create_task(self._read_stderr_loop(self._proc.stderr, gen))
        return gen

    # Terminate the child process, cancel reader tasks, and fail pending requests.
    async def close(self) -> None:
        self.connected = False
        if self._proc is not None and self._proc.stdin is not None:
            with contextlib.suppress(Exception):
                self._proc.stdin.close()

        for task in (self._reader_task, self._stderr_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        self._reader_task = None
        self._stderr_task = None

        if self._proc is not None:
            if self._proc.returncode is None:
                self._proc.terminate()
                try:
                    await asyncio.wait_for(self._proc.wait(), timeout=5.0)
                except TimeoutError:
                    self._proc.kill()
                    await self._proc.wait()
            self._proc = None

        self._fail_pending("Adapter disconnected")
        self.raw_server_req_ids.clear()

    # Send a JSON-RPC request and await its response without auto-retrying on timeout.
    async def rpc(
        self,
        method: str,
        params: dict[str, object] | None,
        *,
        timeout_seconds: float | None = None,
    ) -> object:
        gen = self.generation
        self._next_client_seq += 1
        req_id = f"dc-{gen}-{self._next_client_seq}"

        payload: dict[str, object] = {"id": req_id, "method": method}
        if params is not None:
            payload["params"] = params

        fut: asyncio.Future[dict[str, object]] = asyncio.get_running_loop().create_future()
        self._pending[(gen, req_id)] = fut
        timeout = timeout_seconds or self._request_timeout_seconds
        try:
            await self.write_json(payload)
            response = await asyncio.wait_for(fut, timeout=timeout)
        except TimeoutError as exc:
            # Spec §5.5: timeout becomes UNKNOWN_OUTCOME and never blindly retries.
            raise UnknownOutcomeError(
                f"Timed out awaiting Codex response for {method}",
                details={"method": method, "connectionGeneration": gen},
            ) from exc
        except ConnectionError as exc:
            raise UnknownOutcomeError(
                f"Codex connection closed during {method}: {exc}",
                details={"method": method, "connectionGeneration": gen},
            ) from exc
        finally:
            self._pending.pop((gen, req_id), None)

        if "error" in response:
            err = as_dict(response.get("error"))
            if err is not None:
                code_raw = err.get("code", -1)
                code_val = code_raw if isinstance(code_raw, int | str) else -1
                raise RpcResponseError(code_val, str(err.get("message", "Unknown JSON-RPC error")))
            raise RpcResponseError(-1, str(response.get("error")))
        return response.get("result")

    # Send a JSON-RPC notification frame without awaiting a response.
    async def notify(self, method: str, params: dict[str, object] | None = None) -> None:
        payload: dict[str, object] = {"method": method}
        if params is not None:
            payload["params"] = params
        await self.write_json(payload)

    # Encode and flush a single JSONL frame to the child process stdin pipe.
    async def write_json(self, payload: dict[str, object]) -> None:
        if self._proc is None or self._proc.stdin is None or self._proc.stdin.is_closing():
            raise UnknownOutcomeError("Codex stdin pipe is closed")
        encoded = (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
        self._proc.stdin.write(encoded)
        await self._proc.stdin.drain()

    # Stream normalized inbound RuntimeEvent items tagged with connection_generation.
    async def iter_events(self) -> AsyncIterator[RuntimeEvent]:
        while True:
            event = await self._events.get()
            yield event
            if event.kind == "eof" and not self.connected:
                return

    # Background task reading bounded JSONL frames from stdout and dispatching events.
    async def _read_stdout_loop(self, stdout: asyncio.StreamReader, gen: int) -> None:
        reader = BufferedJsonlReader(stdout, max_frame_bytes=self._max_frame_bytes)
        try:
            while True:
                result = await reader.read_frame()
                if result is None:
                    break
                if result.diagnostic is not None:
                    _LOG.warning(
                        "codex.jsonl.malformed",
                        generation=gen,
                        kind=result.diagnostic.kind,
                        detail=result.diagnostic.detail,
                        byte_length=result.diagnostic.byte_length,
                    )
                    self._events.put_nowait(
                        RuntimeEvent(
                            connection_generation=gen,
                            method="runtime/malformedFrame",
                            kind="malformed",
                            received_at=datetime.now(UTC),
                            payload={
                                "kind": result.diagnostic.kind,
                                "detail": result.diagnostic.detail,
                            },
                        )
                    )
                    continue
                if result.frame is None:
                    continue

                payload = result.frame
                kind = classify_jsonl_frame(payload, inbound=True)
                match kind:
                    case JsonlFrameKind.RESPONSE | JsonlFrameKind.ERROR:
                        req_id = payload.get("id")
                        if isinstance(req_id, str):
                            fut = self._pending.get((gen, req_id))
                            if fut is not None and not fut.done():
                                fut.set_result(payload)
                    case JsonlFrameKind.SERVER_REQUEST:
                        raw_req_id = payload.get("id")
                        if not isinstance(raw_req_id, int | str) or isinstance(raw_req_id, bool):
                            _LOG.warning(
                                "codex.jsonl.invalid_server_request_id",
                                generation=gen,
                                method=str(payload.get("method", "")),
                                id_type=type(raw_req_id).__name__,
                            )
                            self._events.put_nowait(
                                RuntimeEvent(
                                    connection_generation=gen,
                                    method="runtime/malformedServerRequest",
                                    kind="malformed",
                                    received_at=datetime.now(UTC),
                                    payload={"detail": "Server request id must be int or str"},
                                )
                            )
                            continue
                        try:
                            req_ref, event, raw_id = build_server_request_event(
                                payload,
                                connection_generation=gen,
                                redactor=self._redactor,
                            )
                        except ValueError as exc:
                            _LOG.warning(
                                "codex.jsonl.malformed_server_request",
                                generation=gen,
                                detail=self._redactor.redact_text(str(exc)),
                            )
                            self._events.put_nowait(
                                RuntimeEvent(
                                    connection_generation=gen,
                                    method="runtime/malformedServerRequest",
                                    kind="malformed",
                                    received_at=datetime.now(UTC),
                                    payload={"detail": self._redactor.redact_text(str(exc))},
                                )
                            )
                            continue
                        self.raw_server_req_ids[req_ref.occurrence_id] = raw_id
                        self._events.put_nowait(event)
                    case JsonlFrameKind.NOTIFICATION:
                        self._events.put_nowait(
                            build_notification_event(
                                payload,
                                connection_generation=gen,
                                redactor=self._redactor,
                            )
                        )
                    case JsonlFrameKind.REQUEST | JsonlFrameKind.MALFORMED:
                        _LOG.warning("codex.jsonl.unexpected_frame", generation=gen, kind=str(kind))
        finally:
            self.connected = False
            self.last_error = "Codex stdout EOF"
            self._fail_pending("Codex stdout EOF")
            self._events.put_nowait(
                RuntimeEvent(
                    connection_generation=gen,
                    method="runtime/eof",
                    kind="eof",
                    received_at=datetime.now(UTC),
                    payload={},
                )
            )

    # Background task reading stderr lines, redacting secrets, and logging via structlog.
    async def _read_stderr_loop(self, stderr: asyncio.StreamReader, gen: int) -> None:
        while True:
            raw = await stderr.readline()
            if not raw:
                return
            line = raw.decode("utf-8", errors="replace").rstrip("\n")
            if line:
                _LOG.debug("codex.stderr", generation=gen, line=self._redactor.redact_text(line))

    # Reject all outstanding RPC futures on disconnect or EOF.
    def _fail_pending(self, reason: str) -> None:
        for fut in list(self._pending.values()):
            if not fut.done():
                fut.set_exception(ConnectionError(reason))
        self._pending.clear()
