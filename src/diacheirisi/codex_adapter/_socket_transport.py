"""Low-level RFC 6455 WebSocket-over-Unix-Socket transport and host ownership verification."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import secrets
import signal
import stat
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol, cast

import structlog
from websockets.asyncio.client import unix_connect
from websockets.exceptions import ConnectionClosed
from websockets.protocol import State as WsState

from diacheirisi.codex_adapter._stdio_transport import RpcResponseError
from diacheirisi.codex_adapter._wire import (
    as_dict,
    build_native_delegation_cli_args,
    build_notification_event,
    build_server_request_event,
)
from diacheirisi.codex_adapter.jsonl import JsonlFrameKind, classify_jsonl_frame
from diacheirisi.codex_adapter.protocol import RuntimeEvent
from diacheirisi.codex_adapter.redactor import AdapterRedactor
from diacheirisi.schemas.errors import SetupRequiredError, UnknownOutcomeError

_LOG = structlog.get_logger(__name__)
_PROC_ROOT = Path("/proc")
_STARTUP_POLL_INTERVAL_SECONDS = 0.05
_STARTUP_TIMEOUT_SECONDS = 10.0


class WebSocketClientProtocol(Protocol):
    """Minimal async WebSocket connection contract satisfied by websockets ClientConnection."""

    @property
    def state(self) -> WsState: ...

    # Send a UTF-8 JSON-RPC message over WebSocket.
    async def send(self, message: str | bytes) -> None: ...

    # Receive the next WebSocket frame as str or bytes.
    async def recv(self, decode: bool | None = None) -> str | bytes: ...

    # Close the WebSocket client connection cleanly.
    async def close(self, code: int = 1000, reason: str = "") -> None: ...


WsConnector = Callable[..., Awaitable[WebSocketClientProtocol]]


@dataclass(frozen=True)
class DetachedHostOwnershipMarker:
    """5-point ownership marker binding a detached Codex host to a DB runtime_hosts row."""

    pid: int
    process_start_time_ticks: str
    socket_path: str
    ownership_nonce: str
    account_scope: str


# Ensure the detached-socket runtime directory exists with strict 0o700 permissions.
def ensure_runtime_dir(runtime_dir: Path) -> Path:
    runtime_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(runtime_dir, 0o700)
    st = os.stat(runtime_dir)
    if st.st_uid != os.getuid():
        msg = f"Runtime directory {runtime_dir} is not owned by current user"
        raise SetupRequiredError(msg, details={"runtimeDir": str(runtime_dir)})
    if (st.st_mode & 0o077) != 0:
        msg = f"Runtime directory {runtime_dir} permissions must not allow group/other access"
        raise SetupRequiredError(msg, details={"runtimeDir": str(runtime_dir)})
    return runtime_dir


# Verify whether a PID is alive and signalable by the current user via os.kill(pid, 0).
def is_pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return False
    return True


# Extract process start time ticks (field 22 / index 19 after ')') from /proc/<pid>/stat.
def read_proc_start_time_ticks(pid: int, *, proc_root: Path = _PROC_ROOT) -> str | None:
    if pid <= 0:
        return None
    stat_path = proc_root / str(pid) / "stat"
    try:
        stat_text = stat_path.read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return None
    if ")" not in stat_text:
        return None
    after_comm = stat_text.rsplit(")", 1)[1].split()
    # /proc/<pid>/stat fields after `(comm)`: index 0 is state (field 3), index 19 is starttime.
    if len(after_comm) <= 19:
        return None
    ticks = after_comm[19]
    return ticks if ticks.isdigit() else None


# Read NUL-separated command-line arguments from /proc/<pid>/cmdline.
def read_proc_cmdline(pid: int, *, proc_root: Path = _PROC_ROOT) -> list[str] | None:
    if pid <= 0:
        return None
    cmdline_path = proc_root / str(pid) / "cmdline"
    try:
        raw = cmdline_path.read_bytes()
    except OSError:
        return None
    if not raw:
        return None
    return [part.decode("utf-8", errors="replace") for part in raw.split(b"\x00") if part]


# Verify all 5 ownership signals before attaching to a surviving detached-socket host.
def verify_detached_host_ownership(
    marker: DetachedHostOwnershipMarker,
    *,
    expected_account_scope: str | None = None,
    proc_root: Path = _PROC_ROOT,
) -> tuple[bool, str | None]:
    if not marker.ownership_nonce or not marker.account_scope:
        return False, "Missing DB ownership_nonce or account_scope"
    if expected_account_scope is not None and marker.account_scope != expected_account_scope:
        return (
            False,
            f"Account scope mismatch: expected {expected_account_scope}, "
            f"got {marker.account_scope}",
        )
    if not is_pid_alive(marker.pid):
        return False, f"Detached host PID {marker.pid} is not alive"

    actual_ticks = read_proc_start_time_ticks(marker.pid, proc_root=proc_root)
    if actual_ticks is None or actual_ticks != marker.process_start_time_ticks:
        return (
            False,
            f"PID {marker.pid} start time mismatch (expected {marker.process_start_time_ticks}, "
            f"got {actual_ticks})",
        )

    cmdline = read_proc_cmdline(marker.pid, proc_root=proc_root)
    listen_uri = f"unix://{marker.socket_path}"
    has_listen = cmdline is not None and (
        ("--listen" in cmdline and listen_uri in cmdline) or f"--listen={listen_uri}" in cmdline
    )
    if cmdline is None or "app-server" not in cmdline or not has_listen:
        return False, f"PID {marker.pid} cmdline does not match `app-server --listen {listen_uri}`"

    sock_path = Path(marker.socket_path)
    try:
        lst = os.lstat(sock_path)
        if stat.S_ISLNK(lst.st_mode):
            return False, f"Socket path {marker.socket_path} must not be a symlink"
        st = os.stat(sock_path)
    except OSError as exc:
        return False, f"Socket path {marker.socket_path} unavailable: {exc}"
    if (st.st_ino, st.st_dev) != (lst.st_ino, lst.st_dev):
        return False, f"Socket path {marker.socket_path} changed during verification"
    if not stat.S_ISSOCK(st.st_mode):
        return False, f"Path {marker.socket_path} is not a Unix domain socket"
    if st.st_uid != os.getuid():
        return False, f"Socket {marker.socket_path} is not owned by current uid"
    if (st.st_mode & 0o077) != 0:
        perms = oct(st.st_mode & 0o777)
        return False, f"Socket {marker.socket_path} has unsafe permissions {perms}"
    return True, None


class SocketJsonRpcTransport:
    """Manages detached `codex app-server --listen unix://` lifecycle and WS-over-UDS RPC."""

    # Initialize detached-socket JSON-RPC transport without connecting or spawning yet.
    def __init__(
        self,
        *,
        binary: str,
        codex_home: Path | None,
        socket_path: Path,
        runtime_dir: Path,
        enable_native_delegation: bool = False,
        max_concurrent_threads: int = 2,
        max_depth: int = 1,
        request_timeout_seconds: float = 30.0,
        max_frame_bytes: int,
        redactor: AdapterRedactor,
        initial_generation: int = 0,
        ws_connector: WsConnector | None = None,
    ) -> None:
        self._binary = binary
        self._codex_home = codex_home
        self._socket_path = socket_path
        self._runtime_dir = runtime_dir
        self._enable_native_delegation = enable_native_delegation
        self._max_concurrent_threads = max(1, max_concurrent_threads)
        self._max_depth = max(1, max_depth)
        self._request_timeout_seconds = request_timeout_seconds
        self._max_frame_bytes = max_frame_bytes
        self._redactor = redactor
        self._ws_connector: WsConnector = (
            ws_connector if ws_connector is not None else cast("WsConnector", unix_connect)
        )

        self.generation = max(0, initial_generation)
        self.connected = False
        self.last_error: str | None = None
        self.host_pid: int | None = None
        self.ownership_nonce: str | None = None
        self._stderr_log_path: Path | None = None
        self._next_client_seq = 0
        self._ws: WebSocketClientProtocol | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._pending: dict[tuple[int, str], asyncio.Future[dict[str, object]]] = {}
        self.raw_server_req_ids: dict[str, int | str] = {}
        self._events: asyncio.Queue[RuntimeEvent] = asyncio.Queue()

    # Return True when the WebSocket client is open.
    @property
    def is_socket_open(self) -> bool:
        return self._ws is not None and self._ws.state is WsState.OPEN

    # Spawn a detached `codex app-server --listen unix://<socket_path>` in a new session.
    async def spawn_detached_host(
        self,
        env: dict[str, str],
        *,
        account_scope: str = "acct_pending",
    ) -> DetachedHostOwnershipMarker:
        ensure_runtime_dir(self._runtime_dir)
        if self._socket_path.exists():
            with contextlib.suppress(OSError):
                self._socket_path.unlink()

        nonce = secrets.token_hex(12)
        stderr_log = self._runtime_dir / f"codex-host-{nonce[:8]}.stderr.log"
        self._stderr_log_path = stderr_log
        argv = [
            self._binary,
            "app-server",
            "--listen",
            f"unix://{self._socket_path}",
            *build_native_delegation_cli_args(
                enable_native_delegation=self._enable_native_delegation,
                max_concurrent_threads=self._max_concurrent_threads,
                max_depth=self._max_depth,
            ),
        ]

        fd = os.open(stderr_log, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            proc = await asyncio.create_subprocess_exec(
                *argv,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=fd,
                env=env,
                start_new_session=True,
            )
        except FileNotFoundError as exc:
            raise SetupRequiredError(
                f"Codex binary not found: {self._binary}",
                details={"binary": self._binary},
            ) from exc
        finally:
            os.close(fd)

        deadline = asyncio.get_running_loop().time() + _STARTUP_TIMEOUT_SECONDS
        while True:
            if proc.returncode is not None:
                detail = self._read_redacted_stderr_tail(stderr_log)
                raise SetupRequiredError(
                    f"Detached Codex host exited during startup ({proc.returncode}): {detail}",
                    details={"returncode": proc.returncode},
                )
            if self._socket_path.exists():
                st = os.stat(self._socket_path)
                if stat.S_ISSOCK(st.st_mode):
                    if (st.st_mode & 0o077) != 0:
                        os.chmod(self._socket_path, 0o600)
                    break
            if asyncio.get_running_loop().time() >= deadline:
                await self.terminate_host(pid=proc.pid)
                raise SetupRequiredError(
                    "Timed out waiting for detached Codex Unix socket to bind",
                    details={"socketPath": str(self._socket_path)},
                )
            await asyncio.sleep(_STARTUP_POLL_INTERVAL_SECONDS)

        ticks = read_proc_start_time_ticks(proc.pid) or "0"
        self.host_pid = proc.pid
        self.ownership_nonce = nonce
        return DetachedHostOwnershipMarker(
            pid=proc.pid,
            process_start_time_ticks=ticks,
            socket_path=str(self._socket_path),
            ownership_nonce=nonce,
            account_scope=account_scope,
        )

    # Connect to the detached host via RFC 6455 WebSocket over Unix domain socket.
    async def connect_socket(self) -> int:
        self.generation += 1
        gen = self.generation
        try:
            ws = await self._ws_connector(
                path=str(self._socket_path),
                max_size=self._max_frame_bytes,
            )
        except OSError as exc:
            raise SetupRequiredError(
                f"Failed to connect WebSocket over Unix socket {self._socket_path}: {exc}",
                details={"socketPath": str(self._socket_path)},
            ) from exc

        self._ws = ws
        self._reader_task = asyncio.create_task(self._read_ws_loop(ws, gen))
        return gen

    # Close ONLY the WebSocket client cleanly without killing the detached host process.
    async def disconnect_client(self) -> None:
        self.connected = False
        task = self._reader_task
        self._reader_task = None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

        ws = self._ws
        self._ws = None
        if ws is not None:
            with contextlib.suppress(Exception):
                await ws.close()

        self._fail_pending("Adapter disconnected")
        self.raw_server_req_ids.clear()

    # Explicitly terminate the owned detached Codex host process and unlink socket.
    async def terminate_host(self, *, pid: int | None = None) -> None:
        await self.disconnect_client()
        target_pid = pid if pid is not None else self.host_pid
        if target_pid is not None and is_pid_alive(target_pid):
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.kill(target_pid, signal.SIGTERM)
            for _ in range(25):
                if not is_pid_alive(target_pid):
                    break
                await asyncio.sleep(0.1)
            if is_pid_alive(target_pid):
                with contextlib.suppress(ProcessLookupError, PermissionError):
                    os.kill(target_pid, signal.SIGKILL)
        self.host_pid = None
        if self._socket_path.exists():
            with contextlib.suppress(OSError):
                self._socket_path.unlink()

    # Send a JSON-RPC request over WebSocket and await its correlated response.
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
            raise UnknownOutcomeError(
                f"Timed out awaiting Codex response for {method}",
                details={"method": method, "connectionGeneration": gen},
            ) from exc
        except ConnectionError as exc:
            raise UnknownOutcomeError(
                f"Codex WebSocket closed during {method}: {exc}",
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

    # Send a JSON-RPC notification over WebSocket without awaiting a response.
    async def notify(self, method: str, params: dict[str, object] | None = None) -> None:
        payload: dict[str, object] = {"method": method}
        if params is not None:
            payload["params"] = params
        await self.write_json(payload)

    # Encode and send a single JSON-RPC payload as a WebSocket text frame.
    async def write_json(self, payload: dict[str, object]) -> None:
        if self._ws is None or self._ws.state is not WsState.OPEN:
            raise UnknownOutcomeError("Codex Unix WebSocket is closed")
        encoded = json.dumps(payload, ensure_ascii=False)
        try:
            await self._ws.send(encoded)
        except (ConnectionClosed, OSError) as exc:
            raise UnknownOutcomeError(f"Failed sending WebSocket frame: {exc}") from exc

    # Stream normalized inbound RuntimeEvent items tagged with connection_generation.
    async def iter_events(self) -> AsyncIterator[RuntimeEvent]:
        while True:
            event = await self._events.get()
            yield event
            if event.kind == "eof" and not self.connected:
                return

    # Read WebSocket frames continuously and dispatch responses, requests, and notifications.
    async def _read_ws_loop(self, ws: WebSocketClientProtocol, gen: int) -> None:
        try:
            while True:
                try:
                    raw_msg = await ws.recv()
                except ConnectionClosed:
                    break
                text = (
                    raw_msg.decode("utf-8", errors="replace")
                    if isinstance(raw_msg, bytes)
                    else raw_msg
                )
                self._dispatch_raw_frame(text, gen)
        finally:
            self.last_error = "Codex WebSocket closed"
            self._fail_pending("Codex WebSocket closed")
            self._events.put_nowait(
                RuntimeEvent(
                    connection_generation=gen,
                    method="runtime/eof",
                    kind="eof",
                    received_at=datetime.now(UTC),
                    payload={},
                )
            )

    # Parse one decoded WebSocket message string and route by JSON-RPC frame kind.
    def _dispatch_raw_frame(self, text: str, gen: int) -> None:
        if len(text.encode("utf-8")) > self._max_frame_bytes:
            self._emit_malformed(gen, "oversized_frame", "WebSocket frame exceeded limit")
            return
        try:
            parsed: object = json.loads(text)
        except json.JSONDecodeError as exc:
            self._emit_malformed(gen, "json_decode_error", str(exc))
            return
        if not isinstance(parsed, dict):
            self._emit_malformed(gen, "non_object_json", f"Expected object, got {type(parsed)}")
            return

        payload = {str(k): v for k, v in cast("dict[object, object]", parsed).items()}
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
                    self._emit_malformed(gen, "invalid_server_request_id", "Invalid request id")
                    return
                try:
                    req_ref, event, raw_id = build_server_request_event(
                        payload,
                        connection_generation=gen,
                        redactor=self._redactor,
                    )
                except ValueError as exc:
                    self._emit_malformed(
                        gen, "malformed_server_request", self._redactor.redact_text(str(exc))
                    )
                    return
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
                _LOG.warning("codex.ws.unexpected_frame", generation=gen, kind=str(kind))

    # Emit a malformed RuntimeEvent diagnostic onto the event queue.
    def _emit_malformed(self, gen: int, kind: str, detail: str) -> None:
        self._events.put_nowait(
            RuntimeEvent(
                connection_generation=gen,
                method="runtime/malformedFrame",
                kind="malformed",
                received_at=datetime.now(UTC),
                payload={"kind": kind, "detail": detail},
            )
        )

    # Read and redact the tail of the detached host stderr log file for diagnostics.
    def _read_redacted_stderr_tail(self, stderr_log: Path) -> str:
        try:
            text = stderr_log.read_text(encoding="utf-8", errors="replace")[-2048:]
        except OSError:
            return ""
        return self._redactor.redact_text(text.strip())

    # Reject all outstanding RPC futures on disconnect or WebSocket close.
    def _fail_pending(self, reason: str) -> None:
        for fut in list(self._pending.values()):
            if not fut.done():
                fut.set_exception(ConnectionError(reason))
        self._pending.clear()
