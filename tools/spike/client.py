"""Minimal bounded JSONL client for Codex App Server over stdio or Unix socket."""

from __future__ import annotations

import asyncio
import contextlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, cast

from tools.spike.recorder import (
    BidirectionalRecorder,
    Direction,
    MessageKind,
    classify_message,
)

# Spec FR-RT-03.6: enforce >= 4 MiB per-line JSONL cap to avoid unbounded buffering.
DEFAULT_LINE_LIMIT_BYTES = 4 * 1024 * 1024


class JsonRpcResponseError(RuntimeError):
    """Raised when the App Server returns a JSON-RPC error payload."""

    # Initialize the RPC error with code, message, and optional data payload.
    def __init__(self, code: int | str, message: str, data: object = None) -> None:
        super().__init__(f"JSON-RPC error ({code}): {message}")
        self.code = code
        self.message = message
        self.data = data


@dataclass(frozen=True)
class IncomingFrame:
    """A decoded inbound message from the Codex App Server."""

    connection_generation: int
    kind: MessageKind
    payload: dict[str, object]


class CodexJsonlClient:
    """Async JSONL client supporting stdio child processes and Unix domain sockets."""

    # Configure a spike client for either stdio subprocess or unix socket transport.
    def __init__(
        self,
        *,
        transport: Literal["stdio", "unix"] = "stdio",
        codex_bin: str = "codex",
        extra_args: list[str] | None = None,
        socket_path: Path | None = None,
        env: dict[str, str] | None = None,
        cwd: Path | None = None,
        line_limit_bytes: int = DEFAULT_LINE_LIMIT_BYTES,
        recorder: BidirectionalRecorder | None = None,
    ) -> None:
        if line_limit_bytes < DEFAULT_LINE_LIMIT_BYTES:
            msg = f"line_limit_bytes must be >= {DEFAULT_LINE_LIMIT_BYTES}"
            raise ValueError(msg)
        self._transport = transport
        self._codex_bin = codex_bin
        self._extra_args = list(extra_args or [])
        self._socket_path = socket_path
        self._env = env
        self._cwd = cwd
        self._line_limit_bytes = line_limit_bytes
        self._recorder = recorder

        self._generation = 0
        self._next_request_id = 1
        self._proc: asyncio.subprocess.Process | None = None
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._pending: dict[tuple[int, int | str], asyncio.Future[dict[str, object]]] = {}
        self._notifications: asyncio.Queue[IncomingFrame] = asyncio.Queue()
        self._server_requests: asyncio.Queue[IncomingFrame] = asyncio.Queue()
        self._malformed_lines: list[dict[str, object]] = []
        self._stderr_lines: list[str] = []
        self._eof_event = asyncio.Event()

    # Return the active monotonic connection generation counter.
    @property
    def connection_generation(self) -> int:
        return self._generation

    # Return captured stderr diagnostic lines from stdio subprocess mode.
    @property
    def stderr_lines(self) -> list[str]:
        return list(self._stderr_lines)

    # Return recorded malformed or oversized line diagnostics.
    @property
    def malformed_lines(self) -> list[dict[str, object]]:
        return list(self._malformed_lines)

    # Return whether EOF has been reached on the active inbound stream.
    @property
    def is_eof(self) -> bool:
        return self._eof_event.is_set()

    # Open the transport connection and start background reader tasks.
    async def connect(self) -> int:
        self._generation += 1
        self._eof_event.clear()

        if self._transport == "stdio":
            argv = [self._codex_bin, "app-server", "--stdio", *self._extra_args]
            self._proc = await asyncio.create_subprocess_exec(
                *argv,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                limit=self._line_limit_bytes,
                env=self._env,
                cwd=str(self._cwd) if self._cwd is not None else None,
            )
            if self._proc.stdout is None or self._proc.stdin is None:
                msg = "Subprocess pipes unavailable"
                raise RuntimeError(msg)
            self._reader = self._proc.stdout
            self._writer = self._proc.stdin
            if self._proc.stderr is not None:
                self._stderr_task = asyncio.create_task(self._read_stderr(self._proc.stderr))
        else:
            if self._socket_path is None:
                msg = "socket_path is required for unix transport"
                raise ValueError(msg)
            reader, writer = await asyncio.open_unix_connection(
                path=str(self._socket_path),
                limit=self._line_limit_bytes,
            )
            self._reader = reader
            self._writer = writer

        self._reader_task = asyncio.create_task(self._read_stdout(self._generation))
        return self._generation

    # Close the transport, cancel reader tasks, and fail any pending requests.
    async def disconnect(self, *, terminate_process: bool = True) -> None:
        if self._writer is not None:
            self._writer.close()
            if self._transport == "unix":
                with contextlib.suppress(Exception):
                    await self._writer.wait_closed()
            self._writer = None

        for task in (self._reader_task, self._stderr_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        self._reader_task = None
        self._stderr_task = None

        if self._proc is not None and terminate_process:
            if self._proc.returncode is None:
                self._proc.terminate()
                try:
                    await asyncio.wait_for(self._proc.wait(), timeout=5.0)
                except TimeoutError:
                    self._proc.kill()
                    await self._proc.wait()
            self._proc = None

        self._fail_pending("Client disconnected")

    # Send a JSON-RPC request and wait for its correlated response.
    async def request(
        self,
        method: str,
        params: dict[str, object] | None = None,
        *,
        timeout: float = 30.0,
    ) -> object:
        req_id = self._next_request_id
        self._next_request_id += 1
        gen = self._generation

        payload: dict[str, object] = {"id": req_id, "method": method}
        if params is not None:
            payload["params"] = params

        loop = asyncio.get_running_loop()
        future: asyncio.Future[dict[str, object]] = loop.create_future()
        self._pending[(gen, req_id)] = future
        try:
            await self._write_line(payload, MessageKind.REQUEST)
            response = await asyncio.wait_for(future, timeout=timeout)
        finally:
            self._pending.pop((gen, req_id), None)

        if "error" in response:
            err_raw = response["error"]
            if isinstance(err_raw, dict):
                err = {str(k): v for k, v in cast(dict[object, object], err_raw).items()}
                code = err.get("code", -1)
                code_val = code if isinstance(code, int | str) else -1
                msg_val = str(err.get("message", "Unknown JSON-RPC error"))
                raise JsonRpcResponseError(code_val, msg_val, err.get("data"))
            raise JsonRpcResponseError(-1, str(err_raw))
        return response.get("result")

    # Send a JSON-RPC notification (no response expected).
    async def notify(
        self,
        method: str,
        params: dict[str, object] | None = None,
    ) -> None:
        payload: dict[str, object] = {"method": method}
        if params is not None:
            payload["params"] = params
        await self._write_line(payload, MessageKind.NOTIFICATION)

    # Send a JSON-RPC response to an inbound server request.
    async def respond_to_server_request(
        self,
        request_id: int | str,
        result: dict[str, object],
    ) -> None:
        payload: dict[str, object] = {"id": request_id, "result": result}
        await self._write_line(payload, MessageKind.RESPONSE)

    # Send a JSON-RPC error response to an inbound server request.
    async def respond_error_to_server_request(
        self,
        request_id: int | str,
        code: int,
        message: str,
    ) -> None:
        payload: dict[str, object] = {
            "id": request_id,
            "error": {"code": code, "message": message},
        }
        await self._write_line(payload, MessageKind.ERROR)

    # Wait for the next inbound notification up to timeout seconds.
    async def next_notification(self, *, timeout: float = 30.0) -> IncomingFrame:
        return await asyncio.wait_for(self._notifications.get(), timeout=timeout)

    # Wait for the next inbound server request up to timeout seconds.
    async def next_server_request(self, *, timeout: float = 30.0) -> IncomingFrame:
        return await asyncio.wait_for(self._server_requests.get(), timeout=timeout)

    # Drain any currently buffered inbound notifications without blocking.
    def drain_notifications(self) -> list[IncomingFrame]:
        items: list[IncomingFrame] = []
        while not self._notifications.empty():
            items.append(self._notifications.get_nowait())
        return items

    # Drain any currently buffered inbound server requests without blocking.
    def drain_server_requests(self) -> list[IncomingFrame]:
        items: list[IncomingFrame] = []
        while not self._server_requests.empty():
            items.append(self._server_requests.get_nowait())
        return items

    # Serialize, record, and write a single JSONL frame to the outbound stream.
    async def _write_line(self, payload: dict[str, object], kind: MessageKind) -> None:
        if self._writer is None:
            msg = "Transport writer is not connected"
            raise RuntimeError(msg)
        if self._recorder is not None:
            self._recorder.record(
                direction=Direction.OUT,
                connection_generation=self._generation,
                payload=payload,
                message_kind=kind,
            )
        encoded = (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
        self._writer.write(encoded)
        await self._writer.drain()

    # Read a single line with explicit LimitOverrunError draining so oversized frames never crash.
    async def _read_bounded_line(self, reader: asyncio.StreamReader) -> bytes | None:
        try:
            line = await reader.readline()
            if not line:
                return None
            return line
        except ValueError:
            # readline() raises ValueError when a single line exceeds StreamReader limit.
            await self._drain_oversized_line(reader)
            diag: dict[str, object] = {
                "error": "line_exceeded_limit",
                "limit": self._line_limit_bytes,
            }
            self._malformed_lines.append(diag)
            if self._recorder is not None:
                self._recorder.record(
                    direction=Direction.IN,
                    connection_generation=self._generation,
                    payload=diag,
                    message_kind=MessageKind.MALFORMED,
                )
            return b""

    # Consume bytes until the next newline or EOF after an oversized frame error.
    async def _drain_oversized_line(self, reader: asyncio.StreamReader) -> None:
        while True:
            try:
                await reader.readuntil(b"\n")
                return
            except asyncio.IncompleteReadError:
                return
            except asyncio.LimitOverrunError as exc:
                await reader.readexactly(exc.consumed)

    # Background loop decoding inbound JSONL frames and routing by message kind.
    async def _read_stdout(self, gen: int) -> None:
        reader = self._reader
        if reader is None:
            return
        try:
            while True:
                raw_bytes = await self._read_bounded_line(reader)
                if raw_bytes is None:
                    break
                if not raw_bytes:
                    continue
                text = raw_bytes.decode("utf-8", errors="replace").strip()
                if not text:
                    continue
                try:
                    parsed: object = json.loads(text)
                except json.JSONDecodeError as exc:
                    diag: dict[str, object] = {
                        "error": "json_decode_error",
                        "detail": str(exc),
                        "snippet": text[:200],
                    }
                    self._malformed_lines.append(diag)
                    if self._recorder is not None:
                        self._recorder.record(
                            direction=Direction.IN,
                            connection_generation=gen,
                            payload=diag,
                            message_kind=MessageKind.MALFORMED,
                        )
                    continue

                if not isinstance(parsed, dict):
                    diag = {"error": "non_object_json", "type": type(parsed).__name__}
                    self._malformed_lines.append(diag)
                    continue

                payload = {str(k): v for k, v in cast(dict[object, object], parsed).items()}
                kind = classify_message(payload, Direction.IN)
                if self._recorder is not None:
                    self._recorder.record(
                        direction=Direction.IN,
                        connection_generation=gen,
                        payload=payload,
                        message_kind=kind,
                    )

                match kind:
                    case MessageKind.RESPONSE | MessageKind.ERROR:
                        req_id = payload.get("id")
                        if isinstance(req_id, int | str):
                            fut = self._pending.get((gen, req_id))
                            if fut is not None and not fut.done():
                                fut.set_result(payload)
                    case MessageKind.SERVER_REQUEST:
                        await self._server_requests.put(
                            IncomingFrame(connection_generation=gen, kind=kind, payload=payload)
                        )
                    case MessageKind.NOTIFICATION:
                        await self._notifications.put(
                            IncomingFrame(connection_generation=gen, kind=kind, payload=payload)
                        )
                    case MessageKind.REQUEST | MessageKind.MALFORMED:
                        self._malformed_lines.append(payload)
        finally:
            self._eof_event.set()
            self._fail_pending("Inbound stream closed (EOF)")

    # Background loop capturing bounded stderr lines for diagnostics.
    async def _read_stderr(self, stderr: asyncio.StreamReader) -> None:
        while True:
            line = await stderr.readline()
            if not line:
                return
            decoded = line.decode("utf-8", errors="replace").rstrip("\n")
            if len(self._stderr_lines) < 500:
                self._stderr_lines.append(decoded)

    # Reject all outstanding pending futures when the transport closes.
    def _fail_pending(self, reason: str) -> None:
        for fut in list(self._pending.values()):
            if not fut.done():
                fut.set_exception(ConnectionError(reason))
        self._pending.clear()
