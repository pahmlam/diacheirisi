"""Bounded async JSONL reader handling chunking, oversized frames, malformed JSON, and EOF."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from enum import StrEnum
from typing import Literal, cast

# Spec FR-RT-03.6: enforce explicit >= 4 MiB line limit without LimitOverrunError crashes.
MAX_JSONL_FRAME_BYTES = 4 * 1024 * 1024
_READ_CHUNK_BYTES = 65_536


class JsonlFrameKind(StrEnum):
    """Classified JSON-RPC 2.0 frame kind."""

    REQUEST = "request"
    RESPONSE = "response"
    ERROR = "error"
    NOTIFICATION = "notification"
    SERVER_REQUEST = "server_request"
    MALFORMED = "malformed"


@dataclass(frozen=True)
class JsonlDiagnostic:
    """Diagnostic metadata emitted when an inbound JSONL frame is oversized or malformed."""

    kind: Literal["oversized_line", "json_decode_error", "non_object_json"]
    detail: str
    byte_length: int | None = None


@dataclass(frozen=True)
class JsonlReadResult:
    """Result of reading one JSONL line from an async stream."""

    frame: dict[str, object] | None = None
    diagnostic: JsonlDiagnostic | None = None


# Classify a parsed JSON-RPC dictionary based on direction and presence of id/method/error.
def classify_jsonl_frame(payload: dict[str, object], *, inbound: bool) -> JsonlFrameKind:
    has_id = "id" in payload
    has_method = isinstance(payload.get("method"), str)
    if has_method and has_id:
        return JsonlFrameKind.SERVER_REQUEST if inbound else JsonlFrameKind.REQUEST
    if has_method:
        return JsonlFrameKind.NOTIFICATION
    if has_id and "error" in payload:
        return JsonlFrameKind.ERROR
    if has_id and "result" in payload:
        return JsonlFrameKind.RESPONSE
    return JsonlFrameKind.MALFORMED


class BufferedJsonlReader:
    """Chunk-safe, bounded-memory async JSONL reader over an asyncio StreamReader."""

    # Initialize reader with an explicit >= 4 MiB per-frame limit.
    def __init__(
        self,
        reader: asyncio.StreamReader,
        *,
        max_frame_bytes: int = MAX_JSONL_FRAME_BYTES,
    ) -> None:
        if max_frame_bytes < MAX_JSONL_FRAME_BYTES:
            msg = f"max_frame_bytes must be >= {MAX_JSONL_FRAME_BYTES}"
            raise ValueError(msg)
        self._reader = reader
        self._max_frame_bytes = max_frame_bytes
        self._buffer = bytearray()
        self._eof = False

    # Read and decode the next non-empty JSONL line, or return None on clean EOF.
    async def read_frame(self) -> JsonlReadResult | None:
        while True:
            line_bytes, oversized_len = await self._read_bounded_line()
            if oversized_len is not None:
                return JsonlReadResult(
                    diagnostic=JsonlDiagnostic(
                        kind="oversized_line",
                        detail=f"JSONL frame exceeded {self._max_frame_bytes} byte limit",
                        byte_length=oversized_len,
                    )
                )
            if line_bytes is None:
                return None

            text = line_bytes.decode("utf-8", errors="replace").strip()
            if not text:
                continue

            try:
                parsed: object = json.loads(text)
            except json.JSONDecodeError as exc:
                return JsonlReadResult(
                    diagnostic=JsonlDiagnostic(
                        kind="json_decode_error",
                        detail=str(exc),
                        byte_length=len(line_bytes),
                    )
                )

            if not isinstance(parsed, dict):
                return JsonlReadResult(
                    diagnostic=JsonlDiagnostic(
                        kind="non_object_json",
                        detail=f"Expected JSON object, got {type(parsed).__name__}",
                        byte_length=len(line_bytes),
                    )
                )

            mapping = cast("dict[object, object]", parsed)
            return JsonlReadResult(frame={str(k): v for k, v in mapping.items()})

    # Read one newline-delimited line via fixed chunks, draining oversized lines safely.
    async def _read_bounded_line(self) -> tuple[bytes | None, int | None]:
        while True:
            nl_idx = self._buffer.find(b"\n")
            if nl_idx != -1:
                if nl_idx > self._max_frame_bytes:
                    del self._buffer[: nl_idx + 1]
                    return None, nl_idx
                line = bytes(self._buffer[:nl_idx])
                del self._buffer[: nl_idx + 1]
                return line, None

            if len(self._buffer) > self._max_frame_bytes:
                drained_bytes = await self._drain_until_newline()
                return None, drained_bytes

            if self._eof:
                if not self._buffer:
                    return None, None
                trailing = bytes(self._buffer)
                self._buffer.clear()
                return trailing, None

            chunk = await self._reader.read(_READ_CHUNK_BYTES)
            if not chunk:
                self._eof = True
                continue
            self._buffer.extend(chunk)

    # Discard bytes belonging to an already-oversized line until newline or EOF.
    async def _drain_until_newline(self) -> int:
        discarded = len(self._buffer)
        self._buffer.clear()
        while True:
            chunk = await self._reader.read(_READ_CHUNK_BYTES)
            if not chunk:
                self._eof = True
                return discarded
            nl_idx = chunk.find(b"\n")
            if nl_idx != -1:
                discarded += nl_idx
                self._buffer.extend(chunk[nl_idx + 1 :])
                return discarded
            discarded += len(chunk)
