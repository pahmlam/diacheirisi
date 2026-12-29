"""Bidirectional JSONL fixture recorder with mandatory redaction."""

from __future__ import annotations

import json
import platform
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import cast

from pydantic import BaseModel, ConfigDict, Field

from tools.spike.redactor import Redactor


class Direction(StrEnum):
    """Message direction relative to the Diacheirisi spike client."""

    IN = "in"
    OUT = "out"


class MessageKind(StrEnum):
    """Classified JSON-RPC 2.0 frame kind."""

    REQUEST = "request"
    RESPONSE = "response"
    ERROR = "error"
    NOTIFICATION = "notification"
    SERVER_REQUEST = "server_request"
    MALFORMED = "malformed"


class FixtureHeader(BaseModel):
    """Metadata header line written as the first line of every .jsonl fixture."""

    model_config = ConfigDict(frozen=True, extra="forbid", populate_by_name=True)

    record_type: str = Field(default="header", alias="recordType")
    schema_version: int = Field(default=1, alias="schemaVersion")
    codex_version: str = Field(alias="codexVersion")
    os_name: str = Field(alias="os")
    schema_fingerprint: str = Field(alias="schemaFingerprint")
    scenario: str
    recorded_at: str = Field(alias="recordedAt")


class FixtureRecord(BaseModel):
    """Single bidirectional JSONL message record inside a fixture file."""

    model_config = ConfigDict(frozen=True, extra="forbid", populate_by_name=True)

    record_type: str = Field(default="message", alias="recordType")
    seq: int
    received_at: str = Field(alias="receivedAt")
    direction: Direction
    connection_generation: int = Field(alias="connectionGeneration")
    message_kind: MessageKind = Field(alias="messageKind")
    message: dict[str, object]


# Return the current UTC timestamp formatted in ISO-8601 with millisecond precision.
def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


# Classify a parsed JSON-RPC object using direction and frame keys.
def classify_message(payload: dict[str, object], direction: Direction) -> MessageKind:
    has_id = "id" in payload
    has_method = isinstance(payload.get("method"), str)
    if has_method and has_id:
        return MessageKind.REQUEST if direction is Direction.OUT else MessageKind.SERVER_REQUEST
    if has_method:
        return MessageKind.NOTIFICATION
    if has_id and "error" in payload:
        return MessageKind.ERROR
    if has_id and "result" in payload:
        return MessageKind.RESPONSE
    return MessageKind.MALFORMED


class BidirectionalRecorder:
    """Append-only redacted JSONL recorder for spike probe sessions."""

    # Initialize a recorder targeting a single scenario fixture path.
    def __init__(
        self,
        output_path: Path,
        *,
        scenario: str,
        codex_version: str,
        schema_fingerprint: str,
        redactor: Redactor,
    ) -> None:
        self._output_path = output_path
        self._scenario = scenario
        self._codex_version = codex_version
        self._schema_fingerprint = schema_fingerprint
        self._redactor = redactor
        self._seq = 0
        self._header_written = False

    # Write the fixture header if not yet emitted.
    def ensure_header(self) -> None:
        if self._header_written:
            return
        self._output_path.parent.mkdir(parents=True, exist_ok=True)
        os_label = f"{platform.system().lower()}-{platform.machine()}"
        header = FixtureHeader(
            codexVersion=self._codex_version,
            os=os_label,
            schemaFingerprint=self._schema_fingerprint,
            scenario=self._scenario,
            recordedAt=utc_now_iso(),
        )
        line = json.dumps(header.model_dump(by_alias=True), ensure_ascii=False)
        self._output_path.write_text(line + "\n", encoding="utf-8")
        self._header_written = True

    # Redact and append a single inbound or outbound JSON-RPC message to the fixture.
    def record(
        self,
        *,
        direction: Direction,
        connection_generation: int,
        payload: dict[str, object],
        message_kind: MessageKind | None = None,
    ) -> FixtureRecord:
        self.ensure_header()
        self._seq += 1
        kind = message_kind if message_kind is not None else classify_message(payload, direction)
        redacted_obj = self._redactor.redact_value(payload)
        if isinstance(redacted_obj, dict):
            redacted_dict = {str(k): v for k, v in cast(dict[object, object], redacted_obj).items()}
        else:
            redacted_dict = {"value": redacted_obj}

        rec = FixtureRecord(
            seq=self._seq,
            receivedAt=utc_now_iso(),
            direction=direction,
            connectionGeneration=connection_generation,
            messageKind=kind,
            message=redacted_dict,
        )
        line = json.dumps(rec.model_dump(by_alias=True), ensure_ascii=False)
        with self._output_path.open("a", encoding="utf-8") as handle:
            handle.write(line + "\n")
        return rec
