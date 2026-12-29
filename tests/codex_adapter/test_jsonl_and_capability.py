"""Tests for bounded JSONL framing, capability matrix, and AC-02/AC-03 fail-closed behavior."""

import asyncio
import json

import pytest

from diacheirisi.codex_adapter.capability import build_runtime_capabilities, require_capability
from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter, FakeScenarioConfig
from diacheirisi.codex_adapter.jsonl import (
    MAX_JSONL_FRAME_BYTES,
    BufferedJsonlReader,
    JsonlFrameKind,
    classify_jsonl_frame,
)
from diacheirisi.codex_adapter.stdio_adapter import StdioCodexAdapter
from diacheirisi.schemas.enums import CapabilityState, RuntimeHostMode
from diacheirisi.schemas.errors import SetupRequiredError, UnsupportedCapabilityError


# Verify BufferedJsonlReader reconstructs frames split across small arbitrary byte chunks.
async def test_buffered_jsonl_reader_handles_chunked_partial_lines() -> None:
    stream = asyncio.StreamReader()
    reader = BufferedJsonlReader(stream)

    payload = (
        b'\n{"id": 1, "result": {"ok": true}}\n'
        b'   \n{"method": "turn/started", "params": {"turnId": "t1"}}'
    )
    for idx in range(0, len(payload), 7):
        stream.feed_data(payload[idx : idx + 7])
    stream.feed_eof()

    first = await reader.read_frame()
    second = await reader.read_frame()
    eof = await reader.read_frame()

    assert first is not None and first.frame == {"id": 1, "result": {"ok": True}}
    assert second is not None and second.frame == {
        "method": "turn/started",
        "params": {"turnId": "t1"},
    }
    assert eof is None


# Verify >4 MiB oversized JSONL lines are drained safely without LimitOverrunError crashes.
async def test_buffered_jsonl_reader_drains_oversized_line_without_crash() -> None:
    stream = asyncio.StreamReader()
    reader = BufferedJsonlReader(stream, max_frame_bytes=MAX_JSONL_FRAME_BYTES)

    before = b'{"method": "ping"}\n'
    oversized = b'{"blob": "' + (b"a" * (MAX_JSONL_FRAME_BYTES + 2048)) + b'"}\n'
    after = b'{"id": 2, "result": {"recovered": true}}\n'

    combined = before + oversized + after
    step = 131_072
    for idx in range(0, len(combined), step):
        stream.feed_data(combined[idx : idx + step])
    stream.feed_eof()

    res_before = await reader.read_frame()
    res_oversized = await reader.read_frame()
    res_after = await reader.read_frame()
    res_eof = await reader.read_frame()

    assert res_before is not None and res_before.frame == {"method": "ping"}
    assert res_oversized is not None and res_oversized.diagnostic is not None
    assert res_oversized.diagnostic.kind == "oversized_line"
    assert res_oversized.diagnostic.byte_length is not None
    assert res_oversized.diagnostic.byte_length > MAX_JSONL_FRAME_BYTES
    assert res_after is not None and res_after.frame == {"id": 2, "result": {"recovered": True}}
    assert res_eof is None


# Verify malformed JSON and non-object JSON frames yield diagnostics and classify_jsonl_frame works.
async def test_buffered_jsonl_reader_reports_malformed_json_and_classifies_frames() -> None:
    stream = asyncio.StreamReader()
    reader = BufferedJsonlReader(stream)
    stream.feed_data(b"{not-valid-json\n[1, 2, 3]\n")
    stream.feed_eof()

    bad_json = await reader.read_frame()
    non_obj = await reader.read_frame()

    assert bad_json is not None and bad_json.diagnostic is not None
    assert bad_json.diagnostic.kind == "json_decode_error"
    assert non_obj is not None and non_obj.diagnostic is not None
    assert non_obj.diagnostic.kind == "non_object_json"

    assert (
        classify_jsonl_frame({"id": 1, "method": "turn/start"}, inbound=False)
        is JsonlFrameKind.REQUEST
    )
    assert (
        classify_jsonl_frame({"id": 1, "method": "exec/requestApproval"}, inbound=True)
        is JsonlFrameKind.SERVER_REQUEST
    )
    assert classify_jsonl_frame({"method": "turn/completed"}, inbound=True) is (
        JsonlFrameKind.NOTIFICATION
    )
    assert classify_jsonl_frame({"id": 1, "result": {}}, inbound=True) is JsonlFrameKind.RESPONSE
    assert classify_jsonl_frame({"id": 1, "error": {"code": -1}}, inbound=True) is (
        JsonlFrameKind.ERROR
    )
    assert classify_jsonl_frame({"foo": "bar"}, inbound=True) is JsonlFrameKind.MALFORMED
    assert json.dumps({"ok": True})


# Verify AC-03 marks schema/version mismatches unsupported without crashing.
async def test_ac03_schema_mismatch_marks_unsupported_without_crash() -> None:
    caps = build_runtime_capabilities(
        runtime_version="0.999.0",
        schema_fingerprint="sha256:mismatch",
        host_mode=RuntimeHostMode.STDIO_CHILD,
    )
    assert caps.entries["protocol.schemaMatch"].state is CapabilityState.UNSUPPORTED
    with pytest.raises(UnsupportedCapabilityError) as exc_info:
        require_capability(caps, "protocol.schemaMatch")
    assert exc_info.value.code == "UNSUPPORTED_CAPABILITY"
    assert exc_info.value.http_status == 503

    adapter = FakeReplayAdapter(
        config=FakeScenarioConfig(
            runtime_version="0.999.0",
            schema_fingerprint="sha256:mismatch",
            unavailable_methods=frozenset({"command/exec"}),
        )
    )
    adapter_caps = await adapter.connect()
    assert adapter_caps.entries["protocol.schemaMatch"].state is CapabilityState.UNSUPPORTED
    health = await adapter.health()
    assert health.healthy is False
    assert health.status == "degraded"
    await adapter.disconnect()


# Verify AC-02 unauthenticated or missing runtime raises SetupRequiredError without fallback.
async def test_ac02_unauthenticated_triggers_setup_required() -> None:
    fake = FakeReplayAdapter(
        config=FakeScenarioConfig(authenticated=False, requires_openai_auth=True)
    )
    with pytest.raises(SetupRequiredError) as fake_exc:
        await fake.connect()
    assert fake_exc.value.code == "SETUP_REQUIRED"
    assert fake_exc.value.http_status == 503

    stdio = StdioCodexAdapter(binary="diacheirisi-nonexistent-codex-bin")
    with pytest.raises(SetupRequiredError) as stdio_exc:
        await stdio.connect()
    assert stdio_exc.value.code == "SETUP_REQUIRED"
    assert stdio_exc.value.http_status == 503
