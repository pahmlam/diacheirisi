"""Tests for StdioCodexAdapter payloads, capability gating, and P0 fixture wire/usage parsing."""

from __future__ import annotations

import json
from pathlib import Path
from typing import cast

import pytest

from diacheirisi.codex_adapter._wire import (
    as_dict,
    parse_account_summary,
    parse_command_result,
    parse_rate_limit_snapshot,
    parse_thread_snapshot,
)
from diacheirisi.codex_adapter.capability import build_runtime_capabilities
from diacheirisi.codex_adapter.jsonl import MAX_JSONL_FRAME_BYTES
from diacheirisi.codex_adapter.protocol import (
    Decision,
    RuntimeRequestRef,
    SandboxedCommandSpec,
    ThreadRef,
    ThreadSpec,
    TurnInput,
)
from diacheirisi.codex_adapter.stdio_adapter import StdioCodexAdapter
from diacheirisi.codex_protocol.fingerprint import load_compat_manifest
from diacheirisi.core.usage import (
    TokenUsageSnapshot,
    apply_usage_snapshot,
    create_turn_usage_state,
    mark_shared_turn_usage,
    mark_turn_finalized,
    seed_baseline_from_attach,
)
from diacheirisi.schemas.domain import RuntimeCapabilities
from diacheirisi.schemas.enums import (
    ApprovalDecisionChoice,
    CapabilityState,
    RuntimeHostMode,
    UsageStatus,
)
from diacheirisi.schemas.errors import UnsupportedCapabilityError

_FIXTURES_DIR = Path(__file__).resolve().parents[2] / "fixtures" / "codex" / "0.179.0"


# Build a StdioCodexAdapter marked connected at generation 1 without spawning a subprocess.
def _make_connected_stdio_adapter(
    capabilities: RuntimeCapabilities,
    *,
    max_frame_bytes: int = MAX_JSONL_FRAME_BYTES,
) -> StdioCodexAdapter:
    adapter = StdioCodexAdapter(max_frame_bytes=max_frame_bytes)
    adapter._transport.connected = True  # pyright: ignore[reportPrivateUsage]
    adapter._transport.generation = 1  # pyright: ignore[reportPrivateUsage]
    adapter._capabilities = capabilities  # pyright: ignore[reportPrivateUsage]
    return adapter


# Load recorded JSON-RPC response results for a given method from a P0 JSONL fixture.
def _load_fixture_responses(fixture_name: str, target_method: str) -> list[dict[str, object]]:
    req_methods: dict[object, str] = {}
    results: list[dict[str, object]] = []
    for line in (_FIXTURES_DIR / fixture_name).read_text(encoding="utf-8").splitlines():
        rec = cast("dict[str, object]", json.loads(line))
        if rec.get("recordType") != "message":
            continue
        msg = as_dict(rec.get("message")) or {}
        kind = rec.get("messageKind")
        if kind == "request":
            method = msg.get("method")
            if isinstance(method, str):
                req_methods[msg.get("id")] = method
        elif kind == "response" and req_methods.get(msg.get("id")) == target_method:
            res = as_dict(msg.get("result"))
            if res is not None:
                results.append(res)
    return results


# Extract a TokenUsageSnapshot from a raw usage dictionary inside a fixture notification.
def _snapshot_from_raw(raw: dict[str, object]) -> TokenUsageSnapshot:
    inp = raw.get("inputTokens")
    out = raw.get("outputTokens")
    cached = raw.get("cachedInputTokens")
    cache_write = raw.get("cacheWriteInputTokens")
    reasoning = raw.get("reasoningOutputTokens")
    total = raw.get("totalTokens")
    assert isinstance(inp, int) and isinstance(out, int)
    return TokenUsageSnapshot(
        input_tokens=inp,
        output_tokens=out,
        cached_input_tokens=cached if isinstance(cached, int) else None,
        cache_write_input_tokens=cache_write if isinstance(cache_write, int) else None,
        reasoning_output_tokens=reasoning if isinstance(reasoning, int) else None,
        runtime_reported_total_tokens=total if isinstance(total, int) else None,
    )


# Load `(turn_id, total_snapshot, last_snapshot)` tuples from `thread/tokenUsage/updated` frames.
def _load_fixture_usage_notifications(
    fixture_name: str,
) -> list[tuple[str, TokenUsageSnapshot, TokenUsageSnapshot]]:
    items: list[tuple[str, TokenUsageSnapshot, TokenUsageSnapshot]] = []
    for line in (_FIXTURES_DIR / fixture_name).read_text(encoding="utf-8").splitlines():
        rec = cast("dict[str, object]", json.loads(line))
        if rec.get("recordType") != "message" or rec.get("messageKind") != "notification":
            continue
        msg = as_dict(rec.get("message")) or {}
        if msg.get("method") != "thread/tokenUsage/updated":
            continue
        params = as_dict(msg.get("params")) or {}
        turn_id = params.get("turnId")
        usage = as_dict(params.get("tokenUsage")) or {}
        total_raw = as_dict(usage.get("total"))
        last_raw = as_dict(usage.get("last"))
        assert isinstance(turn_id, str)
        assert total_raw is not None and last_raw is not None
        items.append((turn_id, _snapshot_from_raw(total_raw), _snapshot_from_raw(last_raw)))
    return items


# Verify StdioCodexAdapter.respond_to_request emits exact method-specific JSON-RPC payloads.
@pytest.mark.parametrize(
    ("method", "choice", "expected_result"),
    [
        (
            "item/commandExecution/requestApproval",
            ApprovalDecisionChoice.ALLOW_ONCE,
            {"decision": "accept"},
        ),
        (
            "item/commandExecution/requestApproval",
            ApprovalDecisionChoice.DENY,
            {"decision": "decline"},
        ),
        (
            "item/fileChange/requestApproval",
            ApprovalDecisionChoice.ALLOW_ONCE,
            {"decision": "accept"},
        ),
        (
            "item/fileChange/requestApproval",
            ApprovalDecisionChoice.DENY,
            {"decision": "decline"},
        ),
        (
            "item/permissions/requestApproval",
            ApprovalDecisionChoice.DENY,
            {"permissions": {}, "scope": "turn"},
        ),
        (
            "execCommandApproval",
            ApprovalDecisionChoice.ALLOW_ONCE,
            {"decision": "approved"},
        ),
        (
            "execCommandApproval",
            ApprovalDecisionChoice.DENY,
            {"decision": "abort"},
        ),
        (
            "applyPatchApproval",
            ApprovalDecisionChoice.ALLOW_ONCE,
            {"decision": "approved"},
        ),
        (
            "applyPatchApproval",
            ApprovalDecisionChoice.DENY,
            {"decision": "abort"},
        ),
    ],
)
async def test_stdio_respond_to_request_emits_method_specific_payloads(
    monkeypatch: pytest.MonkeyPatch,
    method: str,
    choice: ApprovalDecisionChoice,
    expected_result: dict[str, object],
) -> None:
    manifest = load_compat_manifest()
    caps = build_runtime_capabilities(
        runtime_version=manifest.codex.pinned_version,
        schema_fingerprint=manifest.codex.schema_fingerprint,
        host_mode=RuntimeHostMode.STDIO_CHILD,
        manifest=manifest,
    )
    adapter = _make_connected_stdio_adapter(caps)
    written: list[dict[str, object]] = []

    # Capture JSON payloads written by StdioJsonRpcTransport without spawning a child process.
    async def _capture_write(payload: dict[str, object]) -> None:
        written.append(payload)

    transport = adapter._transport  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(transport, "write_json", _capture_write)
    transport.raw_server_req_ids["apr_1"] = 42

    req_ref = RuntimeRequestRef(
        connection_generation=1,
        native_request_id="42",
        occurrence_id="apr_1",
        thread_id="thr_1",
        turn_id="trn_1",
        method=method,
    )
    receipt = await adapter.respond_to_request(req_ref, Decision(choice=choice))
    assert receipt.accepted is True
    assert written == [{"id": 42, "result": expected_result}]


# Verify unsupported approval methods and permission allow-once fail closed with 503 error.
@pytest.mark.parametrize(
    ("method", "choice"),
    [
        ("item/permissions/requestApproval", ApprovalDecisionChoice.ALLOW_ONCE),
        ("item/tool/requestUserInput", ApprovalDecisionChoice.ALLOW_ONCE),
        ("item/tool/requestUserInput", ApprovalDecisionChoice.DENY),
        ("item/unknownFuture/requestApproval", ApprovalDecisionChoice.ALLOW_ONCE),
        ("item/unknownFuture/requestApproval", ApprovalDecisionChoice.DENY),
    ],
)
async def test_stdio_respond_to_request_rejects_unsupported_choices(
    monkeypatch: pytest.MonkeyPatch,
    method: str,
    choice: ApprovalDecisionChoice,
) -> None:
    manifest = load_compat_manifest()
    caps = build_runtime_capabilities(
        runtime_version=manifest.codex.pinned_version,
        schema_fingerprint=manifest.codex.schema_fingerprint,
        host_mode=RuntimeHostMode.STDIO_CHILD,
        manifest=manifest,
    )
    adapter = _make_connected_stdio_adapter(caps)
    written: list[dict[str, object]] = []

    # Fail if any payload is written when an unsupported approval method/choice is rejected.
    async def _capture_write(payload: dict[str, object]) -> None:
        written.append(payload)

    transport = adapter._transport  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(transport, "write_json", _capture_write)

    req_ref = RuntimeRequestRef(
        connection_generation=1,
        native_request_id="99",
        occurrence_id="apr_unsup",
        thread_id="thr_1",
        turn_id="trn_1",
        method=method,
    )
    with pytest.raises(UnsupportedCapabilityError) as exc_info:
        await adapter.respond_to_request(req_ref, Decision(choice=choice))
    assert exc_info.value.code == "UNSUPPORTED_CAPABILITY"
    assert exc_info.value.http_status == 503
    assert written == []


# Verify mismatched schema marks methods UNKNOWN/UNSUPPORTED and blocks StdioCodexAdapter calls.
async def test_capability_mismatch_and_stdio_schema_gate() -> None:
    caps = build_runtime_capabilities(
        runtime_version="0.999.0",
        schema_fingerprint="sha256:mismatch",
        host_mode=RuntimeHostMode.STDIO_CHILD,
        available_methods={"initialize", "thread/start", "turn/start"},
    )
    assert caps.entries["protocol.schemaMatch"].state is CapabilityState.UNSUPPORTED
    assert caps.entries["initialize"].state is CapabilityState.UNKNOWN
    assert caps.entries["thread/start"].state is CapabilityState.UNKNOWN
    assert caps.entries["turn/start"].state is CapabilityState.UNKNOWN
    assert caps.entries["command/exec"].state is CapabilityState.UNSUPPORTED
    assert caps.entries["thread/resume"].state is CapabilityState.UNSUPPORTED
    assert caps.entries["thread/tokenUsage/updated"].state is CapabilityState.UNSUPPORTED

    adapter = _make_connected_stdio_adapter(caps)
    thread_ref = ThreadRef(
        runtime_identity="codex-stdio:codex",
        account_scope="acct_test",
        thread_id="thr_1",
        connection_generation=1,
    )

    with pytest.raises(UnsupportedCapabilityError):
        await adapter.start_thread(ThreadSpec(cwd="/tmp/repo"))
    with pytest.raises(UnsupportedCapabilityError):
        await adapter.start_turn(thread_ref, TurnInput(text="hello"))
    with pytest.raises(UnsupportedCapabilityError):
        await adapter.exec_command(SandboxedCommandSpec(command=("echo", "hi"), cwd="/tmp/repo"))


# Verify resume_thread sends approvalsReviewer='user' and max_frame_bytes floors to 4 MiB.
async def test_stdio_resume_thread_approvals_reviewer_and_frame_floor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest = load_compat_manifest()
    caps = build_runtime_capabilities(
        runtime_version=manifest.codex.pinned_version,
        schema_fingerprint=manifest.codex.schema_fingerprint,
        host_mode=RuntimeHostMode.STDIO_CHILD,
        manifest=manifest,
        os_name="linux",
    )
    adapter = _make_connected_stdio_adapter(caps, max_frame_bytes=1_048_576)
    transport = adapter._transport  # pyright: ignore[reportPrivateUsage]
    assert transport._max_frame_bytes == MAX_JSONL_FRAME_BYTES  # pyright: ignore[reportPrivateUsage]

    larger_adapter = StdioCodexAdapter(max_frame_bytes=8_388_608)
    assert (
        larger_adapter._transport._max_frame_bytes  # pyright: ignore[reportPrivateUsage]
        == 8_388_608
    )

    rpc_calls: list[tuple[str, dict[str, object] | None]] = []

    # Record outbound RPC method/params and return a valid recorded thread/resume payload.
    async def _fake_rpc(
        method: str,
        params: dict[str, object] | None,
        *,
        timeout_seconds: float | None = None,
    ) -> object:
        _ = timeout_seconds
        rpc_calls.append((method, params))
        return _load_fixture_responses("resume.jsonl", "thread/resume")[0]

    monkeypatch.setattr(transport, "rpc", _fake_rpc)

    ref = ThreadRef(
        runtime_identity="codex-stdio:codex",
        account_scope="acct_test",
        thread_id="01a29bb8-e5a0-7603-9d57-91aefb54d157",
        connection_generation=1,
    )
    snap = await adapter.resume_thread(ref)
    assert rpc_calls == [
        (
            "thread/resume",
            {
                "threadId": "01a29bb8-e5a0-7603-9d57-91aefb54d157",
                "approvalsReviewer": "user",
            },
        )
    ]
    assert snap.status == "idle"
    assert len(snap.turns) == 3


# Verify _wire.py parsers decode real recorded responses from fixtures/codex/0.179.0/*.jsonl.
def test_wire_parsers_decode_recorded_p0_fixture_responses() -> None:
    acc_raw = _load_fixture_responses("handshake.jsonl", "account/read")[0]
    account = parse_account_summary(acc_raw)
    assert account.authenticated is True
    assert account.auth_type == "chatgpt"
    assert account.plan_type == "team"
    assert account.requires_openai_auth is True
    assert account.account_scope is not None and account.account_scope.startswith("acct_")

    limits_raw = _load_fixture_responses("rate-limits.jsonl", "account/rateLimits/read")[0]
    limits = parse_rate_limit_snapshot(limits_raw)
    assert limits is not None
    assert limits.limit_id == "codex"
    assert limits.ordinary_usage_allowed is True
    assert limits.plan_type == "team"
    assert limits.primary is not None and limits.primary.used_percent == 4
    assert limits.secondary is not None and limits.secondary.used_percent == 7

    ref = ThreadRef(
        runtime_identity="codex-stdio:codex",
        account_scope=account.account_scope,
        thread_id="01a29bb8-e5a0-7603-9d57-91aefb54d157",
        connection_generation=1,
    )
    read_raw = _load_fixture_responses("read-history.jsonl", "thread/read")[0]
    read_snap = parse_thread_snapshot(read_raw, ref)
    assert read_snap.status == "notLoaded"
    assert len(read_snap.turns) == 3
    assert all(turn.status == "completed" for turn in read_snap.turns)

    resume_raw = _load_fixture_responses("resume.jsonl", "thread/resume")[0]
    resume_snap = parse_thread_snapshot(resume_raw, ref)
    assert resume_snap.status == "idle"
    assert len(resume_snap.turns) == 3

    exec_results = [
        parse_command_result(raw)
        for raw in _load_fixture_responses("command-exec.jsonl", "command/exec")
    ]
    assert [res.exit_code for res in exec_results] == [0, 1, 0, 1, 0, 1, 7, 124]
    assert exec_results[-1].timed_out is True
    assert exec_results[2].stdout == "WRITTEN_AND_CLEANED\n"


# Verify recorded usage notifications drive core/usage.py baselineTotal without double-counting.
def test_fixture_usage_notifications_seed_baseline_and_avoid_double_counting() -> None:
    # 1. multi-turn.jsonl: 3 turns with multiple updates in turn 2; sum of deltas == final total.
    multi = _load_fixture_usage_notifications("multi-turn.jsonl")
    assert len(multi) == 4
    baseline = TokenUsageSnapshot.zero()
    turn_totals: list[tuple[int, int, int]] = []
    grouped: dict[str, list[TokenUsageSnapshot]] = {}
    for turn_id, total_snap, _ in multi:
        grouped.setdefault(turn_id, []).append(total_snap)

    for idx, (turn_id, snapshots) in enumerate(grouped.items(), start=1):
        state = create_turn_usage_state(
            record_id=f"u_m_{idx}",
            account_namespace="acct_fix",
            thread_id="thr_multi",
            turn_id=turn_id,
            counter_epoch=0,
            baseline_total=baseline,
        )
        for step_idx, snap in enumerate(snapshots, start=1):
            res = apply_usage_snapshot(
                state,
                sample_id=f"smp_m_{idx}_{step_idx}",
                observed_at_ms=(idx * 1000) + step_idx,
                total_snapshot=snap,
                snapshot_turn_id=turn_id,
            )
            state = res.state
        final_state = mark_turn_finalized(state)
        assert final_state.status is UsageStatus.FINAL
        assert final_state.latest_total is not None
        final_res = apply_usage_snapshot(
            state,
            sample_id=f"smp_m_{idx}_last_dup",
            observed_at_ms=(idx * 1000) + 99,
            total_snapshot=snapshots[-1],
            snapshot_turn_id=turn_id,
        )
        assert final_res.is_duplicate is True
        assert final_res.breakdown.input_tokens is not None
        assert final_res.breakdown.output_tokens is not None
        assert final_res.breakdown.total_tokens is not None
        turn_totals.append(
            (
                final_res.breakdown.input_tokens,
                final_res.breakdown.output_tokens,
                final_res.breakdown.total_tokens,
            )
        )
        baseline = final_state.latest_total

    # Turn 2 received two `last` updates (13202+13315=26517 in, 41+6=47 out).
    assert turn_totals[1] == (26517, 47, 26564)
    assert sum(t[0] for t in turn_totals) == multi[-1][1].input_tokens
    assert sum(t[1] for t in turn_totals) == multi[-1][1].output_tokens
    assert sum(t[2] for t in turn_totals) == multi[-1][1].input_tokens + multi[-1][1].output_tokens

    # 2. resume.jsonl and fork.jsonl: first event seeds baselineTotal; new turn uses delta only.
    for fixture_name, hist_turn_id in (
        ("resume.jsonl", "01a29bb9-10f3-7d52-8f4d-3d8c5880046f"),
        ("fork.jsonl", "01a29bb9-2762-7e31-b45e-1daa7d0a7c99"),
    ):
        notifs = _load_fixture_usage_notifications(fixture_name)
        assert len(notifs) == 2
        attach_tid, attach_total, _ = notifs[0]
        new_tid, new_total, new_last = notifs[1]
        seeded_base, valid, reason = seed_baseline_from_attach(
            attach_total,
            snapshot_turn_id=attach_tid,
            expected_historical_turn_id=hist_turn_id,
        )
        assert valid is True and reason is None
        new_state = create_turn_usage_state(
            record_id=f"u_{fixture_name}",
            account_namespace="acct_fix",
            thread_id=f"thr_{fixture_name}",
            turn_id=new_tid,
            counter_epoch=1,
            baseline_total=seeded_base,
        )
        # Historical attach snapshot must not apply to the new turn.
        ignored = apply_usage_snapshot(
            new_state,
            sample_id="smp_attach_ignored",
            observed_at_ms=100,
            total_snapshot=attach_total,
            snapshot_turn_id=attach_tid,
        )
        assert ignored.is_valid_sample is False
        applied = apply_usage_snapshot(
            new_state,
            sample_id="smp_new_turn",
            observed_at_ms=200,
            total_snapshot=new_total,
            snapshot_turn_id=new_tid,
            is_final_boundary=True,
        )
        assert applied.breakdown.input_tokens == new_last.input_tokens
        assert applied.breakdown.output_tokens == new_last.output_tokens
        assert applied.breakdown.total_tokens == new_last.runtime_reported_total_tokens

    # 3. steer.jsonl and approval-exec-allow-once.jsonl: multiple updates on one turn never double.
    for fixture_name, shared in (
        ("steer.jsonl", True),
        ("approval-exec-allow-once.jsonl", False),
    ):
        notifs = _load_fixture_usage_notifications(fixture_name)
        turn_ids = {tid for tid, _, _ in notifs}
        assert len(turn_ids) == 1
        tid = next(iter(turn_ids))
        state = create_turn_usage_state(
            record_id=f"u_{fixture_name}",
            account_namespace="acct_fix",
            thread_id=f"thr_{fixture_name}",
            turn_id=tid,
            counter_epoch=0,
            baseline_total=TokenUsageSnapshot.zero(),
        )
        if shared:
            state = mark_shared_turn_usage(state)
        last_res = None
        for idx, (_, total_snap, _) in enumerate(notifs, start=1):
            last_res = apply_usage_snapshot(
                state,
                sample_id=f"smp_{fixture_name}_{idx}",
                observed_at_ms=idx * 1000,
                total_snapshot=total_snap,
                snapshot_turn_id=tid,
                is_final_boundary=(idx == len(notifs)),
            )
            state = last_res.state
        assert last_res is not None
        assert last_res.state.shared_turn_usage is shared
        assert last_res.state.status is UsageStatus.FINAL
        assert last_res.breakdown.input_tokens == notifs[-1][1].input_tokens
        assert last_res.breakdown.output_tokens == notifs[-1][1].output_tokens
        assert last_res.breakdown.input_tokens == sum(n[2].input_tokens for n in notifs)
        assert last_res.breakdown.output_tokens == sum(n[2].output_tokens for n in notifs)
