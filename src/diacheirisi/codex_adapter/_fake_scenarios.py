"""Scenario configuration, turn scripts, and fixture loader for FakeReplayAdapter."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, assert_never

from pydantic import BaseModel

from diacheirisi.codex_adapter._wire import (
    as_dict,
    build_notification_event,
    build_server_request_event,
)
from diacheirisi.codex_adapter.protocol import (
    AccountSummary,
    CommandResult,
    RateLimitSnapshot,
    RateLimitWindow,
    RuntimeEvent,
    RuntimeHealth,
    SandboxedCommandSpec,
    ThreadRef,
    ThreadSpec,
    TurnInput,
    TurnSummary,
)
from diacheirisi.codex_adapter.redactor import AdapterRedactor
from diacheirisi.codex_protocol.fingerprint import load_compat_manifest
from diacheirisi.schemas.domain import RuntimeCapabilities
from diacheirisi.schemas.enums import ApprovalDecisionChoice, CapabilityState, RuntimeHostMode
from diacheirisi.schemas.ids import new_ulid


@dataclass(frozen=True)
class FakeUsageStep:
    """Single cumulative token usage step emitted during a simulated turn."""

    input_tokens: int
    cached_input_tokens: int
    output_tokens: int
    reasoning_output_tokens: int = 0
    cache_write_input_tokens: int = 0


@dataclass(frozen=True)
class FakeTurnScript:
    """Programmable scenario script for a simulated turn in FakeReplayAdapter."""

    usage_steps: tuple[FakeUsageStep, ...] = (
        FakeUsageStep(input_tokens=12_376, cached_input_tokens=9_856, output_tokens=5),
    )
    agent_text: str = "OK"
    approval_required: bool = False
    approval_method: str = "item/commandExecution/requestApproval"
    approval_command: str = "python3 -m unittest -q"
    approval_cwd: str | None = None
    wait_before_complete_seconds: float = 0.0
    final_status: Literal["completed", "failed", "interrupted"] = "completed"
    fixture_path: Path | None = None
    structured_output: Mapping[str, object] | BaseModel | str | None = None
    stderr_text: str = ""
    subagent_items: tuple[dict[str, object], ...] = ()


# Return the pinned Codex version from compat.json for FakeScenarioConfig defaults.
def _default_runtime_version() -> str:
    return load_compat_manifest().codex.pinned_version


@dataclass(frozen=True)
class FakeScenarioConfig:
    """Configuration controlling FakeReplayAdapter behavior across connect/RPC calls."""

    runtime_version: str = field(default_factory=_default_runtime_version)
    schema_fingerprint: str | None = None
    authenticated: bool = True
    requires_openai_auth: bool = True
    account_scope: str = "acct_fake_01"
    plan_type: str = "team"
    unavailable_methods: frozenset[str] = frozenset()
    timeout_methods: frozenset[str] = frozenset()
    rate_limit_used_percent: int = 4
    disable_native_delegation: bool = True
    exec_handler: (
        Callable[[SandboxedCommandSpec], CommandResult | Awaitable[CommandResult]] | None
    ) = None
    script_resolver: Callable[[ThreadSpec | None, TurnInput], FakeTurnScript | None] | None = None
    default_script: FakeTurnScript | None = None
    default_planner_script: FakeTurnScript | None = None
    default_review_script: FakeTurnScript | None = None
    default_supervisor_script: FakeTurnScript | None = None
    host_mode: RuntimeHostMode = RuntimeHostMode.STDIO_CHILD
    allow_observed_sessions: bool = False
    os_notifications_enabled: bool = False


@dataclass
class FakeThreadState:
    """Mutable internal thread record tracked by FakeReplayAdapter."""

    ref: ThreadRef
    cwd: str
    spec: ThreadSpec | None = None
    status: str = "idle"
    turns: list[TurnSummary] = field(default_factory=list[TurnSummary])
    cumulative_input: int = 0
    cumulative_cached: int = 0
    cumulative_output: int = 0
    cumulative_reasoning: int = 0
    cumulative_cache_write: int = 0


# Select the FakeTurnScript for a turn using supervisor, planner, review, keyed, or FIFO rules.
def resolve_turn_script(
    *,
    state: FakeThreadState,
    turn_input: TurnInput,
    planner_scripts: list[FakeTurnScript],
    review_scripts: list[FakeTurnScript],
    supervisor_scripts: list[FakeTurnScript] | None = None,
    keyed_scripts: dict[str, list[FakeTurnScript]],
    fifo_scripts: list[FakeTurnScript],
    script_resolver: Callable[[ThreadSpec | None, TurnInput], FakeTurnScript | None] | None,
    default_script: FakeTurnScript | None,
    default_planner_script: FakeTurnScript | None,
    default_review_script: FakeTurnScript | None,
    default_supervisor_script: FakeTurnScript | None = None,
) -> FakeTurnScript:
    schema = turn_input.output_schema
    schema_title = schema.get("title") if schema is not None else None
    schema_role = schema.get("role") if schema is not None else None
    is_planner = schema is not None and schema_title == "PlannerProposalSchema"
    is_supervisor = schema is not None and (
        schema_title == "SupervisorProposalSchema" or schema_role == "supervisor"
    )
    is_review = schema is not None and not is_planner and not is_supervisor

    if is_supervisor and supervisor_scripts:
        return supervisor_scripts.pop(0)
    if is_planner and planner_scripts:
        return planner_scripts.pop(0)
    if is_review and review_scripts:
        return review_scripts.pop(0)

    for match_key, queue in keyed_scripts.items():
        if not queue:
            continue
        if state.ref.thread_id == match_key or match_key in turn_input.text:
            return queue.pop(0)
        # Only match cwd on worker turns so repo-root keys cannot hijack planner/review/supervisor.
        if turn_input.output_schema is None and (
            match_key in state.cwd or (turn_input.cwd is not None and match_key in turn_input.cwd)
        ):
            return queue.pop(0)

    if script_resolver is not None:
        resolved = script_resolver(state.spec, turn_input)
        if resolved is not None:
            return resolved

    if is_supervisor and default_supervisor_script is not None:
        return default_supervisor_script
    if is_planner and default_planner_script is not None:
        return default_planner_script
    if is_review and default_review_script is not None:
        return default_review_script

    if fifo_scripts:
        return fifo_scripts.pop(0)

    return default_script if default_script is not None else FakeTurnScript()


# Load inbound JSON-RPC notification and server-request frames from a redacted .jsonl fixture.
def load_fixture_inbound_frames(fixture_path: Path) -> list[dict[str, object]]:
    frames: list[dict[str, object]] = []
    for raw_line in fixture_path.read_text(encoding="utf-8").splitlines():
        if not raw_line.strip():
            continue
        parsed: object = json.loads(raw_line)
        rec = as_dict(parsed)
        if rec is None or rec.get("recordType") != "message":
            continue
        if rec.get("direction") != "in":
            continue
        kind = rec.get("messageKind")
        if kind not in ("notification", "server_request"):
            continue
        msg = as_dict(rec.get("message"))
        if msg is not None:
            frames.append(msg)
    return frames


# Decode a .jsonl fixture's inbound frames into RuntimeEvent objects.
def decode_fixture_events(
    fixture_path: Path,
    *,
    connection_generation: int,
    redactor: AdapterRedactor,
) -> list[RuntimeEvent]:
    events: list[RuntimeEvent] = []
    for frame in load_fixture_inbound_frames(fixture_path):
        if "id" in frame and isinstance(frame.get("method"), str):
            _, event, _ = build_server_request_event(
                frame,
                connection_generation=connection_generation,
                redactor=redactor,
            )
        else:
            event = build_notification_event(
                frame,
                connection_generation=connection_generation,
                redactor=redactor,
            )
        events.append(event)
    return events


# Build a `thread/tokenUsage/updated` notification payload from FakeThreadState.
def build_usage_notification_params(
    state: FakeThreadState,
    turn_id: str,
    *,
    last_step: FakeUsageStep | None = None,
) -> dict[str, object]:
    total_sum = state.cumulative_input + state.cumulative_output
    total_dict: dict[str, object] = {
        "inputTokens": state.cumulative_input,
        "cachedInputTokens": state.cumulative_cached,
        "cacheWriteInputTokens": state.cumulative_cache_write,
        "outputTokens": state.cumulative_output,
        "reasoningOutputTokens": state.cumulative_reasoning,
        "totalTokens": total_sum,
    }
    if last_step is not None:
        last_dict: dict[str, object] = {
            "inputTokens": last_step.input_tokens,
            "cachedInputTokens": last_step.cached_input_tokens,
            "cacheWriteInputTokens": last_step.cache_write_input_tokens,
            "outputTokens": last_step.output_tokens,
            "reasoningOutputTokens": last_step.reasoning_output_tokens,
            "totalTokens": last_step.input_tokens + last_step.output_tokens,
        }
    else:
        last_dict = dict(total_dict)

    return {
        "threadId": state.ref.thread_id,
        "turnId": turn_id,
        "tokenUsage": {
            "total": total_dict,
            "last": last_dict,
            "modelContextWindow": 258_400,
        },
    }


# Execute a FakeTurnScript emitting lifecycle, approval, and cumulative usage events.
async def execute_fake_turn_script(
    state: FakeThreadState,
    turn_id: str,
    script: FakeTurnScript,
    *,
    generation: int,
    emit_notif: Callable[[str, dict[str, object]], None],
    await_approval: Callable[
        [FakeThreadState, str, FakeTurnScript], Awaitable[ApprovalDecisionChoice]
    ],
    replay_fixture: Callable[[Path], Awaitable[int]],
    finish_turn: Callable[
        [FakeThreadState, str, Literal["completed", "failed", "interrupted"]], None
    ],
) -> None:
    if script.fixture_path is not None:
        await replay_fixture(script.fixture_path)
        finish_turn(state, turn_id, script.final_status)
        return

    tid = state.ref.thread_id
    emit_notif("turn/started", {"threadId": tid, "turn": {"id": turn_id, "status": "inProgress"}})
    item_id = new_ulid("itm")
    emit_notif(
        "item/started",
        {"threadId": tid, "turnId": turn_id, "item": {"id": item_id, "type": "userMessage"}},
    )
    emit_notif(
        "item/completed",
        {"threadId": tid, "turnId": turn_id, "item": {"id": item_id, "type": "userMessage"}},
    )

    if script.approval_required:
        decision = await await_approval(state, turn_id, script)
        match decision:
            case ApprovalDecisionChoice.ALLOW_ONCE:
                pass
            case ApprovalDecisionChoice.DENY:
                pass
            case _:
                assert_never(decision)

    if script.wait_before_complete_seconds > 0:
        await asyncio.sleep(script.wait_before_complete_seconds)

    if script.stderr_text:
        emit_notif(
            "item/commandExecution/outputDelta",
            {
                "threadId": tid,
                "turnId": turn_id,
                "itemId": new_ulid("itm"),
                "stream": "stderr",
                "delta": script.stderr_text,
            },
        )

    for raw_sub_item in script.subagent_items:
        sub_item = dict(raw_sub_item)
        if not isinstance(sub_item.get("id"), str) or not sub_item.get("id"):
            sub_item["id"] = new_ulid("itm")
        emit_notif(
            "item/started",
            {"threadId": tid, "turnId": turn_id, "item": dict(sub_item)},
        )
        emit_notif(
            "item/completed",
            {"threadId": tid, "turnId": turn_id, "item": sub_item},
        )

    if script.structured_output is None:
        agent_text = script.agent_text
    elif isinstance(script.structured_output, str):
        agent_text = script.structured_output
    elif isinstance(script.structured_output, BaseModel):
        agent_text = script.structured_output.model_dump_json(by_alias=True)
    else:
        agent_text = json.dumps(dict(script.structured_output), ensure_ascii=False)

    msg_id = new_ulid("itm")
    emit_notif(
        "item/agentMessage/delta",
        {"threadId": tid, "turnId": turn_id, "itemId": msg_id, "delta": agent_text},
    )
    emit_notif(
        "item/completed",
        {
            "threadId": tid,
            "turnId": turn_id,
            "item": {"id": msg_id, "type": "agentMessage", "text": agent_text},
        },
    )

    for step in script.usage_steps:
        state.cumulative_input += step.input_tokens
        state.cumulative_cached += step.cached_input_tokens
        state.cumulative_output += step.output_tokens
        state.cumulative_reasoning += step.reasoning_output_tokens
        state.cumulative_cache_write += step.cache_write_input_tokens
        emit_notif(
            "thread/tokenUsage/updated",
            build_usage_notification_params(state, turn_id, last_step=step),
        )

    _ = generation
    finish_turn(state, turn_id, script.final_status)


# Build a simulated approval server request event and tracking reference.
def build_fake_approval_event(
    state: FakeThreadState,
    turn_id: str,
    script: FakeTurnScript,
    *,
    seq: int,
    generation: int,
    redactor: AdapterRedactor,
) -> tuple[str, RuntimeEvent]:
    payload: dict[str, object] = {
        "id": seq,
        "method": script.approval_method,
        "params": {
            "threadId": state.ref.thread_id,
            "turnId": turn_id,
            "itemId": new_ulid("itm"),
            "command": script.approval_command,
            "cwd": script.approval_cwd or state.cwd,
            "availableDecisions": ["accept", "decline"],
        },
    }
    req_ref, event, _ = build_server_request_event(
        payload,
        connection_generation=generation,
        redactor=redactor,
    )
    return req_ref.occurrence_id, event


# Mark all active turns on disconnected threads as interrupted and notLoaded.
def mark_disconnected_threads(
    threads: dict[str, FakeThreadState],
    active_turns: dict[str, str],
) -> None:
    for tid, turn_id in list(active_turns.items()):
        thread = threads.get(tid)
        if thread is None:
            continue
        thread.status = "notLoaded"
        for idx, turn in enumerate(thread.turns):
            if turn.turn_id == turn_id and turn.status == "inProgress":
                thread.turns[idx] = TurnSummary(
                    turn_id=turn.turn_id,
                    status="interrupted",
                    items=turn.items,
                )
    active_turns.clear()


# Build a RuntimeHealth snapshot for FakeReplayAdapter.
def build_fake_health(
    *,
    connected: bool,
    capabilities: RuntimeCapabilities | None,
    config: FakeScenarioConfig,
    generation: int,
) -> RuntimeHealth:
    if not connected or capabilities is None:
        return RuntimeHealth(
            healthy=False,
            host_mode=config.host_mode,
            status="disconnected",
            binary_version=config.runtime_version,
            connection_generation=generation,
            reason="Disconnected",
        )
    schema_entry = capabilities.entries.get("protocol.schemaMatch")
    degraded = schema_entry is not None and schema_entry.state != CapabilityState.SUPPORTED
    return RuntimeHealth(
        healthy=not degraded,
        host_mode=config.host_mode,
        status="degraded" if degraded else "healthy",
        binary_version=capabilities.runtime_version,
        connection_generation=generation,
        reason=schema_entry.reason if degraded and schema_entry is not None else None,
    )


# Build an AccountSummary and RateLimitSnapshot for FakeReplayAdapter.
def build_fake_account_and_limits(
    config: FakeScenarioConfig,
) -> tuple[AccountSummary, RateLimitSnapshot]:
    account = AccountSummary(
        authenticated=config.authenticated,
        auth_type="chatgpt" if config.authenticated else "unknown",
        account_scope=config.account_scope if config.authenticated else None,
        plan_type=config.plan_type if config.authenticated else None,
        requires_openai_auth=config.requires_openai_auth,
    )
    limits = RateLimitSnapshot(
        limit_id="codex",
        ordinary_usage_allowed=True,
        primary=RateLimitWindow(
            used_percent=config.rate_limit_used_percent,
            window_duration_mins=300,
            resets_at=1_800_000_000,
        ),
        secondary=RateLimitWindow(
            used_percent=config.rate_limit_used_percent,
            window_duration_mins=10_080,
            resets_at=1_800_500_000,
        ),
        plan_type=config.plan_type,
        observed_at=datetime.now(UTC),
    )
    return account, limits
