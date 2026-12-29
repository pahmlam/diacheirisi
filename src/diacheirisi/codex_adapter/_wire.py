"""Pure wire-format translators between Codex JSON-RPC payloads and adapter DTOs."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal, cast

from diacheirisi.codex_adapter.protocol import (
    AccountSummary,
    CommandResult,
    RateLimitSnapshot,
    RateLimitWindow,
    RuntimeEvent,
    RuntimeRequestRef,
    SandboxedCommandSpec,
    ThreadRef,
    ThreadSnapshot,
    ThreadSpec,
    ThreadSummary,
    TurnInput,
    TurnSummary,
)
from diacheirisi.codex_adapter.redactor import AdapterRedactor
from diacheirisi.schemas.ids import new_ulid

_SUBAGENT_KINDS: frozenset[str] = frozenset({"started", "interacted", "interrupted", "completed"})


@dataclass(frozen=True)
class SubAgentActivitySignal:
    """Typed native subagent lifecycle signal parsed from `subAgentActivity` item."""

    item_id: str
    agent_thread_id: str
    agent_path: str
    kind: Literal["started", "interacted", "interrupted", "completed"]
    model: str | None = None
    reasoning_effort: str | None = None
    started_at_ms: int | None = None
    completed_at_ms: int | None = None


@dataclass(frozen=True)
class CollabAgentToolCallSignal:
    """Typed native delegation signal parsed from `collabAgentToolCall` item."""

    item_id: str
    sender_thread_id: str
    receiver_thread_ids: tuple[str, ...]
    tool: str
    status: str
    agents_states: dict[str, dict[str, object]]
    started_at_ms: int | None = None
    completed_at_ms: int | None = None


# Narrow an arbitrary object to a string-keyed dictionary when possible.
def as_dict(value: object) -> dict[str, object] | None:
    if not isinstance(value, dict):
        return None
    mapping = cast("dict[object, object]", value)
    return {str(k): v for k, v in mapping.items()}


# Narrow an arbitrary object to a list of objects when possible.
def as_list(value: object) -> list[object] | None:
    if not isinstance(value, list):
        return None
    return cast("list[object]", value)


# Derive an opaque, PII-free account scope hash from account/read payload.
def derive_account_scope(raw_account_read: dict[str, object]) -> str:
    routing = as_dict(raw_account_read.get("workspaceRouting"))
    raw_id = routing.get("chatgptAccountId") if routing is not None else None
    if not isinstance(raw_id, str) or not raw_id:
        user_id = raw_account_read.get("userId")
        raw_id = user_id if isinstance(user_id, str) and user_id else "anonymous"
    digest = hashlib.sha256(raw_id.encode("utf-8")).hexdigest()[:16]
    return f"acct_{digest}"


# Parse `account/read` result into a non-secret AccountSummary DTO.
def parse_account_summary(raw: object) -> AccountSummary:
    data = as_dict(raw) or {}
    requires_auth = bool(data.get("requiresOpenaiAuth", True))
    account_obj = as_dict(data.get("account"))
    if account_obj is None:
        return AccountSummary(
            authenticated=not requires_auth,
            auth_type="unknown",
            account_scope=None,
            plan_type=None,
            requires_openai_auth=requires_auth,
        )

    raw_type = account_obj.get("type")
    auth_type: Literal["chatgpt", "apikey", "unknown"]
    if raw_type == "chatgpt":
        auth_type = "chatgpt"
    elif raw_type in ("apiKey", "apikey"):
        auth_type = "apikey"
    else:
        auth_type = "unknown"

    plan_raw = account_obj.get("planType")
    plan_type = plan_raw if isinstance(plan_raw, str) else None
    return AccountSummary(
        authenticated=True,
        auth_type=auth_type,
        account_scope=derive_account_scope(data),
        plan_type=plan_type,
        requires_openai_auth=requires_auth,
    )


# Parse a single rate-limit window dictionary into RateLimitWindow.
def _parse_window(raw: object) -> RateLimitWindow | None:
    win = as_dict(raw)
    if win is None:
        return None
    used = win.get("usedPercent")
    mins = win.get("windowDurationMins")
    resets = win.get("resetsAt")
    if isinstance(used, int) and isinstance(mins, int) and isinstance(resets, int):
        return RateLimitWindow(used_percent=used, window_duration_mins=mins, resets_at=resets)
    return None


# Parse `account/rateLimits/read` result into RateLimitSnapshot or None.
def parse_rate_limit_snapshot(raw: object) -> RateLimitSnapshot | None:
    data = as_dict(raw)
    if data is None:
        return None
    limits = as_dict(data.get("rateLimits"))
    if limits is None:
        return None
    limit_id = limits.get("limitId")
    plan_raw = limits.get("planType")
    return RateLimitSnapshot(
        limit_id=limit_id if isinstance(limit_id, str) else "codex",
        ordinary_usage_allowed=bool(data.get("ordinaryUsageAllowed", True)),
        primary=_parse_window(limits.get("primary")),
        secondary=_parse_window(limits.get("secondary")),
        plan_type=plan_raw if isinstance(plan_raw, str) else None,
        observed_at=datetime.now(UTC),
    )


# Format a thread status object or string into a compact status string.
def _format_thread_status(raw_status: object) -> str:
    if isinstance(raw_status, str):
        return raw_status
    status_dict = as_dict(raw_status)
    if status_dict is not None:
        status_type = status_dict.get("type")
        if isinstance(status_type, str):
            return status_type
    return "unknown"


# Parse `thread/read` or `thread/resume` result into a ThreadSnapshot DTO.
def parse_thread_snapshot(raw: object, ref: ThreadRef) -> ThreadSnapshot:
    data = as_dict(raw) or {}
    thread_obj = as_dict(data.get("thread")) or {}
    cwd_raw = thread_obj.get("cwd")
    turns_raw = as_list(thread_obj.get("turns")) or []
    turns: list[TurnSummary] = []
    for item in turns_raw:
        t_dict = as_dict(item)
        if t_dict is None:
            continue
        tid = t_dict.get("id")
        if not isinstance(tid, str):
            continue
        raw_items = as_list(t_dict.get("items")) or []
        norm_items = tuple(d for elem in raw_items if (d := as_dict(elem)) is not None)
        turns.append(
            TurnSummary(
                turn_id=tid,
                status=str(t_dict.get("status", "unknown")),
                items=norm_items,
            )
        )

    return ThreadSnapshot(
        ref=ref,
        status=_format_thread_status(thread_obj.get("status")),
        cwd=cwd_raw if isinstance(cwd_raw, str) else None,
        turns=tuple(turns),
    )


# Parse a single entry from `thread/list` into a ThreadSummary DTO.
def parse_thread_summary(
    raw: object,
    *,
    runtime_identity: str,
    account_scope: str,
    connection_generation: int,
) -> ThreadSummary | None:
    t_dict = as_dict(raw)
    if t_dict is None:
        return None
    tid = t_dict.get("id")
    if not isinstance(tid, str):
        return None
    cwd_raw = t_dict.get("cwd")
    created_raw = t_dict.get("createdAt")
    updated_raw = t_dict.get("updatedAt")
    preview_raw = t_dict.get("preview")
    return ThreadSummary(
        ref=ThreadRef(
            runtime_identity=runtime_identity,
            account_scope=account_scope,
            thread_id=tid,
            connection_generation=connection_generation,
        ),
        status=_format_thread_status(t_dict.get("status")),
        cwd=cwd_raw if isinstance(cwd_raw, str) else None,
        created_at=created_raw if isinstance(created_raw, int) else None,
        updated_at=updated_raw if isinstance(updated_raw, int) else None,
        preview=preview_raw if isinstance(preview_raw, str) else None,
    )


# Parse `command/exec` RPC response into a typed CommandResult DTO.
def parse_command_result(raw: object, *, timeout_exit_code: int = 124) -> CommandResult:
    data = as_dict(raw) or {}
    exit_raw = data.get("exitCode")
    exit_code = exit_raw if isinstance(exit_raw, int) else -1
    stdout_raw = data.get("stdout")
    stderr_raw = data.get("stderr")
    return CommandResult(
        exit_code=exit_code,
        stdout=stdout_raw if isinstance(stdout_raw, str) else "",
        stderr=stderr_raw if isinstance(stderr_raw, str) else "",
        timed_out=(exit_code == timeout_exit_code),
        truncated=bool(data.get("truncated", False)),
        executor="runtime-sandboxed",
    )


# Build a RuntimeRequestRef and redacted RuntimeEvent from an inbound server request.
def build_server_request_event(
    payload: dict[str, object],
    *,
    connection_generation: int,
    redactor: AdapterRedactor,
) -> tuple[RuntimeRequestRef, RuntimeEvent, int | str]:
    raw_id = payload.get("id")
    if not isinstance(raw_id, int | str) or isinstance(raw_id, bool):
        msg = f"Inbound server request missing valid id: {raw_id!r}"
        raise ValueError(msg)

    method = str(payload.get("method", ""))
    params = as_dict(payload.get("params")) or {}
    redacted_params = redactor.redact_payload(params)

    thread_id = str(params.get("threadId", ""))
    turn_id = str(params.get("turnId", ""))
    item_raw = params.get("itemId")
    item_id = item_raw if isinstance(item_raw, str) else None
    cmd_raw = redacted_params.get("command")
    command = cmd_raw if isinstance(cmd_raw, str) else None
    cwd_raw = redacted_params.get("cwd")
    cwd = cwd_raw if isinstance(cwd_raw, str) else None

    avail_raw = as_list(params.get("availableDecisions"))
    avail_decisions: tuple[str, ...] | None = None
    if avail_raw is not None:
        extracted: list[str] = []
        for entry in avail_raw:
            if isinstance(entry, str):
                extracted.append(entry)
            elif isinstance(entry, dict):
                keys = [str(k) for k in cast("dict[object, object]", entry)]
                if keys:
                    extracted.append(keys[0])
        avail_decisions = tuple(extracted)

    occurrence_id = new_ulid("apr")
    req_ref = RuntimeRequestRef(
        connection_generation=connection_generation,
        native_request_id=str(raw_id),
        occurrence_id=occurrence_id,
        thread_id=thread_id,
        turn_id=turn_id,
        item_id=item_id,
        method=method,
        command=command,
        cwd=cwd,
        available_decisions=avail_decisions,
    )
    event = RuntimeEvent(
        connection_generation=connection_generation,
        method=method,
        kind="server_request",
        received_at=datetime.now(UTC),
        thread_id=thread_id or None,
        turn_id=turn_id or None,
        item_id=item_id,
        request_ref=req_ref,
        payload={"params": redacted_params},
    )
    return req_ref, event, raw_id


# Build a redacted RuntimeEvent from an inbound JSON-RPC notification payload.
def build_notification_event(
    payload: dict[str, object],
    *,
    connection_generation: int,
    redactor: AdapterRedactor,
) -> RuntimeEvent:
    method = str(payload.get("method", ""))
    params = as_dict(payload.get("params")) or {}
    redacted_params = redactor.redact_payload(params)

    thread_raw = params.get("threadId")
    turn_raw = params.get("turnId")
    item_raw = params.get("itemId")

    if not isinstance(turn_raw, str):
        turn_dict = as_dict(params.get("turn"))
        if turn_dict is not None and isinstance(turn_dict.get("id"), str):
            turn_raw = turn_dict["id"]
    if not isinstance(item_raw, str):
        item_dict = as_dict(params.get("item"))
        if item_dict is not None and isinstance(item_dict.get("id"), str):
            item_raw = item_dict["id"]

    return RuntimeEvent(
        connection_generation=connection_generation,
        method=method,
        kind="notification",
        received_at=datetime.now(UTC),
        thread_id=thread_raw if isinstance(thread_raw, str) else None,
        turn_id=turn_raw if isinstance(turn_raw, str) else None,
        item_id=item_raw if isinstance(item_raw, str) else None,
        payload={"params": redacted_params},
    )


# Build JSON-RPC params dict for `thread/start`.
def build_thread_start_params(spec: ThreadSpec) -> dict[str, object]:
    params: dict[str, object] = {
        "cwd": spec.cwd,
        "sandbox": spec.sandbox,
        "approvalPolicy": spec.approval_policy,
        "approvalsReviewer": spec.approvals_reviewer,
        "ephemeral": spec.ephemeral,
    }
    if spec.model is not None:
        params["model"] = spec.model
    if spec.developer_instructions is not None:
        params["developerInstructions"] = spec.developer_instructions
    if spec.base_instructions is not None:
        params["baseInstructions"] = spec.base_instructions
    return params


# Build JSON-RPC params dict for `turn/start`.
def build_turn_start_params(thread_id: str, turn_input: TurnInput) -> dict[str, object]:
    params: dict[str, object] = {
        "threadId": thread_id,
        "input": [{"type": "text", "text": turn_input.text}],
        "approvalsReviewer": turn_input.approvals_reviewer,
    }
    if turn_input.effort is not None:
        params["effort"] = turn_input.effort
    if turn_input.model is not None:
        params["model"] = turn_input.model
    if turn_input.cwd is not None:
        params["cwd"] = turn_input.cwd
    if turn_input.output_schema is not None:
        params["outputSchema"] = turn_input.output_schema
    return params


# Build JSON-RPC params dict for `command/exec` enforcing P0 D-4 sandbox isolation.
def build_command_exec_params(spec: SandboxedCommandSpec) -> dict[str, object]:
    sandbox_policy: dict[str, object]
    if spec.read_only:
        sandbox_policy = {"type": "readOnly", "networkAccess": spec.network_access}
    else:
        roots = list(spec.writable_roots) if spec.writable_roots else [spec.cwd]
        # P0 D-4: excludeSlashTmp & excludeTmpdirEnvVar are mandatory to block /tmp escapes.
        sandbox_policy = {
            "type": "workspaceWrite",
            "writableRoots": roots,
            "networkAccess": spec.network_access,
            "excludeSlashTmp": True,
            "excludeTmpdirEnvVar": True,
        }
    params: dict[str, object] = {
        "command": list(spec.command),
        "cwd": spec.cwd,
        "sandboxPolicy": sandbox_policy,
        "timeoutMs": spec.timeout_ms,
        "outputBytesCap": spec.output_bytes_cap,
    }
    if spec.env:
        params["env"] = dict(spec.env)
    if spec.stream_output:
        params["processId"] = spec.process_id or new_ulid("op")
        params["streamStdoutStderr"] = True
    return params


# Build Codex CLI `-c agents.*` flags matching native delegation policy (P0 D-6).
def build_native_delegation_cli_args(
    *,
    enable_native_delegation: bool,
    max_concurrent_threads: int = 2,
    max_depth: int = 1,
) -> list[str]:
    if not enable_native_delegation:
        return ["-c", "agents.enabled=false"]
    return [
        "-c",
        "agents.enabled=true",
        "-c",
        f"agents.max_concurrent_threads_per_session={max(1, max_concurrent_threads)}",
        "-c",
        f"agents.max_depth={max(1, max_depth)}",
    ]


# Parse a `subAgentActivity` thread item into SubAgentActivitySignal or None.
def extract_subagent_activity(item: dict[str, object]) -> SubAgentActivitySignal | None:
    if item.get("type") != "subAgentActivity":
        return None
    agent_tid = item.get("agentThreadId")
    agent_path = item.get("agentPath")
    kind = item.get("kind")
    if (
        not isinstance(agent_tid, str)
        or not agent_tid
        or not isinstance(agent_path, str)
        or not agent_path
        or not isinstance(kind, str)
        or kind not in _SUBAGENT_KINDS
    ):
        return None
    typed_kind = cast("Literal['started', 'interacted', 'interrupted', 'completed']", kind)
    item_id = item.get("id")
    model = item.get("model")
    effort = item.get("reasoningEffort")
    started = item.get("startedAtMs")
    completed = item.get("completedAtMs")
    return SubAgentActivitySignal(
        item_id=item_id if isinstance(item_id, str) else "",
        agent_thread_id=agent_tid,
        agent_path=agent_path,
        kind=typed_kind,
        model=model if isinstance(model, str) else None,
        reasoning_effort=effort if isinstance(effort, str) else None,
        started_at_ms=(
            started if isinstance(started, int) and not isinstance(started, bool) else None
        ),
        completed_at_ms=(
            completed if isinstance(completed, int) and not isinstance(completed, bool) else None
        ),
    )


# Parse a `collabAgentToolCall` thread item into CollabAgentToolCallSignal or None.
def extract_collab_agent_tool_call(item: dict[str, object]) -> CollabAgentToolCallSignal | None:
    if item.get("type") != "collabAgentToolCall":
        return None
    sender = item.get("senderThreadId")
    receivers_raw = as_list(item.get("receiverThreadIds"))
    tool = item.get("tool")
    status = item.get("status")
    if (
        not isinstance(sender, str)
        or not sender
        or receivers_raw is None
        or not isinstance(tool, str)
        or not isinstance(status, str)
    ):
        return None
    receivers = tuple(r for r in receivers_raw if isinstance(r, str) and r)
    states_raw = as_dict(item.get("agentsStates")) or {}
    agents_states: dict[str, dict[str, object]] = {}
    for k, v in states_raw.items():
        if (d := as_dict(v)) is not None:
            agents_states[k] = d
    item_id = item.get("id")
    started = item.get("startedAtMs")
    completed = item.get("completedAtMs")
    return CollabAgentToolCallSignal(
        item_id=item_id if isinstance(item_id, str) else "",
        sender_thread_id=sender,
        receiver_thread_ids=receivers,
        tool=tool,
        status=status,
        agents_states=agents_states,
        started_at_ms=(
            started if isinstance(started, int) and not isinstance(started, bool) else None
        ),
        completed_at_ms=(
            completed if isinstance(completed, int) and not isinstance(completed, bool) else None
        ),
    )


# Extract token usage counts from a `thread/read` TurnSummary when present in its items.
def extract_turn_usage_totals(turn: TurnSummary) -> dict[str, int] | None:
    for item in reversed(turn.items):
        usage = as_dict(item.get("tokenUsage")) or as_dict(item.get("usage"))
        if usage is None:
            continue
        source = as_dict(usage.get("last")) or as_dict(usage.get("total")) or usage
        out: dict[str, int] = {}
        for src_k, dst_k in (
            ("inputTokens", "input_tokens"),
            ("cachedInputTokens", "cached_input_tokens"),
            ("outputTokens", "output_tokens"),
            ("totalTokens", "total_tokens"),
        ):
            val = source.get(src_k)
            if isinstance(val, int) and not isinstance(val, bool) and val >= 0:
                out[dst_k] = val
        if out:
            return out
    return None


# Summarize turn count and known token totals across turns of a ThreadSnapshot.
def summarize_thread_snapshot_usage(snapshot: ThreadSnapshot) -> dict[str, int | None]:
    totals: dict[str, int | None] = {
        "turn_count": len(snapshot.turns),
        "input_tokens": None,
        "cached_input_tokens": None,
        "output_tokens": None,
        "total_tokens": None,
    }
    for turn in snapshot.turns:
        parsed = extract_turn_usage_totals(turn)
        if parsed is None:
            continue
        for key in ("input_tokens", "cached_input_tokens", "output_tokens", "total_tokens"):
            val = parsed.get(key)
            if val is not None:
                prev = totals[key]
                totals[key] = (prev or 0) + val
    return totals
