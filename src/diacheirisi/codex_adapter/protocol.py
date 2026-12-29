"""CodingRuntimeAdapter Protocol and typed runtime adapter DTOs (Spec §5.1)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Literal, Protocol, runtime_checkable

from pydantic import Field

from diacheirisi.schemas._base import StrictCamelModel, UtcDatetime
from diacheirisi.schemas.domain import RuntimeCapabilities
from diacheirisi.schemas.enums import ApprovalDecisionChoice, RuntimeHostMode


class RuntimeHealth(StrictCamelModel):
    """Measured health and connection generation of a runtime adapter instance."""

    healthy: bool
    host_mode: RuntimeHostMode
    status: Literal["healthy", "degraded", "setup_required", "disconnected"]
    binary_version: str | None = None
    connection_generation: int = Field(default=0, ge=0)
    reason: str | None = None


class AccountSummary(StrictCamelModel):
    """Non-secret summary of the active Codex authentication state."""

    authenticated: bool
    auth_type: Literal["chatgpt", "apikey", "unknown"]
    account_scope: str | None = None
    plan_type: str | None = None
    requires_openai_auth: bool = True


class RateLimitWindow(StrictCamelModel):
    """Single Codex rate-limit quota window snapshot."""

    used_percent: int = Field(ge=0, le=100)
    window_duration_mins: int = Field(ge=1)
    resets_at: int = Field(ge=0)


class RateLimitSnapshot(StrictCamelModel):
    """Rate-limit state returned by `account/rateLimits/read`."""

    limit_id: str
    ordinary_usage_allowed: bool
    primary: RateLimitWindow | None = None
    secondary: RateLimitWindow | None = None
    plan_type: str | None = None
    observed_at: UtcDatetime


class ThreadSpec(StrictCamelModel):
    """Specification for starting a new managed Codex thread."""

    cwd: str
    sandbox: Literal["read-only", "workspace-write", "danger-full-access"] = "read-only"
    approval_policy: Literal["untrusted", "on-request", "never"] = "untrusted"
    # P0 D-3: explicitly bind approvalsReviewer to 'user' so auto_review never auto-allows.
    approvals_reviewer: Literal["user", "auto_review", "guardian_subagent"] = "user"
    model: str | None = None
    developer_instructions: str | None = None
    base_instructions: str | None = None
    native_delegation_allowed: bool = False
    ephemeral: bool = False


class ThreadRef(StrictCamelModel):
    """Opaque Codex thread identity scoped to runtime, account, and connection generation."""

    runtime_identity: str
    account_scope: str
    thread_id: str
    connection_generation: int = Field(default=1, ge=1)


class TurnSummary(StrictCamelModel):
    """Normalized turn entry returned by `thread/read` or `thread/resume`."""

    turn_id: str
    status: str
    items: tuple[dict[str, object], ...] = ()


class ThreadSnapshot(StrictCamelModel):
    """Point-in-time snapshot of a Codex thread used for reconciliation and history."""

    ref: ThreadRef
    status: str
    cwd: str | None = None
    turns: tuple[TurnSummary, ...] = ()


class ThreadSummary(StrictCamelModel):
    """Summary entry yielded when listing Codex threads."""

    ref: ThreadRef
    status: str
    cwd: str | None = None
    created_at: int | None = None
    updated_at: int | None = None
    preview: str | None = None


class ThreadQuery(StrictCamelModel):
    """Filter parameters for listing threads via `thread/list`."""

    cwd: str | None = None
    limit: int = Field(default=50, ge=1, le=200)
    cursor: str | None = None
    archived: bool = False


class TurnInput(StrictCamelModel):
    """Input payload for starting a turn on an active Codex thread."""

    text: str = Field(min_length=1)
    effort: str | None = None
    model: str | None = None
    cwd: str | None = None
    output_schema: dict[str, object] | None = None
    approvals_reviewer: Literal["user", "auto_review", "guardian_subagent"] = "user"


class TurnRef(StrictCamelModel):
    """Opaque reference to a Codex turn within a thread."""

    thread: ThreadRef
    turn_id: str


class SteerInput(StrictCamelModel):
    """Steer payload targeting a specific active turn ID."""

    text: str = Field(min_length=1)
    expected_turn_id: str = Field(min_length=1)


class CommandReceipt(StrictCamelModel):
    """Acknowledgement that an RPC control command was accepted by the runtime."""

    accepted: bool
    connection_generation: int = Field(ge=1)
    method: str
    thread_id: str | None = None
    turn_id: str | None = None
    request_id: str | None = None


class RuntimeRequestRef(StrictCamelModel):
    """Reference to an inbound server approval/input request bound to a connection generation."""

    connection_generation: int = Field(ge=1)
    native_request_id: str
    occurrence_id: str
    thread_id: str
    turn_id: str
    item_id: str | None = None
    method: str
    command: str | None = None
    cwd: str | None = None
    available_decisions: tuple[str, ...] | None = None


class Decision(StrictCamelModel):
    """Explicit human or policy decision sent back for a RuntimeRequestRef."""

    choice: ApprovalDecisionChoice
    reason: str | None = None


class SandboxedCommandSpec(StrictCamelModel):
    """Deterministic command specification executed via `command/exec` (Spec §15.3)."""

    command: tuple[str, ...] = Field(min_length=1)
    cwd: str
    writable_roots: tuple[str, ...] = ()
    read_only: bool = True
    network_access: bool = False
    timeout_ms: int = Field(default=30_000, ge=100, le=3_600_000)
    output_bytes_cap: int = Field(default=1_048_576, ge=4096, le=16_777_216)
    env: dict[str, str] = Field(default_factory=dict)
    process_id: str | None = None
    stream_output: bool = False


class CommandResult(StrictCamelModel):
    """Execution result returned by `exec_command` for gate evidence."""

    exit_code: int
    stdout: str
    stderr: str
    timed_out: bool = False
    truncated: bool = False
    executor: Literal["runtime-sandboxed"] = "runtime-sandboxed"


class RuntimeEvent(StrictCamelModel):
    """Normalized inbound runtime notification, server request, or transport diagnostic."""

    connection_generation: int = Field(ge=1)
    method: str
    kind: Literal["notification", "server_request", "malformed", "eof"]
    received_at: UtcDatetime
    thread_id: str | None = None
    turn_id: str | None = None
    item_id: str | None = None
    request_ref: RuntimeRequestRef | None = None
    payload: dict[str, object] = Field(default_factory=dict)


@runtime_checkable
class CodingRuntimeAdapter(Protocol):
    """Internal Diacheirisi runtime adapter contract (Spec §5.1)."""

    # Connect to the Codex runtime host, perform handshake, and return capabilities.
    async def connect(self) -> RuntimeCapabilities: ...

    # Disconnect cleanly from the Codex runtime host and terminate owned child processes.
    async def disconnect(self) -> None: ...

    # Return current runtime health and connection generation.
    async def health(self) -> RuntimeHealth: ...

    # Return non-secret authentication summary for the active runtime session.
    async def account_info(self) -> AccountSummary: ...

    # Read current quota/rate-limit snapshot or None when unavailable.
    async def read_rate_limits(self) -> RateLimitSnapshot | None: ...

    # Start a new Codex thread with explicit sandbox and approval parameters.
    async def start_thread(self, spec: ThreadSpec) -> ThreadRef: ...

    # Resume an existing Codex thread and return its current snapshot.
    async def resume_thread(self, ref: ThreadRef) -> ThreadSnapshot: ...

    # Read a Codex thread snapshot optionally including historical turns.
    async def read_thread(
        self,
        ref: ThreadRef,
        *,
        include_turns: bool = False,
    ) -> ThreadSnapshot: ...

    # Iterate over threads visible to the active account scope.
    def list_threads(self, query: ThreadQuery) -> AsyncIterator[ThreadSummary]: ...

    # Dispatch a new turn on an active Codex thread.
    async def start_turn(self, ref: ThreadRef, turn_input: TurnInput) -> TurnRef: ...

    # Steer an active turn matching expected_turn_id.
    async def steer_turn(self, ref: TurnRef, steer_input: SteerInput) -> CommandReceipt: ...

    # Request interruption of an active turn.
    async def interrupt_turn(self, ref: TurnRef) -> CommandReceipt: ...

    # Respond to a pending inbound server approval/input request.
    async def respond_to_request(
        self,
        ref: RuntimeRequestRef,
        decision: Decision,
    ) -> CommandReceipt: ...

    # Execute a deterministic sandboxed command via `command/exec` (Spec §15.3).
    async def exec_command(self, spec: SandboxedCommandSpec) -> CommandResult: ...

    # Stream normalized inbound runtime events tagged with connection generation.
    def events(self) -> AsyncIterator[RuntimeEvent]: ...
