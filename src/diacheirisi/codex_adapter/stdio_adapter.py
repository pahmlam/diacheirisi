"""Stdio child-process CodingRuntimeAdapter for official `codex app-server` (Spec §5.2)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path
from typing import Protocol, assert_never

from diacheirisi.codex_adapter._stdio_transport import RpcResponseError, StdioJsonRpcTransport
from diacheirisi.codex_adapter._wire import (
    as_dict,
    as_list,
    build_command_exec_params,
    build_thread_start_params,
    build_turn_start_params,
    parse_account_summary,
    parse_command_result,
    parse_rate_limit_snapshot,
    parse_thread_snapshot,
    parse_thread_summary,
)
from diacheirisi.codex_adapter.capability import (
    build_runtime_capabilities,
    probe_codex_binary,
    require_capability,
)
from diacheirisi.codex_adapter.jsonl import MAX_JSONL_FRAME_BYTES
from diacheirisi.codex_adapter.protocol import (
    AccountSummary,
    CodingRuntimeAdapter,
    CommandReceipt,
    CommandResult,
    Decision,
    RateLimitSnapshot,
    RuntimeEvent,
    RuntimeHealth,
    RuntimeRequestRef,
    SandboxedCommandSpec,
    SteerInput,
    ThreadQuery,
    ThreadRef,
    ThreadSnapshot,
    ThreadSpec,
    ThreadSummary,
    TurnInput,
    TurnRef,
)
from diacheirisi.codex_adapter.redactor import AdapterRedactor
from diacheirisi.codex_protocol.fingerprint import CompatManifest, load_compat_manifest
from diacheirisi.schemas.domain import RuntimeCapabilities
from diacheirisi.schemas.enums import ApprovalDecisionChoice, CapabilityState, RuntimeHostMode
from diacheirisi.schemas.errors import (
    DiacheirisiError,
    SetupRequiredError,
    StateConflictError,
    TurnNotActiveError,
    UnknownOutcomeError,
    UnsupportedCapabilityError,
)


class JsonRpcTransportProtocol(Protocol):
    """Minimal transport interface shared by stdio and detached-socket Codex adapters."""

    generation: int
    connected: bool
    last_error: str | None
    raw_server_req_ids: dict[str, int | str]

    # Send a JSON-RPC request and await its result.
    async def rpc(
        self,
        method: str,
        params: dict[str, object] | None,
        *,
        timeout_seconds: float | None = None,
    ) -> object: ...

    # Send a JSON-RPC notification without awaiting a response.
    async def notify(self, method: str, params: dict[str, object] | None = None) -> None: ...

    # Write a raw JSON-RPC payload frame to the transport.
    async def write_json(self, payload: dict[str, object]) -> None: ...

    # Stream normalized inbound RuntimeEvent objects tagged with connection_generation.
    def iter_events(self) -> AsyncIterator[RuntimeEvent]: ...


class BaseJsonRpcCodexAdapter(CodingRuntimeAdapter):
    """Shared JSON-RPC CodingRuntimeAdapter methods for stdio and detached-socket hosts."""

    _jsonrpc_transport: JsonRpcTransportProtocol
    _disable_native_delegation: bool
    _redactor: AdapterRedactor
    _capabilities: RuntimeCapabilities | None
    _account: AccountSummary | None
    _runtime_identity: str

    # Return stable runtime identity string for this adapter instance.
    @property
    def runtime_identity(self) -> str:
        return self._runtime_identity

    # Perform `initialize` -> `initialized` -> `account/read` handshake over active transport.
    async def _perform_handshake(self) -> AccountSummary:
        await self._rpc_call(
            "initialize",
            {
                "clientInfo": {
                    "name": "diacheirisi",
                    "title": "Diacheirisi",
                    "version": "0.1.0",
                },
                "capabilities": {"experimentalApi": False},
            },
        )
        await self._jsonrpc_transport.notify("initialized")
        account_raw = await self._rpc_call("account/read", {"refreshToken": False})
        account = parse_account_summary(account_raw)
        if not account.authenticated and account.requires_openai_auth:
            raise SetupRequiredError(
                "Codex account authentication required; run `codex login`.",
                details={"step": "account_read"},
            )
        return account

    # Return the non-secret AccountSummary captured during handshake.
    async def account_info(self) -> AccountSummary:
        self._ensure_connected()
        raw = await self._rpc_call("account/read", {"refreshToken": False})
        summary = parse_account_summary(raw)
        self._account = summary
        return summary

    # Read the latest rate-limit snapshot or return None if unavailable.
    async def read_rate_limits(self) -> RateLimitSnapshot | None:
        self._require_ready("account/rateLimits/read")
        raw = await self._rpc_call("account/rateLimits/read", None)
        return parse_rate_limit_snapshot(raw)

    # Start a new managed Codex thread with explicit sandbox and user approval policy.
    async def start_thread(self, spec: ThreadSpec) -> ThreadRef:
        self._require_ready("thread/start")
        if spec.native_delegation_allowed and self._disable_native_delegation:
            raise UnsupportedCapabilityError(
                "Native delegation disabled on this runtime host (agents.enabled=false)",
                details={"capability": "nativeDelegation"},
            )

        raw = await self._rpc_call("thread/start", build_thread_start_params(spec))
        data = as_dict(raw) or {}
        thread_obj = as_dict(data.get("thread")) or {}
        tid = thread_obj.get("id")
        if not isinstance(tid, str) or not tid:
            raise UnknownOutcomeError("thread/start response missing thread.id")
        scope = self._account.account_scope if self._account is not None else None
        return ThreadRef(
            runtime_identity=self._runtime_identity,
            account_scope=scope or "acct_unknown",
            thread_id=tid,
            connection_generation=self._jsonrpc_transport.generation,
        )

    # Resume an existing Codex thread and return its reconciled snapshot.
    async def resume_thread(self, ref: ThreadRef) -> ThreadSnapshot:
        self._require_ready("thread/resume")
        raw = await self._rpc_call(
            "thread/resume",
            # Spec §5.4: bind approvalsReviewer='user' on resume as well as start.
            {"threadId": ref.thread_id, "approvalsReviewer": "user"},
            extra_details={"threadId": ref.thread_id},
        )
        return parse_thread_snapshot(raw, ref)

    # Read a Codex thread snapshot with optional turn history.
    async def read_thread(self, ref: ThreadRef, *, include_turns: bool = False) -> ThreadSnapshot:
        self._require_ready("thread/read")
        raw = await self._rpc_call(
            "thread/read",
            {"threadId": ref.thread_id, "includeTurns": include_turns},
            extra_details={"threadId": ref.thread_id},
        )
        return parse_thread_snapshot(raw, ref)

    # Yield thread summaries from `thread/list` for the active account scope.
    async def list_threads(self, query: ThreadQuery) -> AsyncIterator[ThreadSummary]:
        self._require_ready("thread/list")
        params: dict[str, object] = {"limit": query.limit, "archived": query.archived}
        if query.cwd is not None:
            params["cwd"] = query.cwd
        if query.cursor is not None:
            params["cursor"] = query.cursor

        raw = await self._rpc_call("thread/list", params)
        data = as_dict(raw) or {}
        items = as_list(data.get("data")) or as_list(data.get("threads")) or []
        scope = (self._account.account_scope if self._account else None) or "acct_unknown"
        for item in items:
            summary = parse_thread_summary(
                item,
                runtime_identity=self._runtime_identity,
                account_scope=scope,
                connection_generation=self._jsonrpc_transport.generation,
            )
            if summary is not None:
                yield summary

    # Dispatch a new turn on the specified Codex thread.
    async def start_turn(self, ref: ThreadRef, turn_input: TurnInput) -> TurnRef:
        self._require_ready("turn/start")
        raw = await self._rpc_call(
            "turn/start",
            build_turn_start_params(ref.thread_id, turn_input),
            extra_details={"threadId": ref.thread_id},
        )
        data = as_dict(raw) or {}
        turn_obj = as_dict(data.get("turn")) or {}
        turn_id = turn_obj.get("id")
        if not isinstance(turn_id, str) or not turn_id:
            raise UnknownOutcomeError("turn/start response missing turn.id")
        return TurnRef(thread=ref, turn_id=turn_id)

    # Steer an active turn matching expected_turn_id; raises TurnNotActiveError if ended.
    async def steer_turn(self, ref: TurnRef, steer_input: SteerInput) -> CommandReceipt:
        self._require_ready("turn/steer")
        await self._rpc_call(
            "turn/steer",
            {
                "threadId": ref.thread.thread_id,
                "expectedTurnId": steer_input.expected_turn_id,
                "input": [{"type": "text", "text": steer_input.text}],
            },
            extra_details={
                "threadId": ref.thread.thread_id,
                "expectedTurnId": steer_input.expected_turn_id,
            },
        )
        return CommandReceipt(
            accepted=True,
            connection_generation=self._jsonrpc_transport.generation,
            method="turn/steer",
            thread_id=ref.thread.thread_id,
            turn_id=steer_input.expected_turn_id,
        )

    # Request interruption of an active turn.
    async def interrupt_turn(self, ref: TurnRef) -> CommandReceipt:
        self._require_ready("turn/interrupt")
        await self._rpc_call(
            "turn/interrupt",
            {"threadId": ref.thread.thread_id, "turnId": ref.turn_id},
            extra_details={"threadId": ref.thread.thread_id, "turnId": ref.turn_id},
        )
        return CommandReceipt(
            accepted=True,
            connection_generation=self._jsonrpc_transport.generation,
            method="turn/interrupt",
            thread_id=ref.thread.thread_id,
            turn_id=ref.turn_id,
        )

    # Send an explicit allow-once or deny decision for a pending server request.
    async def respond_to_request(
        self,
        ref: RuntimeRequestRef,
        decision: Decision,
    ) -> CommandReceipt:
        self._ensure_connected()
        if ref.connection_generation != self._jsonrpc_transport.generation:
            raise UnknownOutcomeError(
                "Approval request belongs to a prior connection generation.",
                details={
                    "requestGeneration": ref.connection_generation,
                    "currentGeneration": self._jsonrpc_transport.generation,
                },
            )

        result_payload = build_approval_response_payload(ref.method, decision.choice)
        raw_id = self._jsonrpc_transport.raw_server_req_ids.pop(
            ref.occurrence_id, ref.native_request_id
        )
        await self._jsonrpc_transport.write_json({"id": raw_id, "result": result_payload})
        return CommandReceipt(
            accepted=True,
            connection_generation=self._jsonrpc_transport.generation,
            method=ref.method,
            thread_id=ref.thread_id,
            turn_id=ref.turn_id,
            request_id=ref.native_request_id,
        )

    # Run a deterministic command via `command/exec` with P0-verified sandbox isolation.
    async def exec_command(self, spec: SandboxedCommandSpec) -> CommandResult:
        self._require_ready("command/exec")
        params = build_command_exec_params(spec)
        timeout_s = max(10.0, spec.timeout_ms / 1000.0 + 5.0)
        raw = await self._rpc_call("command/exec", params, timeout_seconds=timeout_s)
        return parse_command_result(raw)

    # Stream normalized inbound RuntimeEvent objects tagged with connection_generation.
    def events(self) -> AsyncIterator[RuntimeEvent]:
        return self._jsonrpc_transport.iter_events()

    # Verify the adapter is connected and return active RuntimeCapabilities.
    def _ensure_connected(self) -> RuntimeCapabilities:
        if not self._jsonrpc_transport.connected or self._capabilities is None:
            raise SetupRequiredError("Codex adapter is not connected")
        return self._capabilities

    # Verify connection, pinned schema match, and named method capability before RPC dispatch.
    def _require_ready(self, method: str) -> RuntimeCapabilities:
        caps = self._ensure_connected()
        require_capability(caps, "protocol.schemaMatch")
        require_capability(caps, method)
        return caps

    # Execute a transport RPC and translate any RpcResponseError into a DiacheirisiError.
    async def _rpc_call(
        self,
        method: str,
        params: dict[str, object] | None,
        *,
        timeout_seconds: float | None = None,
        extra_details: dict[str, object] | None = None,
    ) -> object:
        try:
            return await self._jsonrpc_transport.rpc(
                method, params, timeout_seconds=timeout_seconds
            )
        except RpcResponseError as exc:
            raise self._map_rpc_error(method, exc, extra_details=extra_details) from exc

    # Map a raw JSON-RPC error response to a typed, redacted DiacheirisiError subclass.
    def _map_rpc_error(
        self,
        method: str,
        exc: RpcResponseError,
        *,
        extra_details: dict[str, object] | None = None,
    ) -> DiacheirisiError:
        return map_codex_rpc_error(
            method,
            exc,
            redactor=self._redactor,
            connection_generation=self._jsonrpc_transport.generation,
            extra_details=extra_details,
        )


class StdioCodexAdapter(BaseJsonRpcCodexAdapter):
    """Manages a `codex app-server --stdio` child process over bounded JSONL."""

    # Configure a stdio-child Codex App Server adapter without spawning yet.
    def __init__(
        self,
        *,
        binary: str = "codex",
        codex_home: Path | None = None,
        disable_native_delegation: bool = True,
        enable_native_delegation: bool | None = None,
        max_concurrent_threads: int = 2,
        max_depth: int = 1,
        request_timeout_seconds: float = 30.0,
        max_frame_bytes: int = MAX_JSONL_FRAME_BYTES,
        redactor: AdapterRedactor | None = None,
        probe_schema_on_connect: bool = True,
        compat_manifest: CompatManifest | None = None,
        allow_observed_sessions: bool = False,
        os_notifications_enabled: bool = False,
    ) -> None:
        self._binary = binary
        self._enable_native_delegation = (
            enable_native_delegation
            if enable_native_delegation is not None
            else not disable_native_delegation
        )
        self._disable_native_delegation = not self._enable_native_delegation
        self._redactor = redactor if redactor is not None else AdapterRedactor.with_defaults()
        self._probe_schema_on_connect = probe_schema_on_connect
        self._compat_manifest = compat_manifest
        self._allow_observed_sessions = allow_observed_sessions
        self._os_notifications_enabled = os_notifications_enabled
        # Spec FR-RT-03.6: enforce >= 4 MiB frame floor even if caller passes smaller item cap.
        effective_max_frame_bytes = max(MAX_JSONL_FRAME_BYTES, max_frame_bytes)
        self._transport = StdioJsonRpcTransport(
            binary=binary,
            codex_home=codex_home,
            disable_native_delegation=self._disable_native_delegation,
            enable_native_delegation=self._enable_native_delegation,
            max_concurrent_threads=max_concurrent_threads,
            max_depth=max_depth,
            request_timeout_seconds=request_timeout_seconds,
            max_frame_bytes=effective_max_frame_bytes,
            redactor=self._redactor,
        )
        self._jsonrpc_transport = self._transport
        self._capabilities: RuntimeCapabilities | None = None
        self._account: AccountSummary | None = None
        self._runtime_identity = f"codex-stdio:{binary}"

    # Return the host mode implemented by this adapter.
    @property
    def host_mode(self) -> RuntimeHostMode:
        return RuntimeHostMode.STDIO_CHILD

    # Spawn `codex app-server --stdio`, handshake, verify auth, and return capabilities.
    async def connect(self) -> RuntimeCapabilities:
        if (
            self._transport.connected
            and self._transport.is_process_alive
            and self._transport.last_error is None
        ):
            assert self._capabilities is not None
            return self._capabilities
        await self.disconnect()

        env = self._transport.build_sanitized_env()
        await self._transport.check_login_status(env)

        manifest = (
            self._compat_manifest if self._compat_manifest is not None else load_compat_manifest()
        )
        if self._probe_schema_on_connect:
            version, fingerprint, methods = await probe_codex_binary(self._binary, env=env)
        else:
            version = manifest.codex.pinned_version
            fingerprint = manifest.codex.schema_fingerprint
            methods = None

        capabilities = build_runtime_capabilities(
            runtime_version=version,
            schema_fingerprint=fingerprint,
            host_mode=RuntimeHostMode.STDIO_CHILD,
            manifest=manifest,
            available_methods=methods,
            allow_observed_sessions=self._allow_observed_sessions,
            os_notifications_enabled=self._os_notifications_enabled,
        )

        await self._transport.spawn(env)
        try:
            account = await self._perform_handshake()
        except Exception:
            await self.disconnect()
            raise

        self._capabilities = capabilities
        self._account = account
        self._transport.connected = True
        self._transport.last_error = None
        return capabilities

    # Terminate the child app-server process and clean up background reader tasks.
    async def disconnect(self) -> None:
        await self._transport.close()

    # Return current runtime health, schema match state, and connection generation.
    async def health(self) -> RuntimeHealth:
        if not self._transport.connected or not self._transport.is_process_alive:
            return RuntimeHealth(
                healthy=False,
                host_mode=RuntimeHostMode.STDIO_CHILD,
                status="disconnected",
                binary_version=self._capabilities.runtime_version if self._capabilities else None,
                connection_generation=self._transport.generation,
                reason=self._transport.last_error or "Not connected",
            )
        assert self._capabilities is not None
        schema_entry = self._capabilities.entries.get("protocol.schemaMatch")
        degraded = schema_entry is not None and schema_entry.state != CapabilityState.SUPPORTED
        return RuntimeHealth(
            healthy=not degraded,
            host_mode=RuntimeHostMode.STDIO_CHILD,
            status="degraded" if degraded else "healthy",
            binary_version=self._capabilities.runtime_version,
            connection_generation=self._transport.generation,
            reason=schema_entry.reason if degraded and schema_entry is not None else None,
        )


# Map a raw JSON-RPC error response to a typed, redacted DiacheirisiError subclass.
def map_codex_rpc_error(
    method: str,
    exc: RpcResponseError,
    *,
    redactor: AdapterRedactor,
    connection_generation: int,
    extra_details: dict[str, object] | None = None,
) -> DiacheirisiError:
    redacted_msg = redactor.redact_text(exc.message)
    msg_lower = redacted_msg.lower()
    details: dict[str, object] = {
        "method": method,
        "rpcCode": exc.code,
        "connectionGeneration": connection_generation,
        **(extra_details or {}),
    }

    if exc.code == -32601 or "method not found" in msg_lower or "unsupported" in msg_lower:
        return UnsupportedCapabilityError(
            f"Runtime does not support {method}: {redacted_msg}",
            details=details,
        )
    if (
        "authentication required" in msg_lower
        or "not logged in" in msg_lower
        or "unauthorized" in msg_lower
        or "401" in msg_lower
    ):
        return SetupRequiredError(
            f"Codex authentication required during {method}: {redacted_msg}",
            details=details,
        )
    if method == "turn/steer" and (exc.code == -32600 or "no active turn" in msg_lower):
        return TurnNotActiveError(
            "Turn is no longer active; submit a follow-up turn instead.",
            details=details,
        )
    if (
        "no active turn" in msg_lower
        or "not active" in msg_lower
        or "already completed" in msg_lower
        or "conflict" in msg_lower
    ):
        return StateConflictError(
            f"State conflict during {method}: {redacted_msg}",
            details=details,
        )
    return UnknownOutcomeError(
        f"Codex RPC error during {method}: {redacted_msg}",
        details=details,
    )


# Build the method-specific JSON-RPC result payload for an approval server request.
def build_approval_response_payload(
    method: str,
    choice: ApprovalDecisionChoice,
) -> dict[str, object]:
    match method:
        case "item/commandExecution/requestApproval" | "item/fileChange/requestApproval":
            match choice:
                case ApprovalDecisionChoice.ALLOW_ONCE:
                    return {"decision": "accept"}
                case ApprovalDecisionChoice.DENY:
                    return {"decision": "decline"}
                case _ as unreachable:
                    assert_never(unreachable)
        case "item/permissions/requestApproval":
            match choice:
                case ApprovalDecisionChoice.ALLOW_ONCE:
                    raise UnsupportedCapabilityError(
                        "Granting permissions via item/permissions/requestApproval is not "
                        "supported in P1.",
                        details={"method": method, "choice": choice.value},
                    )
                case ApprovalDecisionChoice.DENY:
                    return {"permissions": {}, "scope": "turn"}
                case _ as unreachable:
                    assert_never(unreachable)
        case "execCommandApproval" | "applyPatchApproval":
            match choice:
                case ApprovalDecisionChoice.ALLOW_ONCE:
                    return {"decision": "approved"}
                case ApprovalDecisionChoice.DENY:
                    return {"decision": "abort"}
                case _ as unreachable:
                    assert_never(unreachable)
        case "item/tool/requestUserInput":
            raise UnsupportedCapabilityError(
                "Interactive tool user-input requests are not supported via allow/deny.",
                details={"method": method},
            )
        case _:
            raise UnsupportedCapabilityError(
                f"Unsupported approval method: {method}",
                details={"method": method},
            )
