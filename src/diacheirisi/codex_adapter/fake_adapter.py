"""Deterministic FakeReplayAdapter implementing CodingRuntimeAdapter for tests and E2E."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from diacheirisi.codex_adapter._fake_scenarios import (
    FakeScenarioConfig,
    FakeThreadState,
    FakeTurnScript,
    build_fake_account_and_limits,
    build_fake_approval_event,
    build_fake_health,
    build_usage_notification_params,
    decode_fixture_events,
    execute_fake_turn_script,
    mark_disconnected_threads,
    resolve_turn_script,
)
from diacheirisi.codex_adapter._wire import build_notification_event
from diacheirisi.codex_adapter.capability import (
    CORE_CLIENT_METHODS,
    CORE_SERVER_SIGNALS,
    build_runtime_capabilities,
    require_capability,
)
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
    TurnSummary,
)
from diacheirisi.codex_adapter.redactor import AdapterRedactor
from diacheirisi.codex_protocol.fingerprint import CompatManifest, load_compat_manifest
from diacheirisi.schemas.domain import RuntimeCapabilities
from diacheirisi.schemas.enums import ApprovalDecisionChoice, RuntimeHostMode
from diacheirisi.schemas.errors import (
    SetupRequiredError,
    TurnNotActiveError,
    UnknownOutcomeError,
    UnsupportedCapabilityError,
)
from diacheirisi.schemas.ids import new_ulid


class FakeReplayAdapter(CodingRuntimeAdapter):
    """In-memory replay and scenario CodingRuntimeAdapter for tests and E2E."""

    # Initialize the fake adapter with optional scenario config and turn script queues.
    def __init__(
        self,
        *,
        config: FakeScenarioConfig | None = None,
        scripts: list[FakeTurnScript] | None = None,
        planner_scripts: list[FakeTurnScript] | None = None,
        review_scripts: list[FakeTurnScript] | None = None,
        supervisor_scripts: list[FakeTurnScript] | None = None,
        default_planner_script: FakeTurnScript | None = None,
        default_review_script: FakeTurnScript | None = None,
        default_supervisor_script: FakeTurnScript | None = None,
        external_threads: Sequence[ThreadSnapshot] | None = None,
        compat_manifest: CompatManifest | None = None,
        script_resolver: (
            Callable[[ThreadSpec | None, TurnInput], FakeTurnScript | None] | None
        ) = None,
    ) -> None:
        self._config = config if config is not None else FakeScenarioConfig()
        self._scripts: list[FakeTurnScript] = list(scripts or [])
        self._planner_scripts: list[FakeTurnScript] = list(planner_scripts or [])
        self._review_scripts: list[FakeTurnScript] = list(review_scripts or [])
        self._supervisor_scripts: list[FakeTurnScript] = list(supervisor_scripts or [])
        self._default_planner_script: FakeTurnScript | None = (
            default_planner_script
            if default_planner_script is not None
            else self._config.default_planner_script
        )
        self._default_review_script: FakeTurnScript | None = (
            default_review_script
            if default_review_script is not None
            else self._config.default_review_script
        )
        self._default_supervisor_script: FakeTurnScript | None = (
            default_supervisor_script
            if default_supervisor_script is not None
            else self._config.default_supervisor_script
        )
        self._keyed_scripts: dict[str, list[FakeTurnScript]] = {}
        self._script_resolver = (
            script_resolver if script_resolver is not None else self._config.script_resolver
        )
        self._compat_manifest = compat_manifest
        self._redactor = AdapterRedactor.with_defaults()

        self._generation = 0
        self._connected = False
        self._capabilities: RuntimeCapabilities | None = None
        self._threads: dict[str, FakeThreadState] = {}
        self._external_threads: dict[str, ThreadSnapshot] = {
            snap.ref.thread_id: snap for snap in (external_threads or ())
        }
        self._active_turns: dict[str, str] = {}
        self._turn_tasks: dict[str, asyncio.Task[None]] = {}
        self._pending_approvals: dict[str, asyncio.Future[ApprovalDecisionChoice]] = {}
        self._steered_inputs: list[tuple[TurnRef, SteerInput]] = []
        self._events: asyncio.Queue[RuntimeEvent] = asyncio.Queue()
        self._next_req_seq = 0

    # Return the simulated runtime identity string.
    @property
    def runtime_identity(self) -> str:
        return "codex-fake"

    # Return the configured host mode for this fake adapter.
    @property
    def host_mode(self) -> RuntimeHostMode:
        return self._config.host_mode

    # Return started thread states in creation order for test assertions.
    @property
    def started_threads(self) -> tuple[FakeThreadState, ...]:
        return tuple(self._threads.values())

    # Return accepted steer inputs recorded by this fake adapter.
    @property
    def steered_inputs(self) -> tuple[tuple[TurnRef, SteerInput], ...]:
        return tuple(self._steered_inputs)

    # Queue an additional turn script to be consumed on subsequent `start_turn` calls.
    def enqueue_script(self, script: FakeTurnScript) -> None:
        self._scripts.append(script)

    # Queue a turn script matched by thread ID, cwd substring, or prompt substring.
    def enqueue_script_for(self, match_key: str, script: FakeTurnScript) -> None:
        if not match_key:
            raise ValueError("match_key must be non-empty")
        self._keyed_scripts.setdefault(match_key, []).append(script)

    # Queue a turn script dedicated to Planner turns (`PlannerProposalSchema` output_schema).
    def enqueue_planner_script(self, script: FakeTurnScript) -> None:
        self._planner_scripts.append(script)

    # Set or clear the fallback script used for Planner turns when `planner_scripts` is empty.
    def set_default_planner_script(self, script: FakeTurnScript | None) -> None:
        self._default_planner_script = script

    # Queue a turn script dedicated to Reviewer/generic `output_schema` turns.
    def enqueue_review_script(self, script: FakeTurnScript) -> None:
        self._review_scripts.append(script)

    # Set or clear the fallback script used for Reviewer turns when `review_scripts` is empty.
    def set_default_review_script(self, script: FakeTurnScript | None) -> None:
        self._default_review_script = script

    # Queue a turn script dedicated to Supervisor turns (`SupervisorProposalSchema`).
    def enqueue_supervisor_script(self, script: FakeTurnScript) -> None:
        self._supervisor_scripts.append(script)

    # Set or clear the fallback script used for Supervisor turns.
    def set_default_supervisor_script(self, script: FakeTurnScript | None) -> None:
        self._default_supervisor_script = script

    # Register an external thread snapshot returned by `list_threads` and `read_thread`.
    def register_external_thread(self, snapshot: ThreadSnapshot) -> None:
        self._external_threads[snapshot.ref.thread_id] = snapshot

    # Simulate connecting, validating auth, and returning capability matrix.
    async def connect(self) -> RuntimeCapabilities:
        if not self._config.authenticated and self._config.requires_openai_auth:
            raise SetupRequiredError(
                "Codex authentication required (simulated).",
                details={"step": "account_read"},
            )

        manifest = (
            self._compat_manifest if self._compat_manifest is not None else load_compat_manifest()
        )
        fingerprint = self._config.schema_fingerprint or manifest.codex.schema_fingerprint
        available: set[str] | None = None
        if self._config.unavailable_methods:
            available = set((*CORE_CLIENT_METHODS, *CORE_SERVER_SIGNALS)) - set(
                self._config.unavailable_methods
            )

        self._generation += 1
        self._capabilities = build_runtime_capabilities(
            runtime_version=self._config.runtime_version,
            schema_fingerprint=fingerprint,
            host_mode=self._config.host_mode,
            manifest=manifest,
            available_methods=available,
            allow_observed_sessions=self._config.allow_observed_sessions,
            os_notifications_enabled=self._config.os_notifications_enabled,
        )
        self._connected = True
        return self._capabilities

    # Disconnect cleanly, interrupting active simulated turns and pending approvals.
    async def disconnect(self) -> None:
        self._connected = False
        mark_disconnected_threads(self._threads, self._active_turns)
        for task in list(self._turn_tasks.values()):
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        self._turn_tasks.clear()
        for fut in list(self._pending_approvals.values()):
            if not fut.done():
                fut.cancel()
        self._pending_approvals.clear()
        self._events.put_nowait(
            RuntimeEvent(
                connection_generation=max(1, self._generation),
                method="runtime/eof",
                kind="eof",
                received_at=datetime.now(UTC),
                payload={},
            )
        )

    # Return simulated runtime health status.
    async def health(self) -> RuntimeHealth:
        return build_fake_health(
            connected=self._connected,
            capabilities=self._capabilities,
            config=self._config,
            generation=self._generation,
        )

    # Return simulated non-secret account summary.
    async def account_info(self) -> AccountSummary:
        self._check_ready("account/read")
        account, _ = build_fake_account_and_limits(self._config)
        return account

    # Return simulated rate-limit snapshot.
    async def read_rate_limits(self) -> RateLimitSnapshot | None:
        caps = self._check_ready("account/rateLimits/read")
        require_capability(caps, "account/rateLimits/read")
        _, limits = build_fake_account_and_limits(self._config)
        return limits

    # Start a simulated Codex thread.
    async def start_thread(self, spec: ThreadSpec) -> ThreadRef:
        caps = self._check_ready("thread/start")
        require_capability(caps, "thread/start")
        if spec.native_delegation_allowed and self._config.disable_native_delegation:
            raise UnsupportedCapabilityError(
                "Native delegation disabled on this runtime host (agents.enabled=false)",
                details={"capability": "nativeDelegation"},
            )
        tid = new_ulid("thr")
        ref = ThreadRef(
            runtime_identity="codex-fake",
            account_scope=self._config.account_scope,
            thread_id=tid,
            connection_generation=self._generation,
        )
        self._threads[tid] = FakeThreadState(ref=ref, cwd=spec.cwd, spec=spec)
        return ref

    # Resume a simulated thread and emit inherited cumulative usage if non-zero.
    async def resume_thread(self, ref: ThreadRef) -> ThreadSnapshot:
        caps = self._check_ready("thread/resume")
        require_capability(caps, "thread/resume")
        state = self._threads.get(ref.thread_id)
        if state is None:
            raise UnknownOutcomeError(f"Unknown thread {ref.thread_id}")
        state.status = "idle"
        if state.turns:
            # P0 D-2: resume emits inherited cumulative usage referencing the last turn.
            self._emit_notif(
                "thread/tokenUsage/updated",
                build_usage_notification_params(state, state.turns[-1].turn_id),
            )
        return ThreadSnapshot(
            ref=ref,
            status=state.status,
            cwd=state.cwd,
            turns=tuple(state.turns),
        )

    # Read a simulated or registered external thread snapshot with optional turn list.
    async def read_thread(self, ref: ThreadRef, *, include_turns: bool = False) -> ThreadSnapshot:
        caps = self._check_ready("thread/read")
        require_capability(caps, "thread/read")
        state = self._threads.get(ref.thread_id)
        if state is not None:
            return ThreadSnapshot(
                ref=ref,
                status=state.status,
                cwd=state.cwd,
                turns=tuple(state.turns) if include_turns else (),
            )
        ext = self._external_threads.get(ref.thread_id)
        if ext is not None:
            return ThreadSnapshot(
                ref=ext.ref,
                status=ext.status,
                cwd=ext.cwd,
                turns=ext.turns if include_turns else (),
            )
        raise UnknownOutcomeError(f"Unknown thread {ref.thread_id}")

    # Iterate over simulated and external threads matching query filters.
    async def list_threads(self, query: ThreadQuery) -> AsyncIterator[ThreadSummary]:
        caps = self._check_ready("thread/list")
        require_capability(caps, "thread/list")
        count = 0
        for state in self._threads.values():
            if query.cwd is not None and state.cwd != query.cwd:
                continue
            yield ThreadSummary(ref=state.ref, status=state.status, cwd=state.cwd)
            count += 1
            if count >= query.limit:
                return
        for ext in self._external_threads.values():
            if query.cwd is not None and ext.cwd != query.cwd:
                continue
            yield ThreadSummary(ref=ext.ref, status=ext.status, cwd=ext.cwd)
            count += 1
            if count >= query.limit:
                return

    # Start a simulated turn and run its queued script or fixture replay asynchronously.
    async def start_turn(self, ref: ThreadRef, turn_input: TurnInput) -> TurnRef:
        caps = self._check_ready("turn/start")
        require_capability(caps, "turn/start")
        state = self._threads.get(ref.thread_id)
        if state is None:
            raise UnknownOutcomeError(f"Unknown thread {ref.thread_id}")

        turn_id = new_ulid("trn")
        state.status = "active"
        state.turns.append(TurnSummary(turn_id=turn_id, status="inProgress", items=()))
        self._active_turns[ref.thread_id] = turn_id

        script = resolve_turn_script(
            state=state,
            turn_input=turn_input,
            planner_scripts=self._planner_scripts,
            review_scripts=self._review_scripts,
            supervisor_scripts=self._supervisor_scripts,
            keyed_scripts=self._keyed_scripts,
            fifo_scripts=self._scripts,
            script_resolver=self._script_resolver,
            default_script=self._config.default_script,
            default_planner_script=self._default_planner_script,
            default_review_script=self._default_review_script,
            default_supervisor_script=self._default_supervisor_script,
        )
        task = asyncio.create_task(
            execute_fake_turn_script(
                state,
                turn_id,
                script,
                generation=self._generation,
                emit_notif=self._emit_notif,
                await_approval=self._await_approval,
                replay_fixture=self.replay_fixture,
                finish_turn=self._finish_turn,
            )
        )
        self._turn_tasks[turn_id] = task
        return TurnRef(thread=ref, turn_id=turn_id)

    # Steer an active simulated turn, or raise TurnNotActiveError if ended/mismatched.
    async def steer_turn(self, ref: TurnRef, steer_input: SteerInput) -> CommandReceipt:
        caps = self._check_ready("turn/steer")
        require_capability(caps, "turn/steer")
        active_id = self._active_turns.get(ref.thread.thread_id)
        if active_id is None or active_id != steer_input.expected_turn_id:
            raise TurnNotActiveError(
                "Turn is no longer active; submit a follow-up turn instead.",
                details={
                    "threadId": ref.thread.thread_id,
                    "expectedTurnId": steer_input.expected_turn_id,
                },
            )
        self._steered_inputs.append((ref, steer_input))
        return CommandReceipt(
            accepted=True,
            connection_generation=self._generation,
            method="turn/steer",
            thread_id=ref.thread.thread_id,
            turn_id=steer_input.expected_turn_id,
        )

    # Interrupt an active simulated turn and emit an interrupted terminal notification.
    async def interrupt_turn(self, ref: TurnRef) -> CommandReceipt:
        caps = self._check_ready("turn/interrupt")
        require_capability(caps, "turn/interrupt")
        task = self._turn_tasks.pop(ref.turn_id, None)
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        state = self._threads.get(ref.thread.thread_id)
        if state is not None and self._active_turns.get(ref.thread.thread_id) == ref.turn_id:
            self._finish_turn(state, ref.turn_id, "interrupted")
        return CommandReceipt(
            accepted=True,
            connection_generation=self._generation,
            method="turn/interrupt",
            thread_id=ref.thread.thread_id,
            turn_id=ref.turn_id,
        )

    # Deliver an explicit approval decision to a pending simulated server request.
    async def respond_to_request(
        self,
        ref: RuntimeRequestRef,
        decision: Decision,
    ) -> CommandReceipt:
        self._check_ready("respond_to_request")
        if ref.connection_generation != self._generation:
            raise UnknownOutcomeError("Approval request belongs to a prior connection generation.")
        fut = self._pending_approvals.pop(ref.occurrence_id, None)
        if fut is not None and not fut.done():
            fut.set_result(decision.choice)
        self._emit_notif(
            "serverRequest/resolved",
            {"threadId": ref.thread_id, "requestId": ref.native_request_id},
        )
        return CommandReceipt(
            accepted=True,
            connection_generation=self._generation,
            method=ref.method,
            thread_id=ref.thread_id,
            turn_id=ref.turn_id,
            request_id=ref.native_request_id,
        )

    # Execute a simulated sandboxed command or invoke custom exec_handler.
    async def exec_command(self, spec: SandboxedCommandSpec) -> CommandResult:
        caps = self._check_ready("command/exec")
        require_capability(caps, "command/exec")
        if self._config.exec_handler is not None:
            outcome = self._config.exec_handler(spec)
            if isinstance(outcome, CommandResult):
                return outcome
            return await outcome
        return CommandResult(exit_code=0, stdout="OK\n", stderr="", executor="runtime-sandboxed")

    # Stream simulated RuntimeEvent objects from the internal queue.
    async def events(self) -> AsyncIterator[RuntimeEvent]:
        while True:
            event = await self._events.get()
            yield event
            if event.kind == "eof" and not self._connected:
                return

    # Replay a full .jsonl fixture's inbound frames directly onto the event stream.
    async def replay_fixture(self, fixture_path: Path) -> int:
        events = decode_fixture_events(
            fixture_path,
            connection_generation=max(1, self._generation),
            redactor=self._redactor,
        )
        for event in events:
            self._events.put_nowait(event)
        return len(events)

    # Verify connected state and simulate configured method timeouts.
    def _check_ready(self, method: str) -> RuntimeCapabilities:
        if not self._connected or self._capabilities is None:
            raise SetupRequiredError("Fake adapter is not connected")
        if method in self._config.timeout_methods:
            raise UnknownOutcomeError(
                f"Simulated timeout for {method}",
                details={"method": method, "connectionGeneration": self._generation},
            )
        return self._capabilities

    # Emit a simulated approval server request and suspend until decided or disconnected.
    async def _await_approval(
        self,
        state: FakeThreadState,
        turn_id: str,
        script: FakeTurnScript,
    ) -> ApprovalDecisionChoice:
        self._next_req_seq += 1
        occurrence_id, event = build_fake_approval_event(
            state,
            turn_id,
            script,
            seq=self._next_req_seq,
            generation=self._generation,
            redactor=self._redactor,
        )
        fut: asyncio.Future[ApprovalDecisionChoice] = asyncio.get_running_loop().create_future()
        self._pending_approvals[occurrence_id] = fut
        self._events.put_nowait(event)
        try:
            return await fut
        finally:
            self._pending_approvals.pop(occurrence_id, None)

    # Mark a simulated turn ended and emit `turn/completed`.
    def _finish_turn(
        self,
        state: FakeThreadState,
        turn_id: str,
        status: Literal["completed", "failed", "interrupted"],
    ) -> None:
        state.status = "idle"
        if self._active_turns.get(state.ref.thread_id) == turn_id:
            self._active_turns.pop(state.ref.thread_id, None)
        for idx, turn in enumerate(state.turns):
            if turn.turn_id == turn_id:
                state.turns[idx] = TurnSummary(turn_id=turn_id, status=status, items=turn.items)
        self._turn_tasks.pop(turn_id, None)
        self._emit_notif(
            "turn/completed",
            {"threadId": state.ref.thread_id, "turn": {"id": turn_id, "status": status}},
        )

    # Enqueue a redacted RuntimeEvent notification on the adapter's event queue.
    def _emit_notif(self, method: str, params: dict[str, object]) -> None:
        event = build_notification_event(
            {"method": method, "params": params},
            connection_generation=max(1, self._generation),
            redactor=self._redactor,
        )
        self._events.put_nowait(event)
