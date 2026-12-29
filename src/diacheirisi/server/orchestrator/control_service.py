"""Emergency stop, explicit re-enable, and intentional daemon shutdown control."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

import structlog

from diacheirisi.schemas.enums import Severity
from diacheirisi.schemas.events import EventScope
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.settings import EmergencyStopState, SettingsRepository

_LOG = structlog.get_logger(__name__)


class ControlService:
    """Manages persisted emergency stop and intentional graceful shutdown (AC-32)."""

    def __init__(
        self,
        *,
        db: Database,
        settings_repo: SettingsRepository,
        audit_repo: AuditRepository,
        broker: EventBroker,
        interrupt_all_cb: Callable[[str], Awaitable[int]],
        active_turn_count_cb: Callable[[], int],
    ) -> None:
        """Initialize control service with persistence and runtime interrupt callbacks."""
        self._db = db
        self._settings_repo = settings_repo
        self._audit_repo = audit_repo
        self._broker = broker
        self._interrupt_all_cb = interrupt_all_cb
        self._active_turn_count_cb = active_turn_count_cb
        self._shutting_down = False
        self._admission_halted_reason: str | None = None

    @property
    def is_shutting_down(self) -> bool:
        """Return True once intentional shutdown has stopped new admission."""
        return self._shutting_down

    @property
    def admission_halted_reason(self) -> str | None:
        """Return fail-closed admission halt reason if active, else None."""
        return self._admission_halted_reason

    def halt_admission(self, reason: str) -> None:
        """Halt new task admission fail-closed on storage, SSE, or unknown-approval fault."""
        self._admission_halted_reason = reason
        _LOG.error("control.admission_halted", reason=reason)

    def clear_admission_halt(self) -> None:
        """Clear transient admission halt flag once resolved."""
        self._admission_halted_reason = None

    async def get_emergency_stop_state(self) -> EmergencyStopState:
        """Return the persisted emergency stop state."""
        return await self._settings_repo.get_emergency_stop()

    async def activate_emergency_stop(self, *, actor: str, reason: str) -> EmergencyStopState:
        """Persist emergency stop, halt admission, and interrupt active managed turns."""
        async with self._db.write_tx() as tx:
            state = await self._settings_repo.set_emergency_stop(
                tx, active=True, reason=reason, updated_by=actor
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="control.emergency_stop",
                target="global",
                reason=reason,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="control.emergency_stop.activated",
                source="orchestrator.control",
                scope=EventScope(),
                payload={"reason": reason, "actor": actor},
                severity=Severity.CRITICAL,
            )
        if env is not None:
            self._broker.publish_envelope(env)

        interrupted = await self._interrupt_all_cb(f"Emergency stop: {reason}")
        _LOG.warning("control.emergency_stop.activated", interrupted_turns=interrupted)
        return state

    async def re_enable(self, *, actor: str, reason: str) -> EmergencyStopState:
        """Clear persisted emergency stop after explicit human confirmation."""
        async with self._db.write_tx() as tx:
            state = await self._settings_repo.set_emergency_stop(
                tx, active=False, reason=reason, updated_by=actor
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="control.re_enable",
                target="global",
                reason=reason,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="control.emergency_stop.cleared",
                source="orchestrator.control",
                scope=EventScope(),
                payload={"reason": reason, "actor": actor},
                severity=Severity.INFO,
            )
        if env is not None:
            self._broker.publish_envelope(env)
        self.clear_admission_halt()
        self._broker.clear_collector_overload()
        return state

    async def shutdown(self, *, drain_seconds: float = 2.0) -> None:
        """Stop admission, drain active turns briefly, then interrupt remaining active turns."""
        self._shutting_down = True
        deadline = asyncio.get_running_loop().time() + max(0.0, drain_seconds)
        while self._active_turn_count_cb() > 0:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                break
            await asyncio.sleep(min(0.1, remaining))

        if self._active_turn_count_cb() > 0:
            await self._interrupt_all_cb("Daemon shutting down")
            await asyncio.sleep(0.1)
