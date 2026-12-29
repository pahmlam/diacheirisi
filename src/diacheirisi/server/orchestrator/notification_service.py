"""Opt-in local OS notification dispatch, snooze state, and critical badge tracking (§20.4)."""

from __future__ import annotations

import asyncio
import os
import platform
import shutil
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

import structlog

from diacheirisi.core.redaction import redact_text
from diacheirisi.schemas.api import NotificationsStateResponse
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.enums import AlertSeverity, CapabilityState
from diacheirisi.schemas.supervisor import AlertView, OsNotificationView
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.alerts import AlertRepository
from diacheirisi.store.repos.external_sessions import ExternalSessionRepository

_LOG = structlog.get_logger(__name__)
_DISPLAY_ENV_VARS: tuple[str, ...] = ("DISPLAY", "WAYLAND_DISPLAY", "DBUS_SESSION_BUS_ADDRESS")


async def _default_notify_send_runner(argv: list[str]) -> bool:
    """Execute `notify-send` with an explicit argument list and bounded timeout."""
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
    except OSError as exc:
        _LOG.warning("notifications.os_exec_failed", error=str(exc))
        return False
    try:
        await asyncio.wait_for(proc.wait(), timeout=5.0)
    except TimeoutError:
        proc.kill()
        await proc.wait()
        return False
    return proc.returncode == 0


def _map_urgency(severity: AlertSeverity) -> str:
    """Map AlertSeverity to notify-send urgency flag value."""
    if severity is AlertSeverity.CRITICAL:
        return "critical"
    if severity in {AlertSeverity.HIGH, AlertSeverity.WARNING}:
        return "normal"
    return "low"


class NotificationService:
    """Manages opt-in Linux OS notifications, snooze state, cooldowns, and critical badge."""

    def __init__(
        self,
        *,
        db: Database,
        alerts_repo: AlertRepository,
        external_repo: ExternalSessionRepository,
        audit_repo: AuditRepository,
        config_getter: Callable[[], DiacheirisiConfig],
        os_name_getter: Callable[[], str] | None = None,
        notifier_available_getter: Callable[[], bool] | None = None,
        notify_runner: Callable[[list[str]], Awaitable[bool]] | None = None,
    ) -> None:
        """Initialize NotificationService with store repos, config hook, and subprocess runner."""
        self._db = db
        self._alerts_repo = alerts_repo
        self._external_repo = external_repo
        self._audit_repo = audit_repo
        self._config_getter = config_getter
        self._os_name_getter = os_name_getter or platform.system
        self._notifier_available_getter = notifier_available_getter
        self._notify_runner = notify_runner or _default_notify_send_runner
        self._snoozed_until: datetime | None = None

    def is_notifier_available(self) -> bool:
        """Return True when local Linux `notify-send` and a graphical/DBus session exist."""
        if self._notifier_available_getter is not None:
            return self._notifier_available_getter()
        if self._os_name_getter().lower() != "linux":
            return False
        if shutil.which("notify-send") is None:
            return False
        return any(bool(os.environ.get(var)) for var in _DISPLAY_ENV_VARS)

    def capability_state(self) -> CapabilityState:
        """Compute current `notifications.os` CapabilityState from opt-in flag and host."""
        cfg = self._config_getter()
        if not cfg.monitoring.os_notifications_enabled:
            return CapabilityState.OFF
        if self.is_notifier_available():
            return CapabilityState.SUPPORTED
        return CapabilityState.RESTRICTED

    def current_snoozed_until(self, *, now: datetime | None = None) -> datetime | None:
        """Return active snooze expiry timestamp, clearing expired snoozes automatically."""
        ts = datetime.now(UTC) if now is None else now
        if self._snoozed_until is not None and ts >= self._snoozed_until:
            self._snoozed_until = None
        return self._snoozed_until

    def is_snoozed(self, *, now: datetime | None = None) -> bool:
        """Return True when non-critical OS popups are currently snoozed."""
        return self.current_snoozed_until(now=now) is not None

    async def snooze(
        self,
        *,
        minutes: int,
        actor: str,
        now: datetime | None = None,
    ) -> NotificationsStateResponse:
        """Set or clear non-critical OS notification snooze; critical badge always persists."""
        ts = datetime.now(UTC) if now is None else now
        if minutes <= 0:
            self._snoozed_until = None
            reason = "Cleared OS notification snooze"
        else:
            self._snoozed_until = ts + timedelta(minutes=minutes)
            reason = f"Snoozed non-critical OS notifications for {minutes} minutes"
        async with self._db.write_tx() as tx:
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="notifications.snooze",
                target="global",
                reason=reason,
                created_at=ts,
            )
        return await self.get_state(now=ts)

    async def get_state(self, *, now: datetime | None = None) -> NotificationsStateResponse:
        """Return opt-in status, active snooze expiry, critical count, and recent audit rows."""
        cfg = self._config_getter()
        snoozed_until = self.current_snoozed_until(now=now)
        open_critical = await self._alerts_repo.count_open_critical()
        recent = await self._external_repo.list_recent_notifications(limit=50)
        return NotificationsStateResponse(
            os_notifications_enabled=cfg.monitoring.os_notifications_enabled,
            capability_state=self.capability_state(),
            snoozed_until=snoozed_until,
            open_critical_count=open_critical,
            recent_notifications=tuple(recent),
        )

    async def notify_for_alert(
        self,
        alert: AlertView,
        *,
        now: datetime | None = None,
    ) -> OsNotificationView | None:
        """Evaluate cooldown, snooze, and opt-in settings, dispatching redacted OS popup."""
        ts = datetime.now(UTC) if now is None else now
        cfg = self._config_getter()
        cooldown_s = cfg.monitoring.os_notification_cooldown_seconds
        latest = await self._external_repo.latest_for_fingerprint(alert.fingerprint)
        if latest is not None and (ts - latest.created_at).total_seconds() < cooldown_s:
            return None

        title_redacted = redact_text(alert.title)[:160]
        body_redacted = redact_text(alert.summary)[:300]
        dispatched = False
        suppressed_reason: str | None = None

        if not cfg.monitoring.os_notifications_enabled:
            suppressed_reason = "disabled"
        elif self.is_snoozed(now=ts) and alert.severity is not AlertSeverity.CRITICAL:
            suppressed_reason = "snoozed"
        elif not self.is_notifier_available():
            suppressed_reason = "notifier_unavailable"
        else:
            argv = [
                "notify-send",
                "-u",
                _map_urgency(alert.severity),
                "-a",
                "Diacheirisi",
                title_redacted,
                body_redacted,
            ]
            dispatched = await self._notify_runner(argv)
            if not dispatched:
                suppressed_reason = "exec_failed"

        async with self._db.write_tx() as tx:
            return await self._external_repo.record_notification(
                tx,
                fingerprint=alert.fingerprint,
                severity=alert.severity,
                title=title_redacted,
                body_redacted=body_redacted,
                target_ref=alert.target_ref,
                dispatched_os=dispatched,
                suppressed_reason=suppressed_reason,
                now=ts,
            )
