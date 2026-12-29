"""Typed repository for persistent global settings and emergency stop state."""

from dataclasses import dataclass
from datetime import UTC, datetime

from diacheirisi.schemas.config import DiacheirisiConfig, validate_config_dict
from diacheirisi.schemas.errors import StaleVersionError
from diacheirisi.store._row_decode import (
    dt_to_ms,
    dumps_json,
    loads_dict,
    ms_to_dt,
    opt_str,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, WriteTransaction

_GLOBAL_CONFIG_KEY = "global_config"
_EMERGENCY_STOP_KEY = "emergency_stop"


@dataclass(frozen=True, slots=True)
class GlobalSettingsSnapshot:
    """Persisted global configuration alongside its optimistic revision."""

    revision: int
    config: DiacheirisiConfig
    updated_by: str
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class EmergencyStopState:
    """Persisted global emergency stop flag surviving daemon restarts (AC-32)."""

    active: bool
    reason: str | None
    updated_by: str
    updated_at: datetime


class SettingsRepository:
    """SQLite repository for settings and persistent emergency stop state."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def get_global_config(self) -> GlobalSettingsSnapshot:
        """Return persisted global configuration, or default revision 1 if unset."""
        row = await self._db.fetch_one(
            "SELECT * FROM settings WHERE key = ?",
            (_GLOBAL_CONFIG_KEY,),
        )
        if row is None:
            return GlobalSettingsSnapshot(
                revision=1,
                config=DiacheirisiConfig(),
                updated_by="system",
                updated_at=datetime.now(UTC),
            )
        raw = loads_dict(row_str(row, "value_json"))
        return GlobalSettingsSnapshot(
            revision=row_int(row, "revision"),
            config=validate_config_dict(raw),
            updated_by=row_str(row, "updated_by"),
            updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
        )

    async def save_global_config(
        self,
        tx: WriteTransaction,
        config: DiacheirisiConfig,
        *,
        expected_revision: int,
        updated_by: str,
        now: datetime | None = None,
    ) -> GlobalSettingsSnapshot:
        """Persist validated global configuration with optimistic revision check."""
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        value_json = config.model_dump_json(by_alias=True)
        existing = await tx.fetch_one(
            "SELECT revision FROM settings WHERE key = ?",
            (_GLOBAL_CONFIG_KEY,),
        )
        if existing is None:
            if expected_revision != 1:
                raise StaleVersionError(
                    "Global settings revision mismatch",
                    details={"currentVersion": 1},
                )
            await tx.execute(
                """
                INSERT INTO settings (key, value_json, revision, updated_by, updated_at_ms)
                VALUES (?, ?, 2, ?, ?)
                """,
                (_GLOBAL_CONFIG_KEY, value_json, updated_by, ms),
            )
            return GlobalSettingsSnapshot(
                revision=2,
                config=config,
                updated_by=updated_by,
                updated_at=ts,
            )
        current_rev = row_int(existing, "revision")
        if current_rev != expected_revision:
            raise StaleVersionError(
                "Global settings revision mismatch",
                details={"currentVersion": current_rev},
            )
        next_rev = current_rev + 1
        cursor = await tx.execute(
            """
            UPDATE settings
               SET value_json = ?, revision = ?, updated_by = ?, updated_at_ms = ?
             WHERE key = ? AND revision = ?
            """,
            (value_json, next_rev, updated_by, ms, _GLOBAL_CONFIG_KEY, expected_revision),
        )
        if cursor.rowcount == 0:
            raise StaleVersionError("Global settings changed concurrently")
        return GlobalSettingsSnapshot(
            revision=next_rev,
            config=config,
            updated_by=updated_by,
            updated_at=ts,
        )

    async def get_emergency_stop(self) -> EmergencyStopState:
        """Read persisted global emergency stop state (fail-safe across restarts)."""
        row = await self._db.fetch_one(
            "SELECT * FROM settings WHERE key = ?",
            (_EMERGENCY_STOP_KEY,),
        )
        if row is None:
            return EmergencyStopState(
                active=False,
                reason=None,
                updated_by="system",
                updated_at=datetime.fromtimestamp(0, tz=UTC),
            )
        payload = loads_dict(row_str(row, "value_json"))
        return EmergencyStopState(
            active=bool(payload.get("active", False)),
            reason=opt_str(payload.get("reason")),
            updated_by=row_str(row, "updated_by"),
            updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
        )

    async def set_emergency_stop(
        self,
        tx: WriteTransaction,
        *,
        active: bool,
        reason: str,
        updated_by: str,
        now: datetime | None = None,
    ) -> EmergencyStopState:
        """Persist emergency stop activation or explicit user re-enable."""
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        value_json = dumps_json({"active": active, "reason": reason})
        await tx.execute(
            """
            INSERT INTO settings (key, value_json, revision, updated_by, updated_at_ms)
            VALUES (?, ?, 1, ?, ?)
            ON CONFLICT(key) DO UPDATE SET
                value_json = excluded.value_json,
                revision = settings.revision + 1,
                updated_by = excluded.updated_by,
                updated_at_ms = excluded.updated_at_ms
            """,
            (_EMERGENCY_STOP_KEY, value_json, updated_by, ms),
        )
        return EmergencyStopState(
            active=active,
            reason=reason,
            updated_by=updated_by,
            updated_at=ts,
        )
