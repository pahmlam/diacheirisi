"""Durable write-ahead command journal and HTTP idempotency key store."""

import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import assert_never

from diacheirisi.schemas.domain import CommandIntent
from diacheirisi.schemas.enums import CommandState
from diacheirisi.schemas.errors import IdempotencyConflictError, NotFoundError, StateConflictError
from diacheirisi.store._row_decode import (
    dt_to_ms,
    ms_to_dt,
    opt_int,
    opt_str,
    parse_enum,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, WriteTransaction

_ALLOWED_COMMAND_TRANSITIONS: dict[CommandState, frozenset[CommandState]] = {
    CommandState.PENDING: frozenset(
        {CommandState.IN_FLIGHT, CommandState.FAILED, CommandState.UNKNOWN}
    ),
    CommandState.IN_FLIGHT: frozenset(
        {
            CommandState.ACKNOWLEDGED,
            CommandState.OBSERVED,
            CommandState.FAILED,
            CommandState.UNKNOWN,
        }
    ),
    CommandState.ACKNOWLEDGED: frozenset(
        {CommandState.OBSERVED, CommandState.FAILED, CommandState.UNKNOWN}
    ),
    CommandState.UNKNOWN: frozenset({CommandState.OBSERVED, CommandState.FAILED}),
    CommandState.OBSERVED: frozenset(),
    CommandState.FAILED: frozenset(),
}


def _decode_command_row(row: sqlite3.Row) -> CommandIntent:
    """Decode a SQLite commands row into an immutable CommandIntent."""
    return CommandIntent(
        operation_id=row_str(row, "operation_id"),
        idempotency_key=row_str(row, "idempotency_key"),
        actor=row_str(row, "actor"),
        target=row_str(row, "target"),
        target_generation=row_int(row, "target_generation"),
        expected_version=opt_int(row["expected_version"]),
        intent_hash=row_str(row, "intent_hash"),
        state=parse_enum(CommandState, row["state"]),
        result_ref=opt_str(row["result_ref"]),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
    )


def _validate_command_transition(current: CommandState, target: CommandState) -> None:
    """Validate command journal transition using exhaustive state matching."""
    match current:
        case (
            CommandState.PENDING
            | CommandState.IN_FLIGHT
            | CommandState.ACKNOWLEDGED
            | CommandState.UNKNOWN
            | CommandState.OBSERVED
            | CommandState.FAILED
        ):
            allowed = _ALLOWED_COMMAND_TRANSITIONS[current]
            if target not in allowed:
                raise StateConflictError(
                    f"Illegal command journal transition '{current.value}' -> '{target.value}'"
                )
        case _ as unreachable:
            assert_never(unreachable)


class CommandJournal:
    """Repository managing durable write-ahead command intents (Spec §17.1)."""

    def __init__(self, db: Database) -> None:
        """Bind command journal to the SQLite Database."""
        self._db = db

    async def record_intent(self, tx: WriteTransaction, intent: CommandIntent) -> CommandIntent:
        """Persist a new PENDING command intent before dispatching external side effects."""
        await tx.execute(
            """
            INSERT INTO commands (
                operation_id, idempotency_key, actor, target, target_generation,
                expected_version, intent_hash, state, result_ref, created_at_ms, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                intent.operation_id,
                intent.idempotency_key,
                intent.actor,
                intent.target,
                intent.target_generation,
                intent.expected_version,
                intent.intent_hash,
                intent.state.value,
                intent.result_ref,
                dt_to_ms(intent.created_at),
                dt_to_ms(intent.updated_at),
            ),
        )
        return intent

    async def transition_state(
        self,
        tx: WriteTransaction,
        operation_id: str,
        new_state: CommandState,
        *,
        result_ref: str | None = None,
        updated_at: datetime | None = None,
    ) -> CommandIntent:
        """Advance a command intent state atomically inside a write transaction."""
        row = await tx.fetch_one(
            "SELECT * FROM commands WHERE operation_id = ?",
            (operation_id,),
        )
        if row is None:
            raise NotFoundError(f"Command operation '{operation_id}' not found")
        current = _decode_command_row(row)
        _validate_command_transition(current.state, new_state)
        now = datetime.now(UTC) if updated_at is None else updated_at
        next_result_ref = current.result_ref if result_ref is None else result_ref
        await tx.execute(
            """
            UPDATE commands
               SET state = ?, result_ref = ?, updated_at_ms = ?
             WHERE operation_id = ?
            """,
            (new_state.value, next_result_ref, dt_to_ms(now), operation_id),
        )
        return current.model_copy(
            update={"state": new_state, "result_ref": next_result_ref, "updated_at": now}
        )

    async def get_operation(self, operation_id: str) -> CommandIntent | None:
        """Fetch a single command intent by operation_id."""
        row = await self._db.fetch_one(
            "SELECT * FROM commands WHERE operation_id = ?",
            (operation_id,),
        )
        return None if row is None else _decode_command_row(row)

    async def list_unresolved(self) -> list[CommandIntent]:
        """List non-terminal command intents requiring startup reconciliation."""
        rows = await self._db.fetch_all(
            """
            SELECT * FROM commands
             WHERE state IN ('PENDING', 'IN_FLIGHT', 'ACKNOWLEDGED', 'UNKNOWN')
             ORDER BY created_at_ms ASC
            """
        )
        return [_decode_command_row(row) for row in rows]


@dataclass(frozen=True, slots=True)
class IdempotencyRecord:
    """Stored HTTP mutation response keyed by (actor, route, key)."""

    actor: str
    route: str
    key: str
    payload_hash: str
    response_status: int
    response_json: str
    created_at: datetime


def _decode_idempotency_row(row: sqlite3.Row) -> IdempotencyRecord:
    """Decode a SQLite idempotency_keys row into IdempotencyRecord."""
    return IdempotencyRecord(
        actor=row_str(row, "actor"),
        route=row_str(row, "route"),
        key=row_str(row, "key"),
        payload_hash=row_str(row, "payload_hash"),
        response_status=row_int(row, "response_status"),
        response_json=row_str(row, "response_json"),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
    )


class IdempotencyStore:
    """Repository enforcing Idempotency-Key replay vs 409 conflict semantics (AC-41)."""

    def __init__(self, db: Database) -> None:
        """Bind idempotency store to the SQLite Database."""
        self._db = db

    async def lookup(
        self,
        *,
        actor: str,
        route: str,
        key: str,
        payload_hash: str,
    ) -> IdempotencyRecord | None:
        """Look up an existing key, raising IdempotencyConflictError on payload mismatch."""
        row = await self._db.fetch_one(
            """
            SELECT * FROM idempotency_keys
             WHERE actor = ? AND route = ? AND key = ?
            """,
            (actor, route, key),
        )
        if row is None:
            return None
        record = _decode_idempotency_row(row)
        if record.payload_hash != payload_hash:
            raise IdempotencyConflictError(
                f"Idempotency-Key '{key}' reused with different payload on '{route}'"
            )
        return record

    async def save(
        self,
        tx: WriteTransaction,
        *,
        actor: str,
        route: str,
        key: str,
        payload_hash: str,
        response_status: int,
        response_json: str,
        created_at: datetime | None = None,
    ) -> IdempotencyRecord:
        """Persist an idempotent response atomically, checking for payload hash conflicts."""
        existing = await tx.fetch_one(
            """
            SELECT * FROM idempotency_keys
             WHERE actor = ? AND route = ? AND key = ?
            """,
            (actor, route, key),
        )
        if existing is not None:
            record = _decode_idempotency_row(existing)
            if record.payload_hash != payload_hash:
                raise IdempotencyConflictError(
                    f"Idempotency-Key '{key}' reused with different payload on '{route}'"
                )
            return record
        now = datetime.now(UTC) if created_at is None else created_at
        await tx.execute(
            """
            INSERT INTO idempotency_keys (
                actor, route, key, payload_hash, response_status, response_json, created_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (actor, route, key, payload_hash, response_status, response_json, dt_to_ms(now)),
        )
        return IdempotencyRecord(
            actor=actor,
            route=route,
            key=key,
            payload_hash=payload_hash,
            response_status=response_status,
            response_json=response_json,
            created_at=now,
        )
