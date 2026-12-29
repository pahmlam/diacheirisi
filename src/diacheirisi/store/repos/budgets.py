"""Typed repository for multi-scope budget ledgers, slot reservations, and thresholds."""

import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import (
    dt_to_ms,
    ms_to_dt,
    opt_int,
    opt_ms_to_dt,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, WriteTransaction

__all__ = [
    "BudgetLedgerRecord",
    "BudgetRepository",
]


def _prefixed_id(prefix: str) -> str:
    """Generate a prefixed Crockford ULID reusing new_ulid entropy."""
    return f"{prefix}_{new_ulid('art').split('_', 1)[1]}"


@dataclass(frozen=True, slots=True)
class BudgetLedgerRecord:
    """Persisted resource/token budget ledger row for global/project/run/task/attempt."""

    id: str
    scope_type: str
    scope_id: str
    dimension: str
    limit_value: int | None
    reserved: int
    consumed: int
    unknown_amount: int
    warned_at: datetime | None
    halted_at: datetime | None
    freshness: datetime
    version: int
    updated_at: datetime


def _decode_ledger(row: sqlite3.Row) -> BudgetLedgerRecord:
    """Decode a budget_ledgers row into BudgetLedgerRecord."""
    return BudgetLedgerRecord(
        id=row_str(row, "id"),
        scope_type=row_str(row, "scope_type"),
        scope_id=row_str(row, "scope_id"),
        dimension=row_str(row, "dimension"),
        limit_value=opt_int(row["limit_value"]),
        reserved=row_int(row, "reserved"),
        consumed=row_int(row, "consumed"),
        unknown_amount=row_int(row, "unknown_amount"),
        warned_at=opt_ms_to_dt(row["warned_at_ms"]),
        halted_at=opt_ms_to_dt(row["halted_at_ms"]),
        freshness=ms_to_dt(row_int(row, "freshness_ms")),
        version=row_int(row, "version"),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
    )


class BudgetRepository:
    """SQLite repository managing budget ledgers across hierarchical scopes."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def ensure_ledger(
        self,
        tx: WriteTransaction,
        *,
        scope_type: str,
        scope_id: str,
        dimension: str,
        limit_value: int | None,
        ledger_id: str | None = None,
        now: datetime | None = None,
    ) -> BudgetLedgerRecord:
        """Create a budget ledger row if missing, or return the existing row."""
        existing = await tx.fetch_one(
            """
            SELECT * FROM budget_ledgers
             WHERE scope_type = ? AND scope_id = ? AND dimension = ?
            """,
            (scope_type, scope_id, dimension),
        )
        if existing is not None:
            cur = _decode_ledger(existing)
            if limit_value is not None and cur.limit_value != limit_value:
                ts = datetime.now(UTC) if now is None else now
                next_ver = cur.version + 1
                await tx.execute(
                    """
                    UPDATE budget_ledgers
                       SET limit_value = ?, version = ?, updated_at_ms = ?
                     WHERE id = ?
                    """,
                    (limit_value, next_ver, dt_to_ms(ts), cur.id),
                )
                return BudgetLedgerRecord(
                    id=cur.id,
                    scope_type=cur.scope_type,
                    scope_id=cur.scope_id,
                    dimension=cur.dimension,
                    limit_value=limit_value,
                    reserved=cur.reserved,
                    consumed=cur.consumed,
                    unknown_amount=cur.unknown_amount,
                    warned_at=cur.warned_at,
                    halted_at=cur.halted_at,
                    freshness=cur.freshness,
                    version=next_ver,
                    updated_at=ts,
                )
            return cur

        bid = _prefixed_id("bdg") if ledger_id is None else ledger_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        await tx.execute(
            """
            INSERT INTO budget_ledgers (
                id, scope_type, scope_id, dimension, limit_value, reserved,
                consumed, unknown_amount, warned_at_ms, halted_at_ms,
                freshness_ms, version, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, 0, 0, 0, NULL, NULL, ?, 1, ?)
            """,
            (bid, scope_type, scope_id, dimension, limit_value, ms, ms),
        )
        return BudgetLedgerRecord(
            id=bid,
            scope_type=scope_type,
            scope_id=scope_id,
            dimension=dimension,
            limit_value=limit_value,
            reserved=0,
            consumed=0,
            unknown_amount=0,
            warned_at=None,
            halted_at=None,
            freshness=ts,
            version=1,
            updated_at=ts,
        )

    async def get_ledger(
        self, scope_type: str, scope_id: str, dimension: str
    ) -> BudgetLedgerRecord | None:
        """Fetch a single budget ledger by scope and dimension."""
        row = await self._db.fetch_one(
            """
            SELECT * FROM budget_ledgers
             WHERE scope_type = ? AND scope_id = ? AND dimension = ?
            """,
            (scope_type, scope_id, dimension),
        )
        return None if row is None else _decode_ledger(row)

    async def get_ledgers_for_scopes(
        self, scopes: Sequence[tuple[str, str]]
    ) -> list[BudgetLedgerRecord]:
        """Fetch all dimension ledgers matching any `(scope_type, scope_id)` pair."""
        if not scopes:
            return []
        pair_clauses = " OR ".join("(scope_type = ? AND scope_id = ?)" for _ in scopes)
        params: list[str] = []
        for scope_type, scope_id in scopes:
            params.extend((scope_type, scope_id))
        rows = await self._db.fetch_all(
            f"""
            SELECT * FROM budget_ledgers
             WHERE {pair_clauses}
             ORDER BY scope_type ASC, scope_id ASC, dimension ASC
            """,
            tuple(params),
        )
        return [_decode_ledger(row) for row in rows]

    async def list_ledgers(
        self,
        *,
        scope_type: str | None = None,
        scope_id: str | None = None,
        dimension: str | None = None,
    ) -> list[BudgetLedgerRecord]:
        """List budget ledgers filtered optionally by scope_type, scope_id, and dimension."""
        clauses: list[str] = []
        params: list[str] = []
        if scope_type is not None:
            clauses.append("scope_type = ?")
            params.append(scope_type)
        if scope_id is not None:
            clauses.append("scope_id = ?")
            params.append(scope_id)
        if dimension is not None:
            clauses.append("dimension = ?")
            params.append(dimension)
        where_sql = f"WHERE {' AND '.join(clauses)} " if clauses else ""
        rows = await self._db.fetch_all(
            f"""
            SELECT * FROM budget_ledgers
             {where_sql}ORDER BY scope_type ASC, scope_id ASC, dimension ASC
            """,
            tuple(params),
        )
        return [_decode_ledger(row) for row in rows]

    async def reserve_slot(
        self,
        tx: WriteTransaction,
        scope_type: str,
        scope_id: str,
        *,
        dimension: str = "slots",
        amount: int = 1,
        now: datetime | None = None,
    ) -> BudgetLedgerRecord:
        """Increment `reserved` on an existing ledger (creating unlimited row if absent)."""
        cur = await self.ensure_ledger(
            tx,
            scope_type=scope_type,
            scope_id=scope_id,
            dimension=dimension,
            limit_value=None,
            now=now,
        )
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        next_reserved = max(0, cur.reserved + amount)
        next_ver = cur.version + 1
        await tx.execute(
            """
            UPDATE budget_ledgers
               SET reserved = ?, freshness_ms = ?, version = ?, updated_at_ms = ?
             WHERE id = ?
            """,
            (next_reserved, ms, next_ver, ms, cur.id),
        )
        return BudgetLedgerRecord(
            id=cur.id,
            scope_type=cur.scope_type,
            scope_id=cur.scope_id,
            dimension=cur.dimension,
            limit_value=cur.limit_value,
            reserved=next_reserved,
            consumed=cur.consumed,
            unknown_amount=cur.unknown_amount,
            warned_at=cur.warned_at,
            halted_at=cur.halted_at,
            freshness=ts,
            version=next_ver,
            updated_at=ts,
        )

    async def release_slot(
        self,
        tx: WriteTransaction,
        scope_type: str,
        scope_id: str,
        *,
        dimension: str = "slots",
        amount: int = 1,
        now: datetime | None = None,
    ) -> BudgetLedgerRecord | None:
        """Decrement `reserved` safely (clamped at 0) when an attempt settles."""
        row = await tx.fetch_one(
            """
            SELECT * FROM budget_ledgers
             WHERE scope_type = ? AND scope_id = ? AND dimension = ?
            """,
            (scope_type, scope_id, dimension),
        )
        if row is None:
            return None
        cur = _decode_ledger(row)
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        next_reserved = max(0, cur.reserved - amount)
        next_ver = cur.version + 1
        await tx.execute(
            """
            UPDATE budget_ledgers
               SET reserved = ?, freshness_ms = ?, version = ?, updated_at_ms = ?
             WHERE id = ?
            """,
            (next_reserved, ms, next_ver, ms, cur.id),
        )
        return BudgetLedgerRecord(
            id=cur.id,
            scope_type=cur.scope_type,
            scope_id=cur.scope_id,
            dimension=cur.dimension,
            limit_value=cur.limit_value,
            reserved=next_reserved,
            consumed=cur.consumed,
            unknown_amount=cur.unknown_amount,
            warned_at=cur.warned_at,
            halted_at=cur.halted_at,
            freshness=ts,
            version=next_ver,
            updated_at=ts,
        )

    async def increment_consumed(
        self,
        tx: WriteTransaction,
        *,
        scope_type: str,
        scope_id: str,
        dimension: str,
        delta: int = 1,
        now: datetime | None = None,
    ) -> BudgetLedgerRecord:
        """Increment `consumed` for a non-token dimension such as attempts or turns."""
        cur = await self.ensure_ledger(
            tx,
            scope_type=scope_type,
            scope_id=scope_id,
            dimension=dimension,
            limit_value=None,
            now=now,
        )
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        next_consumed = max(0, cur.consumed + delta)
        next_ver = cur.version + 1
        await tx.execute(
            """
            UPDATE budget_ledgers
               SET consumed = ?, freshness_ms = ?, version = ?, updated_at_ms = ?
             WHERE id = ?
            """,
            (next_consumed, ms, next_ver, ms, cur.id),
        )
        return BudgetLedgerRecord(
            id=cur.id,
            scope_type=cur.scope_type,
            scope_id=cur.scope_id,
            dimension=cur.dimension,
            limit_value=cur.limit_value,
            reserved=cur.reserved,
            consumed=next_consumed,
            unknown_amount=cur.unknown_amount,
            warned_at=cur.warned_at,
            halted_at=cur.halted_at,
            freshness=ts,
            version=next_ver,
            updated_at=ts,
        )

    async def apply_token_delta(
        self,
        tx: WriteTransaction,
        *,
        scopes: Sequence[tuple[str, str]],
        delta_consumed: int,
        delta_unknown: int = 0,
        now: datetime | None = None,
    ) -> list[BudgetLedgerRecord]:
        """Atomically apply token consumed/unknown deltas across all specified scope ledgers."""
        if not scopes:
            return []
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        updated: list[BudgetLedgerRecord] = []
        for scope_type, scope_id in scopes:
            cur = await self.ensure_ledger(
                tx,
                scope_type=scope_type,
                scope_id=scope_id,
                dimension="tokens",
                limit_value=None,
                now=ts,
            )
            next_consumed = max(0, cur.consumed + delta_consumed)
            next_unknown = max(0, cur.unknown_amount + delta_unknown)
            next_ver = cur.version + 1
            await tx.execute(
                """
                UPDATE budget_ledgers
                   SET consumed = ?, unknown_amount = ?, freshness_ms = ?,
                       version = ?, updated_at_ms = ?
                 WHERE id = ?
                """,
                (next_consumed, next_unknown, ms, next_ver, ms, cur.id),
            )
            updated.append(
                BudgetLedgerRecord(
                    id=cur.id,
                    scope_type=cur.scope_type,
                    scope_id=cur.scope_id,
                    dimension=cur.dimension,
                    limit_value=cur.limit_value,
                    reserved=cur.reserved,
                    consumed=next_consumed,
                    unknown_amount=next_unknown,
                    warned_at=cur.warned_at,
                    halted_at=cur.halted_at,
                    freshness=ts,
                    version=next_ver,
                    updated_at=ts,
                )
            )
        return updated

    async def mark_threshold_flags(
        self,
        tx: WriteTransaction,
        *,
        scope_type: str,
        scope_id: str,
        dimension: str = "tokens",
        warned_at: datetime | None = None,
        halted_at: datetime | None = None,
        now: datetime | None = None,
    ) -> BudgetLedgerRecord | None:
        """Persist first-crossing warning or exceeded halt timestamps on a ledger."""
        row = await tx.fetch_one(
            """
            SELECT * FROM budget_ledgers
             WHERE scope_type = ? AND scope_id = ? AND dimension = ?
            """,
            (scope_type, scope_id, dimension),
        )
        if row is None:
            return None
        cur = _decode_ledger(row)
        next_warned = cur.warned_at if cur.warned_at is not None else warned_at
        next_halted = cur.halted_at if cur.halted_at is not None else halted_at
        ts = datetime.now(UTC) if now is None else now
        next_ver = cur.version + 1
        await tx.execute(
            """
            UPDATE budget_ledgers
               SET warned_at_ms = ?, halted_at_ms = ?, version = ?, updated_at_ms = ?
             WHERE id = ?
            """,
            (
                None if next_warned is None else dt_to_ms(next_warned),
                None if next_halted is None else dt_to_ms(next_halted),
                next_ver,
                dt_to_ms(ts),
                cur.id,
            ),
        )
        return BudgetLedgerRecord(
            id=cur.id,
            scope_type=cur.scope_type,
            scope_id=cur.scope_id,
            dimension=cur.dimension,
            limit_value=cur.limit_value,
            reserved=cur.reserved,
            consumed=cur.consumed,
            unknown_amount=cur.unknown_amount,
            warned_at=next_warned,
            halted_at=next_halted,
            freshness=cur.freshness,
            version=next_ver,
            updated_at=ts,
        )
