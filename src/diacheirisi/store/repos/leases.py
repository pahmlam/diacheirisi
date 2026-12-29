"""Typed repository for lease acquisition, fencing, expiry, and path reservations."""

import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from diacheirisi.core.state_machines import transition_lease
from diacheirisi.schemas.enums import LeaseState
from diacheirisi.schemas.errors import (
    NotFoundError,
    StaleVersionError,
    StateConflictError,
    StorageError,
)
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import (
    dt_to_ms,
    is_integrity_error,
    ms_to_dt,
    opt_ms_to_dt,
    opt_str,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, WriteTransaction

__all__ = [
    "LeaseRecord",
    "LeaseRepository",
    "PathReservationRecord",
]


def _prefixed_id(prefix: str) -> str:
    """Generate a prefixed Crockford ULID reusing new_ulid entropy."""
    return f"{prefix}_{new_ulid('lease').split('_', 1)[1]}"


def _is_unique_constraint_error(exc: BaseException) -> bool:
    """Return True only when an IntegrityError represents a UNIQUE constraint conflict."""
    if not is_integrity_error(exc):
        return False
    cause = exc.__cause__ if isinstance(exc.__cause__, sqlite3.IntegrityError) else exc
    return "UNIQUE constraint failed" in str(cause)


@dataclass(frozen=True, slots=True)
class LeaseRecord:
    """Persisted monotonic fencing lease for an attempt, integration, or workspace."""

    id: str
    resource_type: str
    resource_key: str
    owner_id: str
    generation: int
    ttl_seconds: int
    expires_at: datetime
    renewed_at: datetime
    state: str
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class PathReservationRecord:
    """Persisted scheduler admission reservation for a canonical repository scope."""

    id: str
    lease_id: str
    run_id: str
    task_id: str
    attempt_id: str | None
    repo_identity: str
    canonical_scope: str
    access_mode: str
    override_policy_id: str | None
    state: str
    created_at: datetime
    released_at: datetime | None


def _decode_lease(row: sqlite3.Row) -> LeaseRecord:
    """Decode a SQLite leases row into LeaseRecord."""
    return LeaseRecord(
        id=row_str(row, "id"),
        resource_type=row_str(row, "resource_type"),
        resource_key=row_str(row, "resource_key"),
        owner_id=row_str(row, "owner_id"),
        generation=row_int(row, "generation"),
        ttl_seconds=row_int(row, "ttl_seconds"),
        expires_at=ms_to_dt(row_int(row, "expires_at_ms")),
        renewed_at=ms_to_dt(row_int(row, "renewed_at_ms")),
        state=row_str(row, "state"),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
    )


def _decode_reservation(row: sqlite3.Row) -> PathReservationRecord:
    """Decode a SQLite path_reservations row into PathReservationRecord."""
    return PathReservationRecord(
        id=row_str(row, "id"),
        lease_id=row_str(row, "lease_id"),
        run_id=row_str(row, "run_id"),
        task_id=row_str(row, "task_id"),
        attempt_id=opt_str(row["attempt_id"]),
        repo_identity=row_str(row, "repo_identity"),
        canonical_scope=row_str(row, "canonical_scope"),
        access_mode=row_str(row, "access_mode"),
        override_policy_id=opt_str(row["override_policy_id"]),
        state=row_str(row, "state"),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        released_at=opt_ms_to_dt(row["released_at_ms"]),
    )


class LeaseRepository:
    """SQLite repository for monotonic fencing leases and path reservations."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def acquire_lease(
        self,
        tx: WriteTransaction,
        *,
        resource_type: str,
        resource_key: str,
        owner_id: str,
        ttl_seconds: int = 60,
        lease_id: str | None = None,
        now: datetime | None = None,
    ) -> LeaseRecord:
        """Atomically allocate an ACTIVE lease with monotonic generation for a resource."""
        lid = new_ulid("lease") if lease_id is None else lease_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        expires_ms = ms + ttl_seconds * 1000
        gen_row = await tx.fetch_one(
            """
            SELECT COALESCE(MAX(generation), 0) AS max_gen
              FROM leases
             WHERE resource_type = ? AND resource_key = ?
            """,
            (resource_type, resource_key),
        )
        next_gen = (row_int(gen_row, "max_gen") if gen_row is not None else 0) + 1
        try:
            await tx.execute(
                """
                INSERT INTO leases (
                    id, resource_type, resource_key, owner_id, generation,
                    ttl_seconds, expires_at_ms, renewed_at_ms, state,
                    created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?, ?)
                """,
                (
                    lid,
                    resource_type,
                    resource_key,
                    owner_id,
                    next_gen,
                    ttl_seconds,
                    expires_ms,
                    ms,
                    ms,
                    ms,
                ),
            )
        except StorageError as exc:
            if _is_unique_constraint_error(exc):
                raise StateConflictError(
                    f"Resource '{resource_type}:{resource_key}' already holds an active lease",
                    code="RESOURCE_LEASE_HELD",
                ) from exc
            raise
        return LeaseRecord(
            id=lid,
            resource_type=resource_type,
            resource_key=resource_key,
            owner_id=owner_id,
            generation=next_gen,
            ttl_seconds=ttl_seconds,
            expires_at=ms_to_dt(expires_ms),
            renewed_at=ts,
            state="ACTIVE",
            created_at=ts,
            updated_at=ts,
        )

    async def get_lease(self, lease_id: str) -> LeaseRecord | None:
        """Fetch a lease record by ID."""
        row = await self._db.fetch_one("SELECT * FROM leases WHERE id = ?", (lease_id,))
        return None if row is None else _decode_lease(row)

    async def get_active_lease(self, resource_type: str, resource_key: str) -> LeaseRecord | None:
        """Fetch the ACTIVE or RECONCILING lease for a resource, if any."""
        row = await self._db.fetch_one(
            """
            SELECT * FROM leases
             WHERE resource_type = ? AND resource_key = ?
               AND state IN ('ACTIVE', 'RECONCILING')
            """,
            (resource_type, resource_key),
        )
        return None if row is None else _decode_lease(row)

    async def list_active_leases(self, *, resource_type: str | None = None) -> list[LeaseRecord]:
        """List all ACTIVE or RECONCILING leases, optionally filtered by resource type."""
        if resource_type is not None:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM leases
                 WHERE resource_type = ? AND state IN ('ACTIVE', 'RECONCILING')
                 ORDER BY created_at_ms ASC
                """,
                (resource_type,),
            )
        else:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM leases
                 WHERE state IN ('ACTIVE', 'RECONCILING')
                 ORDER BY created_at_ms ASC
                """
            )
        return [_decode_lease(row) for row in rows]

    async def renew_active_leases(
        self,
        tx: WriteTransaction,
        *,
        owner_ids: Sequence[str],
        now: datetime | None = None,
    ) -> list[LeaseRecord]:
        """Extend expires_at_ms for ACTIVE leases belonging to live owner_ids."""
        if not owner_ids:
            return []
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        placeholders = ", ".join("?" for _ in owner_ids)
        rows = await tx.fetch_all(
            f"""
            SELECT * FROM leases
             WHERE state = 'ACTIVE' AND owner_id IN ({placeholders})
            """,
            tuple(owner_ids),
        )
        renewed: list[LeaseRecord] = []
        for row in rows:
            cur = _decode_lease(row)
            next_expires_ms = ms + cur.ttl_seconds * 1000
            cursor = await tx.execute(
                """
                UPDATE leases
                   SET renewed_at_ms = ?, expires_at_ms = ?, updated_at_ms = ?
                 WHERE id = ? AND state = 'ACTIVE' AND generation = ?
                """,
                (ms, next_expires_ms, ms, cur.id, cur.generation),
            )
            if cursor.rowcount > 0:
                renewed.append(
                    LeaseRecord(
                        id=cur.id,
                        resource_type=cur.resource_type,
                        resource_key=cur.resource_key,
                        owner_id=cur.owner_id,
                        generation=cur.generation,
                        ttl_seconds=cur.ttl_seconds,
                        expires_at=ms_to_dt(next_expires_ms),
                        renewed_at=ts,
                        state="ACTIVE",
                        created_at=cur.created_at,
                        updated_at=ts,
                    )
                )
        return renewed

    async def mark_expired_leases_reconciling(
        self,
        tx: WriteTransaction,
        *,
        now: datetime | None = None,
    ) -> list[LeaseRecord]:
        """Transition expired ACTIVE leases to RECONCILING without releasing locks."""
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        rows = await tx.fetch_all(
            "SELECT * FROM leases WHERE state = 'ACTIVE' AND expires_at_ms <= ?",
            (ms,),
        )
        transitioned: list[LeaseRecord] = []
        for row in rows:
            cur = _decode_lease(row)
            cursor = await tx.execute(
                """
                UPDATE leases
                   SET state = 'RECONCILING', updated_at_ms = ?
                 WHERE id = ? AND state = 'ACTIVE' AND generation = ?
                """,
                (ms, cur.id, cur.generation),
            )
            if cursor.rowcount > 0:
                transitioned.append(
                    LeaseRecord(
                        id=cur.id,
                        resource_type=cur.resource_type,
                        resource_key=cur.resource_key,
                        owner_id=cur.owner_id,
                        generation=cur.generation,
                        ttl_seconds=cur.ttl_seconds,
                        expires_at=cur.expires_at,
                        renewed_at=cur.renewed_at,
                        state="RECONCILING",
                        created_at=cur.created_at,
                        updated_at=ts,
                    )
                )
        return transitioned

    async def transition_lease_state(
        self,
        tx: WriteTransaction,
        lease_id: str,
        *,
        expected_generation: int,
        state: str,
        now: datetime | None = None,
    ) -> LeaseRecord:
        """Transition a lease state while enforcing expected generation fencing."""
        row = await tx.fetch_one("SELECT * FROM leases WHERE id = ?", (lease_id,))
        if row is None:
            raise NotFoundError(f"Lease '{lease_id}' not found")
        cur = _decode_lease(row)
        if cur.generation != expected_generation:
            raise StaleVersionError(
                f"Lease '{lease_id}' generation mismatch",
                details={"expectedGeneration": expected_generation, "actual": cur.generation},
            )
        try:
            transition_lease(LeaseState(cur.state), LeaseState(state))
        except ValueError as exc:
            raise StateConflictError(
                f"Illegal lease transition '{cur.state}' -> '{state}' for '{lease_id}'"
            ) from exc
        ts = datetime.now(UTC) if now is None else now
        await tx.execute(
            """
            UPDATE leases
               SET state = ?, updated_at_ms = ?
             WHERE id = ? AND generation = ? AND state = ?
            """,
            (state, dt_to_ms(ts), lease_id, expected_generation, cur.state),
        )
        return LeaseRecord(
            id=cur.id,
            resource_type=cur.resource_type,
            resource_key=cur.resource_key,
            owner_id=cur.owner_id,
            generation=cur.generation,
            ttl_seconds=cur.ttl_seconds,
            expires_at=cur.expires_at,
            renewed_at=cur.renewed_at,
            state=state,
            created_at=cur.created_at,
            updated_at=ts,
        )

    async def release_lease(
        self,
        tx: WriteTransaction,
        lease_id: str,
        *,
        expected_generation: int,
        now: datetime | None = None,
    ) -> LeaseRecord:
        """Release a fenced lease and its active path reservations."""
        released = await self.transition_lease_state(
            tx,
            lease_id,
            expected_generation=expected_generation,
            state="RELEASED",
            now=now,
        )
        await self.release_path_reservations_for_lease(tx, lease_id, now=now)
        return released

    async def create_path_reservations(
        self,
        tx: WriteTransaction,
        *,
        lease_id: str,
        run_id: str,
        task_id: str,
        attempt_id: str | None,
        repo_identity: str,
        scopes: Sequence[str],
        access_mode: str = "write",
        override_policy_id: str | None = None,
        now: datetime | None = None,
    ) -> list[PathReservationRecord]:
        """Persist ACTIVE path reservations bound to a lease."""
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        created: list[PathReservationRecord] = []
        for scope in scopes:
            pid = _prefixed_id("pres")
            try:
                await tx.execute(
                    """
                    INSERT INTO path_reservations (
                        id, lease_id, run_id, task_id, attempt_id, repo_identity,
                        canonical_scope, access_mode, override_policy_id, state,
                        created_at_ms, released_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?, NULL)
                    """,
                    (
                        pid,
                        lease_id,
                        run_id,
                        task_id,
                        attempt_id,
                        repo_identity,
                        scope,
                        access_mode,
                        override_policy_id,
                        ms,
                    ),
                )
            except StorageError as exc:
                if _is_unique_constraint_error(exc):
                    raise StateConflictError(
                        f"Exclusive path reservation conflict on '{scope}'",
                        code="SCOPE_CONFLICT",
                    ) from exc
                raise
            created.append(
                PathReservationRecord(
                    id=pid,
                    lease_id=lease_id,
                    run_id=run_id,
                    task_id=task_id,
                    attempt_id=attempt_id,
                    repo_identity=repo_identity,
                    canonical_scope=scope,
                    access_mode=access_mode,
                    override_policy_id=override_policy_id,
                    state="ACTIVE",
                    created_at=ts,
                    released_at=None,
                )
            )
        return created

    async def list_active_path_reservations(
        self, repo_identity: str
    ) -> list[PathReservationRecord]:
        """List all ACTIVE path reservations for a Git repository common-dir identity."""
        rows = await self._db.fetch_all(
            """
            SELECT * FROM path_reservations
             WHERE repo_identity = ? AND state = 'ACTIVE'
             ORDER BY created_at_ms ASC
            """,
            (repo_identity,),
        )
        return [_decode_reservation(row) for row in rows]

    async def release_path_reservations_for_attempt(
        self,
        tx: WriteTransaction,
        attempt_id: str,
        *,
        now: datetime | None = None,
    ) -> int:
        """Release all ACTIVE path reservations owned by attempt_id."""
        ts = datetime.now(UTC) if now is None else now
        cursor = await tx.execute(
            """
            UPDATE path_reservations
               SET state = 'RELEASED', released_at_ms = ?
             WHERE attempt_id = ? AND state = 'ACTIVE'
            """,
            (dt_to_ms(ts), attempt_id),
        )
        return cursor.rowcount

    async def release_path_reservations_for_lease(
        self,
        tx: WriteTransaction,
        lease_id: str,
        *,
        now: datetime | None = None,
    ) -> int:
        """Release all ACTIVE path reservations bound to lease_id."""
        ts = datetime.now(UTC) if now is None else now
        cursor = await tx.execute(
            """
            UPDATE path_reservations
               SET state = 'RELEASED', released_at_ms = ?
             WHERE lease_id = ? AND state = 'ACTIVE'
            """,
            (dt_to_ms(ts), lease_id),
        )
        return cursor.rowcount
