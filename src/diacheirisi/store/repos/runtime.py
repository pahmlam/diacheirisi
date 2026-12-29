"""Typed repository for runtime hosts, connections, threads, bindings, turns, and items."""

from datetime import UTC, datetime

from diacheirisi.schemas.enums import RuntimeHostMode
from diacheirisi.schemas.errors import NotFoundError, StateConflictError, StorageError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import (
    dt_to_ms,
    dumps_json,
    is_integrity_error,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, WriteTransaction
from diacheirisi.store.repos._runtime_models import (
    ConnectionRecord,
    ItemRecord,
    RuntimeHostRecord,
    ThreadBindingRecord,
    ThreadRecord,
    TurnRecord,
    decode_binding,
    decode_connection,
    decode_host,
    decode_thread,
)
from diacheirisi.store.repos._turn_ops import TurnItemOps

__all__ = [
    "ConnectionRecord",
    "ItemRecord",
    "RuntimeHostRecord",
    "RuntimeRepository",
    "ThreadBindingRecord",
    "ThreadRecord",
    "TurnRecord",
]


class RuntimeRepository(TurnItemOps):
    """SQLite repository for runtime hosts, connections, threads, bindings, turns, and items."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def create_runtime_host(
        self,
        tx: WriteTransaction,
        *,
        mode: RuntimeHostMode,
        binary_version: str,
        protocol_fingerprint: str,
        pid: int | None,
        socket_path: str | None,
        ownership_nonce: str,
        account_scope: str,
        health: str = "HEALTHY",
        process_start_time_ticks: str | None = None,
        stopped_at: datetime | None = None,
        host_id: str | None = None,
        started_at: datetime | None = None,
    ) -> RuntimeHostRecord:
        """Persist a new Codex App Server runtime host process record."""
        hid = new_ulid("host") if host_id is None else host_id
        ts = datetime.now(UTC) if started_at is None else started_at
        stopped_ms = None if stopped_at is None else dt_to_ms(stopped_at)
        await tx.execute(
            """
            INSERT INTO runtime_hosts (
                id, mode, binary_version, protocol_fingerprint, pid,
                started_at_ms, socket_path, ownership_nonce, account_scope,
                health, process_start_time_ticks, stopped_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                hid,
                mode.value,
                binary_version,
                protocol_fingerprint,
                pid,
                dt_to_ms(ts),
                socket_path,
                ownership_nonce,
                account_scope,
                health,
                process_start_time_ticks,
                stopped_ms,
            ),
        )
        return RuntimeHostRecord(
            id=hid,
            mode=mode,
            binary_version=binary_version,
            protocol_fingerprint=protocol_fingerprint,
            pid=pid,
            started_at=ts,
            socket_path=socket_path,
            ownership_nonce=ownership_nonce,
            account_scope=account_scope,
            health=health,
            process_start_time_ticks=process_start_time_ticks,
            stopped_at=stopped_at,
        )

    async def get_runtime_host(self, host_id: str) -> RuntimeHostRecord | None:
        """Fetch a runtime host record by ID."""
        row = await self._db.fetch_one("SELECT * FROM runtime_hosts WHERE id = ?", (host_id,))
        return None if row is None else decode_host(row)

    async def find_latest_detached_host(
        self, *, account_scope: str | None = None
    ) -> RuntimeHostRecord | None:
        """Find the most recent active detached-socket runtime host, optionally scoped."""
        if account_scope is not None:
            row = await self._db.fetch_one(
                """
                SELECT * FROM runtime_hosts
                 WHERE mode = 'detached-socket'
                   AND stopped_at_ms IS NULL
                   AND health <> 'STOPPED'
                   AND account_scope = ?
                 ORDER BY started_at_ms DESC, id DESC
                 LIMIT 1
                """,
                (account_scope,),
            )
        else:
            row = await self._db.fetch_one(
                """
                SELECT * FROM runtime_hosts
                 WHERE mode = 'detached-socket'
                   AND stopped_at_ms IS NULL
                   AND health <> 'STOPPED'
                 ORDER BY started_at_ms DESC, id DESC
                 LIMIT 1
                """
            )
        return None if row is None else decode_host(row)

    async def update_runtime_host_health(
        self,
        tx: WriteTransaction,
        host_id: str,
        *,
        health: str,
    ) -> None:
        """Update health status for a runtime host."""
        cursor = await tx.execute(
            "UPDATE runtime_hosts SET health = ? WHERE id = ?",
            (health, host_id),
        )
        if cursor.rowcount == 0:
            raise NotFoundError(f"Runtime host '{host_id}' not found")

    async def mark_runtime_host_stopped(
        self,
        tx: WriteTransaction,
        host_id: str,
        *,
        stopped_at: datetime | None = None,
    ) -> RuntimeHostRecord:
        """Mark a runtime host as STOPPED with an explicit stop timestamp."""
        ts = datetime.now(UTC) if stopped_at is None else stopped_at
        cursor = await tx.execute(
            "UPDATE runtime_hosts SET health = 'STOPPED', stopped_at_ms = ? WHERE id = ?",
            (dt_to_ms(ts), host_id),
        )
        if cursor.rowcount == 0:
            raise NotFoundError(f"Runtime host '{host_id}' not found")
        row = await tx.fetch_one("SELECT * FROM runtime_hosts WHERE id = ?", (host_id,))
        assert row is not None
        return decode_host(row)

    async def get_max_connection_generation(self, runtime_host_id: str) -> int:
        """Return the highest connection_generation recorded for runtime_host_id (0 if none)."""
        row = await self._db.fetch_one(
            """
            SELECT COALESCE(MAX(connection_generation), 0) AS max_gen
              FROM connections
             WHERE runtime_host_id = ?
            """,
            (runtime_host_id,),
        )
        return 0 if row is None else row_int(row, "max_gen")

    async def close_open_connections_for_host(
        self,
        tx: WriteTransaction,
        runtime_host_id: str,
        *,
        reason: str,
        closed_at: datetime | None = None,
    ) -> int:
        """Close all unclosed connection rows for runtime_host_id and return count closed."""
        ts = datetime.now(UTC) if closed_at is None else closed_at
        cursor = await tx.execute(
            """
            UPDATE connections
               SET closed_at_ms = ?, close_reason = ?
             WHERE runtime_host_id = ? AND closed_at_ms IS NULL
            """,
            (dt_to_ms(ts), reason, runtime_host_id),
        )
        return cursor.rowcount

    async def create_connection(
        self,
        tx: WriteTransaction,
        *,
        runtime_host_id: str,
        connection_generation: int,
        connection_id: str | None = None,
        opened_at: datetime | None = None,
    ) -> ConnectionRecord:
        """Record a new runtime JSON-RPC connection generation."""
        cid = new_ulid("conn") if connection_id is None else connection_id
        ts = datetime.now(UTC) if opened_at is None else opened_at
        await tx.execute(
            """
            INSERT INTO connections (
                id, runtime_host_id, connection_generation,
                opened_at_ms, closed_at_ms, close_reason
            ) VALUES (?, ?, ?, ?, NULL, NULL)
            """,
            (cid, runtime_host_id, connection_generation, dt_to_ms(ts)),
        )
        return ConnectionRecord(
            id=cid,
            runtime_host_id=runtime_host_id,
            connection_generation=connection_generation,
            opened_at=ts,
            closed_at=None,
            close_reason=None,
        )

    async def get_connection(self, connection_id: str) -> ConnectionRecord | None:
        """Fetch a runtime connection generation record by ID."""
        row = await self._db.fetch_one("SELECT * FROM connections WHERE id = ?", (connection_id,))
        return None if row is None else decode_connection(row)

    async def close_connection(
        self,
        tx: WriteTransaction,
        connection_id: str,
        *,
        reason: str,
        closed_at: datetime | None = None,
    ) -> None:
        """Mark a runtime connection closed with timestamp and reason."""
        ts = datetime.now(UTC) if closed_at is None else closed_at
        await tx.execute(
            "UPDATE connections SET closed_at_ms = ?, close_reason = ? WHERE id = ?",
            (dt_to_ms(ts), reason, connection_id),
        )

    async def upsert_thread(
        self,
        tx: WriteTransaction,
        *,
        runtime_host_ref: str,
        account_scope: str,
        codex_thread_id: str,
        origin: str = "MANAGED",
        ownership: str = "MANAGED",
        parent_thread_id: str | None = None,
        snapshot: dict[str, object] | None = None,
        agent_path: str | None = None,
        depth: int | None = None,
        parent_relation_source: str | None = None,
        freshness_at: datetime | None = None,
        completeness: str | None = None,
        usage_scope: str | None = None,
        thread_id: str | None = None,
        now: datetime | None = None,
    ) -> ThreadRecord:
        """Create or update a thread uniquely scoped by (account_scope, codex_thread_id)."""
        existing = await tx.fetch_one(
            "SELECT * FROM threads WHERE account_scope = ? AND codex_thread_id = ?",
            (account_scope, codex_thread_id),
        )
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        snap_json = None if snapshot is None else dumps_json(snapshot)
        fresh_ms = None if freshness_at is None else dt_to_ms(freshness_at)
        if existing is not None:
            tid = row_str(existing, "id")
            await tx.execute(
                """
                UPDATE threads
                   SET runtime_host_ref = ?,
                       parent_thread_id = COALESCE(?, parent_thread_id),
                       snapshot_json = COALESCE(?, snapshot_json),
                       agent_path = COALESCE(?, agent_path),
                       depth = COALESCE(?, depth),
                       parent_relation_source = COALESCE(?, parent_relation_source),
                       freshness_at_ms = COALESCE(?, freshness_at_ms),
                       completeness = COALESCE(?, completeness),
                       usage_scope = COALESCE(?, usage_scope),
                       updated_at_ms = ?
                 WHERE id = ?
                """,
                (
                    runtime_host_ref,
                    parent_thread_id,
                    snap_json,
                    agent_path,
                    depth,
                    parent_relation_source,
                    fresh_ms,
                    completeness,
                    usage_scope,
                    ms,
                    tid,
                ),
            )
            updated = await tx.fetch_one("SELECT * FROM threads WHERE id = ?", (tid,))
            assert updated is not None
            return decode_thread(updated)
        tid = new_ulid("thr") if thread_id is None else thread_id
        eff_depth = 0 if depth is None else depth
        eff_completeness = "complete" if completeness is None else completeness
        eff_scope = "self_only" if usage_scope is None else usage_scope
        await tx.execute(
            """
            INSERT INTO threads (
                id, runtime_host_ref, account_scope, codex_thread_id, origin, ownership,
                parent_thread_id, snapshot_json, agent_path, depth, parent_relation_source,
                freshness_at_ms, completeness, usage_scope, created_at_ms, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                tid,
                runtime_host_ref,
                account_scope,
                codex_thread_id,
                origin,
                ownership,
                parent_thread_id,
                snap_json,
                agent_path,
                eff_depth,
                parent_relation_source,
                fresh_ms,
                eff_completeness,
                eff_scope,
                ms,
                ms,
            ),
        )
        return ThreadRecord(
            id=tid,
            runtime_host_ref=runtime_host_ref,
            account_scope=account_scope,
            codex_thread_id=codex_thread_id,
            origin=origin,
            ownership=ownership,
            parent_thread_id=parent_thread_id,
            snapshot=snapshot,
            created_at=ts,
            updated_at=ts,
            agent_path=agent_path,
            depth=eff_depth,
            parent_relation_source=parent_relation_source,
            freshness_at=freshness_at,
            completeness=eff_completeness,
            usage_scope=eff_scope,
        )

    async def list_child_threads(self, parent_thread_id: str) -> list[ThreadRecord]:
        """List direct child threads attached to parent_thread_id ordered chronologically."""
        rows = await self._db.fetch_all(
            "SELECT * FROM threads WHERE parent_thread_id = ? ORDER BY created_at_ms ASC",
            (parent_thread_id,),
        )
        return [decode_thread(row) for row in rows]

    async def get_thread(self, thread_id: str) -> ThreadRecord | None:
        """Fetch a thread by internal ID."""
        row = await self._db.fetch_one("SELECT * FROM threads WHERE id = ?", (thread_id,))
        return None if row is None else decode_thread(row)

    async def get_thread_by_codex_id(
        self, account_scope: str, codex_thread_id: str
    ) -> ThreadRecord | None:
        """Fetch a thread by account scope and opaque Codex thread ID."""
        row = await self._db.fetch_one(
            "SELECT * FROM threads WHERE account_scope = ? AND codex_thread_id = ?",
            (account_scope, codex_thread_id),
        )
        return None if row is None else decode_thread(row)

    async def bind_thread(
        self,
        tx: WriteTransaction,
        *,
        attempt_id: str,
        thread_id: str,
        generation: int,
        bound_at: datetime | None = None,
    ) -> ThreadBindingRecord:
        """Bind a thread exclusively to an attempt, enforced by partial unique indexes."""
        bid = new_ulid("conn")
        ts = datetime.now(UTC) if bound_at is None else bound_at
        try:
            await tx.execute(
                """
                INSERT INTO thread_bindings (
                    id, attempt_id, thread_id, generation, bound_at_ms, released_at_ms
                ) VALUES (?, ?, ?, ?, ?, NULL)
                """,
                (bid, attempt_id, thread_id, generation, dt_to_ms(ts)),
            )
        except StorageError as exc:
            if is_integrity_error(exc):
                raise StateConflictError(
                    f"Thread '{thread_id}' or attempt '{attempt_id}' already has an active binding"
                ) from exc
            raise
        return ThreadBindingRecord(
            id=bid,
            attempt_id=attempt_id,
            thread_id=thread_id,
            generation=generation,
            bound_at=ts,
            released_at=None,
        )

    async def release_thread_binding(
        self,
        tx: WriteTransaction,
        attempt_id: str,
        *,
        released_at: datetime | None = None,
    ) -> None:
        """Release any active thread binding held by attempt_id."""
        ts = datetime.now(UTC) if released_at is None else released_at
        await tx.execute(
            """
            UPDATE thread_bindings
               SET released_at_ms = ?
             WHERE attempt_id = ? AND released_at_ms IS NULL
            """,
            (dt_to_ms(ts), attempt_id),
        )

    async def get_active_binding_for_attempt(self, attempt_id: str) -> ThreadBindingRecord | None:
        """Return the active thread binding for an attempt, if any."""
        row = await self._db.fetch_one(
            "SELECT * FROM thread_bindings WHERE attempt_id = ? AND released_at_ms IS NULL",
            (attempt_id,),
        )
        return None if row is None else decode_binding(row)

    async def update_thread_binding_generation(
        self,
        tx: WriteTransaction,
        attempt_id: str,
        *,
        generation: int,
    ) -> ThreadBindingRecord | None:
        """Update the connection generation on an active thread binding for attempt_id."""
        cursor = await tx.execute(
            """
            UPDATE thread_bindings
               SET generation = ?
             WHERE attempt_id = ? AND released_at_ms IS NULL
            """,
            (generation, attempt_id),
        )
        if cursor.rowcount == 0:
            return None
        row = await tx.fetch_one(
            "SELECT * FROM thread_bindings WHERE attempt_id = ? AND released_at_ms IS NULL",
            (attempt_id,),
        )
        return None if row is None else decode_binding(row)
