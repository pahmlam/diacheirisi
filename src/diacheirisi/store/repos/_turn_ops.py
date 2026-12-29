"""Turn and item persistence operations mixed into RuntimeRepository."""

from datetime import UTC, datetime

from diacheirisi.schemas.enums import TurnStatus
from diacheirisi.schemas.errors import NotFoundError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import dt_to_ms, row_str
from diacheirisi.store.database import Database, WriteTransaction
from diacheirisi.store.repos._runtime_models import (
    ItemRecord,
    TurnRecord,
    decode_item,
    decode_turn,
)


class TurnItemOps:
    """Mixin implementing turn and item SQLite operations."""

    _db: Database

    async def create_turn(
        self,
        tx: WriteTransaction,
        *,
        thread_id: str,
        input_hash: str,
        attempt_id: str | None = None,
        turn_kind: str = "managed",
        codex_turn_id: str | None = None,
        raw_status: str = "start_requested",
        normalized_status: TurnStatus = TurnStatus.START_REQUESTED,
        turn_id: str | None = None,
        started_at: datetime | None = None,
    ) -> TurnRecord:
        """Persist a new turn row for a managed attempt or supervisor/native-child role."""
        tid = new_ulid("trn") if turn_id is None else turn_id
        ts = datetime.now(UTC) if started_at is None else started_at
        await tx.execute(
            """
            INSERT INTO turns (
                id, thread_id, attempt_id, turn_kind, codex_turn_id, raw_status,
                normalized_status, started_at_ms, ended_at_ms, input_hash
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, ?)
            """,
            (
                tid,
                thread_id,
                attempt_id,
                turn_kind,
                codex_turn_id,
                raw_status,
                normalized_status.value,
                dt_to_ms(ts),
                input_hash,
            ),
        )
        return TurnRecord(
            id=tid,
            thread_id=thread_id,
            attempt_id=attempt_id,
            codex_turn_id=codex_turn_id,
            raw_status=raw_status,
            normalized_status=normalized_status,
            started_at=ts,
            ended_at=None,
            input_hash=input_hash,
            turn_kind=turn_kind,
        )

    async def get_turn(self, turn_id: str) -> TurnRecord | None:
        """Fetch a turn by internal ID."""
        row = await self._db.fetch_one("SELECT * FROM turns WHERE id = ?", (turn_id,))
        return None if row is None else decode_turn(row)

    async def get_turn_by_codex_id(self, thread_id: str, codex_turn_id: str) -> TurnRecord | None:
        """Fetch a turn by internal thread ID and Codex turn ID."""
        row = await self._db.fetch_one(
            "SELECT * FROM turns WHERE thread_id = ? AND codex_turn_id = ?",
            (thread_id, codex_turn_id),
        )
        return None if row is None else decode_turn(row)

    async def list_turns_for_attempt(self, attempt_id: str) -> list[TurnRecord]:
        """List turns belonging to an attempt ordered chronologically."""
        rows = await self._db.fetch_all(
            "SELECT * FROM turns WHERE attempt_id = ? ORDER BY started_at_ms ASC",
            (attempt_id,),
        )
        return [decode_turn(row) for row in rows]

    async def update_turn_status(
        self,
        tx: WriteTransaction,
        turn_id: str,
        *,
        raw_status: str,
        normalized_status: TurnStatus,
        codex_turn_id: str | None = None,
        ended_at: datetime | None = None,
    ) -> TurnRecord:
        """Update a turn's Codex ID, raw status, normalized status, and optional end time."""
        row = await tx.fetch_one("SELECT * FROM turns WHERE id = ?", (turn_id,))
        if row is None:
            raise NotFoundError(f"Turn '{turn_id}' not found")
        current = decode_turn(row)
        next_codex_id = current.codex_turn_id if codex_turn_id is None else codex_turn_id
        next_ended = current.ended_at if ended_at is None else ended_at
        await tx.execute(
            """
            UPDATE turns
               SET codex_turn_id = ?, raw_status = ?, normalized_status = ?, ended_at_ms = ?
             WHERE id = ?
            """,
            (
                next_codex_id,
                raw_status,
                normalized_status.value,
                None if next_ended is None else dt_to_ms(next_ended),
                turn_id,
            ),
        )
        return TurnRecord(
            id=current.id,
            thread_id=current.thread_id,
            attempt_id=current.attempt_id,
            codex_turn_id=next_codex_id,
            raw_status=raw_status,
            normalized_status=normalized_status,
            started_at=current.started_at,
            ended_at=next_ended,
            input_hash=current.input_hash,
            turn_kind=current.turn_kind,
        )

    async def upsert_item(
        self,
        tx: WriteTransaction,
        *,
        turn_id: str,
        native_item_id: str | None,
        item_type: str,
        status: str,
        summary: str,
        artifact_ref: str | None = None,
        item_id: str | None = None,
        now: datetime | None = None,
    ) -> ItemRecord:
        """Insert or update an item record uniquely identified by (turn_id, native_item_id)."""
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        if native_item_id is not None:
            existing = await tx.fetch_one(
                "SELECT * FROM items WHERE turn_id = ? AND native_item_id = ?",
                (turn_id, native_item_id),
            )
            if existing is not None:
                iid = row_str(existing, "id")
                await tx.execute(
                    """
                    UPDATE items
                       SET status = ?, summary = ?, artifact_ref = COALESCE(?, artifact_ref),
                           updated_at_ms = ?
                     WHERE id = ?
                    """,
                    (status, summary, artifact_ref, ms, iid),
                )
                row = await tx.fetch_one("SELECT * FROM items WHERE id = ?", (iid,))
                assert row is not None
                return decode_item(row)
        iid = new_ulid("itm") if item_id is None else item_id
        await tx.execute(
            """
            INSERT INTO items (
                id, turn_id, native_item_id, item_type, status, summary,
                artifact_ref, created_at_ms, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (iid, turn_id, native_item_id, item_type, status, summary, artifact_ref, ms, ms),
        )
        return ItemRecord(
            id=iid,
            turn_id=turn_id,
            native_item_id=native_item_id,
            item_type=item_type,
            status=status,
            summary=summary,
            artifact_ref=artifact_ref,
            created_at=ts,
            updated_at=ts,
        )

    async def list_items_for_turn(self, turn_id: str) -> list[ItemRecord]:
        """List all items recorded under a turn ordered chronologically."""
        rows = await self._db.fetch_all(
            "SELECT * FROM items WHERE turn_id = ? ORDER BY created_at_ms ASC",
            (turn_id,),
        )
        return [decode_item(row) for row in rows]
