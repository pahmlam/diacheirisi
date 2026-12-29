"""Typed SQLite repository for external sessions, log cursors, OS notifications, and trees."""

import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import cast

from diacheirisi.schemas.analytics import (
    ExternalSessionSummary,
    ExternalSessionTurnView,
    UsageTotalsSummary,
)
from diacheirisi.schemas.enums import AlertSeverity, ExternalSessionOrigin, SessionCompleteness
from diacheirisi.schemas.errors import NotFoundError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.schemas.supervisor import OsNotificationView
from diacheirisi.store._row_decode import (
    dt_to_ms,
    dumps_json,
    loads_dict,
    ms_to_dt,
    opt_int,
    opt_ms_to_dt,
    opt_str,
    parse_enum,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, WriteTransaction
from diacheirisi.store.repos._runtime_models import ThreadRecord, decode_thread

__all__ = [
    "ExternalSessionRecord",
    "ExternalSessionRepository",
    "ObservedLogCursorRecord",
    "decode_external_session_turns",
]


@dataclass(frozen=True, slots=True)
class ExternalSessionRecord:
    """Persisted read-only IMPORTED or OBSERVED external Codex session."""

    id: str
    thread_id: str | None
    account_scope: str
    codex_thread_id: str
    origin: ExternalSessionOrigin
    source_label: str
    cwd: str | None
    title_preview: str | None
    status: str
    freshness_at: datetime
    completeness: SessionCompleteness
    completeness_reason: str | None
    turn_count: int
    observed_input_tokens: int | None
    observed_cached_tokens: int | None
    observed_output_tokens: int | None
    observed_total_tokens: int | None
    included_in_managed_quota: bool
    snapshot: dict[str, object]
    created_at: datetime
    updated_at: datetime

    def to_summary(self) -> ExternalSessionSummary:
        """Convert to API ExternalSessionSummary DTO."""
        return ExternalSessionSummary(
            id=self.id,
            thread_id=self.thread_id,
            account_scope=self.account_scope,
            codex_thread_id=self.codex_thread_id,
            origin=self.origin,
            source_label=self.source_label,
            cwd=self.cwd,
            title_preview=self.title_preview,
            status=self.status,
            freshness_at=self.freshness_at,
            completeness=self.completeness,
            completeness_reason=self.completeness_reason,
            turn_count=self.turn_count,
            observed_input_tokens=self.observed_input_tokens,
            observed_cached_tokens=self.observed_cached_tokens,
            observed_output_tokens=self.observed_output_tokens,
            observed_total_tokens=self.observed_total_tokens,
            included_in_managed_quota=self.included_in_managed_quota,
        )


@dataclass(frozen=True, slots=True)
class ObservedLogCursorRecord:
    """Incremental read-only Codex Home JSONL file tailing cursor."""

    file_path: str
    inode: int | None
    byte_offset: int
    partial_line_buffer: str
    last_event_hash: str | None
    last_seen_at: datetime
    parser_status: str
    error_detail: str | None


def _parse_opt_dt(value: object) -> datetime | None:
    """Parse an optional ISO string or epoch-ms integer from snapshot JSON."""
    if value is None:
        return None
    if isinstance(value, int):
        return ms_to_dt(value)
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
            return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
        except ValueError:
            return None
    return None


def _parse_opt_tok(value: object) -> int | None:
    """Parse an optional non-negative token integer from snapshot JSON."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return None


def decode_external_session_turns(
    snapshot: dict[str, object],
) -> tuple[ExternalSessionTurnView, ...]:
    """Decode read-only turn summaries from an external session snapshot dictionary."""
    raw_turns = snapshot.get("turns")
    if not isinstance(raw_turns, list):
        return ()
    turns: list[ExternalSessionTurnView] = []
    for idx, entry in enumerate(cast("list[object]", raw_turns), start=1):
        if not isinstance(entry, dict):
            continue
        item = {str(k): v for k, v in cast("dict[object, object]", entry).items()}
        raw_tid = item.get("turnId") or item.get("turn_id") or item.get("id")
        turn_id = opt_str(raw_tid) or f"turn-{idx}"
        status = opt_str(item.get("status")) or "unknown"
        summary = opt_str(item.get("summary") or item.get("title"))
        turns.append(
            ExternalSessionTurnView(
                turn_id=turn_id,
                status=status,
                summary=summary,
                input_tokens=_parse_opt_tok(item.get("inputTokens") or item.get("input_tokens")),
                cached_input_tokens=_parse_opt_tok(
                    item.get("cachedInputTokens") or item.get("cached_input_tokens")
                ),
                output_tokens=_parse_opt_tok(item.get("outputTokens") or item.get("output_tokens")),
                total_tokens=_parse_opt_tok(item.get("totalTokens") or item.get("total_tokens")),
                started_at=_parse_opt_dt(
                    item.get("startedAt") or item.get("started_at") or item.get("started_at_ms")
                ),
                ended_at=_parse_opt_dt(
                    item.get("endedAt") or item.get("ended_at") or item.get("ended_at_ms")
                ),
            )
        )
    return tuple(turns)


def _decode_external_session(row: sqlite3.Row) -> ExternalSessionRecord:
    """Decode an external_sessions SQLite row into ExternalSessionRecord."""
    return ExternalSessionRecord(
        id=row_str(row, "id"),
        thread_id=opt_str(row["thread_id"]),
        account_scope=row_str(row, "account_scope"),
        codex_thread_id=row_str(row, "codex_thread_id"),
        origin=parse_enum(ExternalSessionOrigin, row["origin"]),
        source_label=row_str(row, "source_label"),
        cwd=opt_str(row["cwd"]),
        title_preview=opt_str(row["title_preview"]),
        status=row_str(row, "status"),
        freshness_at=ms_to_dt(row_int(row, "freshness_at_ms")),
        completeness=parse_enum(SessionCompleteness, row["completeness"]),
        completeness_reason=opt_str(row["completeness_reason"]),
        turn_count=row_int(row, "turn_count"),
        observed_input_tokens=opt_int(row["observed_input_tokens"]),
        observed_cached_tokens=opt_int(row["observed_cached_tokens"]),
        observed_output_tokens=opt_int(row["observed_output_tokens"]),
        observed_total_tokens=opt_int(row["observed_total_tokens"]),
        included_in_managed_quota=bool(row_int(row, "included_in_managed_quota")),
        snapshot=loads_dict(row_str(row, "snapshot_json")),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
    )


def _decode_cursor(row: sqlite3.Row) -> ObservedLogCursorRecord:
    """Decode an observed_log_cursors row into ObservedLogCursorRecord."""
    return ObservedLogCursorRecord(
        file_path=row_str(row, "file_path"),
        inode=opt_int(row["inode"]),
        byte_offset=row_int(row, "byte_offset"),
        partial_line_buffer=row_str(row, "partial_line_buffer"),
        last_event_hash=opt_str(row["last_event_hash"]),
        last_seen_at=ms_to_dt(row_int(row, "last_seen_at_ms")),
        parser_status=row_str(row, "parser_status"),
        error_detail=opt_str(row["error_detail"]),
    )


def _decode_notification(row: sqlite3.Row) -> OsNotificationView:
    """Decode an os_notifications row into OsNotificationView."""
    return OsNotificationView(
        id=row_str(row, "id"),
        fingerprint=row_str(row, "fingerprint"),
        severity=parse_enum(AlertSeverity, row["severity"]),
        title=row_str(row, "title"),
        body_redacted=row_str(row, "body_redacted"),
        target_ref=opt_str(row["target_ref"]),
        dispatched_os=bool(row_int(row, "dispatched_os")),
        suppressed_reason=opt_str(row["suppressed_reason"]),
        acknowledged_at=opt_ms_to_dt(row["acknowledged_at_ms"]),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
    )


class ExternalSessionRepository:
    """Repository for external sessions, observed log cursors, OS notifications, and trees."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def upsert_external_session(
        self,
        tx: WriteTransaction,
        *,
        account_scope: str,
        codex_thread_id: str,
        origin: ExternalSessionOrigin,
        source_label: str,
        status: str,
        freshness_at: datetime,
        completeness: SessionCompleteness,
        thread_id: str | None = None,
        cwd: str | None = None,
        title_preview: str | None = None,
        completeness_reason: str | None = None,
        turn_count: int = 0,
        observed_input_tokens: int | None = None,
        observed_cached_tokens: int | None = None,
        observed_output_tokens: int | None = None,
        observed_total_tokens: int | None = None,
        included_in_managed_quota: bool = False,
        snapshot: dict[str, object] | None = None,
        session_id: str | None = None,
        now: datetime | None = None,
    ) -> ExternalSessionRecord:
        """Upsert an external session keyed by (account_scope, codex_thread_id, origin)."""
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        fresh_ms = dt_to_ms(freshness_at)
        snap = {} if snapshot is None else dict(snapshot)
        existing = await tx.fetch_one(
            """
            SELECT * FROM external_sessions
             WHERE account_scope = ? AND codex_thread_id = ? AND origin = ?
            """,
            (account_scope, codex_thread_id, origin.value),
        )
        if existing is not None:
            cur = _decode_external_session(existing)
            await tx.execute(
                """
                UPDATE external_sessions
                   SET thread_id = COALESCE(?, thread_id), source_label = ?,
                       cwd = COALESCE(?, cwd), title_preview = COALESCE(?, title_preview),
                       status = ?, freshness_at_ms = ?, completeness = ?,
                       completeness_reason = ?, turn_count = ?,
                       observed_input_tokens = ?, observed_cached_tokens = ?,
                       observed_output_tokens = ?, observed_total_tokens = ?,
                       included_in_managed_quota = ?, snapshot_json = ?, updated_at_ms = ?
                 WHERE id = ?
                """,
                (
                    thread_id,
                    source_label,
                    cwd,
                    title_preview,
                    status,
                    fresh_ms,
                    completeness.value,
                    completeness_reason,
                    turn_count,
                    observed_input_tokens,
                    observed_cached_tokens,
                    observed_output_tokens,
                    observed_total_tokens,
                    1 if included_in_managed_quota else 0,
                    dumps_json(snap),
                    ms,
                    cur.id,
                ),
            )
            updated = await tx.fetch_one("SELECT * FROM external_sessions WHERE id = ?", (cur.id,))
            assert updated is not None
            return _decode_external_session(updated)

        eid = new_ulid("ext") if session_id is None else session_id
        await tx.execute(
            """
            INSERT INTO external_sessions (
                id, thread_id, account_scope, codex_thread_id, origin, source_label,
                cwd, title_preview, status, freshness_at_ms, completeness, completeness_reason,
                turn_count, observed_input_tokens, observed_cached_tokens,
                observed_output_tokens, observed_total_tokens, included_in_managed_quota,
                snapshot_json, created_at_ms, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                eid,
                thread_id,
                account_scope,
                codex_thread_id,
                origin.value,
                source_label,
                cwd,
                title_preview,
                status,
                fresh_ms,
                completeness.value,
                completeness_reason,
                turn_count,
                observed_input_tokens,
                observed_cached_tokens,
                observed_output_tokens,
                observed_total_tokens,
                1 if included_in_managed_quota else 0,
                dumps_json(snap),
                ms,
                ms,
            ),
        )
        return ExternalSessionRecord(
            id=eid,
            thread_id=thread_id,
            account_scope=account_scope,
            codex_thread_id=codex_thread_id,
            origin=origin,
            source_label=source_label,
            cwd=cwd,
            title_preview=title_preview,
            status=status,
            freshness_at=freshness_at,
            completeness=completeness,
            completeness_reason=completeness_reason,
            turn_count=turn_count,
            observed_input_tokens=observed_input_tokens,
            observed_cached_tokens=observed_cached_tokens,
            observed_output_tokens=observed_output_tokens,
            observed_total_tokens=observed_total_tokens,
            included_in_managed_quota=included_in_managed_quota,
            snapshot=snap,
            created_at=ts,
            updated_at=ts,
        )

    async def get_external_session(self, session_id: str) -> ExternalSessionRecord | None:
        """Fetch an external session record by ID."""
        row = await self._db.fetch_one(
            "SELECT * FROM external_sessions WHERE id = ?",
            (session_id,),
        )
        return None if row is None else _decode_external_session(row)

    async def get_external_session_detail(
        self, session_id: str
    ) -> (
        tuple[ExternalSessionRecord, tuple[ExternalSessionTurnView, ...], UsageTotalsSummary] | None
    ):
        """Fetch an external session with decoded snapshot turns and usage summary."""
        rec = await self.get_external_session(session_id)
        if rec is None:
            return None
        turns = decode_external_session_turns(rec.snapshot)
        in_tok = rec.observed_input_tokens
        cached_tok = rec.observed_cached_tokens
        rate = (
            (cached_tok / in_tok)
            if (in_tok is not None and in_tok > 0 and cached_tok is not None)
            else None
        )
        uncached = (
            (in_tok - cached_tok) if (in_tok is not None and cached_tok is not None) else None
        )
        summary = UsageTotalsSummary(
            turn_count=rec.turn_count,
            input_tokens=in_tok,
            cached_input_tokens=cached_tok,
            uncached_input_tokens=uncached,
            output_tokens=rec.observed_output_tokens,
            total_tokens=rec.observed_total_tokens,
            weighted_cache_hit_rate=rate,
        )
        return rec, turns, summary

    async def list_external_sessions(
        self,
        *,
        origin: ExternalSessionOrigin | str | None = None,
    ) -> list[ExternalSessionRecord]:
        """List external sessions ordered by freshness descending, optionally filtered by origin."""
        if origin is not None:
            val = origin.value if isinstance(origin, ExternalSessionOrigin) else origin
            rows = await self._db.fetch_all(
                "SELECT * FROM external_sessions WHERE origin = ? ORDER BY freshness_at_ms DESC",
                (val,),
            )
        else:
            rows = await self._db.fetch_all(
                "SELECT * FROM external_sessions ORDER BY freshness_at_ms DESC"
            )
        return [_decode_external_session(row) for row in rows]

    async def get_cursor(self, file_path: str) -> ObservedLogCursorRecord | None:
        """Fetch an incremental observed log cursor by file path."""
        row = await self._db.fetch_one(
            "SELECT * FROM observed_log_cursors WHERE file_path = ?",
            (file_path,),
        )
        return None if row is None else _decode_cursor(row)

    async def upsert_cursor(
        self,
        tx: WriteTransaction,
        *,
        file_path: str,
        inode: int | None,
        byte_offset: int,
        partial_line_buffer: str = "",
        last_event_hash: str | None = None,
        parser_status: str = "OK",
        error_detail: str | None = None,
        last_seen_at: datetime | None = None,
    ) -> ObservedLogCursorRecord:
        """Insert or update an incremental log watcher cursor for a JSONL file."""
        ts = datetime.now(UTC) if last_seen_at is None else last_seen_at
        await tx.execute(
            """
            INSERT INTO observed_log_cursors (
                file_path, inode, byte_offset, partial_line_buffer,
                last_event_hash, last_seen_at_ms, parser_status, error_detail
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(file_path) DO UPDATE SET
                inode = excluded.inode,
                byte_offset = excluded.byte_offset,
                partial_line_buffer = excluded.partial_line_buffer,
                last_event_hash = excluded.last_event_hash,
                last_seen_at_ms = excluded.last_seen_at_ms,
                parser_status = excluded.parser_status,
                error_detail = excluded.error_detail
            """,
            (
                file_path,
                inode,
                byte_offset,
                partial_line_buffer,
                last_event_hash,
                dt_to_ms(ts),
                parser_status,
                error_detail,
            ),
        )
        return ObservedLogCursorRecord(
            file_path=file_path,
            inode=inode,
            byte_offset=byte_offset,
            partial_line_buffer=partial_line_buffer,
            last_event_hash=last_event_hash,
            last_seen_at=ts,
            parser_status=parser_status,
            error_detail=error_detail,
        )

    async def list_cursors(self) -> list[ObservedLogCursorRecord]:
        """List all persisted observed log cursors."""
        rows = await self._db.fetch_all(
            "SELECT * FROM observed_log_cursors ORDER BY last_seen_at_ms DESC"
        )
        return [_decode_cursor(row) for row in rows]

    async def record_notification(
        self,
        tx: WriteTransaction,
        *,
        fingerprint: str,
        severity: AlertSeverity,
        title: str,
        body_redacted: str,
        target_ref: str | None = None,
        dispatched_os: bool = False,
        suppressed_reason: str | None = None,
        acknowledged_at: datetime | None = None,
        notification_id: str | None = None,
        now: datetime | None = None,
    ) -> OsNotificationView:
        """Persist an OS notification dispatch or suppression audit record."""
        nid = new_ulid("ntf") if notification_id is None else notification_id
        ts = datetime.now(UTC) if now is None else now
        await tx.execute(
            """
            INSERT INTO os_notifications (
                id, fingerprint, severity, title, body_redacted, target_ref,
                dispatched_os, suppressed_reason, acknowledged_at_ms, created_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                nid,
                fingerprint,
                severity.value,
                title,
                body_redacted,
                target_ref,
                1 if dispatched_os else 0,
                suppressed_reason,
                None if acknowledged_at is None else dt_to_ms(acknowledged_at),
                dt_to_ms(ts),
            ),
        )
        return OsNotificationView(
            id=nid,
            fingerprint=fingerprint,
            severity=severity,
            title=title,
            body_redacted=body_redacted,
            target_ref=target_ref,
            dispatched_os=dispatched_os,
            suppressed_reason=suppressed_reason,
            acknowledged_at=acknowledged_at,
            created_at=ts,
        )

    async def list_recent_notifications(self, *, limit: int = 50) -> list[OsNotificationView]:
        """List recent OS notification records ordered newest-first."""
        rows = await self._db.fetch_all(
            "SELECT * FROM os_notifications ORDER BY created_at_ms DESC, id DESC LIMIT ?",
            (max(1, limit),),
        )
        return [_decode_notification(row) for row in rows]

    async def latest_for_fingerprint(self, fingerprint: str) -> OsNotificationView | None:
        """Return the most recent OS notification record matching fingerprint."""
        row = await self._db.fetch_one(
            """
            SELECT * FROM os_notifications
             WHERE fingerprint = ?
             ORDER BY created_at_ms DESC, id DESC
             LIMIT 1
            """,
            (fingerprint,),
        )
        return None if row is None else _decode_notification(row)

    async def list_child_threads(self, parent_thread_id: str) -> list[ThreadRecord]:
        """List direct child threads attached to parent_thread_id ordered chronologically."""
        rows = await self._db.fetch_all(
            "SELECT * FROM threads WHERE parent_thread_id = ? ORDER BY created_at_ms ASC",
            (parent_thread_id,),
        )
        return [decode_thread(row) for row in rows]

    async def update_thread_subagent_metadata(
        self,
        tx: WriteTransaction,
        thread_id: str,
        *,
        parent_thread_id: str | None = None,
        agent_path: str | None = None,
        depth: int | None = None,
        parent_relation_source: str | None = None,
        freshness_at: datetime | None = None,
        completeness: str | None = None,
        usage_scope: str | None = None,
        now: datetime | None = None,
    ) -> ThreadRecord:
        """Update subagent tree, freshness, completeness, and usage_scope fields on a thread."""
        row = await tx.fetch_one("SELECT * FROM threads WHERE id = ?", (thread_id,))
        if row is None:
            raise NotFoundError(f"Thread '{thread_id}' not found")
        cur = decode_thread(row)
        ts = datetime.now(UTC) if now is None else now
        next_parent = cur.parent_thread_id if parent_thread_id is None else parent_thread_id
        next_path = cur.agent_path if agent_path is None else agent_path
        next_depth = cur.depth if depth is None else depth
        next_rel = (
            cur.parent_relation_source if parent_relation_source is None else parent_relation_source
        )
        next_fresh = cur.freshness_at if freshness_at is None else freshness_at
        next_comp = cur.completeness if completeness is None else completeness
        next_scope = cur.usage_scope if usage_scope is None else usage_scope
        await tx.execute(
            """
            UPDATE threads
               SET parent_thread_id = ?, agent_path = ?, depth = ?,
                   parent_relation_source = ?, freshness_at_ms = ?,
                   completeness = ?, usage_scope = ?, updated_at_ms = ?
             WHERE id = ?
            """,
            (
                next_parent,
                next_path,
                next_depth,
                next_rel,
                None if next_fresh is None else dt_to_ms(next_fresh),
                next_comp,
                next_scope,
                dt_to_ms(ts),
                thread_id,
            ),
        )
        updated = await tx.fetch_one("SELECT * FROM threads WHERE id = ?", (thread_id,))
        assert updated is not None
        return decode_thread(updated)
