"""Helpers for detached-socket host attach, IMPORTED threads, and OBSERVED log polling."""

from __future__ import annotations

import os
import platform
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

import structlog

from diacheirisi.codex_adapter._socket_transport import (
    DetachedHostOwnershipMarker,
    verify_detached_host_ownership,
)
from diacheirisi.codex_adapter._wire import summarize_thread_snapshot_usage
from diacheirisi.codex_adapter.jsonl import MAX_JSONL_FRAME_BYTES
from diacheirisi.codex_adapter.log_watcher import ObservedLogCursor, ObservedLogWatcher
from diacheirisi.codex_adapter.protocol import CodingRuntimeAdapter, ThreadQuery
from diacheirisi.codex_adapter.socket_adapter import SocketCodexAdapter
from diacheirisi.codex_adapter.stdio_adapter import StdioCodexAdapter
from diacheirisi.schemas.analytics import ExternalSessionSummary
from diacheirisi.schemas.api import ObservedStatusResponse
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.enums import (
    CapabilityState,
    ExternalSessionOrigin,
    RuntimeHostMode,
    SessionCompleteness,
    Severity,
)
from diacheirisi.schemas.errors import SetupRequiredError, UnsupportedCapabilityError
from diacheirisi.schemas.events import EventScope
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.external_sessions import ExternalSessionRepository
from diacheirisi.store.repos.runtime import RuntimeRepository

_LOG = structlog.get_logger(__name__)


def resolve_observed_logs_root(config: DiacheirisiConfig) -> Path:
    """Resolve the Codex sessions log directory from config or CODEX_HOME."""
    if config.runtime.observed_logs_root:
        return Path(config.runtime.observed_logs_root).expanduser()
    codex_home = os.environ.get("CODEX_HOME")
    base = Path(codex_home).expanduser() if codex_home else (Path.home() / ".codex")
    return base / "sessions"


async def prepare_runtime_adapter(
    *,
    config: DiacheirisiConfig,
    data_dir: Path,
    db: Database,
    runtime_repo: RuntimeRepository,
    audit_repo: AuditRepository,
    existing_adapter: CodingRuntimeAdapter | None,
) -> tuple[CodingRuntimeAdapter, str | None, bool]:
    """Build stdio or detached adapter; return (adapter, matched_host_id, reattached)."""
    max_frame_bytes = max(
        MAX_JSONL_FRAME_BYTES,
        config.monitoring.output_max_bytes_per_item + 65_536,
    )
    if existing_adapter is not None:
        if (
            isinstance(existing_adapter, SocketCodexAdapter)
            and existing_adapter.host_marker is not None
        ):
            latest = await runtime_repo.find_latest_detached_host()
            marker = existing_adapter.host_marker
            if (
                latest is not None
                and latest.pid == marker.pid
                and latest.socket_path == marker.socket_path
                and latest.ownership_nonce == marker.ownership_nonce
            ):
                async with db.write_tx() as tx:
                    await runtime_repo.close_open_connections_for_host(
                        tx, latest.id, reason="daemon_restarted"
                    )
                return existing_adapter, latest.id, True
        return existing_adapter, None, False

    if config.runtime.host_mode is RuntimeHostMode.STDIO_CHILD:
        adapter = StdioCodexAdapter(
            binary=config.runtime.binary,
            enable_native_delegation=config.multi_agent.native_delegation_default,
            max_concurrent_threads=config.multi_agent.max_native_concurrent_threads_per_session,
            max_depth=config.multi_agent.max_native_depth,
            max_frame_bytes=max_frame_bytes,
            allow_observed_sessions=config.runtime.allow_observed_sessions,
            os_notifications_enabled=config.monitoring.os_notifications_enabled,
        )
        return adapter, None, False

    if platform.system().lower() != "linux":
        raise UnsupportedCapabilityError(
            f"detached-socket is only verified on Linux (not {platform.system().lower()})",
            details={"capability": "host.detachedSocket"},
        )

    latest_host = await runtime_repo.find_latest_detached_host()
    if latest_host is not None and latest_host.pid is not None and latest_host.socket_path:
        marker = DetachedHostOwnershipMarker(
            pid=latest_host.pid,
            process_start_time_ticks=latest_host.process_start_time_ticks or "",
            socket_path=latest_host.socket_path,
            ownership_nonce=latest_host.ownership_nonce,
            account_scope=latest_host.account_scope,
        )
        ok, mismatch_reason = verify_detached_host_ownership(marker)
        if ok:
            max_gen = await runtime_repo.get_max_connection_generation(latest_host.id)
            async with db.write_tx() as tx:
                await runtime_repo.close_open_connections_for_host(
                    tx, latest_host.id, reason="daemon_restarted"
                )
            adapter = SocketCodexAdapter(
                data_dir=data_dir,
                socket_path=Path(latest_host.socket_path),
                binary=config.runtime.binary,
                enable_native_delegation=config.multi_agent.native_delegation_default,
                max_concurrent_threads=config.multi_agent.max_native_concurrent_threads_per_session,
                max_depth=config.multi_agent.max_native_depth,
                max_frame_bytes=max_frame_bytes,
                initial_generation=max_gen,
                attach_marker=marker,
                expected_account_scope=latest_host.account_scope,
                allow_observed_sessions=config.runtime.allow_observed_sessions,
                os_notifications_enabled=config.monitoring.os_notifications_enabled,
            )
            return adapter, latest_host.id, True

        _LOG.warning(
            "runtime.detached_host_mismatch",
            host_id=latest_host.id,
            reason=mismatch_reason,
        )
        async with db.write_tx() as tx:
            await runtime_repo.mark_runtime_host_stopped(tx, latest_host.id)
            await audit_repo.append(
                tx,
                actor="system:runtime",
                action="runtime.host.reattach_rejected",
                target=latest_host.id,
                reason=mismatch_reason or "ownership_mismatch",
            )

    fresh_adapter = SocketCodexAdapter(
        data_dir=data_dir,
        binary=config.runtime.binary,
        enable_native_delegation=config.multi_agent.native_delegation_default,
        max_concurrent_threads=config.multi_agent.max_native_concurrent_threads_per_session,
        max_depth=config.multi_agent.max_native_depth,
        max_frame_bytes=max_frame_bytes,
        allow_observed_sessions=config.runtime.allow_observed_sessions,
        os_notifications_enabled=config.monitoring.os_notifications_enabled,
    )
    return fresh_adapter, None, False


async def import_external_threads_impl(
    *,
    adapter: CodingRuntimeAdapter | None,
    account_scope: str,
    db: Database,
    runtime_repo: RuntimeRepository,
    external_repo: ExternalSessionRepository,
    broker: EventBroker,
    cwd: str | None,
    limit: int,
) -> list[ExternalSessionSummary]:
    """Import read-only IMPORTED session snapshots via thread/list + thread/read (AC-33)."""
    if adapter is None:
        raise SetupRequiredError("Codex runtime is not connected")
    imported: list[ExternalSessionSummary] = []
    now = datetime.now(UTC)

    async for summary in adapter.list_threads(ThreadQuery(cwd=cwd, limit=limit)):
        existing_managed = await runtime_repo.get_thread_by_codex_id(
            account_scope, summary.ref.thread_id
        )
        if existing_managed is not None and existing_managed.origin == "MANAGED":
            continue

        snap = await adapter.read_thread(summary.ref, include_turns=True)
        usage = summarize_thread_snapshot_usage(snap)
        turns_payload = [
            {
                "turnId": t.turn_id,
                "status": t.status,
            }
            for t in snap.turns
        ]
        freshness = (
            datetime.fromtimestamp(summary.updated_at, tz=UTC)
            if summary.updated_at is not None and summary.updated_at < 10_000_000_000
            else (
                datetime.fromtimestamp(summary.updated_at / 1000.0, tz=UTC)
                if summary.updated_at is not None
                else now
            )
        )
        has_usage = usage["total_tokens"] is not None
        completeness = SessionCompleteness.COMPLETE if has_usage else SessionCompleteness.PARTIAL
        reason = None if has_usage else "Token usage counters absent from thread/read items"

        async with db.write_tx() as tx:
            rec = await external_repo.upsert_external_session(
                tx,
                account_scope=account_scope,
                codex_thread_id=snap.ref.thread_id,
                origin=ExternalSessionOrigin.IMPORTED,
                source_label="codex thread/list",
                cwd=snap.cwd or summary.cwd,
                title_preview=summary.preview,
                status=snap.status,
                freshness_at=freshness,
                completeness=completeness,
                completeness_reason=reason,
                turn_count=usage["turn_count"] or 0,
                observed_input_tokens=usage["input_tokens"],
                observed_cached_tokens=usage["cached_input_tokens"],
                observed_output_tokens=usage["output_tokens"],
                observed_total_tokens=usage["total_tokens"],
                included_in_managed_quota=False,
                snapshot={"turns": turns_payload},
                now=now,
            )
        imported.append(rec.to_summary())

    if imported:
        await broker.emit(
            event_type="session.imported",
            source="orchestrator.runtime",
            scope=EventScope(),
            payload={"count": len(imported)},
            severity=Severity.INFO,
        )
    return imported


def _normalize_parser_status(
    raw: str,
) -> Literal["OK", "PARSE_ERROR", "ROTATED", "DISABLED"]:
    """Narrow persisted parser_status text into Literal for ObservedLogCursor."""
    if raw == "PARSE_ERROR":
        return "PARSE_ERROR"
    if raw == "ROTATED":
        return "ROTATED"
    if raw == "DISABLED":
        return "DISABLED"
    return "OK"


async def build_log_watcher_from_db(
    *,
    config: DiacheirisiConfig,
    external_repo: ExternalSessionRepository,
) -> ObservedLogWatcher:
    """Create an ObservedLogWatcher seeded with persisted cursors from SQLite."""
    root = resolve_observed_logs_root(config)
    stored_cursors = await external_repo.list_cursors()
    init_cursors = [
        ObservedLogCursor(
            file_path=c.file_path,
            inode=c.inode,
            byte_offset=c.byte_offset,
            partial_line_buffer=c.partial_line_buffer,
            last_event_hash=c.last_event_hash,
            last_seen_at_ms=int(c.last_seen_at.timestamp() * 1000),
            parser_status=_normalize_parser_status(c.parser_status),
            error_detail=c.error_detail,
        )
        for c in stored_cursors
    ]
    return ObservedLogWatcher(root, initial_cursors=init_cursors)


async def poll_observed_logs_impl(
    *,
    watcher: ObservedLogWatcher,
    config: DiacheirisiConfig,
    account_scope: str,
    db: Database,
    external_repo: ExternalSessionRepository,
    broker: EventBroker,
) -> ObservedStatusResponse:
    """Execute one read-only log watcher poll, persisting cursors and OBSERVED sessions."""
    now = datetime.now(UTC)
    now_ms = int(now.timestamp() * 1000)
    result = watcher.poll(now_ms=now_ms)

    async with db.write_tx() as tx:
        for cursor in result.cursors:
            await external_repo.upsert_cursor(
                tx,
                file_path=cursor.file_path,
                inode=cursor.inode,
                byte_offset=cursor.byte_offset,
                partial_line_buffer=cursor.partial_line_buffer,
                last_event_hash=cursor.last_event_hash,
                parser_status=cursor.parser_status,
                error_detail=cursor.error_detail,
                last_seen_at=now,
            )
        for snap in result.sessions:
            turns_payload = [
                {
                    "turnId": t.turn_id,
                    "status": t.status,
                    "inputTokens": t.input_tokens,
                    "cachedInputTokens": t.cached_input_tokens,
                    "outputTokens": t.output_tokens,
                    "totalTokens": t.total_tokens,
                    "startedAt": (
                        None
                        if t.started_at_ms is None
                        else datetime.fromtimestamp(t.started_at_ms / 1000.0, tz=UTC).isoformat()
                    ),
                    "endedAt": (
                        None
                        if t.ended_at_ms is None
                        else datetime.fromtimestamp(t.ended_at_ms / 1000.0, tz=UTC).isoformat()
                    ),
                }
                for t in snap.turns
            ]
            await external_repo.upsert_external_session(
                tx,
                account_scope=account_scope,
                codex_thread_id=snap.codex_thread_id,
                origin=ExternalSessionOrigin.OBSERVED,
                source_label=snap.source_path,
                cwd=snap.cwd,
                title_preview=snap.title_preview,
                status=snap.status,
                freshness_at=datetime.fromtimestamp(snap.freshness_at_ms / 1000.0, tz=UTC),
                completeness=snap.completeness,
                completeness_reason=snap.completeness_reason,
                turn_count=snap.turn_count,
                observed_input_tokens=snap.observed_input_tokens,
                observed_cached_tokens=snap.observed_cached_tokens,
                observed_output_tokens=snap.observed_output_tokens,
                observed_total_tokens=snap.observed_total_tokens,
                included_in_managed_quota=False,
                snapshot={"turns": turns_payload, "sourcePath": snap.source_path},
                now=now,
            )

    if result.sessions:
        await broker.emit(
            event_type="session.observed.updated",
            source="orchestrator.runtime",
            scope=EventScope(),
            payload={"count": len(result.sessions), "disabled": result.disabled},
            severity=Severity.WARNING if result.disabled else Severity.INFO,
        )

    all_observed = await external_repo.list_external_sessions(origin=ExternalSessionOrigin.OBSERVED)
    parser_status = (
        "DISABLED"
        if result.disabled
        else (
            "PARSE_ERROR" if any(c.parser_status == "PARSE_ERROR" for c in result.cursors) else "OK"
        )
    )
    cap_state = (
        CapabilityState.RESTRICTED
        if result.disabled
        else (
            CapabilityState.SUPPORTED
            if config.runtime.allow_observed_sessions
            else CapabilityState.OFF
        )
    )
    return ObservedStatusResponse(
        enabled=config.runtime.allow_observed_sessions,
        capability_state=cap_state,
        logs_root=str(resolve_observed_logs_root(config)),
        parser_status=parser_status,
        files_watched=len(result.cursors),
        sessions_observed=len(all_observed),
        last_poll_at=now,
        error_detail=result.warnings[0] if result.warnings else None,
    )
