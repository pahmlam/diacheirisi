"""Read-only incremental JSONL log watcher for opt-in OBSERVED Codex sessions (AC-33)."""

from __future__ import annotations

import hashlib
import json
import os
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

import structlog

from diacheirisi.codex_adapter._wire import as_dict
from diacheirisi.codex_adapter.redactor import AdapterRedactor
from diacheirisi.schemas.enums import ExternalSessionOrigin, SessionCompleteness

_LOG = structlog.get_logger(__name__)
MAX_OBSERVED_PARTIAL_LINE_BYTES = 1_048_576
_MAX_SEEN_HASHES_PER_FILE = 2048


@dataclass(frozen=True)
class ObservedLogCursor:
    """Persisted incremental read cursor matching `observed_log_cursors` table."""

    file_path: str
    inode: int | None = None
    byte_offset: int = 0
    partial_line_buffer: str = ""
    last_event_hash: str | None = None
    last_seen_at_ms: int = 0
    parser_status: Literal["OK", "PARSE_ERROR", "ROTATED", "DISABLED"] = "OK"
    error_detail: str | None = None


@dataclass(frozen=True)
class ObservedTurnSnapshot:
    """Read-only turn summary extracted from an observed Codex session log."""

    turn_id: str
    status: str
    input_tokens: int | None = None
    cached_input_tokens: int | None = None
    output_tokens: int | None = None
    total_tokens: int | None = None
    started_at_ms: int | None = None
    ended_at_ms: int | None = None


@dataclass(frozen=True)
class ObservedSessionSnapshot:
    """Read-only OBSERVED session snapshot; never counted in managed quota (AC-33)."""

    codex_thread_id: str
    source_path: str
    origin: ExternalSessionOrigin = ExternalSessionOrigin.OBSERVED
    cwd: str | None = None
    title_preview: str | None = None
    status: str = "unknown"
    freshness_at_ms: int = 0
    completeness: SessionCompleteness = SessionCompleteness.UNKNOWN
    completeness_reason: str | None = None
    turn_count: int = 0
    observed_input_tokens: int | None = None
    observed_cached_tokens: int | None = None
    observed_output_tokens: int | None = None
    observed_total_tokens: int | None = None
    included_in_managed_quota: Literal[False] = False
    turns: tuple[ObservedTurnSnapshot, ...] = ()


@dataclass(frozen=True)
class ObservedPollResult:
    """Result returned by a single read-only poll cycle of ObservedLogWatcher."""

    sessions: tuple[ObservedSessionSnapshot, ...]
    cursors: tuple[ObservedLogCursor, ...]
    disabled: bool
    warnings: tuple[str, ...] = ()


@dataclass
class _MutableSessionState:
    """Internal per-file accumulator updated incrementally across poll cycles."""

    source_path: str
    codex_thread_id: str | None = None
    has_session_meta: bool = False
    cwd: str | None = None
    title_preview: str | None = None
    status: str = "unknown"
    freshness_at_ms: int = 0
    has_parse_error: bool = False
    error_reason: str | None = None
    consecutive_errors: int = 0
    observed_input_tokens: int | None = None
    observed_cached_tokens: int | None = None
    observed_output_tokens: int | None = None
    observed_total_tokens: int | None = None
    turns: dict[str, ObservedTurnSnapshot] = field(default_factory=dict[str, ObservedTurnSnapshot])
    active_turn_id: str | None = None
    turn_seq: int = 0


# Parse an ISO-8601 timestamp or numeric epoch value into UTC epoch milliseconds.
def _parse_timestamp_ms(value: object, fallback_ms: int) -> int:
    if isinstance(value, int) and not isinstance(value, bool):
        return value * 1000 if value < 10_000_000_000 else value
    if isinstance(value, float):
        return int(value * 1000) if value < 10_000_000_000 else int(value)
    if isinstance(value, str) and value:
        normalized = value.replace("Z", "+00:00")
        try:
            dt = datetime.fromisoformat(normalized)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return int(dt.timestamp() * 1000)
        except ValueError:
            return fallback_ms
    return fallback_ms


# Extract optional non-negative integer field checking multiple candidate keys.
def _pick_int(mapping: dict[str, object], *keys: str) -> int | None:
    for key in keys:
        val = mapping.get(key)
        if isinstance(val, int) and not isinstance(val, bool) and val >= 0:
            return val
    return None


# Extract optional non-empty string field checking multiple candidate keys.
def _pick_str(mapping: dict[str, object], *keys: str) -> str | None:
    for key in keys:
        val = mapping.get(key)
        if isinstance(val, str) and val:
            return val
    return None


class ObservedLogWatcher:
    """Strictly read-only incremental tailer over `<root>/**/*.jsonl` Codex session logs."""

    # Configure the read-only log watcher with optional persisted cursors and limits.
    def __init__(
        self,
        root: Path,
        *,
        max_partial_line_bytes: int = MAX_OBSERVED_PARTIAL_LINE_BYTES,
        max_consecutive_errors: int = 3,
        redactor: AdapterRedactor | None = None,
        initial_cursors: Sequence[ObservedLogCursor] = (),
    ) -> None:
        self._root = root
        self._max_partial_line_bytes = max(1024, max_partial_line_bytes)
        self._max_consecutive_errors = max(1, max_consecutive_errors)
        self._redactor = redactor if redactor is not None else AdapterRedactor.with_defaults()
        self._cursors: dict[str, ObservedLogCursor] = {
            cursor.file_path: cursor for cursor in initial_cursors
        }
        self._sessions: dict[str, _MutableSessionState] = {}
        self._partial_bytes: dict[str, bytes] = {}
        self._seen_hashes: dict[str, deque[str]] = {}
        self._disabled = any(c.parser_status == "DISABLED" for c in initial_cursors)

    # Return True when repeated parse/schema errors disabled the watcher.
    @property
    def is_disabled(self) -> bool:
        return self._disabled

    # Return current incremental file cursors keyed by file path.
    @property
    def cursors(self) -> dict[str, ObservedLogCursor]:
        return dict(self._cursors)

    # Scan `<root>/**/*.jsonl` read-only and return updated OBSERVED session snapshots.
    def poll(self, *, now_ms: int | None = None) -> ObservedPollResult:
        current_ms = now_ms if now_ms is not None else int(datetime.now(UTC).timestamp() * 1000)
        if self._disabled:
            return ObservedPollResult(
                sessions=(),
                cursors=tuple(self._cursors.values()),
                disabled=True,
                warnings=("ObservedLogWatcher is disabled due to prior parse errors",),
            )

        if not self._root.is_dir():
            return ObservedPollResult(
                sessions=(),
                cursors=tuple(self._cursors.values()),
                disabled=False,
            )

        resolved_root = self._root.resolve()
        warnings: list[str] = []
        updated_sessions: list[ObservedSessionSnapshot] = []
        jsonl_files = sorted(p for p in self._root.rglob("*.jsonl") if p.is_file())

        for file_path in jsonl_files:
            if not self._is_within_root(file_path, resolved_root):
                _LOG.warning(
                    "observed_watcher.outside_root_skipped",
                    path=str(file_path),
                    root=str(resolved_root),
                )
                warnings.append(f"Skipped observed log escaping root: {file_path}")
                continue
            session_snap, file_warning = self._poll_file(file_path, current_ms, resolved_root)
            if file_warning is not None:
                warnings.append(file_warning)
            if session_snap is not None:
                updated_sessions.append(session_snap)
            if self._disabled:
                break

        return ObservedPollResult(
            sessions=tuple(updated_sessions),
            cursors=tuple(self._cursors.values()),
            disabled=self._disabled,
            warnings=tuple(warnings),
        )

    # Verify a candidate file resolves inside observed_logs_root (blocking symlink escapes).
    def _is_within_root(self, candidate: Path, resolved_root: Path) -> bool:
        try:
            resolved_candidate = candidate.resolve(strict=True)
        except OSError:
            return False
        return resolved_candidate.is_relative_to(resolved_root)

    # Read new bytes from one JSONL file strictly read-only, handling rotation and truncation.
    def _poll_file(
        self,
        file_path: Path,
        now_ms: int,
        resolved_root: Path | None = None,
    ) -> tuple[ObservedSessionSnapshot | None, str | None]:
        root_dir = resolved_root if resolved_root is not None else self._root.resolve()
        try:
            resolved_path = file_path.resolve(strict=True)
        except OSError as exc:
            _LOG.warning("observed_watcher.resolve_failed", path=str(file_path), error=str(exc))
            return None, f"Failed resolving observed log {file_path}: {exc}"
        if not resolved_path.is_relative_to(root_dir):
            _LOG.warning(
                "observed_watcher.outside_root_skipped",
                path=str(file_path),
                root=str(root_dir),
            )
            return None, f"Skipped observed log escaping root: {file_path}"

        key = str(file_path)
        prev = self._cursors.get(key) or ObservedLogCursor(file_path=key)
        is_rehydrating = key not in self._sessions
        state = self._sessions.get(key) or _MutableSessionState(source_path=key)
        seen = self._seen_hashes.setdefault(key, deque(maxlen=_MAX_SEEN_HASHES_PER_FILE))

        try:
            flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(resolved_path, flags)
            try:
                handle_cm = os.fdopen(fd, "rb")
            except Exception:
                os.close(fd)
                raise
            with handle_cm as handle:
                st = os.fstat(handle.fileno())
                status: Literal["OK", "PARSE_ERROR", "ROTATED", "DISABLED"] = "OK"
                rotated_or_truncated = (
                    prev.inode is not None and st.st_ino != prev.inode
                ) or st.st_size < prev.byte_offset

                if rotated_or_truncated:
                    status = "ROTATED"
                    offset = 0
                    partial_bytes = b""
                    last_hash: str | None = None
                    seen.clear()
                    self._sessions.pop(key, None)
                    self._partial_bytes.pop(key, None)
                    state = _MutableSessionState(source_path=key)
                elif is_rehydrating and prev.byte_offset > 0:
                    if st.st_size == prev.byte_offset:
                        return None, None
                    # Reconstruct accumulated session state from byte 0 after watcher restart.
                    offset = 0
                    partial_bytes = b""
                    last_hash = None
                    seen.clear()
                    self._partial_bytes[key] = b""
                    state = _MutableSessionState(source_path=key)
                else:
                    offset = prev.byte_offset
                    partial_bytes = self._partial_bytes.get(
                        key, prev.partial_line_buffer.encode("utf-8", errors="replace")
                    )
                    last_hash = prev.last_event_hash

                handle.seek(offset)
                raw_chunk = handle.read()
        except OSError as exc:
            _LOG.warning("observed_watcher.read_failed", path=key, error=str(exc))
            return None, f"Failed reading observed log {key}: {exc}"

        if not raw_chunk and not partial_bytes:
            if rotated_or_truncated:
                self._cursors[key] = ObservedLogCursor(
                    file_path=key,
                    inode=st.st_ino,
                    byte_offset=0,
                    partial_line_buffer="",
                    last_event_hash=None,
                    last_seen_at_ms=now_ms,
                    parser_status=status,
                    error_detail=None,
                )
            return None, None

        self._sessions[key] = state

        new_offset = offset + len(raw_chunk)
        combined_bytes = partial_bytes + raw_chunk
        if b"\n" in combined_bytes:
            byte_segments = combined_bytes.split(b"\n")
            complete_byte_lines = byte_segments[:-1]
            new_partial_bytes = byte_segments[-1]
        else:
            complete_byte_lines = []
            new_partial_bytes = combined_bytes

        warning: str | None = None
        had_new_records = False
        for line_bytes in complete_byte_lines:
            if len(line_bytes) > self._max_partial_line_bytes:
                err_msg = (
                    f"Observed JSONL line exceeded {self._max_partial_line_bytes} byte cap (1 MiB)"
                )
                had_new_records = True
                status = "PARSE_ERROR"
                warning = self._record_line_error(state, key, err_msg)
                if self._disabled:
                    break
                continue

            stripped = line_bytes.decode("utf-8", errors="replace").strip()
            if not stripped:
                continue
            line_hash = hashlib.sha256(stripped.encode("utf-8")).hexdigest()
            if line_hash in seen or line_hash == last_hash:
                continue
            seen.append(line_hash)
            last_hash = line_hash
            had_new_records = True

            ok, err_msg = self._apply_line(state, stripped, now_ms)
            if ok:
                state.consecutive_errors = 0
            else:
                status = "PARSE_ERROR"
                warning = self._record_line_error(state, key, err_msg or "Parse error")
                if self._disabled:
                    break

        if not self._disabled and len(new_partial_bytes) > self._max_partial_line_bytes:
            err_msg = (
                f"Observed JSONL partial line exceeded "
                f"{self._max_partial_line_bytes} byte cap (1 MiB)"
            )
            new_partial_bytes = b""
            status = "PARSE_ERROR"
            warning = self._record_line_error(state, key, err_msg)

        self._partial_bytes[key] = new_partial_bytes
        self._cursors[key] = ObservedLogCursor(
            file_path=key,
            inode=st.st_ino,
            byte_offset=new_offset,
            partial_line_buffer=new_partial_bytes.decode("utf-8", errors="replace"),
            last_event_hash=last_hash,
            last_seen_at_ms=now_ms,
            parser_status="DISABLED" if self._disabled else status,
            error_detail=state.error_reason,
        )
        if not had_new_records and not state.has_parse_error:
            return None, warning
        return self._build_snapshot(state, file_path, now_ms), warning

    # Record a line/framing error and disable the watcher if consecutive errors reach limit.
    def _record_line_error(
        self,
        state: _MutableSessionState,
        key: str,
        err_msg: str,
    ) -> str:
        state.has_parse_error = True
        state.consecutive_errors += 1
        state.error_reason = err_msg
        if state.consecutive_errors >= self._max_consecutive_errors:
            self._disabled = True
            _LOG.warning("observed_watcher.disabled", path=key, reason=err_msg)
            return (
                f"Disabled ObservedLogWatcher after {state.consecutive_errors} "
                f"consecutive parse errors in {key}: {err_msg}"
            )
        return err_msg

    # Parse one JSONL record and update the mutable per-file session state.
    def _apply_line(
        self,
        state: _MutableSessionState,
        line: str,
        now_ms: int,
    ) -> tuple[bool, str | None]:
        try:
            parsed: object = json.loads(line)
        except json.JSONDecodeError as exc:
            return False, f"Malformed JSON in observed log: {exc}"
        rec = as_dict(parsed)
        if rec is None:
            return False, "Observed log line is not a JSON object"

        rec_type = _pick_str(rec, "type", "recordType")
        if rec_type is None:
            return False, "Observed log record missing `type`"

        payload = as_dict(rec.get("payload")) or rec
        ts_ms = _parse_timestamp_ms(rec.get("timestamp") or payload.get("timestamp"), now_ms)
        state.freshness_at_ms = max(state.freshness_at_ms, ts_ms)

        match rec_type:
            case "session_meta":
                return self._apply_session_meta(state, payload)
            case "event_msg":
                return self._apply_event_msg(state, payload, ts_ms)
            case "token_usage_record":
                return self._apply_token_usage(state, payload)
            case "response_item" | "turn_context" | "compacted":
                return True, None
            case _:
                return False, f"Unrecognized observed log record type: {rec_type}"

    # Apply `session_meta` identity, cwd, and redacted preview fields.
    def _apply_session_meta(
        self,
        state: _MutableSessionState,
        payload: dict[str, object],
    ) -> tuple[bool, str | None]:
        tid = _pick_str(payload, "id", "threadId", "sessionId")
        if tid is None:
            return False, "session_meta missing session/thread id"
        state.codex_thread_id = tid
        state.has_session_meta = True
        cwd = _pick_str(payload, "cwd")
        if cwd is not None:
            state.cwd = cwd
        preview = _pick_str(payload, "title", "preview", "name")
        if preview is not None:
            state.title_preview = self._redactor.redact_text(preview)[:240]
        if state.status == "unknown":
            state.status = "idle"
        return True, None

    # Apply `event_msg` (`task_started`, `task_complete`, `token_count`) updates.
    def _apply_event_msg(
        self,
        state: _MutableSessionState,
        payload: dict[str, object],
        ts_ms: int,
    ) -> tuple[bool, str | None]:
        ev_type = _pick_str(payload, "type", "eventType")
        if ev_type is None:
            return False, "event_msg missing event type"
        match ev_type:
            case "task_started":
                state.turn_seq += 1
                tid = _pick_str(payload, "turn_id", "turnId", "task_id", "id") or (
                    f"obs_turn_{state.turn_seq}"
                )
                state.active_turn_id = tid
                state.status = "active"
                state.turns[tid] = ObservedTurnSnapshot(
                    turn_id=tid,
                    status="inProgress",
                    started_at_ms=ts_ms,
                )
                return True, None
            case "task_complete":
                tid = _pick_str(payload, "turn_id", "turnId", "task_id", "id") or (
                    state.active_turn_id
                )
                if tid is None:
                    state.turn_seq += 1
                    tid = f"obs_turn_{state.turn_seq}"
                prev = state.turns.get(tid)
                state.turns[tid] = ObservedTurnSnapshot(
                    turn_id=tid,
                    status="completed",
                    input_tokens=prev.input_tokens if prev else None,
                    cached_input_tokens=prev.cached_input_tokens if prev else None,
                    output_tokens=prev.output_tokens if prev else None,
                    total_tokens=prev.total_tokens if prev else None,
                    started_at_ms=prev.started_at_ms if prev else None,
                    ended_at_ms=ts_ms,
                )
                if state.active_turn_id == tid:
                    state.active_turn_id = None
                state.status = "idle"
                return True, None
            case "token_count":
                return self._apply_token_usage(state, payload)
            case _:
                return True, None

    # Extract observed token counts from `token_count` or `token_usage_record` payloads.
    def _apply_token_usage(
        self,
        state: _MutableSessionState,
        payload: dict[str, object],
    ) -> tuple[bool, str | None]:
        info = as_dict(payload.get("info")) or {}
        usage = (
            as_dict(info.get("total_token_usage"))
            or as_dict(payload.get("total_token_usage"))
            or as_dict(payload.get("tokenUsage"))
            or payload
        )
        total_block = as_dict(usage.get("total")) or usage
        inp = _pick_int(total_block, "input_tokens", "inputTokens")
        cached = _pick_int(total_block, "cached_input_tokens", "cachedInputTokens")
        out = _pick_int(total_block, "output_tokens", "outputTokens")
        tot = _pick_int(total_block, "total_tokens", "totalTokens")
        if inp is None and out is None and tot is None:
            return False, "token usage payload missing numeric counters"

        state.observed_input_tokens = inp
        state.observed_cached_tokens = cached
        state.observed_output_tokens = out
        state.observed_total_tokens = (
            tot if tot is not None else (inp + out if inp is not None and out is not None else None)
        )
        last_block = as_dict(info.get("last_token_usage")) or as_dict(usage.get("last"))
        if state.active_turn_id is not None and last_block is not None:
            prev = state.turns.get(state.active_turn_id)
            if prev is not None:
                l_inp = _pick_int(last_block, "input_tokens", "inputTokens")
                l_cached = _pick_int(last_block, "cached_input_tokens", "cachedInputTokens")
                l_out = _pick_int(last_block, "output_tokens", "outputTokens")
                l_tot = _pick_int(last_block, "total_tokens", "totalTokens")
                state.turns[state.active_turn_id] = ObservedTurnSnapshot(
                    turn_id=prev.turn_id,
                    status=prev.status,
                    input_tokens=l_inp,
                    cached_input_tokens=l_cached,
                    output_tokens=l_out,
                    total_tokens=l_tot,
                    started_at_ms=prev.started_at_ms,
                    ended_at_ms=prev.ended_at_ms,
                )
        return True, None

    # Convert internal mutable state into an immutable ObservedSessionSnapshot.
    def _build_snapshot(
        self,
        state: _MutableSessionState,
        file_path: Path,
        now_ms: int,
    ) -> ObservedSessionSnapshot:
        fallback_id = f"obs_{hashlib.sha256(str(file_path).encode()).hexdigest()[:12]}"
        codex_tid = state.codex_thread_id or fallback_id
        completeness, reason = self._classify_completeness(state)
        return ObservedSessionSnapshot(
            codex_thread_id=codex_tid,
            source_path=state.source_path,
            cwd=state.cwd,
            title_preview=state.title_preview,
            status=state.status,
            freshness_at_ms=state.freshness_at_ms or now_ms,
            completeness=completeness,
            completeness_reason=reason,
            turn_count=len(state.turns),
            observed_input_tokens=state.observed_input_tokens,
            observed_cached_tokens=state.observed_cached_tokens,
            observed_output_tokens=state.observed_output_tokens,
            observed_total_tokens=state.observed_total_tokens,
            turns=tuple(state.turns.values()),
        )

    # Derive explicit SessionCompleteness and reason from parsed session signals.
    def _classify_completeness(
        self,
        state: _MutableSessionState,
    ) -> tuple[SessionCompleteness, str | None]:
        if state.has_parse_error:
            return SessionCompleteness.UNRELIABLE, state.error_reason or "Parse error in log"
        if not state.has_session_meta and state.observed_total_tokens is None and not state.turns:
            return SessionCompleteness.UNKNOWN, "No session metadata or usage observed"
        if not state.has_session_meta:
            return SessionCompleteness.PARTIAL, "Missing session_meta header (rotated/partial)"
        if state.active_turn_id is not None:
            return SessionCompleteness.PARTIAL, "Observed turn is still in progress"
        if state.observed_total_tokens is None:
            return SessionCompleteness.PARTIAL, "Token usage counters absent from observed log"
        return SessionCompleteness.COMPLETE, None
