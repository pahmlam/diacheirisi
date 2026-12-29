"""Event collector pipeline, bounded SSE subscriber queues, and stream.gap handling."""

from __future__ import annotations

import asyncio
import json
from collections import deque
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Literal

import structlog

from diacheirisi.core.redaction import redact_mapping
from diacheirisi.schemas.enums import Severity
from diacheirisi.schemas.events import EventEnvelope, EventProvenance, EventScope
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store.database import Database, WriteTransaction
from diacheirisi.store.repos.events import EventRepository

_LOG = structlog.get_logger(__name__)

_DEFAULT_SUBSCRIBER_QUEUE_SIZE = 256
_DEFAULT_SEEN_ID_CAP = 10_000


def _to_confidence(raw: str) -> Literal["authoritative", "reported", "inferred", "reconciled"]:
    """Narrow a provenance confidence string to its exact Literal type."""
    if raw == "authoritative":
        return "authoritative"
    if raw == "inferred":
        return "inferred"
    if raw == "reconciled":
        return "reconciled"
    return "reported"


def _is_delta_event(event_type: str) -> bool:
    """Return True if event_type is a coalescible streaming delta event."""
    # Spec §19.3 / AC-22: only delta items may be coalesced; lifecycle/approval/audit never drop.
    return event_type.endswith(".delta")


def _coalesce_delta_in_deque(
    queue: deque[EventEnvelope],
    incoming: EventEnvelope,
) -> bool:
    """Coalesce consecutive delta events for the same item/turn inside a bounded deque."""
    if not _is_delta_event(incoming.type):
        return False
    for idx in range(len(queue) - 1, -1, -1):
        existing = queue[idx]
        if (
            existing.type == incoming.type
            and existing.scope.thread_id == incoming.scope.thread_id
            and existing.scope.turn_id == incoming.scope.turn_id
            and existing.scope.item_id == incoming.scope.item_id
        ):
            merged_payload = dict(existing.payload)
            prev_delta = merged_payload.get("delta")
            new_delta = incoming.payload.get("delta")
            if isinstance(prev_delta, str) and isinstance(new_delta, str):
                merged_payload["delta"] = prev_delta + new_delta
            else:
                merged_payload.update(incoming.payload)
            del queue[idx]
            queue.append(incoming.model_copy(update={"payload": merged_payload}))
            return True
    return False


def _drop_oldest_delta_in_deque(queue: deque[EventEnvelope]) -> bool:
    """Evict the oldest delta event in queue to preserve non-delta lifecycle/audit events."""
    for idx, item in enumerate(queue):
        if _is_delta_event(item.type):
            del queue[idx]
            return True
    return False


def _empty_envelope_deque() -> deque[EventEnvelope]:
    """Create a typed empty deque for bounded SSE subscriber buffering."""
    return deque()


@dataclass(eq=False)
class _Subscriber:
    """Bounded per-client SSE queue with overflow gap tracking."""

    max_size: int
    queue: deque[EventEnvelope] = field(default_factory=_empty_envelope_deque)
    wakeup: asyncio.Event = field(default_factory=asyncio.Event)
    overflowed: bool = False
    closed: bool = False

    def push(self, envelope: EventEnvelope) -> bool:
        """Push an event into the subscriber queue, coalescing deltas before overflowing."""
        if self.closed or self.overflowed:
            return False
        if len(self.queue) < self.max_size:
            self.queue.append(envelope)
            self.wakeup.set()
            return True
        if _coalesce_delta_in_deque(self.queue, envelope):
            self.wakeup.set()
            return True
        if not _is_delta_event(envelope.type) and _drop_oldest_delta_in_deque(self.queue):
            self.queue.append(envelope)
            self.wakeup.set()
            return True
        # Queue is full of non-droppable lifecycle/approval/audit events -> signal stream.gap.
        self.overflowed = True
        self.wakeup.set()
        return False


class EventBroker:
    """Redacts, deduplicates, persists, and fans out EventEnvelopes over bounded SSE."""

    def __init__(
        self,
        db: Database,
        events_repo: EventRepository,
        *,
        max_payload_bytes: int = 1_048_576,
        subscriber_queue_size: int = _DEFAULT_SUBSCRIBER_QUEUE_SIZE,
    ) -> None:
        """Initialize the event broker bound to SQLite EventRepository."""
        self._db = db
        self._repo = events_repo
        self._max_payload_bytes = max_payload_bytes
        self._subscriber_queue_size = max(4, subscriber_queue_size)
        self._subscribers: set[_Subscriber] = set()
        self._seen_native_ids: deque[tuple[int, str]] = deque(maxlen=_DEFAULT_SEEN_ID_CAP)
        self._seen_native_set: set[tuple[int, str]] = set()
        self._current_generation: int = 0
        self._collector_overloaded: bool = False
        self._overflow_streak: int = 0
        self._min_retained_seq: int = 1

    @property
    def current_generation(self) -> int:
        """Return the highest active runtime connection generation."""
        return self._current_generation

    @property
    def collector_overloaded(self) -> bool:
        """Return True when collector backpressure halted new admission."""
        return self._collector_overloaded

    def set_current_generation(self, generation: int) -> None:
        """Advance the active runtime connection generation for stale-event filtering."""
        if generation > self._current_generation:
            self._current_generation = generation

    def set_min_retained_seq(self, min_seq: int) -> None:
        """Update minimum retained seq watermark used to detect expired SSE cursors."""
        self._min_retained_seq = max(self._min_retained_seq, min_seq)

    def clear_collector_overload(self) -> None:
        """Clear collector overload flag after queue pressure subsides."""
        self._collector_overloaded = False
        self._overflow_streak = 0

    def trigger_collector_overload(self, *, reason: str = "collector_overloaded") -> None:
        """Mark event collector overloaded so new task admission halts fail-closed."""
        if not self._collector_overloaded:
            self._collector_overloaded = True
            _LOG.error("sse.collector.overloaded", reason=reason)

    def is_stale_generation(self, connection_generation: int | None) -> bool:
        """Return True if connection_generation belongs to an older disconnected host."""
        return (
            connection_generation is not None
            and self._current_generation > 0
            and connection_generation < self._current_generation
        )

    def _check_and_mark_native_id(
        self,
        *,
        event_type: str,
        connection_generation: int | None,
        native_event_id: str | None,
    ) -> bool:
        """Return True if this non-delta native event ID was already ingested."""
        if native_event_id is None or _is_delta_event(event_type):
            # Spec §19.3: never dedupe delta items by content.
            return False
        gen = 0 if connection_generation is None else connection_generation
        key = (gen, native_event_id)
        if key in self._seen_native_set:
            return True
        if len(self._seen_native_ids) == self._seen_native_ids.maxlen:
            evicted = self._seen_native_ids.popleft()
            self._seen_native_set.discard(evicted)
        self._seen_native_ids.append(key)
        self._seen_native_set.add(key)
        return False

    def _sanitize_payload(self, payload: dict[str, object]) -> dict[str, object]:
        """Redact secrets and bound serialized payload size cleanly."""
        redacted = redact_mapping(payload)
        encoded = json.dumps(redacted, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        if len(encoded) <= self._max_payload_bytes:
            return redacted
        truncated_preview = encoded[: min(2048, self._max_payload_bytes // 4)].decode(
            "utf-8", errors="replace"
        )
        return {
            "truncated": True,
            "originalBytes": len(encoded),
            "preview": truncated_preview,
        }

    def publish_envelope(self, envelope: EventEnvelope) -> None:
        """Fan out an already-persisted EventEnvelope to active SSE subscribers."""
        overflowed_now = 0
        for sub in list(self._subscribers):
            if not sub.push(envelope) and sub.overflowed:
                overflowed_now += 1
                _LOG.warning(
                    "sse.subscriber.overflow",
                    seq=envelope.seq,
                    event_type=envelope.type,
                )
        if overflowed_now > 0:
            self._overflow_streak += overflowed_now
            # Spec §19.4 / AC-22: sustained collector overflow halts new admission fail-closed.
            if self._subscribers and overflowed_now == len(self._subscribers):
                self.trigger_collector_overload(reason="all_subscribers_overflowed")
        else:
            self._overflow_streak = 0

    async def emit_in_tx(
        self,
        tx: WriteTransaction,
        *,
        event_type: str,
        source: str,
        payload: dict[str, object],
        scope: EventScope | None = None,
        occurred_at: datetime | None = None,
        correlation_id: str | None = None,
        causation_id: str | None = None,
        severity: Severity = Severity.INFO,
        provenance_method: str = "orchestrator",
        confidence: str = "authoritative",
        native_event_id: str | None = None,
    ) -> EventEnvelope | None:
        """Redact, dedupe, and append an event inside an open DB transaction."""
        gen = scope.connection_generation if scope is not None else None
        if self._check_and_mark_native_id(
            event_type=event_type,
            connection_generation=gen,
            native_event_id=native_event_id,
        ):
            return None

        now = datetime.now(UTC)
        occ = now if occurred_at is None else occurred_at
        safe_payload = self._sanitize_payload(payload)
        provenance = EventProvenance(
            method=provenance_method,
            confidence=_to_confidence(confidence),
            redacted=True,
        )
        return await self._repo.append_event(
            tx,
            event_type=event_type,
            source=source,
            occurred_at=occ,
            received_at=now,
            provenance=provenance,
            payload=safe_payload,
            scope=scope,
            correlation_id=correlation_id,
            causation_id=causation_id,
            severity=severity,
        )

    async def emit(
        self,
        *,
        event_type: str,
        source: str,
        payload: dict[str, object],
        scope: EventScope | None = None,
        occurred_at: datetime | None = None,
        correlation_id: str | None = None,
        causation_id: str | None = None,
        severity: Severity = Severity.INFO,
        provenance_method: str = "orchestrator",
        confidence: str = "authoritative",
        native_event_id: str | None = None,
    ) -> EventEnvelope | None:
        """Persist an event in its own transaction and broadcast it to live SSE clients."""
        async with self._db.write_tx() as tx:
            envelope = await self.emit_in_tx(
                tx,
                event_type=event_type,
                source=source,
                payload=payload,
                scope=scope,
                occurred_at=occurred_at,
                correlation_id=correlation_id,
                causation_id=causation_id,
                severity=severity,
                provenance_method=provenance_method,
                confidence=confidence,
                native_event_id=native_event_id,
            )
        if envelope is not None:
            self.publish_envelope(envelope)
        return envelope

    def build_stream_gap_envelope(self, *, as_of_seq: int, reason: str) -> EventEnvelope:
        """Construct a synthetic stream.gap envelope instructing client snapshot resync."""
        now = datetime.now(UTC)
        return EventEnvelope(
            schema_version=1,
            seq=max(1, as_of_seq),
            event_id=new_ulid("evt"),
            type="stream.gap",
            source="server.sse",
            occurred_at=now,
            received_at=now,
            scope=EventScope(),
            severity=Severity.WARNING,
            provenance=EventProvenance(method="sse_broker", confidence="authoritative"),
            payload={"reason": reason, "asOfSeq": as_of_seq, "resyncRequired": True},
        )

    async def subscribe(
        self,
        *,
        last_event_id: int | None = None,
        heartbeat_seconds: float = 15.0,
    ) -> AsyncIterator[dict[str, str]]:
        """Yield SSE frames from last_event_id onward, emitting stream.gap on cursor/queue gap."""
        sub = _Subscriber(max_size=self._subscriber_queue_size)
        self._subscribers.add(sub)
        try:
            latest = await self._repo.latest_seq()
            cursor = 0 if last_event_id is None else last_event_id
            if last_event_id is not None and (
                last_event_id < self._min_retained_seq - 1 or last_event_id > latest
            ):
                gap = self.build_stream_gap_envelope(
                    as_of_seq=latest,
                    reason="cursor_expired_or_invalid",
                )
                yield {
                    "event": gap.type,
                    "id": str(latest),
                    "data": gap.model_dump_json(by_alias=True),
                }
                return

            if last_event_id is not None:
                while cursor < latest:
                    as_of, missed = await self._repo.list_events(after_seq=cursor, limit=200)
                    if not missed:
                        break
                    for env in missed:
                        cursor = env.seq
                        yield {
                            "event": env.type,
                            "id": str(env.seq),
                            "data": env.model_dump_json(by_alias=True),
                        }
                    latest = as_of

            while True:
                while sub.queue:
                    env = sub.queue.popleft()
                    if env.seq <= cursor:
                        continue
                    cursor = env.seq
                    yield {
                        "event": env.type,
                        "id": str(env.seq),
                        "data": env.model_dump_json(by_alias=True),
                    }
                if sub.overflowed:
                    as_of = await self._repo.latest_seq()
                    gap = self.build_stream_gap_envelope(
                        as_of_seq=as_of,
                        reason="subscriber_queue_overflow",
                    )
                    yield {
                        "event": gap.type,
                        "id": str(as_of),
                        "data": gap.model_dump_json(by_alias=True),
                    }
                    return
                sub.wakeup.clear()
                try:
                    await asyncio.wait_for(sub.wakeup.wait(), timeout=heartbeat_seconds)
                except TimeoutError:
                    yield {"event": "ping", "data": "{}"}
        finally:
            sub.closed = True
            self._subscribers.discard(sub)
            if self._collector_overloaded and not any(s.overflowed for s in self._subscribers):
                self.clear_collector_overload()

    def close_all_subscribers(self) -> None:
        """Close active SSE streams during server shutdown."""
        for sub in list(self._subscribers):
            sub.closed = True
            sub.wakeup.set()
