"""Normalized event envelope schemas for persistence and SSE streaming (Spec §19.3)."""

from typing import Literal

from pydantic import Field

from diacheirisi.schemas._base import StrictCamelModel, UtcDatetime
from diacheirisi.schemas.enums import Severity


class EventScope(StrictCamelModel):
    """Nullable entity references correlating an event across domain and runtime layers."""

    project_id: str | None = None
    run_id: str | None = None
    task_id: str | None = None
    attempt_id: str | None = None
    agent_id: str | None = None
    runtime_host_id: str | None = None
    connection_generation: int | None = None
    thread_id: str | None = None
    turn_id: str | None = None
    item_id: str | None = None


class EventProvenance(StrictCamelModel):
    """Origin and confidence metadata attached to every emitted event."""

    method: str
    confidence: Literal["authoritative", "reported", "inferred", "reconciled"] = "reported"
    redacted: bool = True


class EventEnvelope(StrictCamelModel):
    """Canonical event envelope persisted in SQLite and streamed over SSE."""

    schema_version: Literal[1] = 1
    seq: int = Field(ge=1)
    event_id: str
    type: str = Field(min_length=1)
    source: str = Field(min_length=1)
    occurred_at: UtcDatetime
    received_at: UtcDatetime
    scope: EventScope = Field(default_factory=EventScope)
    correlation_id: str | None = None
    causation_id: str | None = None
    severity: Severity = Severity.INFO
    provenance: EventProvenance
    payload: dict[str, object] = Field(default_factory=dict)
