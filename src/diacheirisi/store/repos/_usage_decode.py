"""Internal row dataclasses and SQLite decoders for token usage records."""

import sqlite3
from dataclasses import dataclass
from datetime import datetime

from diacheirisi.schemas.domain import PromptRecord, TurnUsageRecord, UsageBreakdown
from diacheirisi.schemas.enums import (
    DispatchState,
    TurnKind,
    TurnStatus,
    UsageScopeKind,
    UsageSource,
    UsageStatus,
)
from diacheirisi.store._row_decode import (
    loads_dict,
    ms_to_dt,
    opt_float,
    opt_int,
    opt_ms_to_dt,
    opt_str,
    parse_enum,
    row_int,
    row_str,
)


@dataclass(frozen=True, slots=True)
class UsageSampleRecord:
    """Persisted raw cumulative usage counter sample."""

    sample_id: str
    account_namespace: str
    thread_id: str
    turn_id: str | None
    counter_epoch: int
    connection_generation: int
    scope: str
    raw_counter: dict[str, object]
    native_event_ref: str | None
    observed_at: datetime
    validation_state: str


@dataclass(frozen=True, slots=True)
class UsageRevisionRecord:
    """Immutable audit revision entry when turn usage is updated or corrected."""

    id: str
    turn_usage_id: str
    revision: int
    prior_values: dict[str, object]
    new_values: dict[str, object]
    evidence_refs: tuple[str, ...]
    reason: str
    created_at: datetime


@dataclass(frozen=True, slots=True)
class PromptUsageHistoryItem:
    """Joined prompt, turn, usage, and execution context row for /usage/prompts."""

    prompt_id: str
    submitted_at: datetime
    project_id: str | None
    run_id: str | None
    task_id: str | None
    attempt_id: str | None
    agent_id: str | None
    agent_label: str
    agent_role: str | None
    source: str
    input_kind: str
    prompt_hash: str
    redacted_preview_ref: str | None
    redacted_preview_sha256: str | None
    thread_id: str | None
    parent_thread_id: str | None
    turn_id: str | None
    turn_kind: TurnKind
    turn_status: TurnStatus | None
    usage_id: str | None
    usage_status: UsageStatus
    usage_source: UsageSource
    usage_scope: UsageScopeKind
    parent_turn_usage_id: str | None
    shared_turn_usage: bool
    counter_epoch: int | None
    revision: int | None
    baseline_sample_id: str | None
    end_sample_id: str | None
    model: str | None
    effort: str | None
    breakdown: UsageBreakdown
    coverage_reason: str | None
    observed_at: datetime | None


@dataclass(frozen=True, slots=True)
class PromptUsageHistoryPage:
    """Paginated prompt usage query result with total matching row count."""

    items: tuple[PromptUsageHistoryItem, ...]
    total_count: int


@dataclass(frozen=True, slots=True)
class AnalyticsUsageRecord:
    """Windowed turn-usage record joined with thread, task, agent, and role metadata."""

    usage_id: str
    thread_id: str
    parent_thread_id: str | None
    turn_id: str
    prompt_id: str | None
    project_id: str | None
    run_id: str | None
    task_id: str | None
    attempt_id: str | None
    agent_id: str | None
    agent_label: str
    agent_role: str | None
    turn_kind: TurnKind
    turn_status: TurnStatus
    usage_status: UsageStatus
    usage_source: UsageSource
    usage_scope: UsageScopeKind
    parent_turn_usage_id: str | None
    shared_turn_usage: bool
    breakdown: UsageBreakdown
    model: str | None
    effort: str | None
    observed_at: datetime
    finalized_at: datetime | None
    started_at: datetime


def decode_prompt(row: sqlite3.Row) -> PromptRecord:
    """Decode a prompt_records row into a PromptRecord."""
    return PromptRecord(
        prompt_id=row_str(row, "prompt_id"),
        source=row_str(row, "source"),
        input_kind=row_str(row, "input_kind"),
        prompt_hash=row_str(row, "prompt_hash"),
        redacted_preview_ref=opt_str(row["redacted_preview_ref"]),
        project_id=opt_str(row["project_id"]),
        run_id=opt_str(row["run_id"]),
        task_id=opt_str(row["task_id"]),
        attempt_id=opt_str(row["attempt_id"]),
        agent_id=opt_str(row["agent_id"]),
        thread_id=opt_str(row["thread_id"]),
        turn_id=opt_str(row["turn_id"]),
        dispatch_state=parse_enum(DispatchState, row["dispatch_state"]),
        shared_turn_usage=bool(row_int(row, "shared_turn_usage")),
        submitted_at=ms_to_dt(row_int(row, "submitted_at_ms")),
    )


def decode_sample(row: sqlite3.Row) -> UsageSampleRecord:
    """Decode a usage_samples row into UsageSampleRecord."""
    return UsageSampleRecord(
        sample_id=row_str(row, "sample_id"),
        account_namespace=row_str(row, "account_namespace"),
        thread_id=row_str(row, "thread_id"),
        turn_id=opt_str(row["turn_id"]),
        counter_epoch=row_int(row, "counter_epoch"),
        connection_generation=row_int(row, "connection_generation"),
        scope=row_str(row, "scope"),
        raw_counter=loads_dict(row_str(row, "raw_counter_json")),
        native_event_ref=opt_str(row["native_event_ref"]),
        observed_at=ms_to_dt(row_int(row, "observed_at_ms")),
        validation_state=row_str(row, "validation_state"),
    )


def _decode_breakdown(row: sqlite3.Row) -> UsageBreakdown:
    """Decode token breakdown columns from a turn_usage or joined query row."""
    return UsageBreakdown(
        input_tokens=opt_int(row["input_tokens"]),
        cached_input_tokens=opt_int(row["cached_input_tokens"]),
        uncached_input_tokens=opt_int(row["uncached_input_tokens"]),
        cache_write_input_tokens=opt_int(row["cache_write_input_tokens"]),
        output_tokens=opt_int(row["output_tokens"]),
        reasoning_output_tokens=opt_int(row["reasoning_output_tokens"]),
        total_tokens=opt_int(row["total_tokens"]),
        runtime_reported_total_tokens=opt_int(row["runtime_reported_total_tokens"]),
        cache_hit_rate=opt_float(row["cache_hit_rate"]),
    )


def decode_turn_usage(row: sqlite3.Row) -> TurnUsageRecord:
    """Decode a turn_usage row into TurnUsageRecord."""
    keys = row.keys()
    return TurnUsageRecord(
        id=row_str(row, "id"),
        thread_id=row_str(row, "thread_id"),
        turn_id=row_str(row, "turn_id"),
        prompt_id=opt_str(row["prompt_id"]),
        counter_epoch=row_int(row, "counter_epoch"),
        revision=row_int(row, "revision"),
        baseline_sample_id=opt_str(row["baseline_sample_id"]),
        end_sample_id=opt_str(row["end_sample_id"]),
        breakdown=_decode_breakdown(row),
        status=parse_enum(UsageStatus, row["status"]),
        source=parse_enum(UsageSource, row["source"]),
        shared_turn_usage=bool(row_int(row, "shared_turn_usage")),
        usage_scope=(
            parse_enum(UsageScopeKind, row["usage_scope"])
            if "usage_scope" in keys and row["usage_scope"] is not None
            else UsageScopeKind.SELF_ONLY
        ),
        parent_turn_usage_id=(
            opt_str(row["parent_turn_usage_id"]) if "parent_turn_usage_id" in keys else None
        ),
        coverage_reason=opt_str(row["coverage_reason"]),
        observed_at=ms_to_dt(row_int(row, "observed_at_ms")),
        finalized_at=opt_ms_to_dt(row["finalized_at_ms"]),
    )


def decode_prompt_history_item(row: sqlite3.Row) -> PromptUsageHistoryItem:
    """Decode a joined prompt usage history row into PromptUsageHistoryItem."""
    raw_turn_status = opt_str(row["turn_status"])
    raw_turn_kind = opt_str(row["turn_kind"])
    raw_usage_source = opt_str(row["usage_source"])
    raw_usage_scope = opt_str(row["usage_scope"])
    return PromptUsageHistoryItem(
        prompt_id=row_str(row, "prompt_id"),
        submitted_at=ms_to_dt(row_int(row, "submitted_at_ms")),
        project_id=opt_str(row["project_id"]),
        run_id=opt_str(row["run_id"]),
        task_id=opt_str(row["task_id"]),
        attempt_id=opt_str(row["attempt_id"]),
        agent_id=opt_str(row["agent_id"]),
        agent_label=row_str(row, "agent_label"),
        agent_role=opt_str(row["agent_role"]),
        source=row_str(row, "source"),
        input_kind=row_str(row, "input_kind"),
        prompt_hash=row_str(row, "prompt_hash"),
        redacted_preview_ref=opt_str(row["redacted_preview_ref"]),
        redacted_preview_sha256=opt_str(row["redacted_preview_sha256"]),
        thread_id=opt_str(row["thread_id"]),
        parent_thread_id=opt_str(row["parent_thread_id"]),
        turn_id=opt_str(row["turn_id"]),
        turn_kind=(TurnKind(raw_turn_kind) if raw_turn_kind is not None else TurnKind.MANAGED),
        turn_status=None if raw_turn_status is None else TurnStatus(raw_turn_status),
        usage_id=opt_str(row["usage_id"]),
        usage_status=parse_enum(UsageStatus, row["usage_status"]),
        usage_source=(
            UsageSource(raw_usage_source) if raw_usage_source is not None else UsageSource.UNKNOWN
        ),
        usage_scope=(
            UsageScopeKind(raw_usage_scope)
            if raw_usage_scope is not None
            else UsageScopeKind.SELF_ONLY
        ),
        parent_turn_usage_id=opt_str(row["parent_turn_usage_id"]),
        shared_turn_usage=bool(row_int(row, "shared_turn_usage")),
        counter_epoch=opt_int(row["counter_epoch"]),
        revision=opt_int(row["revision"]),
        baseline_sample_id=opt_str(row["baseline_sample_id"]),
        end_sample_id=opt_str(row["end_sample_id"]),
        model=opt_str(row["model"]),
        effort=opt_str(row["effort"]),
        breakdown=_decode_breakdown(row),
        coverage_reason=opt_str(row["coverage_reason"]),
        observed_at=opt_ms_to_dt(row["observed_at_ms"]),
    )


def decode_analytics_usage(row: sqlite3.Row) -> AnalyticsUsageRecord:
    """Decode a joined analytics turn-usage row into AnalyticsUsageRecord."""
    return AnalyticsUsageRecord(
        usage_id=row_str(row, "usage_id"),
        thread_id=row_str(row, "thread_id"),
        parent_thread_id=opt_str(row["parent_thread_id"]),
        turn_id=row_str(row, "turn_id"),
        prompt_id=opt_str(row["prompt_id"]),
        project_id=opt_str(row["project_id"]),
        run_id=opt_str(row["run_id"]),
        task_id=opt_str(row["task_id"]),
        attempt_id=opt_str(row["attempt_id"]),
        agent_id=opt_str(row["agent_id"]),
        agent_label=row_str(row, "agent_label"),
        agent_role=opt_str(row["agent_role"]),
        turn_kind=parse_enum(TurnKind, row["turn_kind"]),
        turn_status=parse_enum(TurnStatus, row["turn_status"]),
        usage_status=parse_enum(UsageStatus, row["usage_status"]),
        usage_source=parse_enum(UsageSource, row["usage_source"]),
        usage_scope=parse_enum(UsageScopeKind, row["usage_scope"]),
        parent_turn_usage_id=opt_str(row["parent_turn_usage_id"]),
        shared_turn_usage=bool(row_int(row, "shared_turn_usage")),
        breakdown=_decode_breakdown(row),
        model=opt_str(row["model"]),
        effort=opt_str(row["effort"]),
        observed_at=ms_to_dt(row_int(row, "observed_at_ms")),
        finalized_at=opt_ms_to_dt(row["finalized_at_ms"]),
        started_at=ms_to_dt(row_int(row, "started_at_ms")),
    )
