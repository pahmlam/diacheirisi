"""Strict schemas for prompt usage history, analytics, external sessions, and thread trees."""

from typing import Literal

from pydantic import Field

from diacheirisi.schemas._base import StrictCamelModel, TokenCount, UtcDatetime
from diacheirisi.schemas.domain import UsageBreakdown
from diacheirisi.schemas.enums import (
    ExternalSessionOrigin,
    ParentRelationSource,
    SessionCompleteness,
    TurnKind,
    TurnStatus,
    UsageScopeKind,
    UsageSource,
    UsageStatus,
)

__all__ = [
    "ApprovalLoadSummary",
    "ExternalSessionSummary",
    "ExternalSessionTurnView",
    "ProcessMetricsSummary",
    "PromptUsageHistoryRow",
    "RatioMetricView",
    "ThreadTreeNodeView",
    "TurnStackedTokenBar",
    "UsageAggregateGroup",
    "UsageCoverageSummary",
    "UsageTotalsSummary",
]


class UsageCoverageSummary(StrictCamelModel):
    """Coverage counts and completeness disclosure for usage history and aggregates."""

    total_prompts: int = Field(default=0, ge=0)
    total_turns: int = Field(default=0, ge=0)
    full_turns: int = Field(default=0, ge=0)
    live_turns: int = Field(default=0, ge=0)
    partial_turns: int = Field(default=0, ge=0)
    unknown_turns: int = Field(default=0, ge=0)
    not_applicable_prompts: int = Field(default=0, ge=0)
    unknown_overlap_turns: int = Field(default=0, ge=0)
    is_complete_total: bool = True
    coverage_label: str = "full"
    reasons: tuple[str, ...] = ()


class UsageTotalsSummary(StrictCamelModel):
    """Known token totals and weighted cache hit rate over disjoint, non-shared turns."""

    turn_count: int = Field(default=0, ge=0)
    input_tokens: TokenCount | None = None
    cached_input_tokens: TokenCount | None = None
    uncached_input_tokens: TokenCount | None = None
    cache_write_input_tokens: TokenCount | None = None
    output_tokens: TokenCount | None = None
    reasoning_output_tokens: TokenCount | None = None
    total_tokens: TokenCount | None = None
    weighted_cache_hit_rate: float | None = Field(default=None, ge=0.0, le=1.0)


class PromptUsageHistoryRow(StrictCamelModel):
    """Single prompt/turn row for /api/v1/usage/prompts and UsageHistoryPage."""

    row_number: int = Field(ge=1)
    prompt_id: str
    submitted_at: UtcDatetime
    local_time_label: str
    project_id: str | None = None
    run_id: str | None = None
    task_id: str | None = None
    attempt_id: str | None = None
    agent_id: str | None = None
    agent_label: str
    source: str
    input_kind: str
    prompt_hash: str
    prompt_preview: str | None = None
    thread_id: str | None = None
    turn_id: str | None = None
    turn_kind: TurnKind = TurnKind.MANAGED
    turn_status: TurnStatus | None = None
    usage_id: str | None = None
    usage_status: UsageStatus
    usage_source: UsageSource = UsageSource.UNKNOWN
    usage_scope: UsageScopeKind = UsageScopeKind.SELF_ONLY
    shared_turn_usage: bool = False
    shared_with_row_number: int | None = None
    counter_epoch: int | None = Field(default=None, ge=0)
    revision: int | None = Field(default=None, ge=1)
    baseline_sample_id: str | None = None
    end_sample_id: str | None = None
    model: str | None = None
    effort: str | None = None
    breakdown: UsageBreakdown = Field(default_factory=UsageBreakdown)
    low_cache_hit: bool = False
    coverage_reason: str | None = None
    observed_at: UtcDatetime | None = None


class UsageAggregateGroup(StrictCamelModel):
    """Aggregated token usage and weighted cache hit grouped by agent/role/task/run/project/day."""

    group_key: str
    group_label: str
    turns_count: int = Field(default=0, ge=0)
    live_turns_count: int = Field(default=0, ge=0)
    partial_turns_count: int = Field(default=0, ge=0)
    unknown_turns_count: int = Field(default=0, ge=0)
    totals: UsageTotalsSummary
    coverage_label: str


class TurnStackedTokenBar(StrictCamelModel):
    """Full-coverage per-turn bar segments (cached + uncached + output; reasoning not stacked)."""

    turn_id: str
    prompt_id: str | None = None
    label: str
    agent_label: str
    turn_kind: TurnKind
    turn_status: TurnStatus
    usage_status: UsageStatus
    cached_input_tokens: TokenCount
    uncached_input_tokens: TokenCount
    output_tokens: TokenCount
    reasoning_output_tokens: TokenCount | None = None
    total_tokens: TokenCount
    cache_hit_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    low_cache_hit: bool = False


class RatioMetricView(StrictCamelModel):
    """Process ratio carrying explicit numerator, denominator, and None rate when denom=0."""

    numerator: int = Field(ge=0)
    denominator: int = Field(ge=0)
    rate: float | None = Field(default=None, ge=0.0, le=1.0)
    label: str


class ApprovalLoadSummary(StrictCamelModel):
    """Approval load metrics and advisory policy review suggestion (Spec §14.3)."""

    requests_count: int = Field(default=0, ge=0)
    decided_count: int = Field(default=0, ge=0)
    allow_count: int = Field(default=0, ge=0)
    deny_count: int = Field(default=0, ge=0)
    allow_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    median_wait_ms: int | None = Field(default=None, ge=0)
    max_wait_ms: int | None = Field(default=None, ge=0)
    requests_per_run: float | None = Field(default=None, ge=0.0)
    policy_review_suggested: bool = False
    policy_review_reason: str | None = None


class ProcessMetricsSummary(StrictCamelModel):
    """Workflow, queue, approval, gate, integration, and quota process metrics (Spec §12.4)."""

    queue_wait_p50_ms: int | None = Field(default=None, ge=0)
    queue_wait_p95_ms: int | None = Field(default=None, ge=0)
    approval_wait_median_ms: int | None = Field(default=None, ge=0)
    approval_wait_max_ms: int | None = Field(default=None, ge=0)
    approval_load: ApprovalLoadSummary
    retries_count: int = Field(default=0, ge=0)
    gate_pass_rate: RatioMetricView
    integration_conflict_rate: RatioMetricView
    accepted_ratio: RatioMetricView
    rate_limit_five_hour_used_percent: float | None = Field(default=None, ge=0.0, le=100.0)
    rate_limit_freshness_seconds: int | None = Field(default=None, ge=0)


class ExternalSessionSummary(StrictCamelModel):
    """Read-only IMPORTED or OBSERVED external Codex session metadata (AC-33)."""

    id: str
    thread_id: str | None = None
    account_scope: str
    codex_thread_id: str
    origin: ExternalSessionOrigin
    source_label: str
    cwd: str | None = None
    title_preview: str | None = None
    status: str
    freshness_at: UtcDatetime
    completeness: SessionCompleteness
    completeness_reason: str | None = None
    turn_count: int = Field(default=0, ge=0)
    observed_input_tokens: TokenCount | None = None
    observed_cached_tokens: TokenCount | None = None
    observed_output_tokens: TokenCount | None = None
    observed_total_tokens: TokenCount | None = None
    included_in_managed_quota: bool = False
    read_only: Literal[True] = True


class ExternalSessionTurnView(StrictCamelModel):
    """Read-only turn snapshot decoded from an external session."""

    turn_id: str
    status: str
    summary: str | None = None
    input_tokens: TokenCount | None = None
    cached_input_tokens: TokenCount | None = None
    output_tokens: TokenCount | None = None
    total_tokens: TokenCount | None = None
    started_at: UtcDatetime | None = None
    ended_at: UtcDatetime | None = None


class ThreadTreeNodeView(StrictCamelModel):
    """Verified parent-child native subagent tree node (Spec §6.5, AC-05)."""

    thread_id: str
    codex_thread_id: str
    parent_thread_id: str | None = None
    agent_path: str | None = None
    depth: int = Field(default=0, ge=0)
    parent_relation_source: ParentRelationSource | None = None
    status: str
    freshness_at: UtcDatetime | None = None
    completeness: SessionCompleteness = SessionCompleteness.COMPLETE
    usage_scope: UsageScopeKind = UsageScopeKind.SELF_ONLY
    children: tuple[ThreadTreeNodeView, ...] = ()
