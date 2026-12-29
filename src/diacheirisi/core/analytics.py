"""Pure usage analytics, weighted cache hit, disjoint scope, approval load, and exports."""

import csv
import io
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from statistics import median
from typing import assert_never

from diacheirisi.core.redaction import redact_text
from diacheirisi.schemas.analytics import (
    ApprovalLoadSummary,
    ProcessMetricsSummary,
    PromptUsageHistoryRow,
    RatioMetricView,
    UsageCoverageSummary,
    UsageTotalsSummary,
)
from diacheirisi.schemas.api import UsageExportResponse
from diacheirisi.schemas.domain import TurnUsageRecord
from diacheirisi.schemas.enums import (
    ApprovalDecisionChoice,
    UsageScopeKind,
    UsageStatus,
)

_CSV_FORMULA_PREFIXES = ("=", "+", "-", "@", "\t", "\r")
_POLICY_REVIEW_MIN_STREAK = 20
_POLICY_REVIEW_ALLOW_RATE = 0.95
_POLICY_REVIEW_MAX_MEDIAN_MS = 3000


@dataclass(frozen=True, slots=True)
class ScopedUsageItem:
    """Turn usage record annotated with parent thread and usage_scope for disjoint sums."""

    record_id: str
    thread_id: str
    parent_thread_id: str | None
    usage_scope: UsageScopeKind
    input_tokens: int | None = None
    cached_input_tokens: int | None = None
    uncached_input_tokens: int | None = None
    cache_write_input_tokens: int | None = None
    output_tokens: int | None = None
    reasoning_output_tokens: int | None = None
    total_tokens: int | None = None
    shared_turn_usage: bool = False
    status: UsageStatus = UsageStatus.FINAL
    turn_id: str | None = None


@dataclass(frozen=True, slots=True)
class DisjointUsageTotals:
    """Disjoint parent/child usage aggregation result with completeness disclosures."""

    totals: UsageTotalsSummary
    included_record_ids: tuple[str, ...]
    excluded_descendant_count: int
    unknown_overlap_count: int
    is_complete: bool
    coverage_reasons: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ApprovalTimingSample:
    """Chronological approval timing record used to compute approval load metrics."""

    approval_id: str
    created_at_ms: int
    resolved_at_ms: int | None
    decision: ApprovalDecisionChoice | None


def _extract_cache_pair(
    item: ScopedUsageItem | TurnUsageRecord,
) -> tuple[str, bool, int | None, int | None]:
    """Extract (dedupe_key, shared_turn_usage, input_tokens, cached_input_tokens)."""
    if isinstance(item, TurnUsageRecord):
        key = f"{item.thread_id}:{item.turn_id}:{item.counter_epoch}"
        return (
            key,
            item.shared_turn_usage,
            item.breakdown.input_tokens,
            item.breakdown.cached_input_tokens,
        )
    key = f"{item.thread_id}:{item.turn_id}" if item.turn_id is not None else item.record_id
    return key, item.shared_turn_usage, item.input_tokens, item.cached_input_tokens


def compute_weighted_cache_hit(
    turns: Sequence[ScopedUsageItem | TurnUsageRecord],
) -> float | None:
    """Compute sum(cached) / sum(input) across non-shared turns, or None when input=0 (AC-55)."""
    total_input = 0
    total_cached = 0
    seen_keys: set[str] = set()
    for item in turns:
        key, is_shared, input_tok, cached_tok = _extract_cache_pair(item)
        if is_shared or key in seen_keys:
            continue
        seen_keys.add(key)
        if input_tok is None or input_tok <= 0 or cached_tok is None:
            continue
        total_input += input_tok
        total_cached += cached_tok
    if total_input == 0:
        return None
    return total_cached / total_input


def _has_inclusive_ancestor(
    thread_id: str,
    parent_by_thread: dict[str, str | None],
    inclusive_threads: set[str],
) -> bool:
    """Return True if any ancestor thread above thread_id has usage_scope=includes_descendants."""
    visited: set[str] = {thread_id}
    current = parent_by_thread.get(thread_id)
    while current is not None:
        if current in inclusive_threads:
            return True
        if current in visited:
            break
        visited.add(current)
        current = parent_by_thread.get(current)
    return False


def _sum_optional(values: Sequence[int | None]) -> int | None:
    """Sum measured integer values, returning None when no sample carries a measurement."""
    measured = [val for val in values if val is not None]
    return sum(measured) if measured else None


def aggregate_disjoint_usage(items: Sequence[ScopedUsageItem]) -> DisjointUsageTotals:
    """Sum disjoint parent/child usage scopes without double-counting descendants (AC-53)."""
    parent_by_thread: dict[str, str | None] = {}
    inclusive_threads: set[str] = set()
    for item in items:
        if item.thread_id not in parent_by_thread or item.parent_thread_id is not None:
            parent_by_thread[item.thread_id] = item.parent_thread_id
        if item.usage_scope is UsageScopeKind.INCLUDES_DESCENDANTS:
            inclusive_threads.add(item.thread_id)

    included: list[ScopedUsageItem] = []
    excluded_descendants = 0
    unknown_overlap_count = 0
    reasons: list[str] = []
    seen_records: set[str] = set()

    for item in items:
        if item.shared_turn_usage or item.record_id in seen_records:
            continue
        seen_records.add(item.record_id)

        match item.usage_scope:
            case UsageScopeKind.UNKNOWN_OVERLAP:
                unknown_overlap_count += 1
                if "unknown_overlap_excluded" not in reasons:
                    reasons.append("unknown_overlap_excluded")
            case UsageScopeKind.SELF_ONLY | UsageScopeKind.INCLUDES_DESCENDANTS:
                if _has_inclusive_ancestor(item.thread_id, parent_by_thread, inclusive_threads):
                    excluded_descendants += 1
                else:
                    included.append(item)
            case _ as unreachable:
                assert_never(unreachable)

    is_complete = unknown_overlap_count == 0
    for item in included:
        if item.status in {UsageStatus.PARTIAL, UsageStatus.UNKNOWN}:
            is_complete = False
            reason = f"includes_{item.status.value}_turns"
            if reason not in reasons:
                reasons.append(reason)

    totals = UsageTotalsSummary(
        turn_count=len(included),
        input_tokens=_sum_optional([i.input_tokens for i in included]),
        cached_input_tokens=_sum_optional([i.cached_input_tokens for i in included]),
        uncached_input_tokens=_sum_optional([i.uncached_input_tokens for i in included]),
        cache_write_input_tokens=_sum_optional([i.cache_write_input_tokens for i in included]),
        output_tokens=_sum_optional([i.output_tokens for i in included]),
        reasoning_output_tokens=_sum_optional([i.reasoning_output_tokens for i in included]),
        total_tokens=_sum_optional([i.total_tokens for i in included]),
        weighted_cache_hit_rate=compute_weighted_cache_hit(included),
    )

    return DisjointUsageTotals(
        totals=totals,
        included_record_ids=tuple(i.record_id for i in included),
        excluded_descendant_count=excluded_descendants,
        unknown_overlap_count=unknown_overlap_count,
        is_complete=is_complete,
        coverage_reasons=tuple(reasons),
    )


def compute_approval_load(
    samples: Sequence[ApprovalTimingSample],
    *,
    run_count: int = 0,
) -> ApprovalLoadSummary:
    """Compute approval wait/allow metrics and advisory policy review suggestion (§14.3)."""
    decided = sorted(
        (s for s in samples if s.decision is not None and s.resolved_at_ms is not None),
        key=lambda s: (s.created_at_ms, s.resolved_at_ms or 0, s.approval_id),
    )
    allow_count = sum(1 for s in decided if s.decision is ApprovalDecisionChoice.ALLOW_ONCE)
    deny_count = sum(1 for s in decided if s.decision is ApprovalDecisionChoice.DENY)
    decided_count = len(decided)
    waits = [max(0, (s.resolved_at_ms or s.created_at_ms) - s.created_at_ms) for s in decided]

    median_wait = int(median(waits)) if waits else None
    max_wait = max(waits) if waits else None
    allow_rate = (allow_count / decided_count) if decided_count > 0 else None
    requests_per_run = (len(samples) / run_count) if run_count > 0 else None

    suggested = False
    suggestion_reason: str | None = None
    if decided_count >= _POLICY_REVIEW_MIN_STREAK:
        for start in range(decided_count - _POLICY_REVIEW_MIN_STREAK + 1):
            window = decided[start : start + _POLICY_REVIEW_MIN_STREAK]
            win_allows = sum(1 for s in window if s.decision is ApprovalDecisionChoice.ALLOW_ONCE)
            win_waits = [
                max(0, (s.resolved_at_ms or s.created_at_ms) - s.created_at_ms) for s in window
            ]
            win_rate = win_allows / len(window)
            win_median = float(median(win_waits))
            if win_rate > _POLICY_REVIEW_ALLOW_RATE and win_median < _POLICY_REVIEW_MAX_MEDIAN_MS:
                suggested = True
                suggestion_reason = (
                    f"{win_allows}/{len(window)} consecutive approvals allowed "
                    f"({win_rate * 100:.0f}%) with median wait {int(win_median)}ms; "
                    "consider reviewing approval policy."
                )
                break

    return ApprovalLoadSummary(
        requests_count=len(samples),
        decided_count=decided_count,
        allow_count=allow_count,
        deny_count=deny_count,
        allow_rate=allow_rate,
        median_wait_ms=median_wait,
        max_wait_ms=max_wait,
        requests_per_run=requests_per_run,
        policy_review_suggested=suggested,
        policy_review_reason=suggestion_reason,
    )


def compute_ratio_metric(numerator: int, denominator: int, label: str) -> RatioMetricView:
    """Build a RatioMetricView returning rate=None when denominator is zero (Spec §12.4)."""
    rate = (numerator / denominator) if denominator > 0 else None
    return RatioMetricView(
        numerator=numerator,
        denominator=denominator,
        rate=rate,
        label=label,
    )


def _percentile_ms(values: Sequence[int], percentile: float) -> int | None:
    """Compute a nearest-rank millisecond percentile, or None for an empty sequence."""
    if not values:
        return None
    ordered = sorted(max(0, v) for v in values)
    idx = min(len(ordered) - 1, max(0, round((percentile / 100.0) * (len(ordered) - 1))))
    return ordered[idx]


def compute_process_metrics(
    *,
    queue_waits_ms: Sequence[int],
    approval_samples: Sequence[ApprovalTimingSample],
    run_count: int,
    retries_count: int,
    gate_passed_count: int,
    gate_total_count: int,
    integration_conflict_count: int,
    snapshot_total_count: int,
    accepted_required_tasks: int,
    terminal_required_tasks: int,
    rate_limit_five_hour_used_percent: float | None = None,
    rate_limit_freshness_seconds: int | None = None,
) -> ProcessMetricsSummary:
    """Compute workflow, approval, gate, integration, and quota process metrics (Spec §12.4)."""
    approval_load = compute_approval_load(approval_samples, run_count=run_count)
    return ProcessMetricsSummary(
        queue_wait_p50_ms=_percentile_ms(queue_waits_ms, 50.0),
        queue_wait_p95_ms=_percentile_ms(queue_waits_ms, 95.0),
        approval_wait_median_ms=approval_load.median_wait_ms,
        approval_wait_max_ms=approval_load.max_wait_ms,
        approval_load=approval_load,
        retries_count=retries_count,
        gate_pass_rate=compute_ratio_metric(
            gate_passed_count,
            gate_total_count,
            f"{gate_passed_count}/{gate_total_count}",
        ),
        integration_conflict_rate=compute_ratio_metric(
            integration_conflict_count,
            snapshot_total_count,
            f"{integration_conflict_count}/{snapshot_total_count} snapshots",
        ),
        accepted_ratio=compute_ratio_metric(
            accepted_required_tasks,
            terminal_required_tasks,
            f"{accepted_required_tasks}/{terminal_required_tasks} terminal required",
        ),
        rate_limit_five_hour_used_percent=rate_limit_five_hour_used_percent,
        rate_limit_freshness_seconds=rate_limit_freshness_seconds,
    )


def _sanitize_csv_cell(value: object) -> str:
    """Redact secrets and neutralize spreadsheet formula injection prefixes in CSV cells."""
    if value is None:
        return ""
    text = redact_text(str(value))
    stripped = text.lstrip()
    if (text and text[0] in _CSV_FORMULA_PREFIXES) or (
        stripped and stripped[0] in _CSV_FORMULA_PREFIXES
    ):
        return f"'{text}"
    return text


def format_usage_export_json(
    *,
    exported_at: datetime,
    timezone_name: str,
    rows: Sequence[PromptUsageHistoryRow],
    known_subtotal: UsageTotalsSummary,
    coverage: UsageCoverageSummary,
) -> UsageExportResponse:
    """Build structured JSON usage export with semantics, availability, and coverage metadata."""
    sources = tuple(sorted({row.usage_source.value for row in rows}))
    redacted_rows = tuple(
        row.model_copy(
            update={
                "local_time_label": redact_text(row.local_time_label),
                "agent_label": redact_text(row.agent_label),
                "source": redact_text(row.source),
                "model": redact_text(row.model) if row.model is not None else None,
                "coverage_reason": (
                    redact_text(row.coverage_reason) if row.coverage_reason is not None else None
                ),
                "prompt_preview": (
                    redact_text(row.prompt_preview) if row.prompt_preview is not None else None
                ),
            }
        )
        for row in rows
    )
    return UsageExportResponse(
        exported_at=exported_at,
        timezone=redact_text(timezone_name),
        semantics=(
            "Per-turn cumulative deltas (endTotal - baselineTotal); shared steer records "
            "marked sharedTurnUsage=true are not duplicated; missing counts are null."
        ),
        field_availability={
            "inputTokens": "reported_or_null",
            "cachedInputTokens": "reported_subset_of_input_or_null",
            "uncachedInputTokens": "derived_input_minus_cached_or_null",
            "outputTokens": "reported_or_null",
            "reasoningOutputTokens": "subset_of_output_not_stacked_or_null",
            "totalTokens": "input_plus_output_or_null",
        },
        sources=sources,
        known_subtotal=known_subtotal,
        coverage=coverage,
        rows=redacted_rows,
    )


def format_usage_export_csv(
    *,
    exported_at: datetime,
    timezone_name: str,
    rows: Sequence[PromptUsageHistoryRow],
    known_subtotal: UsageTotalsSummary,
    coverage: UsageCoverageSummary,
) -> str:
    """Format usage history rows as formula-safe CSV with metadata header comments."""
    buf = io.StringIO()
    sources = ",".join(sorted({row.usage_source.value for row in rows})) or "none"
    buf.write(f"# exported_at_utc={exported_at.isoformat()}\n")
    buf.write(f"# timezone={_sanitize_csv_cell(timezone_name)}\n")
    buf.write(
        "# semantics=per-turn cumulative delta; shared steer rows not duplicated; "
        "missing values blank\n"
    )
    buf.write(f"# sources={_sanitize_csv_cell(sources)}\n")
    buf.write(
        f"# coverage=prompts:{coverage.total_prompts},turns:{coverage.total_turns},"
        f"full:{coverage.full_turns},partial:{coverage.partial_turns},"
        f"unknown:{coverage.unknown_turns},complete:{coverage.is_complete_total}\n"
    )
    buf.write(
        f"# known_subtotal=input:{known_subtotal.input_tokens},"
        f"cached:{known_subtotal.cached_input_tokens},"
        f"output:{known_subtotal.output_tokens},total:{known_subtotal.total_tokens}\n"
    )

    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(
        [
            "row_number",
            "prompt_id",
            "submitted_at_utc",
            "local_time",
            "agent_label",
            "source",
            "turn_kind",
            "turn_status",
            "usage_status",
            "usage_source",
            "usage_scope",
            "shared_turn_usage",
            "model",
            "input_tokens",
            "cached_input_tokens",
            "uncached_input_tokens",
            "output_tokens",
            "reasoning_output_tokens",
            "total_tokens",
            "cache_hit_rate",
            "prompt_preview",
        ]
    )
    for row in rows:
        bd = row.breakdown
        writer.writerow(
            [
                row.row_number,
                _sanitize_csv_cell(row.prompt_id),
                row.submitted_at.isoformat(),
                _sanitize_csv_cell(row.local_time_label),
                _sanitize_csv_cell(row.agent_label),
                _sanitize_csv_cell(row.source),
                row.turn_kind.value,
                row.turn_status.value if row.turn_status else "",
                row.usage_status.value,
                row.usage_source.value,
                row.usage_scope.value,
                "true" if row.shared_turn_usage else "false",
                _sanitize_csv_cell(row.model),
                "" if bd.input_tokens is None else str(bd.input_tokens),
                "" if bd.cached_input_tokens is None else str(bd.cached_input_tokens),
                "" if bd.uncached_input_tokens is None else str(bd.uncached_input_tokens),
                "" if bd.output_tokens is None else str(bd.output_tokens),
                "" if bd.reasoning_output_tokens is None else str(bd.reasoning_output_tokens),
                "" if bd.total_tokens is None else str(bd.total_tokens),
                "" if bd.cache_hit_rate is None else f"{bd.cache_hit_rate:.4f}",
                _sanitize_csv_cell(row.prompt_preview),
            ]
        )
    return buf.getvalue()
