"""Prompt usage history, grouped aggregates, CSV/JSON export, and workflow analytics."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from diacheirisi.codex_adapter.protocol import RateLimitSnapshot
from diacheirisi.core.analytics import (
    ApprovalTimingSample,
    ScopedUsageItem,
    aggregate_disjoint_usage,
    compute_process_metrics,
    format_usage_export_csv,
    format_usage_export_json,
)
from diacheirisi.schemas.analytics import (
    PromptUsageHistoryRow,
    TurnStackedTokenBar,
    UsageAggregateGroup,
    UsageCoverageSummary,
)
from diacheirisi.schemas.api import (
    AnalyticsResponse,
    PromptUsageHistoryResponse,
    UsageAggregatesResponse,
    UsageExportResponse,
)
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.enums import (
    GateResult,
    IntegrationCandidateStatus,
    IntegrationSnapshotState,
    TaskStatus,
    UsageScopeKind,
    UsageStatus,
)
from diacheirisi.schemas.errors import ValidationError
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.repos.approvals import ApprovalRepository
from diacheirisi.store.repos.gates import GateRepository
from diacheirisi.store.repos.integration import IntegrationRepository
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.snapshots import SnapshotRepository
from diacheirisi.store.repos.tasks import TaskRepository
from diacheirisi.store.repos.usage import (
    AnalyticsUsageRecord,
    PromptUsageHistoryItem,
    UsageRepository,
)

_SORT_MAP: dict[str, str] = {
    "submittedAt": "time",
    "time": "time",
    "total": "total",
    "input": "input",
    "cached": "cached",
    "output": "output",
    "cache": "cache",
}


def validate_timezone(tz: str | None) -> tuple[str, ZoneInfo]:
    """Validate an IANA timezone name, raising 400 ValidationError on unknown zones."""
    name = tz.strip() if tz and tz.strip() else "UTC"
    try:
        return name, ZoneInfo(name)
    except ZoneInfoNotFoundError as exc:
        raise ValidationError(f"Unknown timezone '{name}'", details={"tz": name}) from exc


def _resolve_window_since_ms(
    window: str,
    zone: ZoneInfo,
    now: datetime,
) -> int | None:
    """Convert a relative window ('today'|'7d'|'30d'|'all') into UTC epoch-ms floor."""
    if window == "all":
        return None
    if window == "today":
        local_now = now.astimezone(zone)
        local_midnight = local_now.replace(hour=0, minute=0, second=0, microsecond=0)
        return int(local_midnight.astimezone(UTC).timestamp() * 1000)
    if window == "7d":
        return int((now - timedelta(days=7)).timestamp() * 1000)
    if window == "30d":
        return int((now - timedelta(days=30)).timestamp() * 1000)
    raise ValidationError(f"Unsupported analytics window '{window}'", details={"window": window})


def _to_scoped_from_analytics(
    rec: AnalyticsUsageRecord,
    *,
    is_duplicate: bool = False,
) -> ScopedUsageItem:
    """Convert a unique turn_usage AnalyticsUsageRecord into core ScopedUsageItem."""
    bd = rec.breakdown
    return ScopedUsageItem(
        record_id=rec.usage_id,
        thread_id=rec.thread_id,
        parent_thread_id=rec.parent_thread_id,
        usage_scope=rec.usage_scope,
        input_tokens=bd.input_tokens,
        cached_input_tokens=bd.cached_input_tokens,
        uncached_input_tokens=bd.uncached_input_tokens,
        cache_write_input_tokens=bd.cache_write_input_tokens,
        output_tokens=bd.output_tokens,
        reasoning_output_tokens=bd.reasoning_output_tokens,
        total_tokens=bd.total_tokens,
        # Query rows come directly from turn_usage (UNIQUE per turn); only duplicates share.
        shared_turn_usage=is_duplicate,
        status=rec.usage_status,
        turn_id=rec.turn_id,
    )


def _to_scoped_from_prompt_item(
    item: PromptUsageHistoryItem,
    *,
    effective_shared: bool,
) -> ScopedUsageItem | None:
    """Convert a PromptUsageHistoryItem with a turn usage record into ScopedUsageItem."""
    if item.usage_id is None or item.thread_id is None:
        return None
    bd = item.breakdown
    return ScopedUsageItem(
        record_id=item.usage_id,
        thread_id=item.thread_id,
        parent_thread_id=item.parent_thread_id,
        usage_scope=item.usage_scope,
        input_tokens=bd.input_tokens,
        cached_input_tokens=bd.cached_input_tokens,
        uncached_input_tokens=bd.uncached_input_tokens,
        cache_write_input_tokens=bd.cache_write_input_tokens,
        output_tokens=bd.output_tokens,
        reasoning_output_tokens=bd.reasoning_output_tokens,
        total_tokens=bd.total_tokens,
        shared_turn_usage=effective_shared,
        status=item.usage_status,
        turn_id=item.turn_id,
    )


def _dedupe_analytics_records(
    records: Sequence[AnalyticsUsageRecord],
) -> list[AnalyticsUsageRecord]:
    """Deduplicate turn_usage analytics records by usage_id so steered turns are preserved."""
    seen: set[str] = set()
    unique: list[AnalyticsUsageRecord] = []
    for rec in records:
        if rec.usage_id in seen:
            continue
        seen.add(rec.usage_id)
        unique.append(rec)
    return unique


def _build_coverage_from_analytics(
    records: Sequence[AnalyticsUsageRecord],
    *,
    extra_reasons: Sequence[str] = (),
) -> UsageCoverageSummary:
    """Compute UsageCoverageSummary over unique AnalyticsUsageRecord turn rows."""
    unique = _dedupe_analytics_records(records)
    full_turns = sum(1 for r in unique if r.usage_status is UsageStatus.FINAL)
    live_turns = sum(1 for r in unique if r.usage_status is UsageStatus.LIVE)
    partial_turns = sum(1 for r in unique if r.usage_status is UsageStatus.PARTIAL)
    unknown_turns = sum(1 for r in unique if r.usage_status is UsageStatus.UNKNOWN)
    unknown_overlap = sum(1 for r in unique if r.usage_scope is UsageScopeKind.UNKNOWN_OVERLAP)
    non_shared_turns = len(unique)
    is_complete = (
        live_turns == 0 and partial_turns == 0 and unknown_turns == 0 and unknown_overlap == 0
    )
    reasons = list(dict.fromkeys(extra_reasons))
    if live_turns > 0 and "includes_live_turns" not in reasons:
        reasons.append("includes_live_turns")
    if partial_turns > 0 and "includes_partial_turns" not in reasons:
        reasons.append("includes_partial_turns")
    if unknown_turns > 0 and "includes_unknown_turns" not in reasons:
        reasons.append("includes_unknown_turns")
    partial_label = f"{full_turns}/{non_shared_turns} full" if non_shared_turns else "partial"
    label = "full" if is_complete else partial_label
    return UsageCoverageSummary(
        total_prompts=len(records),
        total_turns=non_shared_turns,
        full_turns=full_turns,
        live_turns=live_turns,
        partial_turns=partial_turns,
        unknown_turns=unknown_turns,
        not_applicable_prompts=0,
        unknown_overlap_turns=unknown_overlap,
        is_complete_total=is_complete,
        coverage_label=label,
        reasons=tuple(reasons),
    )


def _group_analytics_records(
    records: Sequence[AnalyticsUsageRecord],
    *,
    group_by: Literal["agent", "role", "task", "run", "project", "day"],
    zone: ZoneInfo,
) -> tuple[UsageAggregateGroup, ...]:
    """Group AnalyticsUsageRecord items and compute disjoint totals per group."""
    buckets: dict[str, tuple[str, list[AnalyticsUsageRecord]]] = {}
    for rec in records:
        if group_by == "agent":
            key = rec.agent_id or rec.agent_label
            label = rec.agent_label
        elif group_by == "role":
            key = rec.agent_role or rec.turn_kind.value
            label = key
        elif group_by == "task":
            key = rec.task_id or "unscoped"
            label = rec.task_id or "unscoped"
        elif group_by == "run":
            key = rec.run_id or "unscoped"
            label = rec.run_id or "unscoped"
        elif group_by == "project":
            key = rec.project_id or "unscoped"
            label = rec.project_id or "unscoped"
        else:
            key = rec.started_at.astimezone(zone).strftime("%Y-%m-%d")
            label = key

        if key not in buckets:
            buckets[key] = (label, [])
        buckets[key][1].append(rec)

    groups: list[UsageAggregateGroup] = []
    for key, (label, bucket) in buckets.items():
        unique_bucket = _dedupe_analytics_records(bucket)
        disjoint = aggregate_disjoint_usage([_to_scoped_from_analytics(r) for r in unique_bucket])
        cov = _build_coverage_from_analytics(unique_bucket, extra_reasons=disjoint.coverage_reasons)
        groups.append(
            UsageAggregateGroup(
                group_key=key,
                group_label=label,
                turns_count=disjoint.totals.turn_count,
                live_turns_count=cov.live_turns,
                partial_turns_count=cov.partial_turns,
                unknown_turns_count=cov.unknown_turns,
                totals=disjoint.totals,
                coverage_label=cov.coverage_label,
            )
        )
    groups.sort(key=lambda g: (-(g.totals.total_tokens or 0), g.group_key))
    return tuple(groups)


class AnalyticsService:
    """Computes prompt usage history, grouped aggregates, exports, and analytics."""

    def __init__(
        self,
        *,
        usage_repo: UsageRepository,
        approvals_repo: ApprovalRepository,
        tasks_repo: TaskRepository,
        gates_repo: GateRepository,
        integration_repo: IntegrationRepository,
        projects_repo: ProjectRepository,
        snapshots_repo: SnapshotRepository | None,
        artifacts: ArtifactStore,
        config_getter: Callable[[], DiacheirisiConfig],
        rate_limit_getter: Callable[[], RateLimitSnapshot | None],
    ) -> None:
        """Initialize AnalyticsService with read repositories and rate-limit accessor."""
        self._usage_repo = usage_repo
        self._approvals_repo = approvals_repo
        self._tasks_repo = tasks_repo
        self._gates_repo = gates_repo
        self._integration_repo = integration_repo
        self._projects_repo = projects_repo
        self._snapshots_repo = snapshots_repo
        self._artifacts = artifacts
        self._config_getter = config_getter
        self._rate_limit_getter = rate_limit_getter

    async def _build_history_rows_and_coverage(
        self,
        *,
        project_id: str | None = None,
        run_id: str | None = None,
        task_id: str | None = None,
        agent_id: str | None = None,
        source: str | None = None,
        status: str | None = None,
        model: str | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        tz: str | None = None,
        sort_by: str = "submittedAt",
        sort_dir: Literal["asc", "desc"] = "desc",
        page: int = 1,
        page_size: int | None = 50,
    ) -> PromptUsageHistoryResponse:
        """Query prompt usage rows with disjoint subtotal, coverage summary, and previews."""
        tz_name, zone = validate_timezone(tz)
        mapped_sort = _SORT_MAP.get(sort_by)
        if mapped_sort is None:
            raise ValidationError(f"Unsupported sortBy '{sort_by}'", details={"sortBy": sort_by})

        full_page = await self._usage_repo.query_prompt_usage_history(
            project_id=project_id,
            run_id=run_id,
            task_id=task_id,
            agent_id=agent_id,
            source=source,
            status=status,
            model=model,
            from_ms=from_ms,
            to_ms=to_ms,
            sort_by=mapped_sort,
            sort_dir=sort_dir,
            page=1,
            page_size=None,
        )

        primary_prompt_id_by_turn: dict[str, str] = {}
        primary_row_by_turn: dict[str, int] = {}
        for item in sorted(
            full_page.items, key=lambda r: (r.input_kind == "steer", r.submitted_at)
        ):
            if item.turn_id is not None and item.turn_id not in primary_prompt_id_by_turn:
                primary_prompt_id_by_turn[item.turn_id] = item.prompt_id

        effective_shared_by_prompt: dict[str, bool] = {}
        for idx, item in enumerate(full_page.items, start=1):
            if item.turn_id is None:
                effective_shared = item.shared_turn_usage
            else:
                is_primary = primary_prompt_id_by_turn.get(item.turn_id) == item.prompt_id
                effective_shared = not is_primary
                if is_primary:
                    primary_row_by_turn[item.turn_id] = idx
            effective_shared_by_prompt[item.prompt_id] = effective_shared

        scoped_items = [
            s
            for item in full_page.items
            if (
                s := _to_scoped_from_prompt_item(
                    item, effective_shared=effective_shared_by_prompt[item.prompt_id]
                )
            )
            is not None
        ]
        disjoint = aggregate_disjoint_usage(scoped_items)

        full_t = sum(
            1
            for i in full_page.items
            if not effective_shared_by_prompt[i.prompt_id] and i.usage_status is UsageStatus.FINAL
        )
        live_t = sum(
            1
            for i in full_page.items
            if not effective_shared_by_prompt[i.prompt_id] and i.usage_status is UsageStatus.LIVE
        )
        part_t = sum(
            1
            for i in full_page.items
            if not effective_shared_by_prompt[i.prompt_id] and i.usage_status is UsageStatus.PARTIAL
        )
        unk_t = sum(
            1
            for i in full_page.items
            if not effective_shared_by_prompt[i.prompt_id] and i.usage_status is UsageStatus.UNKNOWN
        )
        na_p = sum(1 for i in full_page.items if i.usage_status is UsageStatus.NOT_APPLICABLE)
        non_shared_turns = sum(
            1
            for i in full_page.items
            if not effective_shared_by_prompt[i.prompt_id]
            and i.usage_status is not UsageStatus.NOT_APPLICABLE
        )
        is_complete = (
            live_t == 0 and part_t == 0 and unk_t == 0 and disjoint.unknown_overlap_count == 0
        )
        cov_reasons = list(disjoint.coverage_reasons)
        if live_t > 0 and "includes_live_turns" not in cov_reasons:
            cov_reasons.append("includes_live_turns")
        if part_t > 0 and "includes_partial_turns" not in cov_reasons:
            cov_reasons.append("includes_partial_turns")
        if unk_t > 0 and "includes_unknown_turns" not in cov_reasons:
            cov_reasons.append("includes_unknown_turns")
        coverage = UsageCoverageSummary(
            total_prompts=full_page.total_count,
            total_turns=non_shared_turns,
            full_turns=full_t,
            live_turns=live_t,
            partial_turns=part_t,
            unknown_turns=unk_t,
            not_applicable_prompts=na_p,
            unknown_overlap_turns=disjoint.unknown_overlap_count,
            is_complete_total=is_complete,
            coverage_label="full" if is_complete else f"{full_t}/{non_shared_turns} full",
            reasons=tuple(cov_reasons),
        )

        if page_size is None:
            start_idx = 0
            sliced = list(full_page.items)
            eff_page_size = max(1, len(sliced))
            total_pages = 1
        else:
            eff_page_size = max(1, min(500, page_size))
            total_pages = max(1, (full_page.total_count + eff_page_size - 1) // eff_page_size)
            start_idx = (page - 1) * eff_page_size
            sliced = list(full_page.items[start_idx : start_idx + eff_page_size])

        cfg = self._config_getter()
        warn_pct = cfg.monitoring.low_cache_hit_warn_percent
        preview_cache: dict[str, str | None] = {}
        rows: list[PromptUsageHistoryRow] = []

        for offset, item in enumerate(sliced, start=1):
            row_no = start_idx + offset
            preview_text: str | None = None
            sha = item.redacted_preview_sha256
            if sha is not None:
                if sha not in preview_cache:
                    preview_cache[sha] = await self._artifacts.read_text(sha)
                preview_text = preview_cache[sha]
            rate = item.breakdown.cache_hit_rate
            low_cache = rate is not None and (rate * 100.0) < warn_pct
            effective_shared = effective_shared_by_prompt[item.prompt_id]
            shared_with = (
                primary_row_by_turn.get(item.turn_id)
                if effective_shared and item.turn_id is not None
                else None
            )
            rows.append(
                PromptUsageHistoryRow(
                    row_number=row_no,
                    prompt_id=item.prompt_id,
                    submitted_at=item.submitted_at,
                    local_time_label=item.submitted_at.astimezone(zone).strftime(
                        "%Y-%m-%d %H:%M:%S"
                    ),
                    project_id=item.project_id,
                    run_id=item.run_id,
                    task_id=item.task_id,
                    attempt_id=item.attempt_id,
                    agent_id=item.agent_id,
                    agent_label=item.agent_label,
                    source=item.source,
                    input_kind=item.input_kind,
                    prompt_hash=item.prompt_hash,
                    prompt_preview=preview_text,
                    thread_id=item.thread_id,
                    turn_id=item.turn_id,
                    turn_kind=item.turn_kind,
                    turn_status=item.turn_status,
                    usage_id=item.usage_id,
                    usage_status=item.usage_status,
                    usage_source=item.usage_source,
                    usage_scope=item.usage_scope,
                    shared_turn_usage=effective_shared,
                    shared_with_row_number=shared_with,
                    counter_epoch=item.counter_epoch,
                    revision=item.revision,
                    baseline_sample_id=item.baseline_sample_id,
                    end_sample_id=item.end_sample_id,
                    model=item.model,
                    effort=item.effort,
                    breakdown=item.breakdown,
                    low_cache_hit=low_cache,
                    coverage_reason=item.coverage_reason,
                    observed_at=item.observed_at,
                )
            )

        return PromptUsageHistoryResponse(
            rows=tuple(rows),
            known_subtotal=disjoint.totals,
            coverage=coverage,
            timezone=tz_name,
            sort_by=sort_by,
            sort_dir=sort_dir,
            page=page,
            page_size=eff_page_size,
            total_count=full_page.total_count,
            total_pages=total_pages,
            low_cache_hit_warn_percent=warn_pct,
        )

    async def query_prompt_history(
        self,
        *,
        project_id: str | None = None,
        run_id: str | None = None,
        task_id: str | None = None,
        agent_id: str | None = None,
        source: str | None = None,
        status: str | None = None,
        model: str | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        tz: str | None = None,
        sort_by: str = "submittedAt",
        sort_dir: Literal["asc", "desc"] = "desc",
        page: int = 1,
        page_size: int = 50,
    ) -> PromptUsageHistoryResponse:
        """Serve paginated /api/v1/usage/prompts history with subtotal and coverage."""
        return await self._build_history_rows_and_coverage(
            project_id=project_id,
            run_id=run_id,
            task_id=task_id,
            agent_id=agent_id,
            source=source,
            status=status,
            model=model,
            from_ms=from_ms,
            to_ms=to_ms,
            tz=tz,
            sort_by=sort_by,
            sort_dir=sort_dir,
            page=page,
            page_size=page_size,
        )

    async def query_usage_aggregates(
        self,
        *,
        group_by: Literal["agent", "role", "task", "run", "project", "day"],
        window: str = "all",
        project_id: str | None = None,
        run_id: str | None = None,
        tz: str | None = None,
    ) -> UsageAggregatesResponse:
        """Aggregate disjoint turn usage and weighted cache hit by entity or local day."""
        tz_name, zone = validate_timezone(tz)
        now = datetime.now(UTC)
        since_ms = _resolve_window_since_ms(window, zone, now)
        records = await self._usage_repo.query_analytics_usage(
            since_ms=since_ms,
            project_id=project_id,
            run_id=run_id,
        )
        unique_records = _dedupe_analytics_records(records)
        disjoint = aggregate_disjoint_usage([_to_scoped_from_analytics(r) for r in unique_records])
        coverage = _build_coverage_from_analytics(
            unique_records, extra_reasons=disjoint.coverage_reasons
        )
        groups = _group_analytics_records(records, group_by=group_by, zone=zone)
        return UsageAggregatesResponse(
            group_by=group_by,
            window=window,
            timezone=tz_name,
            groups=groups,
            known_totals=disjoint.totals,
            coverage=coverage,
        )

    async def export_usage(
        self,
        *,
        fmt: Literal["csv", "json"],
        project_id: str | None = None,
        run_id: str | None = None,
        task_id: str | None = None,
        agent_id: str | None = None,
        source: str | None = None,
        status: str | None = None,
        model: str | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        tz: str | None = None,
    ) -> str | UsageExportResponse:
        """Export filtered usage rows as formula-safe CSV or structured JSON metadata payload."""
        history = await self._build_history_rows_and_coverage(
            project_id=project_id,
            run_id=run_id,
            task_id=task_id,
            agent_id=agent_id,
            source=source,
            status=status,
            model=model,
            from_ms=from_ms,
            to_ms=to_ms,
            tz=tz,
            sort_by="time",
            sort_dir="asc",
            page=1,
            page_size=None,
        )
        now = datetime.now(UTC)
        if fmt == "csv":
            return format_usage_export_csv(
                exported_at=now,
                timezone_name=history.timezone,
                rows=history.rows,
                known_subtotal=history.known_subtotal,
                coverage=history.coverage,
            )
        return format_usage_export_json(
            exported_at=now,
            timezone_name=history.timezone,
            rows=history.rows,
            known_subtotal=history.known_subtotal,
            coverage=history.coverage,
        )

    async def get_analytics(
        self,
        *,
        window: Literal["today", "7d", "30d"],
        project_id: str | None = None,
        run_id: str | None = None,
        tz: str | None = None,
    ) -> AnalyticsResponse:
        """Build full /api/v1/analytics payload with stacked bars, breakdowns, and metrics."""
        tz_name, zone = validate_timezone(tz)
        now = datetime.now(UTC)
        since_ms = _resolve_window_since_ms(window, zone, now)
        assert since_ms is not None

        records = await self._usage_repo.query_analytics_usage(
            since_ms=since_ms,
            project_id=project_id,
            run_id=run_id,
        )
        unique_records = _dedupe_analytics_records(records)
        disjoint = aggregate_disjoint_usage([_to_scoped_from_analytics(r) for r in unique_records])
        included_ids = set(disjoint.included_record_ids)
        coverage = _build_coverage_from_analytics(
            unique_records, extra_reasons=disjoint.coverage_reasons
        )

        cfg = self._config_getter()
        warn_pct = cfg.monitoring.low_cache_hit_warn_percent
        turn_bars: list[TurnStackedTokenBar] = []
        excluded_partial = 0
        excluded_unknown = 0
        for rec in unique_records:
            if (
                rec.usage_scope is UsageScopeKind.UNKNOWN_OVERLAP
                or rec.usage_status is UsageStatus.UNKNOWN
            ):
                excluded_unknown += 1
                continue
            if rec.usage_status in {UsageStatus.PARTIAL, UsageStatus.LIVE}:
                excluded_partial += 1
                continue
            if rec.usage_id not in included_ids or rec.usage_status is not UsageStatus.FINAL:
                continue
            bd = rec.breakdown
            if bd.input_tokens is None or bd.output_tokens is None or bd.total_tokens is None:
                excluded_partial += 1
                continue
            cached = bd.cached_input_tokens or 0
            uncached = (
                bd.uncached_input_tokens
                if bd.uncached_input_tokens is not None
                else max(0, bd.input_tokens - cached)
            )
            low_cache = bd.cache_hit_rate is not None and (bd.cache_hit_rate * 100.0) < warn_pct
            turn_bars.append(
                TurnStackedTokenBar(
                    turn_id=rec.turn_id,
                    prompt_id=rec.prompt_id,
                    label=rec.started_at.astimezone(zone).strftime("%H:%M:%S"),
                    agent_label=rec.agent_label,
                    turn_kind=rec.turn_kind,
                    turn_status=rec.turn_status,
                    usage_status=rec.usage_status,
                    cached_input_tokens=cached,
                    uncached_input_tokens=uncached,
                    output_tokens=bd.output_tokens,
                    reasoning_output_tokens=bd.reasoning_output_tokens,
                    total_tokens=bd.total_tokens,
                    cache_hit_rate=bd.cache_hit_rate,
                    low_cache_hit=low_cache,
                )
            )

        tasks = await self._tasks_repo.list_tasks_in_window(
            since_ms, project_id=project_id, run_id=run_id
        )
        queue_waits: list[int] = []
        retries_count = 0
        accepted_required = 0
        terminal_required = 0
        for task in tasks:
            attempts = await self._tasks_repo.list_attempts_for_task(task.id)
            if attempts:
                retries_count += max(0, len(attempts) - 1)
                if task.ready_at is not None:
                    wait_ms = int((attempts[0].created_at - task.ready_at).total_seconds() * 1000)
                    queue_waits.append(max(0, wait_ms))
            if task.status in {
                TaskStatus.COMPLETED,
                TaskStatus.FAILED,
                TaskStatus.CANCELLED,
                TaskStatus.SKIPPED,
            }:
                terminal_required += 1
                if task.status is TaskStatus.COMPLETED:
                    accepted_required += 1

        approvals = await self._approvals_repo.list_approvals_in_window(
            since_ms, project_id=project_id, run_id=run_id
        )
        approval_samples = [
            ApprovalTimingSample(
                approval_id=a.id,
                created_at_ms=int(a.created_at.timestamp() * 1000),
                resolved_at_ms=(
                    None if a.resolved_at is None else int(a.resolved_at.timestamp() * 1000)
                ),
                decision=a.decision,
            )
            for a in approvals
        ]

        runs = await self._projects_repo.list_runs(project_id=project_id)
        if run_id is not None:
            window_runs = [r for r in runs if r.id == run_id]
        else:
            window_runs = [r for r in runs if int(r.updated_at.timestamp() * 1000) >= since_ms]

        gate_runs = await self._gates_repo.list_gate_runs_in_window(
            since_ms, project_id=project_id, run_id=run_id, include_stale=False
        )
        executed_gates = [g for g in gate_runs if g.result != GateResult.NOT_APPLICABLE.value]
        passed_gates = sum(1 for g in executed_gates if g.result == GateResult.PASS.value)

        candidates = await self._integration_repo.list_candidates_in_window(
            since_ms, project_id=project_id, run_id=run_id
        )
        conflict_count = sum(
            1 for c in candidates if c.status == IntegrationCandidateStatus.CONFLICT.value
        )
        snap_total = len(candidates)
        if self._snapshots_repo is not None:
            for r in window_runs:
                snaps = await self._snapshots_repo.list_snapshots_for_run(r.id)
                for snap in snaps:
                    if int(snap.created_at.timestamp() * 1000) >= since_ms:
                        snap_total += 1
                        if snap.state == IntegrationSnapshotState.CONFLICT.value:
                            conflict_count += 1

        rate = self._rate_limit_getter()
        rate_used: float | None = None
        rate_fresh: int | None = None
        if rate is not None:
            if rate.primary is not None:
                rate_used = float(rate.primary.used_percent)
            rate_fresh = max(0, int((now - rate.observed_at).total_seconds()))

        process_metrics = compute_process_metrics(
            queue_waits_ms=queue_waits,
            approval_samples=approval_samples,
            run_count=len(window_runs),
            retries_count=retries_count,
            gate_passed_count=passed_gates,
            gate_total_count=len(executed_gates),
            integration_conflict_count=conflict_count,
            snapshot_total_count=snap_total,
            accepted_required_tasks=accepted_required,
            terminal_required_tasks=terminal_required,
            rate_limit_five_hour_used_percent=rate_used,
            rate_limit_freshness_seconds=rate_fresh,
        )

        scope_label = run_id or project_id or "all"
        return AnalyticsResponse(
            window=window,
            timezone=tz_name,
            scope_label=scope_label,
            turn_bars=tuple(turn_bars),
            excluded_partial_count=excluded_partial,
            excluded_unknown_count=excluded_unknown,
            by_agent=_group_analytics_records(records, group_by="agent", zone=zone),
            by_role=_group_analytics_records(records, group_by="role", zone=zone),
            by_task=_group_analytics_records(records, group_by="task", zone=zone),
            by_run=_group_analytics_records(records, group_by="run", zone=zone),
            by_project=_group_analytics_records(records, group_by="project", zone=zone),
            coverage=coverage,
            process_metrics=process_metrics,
        )
