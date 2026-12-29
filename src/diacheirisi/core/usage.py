"""Pure per-turn token usage accounting with baseline/delta and anomaly handling (§16.4-16.6)."""

from dataclasses import dataclass, replace
from datetime import datetime

from diacheirisi.schemas.domain import TurnUsageRecord, UsageBreakdown
from diacheirisi.schemas.enums import UnallocatedUsageState, UsageSource, UsageStatus


@dataclass(frozen=True, slots=True)
class TokenUsageSnapshot:
    """Cumulative thread-level token counters reported in a runtime usage event."""

    input_tokens: int
    output_tokens: int
    cached_input_tokens: int | None = None
    cache_write_input_tokens: int | None = None
    reasoning_output_tokens: int | None = None
    runtime_reported_total_tokens: int | None = None

    @classmethod
    def zero(cls) -> TokenUsageSnapshot:
        """Return an explicit zero-initialized cumulative snapshot for a fresh thread."""
        return cls(
            input_tokens=0,
            cached_input_tokens=0,
            cache_write_input_tokens=0,
            output_tokens=0,
            reasoning_output_tokens=0,
            runtime_reported_total_tokens=0,
        )


@dataclass(frozen=True, slots=True)
class TurnUsageState:
    """Immutable accounting state for a single turn on a thread/epoch."""

    record_id: str
    account_namespace: str
    thread_id: str
    turn_id: str
    counter_epoch: int
    prompt_id: str | None
    baseline_total: TokenUsageSnapshot
    baseline_sample_id: str | None
    latest_total: TokenUsageSnapshot | None
    latest_sample_id: str | None
    latest_observed_at_ms: int | None
    seen_sample_ids: frozenset[str]
    seen_snapshots: frozenset[TokenUsageSnapshot]
    revision: int
    status: UsageStatus
    source: UsageSource
    shared_turn_usage: bool
    is_anomalous: bool
    coverage_reason: str | None


@dataclass(frozen=True, slots=True)
class UsageDeltaResult:
    """Result returned after processing a cumulative usage snapshot against a turn."""

    state: TurnUsageState
    breakdown: UsageBreakdown
    is_duplicate: bool
    is_valid_sample: bool
    is_correction: bool


@dataclass(frozen=True, slots=True)
class UnallocatedUsageGap:
    """Cumulative token usage jump across turns with missing boundaries (Spec §16.5, AC-51)."""

    account_namespace: str
    thread_id: str
    counter_epoch: int
    interval_start_turn_id: str | None
    interval_end_turn_id: str | None
    breakdown: UsageBreakdown
    reason: str
    state: UnallocatedUsageState = UnallocatedUsageState.UNALLOCATED


def validate_usage_snapshot(snapshot: TokenUsageSnapshot) -> tuple[bool, str | None]:
    """Validate internal consistency of token counts without clamping invalid data."""
    if (
        snapshot.input_tokens < 0
        or snapshot.output_tokens < 0
        or (snapshot.cached_input_tokens is not None and snapshot.cached_input_tokens < 0)
        or (snapshot.cache_write_input_tokens is not None and snapshot.cache_write_input_tokens < 0)
        or (snapshot.reasoning_output_tokens is not None and snapshot.reasoning_output_tokens < 0)
        or (
            snapshot.runtime_reported_total_tokens is not None
            and snapshot.runtime_reported_total_tokens < 0
        )
    ):
        return False, "negative_token_count"
    # Spec §16.4: reject cached > input or reasoning > output as invalid; never clamp.
    if (
        snapshot.cached_input_tokens is not None
        and snapshot.cached_input_tokens > snapshot.input_tokens
    ):
        return False, "cached_exceeds_input"
    if (
        snapshot.reasoning_output_tokens is not None
        and snapshot.reasoning_output_tokens > snapshot.output_tokens
    ):
        return False, "reasoning_exceeds_output"
    return True, None


def _optional_delta(end_val: int | None, baseline_val: int | None) -> int | None:
    """Compute a non-required counter delta, preserving None when either side is absent (INV-09)."""
    if end_val is None or baseline_val is None:
        return None
    return end_val - baseline_val


def compute_delta_breakdown(
    baseline: TokenUsageSnapshot,
    end: TokenUsageSnapshot,
) -> tuple[UsageBreakdown | None, str | None]:
    """Compute per-turn delta breakdown from two cumulative snapshots."""
    input_delta = end.input_tokens - baseline.input_tokens
    output_delta = end.output_tokens - baseline.output_tokens
    cached_delta = _optional_delta(end.cached_input_tokens, baseline.cached_input_tokens)
    cache_write_delta = _optional_delta(
        end.cache_write_input_tokens, baseline.cache_write_input_tokens
    )
    reasoning_delta = _optional_delta(end.reasoning_output_tokens, baseline.reasoning_output_tokens)

    if (
        input_delta < 0
        or output_delta < 0
        or (cached_delta is not None and cached_delta < 0)
        or (cache_write_delta is not None and cache_write_delta < 0)
        or (reasoning_delta is not None and reasoning_delta < 0)
    ):
        # Spec §16.5: counter decreases must be quarantined/reconciled, never max(0, delta).
        return None, "counter_decrease_below_baseline"

    if cached_delta is not None and cached_delta > input_delta:
        return None, "cached_delta_exceeds_input_delta"
    if reasoning_delta is not None and reasoning_delta > output_delta:
        return None, "reasoning_delta_exceeds_output_delta"

    runtime_total_delta = _optional_delta(
        end.runtime_reported_total_tokens, baseline.runtime_reported_total_tokens
    )
    if runtime_total_delta is not None and runtime_total_delta < 0:
        return None, "runtime_total_decrease_below_baseline"

    uncached_delta = (input_delta - cached_delta) if cached_delta is not None else None
    total_delta = input_delta + output_delta
    cache_hit_rate = (
        (cached_delta / input_delta) if (cached_delta is not None and input_delta > 0) else None
    )

    return (
        UsageBreakdown(
            input_tokens=input_delta,
            cached_input_tokens=cached_delta,
            uncached_input_tokens=uncached_delta,
            cache_write_input_tokens=cache_write_delta,
            output_tokens=output_delta,
            reasoning_output_tokens=reasoning_delta,
            total_tokens=total_delta,
            runtime_reported_total_tokens=runtime_total_delta,
            cache_hit_rate=cache_hit_rate,
        ),
        None,
    )


def create_turn_usage_state(
    *,
    record_id: str,
    account_namespace: str,
    thread_id: str,
    turn_id: str,
    counter_epoch: int,
    baseline_total: TokenUsageSnapshot,
    baseline_sample_id: str | None = None,
    prompt_id: str | None = None,
    shared_turn_usage: bool = False,
) -> TurnUsageState:
    """Initialize pending turn usage state from a verified cumulative baseline snapshot."""
    is_valid, reason = validate_usage_snapshot(baseline_total)
    return TurnUsageState(
        record_id=record_id,
        account_namespace=account_namespace,
        thread_id=thread_id,
        turn_id=turn_id,
        counter_epoch=counter_epoch,
        prompt_id=prompt_id,
        baseline_total=baseline_total,
        baseline_sample_id=baseline_sample_id,
        latest_total=None,
        latest_sample_id=None,
        latest_observed_at_ms=None,
        seen_sample_ids=frozenset(),
        seen_snapshots=frozenset(),
        revision=1,
        status=UsageStatus.PENDING if is_valid else UsageStatus.UNKNOWN,
        source=(UsageSource.APP_SERVER_CUMULATIVE_DELTA if is_valid else UsageSource.UNKNOWN),
        shared_turn_usage=shared_turn_usage,
        is_anomalous=not is_valid,
        coverage_reason=reason,
    )


def seed_baseline_from_attach(
    attach_snapshot: TokenUsageSnapshot,
    *,
    snapshot_turn_id: str | None,
    expected_historical_turn_id: str | None,
) -> tuple[TokenUsageSnapshot, bool, str | None]:
    """Validate and extract baseline cumulative total emitted on thread/resume or thread/fork."""
    # Spec §16.5 & P0 Q-02: resume/fork emits an attach snapshot bearing a historical turnId;
    # seed baseline from it and never attribute it to the upcoming new turn.
    is_valid, reason = validate_usage_snapshot(attach_snapshot)
    if not is_valid:
        return attach_snapshot, False, reason
    if (
        expected_historical_turn_id is not None
        and snapshot_turn_id is not None
        and snapshot_turn_id != expected_historical_turn_id
    ):
        return attach_snapshot, True, "attach_snapshot_turn_id_differs"
    return attach_snapshot, True, None


def _is_snapshot_less_than(candidate: TokenUsageSnapshot, reference: TokenUsageSnapshot) -> bool:
    """Return True if any cumulative counter in candidate is strictly below reference."""
    if candidate.input_tokens < reference.input_tokens:
        return True
    if candidate.output_tokens < reference.output_tokens:
        return True
    if (
        candidate.cached_input_tokens is not None
        and reference.cached_input_tokens is not None
        and candidate.cached_input_tokens < reference.cached_input_tokens
    ):
        return True
    if (
        candidate.cache_write_input_tokens is not None
        and reference.cache_write_input_tokens is not None
        and candidate.cache_write_input_tokens < reference.cache_write_input_tokens
    ):
        return True
    return (
        candidate.reasoning_output_tokens is not None
        and reference.reasoning_output_tokens is not None
        and candidate.reasoning_output_tokens < reference.reasoning_output_tokens
    )


def _current_breakdown(state: TurnUsageState) -> UsageBreakdown:
    """Compute the current UsageBreakdown from state or return an all-None breakdown."""
    if state.is_anomalous or state.latest_total is None:
        return UsageBreakdown()
    breakdown, _ = compute_delta_breakdown(state.baseline_total, state.latest_total)
    return breakdown if breakdown is not None else UsageBreakdown()


def _anomalous_result(
    state: TurnUsageState,
    *,
    sample_id: str,
    reason: str | None,
    partial_if_prior: bool = False,
) -> UsageDeltaResult:
    """Record an invalid or anomalous usage sample without clamping or discarding evidence."""
    if not partial_if_prior:
        status = UsageStatus.UNKNOWN
    elif state.is_anomalous:
        status = (
            state.status
            if state.status in {UsageStatus.UNKNOWN, UsageStatus.PARTIAL}
            else UsageStatus.UNKNOWN
        )
    else:
        status = UsageStatus.PARTIAL if state.latest_total is not None else UsageStatus.UNKNOWN
    next_state = replace(
        state,
        seen_sample_ids=state.seen_sample_ids | {sample_id},
        revision=state.revision + 1,
        status=status,
        is_anomalous=True,
        coverage_reason=reason,
    )
    return UsageDeltaResult(
        state=next_state,
        breakdown=UsageBreakdown(),
        is_duplicate=False,
        is_valid_sample=False,
        is_correction=False,
    )


def apply_usage_snapshot(
    state: TurnUsageState,
    *,
    sample_id: str,
    observed_at_ms: int,
    total_snapshot: TokenUsageSnapshot,
    snapshot_turn_id: str,
    is_final_boundary: bool = False,
) -> UsageDeltaResult:
    """Apply a cumulative total snapshot to turn state (never using `last` in deltas)."""
    # Spec §16.5: ignore/reject events belonging to a different turnId (e.g. historical attach).
    if snapshot_turn_id != state.turn_id:
        return UsageDeltaResult(
            state=state,
            breakdown=_current_breakdown(state),
            is_duplicate=False,
            is_valid_sample=False,
            is_correction=False,
        )

    if sample_id in state.seen_sample_ids or total_snapshot in state.seen_snapshots:
        # Spec §16.5: duplicate/replayed snapshots must not double-count or bump revision.
        return UsageDeltaResult(
            state=state,
            breakdown=_current_breakdown(state),
            is_duplicate=True,
            is_valid_sample=True,
            is_correction=False,
        )

    valid_sample, invalid_reason = validate_usage_snapshot(total_snapshot)
    if not valid_sample:
        return _anomalous_result(
            state, sample_id=sample_id, reason=invalid_reason, partial_if_prior=True
        )

    if state.latest_total is not None and _is_snapshot_less_than(
        total_snapshot, state.latest_total
    ):
        # Out-of-order stale snapshot from an earlier or identical millisecond must not overwrite
        # newer counters; only a strictly later timestamp indicates a counter decrease anomaly.
        if (
            state.latest_observed_at_ms is not None
            and observed_at_ms <= state.latest_observed_at_ms
        ):
            return UsageDeltaResult(
                state=state,
                breakdown=_current_breakdown(state),
                is_duplicate=True,
                is_valid_sample=True,
                is_correction=False,
            )
        return _anomalous_result(state, sample_id=sample_id, reason="counter_decrease_within_turn")

    breakdown, delta_error = compute_delta_breakdown(state.baseline_total, total_snapshot)
    if breakdown is None:
        return _anomalous_result(state, sample_id=sample_id, reason=delta_error)

    next_observed_at_ms = (
        max(state.latest_observed_at_ms, observed_at_ms)
        if state.latest_observed_at_ms is not None
        else observed_at_ms
    )

    if state.is_anomalous:
        # Spec §16.5: quarantined turn stays UNKNOWN/PARTIAL until explicit reconciliation.
        quarantined_status = (
            state.status
            if state.status in {UsageStatus.UNKNOWN, UsageStatus.PARTIAL}
            else UsageStatus.UNKNOWN
        )
        next_state = replace(
            state,
            latest_total=total_snapshot,
            latest_sample_id=sample_id,
            latest_observed_at_ms=next_observed_at_ms,
            seen_sample_ids=state.seen_sample_ids | {sample_id},
            seen_snapshots=state.seen_snapshots | {total_snapshot},
            revision=state.revision + 1,
            status=quarantined_status,
            is_anomalous=True,
            coverage_reason=state.coverage_reason,
        )
        return UsageDeltaResult(
            state=next_state,
            breakdown=UsageBreakdown(),
            is_duplicate=False,
            is_valid_sample=True,
            is_correction=False,
        )

    was_final = state.status is UsageStatus.FINAL
    next_status = UsageStatus.FINAL if (is_final_boundary or was_final) else UsageStatus.LIVE
    next_revision = state.revision + 1 if state.latest_total is not None else state.revision

    next_state = replace(
        state,
        latest_total=total_snapshot,
        latest_sample_id=sample_id,
        latest_observed_at_ms=next_observed_at_ms,
        seen_sample_ids=state.seen_sample_ids | {sample_id},
        seen_snapshots=state.seen_snapshots | {total_snapshot},
        revision=next_revision,
        status=next_status,
        source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
        is_anomalous=False,
        coverage_reason=None,
    )
    return UsageDeltaResult(
        state=next_state,
        breakdown=breakdown,
        is_duplicate=False,
        is_valid_sample=True,
        is_correction=was_final,
    )


def mark_turn_finalized(state: TurnUsageState) -> TurnUsageState:
    """Finalize turn usage after verified turn boundary if not anomalous."""
    if state.is_anomalous:
        return state
    if state.latest_total is None:
        return replace(
            state,
            revision=state.revision + 1,
            status=UsageStatus.UNKNOWN,
            source=UsageSource.UNKNOWN,
            coverage_reason="missing_usage_snapshot_on_turn_completion",
        )
    return replace(state, status=UsageStatus.FINAL)


def mark_shared_turn_usage(state: TurnUsageState) -> TurnUsageState:
    """Flag a turn usage record as shared across steers without duplicating usage (§16.4)."""
    return state if state.shared_turn_usage else replace(state, shared_turn_usage=True)


def to_turn_usage_record(
    state: TurnUsageState,
    *,
    observed_at: datetime,
    finalized_at: datetime | None = None,
) -> TurnUsageRecord:
    """Convert TurnUsageState into an immutable TurnUsageRecord schema for API/storage."""
    return TurnUsageRecord(
        id=state.record_id,
        thread_id=state.thread_id,
        turn_id=state.turn_id,
        prompt_id=state.prompt_id,
        counter_epoch=state.counter_epoch,
        revision=state.revision,
        baseline_sample_id=state.baseline_sample_id,
        end_sample_id=state.latest_sample_id,
        breakdown=_current_breakdown(state),
        status=state.status,
        source=state.source,
        shared_turn_usage=state.shared_turn_usage,
        coverage_reason=state.coverage_reason,
        observed_at=observed_at,
        finalized_at=finalized_at,
    )


def build_unallocated_usage_gap(
    *,
    account_namespace: str,
    thread_id: str,
    counter_epoch: int,
    interval_start_turn_id: str | None,
    interval_end_turn_id: str | None,
    baseline_total: TokenUsageSnapshot,
    end_total: TokenUsageSnapshot,
    reason: str = "missing_intermediate_turn_snapshots",
) -> UnallocatedUsageGap:
    """Record unallocated multi-turn delta without ever splitting tokens evenly across turns."""
    # Spec §16.5 / AC-51: missing snapshot boundaries across turns go to usage_unallocated.
    breakdown, err = compute_delta_breakdown(baseline_total, end_total)
    resolved_breakdown = breakdown if breakdown is not None else UsageBreakdown()
    resolved_reason = reason if err is None else f"{reason}:{err}"
    return UnallocatedUsageGap(
        account_namespace=account_namespace,
        thread_id=thread_id,
        counter_epoch=counter_epoch,
        interval_start_turn_id=interval_start_turn_id,
        interval_end_turn_id=interval_end_turn_id,
        breakdown=resolved_breakdown,
        reason=resolved_reason,
    )


def reconcile_anomalous_turn_state(
    state: TurnUsageState,
    *,
    reconciled_total: TokenUsageSnapshot,
    sample_id: str,
    observed_at_ms: int,
    is_final_boundary: bool = True,
) -> UsageDeltaResult:
    """Explicitly reconcile an anomalous turn state using a verified cumulative snapshot."""
    valid_sample, invalid_reason = validate_usage_snapshot(reconciled_total)
    if not valid_sample:
        return _anomalous_result(state, sample_id=sample_id, reason=invalid_reason)

    breakdown, delta_error = compute_delta_breakdown(state.baseline_total, reconciled_total)
    if breakdown is None:
        return _anomalous_result(state, sample_id=sample_id, reason=delta_error)

    next_status = UsageStatus.FINAL if is_final_boundary else UsageStatus.LIVE
    next_state = replace(
        state,
        latest_total=reconciled_total,
        latest_sample_id=sample_id,
        latest_observed_at_ms=observed_at_ms,
        seen_sample_ids=state.seen_sample_ids | {sample_id},
        seen_snapshots=state.seen_snapshots | {reconciled_total},
        revision=state.revision + 1,
        status=next_status,
        source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
        is_anomalous=False,
        coverage_reason=None,
    )
    return UsageDeltaResult(
        state=next_state,
        breakdown=breakdown,
        is_duplicate=False,
        is_valid_sample=True,
        is_correction=True,
    )
