"""Tests for per-turn cumulative usage accounting, edge values, steers, and convergence."""

from datetime import UTC, datetime

from hypothesis import given, settings
from hypothesis import strategies as st

from diacheirisi.core.usage import (
    TokenUsageSnapshot,
    apply_usage_snapshot,
    compute_delta_breakdown,
    create_turn_usage_state,
    mark_shared_turn_usage,
    mark_turn_finalized,
    seed_baseline_from_attach,
    to_turn_usage_record,
)
from diacheirisi.schemas.enums import UsageSource, UsageStatus


# Verify AC-28 accounts cached/reasoning subsets without double-counting and marks missing UNKNOWN.
def test_ac28_cumulative_subset_and_missing_returns_unknown() -> None:
    state = create_turn_usage_state(
        record_id="u_1",
        account_namespace="acct_1",
        thread_id="thr_1",
        turn_id="trn_1",
        counter_epoch=0,
        baseline_total=TokenUsageSnapshot.zero(),
        baseline_sample_id="smp_base",
    )
    snap = TokenUsageSnapshot(
        input_tokens=1000,
        cached_input_tokens=600,
        cache_write_input_tokens=50,
        output_tokens=200,
        reasoning_output_tokens=80,
        runtime_reported_total_tokens=1200,
    )
    res = apply_usage_snapshot(
        state,
        sample_id="smp_1",
        observed_at_ms=1000,
        total_snapshot=snap,
        snapshot_turn_id="trn_1",
        is_final_boundary=True,
    )
    assert res.is_valid_sample is True
    assert res.breakdown.input_tokens == 1000
    assert res.breakdown.cached_input_tokens == 600
    assert res.breakdown.uncached_input_tokens == 400
    assert res.breakdown.output_tokens == 200
    assert res.breakdown.reasoning_output_tokens == 80
    # Spec §16.4: total = input + output; cached and reasoning are subsets, never added again.
    assert res.breakdown.total_tokens == 1200
    assert res.breakdown.cache_hit_rate == 0.6
    assert res.state.status is UsageStatus.FINAL

    missing_state = create_turn_usage_state(
        record_id="u_missing",
        account_namespace="acct_1",
        thread_id="thr_1",
        turn_id="trn_missing",
        counter_epoch=0,
        baseline_total=TokenUsageSnapshot.zero(),
    )
    finalized_missing = mark_turn_finalized(missing_state)
    assert finalized_missing.status is UsageStatus.UNKNOWN
    assert finalized_missing.source is UsageSource.UNKNOWN
    record = to_turn_usage_record(
        finalized_missing,
        observed_at=datetime(2026, 6, 1, 0, 0, 0, tzinfo=UTC),
    )
    assert record.breakdown.input_tokens is None
    assert record.breakdown.total_tokens is None


# Verify AC-46 computes exact non-overlapping per-turn deltas across three consecutive turns.
def test_ac46_three_turns_compute_exact_per_turn_deltas() -> None:
    turn_totals = [
        TokenUsageSnapshot(
            input_tokens=500,
            cached_input_tokens=100,
            cache_write_input_tokens=50,
            output_tokens=120,
            reasoning_output_tokens=40,
            runtime_reported_total_tokens=620,
        ),
        TokenUsageSnapshot(
            input_tokens=1300,
            cached_input_tokens=600,
            cache_write_input_tokens=80,
            output_tokens=300,
            reasoning_output_tokens=90,
            runtime_reported_total_tokens=1600,
        ),
        TokenUsageSnapshot(
            input_tokens=2000,
            cached_input_tokens=1100,
            cache_write_input_tokens=80,
            output_tokens=450,
            reasoning_output_tokens=150,
            runtime_reported_total_tokens=2450,
        ),
    ]

    baseline = TokenUsageSnapshot.zero()
    per_turn_inputs: list[int] = []
    per_turn_outputs: list[int] = []
    per_turn_totals: list[int] = []

    for idx, cumulative in enumerate(turn_totals, start=1):
        state = create_turn_usage_state(
            record_id=f"u_{idx}",
            account_namespace="acct_1",
            thread_id="thr_1",
            turn_id=f"trn_{idx}",
            counter_epoch=0,
            baseline_total=baseline,
        )
        res = apply_usage_snapshot(
            state,
            sample_id=f"smp_{idx}",
            observed_at_ms=idx * 1000,
            total_snapshot=cumulative,
            snapshot_turn_id=f"trn_{idx}",
            is_final_boundary=True,
        )
        assert res.breakdown.input_tokens is not None
        assert res.breakdown.output_tokens is not None
        assert res.breakdown.total_tokens is not None
        per_turn_inputs.append(res.breakdown.input_tokens)
        per_turn_outputs.append(res.breakdown.output_tokens)
        per_turn_totals.append(res.breakdown.total_tokens)
        baseline = cumulative

    assert per_turn_inputs == [500, 800, 700]
    assert per_turn_outputs == [120, 180, 150]
    assert per_turn_totals == [620, 980, 850]
    assert sum(per_turn_inputs) == turn_totals[-1].input_tokens
    assert sum(per_turn_outputs) == turn_totals[-1].output_tokens


# Verify AC-47 prevents double counting on replayed/duplicate snapshots and late corrections.
def test_ac47_last_replay_never_double_counted() -> None:
    state = create_turn_usage_state(
        record_id="u_1",
        account_namespace="acct_1",
        thread_id="thr_1",
        turn_id="trn_1",
        counter_epoch=0,
        baseline_total=TokenUsageSnapshot.zero(),
    )
    snap_1 = TokenUsageSnapshot(
        input_tokens=400,
        cached_input_tokens=100,
        cache_write_input_tokens=0,
        output_tokens=100,
        reasoning_output_tokens=20,
        runtime_reported_total_tokens=500,
    )
    snap_2 = TokenUsageSnapshot(
        input_tokens=900,
        cached_input_tokens=300,
        cache_write_input_tokens=0,
        output_tokens=250,
        reasoning_output_tokens=70,
        runtime_reported_total_tokens=1150,
    )

    first = apply_usage_snapshot(
        state,
        sample_id="smp_1",
        observed_at_ms=1000,
        total_snapshot=snap_1,
        snapshot_turn_id="trn_1",
    )
    second = apply_usage_snapshot(
        first.state,
        sample_id="smp_2",
        observed_at_ms=2000,
        total_snapshot=snap_2,
        snapshot_turn_id="trn_1",
        is_final_boundary=True,
    )
    # Replay exact same sample_id and new sample_id with identical snapshot -> ignored.
    replay_same_id = apply_usage_snapshot(
        second.state,
        sample_id="smp_2",
        observed_at_ms=2001,
        total_snapshot=snap_2,
        snapshot_turn_id="trn_1",
    )
    replay_new_id = apply_usage_snapshot(
        replay_same_id.state,
        sample_id="smp_3",
        observed_at_ms=2002,
        total_snapshot=snap_2,
        snapshot_turn_id="trn_1",
    )
    # Out-of-order replay of earlier snap_1 -> ignored without dropping snap_2.
    stale_earlier = apply_usage_snapshot(
        replay_new_id.state,
        sample_id="smp_4",
        observed_at_ms=1500,
        total_snapshot=snap_1,
        snapshot_turn_id="trn_1",
    )

    assert replay_same_id.is_duplicate is True
    assert replay_new_id.is_duplicate is True
    assert stale_earlier.is_duplicate is True
    assert stale_earlier.breakdown.total_tokens == 1150
    assert stale_earlier.state.revision == second.state.revision


# Verify AC-48 handles zero deltas, missing fields, int64 precision, and invalid samples cleanly.
def test_ac48_edge_values_zero_missing_int64_invalid_never_clamp_or_nan() -> None:
    zero_snap = TokenUsageSnapshot.zero()
    zero_breakdown, err = compute_delta_breakdown(zero_snap, zero_snap)
    assert err is None
    assert zero_breakdown is not None
    assert zero_breakdown.total_tokens == 0
    assert zero_breakdown.cache_hit_rate is None

    # Int64-scale counts retain exact integer precision and serialize as decimal strings.
    big_base = TokenUsageSnapshot(
        input_tokens=2**53,
        cached_input_tokens=2**52,
        cache_write_input_tokens=0,
        output_tokens=100,
        reasoning_output_tokens=10,
        runtime_reported_total_tokens=None,
    )
    big_end = TokenUsageSnapshot(
        input_tokens=(2**53) + 12_345,
        cached_input_tokens=(2**52) + 2_345,
        cache_write_input_tokens=0,
        output_tokens=500,
        reasoning_output_tokens=50,
        runtime_reported_total_tokens=None,
    )
    big_state = create_turn_usage_state(
        record_id="u_big",
        account_namespace="acct_1",
        thread_id="thr_1",
        turn_id="trn_big",
        counter_epoch=0,
        baseline_total=big_base,
    )
    big_res = apply_usage_snapshot(
        big_state,
        sample_id="smp_big",
        observed_at_ms=1000,
        total_snapshot=big_end,
        snapshot_turn_id="trn_big",
        is_final_boundary=True,
    )
    assert big_res.breakdown.input_tokens == 12_345
    assert big_res.breakdown.runtime_reported_total_tokens is None
    record = to_turn_usage_record(
        big_res.state,
        observed_at=datetime(2026, 6, 1, 0, 0, 0, tzinfo=UTC),
    )
    assert '"inputTokens":"12345"' in record.model_dump_json(by_alias=True)

    # Invalid sample (cached > input) is never clamped and marks state anomalous.
    invalid_snap = TokenUsageSnapshot(
        input_tokens=100,
        cached_input_tokens=150,
        cache_write_input_tokens=0,
        output_tokens=50,
        reasoning_output_tokens=10,
    )
    invalid_state = create_turn_usage_state(
        record_id="u_bad",
        account_namespace="acct_1",
        thread_id="thr_1",
        turn_id="trn_bad",
        counter_epoch=0,
        baseline_total=TokenUsageSnapshot.zero(),
    )
    invalid_res = apply_usage_snapshot(
        invalid_state,
        sample_id="smp_bad",
        observed_at_ms=1000,
        total_snapshot=invalid_snap,
        snapshot_turn_id="trn_bad",
    )
    assert invalid_res.is_valid_sample is False
    assert invalid_res.state.is_anomalous is True
    assert invalid_res.state.status is UsageStatus.UNKNOWN
    assert invalid_res.state.coverage_reason == "cached_exceeds_input"
    assert invalid_res.breakdown.input_tokens is None

    # Counter decrease below baseline is never clamped to 0.
    decreased_snap = TokenUsageSnapshot(
        input_tokens=10,
        cached_input_tokens=0,
        cache_write_input_tokens=0,
        output_tokens=0,
        reasoning_output_tokens=0,
    )
    dec_breakdown, dec_err = compute_delta_breakdown(
        TokenUsageSnapshot(
            input_tokens=50,
            cached_input_tokens=0,
            cache_write_input_tokens=0,
            output_tokens=0,
            reasoning_output_tokens=0,
        ),
        decreased_snap,
    )
    assert dec_breakdown is None
    assert dec_err == "counter_decrease_below_baseline"


# Verify AC-52 marks steered turns as shared_turn_usage without duplicating token counts.
def test_ac52_steer_creates_shared_turn_usage_without_duplication() -> None:
    state = create_turn_usage_state(
        record_id="u_steer",
        account_namespace="acct_1",
        thread_id="thr_1",
        turn_id="trn_1",
        counter_epoch=0,
        baseline_total=TokenUsageSnapshot.zero(),
        prompt_id="pmt_initial",
    )
    steered_state = mark_shared_turn_usage(state)
    assert steered_state.shared_turn_usage is True

    res = apply_usage_snapshot(
        steered_state,
        sample_id="smp_1",
        observed_at_ms=1000,
        total_snapshot=TokenUsageSnapshot(
            input_tokens=600,
            cached_input_tokens=200,
            cache_write_input_tokens=0,
            output_tokens=150,
            reasoning_output_tokens=30,
            runtime_reported_total_tokens=750,
        ),
        snapshot_turn_id="trn_1",
        is_final_boundary=True,
    )
    record = to_turn_usage_record(
        res.state,
        observed_at=datetime(2026, 6, 1, 0, 0, 0, tzinfo=UTC),
        finalized_at=datetime(2026, 6, 1, 0, 0, 1, tzinfo=UTC),
    )
    assert record.shared_turn_usage is True
    assert record.breakdown.total_tokens == 750


# Verify resume/fork attach snapshots seed baseline and ignore mismatched historical turnIds.
def test_resume_fork_historical_turn_id_baseline_seeding() -> None:
    historical = TokenUsageSnapshot(
        input_tokens=2000,
        cached_input_tokens=500,
        cache_write_input_tokens=0,
        output_tokens=400,
        reasoning_output_tokens=50,
        runtime_reported_total_tokens=2400,
    )
    seeded, valid, reason = seed_baseline_from_attach(
        historical,
        snapshot_turn_id="trn_hist_1",
        expected_historical_turn_id="trn_hist_1",
    )
    assert valid is True
    assert reason is None
    assert seeded == historical

    _, diff_valid, diff_reason = seed_baseline_from_attach(
        historical,
        snapshot_turn_id="trn_other",
        expected_historical_turn_id="trn_hist_1",
    )
    assert diff_valid is True
    assert diff_reason == "attach_snapshot_turn_id_differs"

    new_turn = create_turn_usage_state(
        record_id="u_new",
        account_namespace="acct_1",
        thread_id="thr_1",
        turn_id="trn_new",
        counter_epoch=1,
        baseline_total=seeded,
    )
    # Historical attach event bearing trn_hist_1 must not be attributed to trn_new.
    ignored = apply_usage_snapshot(
        new_turn,
        sample_id="smp_hist",
        observed_at_ms=500,
        total_snapshot=historical,
        snapshot_turn_id="trn_hist_1",
    )
    assert ignored.is_valid_sample is False
    assert ignored.state == new_turn


# Verify arbitrary duplicate and out-of-order monotonic snapshots converge to identical deltas.
@given(
    deltas=st.lists(
        st.tuples(
            st.integers(min_value=0, max_value=5000),
            st.integers(min_value=0, max_value=5000),
            st.integers(min_value=0, max_value=500),
            st.integers(min_value=0, max_value=1000),
            st.integers(min_value=0, max_value=1000),
        ),
        min_size=1,
        max_size=8,
    ),
    order_seed=st.randoms(use_true_random=False),
)
@settings(max_examples=80)
def test_arbitrary_duplicate_and_out_of_order_cumulative_snapshots_converge(
    deltas: list[tuple[int, int, int, int, int]],
    order_seed: object,
) -> None:
    import random

    assert isinstance(order_seed, random.Random)
    baseline = TokenUsageSnapshot.zero()
    events: list[tuple[str, int, TokenUsageSnapshot]] = []

    cur_uncached = 0
    cur_cached = 0
    cur_write = 0
    cur_non_reasoning_out = 0
    cur_reasoning_out = 0

    for idx, (d_uncached, d_cached, d_write, d_out, d_reason) in enumerate(deltas, start=1):
        cur_uncached += d_uncached
        cur_cached += d_cached
        cur_write += d_write
        cur_non_reasoning_out += d_out
        cur_reasoning_out += d_reason
        snap = TokenUsageSnapshot(
            input_tokens=cur_uncached + cur_cached,
            cached_input_tokens=cur_cached,
            cache_write_input_tokens=cur_write,
            output_tokens=cur_non_reasoning_out + cur_reasoning_out,
            reasoning_output_tokens=cur_reasoning_out,
            runtime_reported_total_tokens=(
                cur_uncached + cur_cached + cur_non_reasoning_out + cur_reasoning_out
            ),
        )
        events.append((f"smp_{idx}", idx * 100, snap))

    expected_breakdown, err = compute_delta_breakdown(baseline, events[-1][2])
    assert err is None
    assert expected_breakdown is not None

    # Duplicate events (same and distinct sample_id) and shuffle delivery order.
    scrambled = list(events)
    for idx, (_, ts, snap) in enumerate(events):
        scrambled.append((f"smp_dup_{idx}", ts, snap))
        scrambled.append(events[idx])
    order_seed.shuffle(scrambled)

    state = create_turn_usage_state(
        record_id="u_prop",
        account_namespace="acct_1",
        thread_id="thr_1",
        turn_id="trn_prop",
        counter_epoch=0,
        baseline_total=baseline,
    )
    for sample_id, ts, snap in scrambled:
        res = apply_usage_snapshot(
            state,
            sample_id=sample_id,
            observed_at_ms=ts,
            total_snapshot=snap,
            snapshot_turn_id="trn_prop",
        )
        state = res.state

    final_state = mark_turn_finalized(state)
    record = to_turn_usage_record(
        final_state,
        observed_at=datetime(2026, 6, 1, 0, 0, 0, tzinfo=UTC),
    )
    assert final_state.status is UsageStatus.FINAL
    assert record.breakdown == expected_breakdown


# Verify anomalous usage stays quarantined (UNKNOWN/PARTIAL) across subsequent valid samples.
def test_anomalous_usage_stays_quarantined_across_subsequent_valid_samples() -> None:
    bad_snap = TokenUsageSnapshot(
        input_tokens=100,
        cached_input_tokens=150,
        cache_write_input_tokens=0,
        output_tokens=40,
        reasoning_output_tokens=10,
    )
    valid_snap = TokenUsageSnapshot(
        input_tokens=500,
        cached_input_tokens=100,
        cache_write_input_tokens=0,
        output_tokens=80,
        reasoning_output_tokens=20,
        runtime_reported_total_tokens=580,
    )

    # Case 1: Anomalous first sample -> UNKNOWN stays quarantined after later valid final sample.
    unknown_state = create_turn_usage_state(
        record_id="u_anom_unknown",
        account_namespace="acct_1",
        thread_id="thr_1",
        turn_id="trn_1",
        counter_epoch=0,
        baseline_total=TokenUsageSnapshot.zero(),
    )
    bad_res = apply_usage_snapshot(
        unknown_state,
        sample_id="smp_bad_1",
        observed_at_ms=1000,
        total_snapshot=bad_snap,
        snapshot_turn_id="trn_1",
    )
    assert bad_res.state.is_anomalous is True
    assert bad_res.state.status is UsageStatus.UNKNOWN

    after_valid = apply_usage_snapshot(
        bad_res.state,
        sample_id="smp_good_2",
        observed_at_ms=2000,
        total_snapshot=valid_snap,
        snapshot_turn_id="trn_1",
        is_final_boundary=True,
    )
    assert after_valid.state.is_anomalous is True
    assert after_valid.state.status is UsageStatus.UNKNOWN
    assert after_valid.state.coverage_reason == "cached_exceeds_input"
    assert after_valid.breakdown.total_tokens is None
    assert mark_turn_finalized(after_valid.state).status is UsageStatus.UNKNOWN

    # Case 2: Valid sample followed by anomalous sample -> PARTIAL stays quarantined, never FINAL.
    prior_valid = TokenUsageSnapshot(
        input_tokens=200,
        cached_input_tokens=50,
        cache_write_input_tokens=0,
        output_tokens=30,
        reasoning_output_tokens=5,
        runtime_reported_total_tokens=230,
    )
    partial_state = create_turn_usage_state(
        record_id="u_anom_partial",
        account_namespace="acct_1",
        thread_id="thr_1",
        turn_id="trn_2",
        counter_epoch=0,
        baseline_total=TokenUsageSnapshot.zero(),
    )
    step1 = apply_usage_snapshot(
        partial_state,
        sample_id="smp_p1",
        observed_at_ms=1000,
        total_snapshot=prior_valid,
        snapshot_turn_id="trn_2",
    )
    assert step1.state.status is UsageStatus.LIVE
    step2 = apply_usage_snapshot(
        step1.state,
        sample_id="smp_p2_bad",
        observed_at_ms=2000,
        total_snapshot=bad_snap,
        snapshot_turn_id="trn_2",
    )
    assert step2.state.is_anomalous is True
    assert step2.state.status is UsageStatus.PARTIAL

    step3 = apply_usage_snapshot(
        step2.state,
        sample_id="smp_p3_good",
        observed_at_ms=3000,
        total_snapshot=valid_snap,
        snapshot_turn_id="trn_2",
        is_final_boundary=True,
    )
    assert step3.state.is_anomalous is True
    assert step3.state.status is UsageStatus.PARTIAL
    assert step3.breakdown.total_tokens is None
    assert mark_turn_finalized(step3.state).status is UsageStatus.PARTIAL


# Verify same-millisecond out-of-order snapshots do not trigger false counter_decrease_within_turn.
def test_same_millisecond_out_of_order_snapshot_avoids_false_decrease_anomaly() -> None:
    state = create_turn_usage_state(
        record_id="u_same_ms",
        account_namespace="acct_1",
        thread_id="thr_1",
        turn_id="trn_1",
        counter_epoch=0,
        baseline_total=TokenUsageSnapshot.zero(),
    )
    snap_higher = TokenUsageSnapshot(
        input_tokens=800,
        cached_input_tokens=200,
        cache_write_input_tokens=0,
        output_tokens=150,
        reasoning_output_tokens=30,
        runtime_reported_total_tokens=950,
    )
    snap_lower = TokenUsageSnapshot(
        input_tokens=300,
        cached_input_tokens=50,
        cache_write_input_tokens=0,
        output_tokens=40,
        reasoning_output_tokens=10,
        runtime_reported_total_tokens=340,
    )

    first = apply_usage_snapshot(
        state,
        sample_id="smp_high",
        observed_at_ms=5000,
        total_snapshot=snap_higher,
        snapshot_turn_id="trn_1",
    )
    same_ms_ooo = apply_usage_snapshot(
        first.state,
        sample_id="smp_low_same_ms",
        observed_at_ms=5000,
        total_snapshot=snap_lower,
        snapshot_turn_id="trn_1",
    )
    assert same_ms_ooo.is_duplicate is True
    assert same_ms_ooo.is_valid_sample is True
    assert same_ms_ooo.state.is_anomalous is False
    assert same_ms_ooo.state.coverage_reason is None
    assert same_ms_ooo.state.latest_total == snap_higher
    assert same_ms_ooo.breakdown.total_tokens == 950

    later_ms_decrease = apply_usage_snapshot(
        same_ms_ooo.state,
        sample_id="smp_low_later_ms",
        observed_at_ms=5001,
        total_snapshot=snap_lower,
        snapshot_turn_id="trn_1",
    )
    assert later_ms_decrease.is_valid_sample is False
    assert later_ms_decrease.state.is_anomalous is True
    assert later_ms_decrease.state.coverage_reason == "counter_decrease_within_turn"
