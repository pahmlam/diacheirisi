"""Tests for scheduler (AC-09), path_scope (AC-12), leases (AC-59), budgets (AC-64), AC-62/51."""

from __future__ import annotations

import pytest

from diacheirisi.core.budget import (
    BudgetLedgerRecord,
    compute_token_headroom,
    evaluate_budget_admission,
    evaluate_budget_thresholds,
)
from diacheirisi.core.leases import (
    LeaseRecord,
    assert_lease_fenced,
    compute_lease_expiry_ms,
    compute_renew_interval_ms,
    is_lease_expired,
)
from diacheirisi.core.path_scope import (
    normalize_scope_pattern,
    patterns_overlap,
    scopes_overlap,
)
from diacheirisi.core.policy import (
    HUMAN_REQUIRED_WORKFLOW_ACTIONS,
    PolicyLayer,
    evaluate_action,
    intersect_policy_layers,
)
from diacheirisi.core.scheduler import (
    ActiveAttemptInfo,
    ActivePathReservation,
    SchedulerCandidateTask,
    SchedulerSnapshot,
    can_admit_native_child,
    compute_effective_priority,
    evaluate_candidate_admission,
    select_next_candidates,
)
from diacheirisi.core.usage import (
    TokenUsageSnapshot,
    apply_usage_snapshot,
    build_unallocated_usage_gap,
    create_turn_usage_state,
    reconcile_anomalous_turn_state,
)
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    BlockingReason,
    BudgetDimension,
    BudgetScopeType,
    LeaseResourceType,
    LeaseState,
    PathAccessMode,
    PolicyDecisionKind,
    RunStatus,
    TaskStatus,
    UsageStatus,
    WorkspaceMode,
)
from diacheirisi.schemas.errors import StateConflictError


# Build a SchedulerCandidateTask with sane defaults for scheduler unit tests.
def _cand(
    task_id: str,
    *,
    project_id: str = "proj_1",
    repo_identity: str = "/repos/r1/.git",
    run_id: str = "run_1",
    priority: int = 50,
    ready_at_ms: int = 1_000_000,
    profile_id: str = "default@1",
    profile_max_concurrent: int | None = None,
    project_max_active: int | None = None,
    run_max_active: int = 3,
    workspace_mode: WorkspaceMode = WorkspaceMode.ISOLATED_WRITE,
    write_paths: tuple[str, ...] = ("src/**",),
    allow_scope_overlap_override: bool = False,
    is_review_task: bool = False,
    is_supervisor_task: bool = False,
    budget_ledgers: tuple[BudgetLedgerRecord, ...] = (),
) -> SchedulerCandidateTask:
    return SchedulerCandidateTask(
        task_id=task_id,
        logical_key=task_id,
        project_id=project_id,
        project_trusted=True,
        repo_identity=repo_identity,
        run_id=run_id,
        run_status=RunStatus.RUNNING,
        task_status=TaskStatus.READY,
        task_revision=1,
        priority=priority,
        ready_at_ms=ready_at_ms,
        profile_id=profile_id,
        profile_max_concurrent=profile_max_concurrent,
        project_max_active=project_max_active,
        run_max_active=run_max_active,
        workspace_mode=workspace_mode,
        write_paths=write_paths,
        allow_scope_overlap_override=allow_scope_overlap_override,
        is_review_task=is_review_task,
        is_supervisor_task=is_supervisor_task,
        budget_ledgers=budget_ledgers,
    )


# Verify scheduler ordering respects priority, aging bonus, and fair-share across projects.
def test_scheduler_ordering_priority_aging_and_fair_share() -> None:
    now_ms = 10_000_000
    assert compute_effective_priority(50, ready_at_ms=now_ms - 600_000, now_ms=now_ms) == 60
    assert compute_effective_priority(80, ready_at_ms=now_ms - 6_000_000, now_ms=now_ms) == 100

    # Low-priority task aged 40 minutes (50 + 40 = 90) beats newer priority 70 task.
    aged = _cand(
        "t_aged",
        project_id="proj_a",
        priority=50,
        ready_at_ms=now_ms - 2_400_000,
        write_paths=("a/**",),
    )
    fresh_high = _cand(
        "t_fresh",
        project_id="proj_a",
        priority=70,
        ready_at_ms=now_ms - 10_000,
        write_paths=("b/**",),
    )
    # Two same-priority, same-ready_at tasks from different projects prefer fewer active attempts.
    busy_proj_task = _cand(
        "t_busy_proj",
        project_id="proj_busy",
        run_id="run_busy",
        priority=60,
        ready_at_ms=now_ms,
        write_paths=("c/**",),
    )
    idle_proj_task = _cand(
        "t_idle_proj",
        project_id="proj_idle",
        run_id="run_idle",
        priority=60,
        ready_at_ms=now_ms,
        write_paths=("d/**",),
    )

    snapshot = SchedulerSnapshot(
        now_ms=now_ms,
        max_active_managed_attempts=5,
        max_active_per_project=3,
        active_attempts=(
            ActiveAttemptInfo(
                attempt_id="att_busy",
                task_id="t_prev",
                project_id="proj_busy",
                run_id="run_prev",
                profile_id="default@1",
                kind="managed",
            ),
        ),
        candidates=(fresh_high, busy_proj_task, idle_proj_task, aged),
    )
    admitted = select_next_candidates(snapshot)
    assert [c.task_id for c in admitted] == [
        "t_aged",
        "t_fresh",
        "t_idle_proj",
        "t_busy_proj",
    ]


# Verify AC-09 enforces global/project/run/profile caps and counts external/supervisor separately.
def test_ac09_scheduler_caps_and_separate_external_supervisor_counting() -> None:
    now_ms = 1_000_000
    external_and_supervisor = (
        ActiveAttemptInfo(
            attempt_id="att_ext_1",
            task_id="t_ext",
            project_id="proj_1",
            run_id="run_1",
            profile_id="p_limited",
            kind="external",
        ),
        ActiveAttemptInfo(
            attempt_id="att_sup_1",
            task_id="t_sup_active",
            project_id="proj_1",
            run_id="run_1",
            profile_id="p_limited",
            kind="supervisor",
        ),
    )

    # Managed worker should be admitted even though external + supervisor attempts exist.
    worker = _cand(
        "t_worker",
        project_id="proj_1",
        run_id="run_1",
        profile_id="p_limited",
        profile_max_concurrent=1,
        project_max_active=1,
        run_max_active=1,
        write_paths=("src/**",),
    )
    sup_candidate = _cand(
        "t_sup_2",
        project_id="proj_1",
        run_id="run_1",
        is_supervisor_task=True,
        workspace_mode=WorkspaceMode.READ_ONLY,
        write_paths=(),
    )
    snap = SchedulerSnapshot(
        now_ms=now_ms,
        max_active_managed_attempts=1,
        max_active_per_project=1,
        max_supervisor_attempts=1,
        active_attempts=external_and_supervisor,
        candidates=(worker, sup_candidate),
    )
    assert evaluate_candidate_admission(snap, worker).admitted is True
    sup_dec = evaluate_candidate_admission(snap, sup_candidate)
    assert sup_dec.admitted is False
    assert sup_dec.reason_detail == "supervisor_cap_reached"

    # Once a managed attempt fills profile/run/project cap, additional managed candidates wait.
    with_managed = SchedulerSnapshot(
        now_ms=now_ms,
        max_active_managed_attempts=4,
        max_active_per_project=2,
        active_attempts=(
            ActiveAttemptInfo(
                attempt_id="att_m1",
                task_id="t_m1",
                project_id="proj_1",
                run_id="run_1",
                profile_id="p_limited",
                kind="managed",
            ),
        ),
    )
    prof_blocked = evaluate_candidate_admission(
        with_managed,
        _cand("t_prof", profile_id="p_limited", profile_max_concurrent=1, run_id="run_2"),
    )
    assert prof_blocked.admitted is False
    assert prof_blocked.reason_detail == "profile_cap_reached"

    run_blocked = evaluate_candidate_admission(
        with_managed,
        _cand("t_run", run_id="run_1", run_max_active=1),
    )
    assert run_blocked.admitted is False
    assert run_blocked.reason_detail == "run_cap_reached"

    proj_blocked = evaluate_candidate_admission(
        with_managed,
        _cand("t_proj", project_max_active=1, run_id="run_2"),
    )
    assert proj_blocked.admitted is False
    assert proj_blocked.reason_detail == "project_cap_reached"


# Verify AC-12 path_scope normalization, conservative overlap math, and scheduler scope conflicts.
def test_ac12_path_scope_normalization_overlap_and_scheduler_conflict() -> None:
    assert normalize_scope_pattern("./src/api/./*.py") == "src/api/*.py"
    assert normalize_scope_pattern("Src/API/*.PY", case_sensitive=False) == "src/api/*.py"
    for invalid in (
        "",
        "   ",
        "/etc/passwd",
        "../secret",
        "src/app/../api/*.py",
        "src\\app.py",
        "C:foo.py",
        "a\x00b",
    ):
        with pytest.raises(ValueError):
            normalize_scope_pattern(invalid)

    assert patterns_overlap("src/**", "src/api/routes.py") is True
    assert patterns_overlap("src/**", "docs/**") is False
    assert patterns_overlap("src/*.py", "src/*.md") is False
    assert scopes_overlap(("src/a.py",), ("docs/**", "src/**")) is True
    assert scopes_overlap(("SRC/a.py",), ("src/a.py",), case_sensitive=False) is True

    # Scheduler serializes overlapping writers and blocks writers during EXCLUSIVE_INTEGRATION.
    c1 = _cand("c1", priority=80, write_paths=("src/api/**",))
    c2 = _cand("c2", priority=70, write_paths=("src/api/handler.py",))
    c3 = _cand("c3", priority=60, write_paths=("docs/**",))
    admitted = select_next_candidates(
        SchedulerSnapshot(
            now_ms=1000,
            max_active_managed_attempts=3,
            max_active_per_project=3,
            candidates=(c1, c2, c3),
        )
    )
    assert [c.task_id for c in admitted] == ["c1", "c3"]

    integ_snap = SchedulerSnapshot(
        now_ms=1000,
        active_reservations=(
            ActivePathReservation(
                repo_identity="/repos/r1/.git",
                canonical_scope="*",
                access_mode=PathAccessMode.EXCLUSIVE_INTEGRATION,
                run_id="run_int",
                task_id="t_int",
            ),
        ),
    )
    blocked = evaluate_candidate_admission(integ_snap, c1)
    assert blocked.admitted is False
    assert BlockingReason.SCOPE_CONFLICT in blocked.blocking_reasons


# Verify AC-59 lease timing helpers and assert_lease_fenced reject stale/expired/wrong leases.
def test_ac59_lease_timing_and_generation_fencing() -> None:
    assert compute_renew_interval_ms(60) == 20_000
    assert compute_lease_expiry_ms(1_000, 30) == 31_000

    active = LeaseRecord(
        id="lease_1",
        resource_type=LeaseResourceType.ATTEMPT,
        resource_key="att_1",
        owner_id="sched",
        generation=2,
        ttl_seconds=60,
        expires_at_ms=70_000,
        renewed_at_ms=10_000,
        state=LeaseState.ACTIVE,
        created_at_ms=10_000,
        updated_at_ms=10_000,
    )
    assert is_lease_expired(active, now_ms=69_999) is False
    assert is_lease_expired(active, now_ms=70_000) is True
    assert (
        assert_lease_fenced(
            active, expected_lease_id="lease_1", expected_generation=2, now_ms=50_000
        )
        == active
    )

    for bad_lease, exp_id, exp_gen, now_ms in (
        (None, "lease_1", 2, 50_000),
        (active, "lease_other", 2, 50_000),
        (active, "lease_1", 1, 50_000),
        (active, "lease_1", 2, 70_000),
    ):
        with pytest.raises(StateConflictError) as exc_info:
            assert_lease_fenced(
                bad_lease,
                expected_lease_id=exp_id,
                expected_generation=exp_gen,
                now_ms=now_ms,
            )
        assert exc_info.value.code == "LEASE_FENCING_VIOLATION"
        assert exc_info.value.http_status == 409


# Verify AC-64 budget headroom, unknownUsageTolerance, and 80%/100% threshold updates.
def test_ac64_budget_headroom_unknown_tolerance_and_thresholds() -> None:
    assert compute_token_headroom(10_000, 10) == 1_000

    ok_ledger = BudgetLedgerRecord(
        id="bdg_1",
        scope_type=BudgetScopeType.RUN,
        scope_id="run_1",
        dimension=BudgetDimension.TOKENS,
        limit_value=10_000,
        reserved=0,
        consumed=9_000,
        unknown_amount=0,
        warned_at_ms=None,
        halted_at_ms=None,
        freshness_ms=1000,
        version=1,
        updated_at_ms=1000,
    )
    assert evaluate_budget_admission([ok_ledger], admission_headroom_percent=10).allowed is True

    low_headroom = BudgetLedgerRecord(
        id="bdg_2",
        scope_type=BudgetScopeType.RUN,
        scope_id="run_1",
        dimension=BudgetDimension.TOKENS,
        limit_value=10_000,
        reserved=0,
        consumed=9_001,
        unknown_amount=0,
        warned_at_ms=None,
        halted_at_ms=None,
        freshness_ms=1000,
        version=2,
        updated_at_ms=1000,
    )
    blocked = evaluate_budget_admission([low_headroom], admission_headroom_percent=10)
    assert blocked.allowed is False
    assert blocked.blocking_reason is BlockingReason.BUDGET
    assert blocked.reason_code == "insufficient_token_headroom"

    unknown_ledger = BudgetLedgerRecord(
        id="bdg_3",
        scope_type=BudgetScopeType.PROJECT,
        scope_id="proj_1",
        dimension=BudgetDimension.TOKENS,
        limit_value=10_000,
        reserved=0,
        consumed=100,
        unknown_amount=2,
        warned_at_ms=None,
        halted_at_ms=None,
        freshness_ms=1000,
        version=1,
        updated_at_ms=1000,
    )
    assert evaluate_budget_admission([unknown_ledger], unknown_usage_tolerance=2).allowed is True
    unk_blocked = evaluate_budget_admission([unknown_ledger], unknown_usage_tolerance=1)
    assert unk_blocked.allowed is False
    assert unk_blocked.reason_code == "unknown_usage_exceeds_tolerance"

    warn_eval = evaluate_budget_thresholds(
        BudgetLedgerRecord(
            id="bdg_w",
            scope_type=BudgetScopeType.RUN,
            scope_id="run_1",
            dimension=BudgetDimension.TOKENS,
            limit_value=10_000,
            reserved=0,
            consumed=8_000,
            unknown_amount=0,
            warned_at_ms=None,
            halted_at_ms=None,
            freshness_ms=1000,
            version=1,
            updated_at_ms=1000,
        ),
        warn_percent=80,
    )
    assert warn_eval.should_warn is True and warn_eval.should_halt is False

    halt_eval = evaluate_budget_thresholds(
        BudgetLedgerRecord(
            id="bdg_h",
            scope_type=BudgetScopeType.RUN,
            scope_id="run_1",
            dimension=BudgetDimension.TOKENS,
            limit_value=10_000,
            reserved=0,
            consumed=10_250,
            unknown_amount=0,
            warned_at_ms=900,
            halted_at_ms=None,
            freshness_ms=1000,
            version=2,
            updated_at_ms=1000,
        ),
        warn_percent=80,
    )
    assert halt_eval.should_warn is False
    assert halt_eval.should_halt is True
    assert halt_eval.is_overshoot is True


# Verify AC-62 balanced vs strict matrix for auto-progressing vs human-required workflow actions.
def test_ac62_balanced_vs_strict_workflow_action_matrix() -> None:
    balanced = intersect_policy_layers(
        [PolicyLayer(layer_name="global", approval_profile=ApprovalProfile.BALANCED)]
    )
    strict = intersect_policy_layers(
        [PolicyLayer(layer_name="global", approval_profile=ApprovalProfile.STRICT)]
    )

    for auto_action in ("dispatch_task", "accept_task", "retry_task", "replan_order"):
        assert evaluate_action(balanced, auto_action).decision is PolicyDecisionKind.ALLOW
        assert evaluate_action(strict, auto_action).decision is PolicyDecisionKind.REQUIRE_HUMAN

    for human_action in HUMAN_REQUIRED_WORKFLOW_ACTIONS:
        assert evaluate_action(balanced, human_action).decision is PolicyDecisionKind.REQUIRE_HUMAN
        assert evaluate_action(strict, human_action).decision is PolicyDecisionKind.REQUIRE_HUMAN


# Verify AC-51 unallocated usage gap preserves delta without splitting and reconciles anomalies.
def test_ac51_unallocated_usage_gap_and_anomalous_reconciliation() -> None:
    gap = build_unallocated_usage_gap(
        account_namespace="acct_1",
        thread_id="thr_1",
        counter_epoch=1,
        interval_start_turn_id="trn_1",
        interval_end_turn_id="trn_3",
        baseline_total=TokenUsageSnapshot(
            input_tokens=1_000,
            cached_input_tokens=200,
            output_tokens=100,
        ),
        end_total=TokenUsageSnapshot(
            input_tokens=2_500,
            cached_input_tokens=900,
            output_tokens=450,
        ),
    )
    assert gap.breakdown.input_tokens == 1_500
    assert gap.breakdown.cached_input_tokens == 700
    assert gap.breakdown.output_tokens == 350
    assert gap.breakdown.total_tokens == 1_850

    state = create_turn_usage_state(
        record_id="u_anom",
        account_namespace="acct_1",
        thread_id="thr_1",
        turn_id="trn_2",
        counter_epoch=1,
        baseline_total=TokenUsageSnapshot.zero(),
    )
    bad = apply_usage_snapshot(
        state,
        sample_id="smp_bad",
        observed_at_ms=1000,
        total_snapshot=TokenUsageSnapshot(input_tokens=10, cached_input_tokens=50, output_tokens=5),
        snapshot_turn_id="trn_2",
    )
    assert bad.state.is_anomalous is True
    assert bad.state.status is UsageStatus.UNKNOWN

    reconciled = reconcile_anomalous_turn_state(
        bad.state,
        reconciled_total=TokenUsageSnapshot(
            input_tokens=400,
            cached_input_tokens=100,
            output_tokens=50,
            runtime_reported_total_tokens=450,
        ),
        sample_id="smp_reconciled",
        observed_at_ms=2000,
        is_final_boundary=True,
    )
    assert reconciled.is_valid_sample is True
    assert reconciled.is_correction is True
    assert reconciled.state.is_anomalous is False
    assert reconciled.state.status is UsageStatus.FINAL
    assert reconciled.breakdown.total_tokens == 450


# Verify Phase 4 native_child caps, cap isolation, limit enforceability, and host isolation.
def test_phase4_scheduler_native_child_caps_and_isolation_guards() -> None:
    active_children = (
        ActiveAttemptInfo(
            attempt_id="sub_1",
            task_id="t_parent",
            project_id="proj_1",
            run_id="run_1",
            profile_id="p_limited",
            kind="native_child",
            parent_thread_id="thr_a",
        ),
        ActiveAttemptInfo(
            attempt_id="sub_2",
            task_id="t_parent",
            project_id="proj_1",
            run_id="run_1",
            profile_id="p_limited",
            kind="native_child",
            parent_thread_id="thr_a",
        ),
    )
    assert (
        can_admit_native_child(
            active_children, parent_thread_id="thr_a", max_concurrent_per_session=2
        )
        is False
    )
    assert (
        can_admit_native_child(
            active_children, parent_thread_id="thr_b", max_concurrent_per_session=2
        )
        is True
    )

    # native_child attempts do not consume global, project, run, or profile managed caps.
    worker = _cand(
        "t_worker_isolated",
        project_id="proj_1",
        run_id="run_1",
        profile_id="p_limited",
        profile_max_concurrent=1,
        project_max_active=1,
        run_max_active=1,
        workspace_mode=WorkspaceMode.READ_ONLY,
        write_paths=(),
    )
    cap_snap = SchedulerSnapshot(
        now_ms=2_000,
        max_active_managed_attempts=1,
        max_active_per_project=1,
        active_attempts=active_children,
        candidates=(worker,),
    )
    assert evaluate_candidate_admission(cap_snap, worker).admitted is True

    # Native delegation with unenforceable limits fails closed with RUNTIME_DEGRADED.
    unenforceable = SchedulerCandidateTask(
        task_id="t_native_unenforceable",
        logical_key="t_native_unenforceable",
        project_id="proj_1",
        project_trusted=True,
        repo_identity="/repos/r1/.git",
        run_id="run_1",
        run_status=RunStatus.RUNNING,
        task_status=TaskStatus.READY,
        task_revision=1,
        priority=50,
        ready_at_ms=1_000,
        profile_id="default@1",
        workspace_mode=WorkspaceMode.READ_ONLY,
        native_delegation_allowed=True,
        native_delegation_limits_enforceable=False,
    )
    dec_unenforceable = evaluate_candidate_admission(cap_snap, unenforceable)
    assert dec_unenforceable.admitted is False
    assert BlockingReason.RUNTIME_DEGRADED in dec_unenforceable.blocking_reasons
    assert dec_unenforceable.reason_detail == "native_delegation_limits_unenforceable"

    # Non-native writer on native-enabled host requires isolated_no_native_adapter_available.
    non_native_writer = SchedulerCandidateTask(
        task_id="t_non_native_writer",
        logical_key="t_non_native_writer",
        project_id="proj_1",
        project_trusted=True,
        repo_identity="/repos/r1/.git",
        run_id="run_1",
        run_status=RunStatus.RUNNING,
        task_status=TaskStatus.READY,
        task_revision=1,
        priority=50,
        ready_at_ms=1_000,
        profile_id="default@1",
        workspace_mode=WorkspaceMode.ISOLATED_WRITE,
        native_delegation_allowed=False,
    )
    unisolated_snap = SchedulerSnapshot(
        now_ms=2_000,
        host_native_delegation_enabled=True,
        isolated_no_native_adapter_available=False,
        candidates=(non_native_writer,),
    )
    dec_unisolated = evaluate_candidate_admission(unisolated_snap, non_native_writer)
    assert dec_unisolated.admitted is False
    assert BlockingReason.RUNTIME_DEGRADED in dec_unisolated.blocking_reasons
    assert dec_unisolated.reason_detail == "native_delegation_isolation_required"

    isolated_snap = SchedulerSnapshot(
        now_ms=2_000,
        host_native_delegation_enabled=True,
        isolated_no_native_adapter_available=True,
        candidates=(non_native_writer,),
    )
    assert evaluate_candidate_admission(isolated_snap, non_native_writer).admitted is True
