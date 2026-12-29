"""Tests for pure non-exclusive blocking reason derivation for tasks and runs."""

from diacheirisi.core.blocking import (
    RunBlockingFacts,
    TaskBlockingFacts,
    derive_run_blocking_reasons,
    derive_task_blocking_reasons,
)
from diacheirisi.schemas.enums import BlockingReason, RunStatus, TaskStatus


# Verify task blocking reasons return a non-exclusive canonical set and clear for terminal states.
def test_derive_task_blocking_reasons_returns_non_exclusive_canonical_set() -> None:
    reasons = derive_task_blocking_reasons(
        TaskBlockingFacts(
            status=TaskStatus.AWAITING_ACCEPTANCE,
            has_unmet_dependencies=True,
            pending_approval_count=2,
            emergency_stop_active=True,
            quota_exhausted=True,
        )
    )
    assert reasons == (
        BlockingReason.EMERGENCY_STOP,
        BlockingReason.QUOTA,
        BlockingReason.DEPENDENCY,
        BlockingReason.APPROVAL_PENDING,
        BlockingReason.MANUAL_ACTION,
    )

    stale_reasons = derive_task_blocking_reasons(TaskBlockingFacts(status=TaskStatus.STALE))
    assert stale_reasons == (BlockingReason.DEPENDENCY,)

    for terminal in (
        TaskStatus.COMPLETED,
        TaskStatus.SKIPPED,
        TaskStatus.CANCELLED,
        TaskStatus.FAILED,
    ):
        assert (
            derive_task_blocking_reasons(
                TaskBlockingFacts(
                    status=terminal,
                    pending_approval_count=1,
                    emergency_stop_active=True,
                )
            )
            == ()
        )


# Verify run blocking reasons aggregate task reasons, run status, and clear for terminal runs.
def test_derive_run_blocking_reasons_aggregates_tasks_and_clears_when_terminal() -> None:
    reasons = derive_run_blocking_reasons(
        RunBlockingFacts(
            status=RunStatus.PAUSED,
            task_reasons=(
                frozenset({BlockingReason.APPROVAL_PENDING}),
                frozenset({BlockingReason.SCOPE_CONFLICT, BlockingReason.AUTH}),
            ),
            runtime_degraded=True,
        )
    )
    assert reasons == (
        BlockingReason.PAUSED,
        BlockingReason.AUTH,
        BlockingReason.RUNTIME_DEGRADED,
        BlockingReason.SCOPE_CONFLICT,
        BlockingReason.APPROVAL_PENDING,
    )

    plan_approval = derive_run_blocking_reasons(
        RunBlockingFacts(status=RunStatus.AWAITING_PLAN_APPROVAL)
    )
    assert plan_approval == (BlockingReason.MANUAL_ACTION,)

    for terminal in (RunStatus.COMPLETED, RunStatus.CANCELLED, RunStatus.FAILED):
        assert (
            derive_run_blocking_reasons(
                RunBlockingFacts(
                    status=terminal,
                    task_reasons=(frozenset({BlockingReason.APPROVAL_PENDING}),),
                    emergency_stop_active=True,
                )
            )
            == ()
        )
