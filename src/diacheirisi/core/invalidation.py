"""Pure STALE invalidation propagation across tasks, snapshots, and candidates (Spec §8.4)."""

from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass

from diacheirisi.schemas.enums import (
    DependencyCondition,
    IntegrationSnapshotState,
    TaskStatus,
)

_STALE_ELIGIBLE_STATUSES: frozenset[TaskStatus] = frozenset(
    {
        TaskStatus.VALIDATING,
        TaskStatus.REVIEWING,
        TaskStatus.AWAITING_ACCEPTANCE,
        TaskStatus.COMPLETED,
        TaskStatus.RETRY_WAIT,
    }
)
_ACTIVE_TASK_STATUSES: frozenset[TaskStatus] = frozenset(
    {TaskStatus.RESERVED, TaskStatus.RUNNING, TaskStatus.RECONCILING}
)


@dataclass(frozen=True, slots=True)
class InvalidationTaskNode:
    """Task snapshot evaluated during upstream STALE invalidation propagation."""

    task_id: str
    logical_key: str
    status: TaskStatus
    active_attempt_id: str | None = None
    bound_artifact_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class InvalidationEdge:
    """Directed dependency edge evaluated for STALE propagation."""

    task_id: str
    predecessor_id: str
    condition: DependencyCondition
    optional: bool = False


@dataclass(frozen=True, slots=True)
class InvalidationSnapshotNode:
    """Integration snapshot evaluated for upstream STALE propagation."""

    snapshot_id: str
    state: IntegrationSnapshotState
    upstream_task_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class InvalidationPlan:
    """Deterministic invalidation targets computed without mutating persistence or worktrees."""

    stale_snapshot_ids: tuple[str, ...]
    stale_task_ids: tuple[str, ...]
    requeue_pending_task_ids: tuple[str, ...]
    affected_running_task_ids: tuple[str, ...]
    affected_attempt_ids: tuple[str, ...]
    invalidate_candidate: bool
    reasons_by_task: dict[str, str]


def propagate_stale_invalidation(
    *,
    tasks: Sequence[InvalidationTaskNode],
    edges: Sequence[InvalidationEdge],
    snapshots: Sequence[InvalidationSnapshotNode] = (),
    changed_task_ids: Sequence[str] = (),
    changed_artifact_ids: Sequence[str] = (),
    reason: str = "upstream_changed",
) -> InvalidationPlan:
    """Compute affected snapshots, STALE tasks, requeued READY tasks, and active attempts."""
    task_map = {task.task_id: task for task in tasks}
    outgoing: dict[str, list[InvalidationEdge]] = {task.task_id: [] for task in tasks}
    for edge in edges:
        if edge.predecessor_id in outgoing:
            outgoing[edge.predecessor_id].append(edge)

    changed_task_set = set(changed_task_ids)
    changed_art_set = set(changed_artifact_ids)

    stale_snapshots: list[str] = []
    stale_snapshot_set: set[str] = set()
    invalidated_tasks: set[str] = set()
    reasons_by_task: dict[str, str] = {}
    queue: deque[str] = deque()

    def _mark_task(task_id: str, task_reason: str) -> None:
        if task_id in changed_task_set or task_id not in task_map:
            return
        if task_id not in invalidated_tasks:
            invalidated_tasks.add(task_id)
            reasons_by_task[task_id] = task_reason
            queue.append(task_id)

    # Seed from snapshots whose upstream tasks changed.
    for snap in snapshots:
        if (
            snap.state is not IntegrationSnapshotState.STALE
            and set(snap.upstream_task_ids) & changed_task_set
        ):
            stale_snapshot_set.add(snap.snapshot_id)
            stale_snapshots.append(snap.snapshot_id)

    # Seed from changed tasks via artifact/code edges and tasks bound to changed artifacts.
    for changed_id in changed_task_ids:
        for edge in outgoing.get(changed_id, ()):
            if edge.condition in {DependencyCondition.ARTIFACT, DependencyCondition.CODE}:
                _mark_task(
                    edge.task_id,
                    f"{reason}:{edge.condition.value}_from_{changed_id}",
                )

    if changed_art_set:
        for task in tasks:
            if set(task.bound_artifact_ids) & changed_art_set:
                _mark_task(task.task_id, f"{reason}:artifact_invalidated")

    # Seed from tasks consuming snapshots that became stale.
    if stale_snapshot_set:
        stale_snap_upstreams: set[str] = set()
        for snap in snapshots:
            if snap.snapshot_id in stale_snapshot_set:
                stale_snap_upstreams.update(snap.upstream_task_ids)
        for edge in edges:
            if (
                edge.condition is DependencyCondition.CODE
                and edge.predecessor_id in stale_snap_upstreams
            ):
                _mark_task(edge.task_id, f"{reason}:snapshot_stale")

    # Transitive closure across artifact, code, and accepted edges from invalidated tasks.
    while queue:
        cur_id = queue.popleft()
        for snap in snapshots:
            if (
                snap.snapshot_id not in stale_snapshot_set
                and snap.state is not IntegrationSnapshotState.STALE
                and cur_id in snap.upstream_task_ids
            ):
                stale_snapshot_set.add(snap.snapshot_id)
                stale_snapshots.append(snap.snapshot_id)
        for edge in outgoing.get(cur_id, ()):
            if edge.condition in {
                DependencyCondition.ARTIFACT,
                DependencyCondition.CODE,
                DependencyCondition.ACCEPTED,
            }:
                _mark_task(edge.task_id, f"{reason}:transitive_from_{cur_id}")

    stale_task_ids: list[str] = []
    requeue_pending_task_ids: list[str] = []
    affected_running_task_ids: list[str] = []
    affected_attempt_ids: list[str] = []

    for task in tasks:
        if task.task_id not in invalidated_tasks:
            continue
        if task.status in _STALE_ELIGIBLE_STATUSES:
            stale_task_ids.append(task.task_id)
        elif task.status is TaskStatus.READY:
            requeue_pending_task_ids.append(task.task_id)
        elif task.status is TaskStatus.PENDING:
            if task.bound_artifact_ids:
                requeue_pending_task_ids.append(task.task_id)
        elif task.status in _ACTIVE_TASK_STATUSES:
            affected_running_task_ids.append(task.task_id)
            if task.active_attempt_id is not None:
                affected_attempt_ids.append(task.active_attempt_id)

    invalidate_candidate = bool(
        stale_snapshots or stale_task_ids or requeue_pending_task_ids or affected_running_task_ids
    )
    return InvalidationPlan(
        stale_snapshot_ids=tuple(stale_snapshots),
        stale_task_ids=tuple(stale_task_ids),
        requeue_pending_task_ids=tuple(requeue_pending_task_ids),
        affected_running_task_ids=tuple(affected_running_task_ids),
        affected_attempt_ids=tuple(affected_attempt_ids),
        invalidate_candidate=invalidate_candidate,
        reasons_by_task=reasons_by_task,
    )
