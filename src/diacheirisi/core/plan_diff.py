"""Pure deterministic plan revision diff and change-kind classification (Spec §8.4)."""

from diacheirisi.schemas.domain import TaskDependency
from diacheirisi.schemas.enums import ReplanChangeKind
from diacheirisi.schemas.planner import PlanDiffResult, PlanTaskChange
from diacheirisi.schemas.workflow import WorkflowDefinition, WorkflowTaskTemplate


def _dep_signature(dep: TaskDependency) -> tuple[str, str, str | None, bool, str | None]:
    """Build a comparable canonical signature tuple for a task dependency edge."""
    return (
        dep.task_id,
        dep.condition.value,
        dep.artifact_type,
        dep.optional,
        dep.fallback_ref,
    )


def _diff_shared_task(
    prev_task: WorkflowTaskTemplate,
    next_task: WorkflowTaskTemplate,
) -> tuple[PlanTaskChange, bool]:
    """Compute per-task changes between two versions of the same logical task key."""
    prev_dep_ids = {dep.task_id for dep in prev_task.depends_on}
    next_dep_ids = {dep.task_id for dep in next_task.depends_on}
    added_deps = tuple(
        dep.task_id for dep in next_task.depends_on if dep.task_id not in prev_dep_ids
    )
    removed_deps = tuple(
        dep.task_id for dep in prev_task.depends_on if dep.task_id not in next_dep_ids
    )
    deps_changed = sorted(_dep_signature(d) for d in prev_task.depends_on) != sorted(
        _dep_signature(d) for d in next_task.depends_on
    )

    scope_changed = prev_task.scope != next_task.scope
    gates_changed = (
        tuple(prev_task.gates) != tuple(next_task.gates)
        or prev_task.acceptance_criteria != next_task.acceptance_criteria
    )
    objective_changed = (
        prev_task.objective != next_task.objective
        or prev_task.title != next_task.title
        or prev_task.type is not next_task.type
        or prev_task.agent_profile_id != next_task.agent_profile_id
        or prev_task.expected_artifacts != next_task.expected_artifacts
        or prev_task.native_delegation != next_task.native_delegation
        or prev_task.optional != next_task.optional
    )
    budget_changed = prev_task.budget != next_task.budget
    priority_changed = prev_task.priority != next_task.priority

    has_semantic_change = (
        deps_changed or scope_changed or gates_changed or objective_changed or budget_changed
    )
    is_modified = has_semantic_change or priority_changed

    parts: list[str] = []
    if added_deps:
        parts.append(f"+deps({','.join(added_deps)})")
    if removed_deps:
        parts.append(f"-deps({','.join(removed_deps)})")
    if deps_changed and not added_deps and not removed_deps:
        parts.append("deps-updated")
    if scope_changed:
        parts.append("scope")
    if gates_changed:
        parts.append("gates")
    if objective_changed:
        parts.append("objective")
    if budget_changed:
        parts.append("budget")
    if priority_changed:
        parts.append("priority")

    change = PlanTaskChange(
        logical_key=next_task.logical_key,
        change_type="modified" if is_modified else "unchanged",
        added_dependencies=added_deps,
        removed_dependencies=removed_deps,
        scope_changed=scope_changed,
        gates_changed=gates_changed,
        objective_changed=objective_changed,
        budget_changed=budget_changed,
        priority_changed=priority_changed,
        summary=", ".join(parts) if parts else "unchanged",
    )
    return change, has_semantic_change


def compute_plan_diff(
    prev: WorkflowDefinition | None,
    next_def: WorkflowDefinition,
    *,
    base_revision: int | None = None,
    target_revision: int = 1,
) -> PlanDiffResult:
    """Compute a deterministic structural diff and change kind between two workflow definitions."""
    if prev is None:
        added_keys = tuple(task.logical_key for task in next_def.tasks)
        changes = tuple(
            PlanTaskChange(
                logical_key=task.logical_key,
                change_type="added",
                added_dependencies=tuple(dep.task_id for dep in task.depends_on),
                summary=f"added task '{task.logical_key}'",
            )
            for task in next_def.tasks
        )
        return PlanDiffResult(
            base_revision=base_revision,
            target_revision=target_revision,
            added_tasks=added_keys,
            removed_tasks=(),
            modified_tasks=(),
            task_changes=changes,
            policy_changed=False,
            change_kind=ReplanChangeKind.SCOPE_OR_GATE_CHANGE,
        )

    prev_map = {task.logical_key: task for task in prev.tasks}
    next_map = {task.logical_key: task for task in next_def.tasks}

    added_tasks: list[str] = []
    removed_tasks: list[str] = []
    modified_tasks: list[str] = []
    task_changes: list[PlanTaskChange] = []
    any_semantic_change = False

    for next_task in next_def.tasks:
        key = next_task.logical_key
        prev_task = prev_map.get(key)
        if prev_task is None:
            added_tasks.append(key)
            any_semantic_change = True
            task_changes.append(
                PlanTaskChange(
                    logical_key=key,
                    change_type="added",
                    added_dependencies=tuple(dep.task_id for dep in next_task.depends_on),
                    summary=f"added task '{key}'",
                )
            )
        else:
            change, semantic = _diff_shared_task(prev_task, next_task)
            if change.change_type == "modified":
                modified_tasks.append(key)
            if semantic:
                any_semantic_change = True
            task_changes.append(change)

    for prev_task in prev.tasks:
        key = prev_task.logical_key
        if key not in next_map:
            removed_tasks.append(key)
            any_semantic_change = True
            task_changes.append(
                PlanTaskChange(
                    logical_key=key,
                    change_type="removed",
                    removed_dependencies=tuple(dep.task_id for dep in prev_task.depends_on),
                    summary=f"removed task '{key}'",
                )
            )

    policy_changed = prev.policy != next_def.policy
    change_kind = (
        ReplanChangeKind.REORDER_ONLY
        if not added_tasks and not removed_tasks and not policy_changed and not any_semantic_change
        else ReplanChangeKind.SCOPE_OR_GATE_CHANGE
    )

    return PlanDiffResult(
        base_revision=base_revision,
        target_revision=target_revision,
        added_tasks=tuple(added_tasks),
        removed_tasks=tuple(removed_tasks),
        modified_tasks=tuple(modified_tasks),
        task_changes=tuple(task_changes),
        policy_changed=policy_changed,
        change_kind=change_kind,
    )
