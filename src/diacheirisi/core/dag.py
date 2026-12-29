"""Pure workflow DAG validator, topological layering, and parallel overlap analysis."""

import hashlib
import json
from collections import deque
from collections.abc import Set as AbstractSet

from diacheirisi.core.path_scope import normalize_scope_pattern, scopes_overlap
from diacheirisi.schemas.enums import DependencyCondition, GateType, TaskType, WorkspaceMode
from diacheirisi.schemas.workflow import (
    WorkflowDefinition,
    WorkflowTaskTemplate,
    WorkflowValidationIssue,
    WorkflowValidationResult,
)

BUILT_IN_GATE_NAMES: frozenset[str] = frozenset({gate.value for gate in GateType})


def compute_workflow_hash(definition: WorkflowDefinition) -> str:
    """Compute a deterministic SHA-256 digest of a canonical workflow definition."""
    payload = definition.model_dump(by_alias=True, mode="json")
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return f"sha256:{hashlib.sha256(encoded).hexdigest()}"


def _find_cycle_nodes(
    task_keys: tuple[str, ...],
    adjacency: dict[str, list[str]],
) -> tuple[str, ...]:
    """Locate a deterministic cycle path among tasks when Kahn's sort leaves nodes."""
    # 0 = unvisited, 1 = visiting, 2 = done
    color: dict[str, int] = {key: 0 for key in task_keys}
    stack: list[str] = []

    def _dfs(node: str) -> tuple[str, ...] | None:
        color[node] = 1
        stack.append(node)
        for nxt in adjacency[node]:
            if color[nxt] == 1:
                idx = stack.index(nxt)
                return (*stack[idx:], nxt)
            if color[nxt] == 0:
                found = _dfs(nxt)
                if found is not None:
                    return found
        stack.pop()
        color[node] = 2
        return None

    for key in task_keys:
        if color[key] == 0:
            cycle = _dfs(key)
            if cycle is not None:
                return cycle
    return ()


def _validate_task_node(
    idx: int,
    task: WorkflowTaskTemplate,
    *,
    task_map: dict[str, WorkflowTaskTemplate],
    known_gates: AbstractSet[str],
    allow_code_condition: bool,
    policy_soft_limit: int | None,
    errors: list[WorkflowValidationIssue],
    warnings: list[WorkflowValidationIssue],
) -> None:
    """Validate dependencies, scopes, gates, and budget consistency for a single task."""
    base_path = f"tasks[{idx}]"
    for dep_idx, dep in enumerate(task.depends_on):
        dep_path = f"{base_path}.dependsOn[{dep_idx}]"
        if dep.task_id == task.logical_key:
            errors.append(
                WorkflowValidationIssue(
                    code="SELF_DEPENDENCY",
                    severity="error",
                    path=dep_path,
                    message=f"Task '{task.logical_key}' cannot depend on itself",
                    task_key=task.logical_key,
                )
            )
        elif dep.task_id not in task_map:
            errors.append(
                WorkflowValidationIssue(
                    code="MISSING_DEPENDENCY_NODE",
                    severity="error",
                    path=dep_path,
                    message=(
                        f"Task '{task.logical_key}' depends on unknown predecessor '{dep.task_id}'"
                    ),
                    task_key=task.logical_key,
                )
            )

        if not allow_code_condition and dep.condition is DependencyCondition.CODE:
            errors.append(
                WorkflowValidationIssue(
                    code="UNSUPPORTED_CODE_DEPENDENCY",
                    severity="error",
                    path=f"{dep_path}.condition",
                    message="Dependency condition 'code' is supported from P3 (hỗ trợ từ P3)",
                    task_key=task.logical_key,
                )
            )

        if dep.optional:
            missing_art = dep.condition is DependencyCondition.ARTIFACT and not dep.artifact_type
            missing_ack = (
                dep.condition is DependencyCondition.ACCEPTED
                and dep.fallback_ref is None
                and not task.optional
            )
            if missing_art or missing_ack:
                errors.append(
                    WorkflowValidationIssue(
                        code="INVALID_OPTIONAL_EDGE",
                        severity="error",
                        path=dep_path,
                        message=(
                            "Optional dependency requires artifactType (for artifact edges) "
                            "or explicit fallback/manual acceptance"
                        ),
                        task_key=task.logical_key,
                    )
                )

    for scope_field, patterns in (
        ("readPaths", task.scope.read_paths),
        ("writePaths", task.scope.write_paths),
        ("deniedPaths", task.scope.denied_paths),
    ):
        for pat_idx, pattern in enumerate(patterns):
            try:
                normalize_scope_pattern(pattern)
            except ValueError as exc:
                errors.append(
                    WorkflowValidationIssue(
                        code="INVALID_SCOPE_PATH",
                        severity="error",
                        path=f"{base_path}.scope.{scope_field}[{pat_idx}]",
                        message=str(exc),
                        task_key=task.logical_key,
                    )
                )

    if (
        task.scope.workspace_mode is WorkspaceMode.ISOLATED_WRITE
        and not task.scope.write_paths
        and task.type is not TaskType.MANUAL
    ):
        errors.append(
            WorkflowValidationIssue(
                code="EMPTY_WRITE_SCOPE",
                severity="error",
                path=f"{base_path}.scope.writePaths",
                message=(
                    f"Writer task '{task.logical_key}' in isolated-write mode must declare "
                    "non-empty writePaths"
                ),
                task_key=task.logical_key,
            )
        )

    for gate_idx, gate_name in enumerate(task.gates):
        if gate_name not in known_gates:
            errors.append(
                WorkflowValidationIssue(
                    code="UNKNOWN_GATE",
                    severity="error",
                    path=f"{base_path}.gates[{gate_idx}]",
                    message=f"Unknown gate '{gate_name}' on task '{task.logical_key}'",
                    task_key=task.logical_key,
                )
            )
    for ac_idx, ac in enumerate(task.acceptance_criteria):
        for gate_name in ac.gate_ids:
            if gate_name not in known_gates:
                errors.append(
                    WorkflowValidationIssue(
                        code="UNKNOWN_GATE",
                        severity="error",
                        path=f"{base_path}.acceptanceCriteria[{ac_idx}].gateIds",
                        message=f"Unknown gate '{gate_name}' in acceptance criterion '{ac.id}'",
                        task_key=task.logical_key,
                    )
                )

    if task.budget.soft_token_limit is not None and task.budget.soft_token_limit < 1:
        errors.append(
            WorkflowValidationIssue(
                code="INVALID_TASK_BUDGET",
                severity="error",
                path=f"{base_path}.budget.softTokenLimit",
                message=f"Task '{task.logical_key}' softTokenLimit must be >= 1",
                task_key=task.logical_key,
            )
        )
    if (
        policy_soft_limit is not None
        and task.budget.soft_token_limit is not None
        and task.budget.soft_token_limit > policy_soft_limit
    ):
        warnings.append(
            WorkflowValidationIssue(
                code="BUDGET_EXCEEDS_WORKFLOW_LIMIT",
                severity="warning",
                path=f"{base_path}.budget.softTokenLimit",
                message=(
                    f"Task '{task.logical_key}' softTokenLimit exceeds workflow policy "
                    "softTokenLimit"
                ),
                task_key=task.logical_key,
            )
        )


def validate_workflow_definition(
    definition: WorkflowDefinition,
    *,
    known_gates: AbstractSet[str] = BUILT_IN_GATE_NAMES,
    allow_code_condition: bool = False,
) -> WorkflowValidationResult:
    """Validate DAG structure, scopes, gates, and parallel write overlaps without side effects."""
    errors: list[WorkflowValidationIssue] = []
    warnings: list[WorkflowValidationIssue] = []
    definition_hash = compute_workflow_hash(definition)

    task_map: dict[str, WorkflowTaskTemplate] = {}
    ordered_keys: list[str] = []
    for idx, task in enumerate(definition.tasks):
        if task.logical_key in task_map:
            errors.append(
                WorkflowValidationIssue(
                    code="DUPLICATE_TASK_KEY",
                    severity="error",
                    path=f"tasks[{idx}].logicalKey",
                    message=f"Duplicate task logicalKey '{task.logical_key}'",
                    task_key=task.logical_key,
                )
            )
        else:
            task_map[task.logical_key] = task
            ordered_keys.append(task.logical_key)

    for idx, task in enumerate(definition.tasks):
        _validate_task_node(
            idx,
            task,
            task_map=task_map,
            known_gates=known_gates,
            allow_code_condition=allow_code_condition,
            policy_soft_limit=definition.policy.soft_token_limit,
            errors=errors,
            warnings=warnings,
        )

    # Build DAG adjacency (predecessor -> successor) over valid distinct edges.
    adjacency: dict[str, list[str]] = {key: [] for key in ordered_keys}
    predecessors: dict[str, list[str]] = {key: [] for key in ordered_keys}
    in_degree: dict[str, int] = {key: 0 for key in ordered_keys}
    seen_edges: set[tuple[str, str]] = set()

    for key in ordered_keys:
        task = task_map[key]
        for dep in task.depends_on:
            if (
                dep.task_id in task_map
                and dep.task_id != key
                and (dep.task_id, key) not in seen_edges
            ):
                seen_edges.add((dep.task_id, key))
                adjacency[dep.task_id].append(key)
                predecessors[key].append(dep.task_id)
                in_degree[key] += 1

    queue: deque[str] = deque(key for key in ordered_keys if in_degree[key] == 0)
    topo_order: list[str] = []
    while queue:
        cur = queue.popleft()
        topo_order.append(cur)
        for nxt in adjacency[cur]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                queue.append(nxt)

    layers: dict[str, int] = {}
    if len(topo_order) != len(ordered_keys):
        cycle = _find_cycle_nodes(tuple(ordered_keys), adjacency)
        cycle_text = " -> ".join(cycle) if cycle else "cycle detected"
        errors.append(
            WorkflowValidationIssue(
                code="DAG_CYCLE",
                severity="error",
                path="tasks",
                message=f"Workflow graph contains a dependency cycle: {cycle_text}",
                task_key=cycle[0] if cycle else None,
            )
        )
        topo_order = []
    else:
        for key in topo_order:
            preds = predecessors[key]
            layers[key] = 0 if not preds else 1 + max(layers[p] for p in preds)

        # Compute reachability closure to detect potentially parallel writer tasks.
        ancestors: dict[str, set[str]] = {}
        for key in topo_order:
            anc: set[str] = set()
            for pred in predecessors[key]:
                anc.add(pred)
                anc.update(ancestors[pred])
            ancestors[key] = anc

        for idx_a, key_a in enumerate(ordered_keys):
            task_a = task_map[key_a]
            for key_b in ordered_keys[idx_a + 1 :]:
                if key_a in ancestors[key_b] or key_b in ancestors[key_a]:
                    continue
                task_b = task_map[key_b]
                if not (
                    task_a.scope.workspace_mode is WorkspaceMode.ISOLATED_WRITE
                    or task_b.scope.workspace_mode is WorkspaceMode.ISOLATED_WRITE
                ):
                    continue
                try:
                    overlaps = scopes_overlap(task_a.scope.write_paths, task_b.scope.write_paths)
                except ValueError:
                    overlaps = False
                if overlaps:
                    warnings.append(
                        WorkflowValidationIssue(
                            code="PARALLEL_SCOPE_OVERLAP",
                            severity="warning",
                            path="tasks",
                            message=(
                                f"Parallel tasks '{key_a}' and '{key_b}' have overlapping "
                                "writePaths; scheduler will serialize via path reservations"
                            ),
                            task_key=key_a,
                        )
                    )

    return WorkflowValidationResult(
        valid=not errors,
        errors=tuple(errors),
        warnings=tuple(warnings),
        topo_order=tuple(topo_order),
        layers=layers,
        definition_hash=definition_hash,
    )
