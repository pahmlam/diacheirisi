"""Tests for pure DAG validation, Hypothesis AC-06 DAG properties, and safe workflow_io."""

from __future__ import annotations

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from diacheirisi.core.dag import validate_workflow_definition
from diacheirisi.core.workflow_io import (
    MAX_WORKFLOW_BYTES,
    export_workflow_json,
    export_workflow_yaml,
    import_workflow_text,
)
from diacheirisi.schemas.domain import TaskDependency, TaskScope
from diacheirisi.schemas.enums import DependencyCondition, WorkspaceMode
from diacheirisi.schemas.errors import WorkflowInvalidError
from diacheirisi.schemas.workflow import WorkflowDefinition, WorkflowTaskTemplate


# Build a minimal valid WorkflowTaskTemplate for DAG validation tests.
def _task(
    key: str,
    *,
    depends_on: tuple[TaskDependency, ...] = (),
    write_paths: tuple[str, ...] = ("src/**",),
    workspace_mode: WorkspaceMode = WorkspaceMode.ISOLATED_WRITE,
    gates: tuple[str, ...] = ("scope",),
) -> WorkflowTaskTemplate:
    return WorkflowTaskTemplate(
        logical_key=key,
        title=f"Task {key}",
        objective=f"Execute {key}",
        depends_on=depends_on,
        scope=TaskScope(workspace_mode=workspace_mode, write_paths=write_paths),
        gates=gates,
    )


# Verify DAG validator rejects cycles, missing nodes, self-deps, duplicate keys, and code edges.
def test_dag_rejects_cycle_missing_self_duplicate_and_code_condition() -> None:
    cycle_def = WorkflowDefinition(
        name="cycle-wf",
        tasks=(
            _task(
                "a",
                depends_on=(TaskDependency(task_id="b", condition=DependencyCondition.ACCEPTED),),
            ),
            _task(
                "b",
                depends_on=(TaskDependency(task_id="a", condition=DependencyCondition.ACCEPTED),),
            ),
        ),
    )
    cycle_res = validate_workflow_definition(cycle_def)
    assert cycle_res.valid is False
    assert any(err.code == "DAG_CYCLE" for err in cycle_res.errors)
    assert cycle_res.topo_order == ()

    missing_def = WorkflowDefinition(
        name="missing-wf",
        tasks=(
            _task(
                "a",
                depends_on=(
                    TaskDependency(task_id="ghost", condition=DependencyCondition.ACCEPTED),
                ),
            ),
        ),
    )
    missing_res = validate_workflow_definition(missing_def)
    assert missing_res.valid is False
    assert any(err.code == "MISSING_DEPENDENCY_NODE" for err in missing_res.errors)

    self_def = WorkflowDefinition(
        name="self-wf",
        tasks=(
            _task(
                "a",
                depends_on=(TaskDependency(task_id="a", condition=DependencyCondition.ACCEPTED),),
            ),
        ),
    )
    self_res = validate_workflow_definition(self_def)
    assert self_res.valid is False
    assert any(err.code == "SELF_DEPENDENCY" for err in self_res.errors)

    dup_def = WorkflowDefinition(
        name="dup-wf",
        tasks=(_task("dup"), _task("dup")),
    )
    dup_res = validate_workflow_definition(dup_def)
    assert dup_res.valid is False
    assert any(err.code == "DUPLICATE_TASK_KEY" for err in dup_res.errors)

    code_def = WorkflowDefinition(
        name="code-dep-wf",
        tasks=(
            _task("a"),
            _task(
                "b",
                depends_on=(TaskDependency(task_id="a", condition=DependencyCondition.CODE),),
            ),
        ),
    )
    code_res = validate_workflow_definition(code_def)
    assert code_res.valid is False
    code_errs = [err for err in code_res.errors if err.code == "UNSUPPORTED_CODE_DEPENDENCY"]
    assert len(code_errs) == 1
    assert "supported from P3" in code_errs[0].message
    assert "hỗ trợ từ P3" in code_errs[0].message


# Verify parallel write-scope overlap emits warning while sequential or disjoint tasks do not.
def test_dag_emits_parallel_scope_overlap_warning_only_for_concurrent_writers() -> None:
    parallel_overlap = WorkflowDefinition(
        name="overlap-wf",
        tasks=(
            _task("t1", write_paths=("src/api/**",)),
            _task("t2", write_paths=("src/api/routes.py",)),
        ),
    )
    res_overlap = validate_workflow_definition(parallel_overlap)
    assert res_overlap.valid is True
    assert any(w.code == "PARALLEL_SCOPE_OVERLAP" for w in res_overlap.warnings)

    sequential_same_scope = WorkflowDefinition(
        name="seq-wf",
        tasks=(
            _task("t1", write_paths=("src/**",)),
            _task(
                "t2",
                depends_on=(TaskDependency(task_id="t1", condition=DependencyCondition.ACCEPTED),),
                write_paths=("src/**",),
            ),
        ),
    )
    res_seq = validate_workflow_definition(sequential_same_scope)
    assert res_seq.valid is True
    assert res_seq.warnings == ()
    assert res_seq.topo_order == ("t1", "t2")
    assert res_seq.layers == {"t1": 0, "t2": 1}

    disjoint_parallel = WorkflowDefinition(
        name="disjoint-wf",
        tasks=(
            _task("t1", write_paths=("src/*.py",)),
            _task("t2", write_paths=("src/*.md",)),
        ),
    )
    res_disjoint = validate_workflow_definition(disjoint_parallel)
    assert res_disjoint.valid is True
    assert res_disjoint.warnings == ()


# Verify AC-06 random acyclic task graphs always yield valid topological order and layer ranks.
@given(
    node_count=st.integers(min_value=1, max_value=12),
    seed_data=st.data(),
)
@settings(max_examples=60)
def test_ac06_hypothesis_random_dag_topo_and_layers(
    node_count: int,
    seed_data: st.DataObject,
) -> None:
    keys = [f"n{i}" for i in range(node_count)]
    edges: dict[str, list[str]] = {k: [] for k in keys}
    for i in range(node_count):
        for j in range(i + 1, node_count):
            if seed_data.draw(st.booleans()):
                edges[keys[j]].append(keys[i])

    # Shuffle template order to ensure validator handles arbitrary input declaration order.
    shuffled_indices = seed_data.draw(st.permutations(list(range(node_count))))
    tasks = tuple(
        _task(
            keys[idx],
            depends_on=tuple(
                TaskDependency(task_id=pred, condition=DependencyCondition.ACCEPTED)
                for pred in edges[keys[idx]]
            ),
            write_paths=(f"pkg_{idx}/**",),
        )
        for idx in shuffled_indices
    )
    definition = WorkflowDefinition(name="prop-dag", tasks=tasks)
    res = validate_workflow_definition(definition)
    assert res.valid is True
    assert res.errors == ()
    assert len(res.topo_order) == node_count
    pos = {key: idx for idx, key in enumerate(res.topo_order)}
    for key in keys:
        for pred in edges[key]:
            assert pos[pred] < pos[key]
            assert res.layers[pred] < res.layers[key]


# Verify workflow_io round-trips YAML/JSON and rejects custom tags, alias bombs, and oversize.
def test_workflow_io_roundtrip_and_security_rejections() -> None:
    wf = WorkflowDefinition(
        name="demo-dag",
        tasks=(
            _task("plan", write_paths=(), workspace_mode=WorkspaceMode.READ_ONLY),
            _task(
                "impl",
                depends_on=(
                    TaskDependency(task_id="plan", condition=DependencyCondition.ACCEPTED),
                ),
                write_paths=("src/**",),
            ),
        ),
    )
    yaml_text = export_workflow_yaml(wf)
    json_text = export_workflow_json(wf)
    assert import_workflow_text(yaml_text, fmt="yaml") == wf
    assert import_workflow_text(json_text, fmt="json") == wf

    # Custom YAML tags must fail closed with INVALID_WORKFLOW.
    custom_tag_yaml = (
        "schemaVersion: 1\nname: !!python/object/apply:os.system ['echo hi']\ntasks: []\n"
    )
    with pytest.raises(WorkflowInvalidError):
        import_workflow_text(custom_tag_yaml, fmt="yaml")

    # Billion-laughs YAML alias expansion bomb must be blocked by node/alias limit.
    bomb_lines = ["a: &a ['x', 'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x']"]
    prev = "a"
    for idx in range(1, 6):
        cur = f"b{idx}"
        refs = ", ".join(f"*{prev}" for _ in range(10))
        bomb_lines.append(f"{cur}: &{cur} [{refs}]")
        prev = cur
    with pytest.raises(WorkflowInvalidError, match="expansion limit"):
        import_workflow_text("\n".join(bomb_lines), fmt="yaml")

    # Recursive anchor/alias cycles must also be rejected.
    recursive_yaml = "root: &r [*r]\n"
    with pytest.raises(WorkflowInvalidError):
        import_workflow_text(recursive_yaml, fmt="yaml")

    # Oversized payload > 512 KiB must be rejected before parsing.
    oversized = "name: big\n" + (" " * (MAX_WORKFLOW_BYTES + 64))
    with pytest.raises(WorkflowInvalidError, match="maximum size"):
        import_workflow_text(oversized, fmt="yaml")
