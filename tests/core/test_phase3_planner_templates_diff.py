"""Unit tests for Phase 3 pure core modules: planner, templates, diff, invalidation, handoff."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import cast

import pytest

from diacheirisi.core._state_tables import SNAPSHOT_TRANSITIONS, TASK_TRANSITIONS
from diacheirisi.core.dag import validate_workflow_definition
from diacheirisi.core.handoff import compute_handoff_hash, compute_remaining_budget
from diacheirisi.core.invalidation import (
    InvalidationEdge,
    InvalidationSnapshotNode,
    InvalidationTaskNode,
    propagate_stale_invalidation,
)
from diacheirisi.core.messages import (
    extract_messages_from_contract,
    should_trigger_invalidation,
    validate_recipient_scope,
)
from diacheirisi.core.plan_diff import compute_plan_diff
from diacheirisi.core.planner import (
    export_strict_planner_schema,
    extract_planner_proposal_json,
    validate_planner_proposal,
)
from diacheirisi.core.policy import (
    ALWAYS_ASK_ACTIONS,
    PolicyLayer,
    evaluate_action,
    evaluate_approval_request,
    intersect_policy_layers,
)
from diacheirisi.core.state_machines import transition_snapshot, transition_task
from diacheirisi.core.templates import (
    BUILTIN_WORKFLOW_TEMPLATES,
    get_builtin_template,
    select_template_for_goal,
)
from diacheirisi.core.workflow_io import (
    MAX_WORKFLOW_BYTES,
    export_workflow_yaml,
    import_workflow_text,
)
from diacheirisi.schemas.domain import (
    AgentResultContract,
    NativeDelegationConfig,
    TaskAcceptanceCriterion,
    TaskBudget,
    TaskDependency,
    TaskScope,
)
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    DependencyCondition,
    IntegrationSnapshotState,
    MessageType,
    PolicyDecisionKind,
    ReplanChangeKind,
    TaskStatus,
    TemplateCategory,
    TurnOutcome,
    WorkspaceMode,
)
from diacheirisi.schemas.errors import BudgetExceededError, WorkflowInvalidError
from diacheirisi.schemas.handoff import HandoffBundlePayload, RemainingBudgetSnapshot
from diacheirisi.schemas.planner import (
    PlannerAssumption,
    PlannerEstimate,
    PlannerGateMapping,
    PlannerProposalSchema,
    PlannerQuestion,
)
from diacheirisi.schemas.workflow import WorkflowDefinition, WorkflowPolicy, WorkflowTaskTemplate


# Build a minimal valid PlannerProposalSchema for unit testing.
def _make_proposal(
    *,
    tasks: tuple[WorkflowTaskTemplate, ...] | None = None,
    policy: WorkflowPolicy | None = None,
    gate_mapping: tuple[PlannerGateMapping, ...] = (),
) -> PlannerProposalSchema:
    default_tasks = (
        WorkflowTaskTemplate(
            logical_key="plan_read",
            title="Inspect codebase",
            objective="Inspect files read-only",
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY),
            gates=("schema",),
        ),
        WorkflowTaskTemplate(
            logical_key="impl",
            title="Implement feature",
            objective="Write src/app.py",
            depends_on=(
                TaskDependency(task_id="plan_read", condition=DependencyCondition.ACCEPTED),
            ),
            scope=TaskScope(
                workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                write_paths=("src/**",),
            ),
            acceptance_criteria=(
                TaskAcceptanceCriterion(id="ac-1", description="Tests pass", gate_ids=("tests",)),
            ),
            gates=("scope", "tests"),
        ),
    )
    return PlannerProposalSchema(
        template_used=TemplateCategory.FEATURE,
        assumptions=(PlannerAssumption(id="A1", text="Python 3.12+"),),
        questions=(PlannerQuestion(id="Q1", question="Include CLI?", default_answer="No"),),
        workflow=WorkflowDefinition(
            name="unit-plan",
            policy=policy or WorkflowPolicy(),
            tasks=tasks if tasks is not None else default_tasks,
        ),
        gate_mapping=gate_mapping,
        estimates=PlannerEstimate(
            max_parallel_writers=1,
            total_attempts_budget=4,
            total_turns_budget=8,
            soft_token_budget=50_000,
        ),
    )


# Walk a JSON Schema tree and assert additionalProperties=False and full required lists.
def _assert_strict_schema_node(node: object) -> None:
    if isinstance(node, list):
        for item in cast("list[object]", node):
            _assert_strict_schema_node(item)
        return
    if not isinstance(node, dict):
        return
    typed = cast("dict[str, object]", node)
    if typed.get("type") == "object" or "properties" in typed:
        assert typed.get("additionalProperties") is False
        props = typed.get("properties")
        if isinstance(props, dict):
            prop_keys = list(cast("dict[str, object]", props).keys())
            assert typed.get("required") == prop_keys
    for value in typed.values():
        _assert_strict_schema_node(value)


# Verify export_strict_planner_schema recursively locks every object node and $defs.
def test_planner_strict_schema_export_enforces_additional_properties_and_required() -> None:
    schema = export_strict_planner_schema()
    assert schema["title"] == "PlannerProposalSchema"
    assert "$defs" in schema
    _assert_strict_schema_node(schema)


# Verify bounded JSON extraction parses fenced/raw JSON and rejects oversize or extra fields.
def test_planner_json_extraction_parses_fenced_and_rejects_oversize_or_extra() -> None:
    proposal = _make_proposal()
    raw_json = proposal.model_dump_json(by_alias=True)

    fenced = f"Here is the plan:\n```json\n{raw_json}\n```\nDone."
    parsed_fenced = extract_planner_proposal_json(fenced)
    assert parsed_fenced.workflow.name == "unit-plan"

    mixed_prose = f"Prefix text {raw_json} trailing notes."
    parsed_mixed = extract_planner_proposal_json(mixed_prose)
    assert parsed_mixed.estimates.label == "ESTIMATE_NOT_A_PROMISE"

    with pytest.raises(WorkflowInvalidError, match="maximum size"):
        extract_planner_proposal_json("{" + (" " * MAX_WORKFLOW_BYTES) + "}")

    bad_payload = json.loads(raw_json)
    bad_payload["unexpectedField"] = True
    with pytest.raises(WorkflowInvalidError, match="strict schema validation"):
        extract_planner_proposal_json(json.dumps(bad_payload))


# Verify validate_planner_proposal rejects denied paths, readonly writes, and dropped criteria.
def test_ac07_validate_planner_proposal_enforces_policy_denied_paths_and_criteria() -> None:
    ro_policy = intersect_policy_layers(
        [PolicyLayer(layer_name="ro", approval_profile=ApprovalProfile.AUTONOMOUS_READONLY)]
    )
    proposal = _make_proposal(
        policy=WorkflowPolicy(approval_profile=ApprovalProfile.BALANCED),
    )
    ro_res = validate_planner_proposal(proposal, ro_policy)
    assert not ro_res.valid
    assert {e.code for e in ro_res.errors} >= {
        "POLICY_DENIED_WRITE_TASK",
        "POLICY_PROFILE_WEAKENED",
    }

    strict_policy = intersect_policy_layers(
        [
            PolicyLayer(
                layer_name="strict",
                approval_profile=ApprovalProfile.STRICT,
                denied_paths=frozenset({".git/**", ".env*", "secrets/**"}),
            )
        ]
    )
    bad_tasks = (
        WorkflowTaskTemplate(
            logical_key="bad_writer",
            title="Bad Writer",
            objective="Touch denied path without scope gate",
            scope=TaskScope(
                workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                write_paths=("secrets/key.txt",),
            ),
            acceptance_criteria=(
                TaskAcceptanceCriterion(id="ac-unmapped", description="Need gate"),
            ),
            gates=(),
            native_delegation=NativeDelegationConfig(allowed=True),
        ),
    )
    bad_proposal = _make_proposal(
        tasks=bad_tasks,
        policy=WorkflowPolicy(
            approval_profile=ApprovalProfile.BALANCED,
            allow_scope_overlap_override=True,
        ),
    )
    res = validate_planner_proposal(
        bad_proposal,
        strict_policy,
        goal_criteria=("goal-ac-required",),
        allow_native_delegation=False,
        allow_scope_overlap_override=False,
    )
    assert not res.valid
    codes = {e.code for e in res.errors}
    assert {
        "POLICY_OVERLAP_OVERRIDE_DENIED",
        "POLICY_PROFILE_WEAKENED",
        "SCOPE_VIOLATES_DENIED_PATHS",
        "MISSING_MANDATORY_SCOPE_GATE",
        "POLICY_NATIVE_DELEGATION_DENIED",
        "UNMAPPED_ACCEPTANCE_CRITERION",
        "CRITERIA_DROPPED",
    }.issubset(codes)


# Verify compute_plan_diff classifies REORDER_ONLY vs SCOPE_OR_GATE_CHANGE accurately.
def test_compute_plan_diff_classifies_reorder_only_and_semantic_changes() -> None:
    base_task_a = WorkflowTaskTemplate(
        logical_key="a",
        title="A",
        objective="Task A",
        priority=50,
        scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY),
        gates=("schema",),
    )
    base_task_b = WorkflowTaskTemplate(
        logical_key="b",
        title="B",
        objective="Task B",
        priority=40,
        scope=TaskScope(workspace_mode=WorkspaceMode.ISOLATED_WRITE, write_paths=("src/**",)),
        gates=("scope",),
    )
    base_def = WorkflowDefinition(name="diff-test", tasks=(base_task_a, base_task_b))

    reordered_def = WorkflowDefinition(
        name="diff-test",
        tasks=(
            base_task_b.model_copy(update={"priority": 90}),
            base_task_a.model_copy(update={"priority": 20}),
        ),
    )
    reorder_diff = compute_plan_diff(base_def, reordered_def, base_revision=1, target_revision=2)
    assert reorder_diff.change_kind is ReplanChangeKind.REORDER_ONLY
    assert set(reorder_diff.modified_tasks) == {"a", "b"}
    assert not reorder_diff.added_tasks and not reorder_diff.removed_tasks

    added_task_c = WorkflowTaskTemplate(
        logical_key="c",
        title="C",
        objective="New task C",
        depends_on=(TaskDependency(task_id="b", condition=DependencyCondition.CODE),),
        scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY),
    )
    scoped_def = WorkflowDefinition(
        name="diff-test",
        tasks=(
            base_task_b.model_copy(update={"gates": ("scope", "tests")}),
            added_task_c,
        ),
    )
    scope_diff = compute_plan_diff(base_def, scoped_def, base_revision=1, target_revision=3)
    assert scope_diff.change_kind is ReplanChangeKind.SCOPE_OR_GATE_CHANGE
    assert scope_diff.added_tasks == ("c",)
    assert scope_diff.removed_tasks == ("a",)
    assert scope_diff.modified_tasks == ("b",)
    b_change = next(c for c in scope_diff.task_changes if c.logical_key == "b")
    assert b_change.gates_changed is True


# Verify all 5 built-in templates validate with allow_code_condition=True and round-trip YAML.
def test_builtin_templates_validate_select_and_round_trip() -> None:
    assert len(BUILTIN_WORKFLOW_TEMPLATES) == 5
    categories = {t.category for t in BUILTIN_WORKFLOW_TEMPLATES}
    assert categories == set(TemplateCategory)

    for tmpl in BUILTIN_WORKFLOW_TEMPLATES:
        val = validate_workflow_definition(tmpl.definition, allow_code_condition=True)
        assert val.valid, f"Template {tmpl.name} failed validation: {val.errors}"
        exported_yaml = export_workflow_yaml(tmpl.definition)
        reimported = import_workflow_text(exported_yaml, fmt="yaml")
        assert reimported == tmpl.definition

    feature_tmpl = get_builtin_template(TemplateCategory.FEATURE)
    assert any(
        dep.condition is DependencyCondition.CODE
        for t in feature_tmpl.definition.tasks
        for dep in t.depends_on
    )
    assert select_template_for_goal("Fix regression crash in parser") is TemplateCategory.BUG_FIX
    assert select_template_for_goal("Security code review on auth") is TemplateCategory.CODE_REVIEW
    assert select_template_for_goal("Refactor module boundaries") is TemplateCategory.REFACTOR
    assert select_template_for_goal("Research cache feasibility") is TemplateCategory.RESEARCH
    assert select_template_for_goal("Build new auth endpoint") is TemplateCategory.FEATURE


# Verify AC-27/AC-60 STALE propagation across artifacts, snapshots, active attempts, and candidates.
def test_ac27_propagate_stale_invalidation_covers_artifacts_snapshots_and_active_attempts() -> None:
    tasks = (
        InvalidationTaskNode("t_db", "database", TaskStatus.COMPLETED),
        InvalidationTaskNode("t_backend", "backend", TaskStatus.AWAITING_ACCEPTANCE),
        InvalidationTaskNode(
            "t_integ",
            "integration",
            TaskStatus.RUNNING,
            active_attempt_id="att_integ_1",
        ),
        InvalidationTaskNode(
            "t_docs",
            "docs",
            TaskStatus.READY,
            bound_artifact_ids=("art_schema_1",),
        ),
        InvalidationTaskNode("t_unrelated", "unrelated", TaskStatus.COMPLETED),
    )
    edges = (
        InvalidationEdge("t_backend", "t_db", DependencyCondition.CODE),
        InvalidationEdge("t_integ", "t_backend", DependencyCondition.ACCEPTED),
        InvalidationEdge("t_docs", "t_db", DependencyCondition.ARTIFACT),
    )
    snapshots = (
        InvalidationSnapshotNode(
            "snap_1", IntegrationSnapshotState.READY, upstream_task_ids=("t_db",)
        ),
    )

    plan = propagate_stale_invalidation(
        tasks=tasks,
        edges=edges,
        snapshots=snapshots,
        changed_task_ids=("t_db",),
        changed_artifact_ids=("art_schema_1",),
        reason="upstream_changed",
    )
    assert plan.stale_snapshot_ids == ("snap_1",)
    assert plan.stale_task_ids == ("t_backend",)
    assert plan.requeue_pending_task_ids == ("t_docs",)
    assert plan.affected_running_task_ids == ("t_integ",)
    assert plan.affected_attempt_ids == ("att_integ_1",)
    assert plan.invalidate_candidate is True
    assert "t_unrelated" not in plan.reasons_by_task


# Verify AC-40 compute_handoff_hash determinism and compute_remaining_budget boundaries.
def test_ac40_handoff_hash_and_remaining_budget_calculation() -> None:
    now = datetime(2026, 12, 23, 0, 0, 0, tzinfo=UTC)
    bundle = HandoffBundlePayload(
        task_id="task_01",
        task_revision=1,
        objective="Continue feature",
        base_sha="a" * 40,
        candidate_sha="b" * 40,
        remaining_budget=RemainingBudgetSnapshot(
            attempts_remaining=2,
            turns_remaining=4,
            wall_time_remaining_seconds=600,
            tokens_remaining=25_000,
        ),
        handoff_notes="Check edge cases",
        created_at=now,
    )
    digest1 = compute_handoff_hash(bundle)
    digest2 = compute_handoff_hash(bundle.model_copy())
    assert digest1 == digest2 and digest1.startswith("sha256:")
    assert bundle.inherit_approval_grants is False
    assert bundle.invalidate_prior_steers is True

    budget = TaskBudget(
        max_attempts=3,
        max_turns_per_attempt=5,
        max_wall_time_seconds=900,
        soft_token_limit=100_000,
    )
    rem = compute_remaining_budget(
        budget, attempts_used=1, turns_used=0, tokens_consumed=30_000, elapsed_wall_seconds=120
    )
    assert rem.attempts_remaining == 2
    assert rem.turns_remaining == 5
    assert rem.wall_time_remaining_seconds == 780
    assert rem.tokens_remaining == 70_000

    with pytest.raises(BudgetExceededError):
        compute_remaining_budget(
            budget, attempts_used=3, tokens_consumed=100, elapsed_wall_seconds=10
        )
    with pytest.raises(BudgetExceededError):
        compute_remaining_budget(
            budget, attempts_used=1, tokens_consumed=100_000, elapsed_wall_seconds=10
        )


# Verify recipient scope validation, contract extraction, and CONTRACT_CHANGED invalidation.
def test_messages_scope_validation_and_contract_extraction() -> None:
    allowed = {"task_1", "task_2"}
    assert validate_recipient_scope("user", allowed_task_ids=allowed) is True
    assert validate_recipient_scope("planner", allowed_task_ids=allowed) is True
    assert validate_recipient_scope("task:task_1", allowed_task_ids=allowed) is True
    assert validate_recipient_scope("downstream:task_2", allowed_task_ids=allowed) is True
    assert validate_recipient_scope("task:outside", allowed_task_ids=allowed) is False
    assert validate_recipient_scope("broadcast", allowed_task_ids=allowed) is False

    contract = AgentResultContract(
        task_id="task_1",
        attempt_id="att_1",
        outcome=TurnOutcome.BLOCKED,
        summary="Blocked on schema question",
        blockers=("Missing migration target",),
        open_questions=("Should email be unique?",),
    )
    extracted = extract_messages_from_contract(contract)
    assert extracted == (
        (MessageType.BLOCKER, "Missing migration target"),
        (MessageType.QUESTION, "Should email be unique?"),
    )
    assert should_trigger_invalidation(MessageType.CONTRACT_CHANGED) is True
    assert should_trigger_invalidation(MessageType.QUESTION) is False


# Verify autonomous-readonly policy matrix denies writes and keeps ALWAYS_ASK_ACTIONS human-gated.
def test_autonomous_readonly_policy_matrix_denies_writes_and_preserves_always_ask() -> None:
    policy = intersect_policy_layers(
        [
            PolicyLayer(layer_name="global", approval_profile=ApprovalProfile.BALANCED),
            PolicyLayer(
                layer_name="project",
                approval_profile=ApprovalProfile.AUTONOMOUS_READONLY,
            ),
        ]
    )
    assert policy.allow_write is False
    assert policy.approval_profile is ApprovalProfile.AUTONOMOUS_READONLY

    assert (
        evaluate_action(policy, "dispatch_task", requires_write=True).decision
        is PolicyDecisionKind.DENY
    )
    assert (
        evaluate_action(policy, "dispatch_task", requires_write=False).decision
        is PolicyDecisionKind.ALLOW
    )
    assert evaluate_action(policy, "replan_order").decision is PolicyDecisionKind.ALLOW
    assert evaluate_action(policy, "approve_plan").decision is PolicyDecisionKind.REQUIRE_HUMAN
    assert evaluate_action(policy, "replan_scope").decision is PolicyDecisionKind.REQUIRE_HUMAN
    for action in ALWAYS_ASK_ACTIONS:
        assert evaluate_action(policy, action).decision is PolicyDecisionKind.REQUIRE_HUMAN

    for write_method in (
        "item/fileChange/requestApproval",
        "applyPatchApproval",
        "item/commandExecution/requestApproval",
        "execCommandApproval",
        "item/permissions/requestApproval",
    ):
        ev = evaluate_approval_request(policy, write_method)
        assert ev.decision is PolicyDecisionKind.DENY
        assert "autonomous-readonly-deny-write-approval" in ev.matched_rules

    user_input_ev = evaluate_approval_request(policy, "item/tool/requestUserInput")
    assert user_input_ev.decision is PolicyDecisionKind.REQUIRE_HUMAN


# Verify TASK_TRANSITIONS and SNAPSHOT_TRANSITIONS include Phase 3 STALE and recovery edges.
def test_phase3_task_and_snapshot_state_transitions() -> None:
    assert {TaskStatus.PENDING, TaskStatus.STALE}.issubset(TASK_TRANSITIONS[TaskStatus.READY])
    assert TaskStatus.STALE in TASK_TRANSITIONS[TaskStatus.RETRY_WAIT]
    assert {TaskStatus.READY, TaskStatus.PENDING}.issubset(TASK_TRANSITIONS[TaskStatus.STALE])

    assert transition_task(TaskStatus.READY, TaskStatus.PENDING) is TaskStatus.PENDING
    assert transition_task(TaskStatus.COMPLETED, TaskStatus.STALE) is TaskStatus.STALE
    assert transition_task(TaskStatus.STALE, TaskStatus.PENDING) is TaskStatus.PENDING
    assert transition_task(TaskStatus.STALE, TaskStatus.READY) is TaskStatus.READY

    assert IntegrationSnapshotState.STALE in SNAPSHOT_TRANSITIONS[IntegrationSnapshotState.READY]
    assert (
        transition_snapshot(IntegrationSnapshotState.BUILDING, IntegrationSnapshotState.READY)
        is IntegrationSnapshotState.READY
    )
    assert (
        transition_snapshot(IntegrationSnapshotState.READY, IntegrationSnapshotState.STALE)
        is IntegrationSnapshotState.STALE
    )
