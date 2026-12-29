"""Five built-in workflow templates and deterministic goal-to-template selection (Spec §8.3)."""

from dataclasses import dataclass

from diacheirisi.core.dag import compute_workflow_hash
from diacheirisi.schemas.domain import TaskDependency, TaskScope
from diacheirisi.schemas.enums import (
    DependencyCondition,
    TaskType,
    TemplateCategory,
    WorkspaceMode,
)
from diacheirisi.schemas.workflow import WorkflowDefinition, WorkflowTaskTemplate


@dataclass(frozen=True, slots=True)
class BuiltinWorkflowTemplate:
    """Immutable built-in workflow template metadata and validated DAG definition."""

    name: str
    category: TemplateCategory
    version: int
    description: str
    definition: WorkflowDefinition
    definition_hash: str


def _make_builtin(
    *,
    name: str,
    category: TemplateCategory,
    description: str,
    definition: WorkflowDefinition,
) -> BuiltinWorkflowTemplate:
    """Construct a BuiltinWorkflowTemplate with its canonical definition hash."""
    return BuiltinWorkflowTemplate(
        name=name,
        category=category,
        version=1,
        description=description,
        definition=definition,
        definition_hash=compute_workflow_hash(definition),
    )


_FEATURE_DEF = WorkflowDefinition(
    name="Feature",
    version=1,
    description="Contract-first feature delivery with parallel slices and integration snapshot.",
    tasks=(
        WorkflowTaskTemplate(
            logical_key="analyze",
            title="Analyze requirements and codebase",
            type=TaskType.ANALYSIS,
            objective="Analyze goal requirements, affected modules, and integration boundaries.",
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            expected_artifacts=("analysis-notes",),
            gates=("schema",),
            priority=90,
        ),
        WorkflowTaskTemplate(
            logical_key="contract",
            title="Define API and schema contract",
            type=TaskType.CONTRACT,
            objective="Define API schemas, interfaces, and contract documentation.",
            depends_on=(TaskDependency(task_id="analyze", condition=DependencyCondition.ACCEPTED),),
            scope=TaskScope(
                workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                write_paths=("docs/**", "api/**"),
            ),
            expected_artifacts=("contract-spec",),
            gates=("scope", "schema", "independent_review"),
            priority=85,
        ),
        WorkflowTaskTemplate(
            logical_key="database",
            title="Implement database changes",
            type=TaskType.IMPLEMENTATION,
            objective="Implement schema migrations and repository changes per contract.",
            depends_on=(
                TaskDependency(
                    task_id="contract",
                    condition=DependencyCondition.ARTIFACT,
                    artifact_type="contract-spec",
                ),
            ),
            scope=TaskScope(
                workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                write_paths=("db/**", "migrations/**"),
            ),
            expected_artifacts=("db-changes",),
            gates=("scope", "tests"),
            priority=75,
        ),
        WorkflowTaskTemplate(
            logical_key="frontend",
            title="Implement frontend UI",
            type=TaskType.IMPLEMENTATION,
            objective="Implement UI components and client integration per contract.",
            depends_on=(
                TaskDependency(
                    task_id="contract",
                    condition=DependencyCondition.ARTIFACT,
                    artifact_type="contract-spec",
                ),
            ),
            scope=TaskScope(
                workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                write_paths=("web/**",),
            ),
            expected_artifacts=("frontend-changes",),
            gates=("scope", "tests"),
            priority=75,
        ),
        WorkflowTaskTemplate(
            logical_key="backend",
            title="Implement backend services",
            type=TaskType.IMPLEMENTATION,
            objective="Implement backend routes and services against database snapshot.",
            depends_on=(
                TaskDependency(
                    task_id="contract",
                    condition=DependencyCondition.ARTIFACT,
                    artifact_type="contract-spec",
                ),
                TaskDependency(task_id="database", condition=DependencyCondition.CODE),
            ),
            scope=TaskScope(
                workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                write_paths=("src/**",),
            ),
            expected_artifacts=("backend-changes",),
            gates=("scope", "tests", "contract", "independent_review"),
            priority=70,
        ),
        WorkflowTaskTemplate(
            logical_key="integration",
            title="Verify combined integration",
            type=TaskType.INTEGRATION,
            objective="Verify combined frontend and backend changes integrate cleanly.",
            depends_on=(
                TaskDependency(task_id="backend", condition=DependencyCondition.ACCEPTED),
                TaskDependency(task_id="frontend", condition=DependencyCondition.ACCEPTED),
            ),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            gates=("mergeability",),
            priority=60,
        ),
        WorkflowTaskTemplate(
            logical_key="tests",
            title="Run full verification suite",
            type=TaskType.TESTING,
            objective="Verify unit, integration, and end-to-end tests on integrated output.",
            depends_on=(
                TaskDependency(task_id="integration", condition=DependencyCondition.ACCEPTED),
            ),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            gates=("tests",),
            priority=55,
        ),
        WorkflowTaskTemplate(
            logical_key="review",
            title="Independent code review",
            type=TaskType.REVIEW,
            objective="Perform independent review of integrated changes and findings.",
            depends_on=(
                TaskDependency(task_id="integration", condition=DependencyCondition.ACCEPTED),
            ),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            gates=("independent_review",),
            priority=55,
        ),
        WorkflowTaskTemplate(
            logical_key="human_accept",
            title="Human final acceptance",
            type=TaskType.MANUAL,
            objective="Review verification evidence and accept feature changes.",
            depends_on=(
                TaskDependency(task_id="tests", condition=DependencyCondition.ACCEPTED),
                TaskDependency(task_id="review", condition=DependencyCondition.ACCEPTED),
            ),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            gates=("human_acceptance",),
            priority=50,
        ),
    ),
)

_BUG_FIX_DEF = WorkflowDefinition(
    name="Bug fix",
    version=1,
    description="Reproduce issue, isolate root cause, implement fix, add regression test, review.",
    tasks=(
        WorkflowTaskTemplate(
            logical_key="reproduce",
            title="Reproduce failure",
            type=TaskType.ANALYSIS,
            objective="Reproduce the reported failure and capture minimal diagnostic evidence.",
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            expected_artifacts=("repro-notes",),
            gates=("schema",),
            priority=90,
        ),
        WorkflowTaskTemplate(
            logical_key="root-cause",
            title="Isolate root cause",
            type=TaskType.ANALYSIS,
            objective="Identify the root cause and affected boundaries.",
            depends_on=(
                TaskDependency(task_id="reproduce", condition=DependencyCondition.ACCEPTED),
            ),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            expected_artifacts=("root-cause-report",),
            gates=("schema",),
            priority=85,
        ),
        WorkflowTaskTemplate(
            logical_key="fix",
            title="Implement bug fix",
            type=TaskType.IMPLEMENTATION,
            objective="Fix the root cause within minimal scoped files.",
            depends_on=(
                TaskDependency(task_id="root-cause", condition=DependencyCondition.ACCEPTED),
            ),
            scope=TaskScope(
                workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                write_paths=("src/**",),
            ),
            gates=("scope", "tests"),
            priority=80,
        ),
        WorkflowTaskTemplate(
            logical_key="regression-test",
            title="Verify regression test coverage",
            type=TaskType.TESTING,
            objective="Verify regression test passes on the fix snapshot.",
            depends_on=(TaskDependency(task_id="fix", condition=DependencyCondition.CODE),),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            gates=("tests",),
            priority=70,
        ),
        WorkflowTaskTemplate(
            logical_key="review",
            title="Independent review of fix",
            type=TaskType.REVIEW,
            objective="Independently review bug fix and regression test coverage.",
            depends_on=(
                TaskDependency(task_id="regression-test", condition=DependencyCondition.ACCEPTED),
            ),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            gates=("independent_review",),
            priority=60,
        ),
        WorkflowTaskTemplate(
            logical_key="accept",
            title="Accept bug fix",
            type=TaskType.MANUAL,
            objective="Review fix evidence and accept.",
            depends_on=(TaskDependency(task_id="review", condition=DependencyCondition.ACCEPTED),),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            gates=("human_acceptance",),
            priority=50,
        ),
    ),
)

_CODE_REVIEW_DEF = WorkflowDefinition(
    name="Code review",
    version=1,
    description="Parallel read-only correctness, security, and testing review synthesis.",
    tasks=(
        WorkflowTaskTemplate(
            logical_key="review-correctness",
            title="Review correctness and invariants",
            type=TaskType.REVIEW,
            objective="Inspect logic, edge cases, and specification adherence.",
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            expected_artifacts=("correctness-findings",),
            gates=("independent_review",),
            priority=80,
        ),
        WorkflowTaskTemplate(
            logical_key="review-security",
            title="Review security and secrets",
            type=TaskType.REVIEW,
            objective="Inspect trust boundaries, input validation, and secret handling.",
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            expected_artifacts=("security-findings",),
            gates=("security",),
            priority=80,
        ),
        WorkflowTaskTemplate(
            logical_key="review-testing",
            title="Review test adequacy",
            type=TaskType.REVIEW,
            objective="Inspect test coverage and regression protection.",
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            expected_artifacts=("testing-findings",),
            gates=("tests",),
            priority=80,
        ),
        WorkflowTaskTemplate(
            logical_key="synthesize-findings",
            title="Synthesize review findings",
            type=TaskType.ANALYSIS,
            objective="Deduplicate and prioritize findings across review dimensions.",
            depends_on=(
                TaskDependency(
                    task_id="review-correctness", condition=DependencyCondition.ACCEPTED
                ),
                TaskDependency(task_id="review-security", condition=DependencyCondition.ACCEPTED),
                TaskDependency(task_id="review-testing", condition=DependencyCondition.ACCEPTED),
            ),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            expected_artifacts=("review-synthesis",),
            gates=("schema",),
            priority=65,
        ),
        WorkflowTaskTemplate(
            logical_key="decision",
            title="Human review decision",
            type=TaskType.MANUAL,
            objective="Review synthesized findings and record final decision.",
            depends_on=(
                TaskDependency(
                    task_id="synthesize-findings", condition=DependencyCondition.ACCEPTED
                ),
            ),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            gates=("human_acceptance",),
            priority=50,
        ),
    ),
)

_REFACTOR_DEF = WorkflowDefinition(
    name="Refactor",
    version=1,
    description="Inventory behavior, lock invariants, refactor safely, and verify regressions.",
    tasks=(
        WorkflowTaskTemplate(
            logical_key="inventory",
            title="Inventory callers and dependencies",
            type=TaskType.ANALYSIS,
            objective="Map all callers, interfaces, and dependencies targeted for refactoring.",
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            expected_artifacts=("refactor-inventory",),
            gates=("schema",),
            priority=90,
        ),
        WorkflowTaskTemplate(
            logical_key="invariants",
            title="Document behavioral invariants",
            type=TaskType.CONTRACT,
            objective="Document behavioral invariants that must remain unchanged.",
            depends_on=(
                TaskDependency(task_id="inventory", condition=DependencyCondition.ACCEPTED),
            ),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            expected_artifacts=("invariant-checklist",),
            gates=("schema",),
            priority=85,
        ),
        WorkflowTaskTemplate(
            logical_key="refactor-impl",
            title="Implement refactoring",
            type=TaskType.IMPLEMENTATION,
            objective="Refactor target modules while preserving all documented invariants.",
            depends_on=(
                TaskDependency(task_id="invariants", condition=DependencyCondition.ACCEPTED),
            ),
            scope=TaskScope(
                workspace_mode=WorkspaceMode.ISOLATED_WRITE,
                write_paths=("src/**",),
            ),
            gates=("scope", "tests", "lint"),
            priority=75,
        ),
        WorkflowTaskTemplate(
            logical_key="integration",
            title="Verify clean integration",
            type=TaskType.INTEGRATION,
            objective="Verify refactored modules integrate without conflicts.",
            depends_on=(
                TaskDependency(task_id="refactor-impl", condition=DependencyCondition.ACCEPTED),
            ),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            gates=("mergeability",),
            priority=65,
        ),
        WorkflowTaskTemplate(
            logical_key="regression-gates",
            title="Verify regression gates and review",
            type=TaskType.TESTING,
            objective="Run tests and independent review to confirm invariant preservation.",
            depends_on=(
                TaskDependency(task_id="integration", condition=DependencyCondition.ACCEPTED),
            ),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            gates=("tests", "independent_review"),
            priority=55,
        ),
    ),
)

_RESEARCH_DEF = WorkflowDefinition(
    name="Research",
    version=1,
    description="Parallel read-only exploration tracks synthesized into verified evidence report.",
    tasks=(
        WorkflowTaskTemplate(
            logical_key="explore-a",
            title="Explore primary approach",
            type=TaskType.ANALYSIS,
            objective="Explore primary architecture and codebase options in read-only mode.",
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            expected_artifacts=("research-notes",),
            gates=(),
            priority=80,
        ),
        WorkflowTaskTemplate(
            logical_key="explore-b",
            title="Explore alternative approach",
            type=TaskType.ANALYSIS,
            objective="Explore alternative options, constraints, and trade-offs in read-only mode.",
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            expected_artifacts=("research-notes",),
            gates=(),
            priority=80,
        ),
        WorkflowTaskTemplate(
            logical_key="synthesis",
            title="Synthesize research findings",
            type=TaskType.ANALYSIS,
            objective="Compare exploration artifacts and synthesize recommendation.",
            depends_on=(
                TaskDependency(
                    task_id="explore-a",
                    condition=DependencyCondition.ARTIFACT,
                    artifact_type="research-notes",
                ),
                TaskDependency(
                    task_id="explore-b",
                    condition=DependencyCondition.ARTIFACT,
                    artifact_type="research-notes",
                ),
            ),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            expected_artifacts=("synthesis-report",),
            gates=("schema",),
            priority=70,
        ),
        WorkflowTaskTemplate(
            logical_key="verify-evidence",
            title="Verify citations and evidence",
            type=TaskType.REVIEW,
            objective="Verify claims against cited files and outputs.",
            depends_on=(
                TaskDependency(task_id="synthesis", condition=DependencyCondition.ACCEPTED),
            ),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            gates=("schema",),
            priority=60,
        ),
        WorkflowTaskTemplate(
            logical_key="report",
            title="Review research report",
            type=TaskType.MANUAL,
            objective="Review final verified research report.",
            depends_on=(
                TaskDependency(task_id="verify-evidence", condition=DependencyCondition.ACCEPTED),
            ),
            scope=TaskScope(workspace_mode=WorkspaceMode.READ_ONLY, write_paths=()),
            gates=("human_acceptance",),
            priority=50,
        ),
    ),
)

BUILTIN_WORKFLOW_TEMPLATES: tuple[BuiltinWorkflowTemplate, ...] = (
    _make_builtin(
        name="Feature",
        category=TemplateCategory.FEATURE,
        description=_FEATURE_DEF.description,
        definition=_FEATURE_DEF,
    ),
    _make_builtin(
        name="Bug fix",
        category=TemplateCategory.BUG_FIX,
        description=_BUG_FIX_DEF.description,
        definition=_BUG_FIX_DEF,
    ),
    _make_builtin(
        name="Code review",
        category=TemplateCategory.CODE_REVIEW,
        description=_CODE_REVIEW_DEF.description,
        definition=_CODE_REVIEW_DEF,
    ),
    _make_builtin(
        name="Refactor",
        category=TemplateCategory.REFACTOR,
        description=_REFACTOR_DEF.description,
        definition=_REFACTOR_DEF,
    ),
    _make_builtin(
        name="Research",
        category=TemplateCategory.RESEARCH,
        description=_RESEARCH_DEF.description,
        definition=_RESEARCH_DEF,
    ),
)


def get_builtin_template(category: TemplateCategory) -> BuiltinWorkflowTemplate:
    """Return the built-in workflow template matching a TemplateCategory."""
    for template in BUILTIN_WORKFLOW_TEMPLATES:
        if template.category is category:
            return template
    raise KeyError(f"No built-in template registered for category '{category.value}'")


def select_template_for_goal(goal_text: str) -> TemplateCategory | None:
    """Deterministically select a matching workflow template category from goal keywords."""
    lowered = goal_text.lower()
    keyword_groups: tuple[tuple[TemplateCategory, tuple[str, ...]], ...] = (
        (
            TemplateCategory.BUG_FIX,
            ("bug", "fix", "regression", "crash", "broken", "defect", "issue"),
        ),
        (
            TemplateCategory.CODE_REVIEW,
            ("code review", "review", "audit", "security scan", "inspect"),
        ),
        (
            TemplateCategory.REFACTOR,
            ("refactor", "clean up", "cleanup", "restructure", "extract", "rename"),
        ),
        (
            TemplateCategory.RESEARCH,
            ("research", "investigate", "explore", "spike", "feasibility", "evaluate"),
        ),
        (
            TemplateCategory.FEATURE,
            ("feature", "implement", "build", "add ", "create ", "endpoint", "support "),
        ),
    )
    for category, keywords in keyword_groups:
        if any(keyword in lowered for keyword in keywords):
            return category
    return None
