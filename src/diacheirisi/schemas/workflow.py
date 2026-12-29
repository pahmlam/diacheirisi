"""Phase 2 DAG workflow definition, validation, and review report schemas."""

from typing import Literal

from pydantic import Field

from diacheirisi.schemas._base import StrictCamelModel, TokenCount, UtcDatetime
from diacheirisi.schemas.domain import (
    NativeDelegationConfig,
    TaskAcceptanceCriterion,
    TaskBudget,
    TaskDependency,
    TaskScope,
)
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    BudgetDimension,
    BudgetScopeType,
    DependencyCondition,
    FindingSeverity,
    GateExecutorKind,
    GateResult,
    GateType,
    IntegrationCandidateStatus,
    IntegrationStrategy,
    LeaseResourceType,
    LeaseState,
    TaskType,
)


class WorkflowPolicy(StrictCamelModel):
    """Run-level execution, concurrency, integration, and budget policy for a workflow."""

    max_active_tasks: int = Field(default=3, ge=1, le=32)
    approval_profile: ApprovalProfile | None = None
    integration_strategy: IntegrationStrategy = IntegrationStrategy.CHERRY_PICK
    allow_scope_overlap_override: bool = False
    soft_token_limit: TokenCount | None = Field(default=None, ge=1)
    interrupt_on_budget_exceeded: bool = False
    failure_mode: Literal["fail_fast", "continue_independent"] = "continue_independent"


class WorkflowTaskTemplate(StrictCamelModel):
    """Single task template node inside a user-authored DAG workflow definition."""

    logical_key: str = Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$")
    title: str = Field(min_length=1, max_length=256)
    type: TaskType = TaskType.IMPLEMENTATION
    objective: str = Field(min_length=1, max_length=8192)
    agent_profile_id: str = Field(default="default@1", min_length=1, max_length=128)
    depends_on: tuple[TaskDependency, ...] = ()
    scope: TaskScope = Field(default_factory=TaskScope)
    acceptance_criteria: tuple[TaskAcceptanceCriterion, ...] = ()
    expected_artifacts: tuple[str, ...] = ()
    gates: tuple[str, ...] = ("scope",)
    priority: int = Field(default=50, ge=0, le=100)
    budget: TaskBudget = Field(default_factory=TaskBudget)
    native_delegation: NativeDelegationConfig = Field(default_factory=NativeDelegationConfig)
    optional: bool = False


class WorkflowDefinition(StrictCamelModel):
    """Versioned, schema-validated multi-task DAG workflow definition (Spec §7.3)."""

    schema_version: Literal[1] = 1
    name: str = Field(min_length=1, max_length=128)
    version: int = Field(default=1, ge=1)
    description: str = Field(default="", max_length=4096)
    policy: WorkflowPolicy = Field(default_factory=WorkflowPolicy)
    tasks: tuple[WorkflowTaskTemplate, ...] = Field(min_length=1)


class WorkflowValidationIssue(StrictCamelModel):
    """Single structured error or warning produced during workflow DAG validation."""

    code: str
    severity: Literal["error", "warning"]
    path: str
    message: str
    task_key: str | None = None


class WorkflowValidationResult(StrictCamelModel):
    """Side-effect-free validation output including topological layers and definition hash."""

    valid: bool
    errors: tuple[WorkflowValidationIssue, ...] = ()
    warnings: tuple[WorkflowValidationIssue, ...] = ()
    topo_order: tuple[str, ...] = ()
    layers: dict[str, int] = Field(default_factory=dict)
    definition_hash: str


class WorkflowDefinitionRecord(StrictCamelModel):
    """Persisted immutable workflow definition returned by workflow endpoints."""

    id: str
    project_id: str
    name: str
    version: int = Field(ge=1)
    schema_version: Literal[1] = 1
    hash: str
    definition: WorkflowDefinition
    created_by: str
    created_at: UtcDatetime
    updated_at: UtcDatetime


class ReviewFinding(StrictCamelModel):
    """Structured finding emitted by the independent Codex reviewer (Spec §15.4)."""

    id: str
    severity: FindingSeverity
    file: str | None = None
    line: int | None = Field(default=None, ge=1)
    description: str
    evidence: str = ""
    impact: str = ""
    recommendation: str = ""
    confidence: Literal["high", "medium", "low"] = "medium"


class ReviewReportSchema(StrictCamelModel):
    """Strict structured output schema enforced on independent reviewer turns."""

    summary: str
    findings: tuple[ReviewFinding, ...] = ()


class TaskDependencyView(StrictCamelModel):
    """Persisted task dependency edge with live satisfaction status."""

    id: str
    task_id: str
    predecessor_id: str
    condition: DependencyCondition
    required_artifact_type: str | None = None
    optional: bool = False
    fallback_ref: str | None = None
    satisfied: bool = False
    manual_satisfied: bool = False
    manual_satisfied_by: str | None = None
    manual_satisfied_at: UtcDatetime | None = None


class LeaseSummary(StrictCamelModel):
    """Serialized generation-fenced lease record."""

    id: str
    resource_type: LeaseResourceType
    resource_key: str
    owner_id: str
    generation: int = Field(ge=1)
    ttl_seconds: int = Field(ge=1)
    expires_at: UtcDatetime
    renewed_at: UtcDatetime
    state: LeaseState


class BudgetLedgerView(StrictCamelModel):
    """Serialized budget ledger state across scope and dimension."""

    id: str
    scope_type: BudgetScopeType
    scope_id: str
    dimension: BudgetDimension
    limit_value: int | None = None
    reserved: int = Field(ge=0)
    consumed: int = Field(ge=0)
    unknown_amount: int = Field(ge=0)
    warned_at: UtcDatetime | None = None
    halted_at: UtcDatetime | None = None
    freshness_ms: int
    version: int = Field(ge=1)


class GateDefinitionView(StrictCamelModel):
    """Persisted project command/policy gate template definition."""

    id: str
    project_id: str
    name: str
    version: int = Field(ge=1)
    type: GateType
    config: dict[str, object] = Field(default_factory=dict)
    config_hash: str
    mandatory: bool = True
    waive_allowed: bool = False
    approved_by: str | None = None
    approved_at: UtcDatetime | None = None
    created_at: UtcDatetime


class GateRunView(StrictCamelModel):
    """Serialized gate execution evidence record with executor and staleness."""

    id: str
    project_id: str
    run_id: str
    task_id: str | None = None
    attempt_id: str | None = None
    candidate_id: str | None = None
    gate_definition_id: str | None = None
    gate_id: str
    gate_version: int = Field(ge=1)
    gate_type: GateType
    executor: GateExecutorKind
    candidate_sha: str | None = None
    base_sha: str | None = None
    config_hash: str
    result: GateResult
    exit_code: int | None = None
    evidence_artifact_id: str | None = None
    findings: tuple[ReviewFinding, ...] = ()
    reason: str | None = None
    stale: bool = False
    stale_reason: str | None = None
    waived_by: str | None = None
    waive_reason: str | None = None
    duration_ms: int | None = Field(default=None, ge=0)
    created_at: UtcDatetime
    completed_at: UtcDatetime | None = None


class CandidateConflictEntry(StrictCamelModel):
    """Single file conflict encountered while assembling an integration candidate."""

    path: str
    base_sha: str | None = None
    candidate_sha: str | None = None
    task_id: str | None = None


class CandidateCommitMapping(StrictCamelModel):
    """Mapping between a task candidate commit and the integrated branch commit."""

    task_id: str
    source_sha: str
    integrated_sha: str
    title: str = ""


class CandidateDiffSummary(StrictCamelModel):
    """Aggregate diff statistics for a run integration candidate."""

    files_changed: int = Field(default=0, ge=0)
    insertions: int = Field(default=0, ge=0)
    deletions: int = Field(default=0, ge=0)
    binary_count: int = Field(default=0, ge=0)


class IntegrationCandidateView(StrictCamelModel):
    """Run-level integration candidate, diff summary, and review package state."""

    id: str
    run_id: str
    project_id: str
    workspace_id: str | None = None
    branch_ref: str
    base_sha: str
    candidate_sha: str | None = None
    target_ref: str
    target_head_sha_at_build: str
    status: IntegrationCandidateStatus
    commit_mapping: tuple[CandidateCommitMapping, ...] = ()
    conflict_details: tuple[CandidateConflictEntry, ...] = ()
    diff_summary: CandidateDiffSummary = Field(default_factory=CandidateDiffSummary)
    review_package: dict[str, object] = Field(default_factory=dict)
    accepted_by: str | None = None
    accepted_at: UtcDatetime | None = None
    applied_by: str | None = None
    applied_at: UtcDatetime | None = None
    applied_target_sha: str | None = None
    version: int = Field(ge=1)
    created_at: UtcDatetime
    updated_at: UtcDatetime
