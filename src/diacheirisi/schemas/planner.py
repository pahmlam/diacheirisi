"""Phase 3 planner proposal, diff, template, revision, replan, and snapshot schemas."""

from typing import Literal

from pydantic import Field

from diacheirisi.schemas._base import StrictCamelModel, TokenCount, UtcDatetime
from diacheirisi.schemas.enums import (
    FindingSeverity,
    IntegrationSnapshotState,
    PlanRevisionSource,
    ReplanChangeKind,
    ReplanProposalStatus,
    ReplanTriggerType,
    TemplateCategory,
)
from diacheirisi.schemas.workflow import (
    CandidateConflictEntry,
    WorkflowDefinition,
    WorkflowValidationResult,
)


class PlannerAssumption(StrictCamelModel):
    """Explicit assumption documented by the read-only Codex planner."""

    id: str = Field(min_length=1, max_length=32)
    text: str = Field(min_length=1, max_length=1024)


class PlannerQuestion(StrictCamelModel):
    """Clarifying question surfaced by the planner with optional default and answer."""

    id: str = Field(min_length=1, max_length=32)
    question: str = Field(min_length=1, max_length=1024)
    default_answer: str | None = None
    blocking: bool = False
    answer: str | None = None


class PlannerRisk(StrictCamelModel):
    """Identified execution risk and proposed mitigation in a plan proposal."""

    id: str = Field(min_length=1, max_length=32)
    severity: FindingSeverity
    description: str = Field(min_length=1, max_length=1024)
    mitigation: str = Field(min_length=1, max_length=1024)


class PlannerEstimate(StrictCamelModel):
    """Non-binding resource and schedule estimate produced by the planner (Spec §8.2)."""

    label: Literal["ESTIMATE_NOT_A_PROMISE"] = "ESTIMATE_NOT_A_PROMISE"
    max_parallel_writers: int = Field(ge=1, le=32)
    total_attempts_budget: int = Field(ge=1)
    total_turns_budget: int = Field(ge=1)
    soft_token_budget: TokenCount | None = Field(default=None, ge=1)
    estimated_duration_minutes: int | None = Field(default=None, ge=1)


class PlannerGateMapping(StrictCamelModel):
    """Mapping from an acceptance criterion ID to verifying gate IDs."""

    criterion_id: str = Field(min_length=1, max_length=128)
    gate_ids: tuple[str, ...] = Field(min_length=1)


class PlannerProposalSchema(StrictCamelModel):
    """Strict structured output schema enforced on read-only Codex planner turns (Spec §8.2)."""

    schema_version: Literal[1] = 1
    template_used: TemplateCategory | None = None
    assumptions: tuple[PlannerAssumption, ...] = ()
    questions: tuple[PlannerQuestion, ...] = ()
    workflow: WorkflowDefinition
    gate_mapping: tuple[PlannerGateMapping, ...] = ()
    risks: tuple[PlannerRisk, ...] = ()
    estimates: PlannerEstimate


class PlanTaskChange(StrictCamelModel):
    """Per-task structural difference between two workflow plan revisions."""

    logical_key: str
    change_type: Literal["added", "removed", "modified", "unchanged"]
    added_dependencies: tuple[str, ...] = ()
    removed_dependencies: tuple[str, ...] = ()
    scope_changed: bool = False
    gates_changed: bool = False
    objective_changed: bool = False
    budget_changed: bool = False
    priority_changed: bool = False
    summary: str = ""


class PlanDiffResult(StrictCamelModel):
    """Deterministic diff and change classification between two plan revisions (Spec §8.4)."""

    base_revision: int | None = None
    target_revision: int
    added_tasks: tuple[str, ...] = ()
    removed_tasks: tuple[str, ...] = ()
    modified_tasks: tuple[str, ...] = ()
    task_changes: tuple[PlanTaskChange, ...] = ()
    policy_changed: bool = False
    change_kind: ReplanChangeKind


class WorkflowTemplateView(StrictCamelModel):
    """Serialized built-in or user-imported workflow template (Spec §8.3)."""

    id: str
    name: str
    category: TemplateCategory
    version: int = Field(ge=1)
    description: str
    definition: WorkflowDefinition
    definition_hash: str
    is_builtin: bool = False
    created_by: str
    created_at: UtcDatetime
    updated_at: UtcDatetime


class PlanRevisionView(StrictCamelModel):
    """Persisted immutable workflow plan revision with validation and diff metadata."""

    id: str
    run_id: str
    revision: int = Field(ge=1)
    source: PlanRevisionSource
    proposal: PlannerProposalSchema
    definition: WorkflowDefinition
    plan_hash: str
    diff: PlanDiffResult | None = None
    validation: WorkflowValidationResult
    answers: dict[str, str] = Field(default_factory=dict)
    planner_thread_id: str | None = None
    repair_turns_used: int = Field(default=0, ge=0)
    approved_by: str | None = None
    approved_at: UtcDatetime | None = None
    created_at: UtcDatetime


class ReplanProposalView(StrictCamelModel):
    """Approval-gated or auto-applied replan proposal for an active run (Spec §8.4)."""

    id: str
    run_id: str
    base_plan_revision: int = Field(ge=1)
    proposed_revision_id: str | None = None
    trigger_type: ReplanTriggerType
    trigger_ref: str | None = None
    reason: str
    change_kind: ReplanChangeKind
    requires_approval: bool = True
    status: ReplanProposalStatus
    diff: PlanDiffResult | None = None
    decided_by: str | None = None
    decided_at: UtcDatetime | None = None
    decision_reason: str | None = None
    created_at: UtcDatetime
    updated_at: UtcDatetime


class IntegrationSnapshotView(StrictCamelModel):
    """Intermediate integration snapshot built for condition='code' dependencies (Spec §10.4)."""

    id: str
    run_id: str
    project_id: str
    upstream_set_hash: str
    upstream_task_ids: tuple[str, ...] = ()
    upstream_candidate_shas: dict[str, str] = Field(default_factory=dict)
    branch_ref: str
    base_sha: str
    snapshot_sha: str | None = None
    workspace_id: str | None = None
    state: IntegrationSnapshotState
    gate_summary: dict[str, object] = Field(default_factory=dict)
    conflict_details: tuple[CandidateConflictEntry, ...] = ()
    stale_reason: str | None = None
    version: int = Field(default=1, ge=1)
    created_at: UtcDatetime
    updated_at: UtcDatetime
