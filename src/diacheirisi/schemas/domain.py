"""Core frozen Pydantic domain models for projects, tasks, usage, approvals, and policy."""

from pydantic import Field, field_validator, model_validator

from diacheirisi.schemas._base import StrictCamelModel, TokenCount, UtcDatetime
from diacheirisi.schemas.enums import (
    ApprovalDecisionChoice,
    ApprovalProfile,
    ApprovalState,
    AttemptState,
    BlockingReason,
    CapabilityState,
    CommandState,
    DependencyCondition,
    DispatchState,
    ExecutionTrust,
    PolicyDecisionKind,
    PolicyEnforcementKind,
    RunStatus,
    RuntimeHostMode,
    ScopeEnforcement,
    Severity,
    TaskStatus,
    TaskType,
    TrustStatus,
    TurnOutcome,
    TurnStatus,
    UsageScopeKind,
    UsageSource,
    UsageStatus,
    WorkspaceMode,
    WorkspaceState,
)

__all__ = [
    "AcceptanceClaim",
    "AgentResultContract",
    "ApprovalDecisionChoice",
    "ApprovalProfile",
    "ApprovalRecord",
    "ApprovalState",
    "ArtifactRef",
    "AttemptState",
    "BlockingReason",
    "CapabilityEntry",
    "CapabilityState",
    "CommandIntent",
    "CommandState",
    "DependencyCondition",
    "DispatchState",
    "ExecutionTrust",
    "InputEnvelope",
    "NativeDelegationConfig",
    "PolicyDecision",
    "PolicyDecisionKind",
    "PolicyEnforcementKind",
    "Project",
    "PromptRecord",
    "RunStatus",
    "RuntimeCapabilities",
    "RuntimeHostMode",
    "ScopeEnforcement",
    "Severity",
    "TaskAcceptanceCriterion",
    "TaskBudget",
    "TaskContract",
    "TaskDependency",
    "TaskInputRef",
    "TaskScope",
    "TaskStatus",
    "TaskType",
    "TrustStatus",
    "TurnOutcome",
    "TurnStatus",
    "TurnUsageRecord",
    "UsageBreakdown",
    "UsageScopeKind",
    "UsageSource",
    "UsageStatus",
    "WorkspaceMode",
    "WorkspaceState",
]


class Project(StrictCamelModel):
    """Registered local Git repository and its governance settings."""

    id: str
    repo_identity: str
    canonical_root: str
    name: str
    trust_status: TrustStatus = TrustStatus.UNTRUSTED
    execution_trust: ExecutionTrust = ExecutionTrust.NONE
    approval_profile: ApprovalProfile = ApprovalProfile.STRICT
    default_base_ref: str = "HEAD"
    revision: int = Field(default=1, ge=1)
    created_at: UtcDatetime
    updated_at: UtcDatetime


class TaskScope(StrictCamelModel):
    """Filesystem read/write/deny scope and enforcement mode for a task."""

    read_paths: tuple[str, ...] = ("**",)
    write_paths: tuple[str, ...] = ()
    denied_paths: tuple[str, ...] = (".git/**", ".env*")
    workspace_mode: WorkspaceMode = WorkspaceMode.ISOLATED_WRITE
    enforcement: ScopeEnforcement = ScopeEnforcement.VERIFY_AND_GATE

    @field_validator("read_paths", "write_paths", "denied_paths")
    @classmethod
    def _validate_relative_scope_patterns(cls, patterns: tuple[str, ...]) -> tuple[str, ...]:
        """Reject empty, NUL-containing, absolute, or parent-traversal scope patterns."""
        for pattern in patterns:
            if not pattern or not pattern.strip():
                raise ValueError("Scope path pattern cannot be empty or whitespace-only")
            if "\x00" in pattern:
                raise ValueError("Scope path pattern cannot contain NUL bytes")
            if pattern.startswith(("/", "\\")) or (
                len(pattern) >= 2 and pattern[0].isalpha() and pattern[1] == ":"
            ):
                raise ValueError(f"Scope path pattern must be repo-relative: '{pattern}'")
            segments = pattern.replace("\\", "/").split("/")
            if ".." in segments:
                raise ValueError(
                    f"Scope path pattern cannot contain '..' traversal segments: '{pattern}'"
                )
        return patterns


class TaskDependency(StrictCamelModel):
    """Directed dependency link from a task to an upstream task."""

    task_id: str
    condition: DependencyCondition
    artifact_type: str | None = None
    optional: bool = False
    fallback_ref: str | None = None


class TaskAcceptanceCriterion(StrictCamelModel):
    """Acceptance criterion tied to one or more gate IDs."""

    id: str = Field(min_length=1, max_length=128)
    description: str = Field(min_length=1, max_length=1024)
    gate_ids: tuple[str, ...] = ()


class TaskInputRef(StrictCamelModel):
    """Content-addressed artifact input bound to a task contract."""

    artifact_id: str
    sha256: str


class TaskBudget(StrictCamelModel):
    """Positive resource and retry bounds for a task."""

    max_attempts: int = Field(default=3, ge=1, le=20)
    max_turns_per_attempt: int = Field(default=5, ge=1, le=50)
    max_wall_time_seconds: int = Field(default=1800, ge=10, le=86400)
    soft_token_limit: TokenCount | None = Field(default=None, ge=1)


class NativeDelegationConfig(StrictCamelModel):
    """Native subagent delegation settings attached to a task."""

    allowed: bool = False
    max_depth: int = Field(default=0, ge=0, le=4)
    max_concurrent_threads: int = Field(default=2, ge=1, le=8)


class TaskContract(StrictCamelModel):
    """Authoritative contract defining what a task may read, change, and produce."""

    id: str
    workflow_run_id: str
    revision: int = Field(default=1, ge=1)
    title: str = Field(min_length=1, max_length=256)
    type: TaskType = TaskType.IMPLEMENTATION
    objective: str = Field(min_length=1, max_length=8192)
    agent_profile_id: str = "default@1"
    depends_on: tuple[TaskDependency, ...] = ()
    inputs: tuple[TaskInputRef, ...] = ()
    scope: TaskScope = Field(default_factory=TaskScope)
    acceptance_criteria: tuple[TaskAcceptanceCriterion, ...] = ()
    expected_artifacts: tuple[str, ...] = ()
    gates: tuple[str, ...] = ()
    priority: int = Field(default=50, ge=0, le=100)
    budget: TaskBudget = Field(default_factory=TaskBudget)
    native_delegation: NativeDelegationConfig = Field(default_factory=NativeDelegationConfig)
    status: TaskStatus = TaskStatus.PENDING


class InputEnvelope(StrictCamelModel):
    """Structured prompt/context payload sent to a Codex turn (Spec §11.1)."""

    task_id: str
    task_revision: int = Field(ge=1)
    goal_summary: str
    role_instructions: str
    objective: str
    scope: TaskScope
    base_sha: str
    inputs: tuple[TaskInputRef, ...] = ()
    reference_commands: tuple[str, ...] = ()
    handoff_summary: str | None = None
    template_version: str
    template_hash: str


class AcceptanceClaim(StrictCamelModel):
    """Agent claim about an acceptance criterion backed by evidence refs."""

    id: str
    claim: str
    evidence_refs: tuple[str, ...] = ()


class ArtifactRef(StrictCamelModel):
    """Reference to an artifact produced or cited by an agent."""

    type: str
    ref: str


class AgentResultContract(StrictCamelModel):
    """Untrusted structured summary reported by an agent (Spec §11.2)."""

    task_id: str
    attempt_id: str
    outcome: TurnOutcome
    summary: str
    changed_paths: tuple[str, ...] = ()
    acceptance_claims: tuple[AcceptanceClaim, ...] = ()
    artifacts: tuple[ArtifactRef, ...] = ()
    blockers: tuple[str, ...] = ()
    open_questions: tuple[str, ...] = ()
    handoff_notes: str | None = None


class CapabilityEntry(StrictCamelModel):
    """Single Codex runtime capability state with version and diagnostic reason."""

    name: str
    state: CapabilityState
    reason: str | None = None
    experimental: bool = False


class RuntimeCapabilities(StrictCamelModel):
    """Measured runtime capability snapshot discovered during handshake."""

    runtime_version: str
    schema_fingerprint: str
    host_mode: RuntimeHostMode
    entries: dict[str, CapabilityEntry] = Field(default_factory=dict)


class UsageBreakdown(StrictCamelModel):
    """Per-turn token breakdown; None denotes unknown/unavailable, never 0."""

    input_tokens: TokenCount | None = None
    cached_input_tokens: TokenCount | None = None
    uncached_input_tokens: TokenCount | None = None
    cache_write_input_tokens: TokenCount | None = None
    output_tokens: TokenCount | None = None
    reasoning_output_tokens: TokenCount | None = None
    total_tokens: TokenCount | None = None
    runtime_reported_total_tokens: TokenCount | None = None
    cache_hit_rate: float | None = Field(default=None, ge=0.0, le=1.0)

    @model_validator(mode="after")
    def _validate_subsets(self) -> UsageBreakdown:
        """Reject inconsistent token subsets where cached > input or reasoning > output."""
        if (
            self.input_tokens is not None
            and self.cached_input_tokens is not None
            and self.cached_input_tokens > self.input_tokens
        ):
            raise ValueError("cachedInputTokens cannot exceed inputTokens")
        if (
            self.output_tokens is not None
            and self.reasoning_output_tokens is not None
            and self.reasoning_output_tokens > self.output_tokens
        ):
            raise ValueError("reasoningOutputTokens cannot exceed outputTokens")
        return self


class TurnUsageRecord(StrictCamelModel):
    """Normalized per-turn usage record with provenance and revision tracking."""

    id: str
    thread_id: str
    turn_id: str
    prompt_id: str | None = None
    counter_epoch: int = Field(ge=0)
    revision: int = Field(default=1, ge=1)
    baseline_sample_id: str | None = None
    end_sample_id: str | None = None
    breakdown: UsageBreakdown
    status: UsageStatus
    source: UsageSource
    shared_turn_usage: bool = False
    usage_scope: UsageScopeKind = UsageScopeKind.SELF_ONLY
    parent_turn_usage_id: str | None = None
    coverage_reason: str | None = None
    observed_at: UtcDatetime
    finalized_at: UtcDatetime | None = None


class PromptRecord(StrictCamelModel):
    """Durable record of a prompt or steer input submitted to a runtime thread."""

    prompt_id: str
    source: str
    input_kind: str
    prompt_hash: str
    redacted_preview_ref: str | None = None
    project_id: str | None = None
    run_id: str | None = None
    task_id: str | None = None
    attempt_id: str | None = None
    agent_id: str | None = None
    thread_id: str | None = None
    turn_id: str | None = None
    dispatch_state: DispatchState = DispatchState.PENDING
    shared_turn_usage: bool = False
    submitted_at: UtcDatetime


class ApprovalRecord(StrictCamelModel):
    """Persisted approval request and decision state (Spec §14.2)."""

    id: str
    connection_generation: int = Field(ge=1)
    native_request_id: str
    occurrence_id: str
    thread_id: str
    turn_id: str
    item_id: str | None = None
    method: str
    command: str | None = None
    cwd: str | None = None
    available_decisions: tuple[str, ...] | None = None
    state: ApprovalState = ApprovalState.PENDING
    decision: ApprovalDecisionChoice | None = None
    policy_decision_id: str | None = None
    reason: str | None = None
    expires_at: UtcDatetime | None = None
    created_at: UtcDatetime
    resolved_at: UtcDatetime | None = None


class PolicyDecision(StrictCamelModel):
    """Auditable policy evaluation result for an action or approval request."""

    id: str
    policy_snapshot_hash: str
    actor: str
    action: str
    target: str
    decision: PolicyDecisionKind
    enforcement: PolicyEnforcementKind
    matched_rules: tuple[str, ...] = ()
    reason: str
    created_at: UtcDatetime


class CommandIntent(StrictCamelModel):
    """Durable write-ahead command intent for side-effecting operations (Spec §17.1)."""

    operation_id: str
    idempotency_key: str
    actor: str
    target: str
    target_generation: int = Field(ge=0)
    expected_version: int | None = None
    intent_hash: str
    state: CommandState = CommandState.PENDING
    result_ref: str | None = None
    created_at: UtcDatetime
    updated_at: UtcDatetime
