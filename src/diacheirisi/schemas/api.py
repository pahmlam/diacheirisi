"""Strict Pydantic request and response DTOs for local HTTP API routes."""

from typing import Literal

from pydantic import Field, model_validator

from diacheirisi.schemas._base import StrictCamelModel, TokenCount, UtcDatetime
from diacheirisi.schemas.analytics import (
    ApprovalLoadSummary,
    ExternalSessionSummary,
    ExternalSessionTurnView,
    ProcessMetricsSummary,
    PromptUsageHistoryRow,
    RatioMetricView,
    ThreadTreeNodeView,
    TurnStackedTokenBar,
    UsageAggregateGroup,
    UsageCoverageSummary,
    UsageTotalsSummary,
)
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.domain import (
    ApprovalRecord,
    CapabilityEntry,
    Project,
    TaskBudget,
    TaskScope,
    TaskType,
    TurnUsageRecord,
)
from diacheirisi.schemas.enums import (
    ApprovalDecisionChoice,
    ApprovalProfile,
    AttemptState,
    BlockingReason,
    CapabilityState,
    CommandState,
    ExecutionTrust,
    FindingSeverity,
    GateType,
    IntegrationStrategy,
    MessageType,
    ReplanTriggerType,
    RunStatus,
    RuntimeHostMode,
    SessionCompleteness,
    TaskStatus,
    TemplateCategory,
    TrustStatus,
    TurnStatus,
    UsageScopeKind,
    WorkspaceState,
)
from diacheirisi.schemas.events import EventEnvelope
from diacheirisi.schemas.handoff import HandoffBundleView
from diacheirisi.schemas.messages import MessageView
from diacheirisi.schemas.planner import (
    IntegrationSnapshotView,
    PlanRevisionView,
    ReplanProposalView,
    WorkflowTemplateView,
)
from diacheirisi.schemas.supervisor import (
    AlertView,
    OsNotificationView,
    RecommendationView,
    RiskContributionView,
    RiskScoreView,
)
from diacheirisi.schemas.workflow import (
    BudgetLedgerView,
    CandidateCommitMapping,
    CandidateConflictEntry,
    CandidateDiffSummary,
    GateDefinitionView,
    GateRunView,
    IntegrationCandidateView,
    LeaseSummary,
    ReviewFinding,
    ReviewReportSchema,
    TaskDependencyView,
    WorkflowDefinition,
    WorkflowDefinitionRecord,
    WorkflowValidationIssue,
)

__all__ = [
    "AcceptCandidateRequest",
    "AgentGetResponse",
    "AgentProfileSummary",
    "AgentSummary",
    "AgentsListResponse",
    "AlertActionRequest",
    "AlertResponse",
    "AlertView",
    "AlertsListResponse",
    "AnalyticsResponse",
    "ApplyCandidateRequest",
    "ApprovalDecisionRequest",
    "ApprovalLoadSummary",
    "ApprovalResponse",
    "ApprovalsListResponse",
    "ApprovePlanRequest",
    "ArtifactGetResponse",
    "ArtifactSummary",
    "AssessAlertRequest",
    "AttemptResponse",
    "BackupListResponse",
    "BackupRecordView",
    "BudgetLedgerView",
    "BuildCandidateRequest",
    "CandidateCommitMapping",
    "CandidateConflictEntry",
    "CandidateDetailResponse",
    "CandidateDiffSummary",
    "CleanupWorkspaceRequest",
    "CleanupWorkspaceResponse",
    "ConfigDiffItem",
    "ControlStateResponse",
    "CreateBackupRequest",
    "CreateDraftRunRequest",
    "CreateGateDefinitionRequest",
    "CreateProjectRequest",
    "CreateReplanRequest",
    "CreateRunRequest",
    "CreateTaskRequest",
    "CreateWorkflowRequest",
    "DataExportRequest",
    "DataExportResponse",
    "DecideRecommendationRequest",
    "DecideReplanRequest",
    "DiffFileEntry",
    "EmergencyStopRequest",
    "EventListResponse",
    "ExportPatchRequest",
    "ExportPatchResponse",
    "ExportTemplateResponse",
    "ExternalSessionDetailResponse",
    "ExternalSessionSummary",
    "ExternalSessionTurnView",
    "ExternalSessionsListResponse",
    "FollowUpTurnRequest",
    "GateDefinitionResponse",
    "GateDefinitionView",
    "GateRunResponse",
    "GateRunView",
    "GateRunsListResponse",
    "GeneratePlanRequest",
    "HandoffBundleResponse",
    "HandoffBundleView",
    "HandoffTaskRequest",
    "HealthResponse",
    "ImportTemplateRequest",
    "ImportThreadsRequest",
    "IntegrationCandidateView",
    "IntegrationSnapshotView",
    "InterruptTurnRequest",
    "LeaseSummary",
    "ManualGateEvidenceRequest",
    "MessageResponse",
    "MessageView",
    "MessagesListResponse",
    "NotificationsStateResponse",
    "ObservedStatusResponse",
    "OperationAcceptedResponse",
    "OperationStatusResponse",
    "OsNotificationView",
    "PairRequest",
    "PairResponse",
    "PlanRevisionResponse",
    "PlanRevisionView",
    "PlanRevisionsListResponse",
    "ProcessMetricsSummary",
    "ProfilesListResponse",
    "ProjectResponse",
    "ProjectTasksListResponse",
    "ProjectsListResponse",
    "PromptUsageHistoryResponse",
    "PromptUsageHistoryRow",
    "RatioMetricView",
    "ReEnableRequest",
    "RecommendationActionResponse",
    "RecommendationResponse",
    "RecommendationView",
    "RecommendationsListResponse",
    "ReplanProposalResponse",
    "ReplanProposalView",
    "RerunGateRequest",
    "ResolveStaleTaskRequest",
    "RetentionPruneRequest",
    "RetentionSummaryView",
    "ReviewFinding",
    "ReviewReportSchema",
    "RevisePlanRequest",
    "RiskContributionView",
    "RiskScoreView",
    "RunActionRequest",
    "RunDetailResponse",
    "RunSummary",
    "RunTaskDetail",
    "RunsListResponse",
    "RuntimeStatusResponse",
    "SatisfyManualDepRequest",
    "SendMessageRequest",
    "SettingsResponse",
    "SetupStatusResponse",
    "SnapshotResponse",
    "SnapshotsListResponse",
    "SnoozeNotificationsRequest",
    "SteerTurnRequest",
    "TaskActionRequest",
    "TaskAttemptsListResponse",
    "TaskDependencyView",
    "TaskDiffResponse",
    "TaskResponse",
    "ThreadTreeNodeView",
    "ThreadTreeResponse",
    "TrustProjectRequest",
    "TurnStackedTokenBar",
    "TurnUsageListResponse",
    "UpdateProjectRequest",
    "UpdateSettingsRequest",
    "UpdateTaskRequest",
    "UsageAggregateGroup",
    "UsageAggregatesResponse",
    "UsageCoverageSummary",
    "UsageExportResponse",
    "UsageTotalsSummary",
    "ValidateSettingsRequest",
    "ValidateSettingsResponse",
    "ValidateWorkflowRequest",
    "WaiveGateRequest",
    "WorkflowDefinitionResponse",
    "WorkflowDefinitionsListResponse",
    "WorkflowTemplateResponse",
    "WorkflowTemplateView",
    "WorkflowTemplatesListResponse",
    "WorkflowValidationResponse",
    "WorkspaceSummary",
    "WorkspacesListResponse",
]


class PairRequest(StrictCamelModel):
    """Request body for exchanging a one-time fragment bootstrap token for a session cookie."""

    token: str = Field(min_length=16, max_length=512)


class PairResponse(StrictCamelModel):
    """Response confirming local session pairing."""

    authenticated: bool
    expires_at: UtcDatetime


class HealthResponse(StrictCamelModel):
    """Response for GET /api/v1/health."""

    status: Literal["ok", "degraded", "setup_required"]
    version: str
    emergency_stop_active: bool
    runtime_connected: bool
    setup_reason: str | None = None


class RuntimeStatusResponse(StrictCamelModel):
    """Response for GET /api/v1/runtime describing host mode, auth, and capabilities."""

    host_mode: RuntimeHostMode
    runtime_version: str | None = None
    schema_fingerprint: str | None = None
    connection_generation: int = Field(ge=0)
    connected: bool
    account_type: str | None = None
    plan_type: str | None = None
    account_scope: str | None = None
    capabilities: dict[str, CapabilityEntry] = Field(default_factory=dict)
    restart_warning: str | None = None
    quota_five_hour_used_percent: float | None = Field(default=None, ge=0.0, le=100.0)
    quota_freshness_seconds: int | None = Field(default=None, ge=0)
    quota_reset_at: UtcDatetime | None = None
    ordinary_usage_allowed: bool | None = None
    runtime_identity: str | None = None


class CreateProjectRequest(StrictCamelModel):
    """Request body to register a local Git repository as a project."""

    path: str = Field(min_length=1)
    name: str | None = Field(default=None, min_length=1, max_length=128)
    default_base_ref: str = Field(default="HEAD", min_length=1, max_length=256)
    approval_profile: ApprovalProfile = ApprovalProfile.BALANCED
    execution_trust: ExecutionTrust = ExecutionTrust.NONE


class UpdateProjectRequest(StrictCamelModel):
    """Request body to update mutable governance settings of a project."""

    name: str | None = Field(default=None, min_length=1, max_length=128)
    default_base_ref: str | None = Field(default=None, min_length=1, max_length=256)
    approval_profile: ApprovalProfile | None = None
    execution_trust: ExecutionTrust | None = None


class TrustProjectRequest(StrictCamelModel):
    """Explicit trust decision for a registered project."""

    trust_status: TrustStatus
    reason: str = Field(min_length=1, max_length=512)


class ProjectResponse(StrictCamelModel):
    """Serialized project details returned by project endpoints."""

    project: Project


class CreateTaskRequest(StrictCamelModel):
    """Request body for P1 manual task creation inside a project."""

    title: str = Field(min_length=1, max_length=256)
    objective: str = Field(min_length=1, max_length=8192)
    type: TaskType = TaskType.IMPLEMENTATION
    agent_profile_id: str = Field(default="default@1", min_length=1, max_length=128)
    base_ref: str | None = Field(default=None, min_length=1, max_length=256)
    scope: TaskScope = Field(default_factory=TaskScope)
    budget: TaskBudget = Field(default_factory=TaskBudget)
    priority: int = Field(default=50, ge=0, le=100)


class UpdateTaskRequest(StrictCamelModel):
    """Request body to revise an un-dispatched task."""

    title: str | None = Field(default=None, min_length=1, max_length=256)
    objective: str | None = Field(default=None, min_length=1, max_length=8192)
    scope: TaskScope | None = None
    budget: TaskBudget | None = None
    priority: int | None = Field(default=None, ge=0, le=100)


class TaskActionRequest(StrictCamelModel):
    """Action request targeting a task lifecycle operation."""

    action: Literal["dispatch", "retry", "handoff", "cancel", "revalidate", "accept", "skip"]
    reason: str = Field(default="", max_length=512)


class TaskResponse(StrictCamelModel):
    """Serialized task state with derived blocking reasons and version."""

    id: str
    run_id: str
    run_status: RunStatus
    revision: int = Field(ge=1)
    version: int = Field(ge=1)
    title: str
    type: TaskType
    objective: str
    status: TaskStatus
    blocking_reasons: tuple[BlockingReason, ...] = ()
    active_attempt_id: str | None = None
    created_at: UtcDatetime
    updated_at: UtcDatetime


class AttemptResponse(StrictCamelModel):
    """Detailed view of a task attempt, active turn, workspace, and thread binding."""

    id: str
    task_id: str
    agent_id: str
    attempt_no: int = Field(ge=1)
    state: AttemptState
    lease_generation: int = Field(ge=0)
    workspace_id: str | None = None
    base_sha: str | None = None
    thread_id: str | None = None
    active_turn_id: str | None = None
    active_turn_status: TurnStatus | None = None
    failure_code: str | None = None
    handoff_bundle_id: str | None = None
    inherited_budget_tokens: TokenCount | None = None
    created_at: UtcDatetime
    updated_at: UtcDatetime


class SteerTurnRequest(StrictCamelModel):
    """Request body to steer an active turn, requiring expectedTurnId (AC-16)."""

    expected_turn_id: str = Field(min_length=1)
    prompt: str = Field(min_length=1, max_length=32768)


class FollowUpTurnRequest(StrictCamelModel):
    """Request body to start a follow-up turn on an idle bound thread."""

    prompt: str = Field(min_length=1, max_length=32768)


class InterruptTurnRequest(StrictCamelModel):
    """Request body to interrupt an active turn."""

    expected_turn_id: str | None = None
    reason: str = Field(default="User requested interrupt", max_length=512)


class ApprovalResponse(StrictCamelModel):
    """Approval record wrapper returned by approval endpoints."""

    approval: ApprovalRecord


class ApprovalDecisionRequest(StrictCamelModel):
    """Explicit user approval decision for a pending runtime request."""

    decision: ApprovalDecisionChoice
    reason: str = Field(default="", max_length=512)


class EventListResponse(StrictCamelModel):
    """Cursor-paginated event list plus snapshot sequence watermark."""

    as_of_seq: int = Field(ge=0)
    next_cursor: int | None = None
    events: tuple[EventEnvelope, ...] = ()


class TurnUsageListResponse(StrictCamelModel):
    """List of per-turn usage records returned by /api/v1/usage/turns."""

    records: tuple[TurnUsageRecord, ...] = ()


class EmergencyStopRequest(StrictCamelModel):
    """Request body to trigger global emergency stop."""

    reason: str = Field(default="Emergency stop triggered by user", min_length=1, max_length=512)


class ReEnableRequest(StrictCamelModel):
    """Request body to explicitly re-enable admission after emergency stop."""

    reason: str = Field(min_length=1, max_length=512)


class ControlStateResponse(StrictCamelModel):
    """Current global emergency-stop control state."""

    emergency_stop_active: bool
    updated_at: UtcDatetime
    reason: str | None = None


class SettingsResponse(StrictCamelModel):
    """Current effective global settings and revision."""

    revision: int = Field(ge=1)
    config: DiacheirisiConfig


class UpdateSettingsRequest(StrictCamelModel):
    """Request body to update global settings."""

    config: dict[str, object]
    reason: str = Field(default="", max_length=512)


class ValidateSettingsRequest(StrictCamelModel):
    """Side-effect-free validation and diff request for proposed settings."""

    config: dict[str, object]


class ConfigDiffItem(StrictCamelModel):
    """Single changed configuration path with reload classification."""

    path: str
    old_value: object
    new_value: object
    reload_mode: Literal["hot", "drain", "locked"]


class ValidateSettingsResponse(StrictCamelModel):
    """Validation result and diff list for proposed configuration changes."""

    valid: bool
    errors: tuple[dict[str, object], ...] = ()
    diffs: tuple[ConfigDiffItem, ...] = ()


class OperationAcceptedResponse(StrictCamelModel):
    """202 Accepted response returning durable command operation tracking ID."""

    operation_id: str
    status: CommandState


class OperationStatusResponse(StrictCamelModel):
    """Status snapshot of a durable command operation."""

    operation_id: str
    state: CommandState
    target: str
    result_ref: str | None = None
    error_code: str | None = None
    updated_at: UtcDatetime


class ProjectsListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/projects."""

    projects: tuple[Project, ...] = ()


class WorkspaceSummary(StrictCamelModel):
    """Serialized workspace worktree record returned by workspace listing."""

    id: str
    project_id: str
    owner_attempt_id: str | None = None
    owner_run_id: str | None = None
    kind: str
    canonical_path: str
    branch_ref: str
    base_sha: str
    candidate_sha: str | None = None
    state: WorkspaceState
    created_at: UtcDatetime
    updated_at: UtcDatetime


class WorkspacesListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/workspaces."""

    workspaces: tuple[WorkspaceSummary, ...] = ()


class AgentSummary(StrictCamelModel):
    """Serialized logical agent summary returned by agent endpoints."""

    id: str
    project_id: str
    profile_id: str
    logical_name: str
    state: str
    managed_mode: str
    native_delegation_enabled: bool = False
    parent_thread_id: str | None = None
    freshness_at: UtcDatetime | None = None
    completeness: SessionCompleteness | None = None
    created_at_ms: int
    updated_at_ms: int


class AgentsListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/agents."""

    agents: tuple[AgentSummary, ...] = ()


class AgentProfileSummary(StrictCamelModel):
    """Serialized agent profile summary returned by profile listing."""

    id: str
    name: str
    version: int = Field(ge=1)
    role: str
    instructions: str
    enabled: bool


class ProfilesListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/profiles."""

    profiles: tuple[AgentProfileSummary, ...] = ()


class AgentGetResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/agents/{agent_id}."""

    agent: AgentSummary


class ApprovalsListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/approvals."""

    approvals: tuple[ApprovalRecord, ...] = ()


class TaskAttemptsListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/tasks/{task_id}/attempts."""

    attempts: tuple[AttemptResponse, ...] = ()


class ProjectTasksListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/projects/{project_id}/tasks."""

    tasks: tuple[TaskResponse, ...] = ()


class ArtifactSummary(StrictCamelModel):
    """Metadata for a content-addressed redacted artifact."""

    id: str
    producer_ref: str
    type: str
    sha256: str
    size_bytes: int = Field(ge=0)
    sensitivity: str
    provenance: dict[str, object] = Field(default_factory=dict)
    created_at: UtcDatetime


class ArtifactGetResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/artifacts/{artifact_id}."""

    artifact: ArtifactSummary
    content: str | None = None


class DiffFileEntry(StrictCamelModel):
    """Single changed file entry for the Agent Console diff viewer."""

    path: str
    status: Literal["modified", "added", "deleted", "renamed", "untracked", "binary"]
    in_scope: bool = True
    is_binary: bool = False
    byte_size: int | None = Field(default=None, ge=0)
    unified_diff: str = ""


class TaskDiffResponse(StrictCamelModel):
    """Response model for task/attempt Git diff inspection."""

    task_id: str
    attempt_id: str | None = None
    base_sha: str | None = None
    files: tuple[DiffFileEntry, ...] = ()


class ValidateWorkflowRequest(StrictCamelModel):
    """Side-effect-free workflow validation request accepting structured JSON or raw text."""

    definition: WorkflowDefinition | None = None
    raw_text: str | None = None
    format: Literal["json", "yaml"] | None = None

    @model_validator(mode="after")
    def _require_definition_or_raw_text(self) -> ValidateWorkflowRequest:
        """Require either a structured workflow definition or raw YAML/JSON text."""
        if self.definition is None and self.raw_text is None:
            raise ValueError("Either 'definition' or 'rawText' must be provided")
        return self


class WorkflowValidationResponse(StrictCamelModel):
    """Response returned by POST /api/v1/workflows/validate."""

    valid: bool
    errors: tuple[WorkflowValidationIssue, ...] = ()
    warnings: tuple[WorkflowValidationIssue, ...] = ()
    topo_order: tuple[str, ...] = ()
    layers: dict[str, int] = Field(default_factory=dict)
    definition_hash: str = ""


class CreateWorkflowRequest(StrictCamelModel):
    """Request body to validate and persist a versioned workflow definition."""

    project_id: str = Field(min_length=1)
    definition: WorkflowDefinition | None = None
    raw_text: str | None = None
    format: Literal["json", "yaml"] | None = None

    @model_validator(mode="after")
    def _require_definition_or_raw_text(self) -> CreateWorkflowRequest:
        """Require either a structured workflow definition or raw YAML/JSON text."""
        if self.definition is None and self.raw_text is None:
            raise ValueError("Either 'definition' or 'rawText' must be provided")
        return self


class WorkflowDefinitionResponse(StrictCamelModel):
    """Response wrapper for a single persisted workflow definition."""

    workflow: WorkflowDefinitionRecord


class WorkflowDefinitionsListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/workflows."""

    workflows: tuple[WorkflowDefinitionRecord, ...] = ()


class RunSummary(StrictCamelModel):
    """Summary row for a workflow run displayed on Overview and Runs lists."""

    id: str
    project_id: str
    goal_id: str
    definition_id: str | None = None
    definition_version: int | None = None
    goal_request: str
    goal_revision: int = Field(default=1, ge=1)
    current_plan_hash: str | None = None
    replan_count: int = Field(default=0, ge=0)
    status: RunStatus
    base_ref: str
    base_sha: str
    target_ref: str
    approval_profile: ApprovalProfile
    version: int = Field(ge=1)
    blocking_reasons: tuple[BlockingReason, ...] = ()
    tasks_total: int = Field(default=0, ge=0)
    tasks_completed: int = Field(default=0, ge=0)
    tasks_summary: str = "0/0"
    tokens_consumed: TokenCount = 0
    soft_token_limit: TokenCount | None = None
    age_ms: int = Field(default=0, ge=0)
    created_at: UtcDatetime
    updated_at: UtcDatetime


class RunsListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/runs."""

    runs: tuple[RunSummary, ...] = ()


class CreateRunRequest(StrictCamelModel):
    """Request body to instantiate and optionally start a DAG workflow run."""

    project_id: str = Field(min_length=1)
    workflow_definition_id: str = Field(min_length=1)
    goal_request: str = Field(min_length=1, max_length=16384)
    base_ref: str | None = Field(default=None, min_length=1, max_length=256)
    target_ref: str | None = Field(default=None, min_length=1, max_length=256)
    approval_profile: ApprovalProfile | None = None
    policy_overrides: dict[str, object] = Field(default_factory=dict)
    auto_start: bool = True


class RunActionRequest(StrictCamelModel):
    """Lifecycle control action targeting a workflow run."""

    action: Literal["start", "pause_admission", "pause_interrupt", "resume", "cancel"]
    reason: str = Field(default="", max_length=512)


class RunTaskDetail(TaskResponse):
    """Detailed task node view inside RunDetailResponse including deps, lease, and gates."""

    logical_key: str | None = None
    priority: int = Field(default=50, ge=0, le=100)
    scope: TaskScope = Field(default_factory=TaskScope)
    budget: TaskBudget = Field(default_factory=TaskBudget)
    gates: tuple[str, ...] = ()
    depends_on: tuple[TaskDependencyView, ...] = ()
    active_attempt: AttemptResponse | None = None
    active_lease: LeaseSummary | None = None
    gate_runs: tuple[GateRunView, ...] = ()
    tokens_consumed: TokenCount = 0
    attempts_used: int = Field(default=0, ge=0)
    stale_reason: str | None = None
    stale_source_ref: str | None = None
    affected_attempt_id: str | None = None


class RunDetailResponse(StrictCamelModel):
    """Full control-room snapshot for GET /api/v1/runs/{run_id}."""

    run: RunSummary
    tasks: tuple[RunTaskDetail, ...] = ()
    edges: tuple[TaskDependencyView, ...] = ()
    budget_summary: tuple[BudgetLedgerView, ...] = ()
    candidate: IntegrationCandidateView | None = None
    snapshots: tuple[IntegrationSnapshotView, ...] = ()
    replan_proposals: tuple[ReplanProposalView, ...] = ()
    messages: tuple[MessageView, ...] = ()


class CandidateDetailResponse(StrictCamelModel):
    """Full candidate inspection and review package for /review."""

    candidate: IntegrationCandidateView
    target_current_sha: str | None = None
    target_diverged: bool = False
    target_clean: bool = True
    gate_runs: tuple[GateRunView, ...] = ()
    findings: tuple[ReviewFinding, ...] = ()
    policy_exceptions: tuple[str, ...] = ()


class BuildCandidateRequest(StrictCamelModel):
    """Request body to build or rebuild a run's integration candidate."""

    strategy: IntegrationStrategy | None = None


class AcceptCandidateRequest(StrictCamelModel):
    """Explicit user acceptance of a verified integration candidate."""

    expected_candidate_sha: str = Field(min_length=1)
    reason: str = Field(default="", max_length=512)


class ApplyCandidateRequest(StrictCamelModel):
    """Explicit user action applying an ACCEPTED candidate onto the target branch."""

    expected_target_sha: str = Field(min_length=1)
    reason: str = Field(default="", max_length=512)


class ExportPatchRequest(StrictCamelModel):
    """Request body to export a candidate unified patch artifact."""

    reason: str = Field(default="", max_length=512)


class ExportPatchResponse(StrictCamelModel):
    """Generated patch artifact metadata and unified patch text."""

    candidate_id: str
    candidate_sha: str
    artifact_id: str | None = None
    patch_text: str


class CreateGateDefinitionRequest(StrictCamelModel):
    """Request body to register an approved command or analyzer gate template for a project."""

    name: str = Field(min_length=1, max_length=128)
    type: GateType
    command: tuple[str, ...] = ()
    timeout_seconds: int = Field(default=300, ge=5, le=3600)
    env_allowlist: tuple[str, ...] = ()
    mandatory: bool = True
    waive_allowed: bool = False
    mode: Literal["schema_diff", "reviewer"] | None = None
    contract_paths: tuple[str, ...] = ()
    entropy_threshold: float | None = Field(default=None, ge=1.0, le=8.0)
    allow_patterns: tuple[str, ...] = ()
    fail_on_severity: FindingSeverity | None = None

    @model_validator(mode="after")
    def _validate_command_requirement(self) -> CreateGateDefinitionRequest:
        """Require non-empty command for command-executed gate types."""
        if self.type in {GateType.BUILD, GateType.LINT, GateType.TESTS} and not self.command:
            raise ValueError(f"command must be non-empty for gate type '{self.type.value}'")
        return self


class GateDefinitionResponse(StrictCamelModel):
    """Response wrapper for a single gate definition."""

    gate_definition: GateDefinitionView


class GateRunsListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/gates."""

    gate_definitions: tuple[GateDefinitionView, ...] = ()
    gate_runs: tuple[GateRunView, ...] = ()


class GateRunResponse(StrictCamelModel):
    """Response wrapper for single gate-run operations."""

    gate_run: GateRunView


class RerunGateRequest(StrictCamelModel):
    """Request body to re-run a gate against the current candidate SHA."""

    reason: str = Field(default="", max_length=512)


class ManualGateEvidenceRequest(StrictCamelModel):
    """Request body attaching explicit manual verification evidence to a gate."""

    result: Literal["PASS", "FAIL"]
    exit_code: int | None = None
    summary: str = Field(min_length=1, max_length=2048)
    log_text: str = Field(default="", max_length=1_048_576)


class WaiveGateRequest(StrictCamelModel):
    """Request body to explicitly waive an allowed non-invariant gate."""

    reason: str = Field(min_length=1, max_length=512)


class CleanupWorkspaceRequest(StrictCamelModel):
    """Dry-run preview or execution request for safe worktree cleanup."""

    preview: bool = True
    confirm_dirty: bool = False
    delete_branch: bool = False
    reason: str = Field(default="", max_length=512)


class CleanupWorkspaceResponse(StrictCamelModel):
    """Result of workspace cleanup preview or execution."""

    workspace_id: str
    preview: bool
    cleaned: bool
    dirty_paths: tuple[str, ...] = ()
    unmerged_commits_count: int = Field(default=0, ge=0)
    would_remove_branch: bool = False
    requires_force_confirm: bool = False
    blocked_reason: str | None = None
    state: WorkspaceState


class SatisfyManualDepRequest(StrictCamelModel):
    """Request body marking a manual task dependency edge as satisfied."""

    reason: str = Field(min_length=1, max_length=512)


class CreateDraftRunRequest(StrictCamelModel):
    """Request body to create a DRAFT workflow run before planner generation."""

    project_id: str = Field(min_length=1)
    goal_request: str = Field(min_length=1, max_length=16384)
    template_category: TemplateCategory | None = None
    base_ref: str | None = Field(default=None, min_length=1, max_length=256)
    target_ref: str | None = Field(default=None, min_length=1, max_length=256)
    approval_profile: ApprovalProfile | None = None


class GeneratePlanRequest(StrictCamelModel):
    """Request body to invoke the read-only planner and generate a plan revision."""

    template_category: TemplateCategory | None = None
    answers: dict[str, str] = Field(default_factory=dict)
    instruction: str | None = Field(default=None, max_length=4096)


class RevisePlanRequest(StrictCamelModel):
    """Request body to revise a plan via planner turn or direct user definition edit."""

    answers: dict[str, str] = Field(default_factory=dict)
    instruction: str | None = Field(default=None, max_length=4096)
    definition: WorkflowDefinition | None = None


class ApprovePlanRequest(StrictCamelModel):
    """Explicit human approval of a validated plan revision matching expected version and hash."""

    expected_revision: int = Field(ge=1)
    expected_hash: str = Field(min_length=1)
    reason: str = Field(default="", max_length=512)


class PlanRevisionResponse(StrictCamelModel):
    """Response wrapper returning a generated or revised plan revision and optional run summary."""

    revision: PlanRevisionView
    run: RunSummary | None = None


class PlanRevisionsListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/runs/{run_id}/plan/revisions."""

    revisions: tuple[PlanRevisionView, ...] = ()


class WorkflowTemplatesListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/templates."""

    templates: tuple[WorkflowTemplateView, ...] = ()


class ImportTemplateRequest(StrictCamelModel):
    """Request body to validate and persist a user-imported workflow template."""

    name: str = Field(min_length=1, max_length=128)
    category: TemplateCategory
    description: str = Field(default="", max_length=1024)
    definition: WorkflowDefinition | None = None
    raw_text: str | None = None
    format: Literal["json", "yaml"] | None = None

    @model_validator(mode="after")
    def _require_definition_or_raw_text(self) -> ImportTemplateRequest:
        """Require either a structured workflow definition or raw YAML/JSON text."""
        if self.definition is None and self.raw_text is None:
            raise ValueError("Either 'definition' or 'rawText' must be provided")
        return self


class WorkflowTemplateResponse(StrictCamelModel):
    """Response wrapper for a single workflow template."""

    template: WorkflowTemplateView


class ExportTemplateResponse(StrictCamelModel):
    """Serialized JSON or YAML export payload for a workflow template."""

    template_id: str
    name: str
    version: int = Field(ge=1)
    format: Literal["json", "yaml"]
    content: str


class CreateReplanRequest(StrictCamelModel):
    """Request body to propose a bounded replan for an active workflow run."""

    trigger_type: ReplanTriggerType = ReplanTriggerType.USER_REQUEST
    reason: str = Field(min_length=1, max_length=1024)
    trigger_ref: str | None = None
    instruction: str | None = Field(default=None, max_length=4096)


class DecideReplanRequest(StrictCamelModel):
    """Explicit approval or rejection body for a pending replan proposal."""

    reason: str = Field(default="", max_length=512)


class ReplanProposalResponse(StrictCamelModel):
    """Response wrapper for a single replan proposal."""

    proposal: ReplanProposalView


class HandoffTaskRequest(StrictCamelModel):
    """Request body to perform an explicit task handoff to a new attempt/profile (AC-40)."""

    reason: str = Field(min_length=1, max_length=512)
    to_profile_id: str | None = Field(default=None, min_length=1, max_length=128)
    handoff_notes: str = Field(default="", max_length=8192)


class HandoffBundleResponse(StrictCamelModel):
    """Response wrapper returning the immutable handoff bundle and updated task view."""

    handoff: HandoffBundleView
    task: TaskResponse


class MessagesListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/runs/{run_id}/messages."""

    messages: tuple[MessageView, ...] = ()


class SendMessageRequest(StrictCamelModel):
    """Request body to send a run message or answer a pending agent/planner question."""

    type: MessageType
    recipient_scope: str = Field(min_length=1, max_length=256)
    task_id: str | None = None
    recipient_task_id: str | None = None
    reply_to_message_id: str | None = None
    content: dict[str, object]
    artifact_refs: tuple[str, ...] = ()


class MessageResponse(StrictCamelModel):
    """Response wrapper for a single persisted message record."""

    message: MessageView


class ResolveStaleTaskRequest(StrictCamelModel):
    """Request body to resolve a STALE or upstream-affected running task."""

    action: Literal["continue", "restart"]
    reason: str = Field(min_length=1, max_length=512)


class SnapshotsListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/runs/{run_id}/snapshots."""

    snapshots: tuple[IntegrationSnapshotView, ...] = ()


class SnapshotResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/snapshots/{snapshot_id}."""

    snapshot: IntegrationSnapshotView
    gate_runs: tuple[GateRunView, ...] = ()


class AlertsListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/alerts with deduplicated risk score (Spec §13.3)."""

    alerts: tuple[AlertView, ...] = ()
    risk_score: RiskScoreView
    open_critical_count: int = Field(default=0, ge=0)


class AlertActionRequest(StrictCamelModel):
    """Lifecycle action request for POST /api/v1/alerts/{alert_id}/actions."""

    action: Literal["acknowledge", "dismiss", "resolve"]
    reason: str = Field(default="", max_length=512)


class AlertResponse(StrictCamelModel):
    """Response wrapper for a single alert record."""

    alert: AlertView


class AssessAlertRequest(StrictCamelModel):
    """Explicit trigger request for POST /api/v1/supervisor/assess."""

    alert_id: str = Field(min_length=1)


class RecommendationsListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/recommendations."""

    recommendations: tuple[RecommendationView, ...] = ()


class RecommendationResponse(StrictCamelModel):
    """Response wrapper for a single supervisor recommendation."""

    recommendation: RecommendationView


class DecideRecommendationRequest(StrictCamelModel):
    """User approval or rejection payload for a supervisor recommendation."""

    reason: str = Field(default="", max_length=512)


class RecommendationActionResponse(StrictCamelModel):
    """Outcome of approving a supervisor recommendation via normal control services."""

    recommendation: RecommendationView
    operation_id: str | None = None
    executed_action: str | None = None
    result_ref: str | None = None


class PromptUsageHistoryResponse(StrictCamelModel):
    """Paginated prompt/turn usage history with subtotal and coverage disclosures (AC-55)."""

    rows: tuple[PromptUsageHistoryRow, ...] = ()
    known_subtotal: UsageTotalsSummary
    coverage: UsageCoverageSummary
    timezone: str
    sort_by: str = "submittedAt"
    sort_dir: Literal["asc", "desc"] = "desc"
    page: int = Field(default=1, ge=1)
    page_size: int = Field(default=50, ge=1, le=500)
    total_count: int = Field(default=0, ge=0)
    total_pages: int = Field(default=1, ge=1)
    low_cache_hit_warn_percent: int = Field(default=30, ge=0, le=100)


class UsageAggregatesResponse(StrictCamelModel):
    """Grouped token usage and weighted cache hit breakdown (AC-53, AC-55)."""

    group_by: Literal["agent", "role", "task", "run", "project", "day"]
    window: str = "all"
    timezone: str
    groups: tuple[UsageAggregateGroup, ...] = ()
    known_totals: UsageTotalsSummary
    coverage: UsageCoverageSummary


class UsageExportResponse(StrictCamelModel):
    """Structured JSON usage export with semantics, availability, and coverage metadata."""

    schema_version: Literal[1] = 1
    exported_at: UtcDatetime
    timezone: str
    semantics: str
    field_availability: dict[str, str] = Field(default_factory=dict)
    sources: tuple[str, ...] = ()
    known_subtotal: UsageTotalsSummary
    coverage: UsageCoverageSummary
    rows: tuple[PromptUsageHistoryRow, ...] = ()


class AnalyticsResponse(StrictCamelModel):
    """Full analytics payload for GET /api/v1/analytics (Spec §12.4, §14.3, §16.7)."""

    window: Literal["today", "7d", "30d"]
    timezone: str
    scope_label: str = "all"
    turn_bars: tuple[TurnStackedTokenBar, ...] = ()
    excluded_partial_count: int = Field(default=0, ge=0)
    excluded_unknown_count: int = Field(default=0, ge=0)
    by_agent: tuple[UsageAggregateGroup, ...] = ()
    by_role: tuple[UsageAggregateGroup, ...] = ()
    by_task: tuple[UsageAggregateGroup, ...] = ()
    by_run: tuple[UsageAggregateGroup, ...] = ()
    by_project: tuple[UsageAggregateGroup, ...] = ()
    coverage: UsageCoverageSummary
    process_metrics: ProcessMetricsSummary


class ImportThreadsRequest(StrictCamelModel):
    """Request body for POST /api/v1/runtime/import-threads."""

    cwd: str | None = Field(default=None, min_length=1)
    limit: int = Field(default=20, ge=1, le=200)


class ExternalSessionsListResponse(StrictCamelModel):
    """Response wrapper for read-only IMPORTED and OBSERVED external sessions (AC-33)."""

    sessions: tuple[ExternalSessionSummary, ...] = ()


class ExternalSessionDetailResponse(StrictCamelModel):
    """Detailed read-only view of an external session with decoded turns and usage."""

    session: ExternalSessionSummary
    turns: tuple[ExternalSessionTurnView, ...] = ()
    usage_summary: UsageTotalsSummary


class ObservedStatusResponse(StrictCamelModel):
    """Status and parser health of the opt-in read-only Codex session log watcher."""

    enabled: bool
    capability_state: CapabilityState
    logs_root: str | None = None
    parser_status: str = "OK"
    files_watched: int = Field(default=0, ge=0)
    sessions_observed: int = Field(default=0, ge=0)
    last_poll_at: UtcDatetime | None = None
    error_detail: str | None = None


class ThreadTreeResponse(StrictCamelModel):
    """Verified native subagent parent-child tree for a thread (AC-05, AC-53)."""

    root_thread_id: str
    root: ThreadTreeNodeView
    unobserved_delegated_work: bool = False
    unobserved_reason: str | None = None
    usage_scope: UsageScopeKind = UsageScopeKind.SELF_ONLY


class NotificationsStateResponse(StrictCamelModel):
    """Current OS notification opt-in state, snooze expiry, and critical badge count."""

    os_notifications_enabled: bool
    capability_state: CapabilityState
    snoozed_until: UtcDatetime | None = None
    open_critical_count: int = Field(default=0, ge=0)
    recent_notifications: tuple[OsNotificationView, ...] = ()


class SnoozeNotificationsRequest(StrictCamelModel):
    """Request body for POST /api/v1/notifications/snooze (0 clears active snooze)."""

    minutes: int = Field(ge=0, le=1440)


class BackupRecordView(StrictCamelModel):
    """Persisted SQLite and artifact backup metadata record."""

    id: str
    backup_path: str
    manifest_sha256: str
    db_sha256: str
    schema_version: int = Field(ge=1)
    artifact_count: int = Field(ge=0)
    total_bytes: int = Field(ge=0)
    created_by: str
    created_at: UtcDatetime


class BackupListResponse(StrictCamelModel):
    """Response wrapper for GET /api/v1/backups."""

    backups: tuple[BackupRecordView, ...] = ()


class CreateBackupRequest(StrictCamelModel):
    """Request body for POST /api/v1/backups."""

    output_dir: str | None = Field(default=None, min_length=1)


class RetentionPruneRequest(StrictCamelModel):
    """Request body for POST /api/v1/retention/prune."""

    dry_run: bool = False
    diagnostics_days: int | None = Field(default=None, ge=1, le=3650)
    event_days: int | None = Field(default=None, ge=1, le=3650)
    audit_days: int | None = Field(default=None, ge=1, le=3650)


class RetentionSummaryView(StrictCamelModel):
    """Response summary returned by POST /api/v1/retention/prune."""

    export_path: str | None = None
    export_sha256: str | None = None
    pruned_events: int = Field(default=0, ge=0)
    pruned_items: int = Field(default=0, ge=0)
    pruned_diagnostics: int = Field(default=0, ge=0)
    pruned_audit_entries: int = Field(default=0, ge=0)
    pruned_artifacts: int = Field(default=0, ge=0)
    preserved_active_count: int = Field(default=0, ge=0)
    min_retained_seq: int | None = None
    dry_run: bool = False


class DataExportRequest(StrictCamelModel):
    """Request body for POST /api/v1/exports."""

    project_id: str | None = Field(default=None, min_length=1)
    run_id: str | None = Field(default=None, min_length=1)
    before_ms: int | None = Field(default=None, ge=0)


class DataExportResponse(StrictCamelModel):
    """Response payload for POST /api/v1/exports."""

    export_path: str
    sha256: str
    size_bytes: int = Field(ge=0)
    record_counts: dict[str, int] = Field(default_factory=dict)
    created_at: UtcDatetime


class SetupStatusResponse(StrictCamelModel):
    """Read-only diagnostic and setup status returned by GET /api/v1/setup."""

    status: Literal["ok", "degraded", "setup_required"]
    diagnostic_readonly: bool = False
    setup_reason: str | None = None
    db_path: str | None = None
    db_exists: bool = False
    db_healthy: bool = True
    schema_version: int | None = None
    integrity_messages: tuple[str, ...] = ()
    available_backups: tuple[str, ...] = ()
    detail: str = ""
