"""Domain state and classification StrEnums matching the Diacheirisi specification."""

from enum import StrEnum


class RunStatus(StrEnum):
    """Lifecycle states for a workflow run (Spec §9.4)."""

    DRAFT = "DRAFT"
    AWAITING_PLAN_APPROVAL = "AWAITING_PLAN_APPROVAL"
    RUNNING = "RUNNING"
    PAUSING = "PAUSING"
    PAUSED = "PAUSED"
    RECONCILING = "RECONCILING"
    AWAITING_ACCEPTANCE = "AWAITING_ACCEPTANCE"
    COMPLETED = "COMPLETED"
    CANCELLING = "CANCELLING"
    CANCELLED = "CANCELLED"
    FAILED = "FAILED"


class TaskStatus(StrEnum):
    """Lifecycle states for a task (Spec §9.4)."""

    PENDING = "PENDING"
    READY = "READY"
    RESERVED = "RESERVED"
    RUNNING = "RUNNING"
    VALIDATING = "VALIDATING"
    REVIEWING = "REVIEWING"
    AWAITING_ACCEPTANCE = "AWAITING_ACCEPTANCE"
    COMPLETED = "COMPLETED"
    RETRY_WAIT = "RETRY_WAIT"
    RECONCILING = "RECONCILING"
    STALE = "STALE"
    SKIPPED = "SKIPPED"
    CANCELLING = "CANCELLING"
    CANCELLED = "CANCELLED"
    FAILED = "FAILED"


class AttemptState(StrEnum):
    """Lifecycle states for a single task execution attempt (Spec §9.4)."""

    CREATED = "CREATED"
    DISPATCHING = "DISPATCHING"
    ACTIVE = "ACTIVE"
    STOP_REQUESTED = "STOP_REQUESTED"
    EXECUTION_ENDED = "EXECUTION_ENDED"
    VALIDATED = "VALIDATED"
    ACCEPTED = "ACCEPTED"
    RECONCILING = "RECONCILING"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    QUARANTINED = "QUARANTINED"


class TurnStatus(StrEnum):
    """Normalized turn states mapped from runtime lifecycle events (Spec §9.4)."""

    START_REQUESTED = "START_REQUESTED"
    IN_PROGRESS = "IN_PROGRESS"
    INTERRUPT_REQUESTED = "INTERRUPT_REQUESTED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    INTERRUPTED = "INTERRUPTED"
    UNKNOWN = "UNKNOWN"


class ApprovalState(StrEnum):
    """Lifecycle states for runtime approval requests (Spec §14.2)."""

    PENDING = "PENDING"
    DECISION_RECORDED = "DECISION_RECORDED"
    SENT = "SENT"
    RESOLVED = "RESOLVED"
    EXPIRED = "EXPIRED"
    CANCELLED = "CANCELLED"
    UNKNOWN = "UNKNOWN"


class WorkspaceState(StrEnum):
    """Lifecycle states for a managed Git worktree workspace (Spec §10.1)."""

    ALLOCATING = "ALLOCATING"
    READY = "READY"
    IN_USE = "IN_USE"
    CANDIDATE = "CANDIDATE"
    INTEGRATED = "INTEGRATED"
    CLEANUP_PENDING = "CLEANUP_PENDING"
    REMOVED = "REMOVED"
    DIRTY = "DIRTY"
    QUARANTINED = "QUARANTINED"


class BlockingReason(StrEnum):
    """Non-exclusive blocking reasons derived for runs and tasks (Spec §9.3)."""

    DEPENDENCY = "DEPENDENCY"
    SNAPSHOT_PENDING = "SNAPSHOT_PENDING"
    APPROVAL_PENDING = "APPROVAL_PENDING"
    INPUT_PENDING = "INPUT_PENDING"
    QUOTA = "QUOTA"
    AUTH = "AUTH"
    RESOURCE = "RESOURCE"
    SCOPE_CONFLICT = "SCOPE_CONFLICT"
    INTEGRATION_CONFLICT = "INTEGRATION_CONFLICT"
    BUDGET = "BUDGET"
    PAUSED = "PAUSED"
    EMERGENCY_STOP = "EMERGENCY_STOP"
    MANUAL_ACTION = "MANUAL_ACTION"
    RUNTIME_DEGRADED = "RUNTIME_DEGRADED"


class CapabilityState(StrEnum):
    """Runtime capability support classification (Spec §5.1)."""

    SUPPORTED = "supported"
    UNSUPPORTED = "unsupported"
    UNKNOWN = "unknown"
    RESTRICTED = "restricted"
    OFF = "off"


class ApprovalProfile(StrEnum):
    """Project/run approval automation profiles (Spec §14.3)."""

    STRICT = "strict"
    BALANCED = "balanced"
    AUTONOMOUS_READONLY = "autonomous-readonly"


class ExecutionTrust(StrEnum):
    """Project execution trust levels controlling gate executors (Spec §15.3)."""

    NONE = "none"
    TRUSTED_HOST = "trusted-host"


class ScopeEnforcement(StrEnum):
    """Task write/read scope enforcement modes (Spec §7.3)."""

    RUNTIME_ENFORCED = "runtime-enforced"
    VERIFY_AND_GATE = "verify-and-gate"
    ADVISORY = "advisory"


class WorkspaceMode(StrEnum):
    """Task workspace isolation mode (Spec §7.3)."""

    ISOLATED_WRITE = "isolated-write"
    READ_ONLY = "read-only"
    SNAPSHOT = "snapshot"


class TaskType(StrEnum):
    """Supported task categories (Spec §7.3)."""

    ANALYSIS = "analysis"
    CONTRACT = "contract"
    IMPLEMENTATION = "implementation"
    TESTING = "testing"
    REVIEW = "review"
    INTEGRATION = "integration"
    DOCUMENTATION = "documentation"
    MANUAL = "manual"


class DependencyCondition(StrEnum):
    """Task dependency satisfaction modes (Spec §7.3)."""

    ARTIFACT = "artifact"
    CODE = "code"
    ACCEPTED = "accepted"
    MANUAL = "manual"


class UsageStatus(StrEnum):
    """Accounting status of a per-turn usage record (Spec §16.6)."""

    PENDING = "pending"
    LIVE = "live"
    FINAL = "final"
    PARTIAL = "partial"
    UNKNOWN = "unknown"
    NOT_APPLICABLE = "not_applicable"


class UsageSource(StrEnum):
    """Provenance source for per-turn usage accounting (Spec §16.6)."""

    APP_SERVER_CUMULATIVE_DELTA = "app_server_cumulative_delta"
    VERIFIED_TURN_REPORT = "verified_turn_report"
    UNKNOWN = "unknown"


class CommandState(StrEnum):
    """Journal states for durable side-effecting commands (Spec §17.1)."""

    PENDING = "PENDING"
    IN_FLIGHT = "IN_FLIGHT"
    ACKNOWLEDGED = "ACKNOWLEDGED"
    OBSERVED = "OBSERVED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


class RuntimeHostMode(StrEnum):
    """Supported Codex App Server host process modes (Spec §5.2)."""

    STDIO_CHILD = "stdio-child"
    DETACHED_SOCKET = "detached-socket"


class Severity(StrEnum):
    """Normalized severity levels for events and alerts."""

    DEBUG = "debug"
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


class TurnOutcome(StrEnum):
    """Agent-reported turn outcome values (Spec §11.2)."""

    CANDIDATE_READY = "candidate_ready"
    PARTIAL = "partial"
    BLOCKED = "blocked"
    FAILED = "failed"
    NO_CHANGE = "no_change"


class TrustStatus(StrEnum):
    """Explicit repository trust status for registered projects."""

    UNTRUSTED = "untrusted"
    TRUSTED = "trusted"


class PolicyDecisionKind(StrEnum):
    """Result of policy evaluation (Spec §14.1)."""

    ALLOW = "ALLOW"
    DENY = "DENY"
    REQUIRE_HUMAN = "REQUIRE_HUMAN"
    UNSUPPORTED = "UNSUPPORTED"


class PolicyEnforcementKind(StrEnum):
    """Where a policy rule is enforced (Spec §14.1)."""

    RUNTIME_ENFORCED = "runtime-enforced"
    DIACHEIRISI_ENFORCED = "Diacheirisi-enforced"
    VERIFIED_AFTER_EXECUTION = "verified-after-execution"
    ADVISORY = "advisory"


class ApprovalDecisionChoice(StrEnum):
    """Explicit user approval choices supported in P1 (Spec §14.2)."""

    ALLOW_ONCE = "allow_once"
    DENY = "deny"


class DispatchState(StrEnum):
    """Dispatch lifecycle of a submitted prompt record (Spec §16.4)."""

    PENDING = "pending"
    DISPATCHED = "dispatched"
    REJECTED = "rejected"
    AMBIGUOUS = "ambiguous"


class GateType(StrEnum):
    """Supported verification and review gate categories (Spec §15.1)."""

    SCHEMA = "schema"
    SCOPE = "scope"
    BUILD = "build"
    LINT = "lint"
    TESTS = "tests"
    CONTRACT = "contract"
    SECURITY = "security"
    INDEPENDENT_REVIEW = "independent_review"
    MERGEABILITY = "mergeability"
    HUMAN_ACCEPTANCE = "human_acceptance"


class GateExecutorKind(StrEnum):
    """Execution backend used to run a gate (Spec §15.3)."""

    DIACHEIRISI = "diacheirisi"
    RUNTIME_SANDBOXED = "runtime-sandboxed"
    VERIFIED_LOCAL_ISOLATION = "verified-local-isolation"
    TRUSTED_HOST = "trusted-host"
    MANUAL = "manual"
    REVIEWER_THREAD = "reviewer-thread"


class GateResult(StrEnum):
    """Outcome of a single gate execution (Spec §15.1)."""

    PASS = "PASS"
    FAIL = "FAIL"
    ERROR = "ERROR"
    UNKNOWN = "UNKNOWN"
    WAIVED = "WAIVED"
    NOT_APPLICABLE = "NOT_APPLICABLE"


class LeaseResourceType(StrEnum):
    """Resource categories guarded by generation-fenced leases (Spec §9.4)."""

    ATTEMPT = "attempt"
    INTEGRATION = "integration"
    WORKSPACE = "workspace"


class LeaseState(StrEnum):
    """Lifecycle states for generation-fenced leases."""

    ACTIVE = "ACTIVE"
    RECONCILING = "RECONCILING"
    EXPIRED = "EXPIRED"
    RELEASED = "RELEASED"


class PathAccessMode(StrEnum):
    """Scheduler path reservation access modes (Spec §10.2)."""

    READ = "read"
    WRITE = "write"
    EXCLUSIVE_INTEGRATION = "exclusive_integration"


class BudgetScopeType(StrEnum):
    """Hierarchy levels for durable budget ledgers (Spec §16.2)."""

    GLOBAL = "global"
    PROJECT = "project"
    RUN = "run"
    TASK = "task"
    ATTEMPT = "attempt"


class BudgetDimension(StrEnum):
    """Tracked resource dimensions in budget ledgers (Spec §16.2)."""

    SLOTS = "slots"
    ATTEMPTS = "attempts"
    TURNS = "turns"
    WALL_TIME_SECONDS = "wall_time_seconds"
    TOKENS = "tokens"


class IntegrationCandidateStatus(StrEnum):
    """Lifecycle states for run-level integration candidates (Spec §10.5)."""

    BUILDING = "BUILDING"
    READY = "READY"
    STALE = "STALE"
    CONFLICT = "CONFLICT"
    ACCEPTED = "ACCEPTED"
    APPLIED = "APPLIED"
    REJECTED = "REJECTED"


class FindingSeverity(StrEnum):
    """Severity levels for independent reviewer findings (Spec §15.4)."""

    CRITICAL = "CRITICAL"
    HIGH = "HIGH"
    MEDIUM = "MEDIUM"
    LOW = "LOW"
    INFO = "INFO"


class IntegrationStrategy(StrEnum):
    """Git candidate integration strategy (Spec §10.5)."""

    CHERRY_PICK = "cherry_pick"
    MERGE_NO_FF = "merge_no_ff"


class UnallocatedUsageState(StrEnum):
    """Lifecycle states for unallocated token usage gap records (Spec §16.5)."""

    UNALLOCATED = "UNALLOCATED"
    RECONCILED = "RECONCILED"
    WRITTEN_OFF = "WRITTEN_OFF"


class TemplateCategory(StrEnum):
    """Built-in workflow template categories (Spec §8.3)."""

    FEATURE = "feature"
    BUG_FIX = "bug_fix"
    CODE_REVIEW = "code_review"
    REFACTOR = "refactor"
    RESEARCH = "research"


class PlanRevisionSource(StrEnum):
    """Origin of a persisted workflow plan revision (Spec §8.2)."""

    PLANNER = "planner"
    USER = "user"
    REPLAN = "replan"
    TEMPLATE = "template"


class ReplanTriggerType(StrEnum):
    """Event/condition triggers that can initiate a replan proposal (Spec §8.4)."""

    BLOCKER = "blocker"
    CONTRACT_CHANGED = "contract_changed"
    REPEATED_GATE_FAILURE = "repeated_gate_failure"
    INTEGRATION_CONFLICT = "integration_conflict"
    GOAL_REVISION = "goal_revision"
    USER_REQUEST = "user_request"


class ReplanChangeKind(StrEnum):
    """Classification of whether a replan only reorders or alters scope/gates (Spec §8.4)."""

    REORDER_ONLY = "reorder_only"
    SCOPE_OR_GATE_CHANGE = "scope_or_gate_change"


class ReplanProposalStatus(StrEnum):
    """Approval lifecycle states for a replan proposal (Spec §8.4)."""

    PENDING = "PENDING"
    APPROVED = "APPROVED"
    AUTO_APPLIED = "AUTO_APPLIED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"


class IntegrationSnapshotState(StrEnum):
    """Lifecycle states for intermediate condition='code' integration snapshots (Spec §10.4)."""

    BUILDING = "BUILDING"
    READY = "READY"
    FAILED = "FAILED"
    CONFLICT = "CONFLICT"
    STALE = "STALE"


class MessageType(StrEnum):
    """Supported Phase 3 inter-agent and human message types (Spec §11.3)."""

    BLOCKER = "BLOCKER"
    QUESTION = "QUESTION"
    ANSWER = "ANSWER"
    CONTRACT_CHANGED = "CONTRACT_CHANGED"


class MessageDeliveryState(StrEnum):
    """Delivery states for durable message bus records (Spec §11.3)."""

    PENDING = "PENDING"
    SENT = "SENT"
    ACKNOWLEDGED = "ACKNOWLEDGED"
    EXPIRED = "EXPIRED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


class MessageTrustLevel(StrEnum):
    """Provenance trust level for message bus payloads (Spec §11.1, §11.3)."""

    UNTRUSTED_AGENT = "untrusted_agent"
    USER = "user"
    SYSTEM = "system"


class TurnKind(StrEnum):
    """Execution role classification for persisted runtime turns."""

    MANAGED = "managed"
    SUPERVISOR = "supervisor"
    PLANNER = "planner"
    REVIEWER = "reviewer"
    NATIVE_CHILD = "native_child"


class DetectorKey(StrEnum):
    """Deterministic and semantic detector identifiers (Spec §13.2)."""

    REPEATED_FAILURE = "repeated_failure"
    NO_PROGRESS = "no_progress"
    COMMAND_OVERTIME = "command_overtime"
    SCOPE_VIOLATION = "scope_violation"
    FILE_OVERLAP = "file_overlap"
    REPEATED_GATE_FAILURE = "repeated_gate_failure"
    RESOURCE_PRESSURE = "resource_pressure"
    BUDGET_NEAR_LIMIT = "budget_near_limit"
    APPROVAL_BACKLOG = "approval_backlog"
    RUNTIME_DISCONNECTED = "runtime_disconnected"
    UNEXPECTED_CHANGE = "unexpected_change"
    TASK_DRIFT = "task_drift"


class AlertSeverity(StrEnum):
    """Alert and OS notification severity levels (Spec §13.3)."""

    INFO = "INFO"
    WARNING = "WARNING"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class AlertState(StrEnum):
    """Alert lifecycle states (Spec §13.3)."""

    OPEN = "OPEN"
    ACKNOWLEDGED = "ACKNOWLEDGED"
    RESOLVED = "RESOLVED"
    DISMISSED = "DISMISSED"


class SupervisorRecommendationType(StrEnum):
    """Allowlisted semantic supervisor recommendation types (Spec §13.4, AC-24)."""

    NO_ACTION = "NO_ACTION"
    NOTIFY = "NOTIFY"
    PROPOSE_STEER = "PROPOSE_STEER"
    PROPOSE_INTERRUPT = "PROPOSE_INTERRUPT"
    PROPOSE_RETRY = "PROPOSE_RETRY"
    PROPOSE_HANDOFF = "PROPOSE_HANDOFF"
    PROPOSE_REPLAN = "PROPOSE_REPLAN"
    PROPOSE_GATE = "PROPOSE_GATE"
    REQUEST_HUMAN_INPUT = "REQUEST_HUMAN_INPUT"


class RecommendationStatus(StrEnum):
    """Approval lifecycle states for supervisor recommendations (Spec §13.4)."""

    PENDING = "PENDING"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"
    STALE = "STALE"
    EXPIRED = "EXPIRED"
    FAILED = "FAILED"


class UsageScopeKind(StrEnum):
    """Parent/child token accounting attribution scope (Spec §16.5 step 8, AC-53)."""

    SELF_ONLY = "self_only"
    INCLUDES_DESCENDANTS = "includes_descendants"
    UNKNOWN_OVERLAP = "unknown_overlap"


class SessionCompleteness(StrEnum):
    """Data completeness classification for threads and external sessions (Spec §5.7, AC-33)."""

    COMPLETE = "complete"
    PARTIAL = "partial"
    UNRELIABLE = "unreliable"
    UNKNOWN = "unknown"


class ExternalSessionOrigin(StrEnum):
    """Provenance origin for read-only external Codex sessions (Spec §5.7, AC-33)."""

    IMPORTED = "IMPORTED"
    OBSERVED = "OBSERVED"


class ParentRelationSource(StrEnum):
    """Signal source that established a parent-child thread link (Spec §6.5)."""

    SUB_AGENT_ACTIVITY = "subAgentActivity"
    COLLAB_AGENT_TOOL_CALL = "collabAgentToolCall"
    THREAD_SPAWN = "thread_spawn"
    MANUAL = "manual"
