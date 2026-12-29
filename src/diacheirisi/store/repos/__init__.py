"""Typed SQLite repository classes for domain, runtime, usage, and session persistence."""

from diacheirisi.store.repos.alerts import AlertRepository
from diacheirisi.store.repos.approvals import ApprovalRepository, PolicyVersionRecord
from diacheirisi.store.repos.budgets import BudgetLedgerRecord, BudgetRepository
from diacheirisi.store.repos.events import EventRepository
from diacheirisi.store.repos.external_sessions import (
    ExternalSessionRecord,
    ExternalSessionRepository,
    ObservedLogCursorRecord,
    decode_external_session_turns,
)
from diacheirisi.store.repos.gates import GateDefinitionRecord, GateRepository, GateRunRecord
from diacheirisi.store.repos.handoffs import HandoffBundleRecord, HandoffRepository
from diacheirisi.store.repos.integration import (
    IntegrationCandidateRecord,
    IntegrationRepository,
)
from diacheirisi.store.repos.leases import LeaseRecord, LeaseRepository, PathReservationRecord
from diacheirisi.store.repos.messages import MessageRecord, MessageRepository
from diacheirisi.store.repos.plans import (
    PlanRepository,
    PlanRevisionRecord,
    ReplanProposalRecord,
)
from diacheirisi.store.repos.projects import GoalRecord, ProjectRepository, WorkflowRunRecord
from diacheirisi.store.repos.runtime import (
    ConnectionRecord,
    ItemRecord,
    RuntimeHostRecord,
    RuntimeRepository,
    ThreadBindingRecord,
    ThreadRecord,
    TurnRecord,
)
from diacheirisi.store.repos.sessions import SessionRecord, SessionRepository, hash_session_token
from diacheirisi.store.repos.settings import (
    EmergencyStopState,
    GlobalSettingsSnapshot,
    SettingsRepository,
)
from diacheirisi.store.repos.snapshots import IntegrationSnapshotRecord, SnapshotRepository
from diacheirisi.store.repos.tasks import (
    AgentProfileRecord,
    AgentRecord,
    AttemptRecord,
    TaskRecord,
    TaskRepository,
    WorkspaceRecord,
)
from diacheirisi.store.repos.templates import TemplateRepository, WorkflowTemplateRecord
from diacheirisi.store.repos.usage import (
    AnalyticsUsageRecord,
    PromptUsageHistoryItem,
    PromptUsageHistoryPage,
    UsageRepository,
    UsageRevisionRecord,
    UsageSampleRecord,
    UsageUnallocatedRecord,
)
from diacheirisi.store.repos.workflows import (
    ArtifactDependencyRecord,
    TaskDependencyInput,
    TaskDependencyRecord,
    WorkflowDefinitionRecord,
    WorkflowRepository,
)

__all__ = [
    "AgentProfileRecord",
    "AgentRecord",
    "AlertRepository",
    "AnalyticsUsageRecord",
    "ApprovalRepository",
    "ArtifactDependencyRecord",
    "AttemptRecord",
    "BudgetLedgerRecord",
    "BudgetRepository",
    "ConnectionRecord",
    "EmergencyStopState",
    "EventRepository",
    "ExternalSessionRecord",
    "ExternalSessionRepository",
    "GateDefinitionRecord",
    "GateRepository",
    "GateRunRecord",
    "GlobalSettingsSnapshot",
    "GoalRecord",
    "HandoffBundleRecord",
    "HandoffRepository",
    "IntegrationCandidateRecord",
    "IntegrationRepository",
    "IntegrationSnapshotRecord",
    "ItemRecord",
    "LeaseRecord",
    "LeaseRepository",
    "MessageRecord",
    "MessageRepository",
    "ObservedLogCursorRecord",
    "PathReservationRecord",
    "PlanRepository",
    "PlanRevisionRecord",
    "PolicyVersionRecord",
    "ProjectRepository",
    "PromptUsageHistoryItem",
    "PromptUsageHistoryPage",
    "ReplanProposalRecord",
    "RuntimeHostRecord",
    "RuntimeRepository",
    "SessionRecord",
    "SessionRepository",
    "SettingsRepository",
    "SnapshotRepository",
    "TaskDependencyInput",
    "TaskDependencyRecord",
    "TaskRecord",
    "TaskRepository",
    "TemplateRepository",
    "ThreadBindingRecord",
    "ThreadRecord",
    "TurnRecord",
    "UsageRepository",
    "UsageRevisionRecord",
    "UsageSampleRecord",
    "UsageUnallocatedRecord",
    "WorkflowDefinitionRecord",
    "WorkflowRepository",
    "WorkflowRunRecord",
    "WorkflowTemplateRecord",
    "WorkspaceRecord",
    "decode_external_session_turns",
    "hash_session_token",
]
