"""Phase 3 immutable handoff bundle and remaining budget schemas (Spec §11.4, AC-40)."""

from typing import Literal

from pydantic import Field

from diacheirisi.schemas._base import StrictCamelModel, TokenCount, UtcDatetime
from diacheirisi.schemas.domain import TaskInputRef
from diacheirisi.schemas.workflow import CandidateDiffSummary


class RemainingBudgetSnapshot(StrictCamelModel):
    """Remaining task budget transferred across an explicit attempt handoff."""

    attempts_remaining: int = Field(ge=0)
    turns_remaining: int = Field(ge=0)
    wall_time_remaining_seconds: int = Field(ge=0)
    tokens_remaining: TokenCount | None = None


class HandoffBundlePayload(StrictCamelModel):
    """Immutable context bundle handed off between task attempts/agents (Spec §11.4)."""

    task_id: str
    task_revision: int = Field(ge=1)
    objective: str
    base_sha: str
    candidate_sha: str | None = None
    accepted_artifact_refs: tuple[TaskInputRef, ...] = ()
    diff_summary: CandidateDiffSummary = Field(default_factory=CandidateDiffSummary)
    gate_evidence_refs: tuple[str, ...] = ()
    latest_error: str | None = None
    approved_decisions: tuple[str, ...] = ()
    open_blockers: tuple[str, ...] = ()
    remaining_budget: RemainingBudgetSnapshot
    open_questions: tuple[str, ...] = ()
    handoff_notes: str = ""
    inherit_approval_grants: Literal[False] = False
    invalidate_prior_steers: Literal[True] = True
    created_at: UtcDatetime


class HandoffBundleView(StrictCamelModel):
    """Persisted handoff bundle envelope linking source and target attempts/agents."""

    id: str
    run_id: str
    task_id: str
    task_revision: int = Field(ge=1)
    from_attempt_id: str
    to_attempt_id: str | None = None
    from_agent_id: str
    to_agent_id: str | None = None
    bundle: HandoffBundlePayload
    bundle_hash: str
    artifact_id: str | None = None
    created_by: str
    reason: str
    created_at: UtcDatetime
