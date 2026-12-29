"""Strict schemas for deterministic alerts, risk score, supervisor proposals, and notifications."""

from typing import Literal

from pydantic import Field

from diacheirisi.schemas._base import StrictCamelModel, UtcDatetime
from diacheirisi.schemas.enums import (
    AlertSeverity,
    AlertState,
    DetectorKey,
    RecommendationStatus,
    SupervisorRecommendationType,
)

__all__ = [
    "AlertView",
    "OsNotificationView",
    "RecommendationView",
    "RiskContributionView",
    "RiskScoreView",
    "SupervisorProposalSchema",
    "SupervisorRecommendationDetail",
]


class SupervisorRecommendationDetail(StrictCamelModel):
    """Structured recommendation action proposed by the semantic Codex Supervisor (Spec §13.4)."""

    type: SupervisorRecommendationType
    target_attempt_id: str | None = None
    expected_turn_id: str | None = None
    task_id: str | None = None
    instruction: str | None = Field(default=None, max_length=2000)
    reason: str = Field(min_length=1, max_length=1000)


class SupervisorProposalSchema(StrictCamelModel):
    """Strict outputSchema payload returned by the read-only Codex Supervisor (Spec §13.4)."""

    anomaly_id: str
    assessment: str = Field(min_length=1, max_length=2000)
    confidence: Literal["high", "medium", "low"]
    evidence_refs: tuple[str, ...] = ()
    recommendation: SupervisorRecommendationDetail
    alternatives: tuple[str, ...] = ()
    uncertainties: tuple[str, ...] = ()


class AlertView(StrictCamelModel):
    """Serialized deterministic or semantic alert record with evidence and version."""

    id: str
    fingerprint: str
    detector_key: DetectorKey
    detector_version: str
    project_id: str | None = None
    run_id: str | None = None
    task_id: str | None = None
    attempt_id: str | None = None
    target_ref: str
    severity: AlertSeverity
    state: AlertState
    confidence: Literal["high", "medium", "low"]
    occurrence_count: int = Field(default=1, ge=1)
    reopened_count: int = Field(default=0, ge=0)
    title: str
    summary: str
    evidence_refs: tuple[str, ...] = ()
    metrics: dict[str, object] = Field(default_factory=dict)
    auto_paused_admission: bool = False
    acknowledged_by: str | None = None
    acknowledged_at: UtcDatetime | None = None
    resolved_by: str | None = None
    resolved_at: UtcDatetime | None = None
    resolution_reason: str | None = None
    first_seen_at: UtcDatetime
    last_seen_at: UtcDatetime
    version: int = Field(default=1, ge=1)


class RiskContributionView(StrictCamelModel):
    """Single deduplicated root-cause contribution inside the heuristic risk score."""

    root_cause_group: str
    target_ref: str
    detector_key: DetectorKey
    severity: AlertSeverity
    weight: int = Field(ge=0, le=100)
    alert_id: str | None = None


class RiskScoreView(StrictCamelModel):
    """Deduplicated 0-100 risk score report with unknown-coverage disclosures (Spec §13.3)."""

    score: int | None = Field(default=None, ge=0, le=100)
    rule_version: Literal["risk-v1"] = "risk-v1"
    breakdown: tuple[RiskContributionView, ...] = ()
    unknown_coverage: bool = False
    unknown_coverage_reasons: tuple[str, ...] = ()


class RecommendationView(StrictCamelModel):
    """Persisted Supervisor recommendation with target generation binding and decision audit."""

    id: str
    alert_id: str
    run_id: str | None = None
    task_id: str | None = None
    target_attempt_id: str | None = None
    target_turn_id: str | None = None
    target_generation: int = Field(default=0, ge=0)
    target_task_version: int | None = None
    supervisor_thread_id: str | None = None
    supervisor_attempt_id: str | None = None
    recommendation_type: SupervisorRecommendationType
    assessment: str
    confidence: Literal["high", "medium", "low"]
    evidence_refs: tuple[str, ...] = ()
    payload: SupervisorRecommendationDetail
    alternatives: tuple[str, ...] = ()
    uncertainties: tuple[str, ...] = ()
    status: RecommendationStatus
    decision_ref: str | None = None
    decided_by: str | None = None
    decided_at: UtcDatetime | None = None
    decision_reason: str | None = None
    created_at: UtcDatetime
    updated_at: UtcDatetime


class OsNotificationView(StrictCamelModel):
    """Audited local OS notification dispatch and suppression entry (§20.4)."""

    id: str
    fingerprint: str
    severity: AlertSeverity
    title: str
    body_redacted: str
    target_ref: str | None = None
    dispatched_os: bool = False
    suppressed_reason: str | None = None
    acknowledged_at: UtcDatetime | None = None
    created_at: UtcDatetime
