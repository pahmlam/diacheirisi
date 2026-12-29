"""Pure retention policy windows, cutoff timestamps, and artifact classification (Spec §17.4)."""

import re
from dataclasses import dataclass
from typing import Literal

from diacheirisi.schemas.config import StorageConfig

_MS_PER_DAY = 86_400_000
_DIAGNOSTIC_ARTIFACT_TYPES: frozenset[str] = frozenset(
    {
        "raw_diagnostics",
        "invalid_result_contract",
        "independent_review_invalid",
    }
)
_EVENT_ARTIFACT_TYPES: frozenset[str] = frozenset(
    {
        "item_output",
        "prompt_preview",
    }
)
_ARTIFACT_SOFT_REF_RE = re.compile(r"art_[0-9A-HJKMNP-TV-Z]{26}")

type ArtifactRetentionCategory = Literal["diagnostics", "event", "audit"]


@dataclass(frozen=True, slots=True)
class RetentionPolicy:
    """Retention window lengths in days for diagnostics, events/items, and audit/evidence."""

    diagnostics_days: int = 7
    event_days: int = 30
    audit_days: int = 90

    def __post_init__(self) -> None:
        """Validate that all retention windows are positive integer day counts."""
        if self.diagnostics_days < 1 or self.event_days < 1 or self.audit_days < 1:
            raise ValueError("Retention day windows must all be >= 1")

    @classmethod
    def from_storage_config(cls, config: StorageConfig) -> RetentionPolicy:
        """Build a RetentionPolicy from StorageConfig retention settings."""
        return cls(
            diagnostics_days=config.diagnostics_retention_days,
            event_days=config.event_retention_days,
            audit_days=config.audit_retention_days,
        )


@dataclass(frozen=True, slots=True)
class RetentionCutoffs:
    """UTC epoch-millisecond cutoff watermarks for pruning expired records."""

    now_ms: int
    diagnostics_before_ms: int
    events_before_ms: int
    audit_before_ms: int


@dataclass(frozen=True, slots=True)
class RetentionSummary:
    """Summary of an executed or dry-run retention prune pass (AC-36)."""

    export_path: str | None
    export_sha256: str | None
    pruned_events: int
    pruned_items: int
    pruned_diagnostics: int
    pruned_audit_entries: int
    pruned_artifacts: int
    preserved_active_count: int
    min_retained_seq: int | None = None
    dry_run: bool = False


def compute_retention_cutoffs(now_ms: int, policy: RetentionPolicy) -> RetentionCutoffs:
    """Compute UTC epoch-millisecond cutoffs from now_ms and policy day windows."""
    if now_ms < 0:
        raise ValueError("now_ms must be non-negative")
    return RetentionCutoffs(
        now_ms=now_ms,
        diagnostics_before_ms=now_ms - policy.diagnostics_days * _MS_PER_DAY,
        events_before_ms=now_ms - policy.event_days * _MS_PER_DAY,
        audit_before_ms=now_ms - policy.audit_days * _MS_PER_DAY,
    )


def classify_artifact_retention(artifact_type: str) -> ArtifactRetentionCategory:
    """Map an artifact type string to its retention category (diagnostics, event, or audit)."""
    if artifact_type in _DIAGNOSTIC_ARTIFACT_TYPES or "diagnostic" in artifact_type:
        return "diagnostics"
    if artifact_type in _EVENT_ARTIFACT_TYPES:
        return "event"
    return "audit"


def extract_artifact_ids(raw_text: str) -> frozenset[str]:
    """Extract all `art_<ULID>` soft references embedded in a JSON or text payload."""
    if "art_" not in raw_text:
        return frozenset()
    return frozenset(_ARTIFACT_SOFT_REF_RE.findall(raw_text))
