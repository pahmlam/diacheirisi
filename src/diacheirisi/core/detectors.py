"""Pure deterministic detector catalog, command fingerprinting, alerts, and risk score."""

import hashlib
import re
from collections.abc import Sequence
from typing import Literal, assert_never

from diacheirisi.core._detector_models import (
    ActiveTurnProgressFact,
    BudgetStatusFact,
    CommandFailureFact,
    DetectorFacts,
    DetectorFinding,
    FileOverlapFact,
    GateFailureFact,
    PendingApprovalFact,
    ScopeViolationFact,
    UnexpectedChangeFact,
)
from diacheirisi.core._state_tables import ALERT_TRANSITIONS
from diacheirisi.core.redaction import redact_text
from diacheirisi.schemas.config import MonitoringConfig
from diacheirisi.schemas.enums import AlertSeverity, AlertState, DetectorKey
from diacheirisi.schemas.errors import StateConflictError
from diacheirisi.schemas.supervisor import AlertView, RiskContributionView, RiskScoreView

__all__ = [
    "DETECTOR_VERSION",
    "RISK_RULE_VERSION",
    "ActiveTurnProgressFact",
    "BudgetStatusFact",
    "CommandFailureFact",
    "DetectorFacts",
    "DetectorFinding",
    "FileOverlapFact",
    "GateFailureFact",
    "PendingApprovalFact",
    "ScopeViolationFact",
    "UnexpectedChangeFact",
    "compute_risk_score",
    "evaluate_detectors",
    "fingerprint_command",
    "normalize_command_for_fingerprint",
    "transition_alert",
]

DETECTOR_VERSION = "detectors-v1"
RISK_RULE_VERSION: Literal["risk-v1"] = "risk-v1"

_UUID_RE = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)
_ISO_TS_RE = re.compile(
    r"\b\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?\b"
)
_VOLATILE_PATH_RE = re.compile(r"(?:/tmp/[^\s\"']+|worktrees/ws_[^\s\"']+)")
_HEX_HASH_RE = re.compile(r"\b[0-9a-fA-F]{7,64}\b")
_PORT_OR_PID_RE = re.compile(r"(?:(?<!\S)--port=\d+\b|\bpid=\d+\b)")
_SPACE_RE = re.compile(r"\s+")


def normalize_command_for_fingerprint(command: str) -> str:
    """Redact secrets and normalize volatile UUIDs, timestamps, tmp paths, and hashes."""
    text = redact_text(command)
    text = _UUID_RE.sub("<UUID>", text)
    text = _ISO_TS_RE.sub("<TS>", text)
    text = _VOLATILE_PATH_RE.sub("<PATH>", text)
    text = _PORT_OR_PID_RE.sub("<NUM>", text)
    text = _HEX_HASH_RE.sub("<HEX>", text)
    return _SPACE_RE.sub(" ", text).strip()


def fingerprint_command(
    command: str,
    *,
    error_signature: str = "",
    detector_key: str = DetectorKey.REPEATED_FAILURE.value,
    target_ref: str = "",
) -> str:
    """Compute a deterministic redacted SHA-256 fingerprint for a command and error signature."""
    normalized_cmd = normalize_command_for_fingerprint(command)
    redacted_err = redact_text(error_signature).strip()
    payload = f"{detector_key}:{target_ref}:{normalized_cmd}:{redacted_err}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:24]


def _make_fingerprint(detector_key: DetectorKey, target_ref: str, detail: str) -> str:
    """Build a short deterministic fingerprint for non-command detector alerts."""
    payload = f"{detector_key.value}:{target_ref}:{redact_text(detail)}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:24]


def _finding(
    *,
    fingerprint: str,
    key: DetectorKey,
    severity: AlertSeverity,
    confidence: Literal["high", "medium", "low"],
    target_ref: str,
    title: str,
    summary: str,
    project_id: str | None = None,
    run_id: str | None = None,
    task_id: str | None = None,
    attempt_id: str | None = None,
    evidence_refs: tuple[str, ...] = (),
    metrics: dict[str, object] | None = None,
) -> DetectorFinding:
    """Construct a DetectorFinding with consistent detector version and optional metadata."""
    return DetectorFinding(
        fingerprint=fingerprint,
        detector_key=key,
        detector_version=DETECTOR_VERSION,
        severity=severity,
        confidence=confidence,
        target_ref=target_ref,
        project_id=project_id,
        run_id=run_id,
        task_id=task_id,
        attempt_id=attempt_id,
        title=title,
        summary=summary,
        evidence_refs=evidence_refs,
        metrics=metrics or {},
    )


def _detect_repeated_failures(
    facts: DetectorFacts, monitoring: MonitoringConfig
) -> list[DetectorFinding]:
    """Detect repeated identical command+error failures within the configured time window."""
    window_start = facts.now_ms - monitoring.repeated_failure_window_seconds * 1000
    grouped: dict[str, list[CommandFailureFact]] = {}
    for item in facts.command_failures:
        if item.occurred_at_ms < window_start:
            continue
        fp = fingerprint_command(
            item.command,
            error_signature=item.error_signature,
            detector_key=DetectorKey.REPEATED_FAILURE.value,
            target_ref=item.target_ref,
        )
        grouped.setdefault(fp, []).append(item)

    findings: list[DetectorFinding] = []
    for fp, items in grouped.items():
        if len(items) < monitoring.repeated_failure_count:
            continue
        if len({i.candidate_sha for i in items if i.candidate_sha is not None}) > 1:
            continue
        latest = max(items, key=lambda i: i.occurred_at_ms)
        norm_cmd = normalize_command_for_fingerprint(latest.command)
        findings.append(
            _finding(
                fingerprint=fp,
                key=DetectorKey.REPEATED_FAILURE,
                severity=AlertSeverity.WARNING,
                confidence="high",
                target_ref=latest.target_ref,
                project_id=latest.project_id,
                run_id=latest.run_id,
                task_id=latest.task_id,
                attempt_id=latest.attempt_id,
                title="Repeated command failure",
                summary=f"Command '{norm_cmd}' failed {len(items)} times without progress.",
                evidence_refs=tuple(dict.fromkeys(r for i in items for r in i.evidence_refs)),
                metrics={"failureCount": len(items), "normalizedCommand": norm_cmd},
            )
        )
    return findings


def _detect_turn_timing(
    facts: DetectorFacts, monitoring: MonitoringConfig
) -> list[DetectorFinding]:
    """Detect no-progress stalls (advisory only) and long-running command overtime."""
    findings: list[DetectorFinding] = []
    stall_ms = monitoring.suspected_stall_seconds * 1000
    overtime_ms = monitoring.command_overtime_seconds * 1000

    for turn in facts.active_turns:
        if turn.active_command_started_at_ms is not None:
            cmd_elapsed = facts.now_ms - turn.active_command_started_at_ms
            if cmd_elapsed >= overtime_ms:
                label = redact_text(turn.active_command_label or "command")
                findings.append(
                    _finding(
                        fingerprint=_make_fingerprint(
                            DetectorKey.COMMAND_OVERTIME, turn.attempt_id, turn.turn_id
                        ),
                        key=DetectorKey.COMMAND_OVERTIME,
                        severity=AlertSeverity.WARNING,
                        confidence="high",
                        target_ref=turn.attempt_id,
                        project_id=turn.project_id,
                        run_id=turn.run_id,
                        task_id=turn.task_id,
                        attempt_id=turn.attempt_id,
                        title="Command execution overtime",
                        summary=(
                            f"Active command '{label}' exceeded "
                            f"{monitoring.command_overtime_seconds}s; interrupt suggested."
                        ),
                        evidence_refs=turn.evidence_refs,
                        metrics={"elapsedMs": cmd_elapsed, "autoKill": False},
                    )
                )
            # AC-23: active command before overtime does not trigger suspected-stall no_progress.
            continue

        if turn.is_waiting_approval or turn.is_waiting_input or not facts.runtime_healthy:
            continue
        idle_ms = facts.now_ms - turn.last_progress_at_ms
        if idle_ms >= stall_ms:
            findings.append(
                _finding(
                    fingerprint=_make_fingerprint(
                        DetectorKey.NO_PROGRESS, turn.attempt_id, turn.turn_id
                    ),
                    key=DetectorKey.NO_PROGRESS,
                    severity=AlertSeverity.WARNING,
                    confidence="low",
                    target_ref=turn.attempt_id,
                    project_id=turn.project_id,
                    run_id=turn.run_id,
                    task_id=turn.task_id,
                    attempt_id=turn.attempt_id,
                    title="Suspected stall (no progress)",
                    summary=f"No progress events for {idle_ms // 1000}s; advisory only.",
                    evidence_refs=turn.evidence_refs,
                    metrics={
                        "idleMs": idle_ms,
                        "suspectedStallNoAutoKill": True,
                        "autoKill": False,
                    },
                )
            )
    return findings


def _detect_scope_and_gates(
    facts: DetectorFacts, monitoring: MonitoringConfig
) -> list[DetectorFinding]:
    """Detect scope violations, file overlaps, and repeated gate failures."""
    findings: list[DetectorFinding] = []
    for item in facts.scope_violations:
        sev = AlertSeverity.CRITICAL if item.is_denied_path else AlertSeverity.HIGH
        findings.append(
            _finding(
                fingerprint=_make_fingerprint(
                    DetectorKey.SCOPE_VIOLATION, item.target_ref, item.path
                ),
                key=DetectorKey.SCOPE_VIOLATION,
                severity=sev,
                confidence="high",
                target_ref=item.target_ref,
                project_id=item.project_id,
                run_id=item.run_id,
                task_id=item.task_id,
                attempt_id=item.attempt_id,
                title="Scope violation detected",
                summary=f"Modified path '{redact_text(item.path)}' violates task scope.",
                evidence_refs=item.evidence_refs,
                metrics={"deniedPath": item.is_denied_path},
            )
        )

    for overlap in facts.file_overlaps:
        paths_key = ",".join(sorted(overlap.overlapping_paths))
        findings.append(
            _finding(
                fingerprint=_make_fingerprint(
                    DetectorKey.FILE_OVERLAP, overlap.target_ref, paths_key
                ),
                key=DetectorKey.FILE_OVERLAP,
                severity=AlertSeverity.HIGH,
                confidence="high",
                target_ref=overlap.target_ref,
                project_id=overlap.project_id,
                run_id=overlap.run_id,
                task_id=overlap.task_id,
                attempt_id=overlap.attempt_id,
                title="File reservation overlap",
                summary=f"Overlapping write paths detected: {paths_key}.",
                evidence_refs=overlap.evidence_refs,
                metrics={"overlappingPaths": list(overlap.overlapping_paths)},
            )
        )

    gate_groups: dict[tuple[str, str], list[GateFailureFact]] = {}
    for gate in facts.gate_failures:
        gate_groups.setdefault((gate.target_ref, gate.gate_id), []).append(gate)
    for (target_ref, gate_id), entries in gate_groups.items():
        distinct_shas = {entry.candidate_sha for entry in entries}
        if len(distinct_shas) < monitoring.repeated_gate_failure_count:
            continue
        latest = entries[-1]
        findings.append(
            _finding(
                fingerprint=_make_fingerprint(
                    DetectorKey.REPEATED_GATE_FAILURE, target_ref, gate_id
                ),
                key=DetectorKey.REPEATED_GATE_FAILURE,
                severity=AlertSeverity.WARNING,
                confidence="high",
                target_ref=target_ref,
                project_id=latest.project_id,
                run_id=latest.run_id,
                task_id=latest.task_id,
                attempt_id=latest.attempt_id,
                title="Repeated gate failure",
                summary=f"Gate '{gate_id}' failed across {len(distinct_shas)} candidates.",
                evidence_refs=tuple(dict.fromkeys(r for e in entries for r in e.evidence_refs)),
                metrics={"gateId": gate_id, "distinctCandidates": len(distinct_shas)},
            )
        )
    return findings


def _detect_resources_budgets_and_runtime(
    facts: DetectorFacts, monitoring: MonitoringConfig
) -> list[DetectorFinding]:
    """Detect resource pressure, budget limits, approval backlog, disconnects, and changes."""
    findings: list[DetectorFinding] = []
    disk_low = (
        facts.free_disk_bytes is not None and facts.free_disk_bytes < monitoring.min_free_disk_bytes
    )
    if disk_low or facts.resource_pressure_high:
        detail = facts.resource_pressure_reason or "free_disk_below_minimum"
        findings.append(
            _finding(
                fingerprint=_make_fingerprint(DetectorKey.RESOURCE_PRESSURE, "host", detail),
                key=DetectorKey.RESOURCE_PRESSURE,
                severity=AlertSeverity.CRITICAL,
                confidence="high",
                target_ref="host",
                title="Host resource pressure critical",
                summary=f"Resource threshold breached ({detail}); pausing admission.",
                metrics={
                    "freeDiskBytes": facts.free_disk_bytes,
                    "minFreeDiskBytes": monitoring.min_free_disk_bytes,
                },
            )
        )

    for budget in facts.budgets:
        if budget.soft_limit is None or budget.soft_limit <= 0:
            continue
        used = budget.consumed_tokens + budget.unknown_tokens
        if used >= budget.soft_limit:
            sev = AlertSeverity.HIGH
            summary = f"Token usage ({used}) reached soft limit ({budget.soft_limit})."
        elif used * 100 >= budget.soft_limit * budget.warn_percent:
            sev = AlertSeverity.WARNING
            summary = f"Token usage ({used}) reached {budget.warn_percent}% of soft limit."
        else:
            continue
        findings.append(
            _finding(
                fingerprint=_make_fingerprint(
                    DetectorKey.BUDGET_NEAR_LIMIT, budget.target_ref, sev.value
                ),
                key=DetectorKey.BUDGET_NEAR_LIMIT,
                severity=sev,
                confidence="high",
                target_ref=budget.target_ref,
                project_id=budget.project_id,
                run_id=budget.run_id,
                task_id=budget.task_id,
                attempt_id=budget.attempt_id,
                title="Token budget threshold reached",
                summary=summary,
                evidence_refs=budget.evidence_refs,
                metrics={"effectiveUsed": used, "softLimit": budget.soft_limit},
            )
        )

    backlog_ms = monitoring.approval_backlog_seconds * 1000
    run_counts: dict[str, int] = {}
    for apr in facts.pending_approvals:
        if apr.run_id is not None:
            run_counts[apr.run_id] = run_counts.get(apr.run_id, 0) + 1
        age_ms = facts.now_ms - apr.created_at_ms
        if age_ms >= backlog_ms:
            sev = AlertSeverity.HIGH if age_ms >= 2 * backlog_ms else AlertSeverity.WARNING
            findings.append(
                _finding(
                    fingerprint=_make_fingerprint(
                        DetectorKey.APPROVAL_BACKLOG, apr.target_ref, apr.approval_id
                    ),
                    key=DetectorKey.APPROVAL_BACKLOG,
                    severity=sev,
                    confidence="high",
                    target_ref=apr.target_ref,
                    project_id=apr.project_id,
                    run_id=apr.run_id,
                    task_id=apr.task_id,
                    attempt_id=apr.attempt_id,
                    title="Approval request backlog",
                    summary=f"Approval '{apr.approval_id}' waiting for {age_ms // 1000}s.",
                    evidence_refs=apr.evidence_refs,
                    metrics={"ageMs": age_ms, "approvalId": apr.approval_id},
                )
            )
        elif (
            facts.max_pending_approvals_per_run is not None
            and apr.run_id is not None
            and run_counts[apr.run_id] > facts.max_pending_approvals_per_run
        ):
            findings.append(
                _finding(
                    fingerprint=_make_fingerprint(
                        DetectorKey.APPROVAL_BACKLOG, apr.run_id, "count_limit"
                    ),
                    key=DetectorKey.APPROVAL_BACKLOG,
                    severity=AlertSeverity.WARNING,
                    confidence="high",
                    target_ref=apr.run_id,
                    project_id=apr.project_id,
                    run_id=apr.run_id,
                    task_id=apr.task_id,
                    attempt_id=apr.attempt_id,
                    title="Pending approval count exceeded",
                    summary=f"Run '{apr.run_id}' has {run_counts[apr.run_id]} pending approvals.",
                    evidence_refs=apr.evidence_refs,
                    metrics={"pendingCount": run_counts[apr.run_id]},
                )
            )

    if not facts.runtime_healthy and (
        facts.has_active_attempts or facts.runtime_disconnected_reason is not None
    ):
        reason = redact_text(facts.runtime_disconnected_reason or "connection_lost")
        findings.append(
            _finding(
                fingerprint=_make_fingerprint(DetectorKey.RUNTIME_DISCONNECTED, "runtime", reason),
                key=DetectorKey.RUNTIME_DISCONNECTED,
                severity=AlertSeverity.CRITICAL,
                confidence="high",
                target_ref="runtime",
                title="Codex runtime disconnected",
                summary=f"Runtime unhealthy ({reason}); reconciliation required.",
                metrics={"reason": reason},
            )
        )

    for chg in facts.unexpected_changes:
        findings.append(
            _finding(
                fingerprint=_make_fingerprint(
                    DetectorKey.UNEXPECTED_CHANGE, chg.target_ref, chg.reason
                ),
                key=DetectorKey.UNEXPECTED_CHANGE,
                severity=AlertSeverity.CRITICAL,
                confidence="high",
                target_ref=chg.target_ref,
                project_id=chg.project_id,
                run_id=chg.run_id,
                task_id=chg.task_id,
                attempt_id=chg.attempt_id,
                title="Unexpected workspace or branch change",
                summary=redact_text(chg.reason),
                evidence_refs=chg.evidence_refs,
                metrics={"reason": redact_text(chg.reason)},
            )
        )
    return findings


def evaluate_detectors(
    facts: DetectorFacts,
    monitoring: MonitoringConfig | None = None,
) -> tuple[DetectorFinding, ...]:
    """Run all 11 deterministic detectors against facts and return deduplicated findings."""
    cfg = monitoring if monitoring is not None else MonitoringConfig()
    raw = [
        *_detect_repeated_failures(facts, cfg),
        *_detect_turn_timing(facts, cfg),
        *_detect_scope_and_gates(facts, cfg),
        *_detect_resources_budgets_and_runtime(facts, cfg),
    ]
    deduped = {finding.fingerprint: finding for finding in raw}
    return tuple(deduped.values())


def transition_alert(current: AlertState, target: AlertState) -> AlertState:
    """Validate and perform an alert lifecycle transition (Spec §13.3)."""
    match current:
        case AlertState.OPEN | AlertState.ACKNOWLEDGED | AlertState.RESOLVED | AlertState.DISMISSED:
            if target not in ALERT_TRANSITIONS[current]:
                raise StateConflictError(
                    f"Illegal alert transition from {current.value} to {target.value}",
                    details={
                        "entity": "alert",
                        "currentState": current.value,
                        "targetState": target.value,
                    },
                )
            return target
        case _ as unreachable:
            assert_never(unreachable)


def _severity_weight(severity: AlertSeverity) -> int:
    """Map an AlertSeverity to its risk-v1 numeric weight."""
    match severity:
        case AlertSeverity.INFO:
            return 5
        case AlertSeverity.WARNING:
            return 15
        case AlertSeverity.HIGH:
            return 30
        case AlertSeverity.CRITICAL:
            return 45
        case _ as unreachable:
            assert_never(unreachable)


def _root_cause_group(detector_key: DetectorKey) -> str:
    """Collapse related detectors into shared root-cause groups to avoid double-counting."""
    match detector_key:
        case DetectorKey.SCOPE_VIOLATION | DetectorKey.REPEATED_GATE_FAILURE:
            return "scope_and_gate"
        case DetectorKey.NO_PROGRESS | DetectorKey.COMMAND_OVERTIME | DetectorKey.REPEATED_FAILURE:
            return "execution_stall_or_failure"
        case DetectorKey.RESOURCE_PRESSURE | DetectorKey.RUNTIME_DISCONNECTED:
            return "runtime_and_resource"
        case (
            DetectorKey.FILE_OVERLAP
            | DetectorKey.BUDGET_NEAR_LIMIT
            | DetectorKey.APPROVAL_BACKLOG
            | DetectorKey.UNEXPECTED_CHANGE
            | DetectorKey.TASK_DRIFT
        ):
            return detector_key.value
        case _ as unreachable:
            assert_never(unreachable)


def compute_risk_score(
    alerts: Sequence[AlertView],
    *,
    runtime_connected: bool = True,
    has_unknown_usage: bool = False,
    missing_gate_evidence: bool = False,
    observed_unreliable: bool = False,
) -> RiskScoreView:
    """Compute deduplicated 0-100 risk score with unknown-coverage disclosures (Spec §13.3)."""
    grouped: dict[tuple[str, str], RiskContributionView] = {}
    for alert in alerts:
        if alert.state not in {AlertState.OPEN, AlertState.ACKNOWLEDGED}:
            continue
        group_name = _root_cause_group(alert.detector_key)
        weight = _severity_weight(alert.severity)
        key = (group_name, alert.target_ref)
        existing = grouped.get(key)
        if existing is None or weight > existing.weight:
            grouped[key] = RiskContributionView(
                root_cause_group=group_name,
                target_ref=alert.target_ref,
                detector_key=alert.detector_key,
                severity=alert.severity,
                weight=weight,
                alert_id=alert.id,
            )

    breakdown = tuple(grouped.values())
    reasons: list[str] = []
    if not runtime_connected:
        reasons.append("runtime_disconnected")
    if has_unknown_usage:
        reasons.append("unknown_token_usage")
    if missing_gate_evidence:
        reasons.append("missing_gate_evidence")
    if observed_unreliable:
        reasons.append("observed_session_unreliable")

    return RiskScoreView(
        score=min(100, sum(item.weight for item in breakdown)),
        rule_version=RISK_RULE_VERSION,
        breakdown=breakdown,
        unknown_coverage=bool(reasons),
        unknown_coverage_reasons=tuple(reasons),
    )
