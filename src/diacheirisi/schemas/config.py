"""Strict layered configuration schemas and project-override validation (Spec §22)."""

from typing import Literal, cast

from pydantic import Field, field_validator, model_validator
from pydantic import ValidationError as PydanticValidationError

from diacheirisi.schemas._base import StrictCamelModel, TokenCount
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    ExecutionTrust,
    RuntimeHostMode,
    ScopeEnforcement,
)
from diacheirisi.schemas.errors import PolicyDeniedError, ValidationError

_LOOPBACK_HOSTS: frozenset[str] = frozenset({"127.0.0.1", "::1", "localhost"})
_FORBIDDEN_PROJECT_OVERRIDE_SECTIONS: frozenset[str] = frozenset(
    {"schemaVersion", "schema_version", "server", "runtime", "storage"}
)
_APPROVAL_STRICTNESS: dict[ApprovalProfile, int] = {
    ApprovalProfile.STRICT: 3,
    ApprovalProfile.AUTONOMOUS_READONLY: 2,
    ApprovalProfile.BALANCED: 1,
}
_SCOPE_STRICTNESS: dict[ScopeEnforcement, int] = {
    ScopeEnforcement.RUNTIME_ENFORCED: 3,
    ScopeEnforcement.VERIFY_AND_GATE: 2,
    ScopeEnforcement.ADVISORY: 1,
}
_MULTI_AGENT_MODE_STRICTNESS: dict[Literal["external", "hybrid", "native"], int] = {
    "external": 3,
    "hybrid": 2,
    "native": 1,
}


class ServerConfig(StrictCamelModel):
    """Local HTTP server binding and session configuration."""

    host: str = "127.0.0.1"
    port: int = Field(default=8765, ge=1, le=65535)
    require_local_session: bool = True

    @field_validator("host")
    @classmethod
    def _validate_loopback_host(cls, value: str) -> str:
        """Reject non-loopback bind addresses to keep the control plane local-only."""
        if value not in _LOOPBACK_HOSTS:
            raise ValueError("server.host must be a loopback address (127.0.0.1, ::1, localhost)")
        return value


class RuntimeConfig(StrictCamelModel):
    """Codex App Server adapter and host process configuration."""

    adapter: Literal["codex-app-server"] = "codex-app-server"
    binary: str = Field(default="codex", min_length=1)
    host_mode: RuntimeHostMode = RuntimeHostMode.STDIO_CHILD
    experimental_capabilities: tuple[str, ...] = ()
    allow_observed_sessions: bool = False
    observed_logs_root: str | None = None


class SchedulerConfig(StrictCamelModel):
    """Scheduler concurrency caps and lease timing configuration."""

    max_active_managed_attempts: int = Field(default=3, ge=1, le=32)
    max_active_per_project: int = Field(default=2, ge=1, le=16)
    max_supervisor_attempts: int = Field(default=1, ge=0, le=4)
    max_replan_proposals_per_run: int = Field(default=3, ge=0)
    replan_cooldown_seconds: int = Field(default=30, ge=0)
    lease_ttl_seconds: int = Field(default=60, ge=10, le=3600)
    unknown_outcome_policy: Literal["reconcile-before-retry"] = "reconcile-before-retry"


class MultiAgentConfig(StrictCamelModel):
    """Multi-agent orchestration mode and native delegation defaults."""

    default_mode: Literal["external", "native", "hybrid"] = "external"
    native_delegation_default: bool = False
    max_native_concurrent_threads_per_session: int = Field(default=2, ge=1, le=8)
    max_native_depth: int = Field(default=1, ge=1, le=4)

    @model_validator(mode="after")
    def _validate_mode_coupling(self) -> MultiAgentConfig:
        """Reject enabling native delegation when defaultMode is strictly external."""
        if self.default_mode == "external" and self.native_delegation_default:
            raise ValueError(
                "multiAgent.defaultMode='external' requires nativeDelegationDefault=false"
            )
        return self


class WorkspaceConfig(StrictCamelModel):
    """Managed Git worktree and candidate integration defaults."""

    strategy: Literal["git-worktree"] = "git-worktree"
    root: str = Field(default="<DIACHEIRISI_DATA_DIR>/worktrees", min_length=1)
    branch_prefix: str = Field(default="diacheirisi/", min_length=1)
    snapshot_gates: tuple[str, ...] = ("scope", "build")
    require_explicit_target_apply: bool = True
    preserve_dirty_workspace: bool = True


class PolicyConfig(StrictCamelModel):
    """Approval profile, path protection, and trust policy defaults."""

    approval_profile: ApprovalProfile = ApprovalProfile.BALANCED
    allow_persistent_permission_grant: bool = False
    deny_sensitive_paths: bool = True
    default_scope_enforcement: ScopeEnforcement = ScopeEnforcement.VERIFY_AND_GATE
    deny_unknown_approval: bool = True
    default_execution_trust: ExecutionTrust = ExecutionTrust.NONE
    auto_pause_on_critical_alert: bool = True


class MonitoringConfig(StrictCamelModel):
    """Stall/failure detection thresholds, supervisor bounds, and redaction settings."""

    suspected_stall_seconds: int = Field(default=180, ge=10, le=86400)
    repeated_failure_count: int = Field(default=3, ge=1, le=50)
    repeated_failure_window_seconds: int = Field(default=600, ge=10, le=86400)
    command_overtime_seconds: int = Field(default=300, ge=10, le=86400)
    repeated_gate_failure_count: int = Field(default=2, ge=2, le=20)
    approval_backlog_seconds: int = Field(default=300, ge=10, le=86400)
    min_free_disk_bytes: int = Field(default=536_870_912, ge=1_048_576)
    low_cache_hit_warn_percent: int = Field(default=30, ge=0, le=100)
    supervisor_enabled: bool = True
    supervisor_cooldown_seconds: int = Field(default=120, ge=10, le=3600)
    supervisor_max_turns: int = Field(default=1, ge=1, le=3)
    supervisor_timeout_seconds: int = Field(default=60, ge=5, le=600)
    supervisor_max_tokens: TokenCount = 20_000
    supervisor_quota_shed_percent: int = Field(default=85, ge=10, le=100)
    os_notifications_enabled: bool = False
    os_notification_cooldown_seconds: int = Field(default=120, ge=10, le=3600)
    capture_raw_diagnostics: bool = False
    output_max_bytes_per_item: int = Field(default=1_048_576, ge=4096, le=67_108_864)
    redact_secrets: bool = True

    @field_validator("supervisor_max_tokens")
    @classmethod
    def _validate_supervisor_max_tokens(cls, value: int) -> int:
        """Enforce minimum 1000 tokens for supervisor runs while preserving TokenCount."""
        if value < 1000:
            raise ValueError("supervisorMaxTokens must be >= 1000")
        return value


class BudgetConfig(StrictCamelModel):
    """Attempt, turn, wall-time, and token headroom limits."""

    warn_percent: int = Field(default=80, ge=1, le=100)
    default_max_attempts: int = Field(default=3, ge=1, le=20)
    default_max_turns_per_attempt: int = Field(default=5, ge=1, le=50)
    default_max_wall_time_seconds: int = Field(default=1800, ge=10, le=86400)
    default_soft_token_limit: TokenCount | None = Field(default=None, ge=1)
    admission_headroom_percent: int = Field(default=10, ge=0, le=90)
    unknown_usage_tolerance: int = Field(default=0, ge=0)


class StorageConfig(StrictCamelModel):
    """SQLite database, artifact store, and retention policy configuration."""

    database: str = Field(default="<DIACHEIRISI_DATA_DIR>/diacheirisi.sqlite", min_length=1)
    artifacts: str = Field(default="<DIACHEIRISI_DATA_DIR>/artifacts", min_length=1)
    diagnostics_retention_days: int = Field(default=7, ge=1, le=3650)
    event_retention_days: int = Field(default=30, ge=1, le=3650)
    audit_retention_days: int = Field(default=90, ge=1, le=3650)


class DiacheirisiConfig(StrictCamelModel):
    """Top-level Diacheirisi configuration matching schemaVersion 2 (Spec §22.1)."""

    schema_version: Literal[2] = 2
    server: ServerConfig = Field(default_factory=ServerConfig)
    runtime: RuntimeConfig = Field(default_factory=RuntimeConfig)
    scheduler: SchedulerConfig = Field(default_factory=SchedulerConfig)
    multi_agent: MultiAgentConfig = Field(default_factory=MultiAgentConfig)
    workspace: WorkspaceConfig = Field(default_factory=WorkspaceConfig)
    policy: PolicyConfig = Field(default_factory=PolicyConfig)
    monitoring: MonitoringConfig = Field(default_factory=MonitoringConfig)
    budget: BudgetConfig = Field(default_factory=BudgetConfig)
    storage: StorageConfig = Field(default_factory=StorageConfig)


def _format_pydantic_errors(exc: PydanticValidationError) -> list[dict[str, object]]:
    """Format Pydantic validation errors with dotted field paths for diagnostics."""
    items: list[dict[str, object]] = []
    for err in exc.errors():
        loc_parts = [str(part) for part in err["loc"]]
        items.append({"path": ".".join(loc_parts), "message": err["msg"], "type": err["type"]})
    return items


def validate_config_dict(raw: dict[str, object]) -> DiacheirisiConfig:
    """Validate raw configuration data into DiacheirisiConfig with field-path errors."""
    try:
        return DiacheirisiConfig.model_validate(raw)
    except PydanticValidationError as exc:
        formatted = _format_pydantic_errors(exc)
        first_path = formatted[0]["path"] if formatted else ""
        raise ValidationError(
            f"Invalid configuration at '{first_path}'",
            details={"errors": formatted},
        ) from exc


def _deep_merge_dicts(base: dict[str, object], override: dict[str, object]) -> dict[str, object]:
    """Recursively merge nested dict overrides onto a base dictionary without mutating inputs."""
    merged: dict[str, object] = dict(base)
    for key, value in override.items():
        existing = merged.get(key)
        if isinstance(existing, dict) and isinstance(value, dict):
            existing_raw = cast("dict[object, object]", existing)
            value_raw = cast("dict[object, object]", value)
            existing_typed: dict[str, object] = {str(k): v for k, v in existing_raw.items()}
            value_typed: dict[str, object] = {str(k): v for k, v in value_raw.items()}
            merged[key] = _deep_merge_dicts(existing_typed, value_typed)
        else:
            merged[key] = value
    return merged


def _assert_tightening_only(
    global_cfg: DiacheirisiConfig,
    merged_cfg: DiacheirisiConfig,
) -> None:
    """Reject project overrides that weaken global security, concurrency, or budget bounds."""
    # Spec §22.2: project/repo overrides may only tighten policy and resource limits.
    violations: list[dict[str, str]] = []

    if (
        not global_cfg.policy.allow_persistent_permission_grant
        and merged_cfg.policy.allow_persistent_permission_grant
    ):
        violations.append(
            {
                "path": "policy.allowPersistentPermissionGrant",
                "reason": "cannot enable persistent permission grants when disabled globally",
            }
        )
    if global_cfg.policy.deny_sensitive_paths and not merged_cfg.policy.deny_sensitive_paths:
        violations.append(
            {
                "path": "policy.denySensitivePaths",
                "reason": "cannot disable sensitive path denial",
            }
        )
    if global_cfg.policy.deny_unknown_approval and not merged_cfg.policy.deny_unknown_approval:
        violations.append(
            {
                "path": "policy.denyUnknownApproval",
                "reason": "cannot disable fail-closed unknown approval denial",
            }
        )
    if (
        global_cfg.policy.auto_pause_on_critical_alert
        and not merged_cfg.policy.auto_pause_on_critical_alert
    ):
        violations.append(
            {
                "path": "policy.autoPauseOnCriticalAlert",
                "reason": "cannot disable autoPauseOnCriticalAlert when enabled globally",
            }
        )
    if (
        _APPROVAL_STRICTNESS[merged_cfg.policy.approval_profile]
        < _APPROVAL_STRICTNESS[global_cfg.policy.approval_profile]
    ):
        violations.append(
            {
                "path": "policy.approvalProfile",
                "reason": "cannot weaken approvalProfile below global setting",
            }
        )
    if (
        _SCOPE_STRICTNESS[merged_cfg.policy.default_scope_enforcement]
        < _SCOPE_STRICTNESS[global_cfg.policy.default_scope_enforcement]
    ):
        violations.append(
            {
                "path": "policy.defaultScopeEnforcement",
                "reason": "cannot weaken defaultScopeEnforcement below global setting",
            }
        )
    if (
        global_cfg.workspace.require_explicit_target_apply
        and not merged_cfg.workspace.require_explicit_target_apply
    ):
        violations.append(
            {
                "path": "workspace.requireExplicitTargetApply",
                "reason": "cannot bypass explicit target branch apply confirmation",
            }
        )
    if (
        global_cfg.workspace.preserve_dirty_workspace
        and not merged_cfg.workspace.preserve_dirty_workspace
    ):
        violations.append(
            {
                "path": "workspace.preserveDirtyWorkspace",
                "reason": "cannot disable dirty workspace preservation",
            }
        )
    if global_cfg.monitoring.redact_secrets and not merged_cfg.monitoring.redact_secrets:
        violations.append(
            {"path": "monitoring.redactSecrets", "reason": "cannot disable secret redaction"}
        )
    if (
        not global_cfg.multi_agent.native_delegation_default
        and merged_cfg.multi_agent.native_delegation_default
    ):
        violations.append(
            {
                "path": "multiAgent.nativeDelegationDefault",
                "reason": "cannot enable native delegation when disabled globally",
            }
        )
    if (
        _MULTI_AGENT_MODE_STRICTNESS[merged_cfg.multi_agent.default_mode]
        < _MULTI_AGENT_MODE_STRICTNESS[global_cfg.multi_agent.default_mode]
    ):
        violations.append(
            {
                "path": "multiAgent.defaultMode",
                "reason": "cannot relax defaultMode below global multi-agent isolation",
            }
        )
    upper_bounds: tuple[tuple[str, int, int], ...] = (
        (
            "multiAgent.maxNativeConcurrentThreadsPerSession",
            merged_cfg.multi_agent.max_native_concurrent_threads_per_session,
            global_cfg.multi_agent.max_native_concurrent_threads_per_session,
        ),
        (
            "multiAgent.maxNativeDepth",
            merged_cfg.multi_agent.max_native_depth,
            global_cfg.multi_agent.max_native_depth,
        ),
        (
            "monitoring.suspectedStallSeconds",
            merged_cfg.monitoring.suspected_stall_seconds,
            global_cfg.monitoring.suspected_stall_seconds,
        ),
        (
            "monitoring.repeatedFailureCount",
            merged_cfg.monitoring.repeated_failure_count,
            global_cfg.monitoring.repeated_failure_count,
        ),
        (
            "monitoring.commandOvertimeSeconds",
            merged_cfg.monitoring.command_overtime_seconds,
            global_cfg.monitoring.command_overtime_seconds,
        ),
        (
            "monitoring.repeatedGateFailureCount",
            merged_cfg.monitoring.repeated_gate_failure_count,
            global_cfg.monitoring.repeated_gate_failure_count,
        ),
        (
            "monitoring.approvalBacklogSeconds",
            merged_cfg.monitoring.approval_backlog_seconds,
            global_cfg.monitoring.approval_backlog_seconds,
        ),
        (
            "scheduler.maxActivePerProject",
            merged_cfg.scheduler.max_active_per_project,
            global_cfg.scheduler.max_active_per_project,
        ),
        (
            "budget.defaultMaxAttempts",
            merged_cfg.budget.default_max_attempts,
            global_cfg.budget.default_max_attempts,
        ),
        (
            "budget.defaultMaxTurnsPerAttempt",
            merged_cfg.budget.default_max_turns_per_attempt,
            global_cfg.budget.default_max_turns_per_attempt,
        ),
        (
            "budget.defaultMaxWallTimeSeconds",
            merged_cfg.budget.default_max_wall_time_seconds,
            global_cfg.budget.default_max_wall_time_seconds,
        ),
        (
            "budget.unknownUsageTolerance",
            merged_cfg.budget.unknown_usage_tolerance,
            global_cfg.budget.unknown_usage_tolerance,
        ),
    )
    for path, merged_val, global_val in upper_bounds:
        if merged_val > global_val:
            violations.append({"path": path, "reason": f"cannot exceed global {path}"})
    if merged_cfg.monitoring.min_free_disk_bytes < global_cfg.monitoring.min_free_disk_bytes:
        violations.append(
            {
                "path": "monitoring.minFreeDiskBytes",
                "reason": "cannot lower minFreeDiskBytes below global minimum",
            }
        )
    if (
        global_cfg.budget.default_soft_token_limit is not None
        and merged_cfg.budget.default_soft_token_limit is not None
        and merged_cfg.budget.default_soft_token_limit > global_cfg.budget.default_soft_token_limit
    ):
        violations.append(
            {
                "path": "budget.defaultSoftTokenLimit",
                "reason": "cannot exceed global defaultSoftTokenLimit",
            }
        )

    if violations:
        raise PolicyDeniedError(
            f"Project configuration override weakens invariant at '{violations[0]['path']}'",
            details={"violations": violations},
        )


def merge_project_config(
    global_cfg: DiacheirisiConfig,
    project_overrides: dict[str, object],
) -> DiacheirisiConfig:
    """Layer project overrides onto global_cfg, rejecting unknown keys or weakened invariants."""
    for key in project_overrides:
        if key in _FORBIDDEN_PROJECT_OVERRIDE_SECTIONS:
            raise PolicyDeniedError(
                f"Section '{key}' cannot be overridden at the project level",
                details={"path": key},
            )
    ma_override = project_overrides.get("multiAgent") or project_overrides.get("multi_agent")
    if isinstance(ma_override, dict):
        ma_dict = cast("dict[object, object]", ma_override)
        wants_native = ma_dict.get("nativeDelegationDefault") or ma_dict.get(
            "native_delegation_default"
        )
        if not global_cfg.multi_agent.native_delegation_default and wants_native is True:
            raise PolicyDeniedError(
                "Project configuration override weakens invariant at "
                "'multiAgent.nativeDelegationDefault'",
                details={
                    "violations": [
                        {
                            "path": "multiAgent.nativeDelegationDefault",
                            "reason": "cannot enable native delegation when disabled globally",
                        }
                    ]
                },
            )
    base_dict = global_cfg.model_dump(by_alias=True, mode="python")
    merged_dict = _deep_merge_dicts(base_dict, project_overrides)
    merged_cfg = validate_config_dict(merged_dict)
    _assert_tightening_only(global_cfg, merged_cfg)
    return merged_cfg
