"""Tests for strict configuration validation, overrides, tokens, and UTC datetimes."""

from datetime import UTC, datetime, timedelta, timezone

import pytest

from diacheirisi.schemas.config import (
    DiacheirisiConfig,
    PolicyConfig,
    ServerConfig,
    merge_project_config,
    validate_config_dict,
)
from diacheirisi.schemas.domain import UsageBreakdown
from diacheirisi.schemas.enums import ApprovalProfile, ScopeEnforcement, Severity
from diacheirisi.schemas.errors import PolicyDeniedError, ValidationError
from diacheirisi.schemas.events import EventEnvelope, EventProvenance


# Verify AC-42 rejects top-level and nested unknown config keys with dotted field paths.
def test_ac42_rejects_unknown_config_keys_with_field_path() -> None:
    with pytest.raises(ValidationError) as top_exc:
        validate_config_dict({"unknownTopLevel": True})
    assert top_exc.value.code == "INVALID_INPUT"
    assert top_exc.value.http_status == 400
    assert "unknownTopLevel" in top_exc.value.message

    with pytest.raises(ValidationError) as nested_exc:
        validate_config_dict({"server": {"unknownFlag": 123}})
    assert "server.unknownFlag" in nested_exc.value.message
    errors = nested_exc.value.details["errors"]
    assert isinstance(errors, list)
    assert errors[0]["path"] == "server.unknownFlag"


# Verify AC-42 rejects project overrides on immutable sections and weakened security invariants.
@pytest.mark.parametrize(
    "override",
    [
        {"server": {"port": 9000}},
        {"runtime": {"binary": "/tmp/codex"}},
        {"storage": {"database": "/tmp/other.db"}},
        {"schemaVersion": 2},
        {"policy": {"allowPersistentPermissionGrant": True}},
        {"policy": {"denySensitivePaths": False}},
        {"policy": {"denyUnknownApproval": False}},
        {"policy": {"defaultScopeEnforcement": "advisory"}},
        {"workspace": {"requireExplicitTargetApply": False}},
        {"workspace": {"preserveDirtyWorkspace": False}},
        {"monitoring": {"redactSecrets": False}},
        {"multiAgent": {"nativeDelegationDefault": True}},
        {"scheduler": {"maxActivePerProject": 5}},
        {"budget": {"defaultMaxAttempts": 10}},
        {"budget": {"defaultMaxTurnsPerAttempt": 20}},
        {"budget": {"defaultMaxWallTimeSeconds": 7200}},
        {"budget": {"unknownUsageTolerance": 1}},
    ],
)
def test_ac42_rejects_immutable_project_override(override: dict[str, object]) -> None:
    global_cfg = validate_config_dict({})
    with pytest.raises(PolicyDeniedError) as exc_info:
        merge_project_config(global_cfg, override)
    assert exc_info.value.code == "POLICY_DENIED"
    assert exc_info.value.http_status == 403

    strict_global = validate_config_dict(
        {"policy": {"approvalProfile": ApprovalProfile.STRICT.value}}
    )
    with pytest.raises(PolicyDeniedError) as strict_exc:
        merge_project_config(
            strict_global,
            {"policy": {"approvalProfile": ApprovalProfile.AUTONOMOUS_READONLY.value}},
        )
    assert strict_exc.value.code == "POLICY_DENIED"
    assert strict_exc.value.http_status == 403


# Verify P2 PolicyConfig defaults to BALANCED and allows tightening to AUTONOMOUS_READONLY.
def test_policy_config_defaults_to_balanced_and_allows_readonly_tightening() -> None:
    assert PolicyConfig().approval_profile is ApprovalProfile.BALANCED
    default_global = validate_config_dict({})
    assert default_global.policy.approval_profile is ApprovalProfile.BALANCED

    tightened = merge_project_config(
        default_global,
        {"policy": {"approvalProfile": ApprovalProfile.AUTONOMOUS_READONLY.value}},
    )
    assert tightened.policy.approval_profile is ApprovalProfile.AUTONOMOUS_READONLY


# Verify project overrides that strictly tighten limits are accepted cleanly.
def test_accepts_tightening_only_project_override() -> None:
    global_cfg = validate_config_dict({"budget": {"defaultSoftTokenLimit": 100_000}})
    merged = merge_project_config(
        global_cfg,
        {
            "policy": {
                "approvalProfile": ApprovalProfile.STRICT.value,
                "defaultScopeEnforcement": ScopeEnforcement.RUNTIME_ENFORCED.value,
            },
            "scheduler": {"maxActivePerProject": 1},
            "budget": {"defaultMaxAttempts": 2, "defaultSoftTokenLimit": 50_000},
        },
    )
    assert merged.policy.approval_profile is ApprovalProfile.STRICT
    assert merged.policy.default_scope_enforcement is ScopeEnforcement.RUNTIME_ENFORCED
    assert merged.scheduler.max_active_per_project == 1
    assert merged.budget.default_max_attempts == 2
    assert merged.budget.default_soft_token_limit == 50_000


# Verify widening soft token limit above global setting is rejected.
def test_rejects_widening_soft_token_limit_project_override() -> None:
    global_cfg = validate_config_dict({"budget": {"defaultSoftTokenLimit": 50_000}})
    with pytest.raises(PolicyDeniedError):
        merge_project_config(global_cfg, {"budget": {"defaultSoftTokenLimit": 100_000}})


# Verify server.host accepts loopback addresses and rejects non-loopback hosts.
def test_validates_loopback_server_host() -> None:
    for host in ("127.0.0.1", "::1", "localhost"):
        cfg = ServerConfig(host=host)
        assert cfg.host == host

    for bad_host in ("0.0.0.0", "192.168.1.10", "example.com"):
        with pytest.raises(ValidationError) as exc_info:
            validate_config_dict({"server": {"host": bad_host}})
        assert "server.host" in exc_info.value.message


# Verify StrictCamelModel enforces extra="forbid" across config models.
def test_config_models_enforce_extra_forbid() -> None:
    with pytest.raises(ValueError):
        DiacheirisiConfig.model_validate({"unexpected": 1})


# Verify TokenCount serializes large int64 values as decimal strings in JSON.
def test_token_count_serializes_as_decimal_string_in_json() -> None:
    large_count = 9_007_199_254_740_993
    cfg = validate_config_dict({"budget": {"defaultSoftTokenLimit": large_count}})
    json_str = cfg.model_dump_json(by_alias=True)
    assert f'"defaultSoftTokenLimit":"{large_count}"' in json_str

    reparsed = DiacheirisiConfig.model_validate_json(json_str)
    assert reparsed.budget.default_soft_token_limit == large_count

    breakdown = UsageBreakdown(input_tokens=large_count, total_tokens=large_count)
    breakdown_json = breakdown.model_dump_json(by_alias=True)
    assert f'"inputTokens":"{large_count}"' in breakdown_json
    assert f'"totalTokens":"{large_count}"' in breakdown_json


# Verify UtcDatetime rejects naive datetimes and normalizes offset datetimes to UTC.
def test_rejects_naive_datetime_and_normalizes_offset_to_utc() -> None:
    naive = datetime(2026, 6, 1, 12, 0, 0)
    aware_plus_7 = datetime(2026, 6, 1, 19, 0, 0, tzinfo=timezone(timedelta(hours=7)))
    provenance = EventProvenance(method="test")

    with pytest.raises(ValueError, match="timezone-aware"):
        EventEnvelope(
            seq=1,
            event_id="evt_01J00000000000000000000000",
            type="task.created",
            source="test",
            occurred_at=naive,
            received_at=aware_plus_7,
            provenance=provenance,
        )

    envelope = EventEnvelope(
        seq=1,
        event_id="evt_01J00000000000000000000000",
        type="task.created",
        source="test",
        occurred_at=aware_plus_7,
        received_at=aware_plus_7,
        severity=Severity.INFO,
        provenance=provenance,
    )
    assert envelope.occurred_at.tzinfo == UTC
    assert envelope.occurred_at == datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)


# Verify approvalProfile override enforces BALANCED < AUTONOMOUS_READONLY < STRICT monotonicity.
def test_approval_profile_project_override_monotonic_strictness() -> None:
    balanced_global = validate_config_dict(
        {"policy": {"approvalProfile": ApprovalProfile.BALANCED.value}}
    )
    tightened = merge_project_config(
        balanced_global,
        {"policy": {"approvalProfile": ApprovalProfile.AUTONOMOUS_READONLY.value}},
    )
    assert tightened.policy.approval_profile is ApprovalProfile.AUTONOMOUS_READONLY

    readonly_global = validate_config_dict(
        {"policy": {"approvalProfile": ApprovalProfile.AUTONOMOUS_READONLY.value}}
    )
    with pytest.raises(PolicyDeniedError) as ro_to_bal:
        merge_project_config(
            readonly_global,
            {"policy": {"approvalProfile": ApprovalProfile.BALANCED.value}},
        )
    assert ro_to_bal.value.code == "POLICY_DENIED"
    assert ro_to_bal.value.http_status == 403

    strict_global = validate_config_dict(
        {"policy": {"approvalProfile": ApprovalProfile.STRICT.value}}
    )
    with pytest.raises(PolicyDeniedError) as strict_to_ro:
        merge_project_config(
            strict_global,
            {"policy": {"approvalProfile": ApprovalProfile.AUTONOMOUS_READONLY.value}},
        )
    assert strict_to_ro.value.code == "POLICY_DENIED"
    assert strict_to_ro.value.http_status == 403


# Verify Phase 4 MultiAgent coupling, autoPauseOnCriticalAlert, and Monitoring bounds/tightening.
def test_phase4_multi_agent_coupling_monitoring_bounds_and_tightening() -> None:
    # defaultMode='external' with nativeDelegationDefault=True is rejected.
    with pytest.raises(ValidationError):
        validate_config_dict(
            {"multiAgent": {"defaultMode": "external", "nativeDelegationDefault": True}}
        )

    # Monitoring bounds validation.
    for bad_monitoring in (
        {"repeatedGateFailureCount": 1},
        {"minFreeDiskBytes": 1024},
        {"supervisorMaxTokens": 500},
        {"supervisorQuotaShedPercent": 5},
    ):
        with pytest.raises(ValidationError):
            validate_config_dict({"monitoring": bad_monitoring})

    # Tightening-only project overrides for Phase 4 policy, multiAgent, and monitoring fields.
    global_default = validate_config_dict({})
    weakened_cases: list[dict[str, object]] = [
        {"policy": {"autoPauseOnCriticalAlert": False}},
        {"multiAgent": {"defaultMode": "hybrid"}},
        {"multiAgent": {"maxNativeConcurrentThreadsPerSession": 4}},
        {"multiAgent": {"maxNativeDepth": 2}},
        {"monitoring": {"suspectedStallSeconds": 300}},
        {"monitoring": {"repeatedFailureCount": 5}},
        {"monitoring": {"commandOvertimeSeconds": 600}},
        {"monitoring": {"repeatedGateFailureCount": 4}},
        {"monitoring": {"approvalBacklogSeconds": 600}},
        {"monitoring": {"minFreeDiskBytes": 10_000_000}},
    ]
    for weakened in weakened_cases:
        with pytest.raises(PolicyDeniedError) as exc_info:
            merge_project_config(global_default, weakened)
        assert exc_info.value.code == "POLICY_DENIED"

    # Global native -> project tightening to hybrid/external & stricter thresholds is allowed.
    native_global = validate_config_dict(
        {
            "policy": {"autoPauseOnCriticalAlert": False},
            "multiAgent": {
                "defaultMode": "native",
                "nativeDelegationDefault": True,
                "maxNativeConcurrentThreadsPerSession": 4,
                "maxNativeDepth": 3,
            },
        }
    )
    tightened = merge_project_config(
        native_global,
        {
            "policy": {"autoPauseOnCriticalAlert": True},
            "multiAgent": {
                "defaultMode": "hybrid",
                "maxNativeConcurrentThreadsPerSession": 2,
                "maxNativeDepth": 1,
            },
            "monitoring": {
                "suspectedStallSeconds": 90,
                "commandOvertimeSeconds": 120,
                "minFreeDiskBytes": 1_073_741_824,
            },
        },
    )
    assert tightened.policy.auto_pause_on_critical_alert is True
    assert tightened.multi_agent.default_mode == "hybrid"
    assert tightened.multi_agent.max_native_concurrent_threads_per_session == 2
    assert tightened.multi_agent.max_native_depth == 1
    assert tightened.monitoring.suspected_stall_seconds == 90
    assert tightened.monitoring.min_free_disk_bytes == 1_073_741_824

    # Tightened hybrid global config still rejects relaxing back to native.
    with pytest.raises(PolicyDeniedError):
        merge_project_config(tightened, {"multiAgent": {"defaultMode": "native"}})
