"""Tests for policy layer intersection, strict approvals, E-STOP, and fail-closed rules."""

import pytest

from diacheirisi.core.policy import (
    ALWAYS_ASK_ACTIONS,
    KNOWN_APPROVAL_METHODS,
    NEVER_ALLOWED_ACTIONS,
    PolicyLayer,
    evaluate_action,
    evaluate_approval_request,
    intersect_policy_layers,
)
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    ExecutionTrust,
    PolicyDecisionKind,
    ScopeEnforcement,
)


# Verify policy layer intersection applies AND/OR/max-strictness and denies write for readonly.
def test_intersect_policy_layers_deny_always_wins() -> None:
    permissive = PolicyLayer(
        layer_name="global",
        allow_write=True,
        allow_network=True,
        allow_persistent_grants=True,
        allow_waive_gate=True,
        allow_target_apply=True,
        denied_paths=frozenset({".git/**"}),
        approval_profile=ApprovalProfile.BALANCED,
        scope_enforcement=ScopeEnforcement.ADVISORY,
        execution_trust=ExecutionTrust.TRUSTED_HOST,
        deny_unknown_approval=False,
    )
    restrictive = PolicyLayer(
        layer_name="task",
        allow_write=False,
        allow_network=False,
        allow_persistent_grants=False,
        allow_waive_gate=False,
        allow_target_apply=False,
        denied_paths=frozenset({".env*"}),
        approval_profile=ApprovalProfile.STRICT,
        scope_enforcement=ScopeEnforcement.RUNTIME_ENFORCED,
        execution_trust=ExecutionTrust.NONE,
        deny_unknown_approval=True,
    )

    effective = intersect_policy_layers([permissive, restrictive])
    assert effective.allow_write is False
    assert effective.allow_network is False
    assert effective.allow_persistent_grants is False
    assert effective.allow_waive_gate is False
    assert effective.allow_target_apply is False
    assert effective.denied_paths == frozenset({".git/**", ".env*"})
    assert effective.approval_profile is ApprovalProfile.STRICT
    assert effective.scope_enforcement is ScopeEnforcement.RUNTIME_ENFORCED
    assert effective.execution_trust is ExecutionTrust.NONE
    assert effective.deny_unknown_approval is True
    assert effective.policy_snapshot_hash.startswith("sha256:")

    # Autonomous-readonly forces allow_write=False even when layers allow write.
    readonly_effective = intersect_policy_layers(
        [
            PolicyLayer(
                layer_name="ro",
                allow_write=True,
                approval_profile=ApprovalProfile.AUTONOMOUS_READONLY,
            )
        ]
    )
    assert readonly_effective.allow_write is False


# Verify intersecting zero layers raises ValueError rather than producing a permissive policy.
def test_intersect_policy_layers_requires_at_least_one_layer() -> None:
    with pytest.raises(ValueError, match="At least one PolicyLayer"):
        intersect_policy_layers([])


# Verify strict profile requires human confirmation on workflow actions and runtime approvals.
def test_strict_approval_matrix_requires_human_and_blocks_persistent_grants() -> None:
    strict_policy = intersect_policy_layers(
        [PolicyLayer(layer_name="global", approval_profile=ApprovalProfile.STRICT)]
    )

    for action in ("dispatch_task", "accept_task", "retry_task", "replan_order"):
        result = evaluate_action(strict_policy, action)
        assert result.decision is PolicyDecisionKind.REQUIRE_HUMAN

    for method in KNOWN_APPROVAL_METHODS:
        result = evaluate_approval_request(strict_policy, method)
        assert result.decision is PolicyDecisionKind.REQUIRE_HUMAN

    persistent = evaluate_approval_request(
        strict_policy,
        "item/permissions/requestApproval",
        requests_persistent_grant=True,
    )
    assert persistent.decision is PolicyDecisionKind.DENY


# Verify never-allowed and always-ask invariants hold regardless of approval profile.
def test_never_allowed_and_always_ask_actions() -> None:
    balanced = intersect_policy_layers(
        [PolicyLayer(layer_name="global", approval_profile=ApprovalProfile.BALANCED)]
    )
    for forbidden in NEVER_ALLOWED_ACTIONS:
        result = evaluate_action(balanced, forbidden)
        assert result.decision is PolicyDecisionKind.DENY

    for action in ALWAYS_ASK_ACTIONS:
        result = evaluate_action(balanced, action)
        assert result.decision is PolicyDecisionKind.REQUIRE_HUMAN


# Verify AC-32 emergency stop blocks all admission and runtime approvals except manual re-enable.
def test_ac32_emergency_stop_blocks_all_admission() -> None:
    balanced = intersect_policy_layers(
        [PolicyLayer(layer_name="global", approval_profile=ApprovalProfile.BALANCED)]
    )

    for action in ("dispatch_task", "accept_task", "retry_task", "apply_to_target_branch"):
        result = evaluate_action(balanced, action, emergency_stop_active=True)
        assert result.decision is PolicyDecisionKind.DENY
        assert "inv-emergency-stop" in result.matched_rules

    for method in KNOWN_APPROVAL_METHODS:
        result = evaluate_approval_request(balanced, method, emergency_stop_active=True)
        assert result.decision is PolicyDecisionKind.DENY
        assert "inv-emergency-stop" in result.matched_rules

    re_enable = evaluate_action(balanced, "re_enable_emergency_stop", emergency_stop_active=True)
    assert re_enable.decision is PolicyDecisionKind.REQUIRE_HUMAN


# Verify unknown runtime approval requests fail closed (DENY by default, never ALLOW).
def test_unknown_approval_request_fails_closed() -> None:
    strict_closed = intersect_policy_layers(
        [PolicyLayer(layer_name="global", deny_unknown_approval=True)]
    )
    denied = evaluate_approval_request(strict_closed, "item/unknownNewMethod/requestApproval")
    assert denied.decision is PolicyDecisionKind.DENY
    assert "deny-unknown-approval" in denied.matched_rules

    human_fallback = intersect_policy_layers(
        [PolicyLayer(layer_name="global", deny_unknown_approval=False)]
    )
    reviewed = evaluate_approval_request(human_fallback, "item/unknownNewMethod/requestApproval")
    assert reviewed.decision is PolicyDecisionKind.REQUIRE_HUMAN


# Verify runtime-enforced write action without sandbox support returns UNSUPPORTED.
def test_runtime_enforced_write_without_sandbox_returns_unsupported() -> None:
    policy = intersect_policy_layers(
        [PolicyLayer(layer_name="global", scope_enforcement=ScopeEnforcement.RUNTIME_ENFORCED)]
    )
    result = evaluate_action(
        policy,
        "dispatch_task",
        requires_write=True,
        runtime_sandbox_supported=False,
    )
    assert result.decision is PolicyDecisionKind.UNSUPPORTED


# Verify INV-05 BALANCED & STRICT intersected with AUTONOMOUS_READONLY deny writes/approvals.
@pytest.mark.parametrize(
    ("base_profile", "expected_profile"),
    [
        (ApprovalProfile.BALANCED, ApprovalProfile.AUTONOMOUS_READONLY),
        (ApprovalProfile.STRICT, ApprovalProfile.STRICT),
    ],
)
def test_inv05_readonly_intersection_denies_write_and_command_approvals(
    base_profile: ApprovalProfile,
    expected_profile: ApprovalProfile,
) -> None:
    base_layer = PolicyLayer(
        layer_name="global",
        allow_write=True,
        approval_profile=base_profile,
    )
    readonly_layer = PolicyLayer(
        layer_name="project",
        allow_write=True,
        approval_profile=ApprovalProfile.AUTONOMOUS_READONLY,
    )

    for layers in ([base_layer, readonly_layer], [readonly_layer, base_layer]):
        effective = intersect_policy_layers(layers)
        assert effective.allow_write is False
        assert effective.approval_profile is expected_profile

        write_action = evaluate_action(effective, "dispatch_task", requires_write=True)
        assert write_action.decision is PolicyDecisionKind.DENY
        assert "policy-deny-write" in write_action.matched_rules

        for method in (
            "item/fileChange/requestApproval",
            "applyPatchApproval",
            "item/permissions/requestApproval",
            "item/commandExecution/requestApproval",
            "execCommandApproval",
        ):
            decision = evaluate_approval_request(effective, method)
            assert decision.decision is PolicyDecisionKind.DENY

        user_input = evaluate_approval_request(effective, "item/tool/requestUserInput")
        assert user_input.decision is PolicyDecisionKind.REQUIRE_HUMAN
