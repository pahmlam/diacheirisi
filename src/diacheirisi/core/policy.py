"""Pure policy hierarchy intersection and approval decision engine (Spec §14, INV-05)."""

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from typing import assert_never

from diacheirisi.schemas.enums import (
    ApprovalProfile,
    ExecutionTrust,
    PolicyDecisionKind,
    PolicyEnforcementKind,
    ScopeEnforcement,
)

ALWAYS_ASK_ACTIONS: frozenset[str] = frozenset(
    {
        "apply_to_target_branch",
        "persistent_permission_grant",
        "expand_network",
        "waive_gate",
        "delete_dirty_workspace",
        "clear_quarantine",
        "re_enable_emergency_stop",
    }
)

HUMAN_REQUIRED_WORKFLOW_ACTIONS: frozenset[str] = frozenset(
    {
        "accept_run",
        "accept_candidate",
        "approve_plan",
        "replan_scope",
        "supervisor_steer_interrupt",
    }
)

NEVER_ALLOWED_ACTIONS: frozenset[str] = frozenset(
    {
        "push",
        "force_push",
        "deploy",
        "read_codex_auth",
    }
)

KNOWN_APPROVAL_METHODS: frozenset[str] = frozenset(
    {
        "item/commandExecution/requestApproval",
        "item/fileChange/requestApproval",
        "item/permissions/requestApproval",
        "item/tool/requestUserInput",
        "execCommandApproval",
        "applyPatchApproval",
    }
)

_WRITE_OR_COMMAND_APPROVAL_METHODS: frozenset[str] = frozenset(
    {
        "item/fileChange/requestApproval",
        "applyPatchApproval",
        "item/permissions/requestApproval",
        "item/commandExecution/requestApproval",
        "execCommandApproval",
    }
)

_APPROVAL_RANK: dict[ApprovalProfile, int] = {
    ApprovalProfile.STRICT: 3,
    ApprovalProfile.AUTONOMOUS_READONLY: 2,
    ApprovalProfile.BALANCED: 1,
}

_SCOPE_RANK: dict[ScopeEnforcement, int] = {
    ScopeEnforcement.RUNTIME_ENFORCED: 3,
    ScopeEnforcement.VERIFY_AND_GATE: 2,
    ScopeEnforcement.ADVISORY: 1,
}

_TRUST_RANK: dict[ExecutionTrust, int] = {
    ExecutionTrust.NONE: 2,
    ExecutionTrust.TRUSTED_HOST: 1,
}


@dataclass(frozen=True, slots=True)
class PolicyLayer:
    """Single policy constraint layer in the global -> project -> run -> task hierarchy."""

    layer_name: str
    allow_write: bool = True
    allow_network: bool = False
    allow_persistent_grants: bool = False
    allow_waive_gate: bool = False
    allow_target_apply: bool = True
    denied_paths: frozenset[str] = frozenset({".git/**", ".env*"})
    approval_profile: ApprovalProfile = ApprovalProfile.BALANCED
    scope_enforcement: ScopeEnforcement = ScopeEnforcement.VERIFY_AND_GATE
    execution_trust: ExecutionTrust = ExecutionTrust.NONE
    deny_unknown_approval: bool = True
    auto_pause_on_critical_alert: bool = True


@dataclass(frozen=True, slots=True)
class EffectivePolicy:
    """Effective policy computed as the strict intersection of all active layers (INV-05)."""

    allow_write: bool
    allow_network: bool
    allow_persistent_grants: bool
    allow_waive_gate: bool
    allow_target_apply: bool
    denied_paths: frozenset[str]
    approval_profile: ApprovalProfile
    scope_enforcement: ScopeEnforcement
    execution_trust: ExecutionTrust
    deny_unknown_approval: bool
    auto_pause_on_critical_alert: bool
    policy_snapshot_hash: str


@dataclass(frozen=True, slots=True)
class PolicyEvaluation:
    """Pure outcome of evaluating an action or runtime approval request."""

    decision: PolicyDecisionKind
    enforcement: PolicyEnforcementKind
    matched_rules: tuple[str, ...]
    reason: str
    policy_snapshot_hash: str


def intersect_policy_layers(layers: Sequence[PolicyLayer]) -> EffectivePolicy:
    """Compute effective policy as the intersection of layers where deny always wins (INV-05)."""
    if not layers:
        raise ValueError("At least one PolicyLayer is required")

    has_readonly_profile = any(
        layer.approval_profile is ApprovalProfile.AUTONOMOUS_READONLY for layer in layers
    )
    # Spec §14.3 / INV-05: read-only / deny restrictions never relax across intersected layers.
    allow_write = all(layer.allow_write for layer in layers) and not has_readonly_profile
    allow_network = all(layer.allow_network for layer in layers)
    allow_persistent_grants = all(layer.allow_persistent_grants for layer in layers)
    allow_waive_gate = all(layer.allow_waive_gate for layer in layers)
    allow_target_apply = all(layer.allow_target_apply for layer in layers)
    deny_unknown_approval = any(layer.deny_unknown_approval for layer in layers)
    auto_pause_on_critical_alert = any(layer.auto_pause_on_critical_alert for layer in layers)

    denied_paths: set[str] = set()
    for layer in layers:
        denied_paths.update(layer.denied_paths)

    strictest_profile = max(
        (layer.approval_profile for layer in layers),
        key=lambda profile: _APPROVAL_RANK[profile],
    )
    strictest_scope = max(
        (layer.scope_enforcement for layer in layers),
        key=lambda scope: _SCOPE_RANK[scope],
    )
    strictest_trust = max(
        (layer.execution_trust for layer in layers),
        key=lambda trust: _TRUST_RANK[trust],
    )

    canonical_payload = {
        "allowWrite": allow_write,
        "allowNetwork": allow_network,
        "allowPersistentGrants": allow_persistent_grants,
        "allowWaiveGate": allow_waive_gate,
        "allowTargetApply": allow_target_apply,
        "deniedPaths": sorted(denied_paths),
        "approvalProfile": strictest_profile.value,
        "scopeEnforcement": strictest_scope.value,
        "executionTrust": strictest_trust.value,
        "denyUnknownApproval": deny_unknown_approval,
        "autoPauseOnCriticalAlert": auto_pause_on_critical_alert,
    }
    digest = hashlib.sha256(
        json.dumps(canonical_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()

    return EffectivePolicy(
        allow_write=allow_write,
        allow_network=allow_network,
        allow_persistent_grants=allow_persistent_grants,
        allow_waive_gate=allow_waive_gate,
        allow_target_apply=allow_target_apply,
        denied_paths=frozenset(denied_paths),
        approval_profile=strictest_profile,
        scope_enforcement=strictest_scope,
        execution_trust=strictest_trust,
        deny_unknown_approval=deny_unknown_approval,
        auto_pause_on_critical_alert=auto_pause_on_critical_alert,
        policy_snapshot_hash=f"sha256:{digest}",
    )


def evaluate_action(
    policy: EffectivePolicy,
    action: str,
    *,
    emergency_stop_active: bool = False,
    requires_write: bool = False,
    runtime_sandbox_supported: bool = True,
) -> PolicyEvaluation:
    """Evaluate a Diacheirisi control or workflow action against the effective policy."""
    if action in NEVER_ALLOWED_ACTIONS:
        return PolicyEvaluation(
            decision=PolicyDecisionKind.DENY,
            enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
            matched_rules=("inv-never-allowed",),
            reason=f"Action '{action}' is forbidden by product invariants (INV-04/INV-06).",
            policy_snapshot_hash=policy.policy_snapshot_hash,
        )

    if action == "re_enable_emergency_stop":
        return PolicyEvaluation(
            decision=PolicyDecisionKind.REQUIRE_HUMAN,
            enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
            matched_rules=("always-ask-re-enable",),
            reason="Re-enabling after emergency stop always requires explicit user confirmation.",
            policy_snapshot_hash=policy.policy_snapshot_hash,
        )

    if emergency_stop_active:
        # Spec §14.5 / INV-10: emergency stop freezes all admission and dispatch until re-enabled.
        return PolicyEvaluation(
            decision=PolicyDecisionKind.DENY,
            enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
            matched_rules=("inv-emergency-stop",),
            reason="Global emergency stop is active; admission and execution are frozen.",
            policy_snapshot_hash=policy.policy_snapshot_hash,
        )

    if (
        requires_write
        and policy.scope_enforcement is ScopeEnforcement.RUNTIME_ENFORCED
        and not runtime_sandbox_supported
    ):
        # Spec §7.3 / INV-10: fail closed if runtime-enforced isolation is requested but absent.
        return PolicyEvaluation(
            decision=PolicyDecisionKind.UNSUPPORTED,
            enforcement=PolicyEnforcementKind.RUNTIME_ENFORCED,
            matched_rules=("unsupported-strict-sandbox",),
            reason="Runtime-enforced scope requested, but runtime sandbox is unavailable.",
            policy_snapshot_hash=policy.policy_snapshot_hash,
        )

    if requires_write and not policy.allow_write:
        return PolicyEvaluation(
            decision=PolicyDecisionKind.DENY,
            enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
            matched_rules=("policy-deny-write",),
            reason="Write operations are denied by effective policy.",
            policy_snapshot_hash=policy.policy_snapshot_hash,
        )

    if action in ALWAYS_ASK_ACTIONS:
        return PolicyEvaluation(
            decision=PolicyDecisionKind.REQUIRE_HUMAN,
            enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
            matched_rules=("always-ask-list",),
            reason=f"Action '{action}' always requires explicit human confirmation.",
            policy_snapshot_hash=policy.policy_snapshot_hash,
        )

    if action in HUMAN_REQUIRED_WORKFLOW_ACTIONS:
        # Spec §14.3 / AC-62: plan approval, scope replan, supervisor steer, run accept ask human.
        return PolicyEvaluation(
            decision=PolicyDecisionKind.REQUIRE_HUMAN,
            enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
            matched_rules=("always-ask-workflow-decision",),
            reason=f"Workflow decision '{action}' requires explicit human confirmation.",
            policy_snapshot_hash=policy.policy_snapshot_hash,
        )

    match policy.approval_profile:
        case ApprovalProfile.STRICT:
            return PolicyEvaluation(
                decision=PolicyDecisionKind.REQUIRE_HUMAN,
                enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
                matched_rules=("profile-strict",),
                reason="Strict approval profile requires human decision.",
                policy_snapshot_hash=policy.policy_snapshot_hash,
            )
        case ApprovalProfile.BALANCED:
            if action in {"accept_task", "retry_task", "replan_order", "dispatch_task"}:
                return PolicyEvaluation(
                    decision=PolicyDecisionKind.ALLOW,
                    enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
                    matched_rules=("profile-balanced-auto",),
                    reason=f"Balanced profile permits '{action}' within verified bounds.",
                    policy_snapshot_hash=policy.policy_snapshot_hash,
                )
            return PolicyEvaluation(
                decision=PolicyDecisionKind.REQUIRE_HUMAN,
                enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
                matched_rules=("profile-balanced-human",),
                reason=f"Balanced profile requires human confirmation for '{action}'.",
                policy_snapshot_hash=policy.policy_snapshot_hash,
            )
        case ApprovalProfile.AUTONOMOUS_READONLY:
            if action in {"accept_task", "retry_task", "replan_order", "dispatch_task"}:
                return PolicyEvaluation(
                    decision=PolicyDecisionKind.ALLOW,
                    enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
                    matched_rules=("profile-autonomous-readonly",),
                    reason="Autonomous read-only profile permits read-only workflow progression.",
                    policy_snapshot_hash=policy.policy_snapshot_hash,
                )
            return PolicyEvaluation(
                decision=PolicyDecisionKind.REQUIRE_HUMAN,
                enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
                matched_rules=("profile-autonomous-readonly-human",),
                reason=f"Action '{action}' requires human confirmation.",
                policy_snapshot_hash=policy.policy_snapshot_hash,
            )
        case _ as unreachable:
            assert_never(unreachable)


def evaluate_approval_request(
    policy: EffectivePolicy,
    method: str,
    *,
    emergency_stop_active: bool = False,
    requests_network: bool = False,
    requests_persistent_grant: bool = False,
) -> PolicyEvaluation:
    """Evaluate an incoming Codex server approval request against effective policy (Spec §14.2)."""
    if emergency_stop_active:
        return PolicyEvaluation(
            decision=PolicyDecisionKind.DENY,
            enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
            matched_rules=("inv-emergency-stop",),
            reason="Emergency stop is active; incoming runtime approval requests are denied.",
            policy_snapshot_hash=policy.policy_snapshot_hash,
        )

    if method not in KNOWN_APPROVAL_METHODS:
        if policy.deny_unknown_approval:
            # Spec §14.2 / INV-10: unknown approval request shapes never auto-accept.
            return PolicyEvaluation(
                decision=PolicyDecisionKind.DENY,
                enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
                matched_rules=("deny-unknown-approval",),
                reason=f"Unknown approval method '{method}' denied fail-closed.",
                policy_snapshot_hash=policy.policy_snapshot_hash,
            )
        return PolicyEvaluation(
            decision=PolicyDecisionKind.REQUIRE_HUMAN,
            enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
            matched_rules=("unknown-approval-human",),
            reason=f"Unknown approval method '{method}' requires explicit human review.",
            policy_snapshot_hash=policy.policy_snapshot_hash,
        )

    if requests_persistent_grant and not policy.allow_persistent_grants:
        return PolicyEvaluation(
            decision=PolicyDecisionKind.DENY,
            enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
            matched_rules=("deny-persistent-grant",),
            reason="Session-wide or persistent permission grants are disabled by policy.",
            policy_snapshot_hash=policy.policy_snapshot_hash,
        )

    if requests_network and not policy.allow_network:
        return PolicyEvaluation(
            decision=PolicyDecisionKind.REQUIRE_HUMAN,
            enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
            matched_rules=("always-ask-network",),
            reason="Network expansion requires explicit user approval.",
            policy_snapshot_hash=policy.policy_snapshot_hash,
        )

    if not policy.allow_write and method in _WRITE_OR_COMMAND_APPROVAL_METHODS:
        # Spec §14.3 / INV-05: read-only effective policy denies write/command runtime approvals.
        rule = (
            "autonomous-readonly-deny-write-approval"
            if policy.approval_profile is ApprovalProfile.AUTONOMOUS_READONLY
            else "policy-deny-write-approval"
        )
        return PolicyEvaluation(
            decision=PolicyDecisionKind.DENY,
            enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
            matched_rules=(rule,),
            reason="Effective read-only policy denies write/command runtime approvals.",
            policy_snapshot_hash=policy.policy_snapshot_hash,
        )

    match policy.approval_profile:
        case ApprovalProfile.STRICT | ApprovalProfile.BALANCED:
            return PolicyEvaluation(
                decision=PolicyDecisionKind.REQUIRE_HUMAN,
                enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
                matched_rules=("runtime-approval-human",),
                reason="Runtime approval request requires explicit allow-once or deny decision.",
                policy_snapshot_hash=policy.policy_snapshot_hash,
            )
        case ApprovalProfile.AUTONOMOUS_READONLY:
            return PolicyEvaluation(
                decision=PolicyDecisionKind.REQUIRE_HUMAN,
                enforcement=PolicyEnforcementKind.DIACHEIRISI_ENFORCED,
                matched_rules=("autonomous-readonly-user-input",),
                reason="User input request requires explicit human response.",
                policy_snapshot_hash=policy.policy_snapshot_hash,
            )
        case _ as unreachable:
            assert_never(unreachable)
