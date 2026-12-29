"""Pure read-only Codex planner schema export, JSON extraction, and deterministic validation."""

import hashlib
import json
import re
from collections.abc import Sequence
from collections.abc import Set as AbstractSet
from pathlib import PurePosixPath
from typing import cast

from pydantic import ValidationError as PydanticValidationError

from diacheirisi.core.dag import BUILT_IN_GATE_NAMES, validate_workflow_definition
from diacheirisi.core.path_scope import normalize_scope_pattern, scopes_overlap
from diacheirisi.core.policy import EffectivePolicy
from diacheirisi.core.workflow_io import MAX_WORKFLOW_BYTES
from diacheirisi.schemas.enums import ApprovalProfile, WorkspaceMode
from diacheirisi.schemas.errors import WorkflowInvalidError
from diacheirisi.schemas.planner import PlannerProposalSchema
from diacheirisi.schemas.workflow import WorkflowValidationIssue, WorkflowValidationResult

_EXPLICIT_FENCED_JSON_RE = re.compile(r"```json\s*\n(.*?)\n```", re.DOTALL | re.IGNORECASE)
_GENERIC_FENCED_RE = re.compile(r"```[^\n`]*\n(.*?)\n```", re.DOTALL)
_UNSUPPORTED_STRICT_SCHEMA_KEYS: frozenset[str] = frozenset(
    {
        "default",
        "minLength",
        "maxLength",
        "minimum",
        "maximum",
        "minItems",
    }
)
_APPROVAL_STRICTNESS: dict[ApprovalProfile, int] = {
    ApprovalProfile.STRICT: 3,
    ApprovalProfile.AUTONOMOUS_READONLY: 2,
    ApprovalProfile.BALANCED: 1,
}


def _normalize_strict_schema_node(node: object) -> object:
    """Recursively normalize JSON Schema nodes for strict OpenAI/Codex structured output."""
    if isinstance(node, list):
        typed_list = cast("list[object]", node)
        return [_normalize_strict_schema_node(item) for item in typed_list]
    if not isinstance(node, dict):
        return node

    typed_dict = cast("dict[str, object]", node)
    # OpenAI/Codex structured outputs reject any sibling keys alongside $ref.
    if "$ref" in typed_dict:
        return {"$ref": typed_dict["$ref"]}

    result: dict[str, object] = {}
    for key, value in typed_dict.items():
        if key in _UNSUPPORTED_STRICT_SCHEMA_KEYS:
            continue
        if key == "const":
            result["enum"] = [value]
            continue
        if key in {"properties", "$defs"} and isinstance(value, dict):
            typed_map = cast("dict[str, object]", value)
            result[key] = {
                sub_key: _normalize_strict_schema_node(sub_val)
                for sub_key, sub_val in typed_map.items()
            }
            continue
        result[key] = _normalize_strict_schema_node(value)

    if result.get("type") == "object" or "properties" in result:
        result["additionalProperties"] = False
        props = result.get("properties")
        if isinstance(props, dict):
            typed_props = cast("dict[str, object]", props)
            result["required"] = list(typed_props.keys())
    return result


def export_strict_planner_schema() -> dict[str, object]:
    """Export PlannerProposalSchema as a strict JSON Schema compatible with Codex outputSchema."""
    raw_schema = PlannerProposalSchema.model_json_schema()
    normalized = _normalize_strict_schema_node(raw_schema)
    return cast("dict[str, object]", normalized)


def compute_plan_hash(proposal: PlannerProposalSchema) -> str:
    """Compute a deterministic SHA-256 digest of a canonical PlannerProposalSchema."""
    payload = proposal.model_dump(by_alias=True, mode="json")
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return f"sha256:{hashlib.sha256(encoded).hexdigest()}"


def _first_fenced_json_object(pattern: re.Pattern[str], raw_text: str) -> str | None:
    """Return the first fenced block matching pattern that parses as a JSON object."""
    for match in pattern.finditer(raw_text):
        candidate = match.group(1).strip()
        if not candidate.startswith("{"):
            continue
        try:
            parsed_obj: object = json.loads(candidate)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed_obj, dict):
            return candidate
    return None


def _extract_json_object_text(raw_text: str) -> str:
    """Extract raw JSON object text from plain JSON, fenced markdown, or mixed prose."""
    stripped = raw_text.strip()
    if stripped.startswith("{"):
        return stripped

    explicit = _first_fenced_json_object(_EXPLICIT_FENCED_JSON_RE, raw_text)
    if explicit is not None:
        return explicit

    generic = _first_fenced_json_object(_GENERIC_FENCED_RE, raw_text)
    if generic is not None:
        return generic

    start = raw_text.find("{")
    if start == -1:
        raise WorkflowInvalidError("Planner output does not contain a JSON object")

    decoder = json.JSONDecoder()
    try:
        parsed_obj, end_idx = decoder.raw_decode(raw_text, idx=start)
    except json.JSONDecodeError as exc:
        raise WorkflowInvalidError(f"Invalid planner JSON syntax: {exc}") from exc
    if not isinstance(parsed_obj, dict):
        raise WorkflowInvalidError("Planner output JSON root must be an object")
    return raw_text[start:end_idx]


def extract_planner_proposal_json(raw_text: str) -> PlannerProposalSchema:
    """Parse bounded planner output text into a strict PlannerProposalSchema without execution."""
    if len(raw_text.encode("utf-8")) > MAX_WORKFLOW_BYTES:
        raise WorkflowInvalidError(
            f"Planner proposal payload exceeds maximum size of {MAX_WORKFLOW_BYTES} bytes"
        )

    json_text = _extract_json_object_text(raw_text)
    try:
        parsed: object = json.loads(json_text)
    except json.JSONDecodeError as exc:
        raise WorkflowInvalidError(f"Invalid planner JSON syntax: {exc}") from exc

    if not isinstance(parsed, dict):
        raise WorkflowInvalidError("Planner output JSON root must be an object")

    try:
        return PlannerProposalSchema.model_validate(parsed)
    except PydanticValidationError as exc:
        raise WorkflowInvalidError(
            "Planner proposal failed strict schema validation",
            details={"errors": exc.errors()},
        ) from exc


def _write_overlaps_denied(
    write_paths: Sequence[str],
    denied_paths: AbstractSet[str],
) -> bool:
    """Return True if any write_paths pattern explicitly overlaps policy denied_paths."""
    for write_pat in write_paths:
        norm_w = normalize_scope_pattern(write_pat)
        for denied_pat in denied_paths:
            norm_d = normalize_scope_pattern(denied_pat)
            if "/" not in norm_d and "**" not in norm_d:
                if "/" not in norm_w or norm_w.startswith("**/"):
                    if scopes_overlap((norm_w,), (norm_d,)):
                        return True
                    continue
                tail = norm_w.rsplit("/", 1)[-1]
                if tail == norm_d or (
                    not any(ch in "*?[" for ch in tail) and PurePosixPath(tail).full_match(norm_d)
                ):
                    return True
                continue
            if scopes_overlap((norm_w,), (norm_d,)):
                return True
    return False


def validate_planner_proposal(
    proposal: PlannerProposalSchema,
    policy: EffectivePolicy,
    known_gates: AbstractSet[str] = BUILT_IN_GATE_NAMES,
    goal_criteria: tuple[str, ...] = (),
    allow_native_delegation: bool = False,
    allow_scope_overlap_override: bool = False,
) -> WorkflowValidationResult:
    """Deterministically validate a planner proposal against DAG, scope, gate, and policy rules."""
    dag_result = validate_workflow_definition(
        proposal.workflow,
        known_gates=known_gates,
        allow_code_condition=True,
    )
    errors = list(dag_result.errors)
    warnings = list(dag_result.warnings)
    plan_hash = compute_plan_hash(proposal)

    if proposal.workflow.policy.allow_scope_overlap_override and not allow_scope_overlap_override:
        errors.append(
            WorkflowValidationIssue(
                code="POLICY_OVERLAP_OVERRIDE_DENIED",
                severity="error",
                path="workflow.policy.allowScopeOverlapOverride",
                message="Planner cannot enable allowScopeOverlapOverride when disallowed by policy",
            )
        )

    proposed_profile = proposal.workflow.policy.approval_profile
    if (
        proposed_profile is not None
        and _APPROVAL_STRICTNESS[proposed_profile] < _APPROVAL_STRICTNESS[policy.approval_profile]
    ):
        errors.append(
            WorkflowValidationIssue(
                code="POLICY_PROFILE_WEAKENED",
                severity="error",
                path="workflow.policy.approvalProfile",
                message=(
                    f"Planner cannot weaken approvalProfile '{proposed_profile.value}' below "
                    f"effective policy '{policy.approval_profile.value}'"
                ),
            )
        )

    criterion_gate_map: dict[str, set[str]] = {}
    for gm_idx, mapping in enumerate(proposal.gate_mapping):
        bucket = criterion_gate_map.setdefault(mapping.criterion_id, set())
        for gate_id in mapping.gate_ids:
            if gate_id not in known_gates:
                errors.append(
                    WorkflowValidationIssue(
                        code="UNKNOWN_GATE",
                        severity="error",
                        path=f"gateMapping[{gm_idx}].gateIds",
                        message=(
                            f"Unknown gate '{gate_id}' in gateMapping for criterion "
                            f"'{mapping.criterion_id}'"
                        ),
                    )
                )
            else:
                bucket.add(gate_id)

    mapped_criteria: set[str] = {cid for cid, gates in criterion_gate_map.items() if len(gates) > 0}

    # Planner-proposed autonomous-readonly must deny write tasks even under writable projects.
    effective_allow_write = policy.allow_write and (
        proposed_profile is not ApprovalProfile.AUTONOMOUS_READONLY
    )

    for idx, task in enumerate(proposal.workflow.tasks):
        base_path = f"workflow.tasks[{idx}]"
        if not effective_allow_write and task.scope.workspace_mode is WorkspaceMode.ISOLATED_WRITE:
            errors.append(
                WorkflowValidationIssue(
                    code="POLICY_DENIED_WRITE_TASK",
                    severity="error",
                    path=f"{base_path}.scope.workspaceMode",
                    message=(
                        f"Task '{task.logical_key}' requests isolated-write mode, which is denied "
                        "by effective read-only policy"
                    ),
                    task_key=task.logical_key,
                )
            )

        if task.scope.write_paths and policy.denied_paths:
            try:
                has_denied_overlap = _write_overlaps_denied(
                    task.scope.write_paths, policy.denied_paths
                )
            except ValueError:
                has_denied_overlap = False
            if has_denied_overlap:
                errors.append(
                    WorkflowValidationIssue(
                        code="SCOPE_VIOLATES_DENIED_PATHS",
                        severity="error",
                        path=f"{base_path}.scope.writePaths",
                        message=(
                            f"Task '{task.logical_key}' writePaths overlap policy denied paths"
                        ),
                        task_key=task.logical_key,
                    )
                )

        if task.scope.workspace_mode is WorkspaceMode.ISOLATED_WRITE and "scope" not in task.gates:
            errors.append(
                WorkflowValidationIssue(
                    code="MISSING_MANDATORY_SCOPE_GATE",
                    severity="error",
                    path=f"{base_path}.gates",
                    message=(
                        f"Writer task '{task.logical_key}' in isolated-write mode must include "
                        "'scope' gate"
                    ),
                    task_key=task.logical_key,
                )
            )

        if task.native_delegation.allowed and not allow_native_delegation:
            errors.append(
                WorkflowValidationIssue(
                    code="POLICY_NATIVE_DELEGATION_DENIED",
                    severity="error",
                    path=f"{base_path}.nativeDelegation.allowed",
                    message=(
                        f"Task '{task.logical_key}' enables nativeDelegation when disabled "
                        "by policy"
                    ),
                    task_key=task.logical_key,
                )
            )

        for ac_idx, criterion in enumerate(task.acceptance_criteria):
            gates_for_criterion = set(criterion.gate_ids) | criterion_gate_map.get(
                criterion.id, set()
            )
            if not gates_for_criterion:
                errors.append(
                    WorkflowValidationIssue(
                        code="UNMAPPED_ACCEPTANCE_CRITERION",
                        severity="error",
                        path=f"{base_path}.acceptanceCriteria[{ac_idx}]",
                        message=(
                            f"Acceptance criterion '{criterion.id}' on task '{task.logical_key}' "
                            "must map to at least one gate"
                        ),
                        task_key=task.logical_key,
                    )
                )
            else:
                mapped_criteria.add(criterion.id)

    for criterion_id in goal_criteria:
        if criterion_id not in mapped_criteria:
            errors.append(
                WorkflowValidationIssue(
                    code="CRITERIA_DROPPED",
                    severity="error",
                    path="gateMapping",
                    message=(
                        f"Required goal acceptance criterion '{criterion_id}' is missing or "
                        "unmapped in planner proposal"
                    ),
                )
            )

    return WorkflowValidationResult(
        valid=not errors,
        errors=tuple(errors),
        warnings=tuple(warnings),
        topo_order=dag_result.topo_order,
        layers=dag_result.layers,
        definition_hash=plan_hash,
    )
