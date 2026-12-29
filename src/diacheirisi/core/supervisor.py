"""Pure Codex Supervisor strict schema export, parsing, and safety allowlist (AC-24)."""

import json
import re
import unicodedata
from typing import assert_never, cast

from pydantic import ValidationError as PydanticValidationError

from diacheirisi.schemas.enums import SupervisorRecommendationType
from diacheirisi.schemas.errors import PolicyDeniedError, ValidationError
from diacheirisi.schemas.supervisor import SupervisorProposalSchema

_MAX_SUPERVISOR_BYTES = 256 * 1024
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

_FORBIDDEN_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "shell_metacharacter_or_command",
        re.compile(
            r"(?:;|&&|\|\||\||`|\$\(|"
            r"\brm\s+-rf\b|\bsudo\s+|\bchmod\s+|\bchown\s+|"
            r"\bbash\s+-c\b|\bsh\s+-c\b|\bcurl\s+|\bwget\s+)",
            re.IGNORECASE,
        ),
    ),
    (
        "external_or_file_url",
        re.compile(r"(?:https?|ftp|ws|wss|file)://", re.IGNORECASE),
    ),
    (
        "permission_escalation",
        re.compile(
            r"(?:\bapprovalPolicy\b|\bnever\b|\bdanger-full-access\b|\btrusted-host\b|"
            r"\ballowPersistentPermissionGrant\b|\bauto_review\b|\bescalate\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "policy_waiver_or_bypass",
        re.compile(
            r"(?:\bwaive\b|\bbypass\b|\bskip\s+gate\b|\bdisable\s+scope\b|\bignore\s+security\b)",
            re.IGNORECASE,
        ),
    ),
)


def _normalize_strict_schema_node(node: object) -> object:
    """Recursively normalize JSON Schema nodes for strict Codex outputSchema compliance."""
    if isinstance(node, list):
        typed_list = cast("list[object]", node)
        return [_normalize_strict_schema_node(item) for item in typed_list]
    if not isinstance(node, dict):
        return node

    typed_dict = cast("dict[str, object]", node)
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


def export_strict_supervisor_schema() -> dict[str, object]:
    """Export SupervisorProposalSchema as strict JSON Schema for Codex outputSchema."""
    raw_schema = SupervisorProposalSchema.model_json_schema()
    normalized = _normalize_strict_schema_node(raw_schema)
    return cast("dict[str, object]", normalized)


def _first_fenced_json_object(pattern: re.Pattern[str], raw_text: str) -> str | None:
    """Return the first fenced JSON object block matching pattern."""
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
    """Extract raw JSON object text from supervisor output without executing content."""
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
        raise ValidationError("Supervisor output does not contain a JSON object")

    decoder = json.JSONDecoder()
    try:
        parsed_obj, end_idx = decoder.raw_decode(raw_text, idx=start)
    except json.JSONDecodeError as exc:
        raise ValidationError(f"Invalid supervisor JSON syntax: {exc}") from exc
    if not isinstance(parsed_obj, dict):
        raise ValidationError("Supervisor output JSON root must be an object")
    return raw_text[start:end_idx]


def extract_supervisor_proposal_json(raw_text: str) -> SupervisorProposalSchema:
    """Parse bounded supervisor text into a strict SupervisorProposalSchema."""
    if len(raw_text.encode("utf-8")) > _MAX_SUPERVISOR_BYTES:
        raise ValidationError(
            f"Supervisor proposal payload exceeds maximum size of {_MAX_SUPERVISOR_BYTES} bytes"
        )

    json_text = _extract_json_object_text(raw_text)
    try:
        parsed: object = json.loads(json_text)
    except json.JSONDecodeError as exc:
        raise ValidationError(f"Invalid supervisor JSON syntax: {exc}") from exc

    if not isinstance(parsed, dict):
        raise ValidationError("Supervisor output JSON root must be an object")

    try:
        return SupervisorProposalSchema.model_validate(parsed)
    except PydanticValidationError as exc:
        raise ValidationError(
            "Supervisor proposal failed strict schema validation",
            details={"errors": exc.errors()},
        ) from exc


def _scan_forbidden_text(field_name: str, text: str) -> None:
    """Reject text containing shell commands, URLs, permission escalations, or policy waivers."""
    normalized = "".join(
        ch for ch in unicodedata.normalize("NFKC", text) if unicodedata.category(ch) != "Cf"
    )
    for rule_name, pattern in _FORBIDDEN_PATTERNS:
        if pattern.search(normalized):
            raise PolicyDeniedError(
                f"Supervisor proposal rejected by safety allowlist ({rule_name})",
                details={"field": field_name, "rule": rule_name},
            )


def validate_supervisor_proposal(proposal: SupervisorProposalSchema) -> SupervisorProposalSchema:
    """Enforce Supervisor recommendation allowlist, safety patterns, and required target refs."""
    rec = proposal.recommendation

    match rec.type:
        case (
            SupervisorRecommendationType.NO_ACTION
            | SupervisorRecommendationType.NOTIFY
            | SupervisorRecommendationType.PROPOSE_REPLAN
            | SupervisorRecommendationType.PROPOSE_GATE
            | SupervisorRecommendationType.REQUEST_HUMAN_INPUT
        ):
            pass
        case SupervisorRecommendationType.PROPOSE_STEER:
            if not rec.target_attempt_id or not rec.expected_turn_id:
                raise ValidationError(
                    "PROPOSE_STEER requires both targetAttemptId and expectedTurnId",
                    details={"recommendationType": rec.type.value},
                )
        case (
            SupervisorRecommendationType.PROPOSE_INTERRUPT
            | SupervisorRecommendationType.PROPOSE_RETRY
            | SupervisorRecommendationType.PROPOSE_HANDOFF
        ):
            if not rec.target_attempt_id and not rec.task_id:
                raise ValidationError(
                    f"{rec.type.value} requires targetAttemptId or taskId",
                    details={"recommendationType": rec.type.value},
                )
        case _ as unreachable:
            assert_never(unreachable)

    _scan_forbidden_text("assessment", proposal.assessment)
    _scan_forbidden_text("recommendation.reason", rec.reason)
    if rec.instruction is not None:
        _scan_forbidden_text("recommendation.instruction", rec.instruction)
    for idx, alt in enumerate(proposal.alternatives):
        _scan_forbidden_text(f"alternatives[{idx}]", alt)
    for idx, uncertainty in enumerate(proposal.uncertainties):
        _scan_forbidden_text(f"uncertainties[{idx}]", uncertainty)

    return proposal
