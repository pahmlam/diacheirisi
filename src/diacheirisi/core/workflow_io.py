"""Safe size-bounded YAML and JSON import/export helpers for WorkflowDefinition."""

import json
from typing import Literal, cast

import yaml
from pydantic import ValidationError as PydanticValidationError

from diacheirisi.schemas.errors import WorkflowInvalidError
from diacheirisi.schemas.workflow import WorkflowDefinition

MAX_WORKFLOW_BYTES = 512 * 1024
_MAX_YAML_DEPTH = 32
_MAX_YAML_NODES = 10_000
_ALLOWED_YAML_TAGS: frozenset[str] = frozenset(
    {
        "tag:yaml.org,2002:map",
        "tag:yaml.org,2002:seq",
        "tag:yaml.org,2002:str",
        "tag:yaml.org,2002:int",
        "tag:yaml.org,2002:float",
        "tag:yaml.org,2002:bool",
        "tag:yaml.org,2002:null",
    }
)


def _inspect_yaml_node(
    node: yaml.Node,
    *,
    depth: int,
    active_ids: set[int],
    counter: list[int],
) -> None:
    """Validate YAML AST nodes against custom tags, cycles, alias bombs, and deep nesting."""
    if depth > _MAX_YAML_DEPTH:
        raise WorkflowInvalidError(
            f"YAML workflow exceeds maximum nesting depth ({_MAX_YAML_DEPTH})"
        )
    node_id = id(node)
    if node_id in active_ids:
        raise WorkflowInvalidError("Recursive YAML anchors/aliases are forbidden")
    counter[0] += 1
    if counter[0] > _MAX_YAML_NODES:
        raise WorkflowInvalidError("YAML workflow exceeds maximum node/alias expansion limit")
    if node.tag not in _ALLOWED_YAML_TAGS:
        raise WorkflowInvalidError(f"Unsupported YAML tag '{node.tag}' is forbidden")

    if isinstance(node, yaml.SequenceNode):
        active_ids.add(node_id)
        for child in node.value:
            _inspect_yaml_node(child, depth=depth + 1, active_ids=active_ids, counter=counter)
        active_ids.remove(node_id)
    elif isinstance(node, yaml.MappingNode):
        active_ids.add(node_id)
        for key_node, val_node in node.value:
            _inspect_yaml_node(key_node, depth=depth + 1, active_ids=active_ids, counter=counter)
            _inspect_yaml_node(val_node, depth=depth + 1, active_ids=active_ids, counter=counter)
        active_ids.remove(node_id)


def _parse_safe_yaml(raw_text: str) -> object:
    """Compose and safely load a YAML workflow without custom tags or anchor bombs."""
    try:
        loader = yaml.SafeLoader(raw_text)
        root_node = loader.get_single_node()
    except yaml.YAMLError as exc:
        raise WorkflowInvalidError(f"Invalid YAML workflow syntax: {exc}") from exc
    if root_node is None:
        raise WorkflowInvalidError("Workflow YAML document cannot be empty")
    _inspect_yaml_node(root_node, depth=1, active_ids=set(), counter=[0])
    try:
        return yaml.load(raw_text, Loader=yaml.SafeLoader)
    except yaml.YAMLError as exc:
        raise WorkflowInvalidError(f"Failed to load YAML workflow: {exc}") from exc


def import_workflow_text(
    raw_text: str,
    *,
    fmt: Literal["json", "yaml"] = "yaml",
) -> WorkflowDefinition:
    """Parse bounded JSON or safe YAML text into a strict WorkflowDefinition."""
    if len(raw_text.encode("utf-8")) > MAX_WORKFLOW_BYTES:
        raise WorkflowInvalidError(
            f"Workflow payload exceeds maximum size of {MAX_WORKFLOW_BYTES} bytes"
        )
    if fmt == "json":
        try:
            parsed: object = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            raise WorkflowInvalidError(f"Invalid JSON workflow syntax: {exc}") from exc
    else:
        parsed = _parse_safe_yaml(raw_text)

    if not isinstance(parsed, dict):
        raise WorkflowInvalidError("Workflow root payload must be a JSON/YAML object")
    typed_dict = cast("dict[object, object]", parsed)
    if any(not isinstance(k, str) for k in typed_dict):
        raise WorkflowInvalidError("Workflow mapping keys must all be strings")

    try:
        return WorkflowDefinition.model_validate(typed_dict)
    except PydanticValidationError as exc:
        raise WorkflowInvalidError(
            "Workflow definition failed schema validation",
            details={"errors": exc.errors()},
        ) from exc


def export_workflow_json(definition: WorkflowDefinition) -> str:
    """Serialize a WorkflowDefinition as deterministic camelCase JSON."""
    return json.dumps(definition.model_dump(by_alias=True, mode="json"), sort_keys=True, indent=2)


def export_workflow_yaml(definition: WorkflowDefinition) -> str:
    """Serialize a WorkflowDefinition as deterministic camelCase YAML via SafeDumper."""
    payload = definition.model_dump(by_alias=True, mode="json")
    return yaml.dump(payload, Dumper=yaml.SafeDumper, sort_keys=True, allow_unicode=True)
