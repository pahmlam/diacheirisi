"""Versioned InputEnvelope prompt rendering and untrusted AgentResultContract parsing."""

from __future__ import annotations

import hashlib
import json
import re
from typing import cast

from pydantic import ValidationError as PydanticValidationError

from diacheirisi.schemas.domain import AgentResultContract, InputEnvelope, TaskContract

PROMPT_TEMPLATE_VERSION = "p1-v1"
_PROMPT_TEMPLATE_BODY = (
    "Task: {title}\n"
    "Task ID: {task_id} (rev {task_revision})\n"
    "Base SHA: {base_sha}\n"
    "Workspace Mode: {workspace_mode}\n"
    "Allowed Write Paths: {write_paths}\n"
    "Denied Paths: {denied_paths}\n"
    "Role Instructions:\n{role_instructions}\n\n"
    "Objective:\n{objective}\n\n"
    "When finished, summarize your changes and optionally emit a JSON block matching "
    "AgentResultContract."
)
PROMPT_TEMPLATE_HASH = f"sha256:{hashlib.sha256(_PROMPT_TEMPLATE_BODY.encode('utf-8')).hexdigest()}"

_JSON_BLOCK_RE = re.compile(r"```json\s*(\{.*?\})\s*```", re.DOTALL)


def build_input_envelope(
    contract: TaskContract,
    *,
    base_sha: str,
    goal_summary: str,
    role_instructions: str = "Execute the task strictly within the allowed writePaths.",
    reference_commands: tuple[str, ...] = (),
    handoff_summary: str | None = None,
) -> InputEnvelope:
    """Construct a strict InputEnvelope (Spec §11.1) for dispatching a task attempt."""
    return InputEnvelope(
        task_id=contract.id,
        task_revision=contract.revision,
        goal_summary=goal_summary,
        role_instructions=role_instructions,
        objective=contract.objective,
        scope=contract.scope,
        base_sha=base_sha,
        inputs=contract.inputs,
        reference_commands=reference_commands,
        handoff_summary=handoff_summary,
        template_version=PROMPT_TEMPLATE_VERSION,
        template_hash=PROMPT_TEMPLATE_HASH,
    )


def render_prompt_text(envelope: InputEnvelope) -> str:
    """Render an InputEnvelope into deterministic prompt text for Codex turn/start."""
    write_str = ", ".join(envelope.scope.write_paths) if envelope.scope.write_paths else "(none)"
    denied_str = ", ".join(envelope.scope.denied_paths) if envelope.scope.denied_paths else "(none)"
    rendered = _PROMPT_TEMPLATE_BODY.format(
        title=envelope.goal_summary,
        task_id=envelope.task_id,
        task_revision=envelope.task_revision,
        base_sha=envelope.base_sha,
        workspace_mode=envelope.scope.workspace_mode.value,
        write_paths=write_str,
        denied_paths=denied_str,
        role_instructions=envelope.role_instructions,
        objective=envelope.objective,
    )
    if envelope.handoff_summary:
        rendered = f"{rendered}\n\nHandoff Context:\n{envelope.handoff_summary}"
    return rendered


def parse_agent_result_contract(
    raw_text: str,
) -> tuple[AgentResultContract | None, str | None]:
    """Attempt to parse an untrusted AgentResultContract from agent output text."""
    candidate_json: str | None = None
    match = _JSON_BLOCK_RE.search(raw_text)
    if match is not None:
        candidate_json = match.group(1)
    else:
        stripped = raw_text.strip()
        if stripped.startswith("{") and stripped.endswith("}"):
            candidate_json = stripped

    if candidate_json is None:
        return None, None

    try:
        parsed: object = json.loads(candidate_json)
    except ValueError as exc:
        return None, f"Invalid JSON in AgentResultContract: {exc}"

    if not isinstance(parsed, dict):
        return None, "AgentResultContract payload must be a JSON object"

    typed = cast("dict[object, object]", parsed)
    try:
        contract = AgentResultContract.model_validate({str(k): v for k, v in typed.items()})
    except PydanticValidationError as exc:
        return None, f"AgentResultContract schema validation failed: {exc.error_count()} errors"
    return contract, None
