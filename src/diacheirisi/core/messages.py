"""Pure message bus scope validation, contract extraction, and invalidation rules (Spec §11.3)."""

from collections.abc import Set as AbstractSet

from diacheirisi.schemas.domain import AgentResultContract
from diacheirisi.schemas.enums import MessageType


def validate_recipient_scope(
    recipient_scope: str,
    *,
    allowed_task_ids: AbstractSet[str],
) -> bool:
    """Validate that a message recipient scope targets user, planner, or a task in the run DAG."""
    if recipient_scope in {"user", "planner"}:
        return True
    if recipient_scope.startswith("task:"):
        target_id = recipient_scope.removeprefix("task:")
        return bool(target_id) and target_id in allowed_task_ids
    if recipient_scope.startswith("downstream:"):
        target_id = recipient_scope.removeprefix("downstream:")
        return bool(target_id) and target_id in allowed_task_ids
    return False


def extract_messages_from_contract(
    contract: AgentResultContract,
) -> tuple[tuple[MessageType, str], ...]:
    """Extract untrusted BLOCKER and QUESTION messages from an AgentResultContract."""
    extracted: list[tuple[MessageType, str]] = []
    for blocker in contract.blockers:
        text = blocker.strip()
        if text:
            extracted.append((MessageType.BLOCKER, text))
    for question in contract.open_questions:
        text = question.strip()
        if text:
            extracted.append((MessageType.QUESTION, text))
    return tuple(extracted)


def should_trigger_invalidation(msg_type: MessageType) -> bool:
    """Return True iff the message type requires downstream STALE invalidation."""
    return msg_type is MessageType.CONTRACT_CHANGED
