"""Phase 3 basic message bus view schema (Spec §11.3)."""

from diacheirisi.schemas._base import StrictCamelModel, UtcDatetime
from diacheirisi.schemas.enums import MessageDeliveryState, MessageTrustLevel, MessageType


class MessageView(StrictCamelModel):
    """Persisted message bus record for BLOCKER, QUESTION, ANSWER, and CONTRACT_CHANGED."""

    id: str
    run_id: str
    producer_ref: str
    recipient_scope: str
    recipient_task_id: str | None = None
    task_id: str | None = None
    attempt_id: str | None = None
    type: MessageType
    content: dict[str, object]
    artifact_refs: tuple[str, ...] = ()
    trust_level: MessageTrustLevel
    sensitivity: str = "internal"
    correlation_id: str | None = None
    reply_to_message_id: str | None = None
    state: MessageDeliveryState
    delivery_attempt_id: str | None = None
    delivery_error: str | None = None
    expires_at: UtcDatetime | None = None
    created_at: UtcDatetime
    updated_at: UtcDatetime
