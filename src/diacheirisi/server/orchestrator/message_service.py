"""Basic run/task message bus for BLOCKER, QUESTION, ANSWER, and CONTRACT_CHANGED (§5.5)."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime

from diacheirisi.core.messages import extract_messages_from_contract, validate_recipient_scope
from diacheirisi.core.redaction import redact_text
from diacheirisi.schemas.api import FollowUpTurnRequest, SendMessageRequest, SteerTurnRequest
from diacheirisi.schemas.domain import AgentResultContract
from diacheirisi.schemas.enums import (
    MessageDeliveryState,
    MessageTrustLevel,
    MessageType,
    Severity,
    TurnStatus,
)
from diacheirisi.schemas.errors import (
    DiacheirisiError,
    NotFoundError,
    UnknownOutcomeError,
    ValidationError,
)
from diacheirisi.schemas.events import EventEnvelope, EventScope
from diacheirisi.schemas.messages import MessageView
from diacheirisi.server.orchestrator._run_views import to_message_view
from diacheirisi.server.orchestrator._turn_controls import TurnControlService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.messages import MessageRecord, MessageRepository
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.settings import SettingsRepository
from diacheirisi.store.repos.tasks import AttemptRecord, TaskRecord, TaskRepository


class MessageBusService:
    """Routes BLOCKER, QUESTION, ANSWER, and CONTRACT_CHANGED messages with delivery tracking."""

    def __init__(
        self,
        *,
        db: Database,
        projects_repo: ProjectRepository,
        tasks_repo: TaskRepository,
        messages_repo: MessageRepository,
        runtime_repo: RuntimeRepository,
        settings_repo: SettingsRepository,
        audit_repo: AuditRepository,
        broker: EventBroker,
        turn_controls: TurnControlService,
        invalidate_downstream_cb: Callable[
            [str, Sequence[str], Sequence[str], str, str | None], Awaitable[object]
        ]
        | None = None,
    ) -> None:
        """Initialize MessageBusService with persistence, turn controls, and invalidation hook."""
        self._db = db
        self._projects_repo = projects_repo
        self._tasks_repo = tasks_repo
        self._messages_repo = messages_repo
        self._runtime_repo = runtime_repo
        self._settings_repo = settings_repo
        self._audit_repo = audit_repo
        self._broker = broker
        self._turn_controls = turn_controls
        self._invalidate_downstream_cb = invalidate_downstream_cb

    def set_invalidate_downstream_cb(
        self,
        cb: Callable[[str, Sequence[str], Sequence[str], str, str | None], Awaitable[object]],
    ) -> None:
        """Bind ReplanService.invalidate_downstream callback after wiring."""
        self._invalidate_downstream_cb = cb

    async def extract_from_agent_contract(
        self,
        *,
        task: TaskRecord,
        attempt: AttemptRecord,
        contract: AgentResultContract,
    ) -> list[MessageRecord]:
        """Extract untrusted BLOCKER and QUESTION records from AgentResultContract."""
        extracted = extract_messages_from_contract(contract)
        if not extracted:
            return []

        now = datetime.now(UTC)
        created: list[MessageRecord] = []
        emitted: list[EventEnvelope] = []
        async with self._db.write_tx() as tx:
            for msg_type, raw_text in extracted:
                rec = await self._messages_repo.create_message(
                    tx,
                    run_id=task.run_id,
                    producer_ref=attempt.id,
                    recipient_scope="user",
                    task_id=task.id,
                    attempt_id=attempt.id,
                    msg_type=msg_type.value,
                    content={"text": redact_text(raw_text)},
                    trust_level=MessageTrustLevel.UNTRUSTED_AGENT.value,
                    sensitivity="redacted",
                    state=MessageDeliveryState.PENDING.value,
                    now=now,
                )
                created.append(rec)
                env = await self._broker.emit_in_tx(
                    tx,
                    event_type="message.created",
                    source="orchestrator.messages",
                    scope=EventScope(
                        project_id=task.project_id,
                        run_id=task.run_id,
                        task_id=task.id,
                        attempt_id=attempt.id,
                    ),
                    payload={
                        "messageId": rec.id,
                        "type": rec.type,
                        "trustLevel": rec.trust_level,
                        "recipientScope": rec.recipient_scope,
                    },
                    severity=(
                        Severity.WARNING if msg_type is MessageType.BLOCKER else Severity.INFO
                    ),
                )
                if env is not None:
                    emitted.append(env)
        for env in emitted:
            self._broker.publish_envelope(env)
        return created

    async def list_messages(
        self,
        run_id: str,
        *,
        task_id: str | None = None,
        msg_type: MessageType | None = None,
        state: MessageDeliveryState | None = None,
    ) -> list[MessageView]:
        """List message bus records for run_id matching optional filters."""
        run = await self._projects_repo.get_run(run_id)
        if run is None:
            raise NotFoundError(f"Workflow run '{run_id}' not found")
        records = await self._messages_repo.list_messages(
            run_id,
            task_id=task_id,
            msg_type=None if msg_type is None else msg_type.value,
            state=None if state is None else state.value,
        )
        return [to_message_view(r) for r in records]

    async def send_message(
        self,
        run_id: str,
        req: SendMessageRequest,
        *,
        actor: str,
    ) -> MessageView:
        """Validate scope, persist message, handle CONTRACT_CHANGED invalidation, or deliver."""
        run = await self._projects_repo.get_run(run_id)
        if run is None:
            raise NotFoundError(f"Workflow run '{run_id}' not found")

        tasks = await self._tasks_repo.list_tasks(run_id=run_id)
        allowed_task_ids = {t.id for t in tasks}
        if not validate_recipient_scope(req.recipient_scope, allowed_task_ids=allowed_task_ids):
            raise ValidationError(
                f"Invalid recipientScope '{req.recipient_scope}' for run '{run_id}'",
                details={"recipientScope": req.recipient_scope},
            )

        recipient_task_id = req.recipient_task_id
        if recipient_task_id is None:
            if req.recipient_scope.startswith("task:"):
                recipient_task_id = req.recipient_scope.removeprefix("task:")
            elif req.recipient_scope.startswith("downstream:"):
                recipient_task_id = req.recipient_scope.removeprefix("downstream:")
        elif recipient_task_id not in allowed_task_ids:
            raise ValidationError(
                f"recipientTaskId '{recipient_task_id}' does not belong to run '{run_id}'"
            )

        if req.task_id is not None and req.task_id not in allowed_task_ids:
            raise ValidationError(f"taskId '{req.task_id}' does not belong to run '{run_id}'")

        if req.reply_to_message_id is not None:
            orig = await self._messages_repo.get_message(req.reply_to_message_id)
            if orig is None or orig.run_id != run_id:
                raise NotFoundError(
                    f"Replied message '{req.reply_to_message_id}' not found in run '{run_id}'"
                )
            if recipient_task_id is None and orig.task_id is not None:
                recipient_task_id = orig.task_id

        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            msg_rec = await self._messages_repo.create_message(
                tx,
                run_id=run_id,
                producer_ref=actor,
                recipient_scope=req.recipient_scope,
                recipient_task_id=recipient_task_id,
                task_id=req.task_id,
                msg_type=req.type.value,
                content=req.content,
                artifact_refs=req.artifact_refs,
                trust_level=MessageTrustLevel.USER.value,
                sensitivity="internal",
                reply_to_message_id=req.reply_to_message_id,
                state=MessageDeliveryState.PENDING.value,
                now=now,
            )
            if req.type is MessageType.ANSWER and req.reply_to_message_id is not None:
                await self._messages_repo.update_delivery_state(
                    tx,
                    req.reply_to_message_id,
                    state=MessageDeliveryState.ACKNOWLEDGED.value,
                    now=now,
                )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="message.sent",
                target=msg_rec.id,
                reason=f"{req.type.value} -> {req.recipient_scope}",
            )
            created_env = await self._broker.emit_in_tx(
                tx,
                event_type="message.created",
                source="orchestrator.messages",
                scope=EventScope(
                    project_id=run.project_id,
                    run_id=run.id,
                    task_id=req.task_id or recipient_task_id,
                ),
                payload={
                    "messageId": msg_rec.id,
                    "type": msg_rec.type,
                    "recipientScope": msg_rec.recipient_scope,
                    "replyToMessageId": msg_rec.reply_to_message_id,
                },
            )
        if created_env is not None:
            self._broker.publish_envelope(created_env)

        if req.type is MessageType.CONTRACT_CHANGED:
            async with self._db.write_tx() as tx:
                msg_rec = await self._messages_repo.update_delivery_state(
                    tx, msg_rec.id, state=MessageDeliveryState.SENT.value
                )
            if self._invalidate_downstream_cb is not None:
                changed_tasks = (req.task_id,) if req.task_id is not None else ()
                await self._invalidate_downstream_cb(
                    run.id,
                    changed_tasks,
                    req.artifact_refs,
                    "contract_changed",
                    msg_rec.id,
                )
            return to_message_view(msg_rec)

        if req.type is MessageType.ANSWER:
            msg_rec = await self._deliver_answer(
                msg_rec=msg_rec,
                project_id=run.project_id,
                recipient_task_id=recipient_task_id,
                actor=actor,
            )

        return to_message_view(msg_rec)

    async def _deliver_answer(
        self,
        *,
        msg_rec: MessageRecord,
        project_id: str,
        recipient_task_id: str | None,
        actor: str,
    ) -> MessageRecord:
        """Deliver an ANSWER to a bound idle/active agent thread without blind retry on UNKNOWN."""
        if recipient_task_id is None:
            async with self._db.write_tx() as tx:
                return await self._messages_repo.update_delivery_state(
                    tx, msg_rec.id, state=MessageDeliveryState.SENT.value
                )

        attempts = await self._tasks_repo.list_attempts_for_task(recipient_task_id)
        if not attempts:
            async with self._db.write_tx() as tx:
                return await self._messages_repo.update_delivery_state(
                    tx, msg_rec.id, state=MessageDeliveryState.SENT.value
                )

        latest_att = attempts[-1]
        binding = await self._runtime_repo.get_active_binding_for_attempt(latest_att.id)
        if binding is None:
            async with self._db.write_tx() as tx:
                return await self._messages_repo.update_delivery_state(
                    tx, msg_rec.id, state=MessageDeliveryState.SENT.value
                )

        answer_raw = msg_rec.content.get("text")
        answer_text = (
            answer_raw
            if isinstance(answer_raw, str) and answer_raw.strip()
            else json.dumps(msg_rec.content, sort_keys=True)
        )
        prompt = f"Answer to your question:\n{answer_text}"

        estop = await self._settings_repo.get_emergency_stop()
        turns = await self._runtime_repo.list_turns_for_attempt(latest_att.id)
        active_turn = next(
            (
                t
                for t in reversed(turns)
                if t.normalized_status in {TurnStatus.START_REQUESTED, TurnStatus.IN_PROGRESS}
                and t.codex_turn_id is not None
            ),
            None,
        )

        delivery_state = MessageDeliveryState.SENT
        delivery_error: str | None = None
        if estop.active:
            delivery_state = MessageDeliveryState.FAILED
            delivery_error = "Emergency stop is active; cannot deliver message to runtime thread"
        elif active_turn is not None and active_turn.codex_turn_id is not None:
            try:
                await self._turn_controls.steer_attempt(
                    latest_att.id,
                    SteerTurnRequest(
                        expected_turn_id=active_turn.codex_turn_id,
                        prompt=prompt,
                    ),
                    actor=actor,
                )
            except UnknownOutcomeError as exc:
                # Spec §5.5: record UNKNOWN without blind retry.
                delivery_state = MessageDeliveryState.UNKNOWN
                delivery_error = exc.message
            except DiacheirisiError as exc:
                delivery_state = MessageDeliveryState.FAILED
                delivery_error = exc.message
        else:
            try:
                await self._turn_controls.follow_up_attempt(
                    latest_att.id,
                    FollowUpTurnRequest(prompt=prompt),
                    actor=actor,
                    emergency_stop_active=estop.active,
                )
            except UnknownOutcomeError as exc:
                delivery_state = MessageDeliveryState.UNKNOWN
                delivery_error = exc.message
            except DiacheirisiError as exc:
                delivery_state = MessageDeliveryState.FAILED
                delivery_error = exc.message

        async with self._db.write_tx() as tx:
            updated = await self._messages_repo.update_delivery_state(
                tx,
                msg_rec.id,
                state=delivery_state.value,
                delivery_attempt_id=latest_att.id,
                delivery_error=delivery_error,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type=(
                    "message.delivered"
                    if delivery_state is MessageDeliveryState.SENT
                    else "message.delivery_failed"
                ),
                source="orchestrator.messages",
                scope=EventScope(
                    project_id=project_id,
                    run_id=msg_rec.run_id,
                    task_id=recipient_task_id,
                    attempt_id=latest_att.id,
                ),
                payload={
                    "messageId": updated.id,
                    "state": updated.state,
                    "deliveryAttemptId": latest_att.id,
                    "error": delivery_error,
                },
                severity=(
                    Severity.INFO
                    if delivery_state is MessageDeliveryState.SENT
                    else Severity.WARNING
                ),
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return updated
