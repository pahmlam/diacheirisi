"""Runtime approval interception, fail-closed policy enforcement, and decision dispatch."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import cast

import structlog

from diacheirisi.codex_adapter.protocol import (
    CodingRuntimeAdapter,
    Decision,
    RuntimeEvent,
    RuntimeRequestRef,
)
from diacheirisi.core.policy import (
    KNOWN_APPROVAL_METHODS,
    EffectivePolicy,
    evaluate_approval_request,
)
from diacheirisi.core.state_machines import transition_approval
from diacheirisi.schemas.domain import ApprovalRecord, PolicyDecision
from diacheirisi.schemas.enums import (
    ApprovalDecisionChoice,
    ApprovalState,
    PolicyDecisionKind,
    Severity,
)
from diacheirisi.schemas.errors import (
    DiacheirisiError,
    NotFoundError,
    PolicyDeniedError,
    StateConflictError,
    UnknownOutcomeError,
)
from diacheirisi.schemas.events import EventScope
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.repos.approvals import ApprovalRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.settings import SettingsRepository

_LOG = structlog.get_logger(__name__)
_DEFAULT_APPROVAL_TTL_SECONDS = 900


def _as_dict(value: object) -> dict[str, object] | None:
    """Narrow an arbitrary object into a string-keyed dictionary."""
    if not isinstance(value, dict):
        return None
    mapping = cast("dict[object, object]", value)
    return {str(k): v for k, v in mapping.items()}


def _facts_hash(payload: dict[str, object]) -> str:
    """Compute a deterministic SHA-256 hash of approval evaluation facts."""
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return f"sha256:{hashlib.sha256(encoded).hexdigest()}"


class ApprovalService:
    """Manages incoming Codex approval requests with durable decision-before-send safety."""

    def __init__(
        self,
        *,
        db: Database,
        approvals_repo: ApprovalRepository,
        runtime_repo: RuntimeRepository,
        settings_repo: SettingsRepository,
        audit_repo: AuditRepository,
        broker: EventBroker,
        adapter_getter: Callable[[], CodingRuntimeAdapter | None],
        policy_getter: Callable[[str], Awaitable[EffectivePolicy]],
        halt_admission_cb: Callable[[str], None],
    ) -> None:
        """Initialize approval service with persistence, policy, and adapter hooks."""
        self._db = db
        self._approvals_repo = approvals_repo
        self._runtime_repo = runtime_repo
        self._settings_repo = settings_repo
        self._audit_repo = audit_repo
        self._broker = broker
        self._adapter_getter = adapter_getter
        self._policy_getter = policy_getter
        self._halt_admission_cb = halt_admission_cb

        self._pending_refs: dict[str, RuntimeRequestRef] = {}
        self._current_connection_id: str | None = None
        self._current_generation: int = 0

    def bind_connection(self, *, connection_id: str, generation: int) -> None:
        """Bind active runtime connection metadata for persisting new approvals."""
        self._current_connection_id = connection_id
        self._current_generation = generation

    async def handle_server_request(
        self,
        event: RuntimeEvent,
        *,
        account_scope: str,
    ) -> ApprovalRecord | None:
        """Persist an incoming server approval request and enforce fail-closed policy."""
        req_ref = event.request_ref
        if req_ref is None:
            return None
        if req_ref.connection_generation < self._current_generation:
            _LOG.warning(
                "approval.stale_generation_ignored",
                request_gen=req_ref.connection_generation,
                current_gen=self._current_generation,
                method=req_ref.method,
            )
            return None

        if self._current_connection_id is None:
            _LOG.error("approval.no_active_connection", method=req_ref.method)
            return None

        thread_rec = await self._runtime_repo.get_thread_by_codex_id(
            account_scope, req_ref.thread_id
        )
        if thread_rec is None:
            _LOG.warning(
                "approval.unknown_thread",
                codex_thread_id=req_ref.thread_id,
                method=req_ref.method,
            )
            return None

        turn_rec = await self._runtime_repo.get_turn_by_codex_id(thread_rec.id, req_ref.turn_id)
        if turn_rec is None:
            _LOG.warning(
                "approval.unknown_turn",
                thread_id=thread_rec.id,
                codex_turn_id=req_ref.turn_id,
                method=req_ref.method,
            )
            return None

        params = _as_dict(event.payload.get("params")) or {}
        requests_network = bool(params.get("networkAccess", False))
        requests_persistent = bool(
            params.get("scope") == "session" or params.get("persistent", False)
        )
        estop = await self._settings_repo.get_emergency_stop()
        policy = await self._policy_getter(thread_rec.id)
        evaluation = evaluate_approval_request(
            policy,
            req_ref.method,
            emergency_stop_active=estop.active,
            requests_network=requests_network,
            requests_persistent_grant=requests_persistent,
        )

        now = datetime.now(UTC)
        policy_dec = PolicyDecision(
            id=new_ulid("pol"),
            policy_snapshot_hash=evaluation.policy_snapshot_hash,
            actor="system:policy",
            action=f"approval:{req_ref.method}",
            target=turn_rec.id,
            decision=evaluation.decision,
            enforcement=evaluation.enforcement,
            matched_rules=evaluation.matched_rules,
            reason=evaluation.reason,
            created_at=now,
        )
        approval_id = req_ref.occurrence_id
        record = ApprovalRecord(
            id=approval_id,
            connection_generation=req_ref.connection_generation,
            native_request_id=req_ref.native_request_id,
            occurrence_id=req_ref.occurrence_id,
            thread_id=thread_rec.id,
            turn_id=turn_rec.id,
            item_id=req_ref.item_id,
            method=req_ref.method,
            command=req_ref.command,
            cwd=req_ref.cwd,
            available_decisions=req_ref.available_decisions,
            state=ApprovalState.PENDING,
            decision=None,
            policy_decision_id=policy_dec.id,
            reason=evaluation.reason,
            expires_at=now + timedelta(seconds=_DEFAULT_APPROVAL_TTL_SECONDS),
            created_at=now,
            resolved_at=None,
        )

        scope = EventScope(
            thread_id=thread_rec.id,
            turn_id=turn_rec.id,
            item_id=req_ref.item_id,
            connection_generation=req_ref.connection_generation,
        )
        fhash = _facts_hash(
            {
                "method": req_ref.method,
                "requestsNetwork": requests_network,
                "requestsPersistent": requests_persistent,
                "emergencyStop": estop.active,
            }
        )
        async with self._db.write_tx() as tx:
            await self._approvals_repo.cancel_superseded_unknown_approvals(
                tx,
                thread_id=thread_rec.id,
                turn_id=turn_rec.id,
                native_request_id=req_ref.native_request_id,
                method=req_ref.method,
                new_generation=req_ref.connection_generation,
            )
            await self._approvals_repo.save_policy_decision(tx, policy_dec, facts_hash=fhash)
            persisted = await self._approvals_repo.create_approval(
                tx,
                connection_ref=self._current_connection_id,
                record=record,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="approval.requested",
                source="orchestrator.approval",
                scope=scope,
                payload={"approval": persisted.model_dump(by_alias=True, mode="json")},
                severity=Severity.WARNING,
                native_event_id=f"apr:{req_ref.occurrence_id}",
            )
        if env is not None:
            self._broker.publish_envelope(env)

        self._pending_refs[approval_id] = req_ref

        if evaluation.decision is PolicyDecisionKind.DENY:
            if req_ref.method not in KNOWN_APPROVAL_METHODS:
                # Spec §14.2 / WS-7: unknown request schema cannot be safely replied to.
                self._halt_admission_cb(f"Unknown approval request method '{req_ref.method}'")
            return await self._auto_deny(
                persisted,
                req_ref=req_ref,
                reason=evaluation.reason,
                actor="system:policy",
                scope=scope,
            )

        return persisted

    async def _auto_deny(
        self,
        record: ApprovalRecord,
        *,
        req_ref: RuntimeRequestRef,
        reason: str,
        actor: str,
        scope: EventScope,
    ) -> ApprovalRecord:
        """Persist and send an automatic policy denial (never auto-accept)."""
        async with self._db.write_tx() as tx:
            decided = await self._approvals_repo.record_decision(
                tx,
                record.id,
                decision=ApprovalDecisionChoice.DENY,
                reason=reason,
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action="approval.denied",
                target=record.id,
                reason=reason,
            )
        return await self._dispatch_decision_rpc(decided, req_ref=req_ref, scope=scope)

    async def submit_decision(
        self,
        approval_id: str,
        *,
        choice: ApprovalDecisionChoice,
        actor: str,
        reason: str = "",
    ) -> ApprovalRecord:
        """Record a human approval decision in DB before dispatching the RPC response."""
        existing = await self._approvals_repo.get_approval(approval_id)
        if existing is None:
            raise NotFoundError(f"Approval '{approval_id}' not found")
        if existing.state is not ApprovalState.PENDING:
            raise StateConflictError(
                f"Approval '{approval_id}' already in state '{existing.state.value}'",
                details={"state": existing.state.value},
            )
        if existing.expires_at is not None and datetime.now(UTC) > existing.expires_at:
            async with self._db.write_tx() as tx:
                expired = await self._approvals_repo.update_state(
                    tx,
                    approval_id,
                    state=ApprovalState.EXPIRED,
                    reason="Approval request expired before decision",
                )
                await self._audit_repo.append(
                    tx,
                    actor="system:timeout",
                    action="approval.expired",
                    target=approval_id,
                    reason="Approval request expired; never auto-allowed",
                )
            raise StateConflictError(
                f"Approval '{approval_id}' has expired",
                details={"state": expired.state.value},
            )

        estop = await self._settings_repo.get_emergency_stop()
        if estop.active and choice is ApprovalDecisionChoice.ALLOW_ONCE:
            raise PolicyDeniedError("Cannot allow approval while emergency stop is active")

        if existing.connection_generation != self._current_generation:
            raise StateConflictError(
                "Approval belongs to a disconnected runtime generation and cannot be sent",
                details={
                    "approvalGeneration": existing.connection_generation,
                    "currentGeneration": self._current_generation,
                },
            )

        req_ref = self._pending_refs.get(approval_id)
        if req_ref is None:
            thread_rec = await self._runtime_repo.get_thread(existing.thread_id)
            turn_rec = await self._runtime_repo.get_turn(existing.turn_id)
            if thread_rec is None or turn_rec is None or turn_rec.codex_turn_id is None:
                raise StateConflictError("Missing runtime request reference for approval")
            req_ref = RuntimeRequestRef(
                connection_generation=existing.connection_generation,
                native_request_id=existing.native_request_id,
                occurrence_id=existing.occurrence_id,
                thread_id=thread_rec.codex_thread_id,
                turn_id=turn_rec.codex_turn_id,
                item_id=existing.item_id,
                method=existing.method,
                command=existing.command,
                cwd=existing.cwd,
                available_decisions=existing.available_decisions,
            )

        transition_approval(existing.state, ApprovalState.DECISION_RECORDED)
        effective_reason = reason or f"User decision: {choice.value}"
        scope = EventScope(
            thread_id=existing.thread_id,
            turn_id=existing.turn_id,
            item_id=existing.item_id,
            connection_generation=existing.connection_generation,
        )
        # AC-18 / WS-7: persist decision + audit BEFORE sending RPC response.
        async with self._db.write_tx() as tx:
            decided = await self._approvals_repo.record_decision(
                tx,
                approval_id,
                decision=choice,
                reason=effective_reason,
            )
            await self._audit_repo.append(
                tx,
                actor=actor,
                action=f"approval.{choice.value}",
                target=approval_id,
                reason=effective_reason,
            )

        return await self._dispatch_decision_rpc(decided, req_ref=req_ref, scope=scope)

    async def _dispatch_decision_rpc(
        self,
        decided: ApprovalRecord,
        *,
        req_ref: RuntimeRequestRef,
        scope: EventScope,
    ) -> ApprovalRecord:
        """Send persisted approval decision to runtime and advance SENT -> RESOLVED."""
        adapter = self._adapter_getter()
        if adapter is None or decided.decision is None:
            async with self._db.write_tx() as tx:
                return await self._approvals_repo.update_state(
                    tx,
                    decided.id,
                    state=ApprovalState.UNKNOWN,
                    reason="Runtime adapter unavailable when dispatching decision",
                )

        if decided.method not in KNOWN_APPROVAL_METHODS:
            async with self._db.write_tx() as tx:
                return await self._approvals_repo.update_state(
                    tx,
                    decided.id,
                    state=ApprovalState.CANCELLED,
                    resolved_at=datetime.now(UTC),
                    reason=decided.reason,
                )

        transition_approval(decided.state, ApprovalState.SENT)
        async with self._db.write_tx() as tx:
            sent = await self._approvals_repo.update_state(tx, decided.id, state=ApprovalState.SENT)

        try:
            await adapter.respond_to_request(
                req_ref,
                Decision(choice=decided.decision, reason=decided.reason),
            )
        except (UnknownOutcomeError, DiacheirisiError, ConnectionError) as exc:
            transition_approval(sent.state, ApprovalState.UNKNOWN)
            async with self._db.write_tx() as tx:
                unknown = await self._approvals_repo.update_state(
                    tx,
                    sent.id,
                    state=ApprovalState.UNKNOWN,
                    reason=f"Approval RPC outcome unknown: {exc}",
                )
                env = await self._broker.emit_in_tx(
                    tx,
                    event_type="approval.unknown",
                    source="orchestrator.approval",
                    scope=scope,
                    payload={"approval": unknown.model_dump(by_alias=True, mode="json")},
                    severity=Severity.WARNING,
                )
            if env is not None:
                self._broker.publish_envelope(env)
            return unknown
        finally:
            self._pending_refs.pop(decided.id, None)

        transition_approval(sent.state, ApprovalState.RESOLVED)
        now = datetime.now(UTC)
        async with self._db.write_tx() as tx:
            resolved = await self._approvals_repo.update_state(
                tx,
                sent.id,
                state=ApprovalState.RESOLVED,
                resolved_at=now,
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="approval.resolved",
                source="orchestrator.approval",
                scope=scope,
                payload={"approval": resolved.model_dump(by_alias=True, mode="json")},
                severity=Severity.INFO,
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return resolved

    async def expire_stale_pending(self) -> int:
        """Expire pending approvals past deadline without ever auto-allowing (AC-19)."""
        pending = await self._approvals_repo.list_approvals(state=ApprovalState.PENDING)
        now = datetime.now(UTC)
        expired_count = 0
        for rec in pending:
            if rec.expires_at is None or now <= rec.expires_at:
                continue
            self._pending_refs.pop(rec.id, None)
            async with self._db.write_tx() as tx:
                updated = await self._approvals_repo.update_state(
                    tx,
                    rec.id,
                    state=ApprovalState.EXPIRED,
                    reason="Approval timed out; fail-closed expiry",
                )
                await self._audit_repo.append(
                    tx,
                    actor="system:timeout",
                    action="approval.expired",
                    target=rec.id,
                    reason="Approval timed out; never auto-allowed",
                )
                env = await self._broker.emit_in_tx(
                    tx,
                    event_type="approval.expired",
                    source="orchestrator.approval",
                    scope=EventScope(thread_id=rec.thread_id, turn_id=rec.turn_id),
                    payload={"approval": updated.model_dump(by_alias=True, mode="json")},
                    severity=Severity.WARNING,
                )
            if env is not None:
                self._broker.publish_envelope(env)
            expired_count += 1
        return expired_count
