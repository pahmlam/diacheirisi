"""Typed repository for runtime approval records, policy versions, and policy decisions."""

import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime

from diacheirisi.schemas.domain import ApprovalRecord, PolicyDecision
from diacheirisi.schemas.enums import (
    ApprovalDecisionChoice,
    ApprovalState,
    PolicyDecisionKind,
    PolicyEnforcementKind,
)
from diacheirisi.schemas.errors import NotFoundError, StateConflictError, StorageError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import (
    dt_to_ms,
    dumps_json,
    is_integrity_error,
    loads_dict,
    loads_str_tuple,
    ms_to_dt,
    opt_ms_to_dt,
    opt_str,
    parse_enum,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, SqlParam, WriteTransaction


@dataclass(frozen=True, slots=True)
class PolicyVersionRecord:
    """Persisted policy snapshot version."""

    id: str
    scope_type: str
    scope_id: str
    version: int
    rules: dict[str, object]
    hash: str
    actor: str
    created_at: datetime


def _decode_approval(row: sqlite3.Row) -> ApprovalRecord:
    """Decode a SQLite approvals row into an ApprovalRecord."""
    raw_avail = opt_str(row["available_decisions_json"])
    raw_choice = opt_str(row["decision"])
    return ApprovalRecord(
        id=row_str(row, "id"),
        connection_generation=row_int(row, "connection_generation"),
        native_request_id=row_str(row, "native_request_id"),
        occurrence_id=row_str(row, "occurrence_id"),
        thread_id=row_str(row, "thread_id"),
        turn_id=row_str(row, "turn_id"),
        item_id=opt_str(row["item_id"]),
        method=row_str(row, "method"),
        command=opt_str(row["command"]),
        cwd=opt_str(row["cwd"]),
        available_decisions=None if raw_avail is None else loads_str_tuple(raw_avail),
        state=parse_enum(ApprovalState, row["state"]),
        decision=None if raw_choice is None else ApprovalDecisionChoice(raw_choice),
        policy_decision_id=opt_str(row["policy_decision_id"]),
        reason=opt_str(row["reason"]),
        expires_at=opt_ms_to_dt(row["expires_at_ms"]),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        resolved_at=opt_ms_to_dt(row["resolved_at_ms"]),
    )


class ApprovalRepository:
    """SQLite repository for approvals, policy versions, and policy decisions."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def save_policy_version(
        self,
        tx: WriteTransaction,
        *,
        scope_type: str,
        scope_id: str,
        version: int,
        rules: dict[str, object],
        policy_hash: str,
        actor: str,
        policy_id: str | None = None,
        created_at: datetime | None = None,
    ) -> PolicyVersionRecord:
        """Persist a policy snapshot version."""
        pid = new_ulid("pol") if policy_id is None else policy_id
        ts = datetime.now(UTC) if created_at is None else created_at
        await tx.execute(
            """
            INSERT INTO policy_versions (
                id, scope_type, scope_id, version, rules_json, hash, actor, created_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                pid,
                scope_type,
                scope_id,
                version,
                dumps_json(rules),
                policy_hash,
                actor,
                dt_to_ms(ts),
            ),
        )
        return PolicyVersionRecord(
            id=pid,
            scope_type=scope_type,
            scope_id=scope_id,
            version=version,
            rules=rules,
            hash=policy_hash,
            actor=actor,
            created_at=ts,
        )

    async def get_policy_version(self, policy_id: str) -> PolicyVersionRecord | None:
        """Fetch a policy version snapshot by ID."""
        row = await self._db.fetch_one("SELECT * FROM policy_versions WHERE id = ?", (policy_id,))
        if row is None:
            return None
        return PolicyVersionRecord(
            id=row_str(row, "id"),
            scope_type=row_str(row, "scope_type"),
            scope_id=row_str(row, "scope_id"),
            version=row_int(row, "version"),
            rules=loads_dict(row_str(row, "rules_json")),
            hash=row_str(row, "hash"),
            actor=row_str(row, "actor"),
            created_at=ms_to_dt(row_int(row, "created_at_ms")),
        )

    async def save_policy_decision(
        self,
        tx: WriteTransaction,
        decision: PolicyDecision,
        *,
        facts_hash: str,
    ) -> PolicyDecision:
        """Persist an auditable policy decision record."""
        await tx.execute(
            """
            INSERT INTO policy_decisions (
                id, policy_snapshot_hash, actor, action, target_ref, decision,
                enforcement, facts_hash, matched_rules_json, reason, created_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                decision.id,
                decision.policy_snapshot_hash,
                decision.actor,
                decision.action,
                decision.target,
                decision.decision.value,
                decision.enforcement.value,
                facts_hash,
                dumps_json(list(decision.matched_rules)),
                decision.reason,
                dt_to_ms(decision.created_at),
            ),
        )
        return decision

    async def get_policy_decision(self, decision_id: str) -> PolicyDecision | None:
        """Fetch a policy decision by ID."""
        row = await self._db.fetch_one(
            "SELECT * FROM policy_decisions WHERE id = ?",
            (decision_id,),
        )
        if row is None:
            return None
        return PolicyDecision(
            id=row_str(row, "id"),
            policy_snapshot_hash=row_str(row, "policy_snapshot_hash"),
            actor=row_str(row, "actor"),
            action=row_str(row, "action"),
            target=row_str(row, "target_ref"),
            decision=parse_enum(PolicyDecisionKind, row["decision"]),
            enforcement=parse_enum(PolicyEnforcementKind, row["enforcement"]),
            matched_rules=loads_str_tuple(row_str(row, "matched_rules_json")),
            reason=row_str(row, "reason"),
            created_at=ms_to_dt(row_int(row, "created_at_ms")),
        )

    async def create_approval(
        self,
        tx: WriteTransaction,
        *,
        connection_ref: str,
        record: ApprovalRecord,
    ) -> ApprovalRecord:
        """Persist an incoming server approval request before sending any response."""
        avail_json = (
            None
            if record.available_decisions is None
            else dumps_json(list(record.available_decisions))
        )
        try:
            await tx.execute(
                """
                INSERT INTO approvals (
                    id, connection_ref, connection_generation, native_request_id, occurrence_id,
                    thread_id, turn_id, item_id, method, command, cwd, available_decisions_json,
                    state, decision, decision_json, policy_decision_id, reason,
                    expires_at_ms, created_at_ms, resolved_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?)
                """,
                (
                    record.id,
                    connection_ref,
                    record.connection_generation,
                    record.native_request_id,
                    record.occurrence_id,
                    record.thread_id,
                    record.turn_id,
                    record.item_id,
                    record.method,
                    record.command,
                    record.cwd,
                    avail_json,
                    record.state.value,
                    None if record.decision is None else record.decision.value,
                    record.policy_decision_id,
                    record.reason,
                    None if record.expires_at is None else dt_to_ms(record.expires_at),
                    dt_to_ms(record.created_at),
                    None if record.resolved_at is None else dt_to_ms(record.resolved_at),
                ),
            )
        except StorageError as exc:
            if is_integrity_error(exc):
                raise StateConflictError(
                    f"Duplicate approval occurrence for request '{record.native_request_id}'"
                ) from exc
            raise
        return record

    async def get_approval(self, approval_id: str) -> ApprovalRecord | None:
        """Fetch an approval record by opaque internal ID."""
        row = await self._db.fetch_one("SELECT * FROM approvals WHERE id = ?", (approval_id,))
        return None if row is None else _decode_approval(row)

    async def list_approvals(
        self,
        *,
        state: ApprovalState | None = None,
    ) -> list[ApprovalRecord]:
        """List approvals optionally filtered by state."""
        if state is not None:
            rows = await self._db.fetch_all(
                "SELECT * FROM approvals WHERE state = ? ORDER BY created_at_ms ASC",
                (state.value,),
            )
        else:
            rows = await self._db.fetch_all("SELECT * FROM approvals ORDER BY created_at_ms DESC")
        return [_decode_approval(row) for row in rows]

    async def record_decision(
        self,
        tx: WriteTransaction,
        approval_id: str,
        *,
        decision: ApprovalDecisionChoice,
        reason: str,
        policy_decision_id: str | None = None,
    ) -> ApprovalRecord:
        """Persist an explicit decision on a PENDING approval before sending RPC response."""
        row = await tx.fetch_one("SELECT * FROM approvals WHERE id = ?", (approval_id,))
        if row is None:
            raise NotFoundError(f"Approval '{approval_id}' not found")
        current = _decode_approval(row)
        if current.state is not ApprovalState.PENDING:
            raise StateConflictError(
                f"Approval '{approval_id}' cannot accept decision in state '{current.state.value}'"
            )
        decision_payload = dumps_json({"decision": decision.value, "reason": reason})
        cursor = await tx.execute(
            """
            UPDATE approvals
               SET state = 'DECISION_RECORDED',
                   decision = ?,
                   decision_json = ?,
                   policy_decision_id = COALESCE(?, policy_decision_id),
                   reason = ?
             WHERE id = ? AND state = 'PENDING'
            """,
            (decision.value, decision_payload, policy_decision_id, reason, approval_id),
        )
        if cursor.rowcount == 0:
            raise StateConflictError(f"Approval '{approval_id}' state changed concurrently")
        return current.model_copy(
            update={
                "state": ApprovalState.DECISION_RECORDED,
                "decision": decision,
                "policy_decision_id": (
                    current.policy_decision_id if policy_decision_id is None else policy_decision_id
                ),
                "reason": reason,
            }
        )

    async def update_state(
        self,
        tx: WriteTransaction,
        approval_id: str,
        *,
        state: ApprovalState,
        resolved_at: datetime | None = None,
        reason: str | None = None,
    ) -> ApprovalRecord:
        """Update approval state (e.g. SENT, RESOLVED, EXPIRED, CANCELLED, UNKNOWN)."""
        row = await tx.fetch_one("SELECT * FROM approvals WHERE id = ?", (approval_id,))
        if row is None:
            raise NotFoundError(f"Approval '{approval_id}' not found")
        current = _decode_approval(row)
        next_resolved = current.resolved_at if resolved_at is None else resolved_at
        next_reason = current.reason if reason is None else reason
        await tx.execute(
            """
            UPDATE approvals
               SET state = ?, resolved_at_ms = ?, reason = ?
             WHERE id = ?
            """,
            (
                state.value,
                None if next_resolved is None else dt_to_ms(next_resolved),
                next_reason,
                approval_id,
            ),
        )
        return current.model_copy(
            update={"state": state, "resolved_at": next_resolved, "reason": next_reason}
        )

    async def mark_pending_unknown_on_reconnect(
        self,
        tx: WriteTransaction,
        *,
        connection_generation: int | None = None,
        current_connection_ref: str | None = None,
        mark_all: bool = False,
        reason: str,
    ) -> int:
        """Mark prior-connection non-terminal approvals as UNKNOWN on reconnect or restart."""
        if mark_all:
            cursor = await tx.execute(
                """
                UPDATE approvals
                   SET state = 'UNKNOWN', reason = ?
                 WHERE state IN ('PENDING', 'DECISION_RECORDED', 'SENT')
                """,
                (reason,),
            )
            return cursor.rowcount

        if current_connection_ref is not None:
            if connection_generation is not None:
                cursor = await tx.execute(
                    """
                    UPDATE approvals
                       SET state = 'UNKNOWN', reason = ?
                     WHERE (connection_ref != ? OR connection_generation < ?)
                       AND state IN ('PENDING', 'DECISION_RECORDED', 'SENT')
                    """,
                    (reason, current_connection_ref, connection_generation),
                )
            else:
                cursor = await tx.execute(
                    """
                    UPDATE approvals
                       SET state = 'UNKNOWN', reason = ?
                     WHERE connection_ref != ?
                       AND state IN ('PENDING', 'DECISION_RECORDED', 'SENT')
                    """,
                    (reason, current_connection_ref),
                )
            return cursor.rowcount

        if connection_generation is not None:
            cursor = await tx.execute(
                """
                UPDATE approvals
                   SET state = 'UNKNOWN', reason = ?
                 WHERE connection_generation < ?
                   AND state IN ('PENDING', 'DECISION_RECORDED', 'SENT')
                """,
                (reason, connection_generation),
            )
            return cursor.rowcount

        raise ValueError(
            "mark_pending_unknown_on_reconnect requires current_connection_ref, "
            "connection_generation, or mark_all=True"
        )

    async def list_approvals_in_window(
        self,
        since_ms: int,
        *,
        until_ms: int | None = None,
        project_id: str | None = None,
        run_id: str | None = None,
    ) -> list[ApprovalRecord]:
        """List approvals created within [since_ms, until_ms] using LEFT JOIN attempts."""
        clauses = ["a.created_at_ms >= ?"]
        params: list[SqlParam] = [since_ms]
        if until_ms is not None:
            clauses.append("a.created_at_ms <= ?")
            params.append(until_ms)
        if project_id is not None:
            clauses.append(
                "(tsk.project_id = ? OR EXISTS ("
                "SELECT 1 FROM prompt_records pr "
                "WHERE pr.turn_id = t.id AND pr.project_id = ?"
                "))"
            )
            params.extend((project_id, project_id))
        if run_id is not None:
            clauses.append(
                "(tsk.run_id = ? OR EXISTS ("
                "SELECT 1 FROM prompt_records pr "
                "WHERE pr.turn_id = t.id AND pr.run_id = ?"
                "))"
            )
            params.extend((run_id, run_id))
        rows = await self._db.fetch_all(
            f"""
            SELECT a.*
              FROM approvals a
              LEFT JOIN turns t ON t.id = a.turn_id
              LEFT JOIN attempts att ON att.id = t.attempt_id
              LEFT JOIN tasks tsk ON tsk.id = att.task_id
             WHERE {" AND ".join(clauses)}
             ORDER BY a.created_at_ms ASC, a.id ASC
            """,
            tuple(params),
        )
        return [_decode_approval(row) for row in rows]

    async def cancel_superseded_unknown_approvals(
        self,
        tx: WriteTransaction,
        *,
        thread_id: str,
        turn_id: str,
        native_request_id: str,
        method: str,
        new_generation: int,
        reason: str = "superseded_by_replayed_approval",
        now: datetime | None = None,
    ) -> int:
        """Cancel prior-generation UNKNOWN approvals superseded by a thread/resume replay."""
        ts = datetime.now(UTC) if now is None else now
        cursor = await tx.execute(
            """
            UPDATE approvals
               SET state = 'CANCELLED', resolved_at_ms = ?, reason = ?
             WHERE thread_id = ?
               AND turn_id = ?
               AND native_request_id = ?
               AND method = ?
               AND connection_generation < ?
               AND state = 'UNKNOWN'
            """,
            (
                dt_to_ms(ts),
                reason,
                thread_id,
                turn_id,
                native_request_id,
                method,
                new_generation,
            ),
        )
        return cursor.rowcount
