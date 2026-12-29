"""Typed SQLite repository for deterministic alerts and semantic Supervisor recommendations."""

import sqlite3
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Literal, cast

from diacheirisi.core._state_tables import ALERT_TRANSITIONS, RECOMMENDATION_TRANSITIONS
from diacheirisi.schemas.enums import (
    AlertSeverity,
    AlertState,
    DetectorKey,
    RecommendationStatus,
    SupervisorRecommendationType,
)
from diacheirisi.schemas.errors import NotFoundError, StaleVersionError, StateConflictError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.schemas.supervisor import (
    AlertView,
    RecommendationView,
    SupervisorRecommendationDetail,
)
from diacheirisi.store._row_decode import (
    dt_to_ms,
    dumps_json,
    loads_dict,
    loads_str_tuple,
    ms_to_dt,
    opt_int,
    opt_ms_to_dt,
    opt_str,
    parse_enum,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, WriteTransaction

__all__ = ["AlertRepository"]


def _parse_confidence(raw: object) -> Literal["high", "medium", "low"]:
    """Validate and narrow a stored confidence literal."""
    val = str(raw)
    if val == "high":
        return "high"
    if val == "medium":
        return "medium"
    return "low"


def _merge_evidence(existing: Sequence[str], incoming: Sequence[str]) -> tuple[str, ...]:
    """Merge evidence reference lists while preserving order and uniqueness."""
    return tuple(dict.fromkeys((*existing, *incoming)))


def _decode_alert(row: sqlite3.Row) -> AlertView:
    """Decode an alerts SQLite row into AlertView."""
    return AlertView(
        id=row_str(row, "id"),
        fingerprint=row_str(row, "fingerprint"),
        detector_key=parse_enum(DetectorKey, row["detector_key"]),
        detector_version=row_str(row, "detector_version"),
        project_id=opt_str(row["project_id"]),
        run_id=opt_str(row["run_id"]),
        task_id=opt_str(row["task_id"]),
        attempt_id=opt_str(row["attempt_id"]),
        target_ref=row_str(row, "target_ref"),
        severity=parse_enum(AlertSeverity, row["severity"]),
        state=parse_enum(AlertState, row["state"]),
        confidence=_parse_confidence(row["confidence"]),
        occurrence_count=row_int(row, "occurrence_count"),
        reopened_count=row_int(row, "reopened_count"),
        title=row_str(row, "title"),
        summary=row_str(row, "summary"),
        evidence_refs=loads_str_tuple(row_str(row, "evidence_refs_json")),
        metrics=loads_dict(row_str(row, "metrics_json")),
        auto_paused_admission=bool(row_int(row, "auto_paused_admission")),
        acknowledged_by=opt_str(row["acknowledged_by"]),
        acknowledged_at=opt_ms_to_dt(row["acknowledged_at_ms"]),
        resolved_by=opt_str(row["resolved_by"]),
        resolved_at=opt_ms_to_dt(row["resolved_at_ms"]),
        resolution_reason=opt_str(row["resolution_reason"]),
        first_seen_at=ms_to_dt(row_int(row, "first_seen_at_ms")),
        last_seen_at=ms_to_dt(row_int(row, "last_seen_at_ms")),
        version=row_int(row, "version"),
    )


def _decode_recommendation(row: sqlite3.Row) -> RecommendationView:
    """Decode a recommendations SQLite row into RecommendationView."""
    payload = SupervisorRecommendationDetail.model_validate_json(row_str(row, "payload_json"))
    return RecommendationView(
        id=row_str(row, "id"),
        alert_id=row_str(row, "alert_id"),
        run_id=opt_str(row["run_id"]),
        task_id=opt_str(row["task_id"]),
        target_attempt_id=opt_str(row["target_attempt_id"]),
        target_turn_id=opt_str(row["target_turn_id"]),
        target_generation=row_int(row, "target_generation"),
        target_task_version=opt_int(row["target_task_version"]),
        supervisor_thread_id=opt_str(row["supervisor_thread_id"]),
        supervisor_attempt_id=opt_str(row["supervisor_attempt_id"]),
        recommendation_type=parse_enum(SupervisorRecommendationType, row["recommendation_type"]),
        assessment=row_str(row, "assessment"),
        confidence=_parse_confidence(row["confidence"]),
        evidence_refs=loads_str_tuple(row_str(row, "evidence_refs_json")),
        payload=payload,
        alternatives=loads_str_tuple(row_str(row, "alternatives_json")),
        uncertainties=loads_str_tuple(row_str(row, "uncertainties_json")),
        status=parse_enum(RecommendationStatus, row["status"]),
        decision_ref=opt_str(row["decision_ref"]),
        decided_by=opt_str(row["decided_by"]),
        decided_at=opt_ms_to_dt(row["decided_at_ms"]),
        decision_reason=opt_str(row["decision_reason"]),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
    )


class AlertRepository:
    """SQLite repository for deterministic alerts and Supervisor recommendations."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def upsert_alert(
        self,
        tx: WriteTransaction,
        *,
        fingerprint: str,
        detector_key: DetectorKey,
        detector_version: str,
        target_ref: str,
        severity: AlertSeverity,
        confidence: Literal["high", "medium", "low"],
        title: str,
        summary: str,
        project_id: str | None = None,
        run_id: str | None = None,
        task_id: str | None = None,
        attempt_id: str | None = None,
        evidence_refs: Sequence[str] = (),
        metrics: dict[str, object] | None = None,
        auto_paused_admission: bool = False,
        alert_id: str | None = None,
        now: datetime | None = None,
    ) -> AlertView:
        """Insert a new alert or reopen/increment an existing alert matching fingerprint."""
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        metrics_dict = {} if metrics is None else dict(metrics)
        existing = await tx.fetch_one("SELECT * FROM alerts WHERE fingerprint = ?", (fingerprint,))
        if existing is None:
            aid = new_ulid("alrt") if alert_id is None else alert_id
            refs = tuple(dict.fromkeys(evidence_refs))
            await tx.execute(
                """
                INSERT INTO alerts (
                    id, fingerprint, detector_key, detector_version, project_id, run_id,
                    task_id, attempt_id, target_ref, severity, state, confidence,
                    occurrence_count, reopened_count, title, summary, evidence_refs_json,
                    metrics_json, auto_paused_admission, first_seen_at_ms, last_seen_at_ms,
                    version
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'OPEN', ?, 1, 0, ?, ?, ?, ?, ?, ?, ?, 1
                )
                """,
                (
                    aid,
                    fingerprint,
                    detector_key.value,
                    detector_version,
                    project_id,
                    run_id,
                    task_id,
                    attempt_id,
                    target_ref,
                    severity.value,
                    confidence,
                    title,
                    summary,
                    dumps_json(list(refs)),
                    dumps_json(metrics_dict),
                    1 if auto_paused_admission else 0,
                    ms,
                    ms,
                ),
            )
            return AlertView(
                id=aid,
                fingerprint=fingerprint,
                detector_key=detector_key,
                detector_version=detector_version,
                project_id=project_id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=attempt_id,
                target_ref=target_ref,
                severity=severity,
                state=AlertState.OPEN,
                confidence=confidence,
                occurrence_count=1,
                reopened_count=0,
                title=title,
                summary=summary,
                evidence_refs=refs,
                metrics=metrics_dict,
                auto_paused_admission=auto_paused_admission,
                first_seen_at=ts,
                last_seen_at=ts,
                version=1,
            )

        cur = _decode_alert(existing)
        reopening = cur.state in {AlertState.RESOLVED, AlertState.DISMISSED}
        next_state = AlertState.OPEN if reopening else cur.state
        next_reopened = cur.reopened_count + (1 if reopening else 0)
        next_occ = cur.occurrence_count + 1
        next_refs = _merge_evidence(cur.evidence_refs, evidence_refs)
        next_paused = (
            auto_paused_admission
            if reopening
            else (cur.auto_paused_admission or auto_paused_admission)
        )
        next_ack_by = None if reopening else cur.acknowledged_by
        next_ack_ms = (
            None if (reopening or cur.acknowledged_at is None) else dt_to_ms(cur.acknowledged_at)
        )
        next_res_by = None if reopening else cur.resolved_by
        next_res_ms = None if (reopening or cur.resolved_at is None) else dt_to_ms(cur.resolved_at)
        next_res_reason = None if reopening else cur.resolution_reason
        next_ver = cur.version + 1
        await tx.execute(
            """
            UPDATE alerts
               SET detector_version = ?, project_id = COALESCE(?, project_id),
                   run_id = COALESCE(?, run_id), task_id = COALESCE(?, task_id),
                   attempt_id = COALESCE(?, attempt_id), severity = ?, state = ?,
                   confidence = ?, occurrence_count = ?, reopened_count = ?,
                   title = ?, summary = ?, evidence_refs_json = ?, metrics_json = ?,
                   auto_paused_admission = ?, acknowledged_by = ?, acknowledged_at_ms = ?,
                   resolved_by = ?, resolved_at_ms = ?, resolution_reason = ?,
                   last_seen_at_ms = ?, version = ?
             WHERE id = ?
            """,
            (
                detector_version,
                project_id,
                run_id,
                task_id,
                attempt_id,
                severity.value,
                next_state.value,
                confidence,
                next_occ,
                next_reopened,
                title,
                summary,
                dumps_json(list(next_refs)),
                dumps_json(metrics_dict),
                1 if next_paused else 0,
                next_ack_by,
                next_ack_ms,
                next_res_by,
                next_res_ms,
                next_res_reason,
                ms,
                next_ver,
                cur.id,
            ),
        )
        updated = await tx.fetch_one("SELECT * FROM alerts WHERE id = ?", (cur.id,))
        assert updated is not None
        return _decode_alert(updated)

    async def get_alert(self, alert_id: str) -> AlertView | None:
        """Fetch an alert by ID."""
        row = await self._db.fetch_one("SELECT * FROM alerts WHERE id = ?", (alert_id,))
        return None if row is None else _decode_alert(row)

    async def get_alert_by_fingerprint(self, fingerprint: str) -> AlertView | None:
        """Fetch an alert by its deterministic fingerprint."""
        row = await self._db.fetch_one("SELECT * FROM alerts WHERE fingerprint = ?", (fingerprint,))
        return None if row is None else _decode_alert(row)

    async def list_alerts(
        self,
        *,
        state: AlertState | str | None = None,
        severity: AlertSeverity | str | None = None,
        run_id: str | None = None,
        task_id: str | None = None,
    ) -> list[AlertView]:
        """List alerts optionally filtered by state, severity, run_id, and task_id."""
        clauses: list[str] = []
        params: list[str] = []
        if state is not None:
            clauses.append("state = ?")
            params.append(state.value if isinstance(state, AlertState) else state)
        if severity is not None:
            clauses.append("severity = ?")
            params.append(severity.value if isinstance(severity, AlertSeverity) else severity)
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        if task_id is not None:
            clauses.append("task_id = ?")
            params.append(task_id)
        where_sql = f"WHERE {' AND '.join(clauses)} " if clauses else ""
        rows = await self._db.fetch_all(
            f"SELECT * FROM alerts {where_sql}ORDER BY last_seen_at_ms DESC, id DESC",
            tuple(params),
        )
        return [_decode_alert(row) for row in rows]

    async def count_open_critical(self) -> int:
        """Count currently OPEN alerts with CRITICAL severity."""
        row = await self._db.fetch_one(
            "SELECT COUNT(*) AS cnt FROM alerts WHERE state = 'OPEN' AND severity = 'CRITICAL'"
        )
        return 0 if row is None else int(cast("int", row["cnt"]))

    async def transition_alert(
        self,
        tx: WriteTransaction,
        alert_id: str,
        *,
        expected_version: int,
        next_state: AlertState,
        actor: str,
        reason: str | None = None,
        now: datetime | None = None,
    ) -> AlertView:
        """Transition an alert state with ALERT_TRANSITIONS validation and version check."""
        row = await tx.fetch_one("SELECT * FROM alerts WHERE id = ?", (alert_id,))
        if row is None:
            raise NotFoundError(f"Alert '{alert_id}' not found")
        cur = _decode_alert(row)
        if cur.version != expected_version:
            raise StaleVersionError(
                f"Alert '{alert_id}' version mismatch",
                details={"currentVersion": cur.version},
            )
        if next_state not in ALERT_TRANSITIONS[cur.state]:
            raise StateConflictError(
                f"Illegal alert transition from '{cur.state.value}' to '{next_state.value}'"
            )
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        ack_by, ack_ms = (
            (actor, ms)
            if next_state is AlertState.ACKNOWLEDGED
            else (
                (None, None)
                if next_state is AlertState.OPEN
                else (
                    cur.acknowledged_by,
                    None if cur.acknowledged_at is None else dt_to_ms(cur.acknowledged_at),
                )
            )
        )
        if next_state in {AlertState.RESOLVED, AlertState.DISMISSED}:
            res_by, res_ms, res_reason = actor, ms, reason
            paused = 0
        else:
            res_by, res_ms, res_reason = (
                (None, None, None)
                if next_state is AlertState.OPEN
                else (
                    cur.resolved_by,
                    None if cur.resolved_at is None else dt_to_ms(cur.resolved_at),
                    cur.resolution_reason,
                )
            )
            paused = 1 if cur.auto_paused_admission else 0
        next_ver = cur.version + 1
        cursor = await tx.execute(
            """
            UPDATE alerts
               SET state = ?, auto_paused_admission = ?,
                   acknowledged_by = ?, acknowledged_at_ms = ?,
                   resolved_by = ?, resolved_at_ms = ?, resolution_reason = ?,
                   version = ?
             WHERE id = ? AND version = ?
            """,
            (
                next_state.value,
                paused,
                ack_by,
                ack_ms,
                res_by,
                res_ms,
                res_reason,
                next_ver,
                alert_id,
                expected_version,
            ),
        )
        if cursor.rowcount == 0:
            raise StaleVersionError(f"Alert '{alert_id}' changed concurrently")
        updated = await tx.fetch_one("SELECT * FROM alerts WHERE id = ?", (alert_id,))
        assert updated is not None
        return _decode_alert(updated)

    async def create_recommendation(
        self,
        tx: WriteTransaction,
        *,
        alert_id: str,
        recommendation_type: SupervisorRecommendationType,
        assessment: str,
        confidence: Literal["high", "medium", "low"],
        payload: SupervisorRecommendationDetail,
        run_id: str | None = None,
        task_id: str | None = None,
        target_attempt_id: str | None = None,
        target_turn_id: str | None = None,
        target_generation: int = 0,
        target_task_version: int | None = None,
        supervisor_thread_id: str | None = None,
        supervisor_attempt_id: str | None = None,
        evidence_refs: Sequence[str] = (),
        alternatives: Sequence[str] = (),
        uncertainties: Sequence[str] = (),
        status: RecommendationStatus = RecommendationStatus.PENDING,
        decision_reason: str | None = None,
        rec_id: str | None = None,
        now: datetime | None = None,
    ) -> RecommendationView:
        """Persist a new semantic Supervisor recommendation bound to target generation."""
        rid = new_ulid("rec") if rec_id is None else rec_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        refs = tuple(evidence_refs)
        alts = tuple(alternatives)
        uncs = tuple(uncertainties)
        await tx.execute(
            """
            INSERT INTO recommendations (
                id, alert_id, run_id, task_id, target_attempt_id, target_turn_id,
                target_generation, target_task_version, supervisor_thread_id,
                supervisor_attempt_id, recommendation_type, assessment, confidence,
                evidence_refs_json, payload_json, alternatives_json, uncertainties_json,
                status, decision_ref, decided_by, decided_at_ms, decision_reason,
                created_at_ms, updated_at_ms
            ) VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, ?, ?, ?
            )
            """,
            (
                rid,
                alert_id,
                run_id,
                task_id,
                target_attempt_id,
                target_turn_id,
                target_generation,
                target_task_version,
                supervisor_thread_id,
                supervisor_attempt_id,
                recommendation_type.value,
                assessment,
                confidence,
                dumps_json(list(refs)),
                payload.model_dump_json(by_alias=True),
                dumps_json(list(alts)),
                dumps_json(list(uncs)),
                status.value,
                decision_reason,
                ms,
                ms,
            ),
        )
        return RecommendationView(
            id=rid,
            alert_id=alert_id,
            run_id=run_id,
            task_id=task_id,
            target_attempt_id=target_attempt_id,
            target_turn_id=target_turn_id,
            target_generation=target_generation,
            target_task_version=target_task_version,
            supervisor_thread_id=supervisor_thread_id,
            supervisor_attempt_id=supervisor_attempt_id,
            recommendation_type=recommendation_type,
            assessment=assessment,
            confidence=confidence,
            evidence_refs=refs,
            payload=payload,
            alternatives=alts,
            uncertainties=uncs,
            status=status,
            decision_reason=decision_reason,
            created_at=ts,
            updated_at=ts,
        )

    async def get_recommendation(self, rec_id: str) -> RecommendationView | None:
        """Fetch a recommendation by ID."""
        row = await self._db.fetch_one("SELECT * FROM recommendations WHERE id = ?", (rec_id,))
        return None if row is None else _decode_recommendation(row)

    async def list_recommendations(
        self,
        *,
        alert_id: str | None = None,
        run_id: str | None = None,
        status: RecommendationStatus | str | None = None,
    ) -> list[RecommendationView]:
        """List Supervisor recommendations filtered by alert_id, run_id, and/or status."""
        clauses: list[str] = []
        params: list[str] = []
        if alert_id is not None:
            clauses.append("alert_id = ?")
            params.append(alert_id)
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status.value if isinstance(status, RecommendationStatus) else status)
        where_sql = f"WHERE {' AND '.join(clauses)} " if clauses else ""
        rows = await self._db.fetch_all(
            f"SELECT * FROM recommendations {where_sql}ORDER BY created_at_ms DESC, id DESC",
            tuple(params),
        )
        return [_decode_recommendation(row) for row in rows]

    async def update_recommendation_status(
        self,
        tx: WriteTransaction,
        rec_id: str,
        *,
        status: RecommendationStatus,
        decided_by: str | None = None,
        decision_reason: str | None = None,
        decision_ref: str | None = None,
        now: datetime | None = None,
    ) -> RecommendationView:
        """Transition a pending recommendation to APPROVED, REJECTED, STALE, EXPIRED, or FAILED."""
        row = await tx.fetch_one("SELECT * FROM recommendations WHERE id = ?", (rec_id,))
        if row is None:
            raise NotFoundError(f"Recommendation '{rec_id}' not found")
        cur = _decode_recommendation(row)
        if status not in RECOMMENDATION_TRANSITIONS[cur.status]:
            raise StateConflictError(
                f"Illegal recommendation transition from '{cur.status.value}' to '{status.value}'"
            )
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        decided_ms = (
            ms
            if (
                decided_by is not None
                or status in {RecommendationStatus.APPROVED, RecommendationStatus.REJECTED}
            )
            else None
        )
        await tx.execute(
            """
            UPDATE recommendations
               SET status = ?, decision_ref = COALESCE(?, decision_ref),
                   decided_by = COALESCE(?, decided_by),
                   decided_at_ms = COALESCE(?, decided_at_ms),
                   decision_reason = COALESCE(?, decision_reason),
                   updated_at_ms = ?
             WHERE id = ?
            """,
            (status.value, decision_ref, decided_by, decided_ms, decision_reason, ms, rec_id),
        )
        updated = await tx.fetch_one("SELECT * FROM recommendations WHERE id = ?", (rec_id,))
        assert updated is not None
        return _decode_recommendation(updated)

    async def mark_stale_for_target(
        self,
        tx: WriteTransaction,
        *,
        target_attempt_id: str | None = None,
        target_generation: int | None = None,
        stale_below_generation: int | None = None,
        task_id: str | None = None,
        reason: str = "target_superseded",
        now: datetime | None = None,
    ) -> int:
        """Mark PENDING recommendations for a superseded target attempt/generation/task as STALE."""
        if target_attempt_id is None and task_id is None:
            raise ValueError("mark_stale_for_target requires target_attempt_id or task_id")
        ts = datetime.now(UTC) if now is None else now
        clauses = ["status = 'PENDING'"]
        params: list[str | int] = [reason, dt_to_ms(ts)]
        if target_attempt_id is not None:
            clauses.append("target_attempt_id = ?")
            params.append(target_attempt_id)
        if task_id is not None:
            clauses.append("task_id = ?")
            params.append(task_id)
        if target_generation is not None:
            clauses.append("target_generation = ?")
            params.append(target_generation)
        if stale_below_generation is not None:
            clauses.append("target_generation < ?")
            params.append(stale_below_generation)
        cursor = await tx.execute(
            f"""
            UPDATE recommendations
               SET status = 'STALE', decision_reason = ?, updated_at_ms = ?
             WHERE {" AND ".join(clauses)}
            """,
            tuple(params),
        )
        return cursor.rowcount
