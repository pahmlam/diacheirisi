"""Typed repository for prompt records, usage samples, per-turn usage, and revisions."""

import sqlite3
from collections.abc import Sequence
from datetime import UTC, datetime

from diacheirisi.schemas.domain import PromptRecord, TurnUsageRecord
from diacheirisi.schemas.enums import DispatchState
from diacheirisi.schemas.errors import NotFoundError, ValidationError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store._row_decode import (
    dt_to_ms,
    dumps_json,
    loads_dict,
    loads_str_tuple,
    ms_to_dt,
    opt_str,
    row_int,
    row_str,
)
from diacheirisi.store.database import Database, SqlParam, WriteTransaction
from diacheirisi.store.repos._usage_decode import (
    AnalyticsUsageRecord,
    PromptUsageHistoryItem,
    PromptUsageHistoryPage,
    UsageRevisionRecord,
    UsageSampleRecord,
    decode_analytics_usage,
    decode_prompt,
    decode_prompt_history_item,
    decode_sample,
    decode_turn_usage,
)
from diacheirisi.store.repos.budgets import BudgetLedgerRecord, BudgetRepository

__all__ = [
    "AnalyticsUsageRecord",
    "PromptUsageHistoryItem",
    "PromptUsageHistoryPage",
    "UsageRepository",
    "UsageRevisionRecord",
    "UsageSampleRecord",
    "UsageUnallocatedRecord",
]

_PROMPT_HISTORY_FROM = """
FROM prompt_records pr
LEFT JOIN turns t ON t.id = pr.turn_id
LEFT JOIN turn_usage tu ON tu.id = (
    SELECT tu2.id
      FROM turn_usage tu2
     WHERE tu2.prompt_id = pr.prompt_id
        OR (pr.turn_id IS NOT NULL AND tu2.turn_id = pr.turn_id)
     ORDER BY (tu2.prompt_id = pr.prompt_id) DESC,
              tu2.counter_epoch DESC,
              tu2.observed_at_ms DESC
     LIMIT 1
)
LEFT JOIN threads thr ON thr.id = COALESCE(pr.thread_id, t.thread_id, tu.thread_id)
LEFT JOIN attempts a ON a.id = COALESCE(pr.attempt_id, t.attempt_id)
LEFT JOIN attempts pa ON pa.id = (
    SELECT tb.attempt_id
      FROM thread_bindings tb
     WHERE thr.parent_thread_id IS NOT NULL AND tb.thread_id = thr.parent_thread_id
     ORDER BY tb.bound_at_ms DESC
     LIMIT 1
)
LEFT JOIN tasks tsk ON tsk.id = COALESCE(pr.task_id, a.task_id, pa.task_id)
LEFT JOIN agents agt ON agt.id = COALESCE(pr.agent_id, a.agent_id, pa.agent_id)
LEFT JOIN agent_profiles prof ON prof.id = agt.profile_id
LEFT JOIN workflow_runs wr ON wr.id = COALESCE(pr.run_id, tsk.run_id)
LEFT JOIN artifacts art ON art.id = pr.redacted_preview_ref
"""

_SORT_EXPRESSIONS: dict[str, str] = {
    "time": "pr.submitted_at_ms {dir}, pr.prompt_id {dir}",
    "total": "COALESCE(tu.total_tokens, -1) {dir}, pr.submitted_at_ms DESC",
    "input": "COALESCE(tu.input_tokens, -1) {dir}, pr.submitted_at_ms DESC",
    "cached": "COALESCE(tu.cached_input_tokens, -1) {dir}, pr.submitted_at_ms DESC",
    "output": "COALESCE(tu.output_tokens, -1) {dir}, pr.submitted_at_ms DESC",
    "cache": "COALESCE(tu.cache_hit_rate, -1.0) {dir}, pr.submitted_at_ms DESC",
}


def _prefixed_id(prefix: str) -> str:
    """Generate a prefixed Crockford ULID reusing new_ulid entropy."""
    return f"{prefix}_{new_ulid('smp').split('_', 1)[1]}"


class UsageUnallocatedRecord:
    """Persisted unallocated token usage gap across turns (AC-51)."""

    __slots__ = (
        "account_namespace",
        "counter_epoch",
        "created_at",
        "delta",
        "id",
        "interval_end_turn_id",
        "interval_start_turn_id",
        "reason",
        "state",
        "thread_id",
        "updated_at",
    )

    def __init__(
        self,
        *,
        id: str,
        account_namespace: str,
        thread_id: str,
        counter_epoch: int,
        interval_start_turn_id: str | None,
        interval_end_turn_id: str | None,
        delta: dict[str, object],
        reason: str,
        state: str,
        created_at: datetime,
        updated_at: datetime,
    ) -> None:
        """Initialize immutable unallocated usage record fields."""
        self.id = id
        self.account_namespace = account_namespace
        self.thread_id = thread_id
        self.counter_epoch = counter_epoch
        self.interval_start_turn_id = interval_start_turn_id
        self.interval_end_turn_id = interval_end_turn_id
        self.delta = delta
        self.reason = reason
        self.state = state
        self.created_at = created_at
        self.updated_at = updated_at


def _decode_unallocated(row: sqlite3.Row) -> UsageUnallocatedRecord:
    """Decode a usage_unallocated row into UsageUnallocatedRecord."""
    return UsageUnallocatedRecord(
        id=row_str(row, "id"),
        account_namespace=row_str(row, "account_namespace"),
        thread_id=row_str(row, "thread_id"),
        counter_epoch=row_int(row, "counter_epoch"),
        interval_start_turn_id=opt_str(row["interval_start_turn_id"]),
        interval_end_turn_id=opt_str(row["interval_end_turn_id"]),
        delta=loads_dict(row_str(row, "delta_json")),
        reason=row_str(row, "reason"),
        state=row_str(row, "state"),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
    )


class UsageRepository:
    """SQLite repository for prompt records, raw usage samples, turn usage, and revisions."""

    def __init__(self, db: Database) -> None:
        """Bind repository to the SQLite Database."""
        self._db = db

    async def create_prompt_record(
        self,
        tx: WriteTransaction,
        record: PromptRecord,
    ) -> PromptRecord:
        """Persist a durable prompt or steer intent record prior to dispatch."""
        await tx.execute(
            """
            INSERT INTO prompt_records (
                prompt_id, source, input_kind, prompt_hash, redacted_preview_ref,
                project_id, run_id, task_id, attempt_id, agent_id, thread_id, turn_id,
                dispatch_state, shared_turn_usage, submitted_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                record.prompt_id,
                record.source,
                record.input_kind,
                record.prompt_hash,
                record.redacted_preview_ref,
                record.project_id,
                record.run_id,
                record.task_id,
                record.attempt_id,
                record.agent_id,
                record.thread_id,
                record.turn_id,
                record.dispatch_state.value,
                1 if record.shared_turn_usage else 0,
                dt_to_ms(record.submitted_at),
            ),
        )
        return record

    async def update_prompt_dispatch(
        self,
        tx: WriteTransaction,
        prompt_id: str,
        *,
        dispatch_state: DispatchState,
        turn_id: str | None = None,
        shared_turn_usage: bool | None = None,
    ) -> PromptRecord:
        """Update dispatch outcome and correlated turn_id for a prompt record."""
        row = await tx.fetch_one(
            "SELECT * FROM prompt_records WHERE prompt_id = ?",
            (prompt_id,),
        )
        if row is None:
            raise NotFoundError(f"Prompt record '{prompt_id}' not found")
        current = decode_prompt(row)
        next_turn_id = current.turn_id if turn_id is None else turn_id
        next_shared = current.shared_turn_usage if shared_turn_usage is None else shared_turn_usage
        await tx.execute(
            """
            UPDATE prompt_records
               SET dispatch_state = ?, turn_id = ?, shared_turn_usage = ?
             WHERE prompt_id = ?
            """,
            (dispatch_state.value, next_turn_id, 1 if next_shared else 0, prompt_id),
        )
        return current.model_copy(
            update={
                "dispatch_state": dispatch_state,
                "turn_id": next_turn_id,
                "shared_turn_usage": next_shared,
            }
        )

    async def get_prompt_record(self, prompt_id: str) -> PromptRecord | None:
        """Fetch a prompt record by ID."""
        row = await self._db.fetch_one(
            "SELECT * FROM prompt_records WHERE prompt_id = ?",
            (prompt_id,),
        )
        return None if row is None else decode_prompt(row)

    async def record_usage_sample(
        self,
        tx: WriteTransaction,
        sample: UsageSampleRecord,
    ) -> UsageSampleRecord:
        """Persist an immutable cumulative token counter sample."""
        await tx.execute(
            """
            INSERT INTO usage_samples (
                sample_id, account_namespace, thread_id, turn_id, counter_epoch,
                connection_generation, scope, raw_counter_json, native_event_ref,
                observed_at_ms, validation_state
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                sample.sample_id,
                sample.account_namespace,
                sample.thread_id,
                sample.turn_id,
                sample.counter_epoch,
                sample.connection_generation,
                sample.scope,
                dumps_json(sample.raw_counter),
                sample.native_event_ref,
                dt_to_ms(sample.observed_at),
                sample.validation_state,
            ),
        )
        return sample

    async def get_latest_sample_for_thread(
        self, thread_id: str, counter_epoch: int
    ) -> UsageSampleRecord | None:
        """Return the latest valid cumulative usage sample for a thread/epoch."""
        row = await self._db.fetch_one(
            """
            SELECT * FROM usage_samples
             WHERE thread_id = ? AND counter_epoch = ? AND validation_state = 'valid'
             ORDER BY observed_at_ms DESC, sample_id DESC
             LIMIT 1
            """,
            (thread_id, counter_epoch),
        )
        return None if row is None else decode_sample(row)

    async def upsert_turn_usage(
        self,
        tx: WriteTransaction,
        record: TurnUsageRecord,
        *,
        model: str | None = None,
        effort: str | None = None,
        revision_reason: str | None = None,
        evidence_refs: tuple[str, ...] = (),
    ) -> TurnUsageRecord:
        """Insert or update a per-turn usage record, recording a revision entry on changes."""
        existing = await tx.fetch_one(
            """
            SELECT * FROM turn_usage
             WHERE thread_id = ? AND turn_id = ? AND counter_epoch = ?
            """,
            (record.thread_id, record.turn_id, record.counter_epoch),
        )
        b = record.breakdown
        obs_ms = dt_to_ms(record.observed_at)
        fin_ms = None if record.finalized_at is None else dt_to_ms(record.finalized_at)
        if existing is None:
            await tx.execute(
                """
                INSERT INTO turn_usage (
                    id, thread_id, turn_id, prompt_id, counter_epoch, revision,
                    baseline_sample_id, end_sample_id, input_tokens, cached_input_tokens,
                    uncached_input_tokens, cache_write_input_tokens, output_tokens,
                    reasoning_output_tokens, total_tokens, runtime_reported_total_tokens,
                    cache_hit_rate, model, effort, status, source, shared_turn_usage,
                    usage_scope, parent_turn_usage_id, coverage_reason,
                    observed_at_ms, finalized_at_ms
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                )
                """,
                (
                    record.id,
                    record.thread_id,
                    record.turn_id,
                    record.prompt_id,
                    record.counter_epoch,
                    record.revision,
                    record.baseline_sample_id,
                    record.end_sample_id,
                    b.input_tokens,
                    b.cached_input_tokens,
                    b.uncached_input_tokens,
                    b.cache_write_input_tokens,
                    b.output_tokens,
                    b.reasoning_output_tokens,
                    b.total_tokens,
                    b.runtime_reported_total_tokens,
                    b.cache_hit_rate,
                    model,
                    effort,
                    record.status.value,
                    record.source.value,
                    1 if record.shared_turn_usage else 0,
                    record.usage_scope.value,
                    record.parent_turn_usage_id,
                    record.coverage_reason,
                    obs_ms,
                    fin_ms,
                ),
            )
            return record

        prior = decode_turn_usage(existing)
        await tx.execute(
            """
            UPDATE turn_usage
               SET revision = ?, baseline_sample_id = ?, end_sample_id = ?,
                   input_tokens = ?, cached_input_tokens = ?, uncached_input_tokens = ?,
                   cache_write_input_tokens = ?, output_tokens = ?, reasoning_output_tokens = ?,
                   total_tokens = ?, runtime_reported_total_tokens = ?, cache_hit_rate = ?,
                   model = COALESCE(?, model), effort = COALESCE(?, effort),
                   status = ?, source = ?, shared_turn_usage = ?,
                   usage_scope = ?, parent_turn_usage_id = COALESCE(?, parent_turn_usage_id),
                   coverage_reason = ?, observed_at_ms = ?, finalized_at_ms = ?
             WHERE id = ?
            """,
            (
                record.revision,
                record.baseline_sample_id,
                record.end_sample_id,
                b.input_tokens,
                b.cached_input_tokens,
                b.uncached_input_tokens,
                b.cache_write_input_tokens,
                b.output_tokens,
                b.reasoning_output_tokens,
                b.total_tokens,
                b.runtime_reported_total_tokens,
                b.cache_hit_rate,
                model,
                effort,
                record.status.value,
                record.source.value,
                1 if record.shared_turn_usage else 0,
                record.usage_scope.value,
                record.parent_turn_usage_id,
                record.coverage_reason,
                obs_ms,
                fin_ms,
                prior.id,
            ),
        )
        if record.revision > prior.revision:
            await tx.execute(
                """
                INSERT INTO usage_revisions (
                    id, turn_usage_id, revision, prior_values_json, new_values_json,
                    evidence_refs_json, reason, created_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    new_ulid("smp"),
                    prior.id,
                    record.revision,
                    prior.breakdown.model_dump_json(by_alias=True),
                    b.model_dump_json(by_alias=True),
                    dumps_json(list(evidence_refs)),
                    "usage_updated" if revision_reason is None else revision_reason,
                    dt_to_ms(datetime.now(UTC)),
                ),
            )
        return record.model_copy(update={"id": prior.id})

    async def get_turn_usage(self, thread_id: str, turn_id: str) -> TurnUsageRecord | None:
        """Fetch the latest epoch usage record for a thread and turn."""
        row = await self._db.fetch_one(
            """
            SELECT * FROM turn_usage
             WHERE thread_id = ? AND turn_id = ?
             ORDER BY counter_epoch DESC
             LIMIT 1
            """,
            (thread_id, turn_id),
        )
        return None if row is None else decode_turn_usage(row)

    async def list_turn_usage(self, *, thread_id: str | None = None) -> list[TurnUsageRecord]:
        """List per-turn usage records optionally filtered by thread_id."""
        if thread_id is not None:
            rows = await self._db.fetch_all(
                "SELECT * FROM turn_usage WHERE thread_id = ? ORDER BY observed_at_ms ASC",
                (thread_id,),
            )
        else:
            rows = await self._db.fetch_all("SELECT * FROM turn_usage ORDER BY observed_at_ms DESC")
        return [decode_turn_usage(row) for row in rows]

    async def list_usage_revisions(self, turn_usage_id: str) -> list[UsageRevisionRecord]:
        """List recorded usage correction/update revisions for a turn usage record."""
        rows = await self._db.fetch_all(
            "SELECT * FROM usage_revisions WHERE turn_usage_id = ? ORDER BY revision ASC",
            (turn_usage_id,),
        )
        return [
            UsageRevisionRecord(
                id=row_str(row, "id"),
                turn_usage_id=row_str(row, "turn_usage_id"),
                revision=row_int(row, "revision"),
                prior_values=loads_dict(row_str(row, "prior_values_json")),
                new_values=loads_dict(row_str(row, "new_values_json")),
                evidence_refs=loads_str_tuple(row_str(row, "evidence_refs_json")),
                reason=row_str(row, "reason"),
                created_at=ms_to_dt(row_int(row, "created_at_ms")),
            )
            for row in rows
        ]

    async def get_turn_usage_by_internal_turn(
        self, thread_id: str, internal_turn_id: str
    ) -> TurnUsageRecord | None:
        """Fetch the latest turn_usage row for DB rehydration by internal turn ID."""
        return await self.get_turn_usage(thread_id, internal_turn_id)

    async def list_samples_for_thread_epoch(
        self, thread_id: str, counter_epoch: int
    ) -> list[UsageSampleRecord]:
        """List all cumulative usage samples for a thread/epoch ordered chronologically."""
        rows = await self._db.fetch_all(
            """
            SELECT * FROM usage_samples
             WHERE thread_id = ? AND counter_epoch = ?
             ORDER BY observed_at_ms ASC, sample_id ASC
            """,
            (thread_id, counter_epoch),
        )
        return [decode_sample(row) for row in rows]

    async def list_latest_valid_samples_per_thread(self) -> list[UsageSampleRecord]:
        """Return the latest valid usage sample per thread for startup baseline rehydration."""
        rows = await self._db.fetch_all(
            """
            SELECT u.*
              FROM usage_samples u
             WHERE u.validation_state = 'valid'
               AND u.sample_id = (
                   SELECT s.sample_id
                     FROM usage_samples s
                    WHERE s.thread_id = u.thread_id AND s.validation_state = 'valid'
                    ORDER BY s.counter_epoch DESC, s.observed_at_ms DESC, s.sample_id DESC
                    LIMIT 1
               )
            """
        )
        return [decode_sample(row) for row in rows]

    async def list_protected_sample_ids(self) -> set[str]:
        """Return sample IDs referenced by active attempts or non-final turn usage (AC-56)."""
        rows = await self._db.fetch_all(
            """
            SELECT tu.baseline_sample_id, tu.end_sample_id
              FROM turn_usage tu
             WHERE tu.status IN ('pending', 'live', 'partial', 'unknown')
                OR EXISTS (
                    SELECT 1
                      FROM thread_bindings tb
                      JOIN attempts a ON a.id = tb.attempt_id
                     WHERE tb.thread_id = tu.thread_id
                       AND tb.released_at_ms IS NULL
                       AND a.state IN (
                           'CREATED', 'DISPATCHING', 'ACTIVE', 'STOP_REQUESTED', 'RECONCILING'
                       )
                )
            """
        )
        protected: set[str] = set()
        for row in rows:
            base_id = opt_str(row["baseline_sample_id"])
            end_id = opt_str(row["end_sample_id"])
            if base_id is not None:
                protected.add(base_id)
            if end_id is not None:
                protected.add(end_id)
        return protected

    async def record_usage_unallocated(
        self,
        tx: WriteTransaction,
        *,
        account_namespace: str,
        thread_id: str,
        counter_epoch: int,
        delta: dict[str, object],
        reason: str,
        interval_start_turn_id: str | None = None,
        interval_end_turn_id: str | None = None,
        state: str = "UNALLOCATED",
        unalloc_id: str | None = None,
        now: datetime | None = None,
    ) -> UsageUnallocatedRecord:
        """Persist an unallocated multi-turn usage gap record without even splitting."""
        uid = _prefixed_id("unalloc") if unalloc_id is None else unalloc_id
        ts = datetime.now(UTC) if now is None else now
        ms = dt_to_ms(ts)
        payload = dict(delta)
        await tx.execute(
            """
            INSERT INTO usage_unallocated (
                id, account_namespace, thread_id, counter_epoch,
                interval_start_turn_id, interval_end_turn_id, delta_json,
                reason, state, created_at_ms, updated_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                uid,
                account_namespace,
                thread_id,
                counter_epoch,
                interval_start_turn_id,
                interval_end_turn_id,
                dumps_json(payload),
                reason,
                state,
                ms,
                ms,
            ),
        )
        return UsageUnallocatedRecord(
            id=uid,
            account_namespace=account_namespace,
            thread_id=thread_id,
            counter_epoch=counter_epoch,
            interval_start_turn_id=interval_start_turn_id,
            interval_end_turn_id=interval_end_turn_id,
            delta=payload,
            reason=reason,
            state=state,
            created_at=ts,
            updated_at=ts,
        )

    async def list_usage_unallocated(
        self,
        *,
        thread_id: str | None = None,
        state: str | None = None,
    ) -> list[UsageUnallocatedRecord]:
        """List unallocated usage gap records filtered by thread and/or state."""
        clauses: list[str] = []
        params: list[str] = []
        if thread_id is not None:
            clauses.append("thread_id = ?")
            params.append(thread_id)
        if state is not None:
            clauses.append("state = ?")
            params.append(state)
        where_sql = f"WHERE {' AND '.join(clauses)} " if clauses else ""
        rows = await self._db.fetch_all(
            f"SELECT * FROM usage_unallocated {where_sql}ORDER BY created_at_ms ASC",
            tuple(params),
        )
        return [_decode_unallocated(row) for row in rows]

    async def resolve_usage_unallocated(
        self,
        tx: WriteTransaction,
        unalloc_id: str,
        *,
        state: str,
        now: datetime | None = None,
    ) -> UsageUnallocatedRecord:
        """Update the resolution state of an unallocated usage gap record."""
        row = await tx.fetch_one("SELECT * FROM usage_unallocated WHERE id = ?", (unalloc_id,))
        if row is None:
            raise NotFoundError(f"Unallocated usage record '{unalloc_id}' not found")
        cur = _decode_unallocated(row)
        ts = datetime.now(UTC) if now is None else now
        await tx.execute(
            "UPDATE usage_unallocated SET state = ?, updated_at_ms = ? WHERE id = ?",
            (state, dt_to_ms(ts), unalloc_id),
        )
        return UsageUnallocatedRecord(
            id=cur.id,
            account_namespace=cur.account_namespace,
            thread_id=cur.thread_id,
            counter_epoch=cur.counter_epoch,
            interval_start_turn_id=cur.interval_start_turn_id,
            interval_end_turn_id=cur.interval_end_turn_id,
            delta=cur.delta,
            reason=cur.reason,
            state=state,
            created_at=cur.created_at,
            updated_at=ts,
        )

    async def ingest_turn_usage_and_update_ledgers(
        self,
        tx: WriteTransaction,
        *,
        sample: UsageSampleRecord | None,
        record: TurnUsageRecord,
        budget_scopes: Sequence[tuple[str, str]],
        model: str | None = None,
        effort: str | None = None,
        revision_reason: str | None = None,
        evidence_refs: tuple[str, ...] = (),
        now: datetime | None = None,
    ) -> tuple[TurnUsageRecord, int, list[BudgetLedgerRecord]]:
        """Atomically persist usage sample, turn usage, and budget ledger delta (AC-56)."""
        if sample is not None:
            existing_sample = await tx.fetch_one(
                "SELECT 1 FROM usage_samples WHERE sample_id = ?",
                (sample.sample_id,),
            )
            if existing_sample is None:
                await self.record_usage_sample(tx, sample)

        prior_row = await tx.fetch_one(
            """
            SELECT * FROM turn_usage
             WHERE thread_id = ? AND turn_id = ? AND counter_epoch = ?
            """,
            (record.thread_id, record.turn_id, record.counter_epoch),
        )
        prior = None if prior_row is None else decode_turn_usage(prior_row)
        if (
            prior is not None
            and record.end_sample_id is not None
            and prior.end_sample_id == record.end_sample_id
            and prior.status is record.status
            and prior.breakdown == record.breakdown
        ):
            return prior, 0, []

        prev_tokens = (prior.breakdown.total_tokens or 0) if prior is not None else 0
        persisted = await self.upsert_turn_usage(
            tx,
            record,
            model=model,
            effort=effort,
            revision_reason=revision_reason,
            evidence_refs=evidence_refs,
        )
        new_tokens = persisted.breakdown.total_tokens or 0
        delta_consumed = new_tokens - prev_tokens
        updated_ledgers: list[BudgetLedgerRecord] = []
        if delta_consumed != 0 and budget_scopes:
            updated_ledgers = await BudgetRepository(self._db).apply_token_delta(
                tx,
                scopes=budget_scopes,
                delta_consumed=delta_consumed,
                delta_unknown=0,
                now=now,
            )
        return persisted, delta_consumed, updated_ledgers

    async def query_prompt_usage_history(
        self,
        *,
        project_id: str | None = None,
        run_id: str | None = None,
        task_id: str | None = None,
        agent_id: str | None = None,
        source: str | None = None,
        status: str | None = None,
        model: str | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        sort_by: str = "time",
        sort_dir: str = "desc",
        page: int = 1,
        page_size: int | None = 50,
    ) -> PromptUsageHistoryPage:
        """Query prompt usage history using LEFT JOIN attempts so non-attempt turns stay visible."""
        if sort_by not in _SORT_EXPRESSIONS:
            raise ValidationError(f"Unsupported usage sort field: '{sort_by}'")
        normalized_dir = sort_dir.upper()
        if normalized_dir not in {"ASC", "DESC"}:
            raise ValidationError(f"Unsupported sort direction: '{sort_dir}'")
        if page < 1:
            raise ValidationError("page must be >= 1")

        clauses: list[str] = []
        params: list[SqlParam] = []
        if project_id is not None:
            clauses.append("COALESCE(pr.project_id, tsk.project_id, wr.project_id) = ?")
            params.append(project_id)
        if run_id is not None:
            clauses.append("COALESCE(pr.run_id, tsk.run_id) = ?")
            params.append(run_id)
        if task_id is not None:
            clauses.append("COALESCE(pr.task_id, a.task_id, pa.task_id) = ?")
            params.append(task_id)
        if agent_id is not None:
            clauses.append("COALESCE(pr.agent_id, a.agent_id, pa.agent_id) = ?")
            params.append(agent_id)
        if source is not None:
            clauses.append("pr.source = ?")
            params.append(source)
        if status is not None:
            clauses.append(
                "COALESCE(tu.status, CASE WHEN pr.dispatch_state = 'rejected' "
                "THEN 'not_applicable' ELSE 'pending' END) = ?"
            )
            params.append(status)
        if model is not None:
            clauses.append("tu.model = ?")
            params.append(model)
        if from_ms is not None:
            clauses.append("pr.submitted_at_ms >= ?")
            params.append(from_ms)
        if to_ms is not None:
            clauses.append("pr.submitted_at_ms <= ?")
            params.append(to_ms)

        where_sql = f"WHERE {' AND '.join(clauses)}\n" if clauses else ""
        count_row = await self._db.fetch_one(
            f"SELECT COUNT(*) AS cnt {_PROMPT_HISTORY_FROM}{where_sql}",
            tuple(params),
        )
        total_count = 0 if count_row is None else row_int(count_row, "cnt")

        order_expr = _SORT_EXPRESSIONS[sort_by].format(dir=normalized_dir)
        limit_sql = ""
        query_params = list(params)
        if page_size is not None:
            safe_size = max(1, page_size)
            limit_sql = " LIMIT ? OFFSET ?"
            query_params.extend((safe_size, (page - 1) * safe_size))

        rows = await self._db.fetch_all(
            f"""
            SELECT pr.prompt_id AS prompt_id,
                   pr.submitted_at_ms AS submitted_at_ms,
                   COALESCE(pr.project_id, tsk.project_id, wr.project_id) AS project_id,
                   COALESCE(pr.run_id, tsk.run_id) AS run_id,
                   COALESCE(pr.task_id, a.task_id, pa.task_id) AS task_id,
                   COALESCE(pr.attempt_id, t.attempt_id) AS attempt_id,
                   COALESCE(pr.agent_id, a.agent_id, pa.agent_id) AS agent_id,
                   COALESCE(agt.logical_name, t.turn_kind, pr.source, 'unknown') AS agent_label,
                   prof.role AS agent_role,
                   pr.source AS source,
                   pr.input_kind AS input_kind,
                   pr.prompt_hash AS prompt_hash,
                   pr.redacted_preview_ref AS redacted_preview_ref,
                   art.sha256 AS redacted_preview_sha256,
                   COALESCE(pr.thread_id, t.thread_id, tu.thread_id) AS thread_id,
                   thr.parent_thread_id AS parent_thread_id,
                   COALESCE(pr.turn_id, tu.turn_id) AS turn_id,
                   COALESCE(t.turn_kind, 'managed') AS turn_kind,
                   t.normalized_status AS turn_status,
                   tu.id AS usage_id,
                   COALESCE(
                       tu.status,
                       CASE WHEN pr.dispatch_state = 'rejected'
                            THEN 'not_applicable' ELSE 'pending' END
                   ) AS usage_status,
                   COALESCE(tu.source, 'unknown') AS usage_source,
                   COALESCE(tu.usage_scope, thr.usage_scope, 'self_only') AS usage_scope,
                   tu.parent_turn_usage_id AS parent_turn_usage_id,
                   pr.shared_turn_usage AS shared_turn_usage,
                   tu.counter_epoch AS counter_epoch,
                   tu.revision AS revision,
                   tu.baseline_sample_id AS baseline_sample_id,
                   tu.end_sample_id AS end_sample_id,
                   tu.model AS model,
                   tu.effort AS effort,
                   tu.input_tokens AS input_tokens,
                   tu.cached_input_tokens AS cached_input_tokens,
                   tu.uncached_input_tokens AS uncached_input_tokens,
                   tu.cache_write_input_tokens AS cache_write_input_tokens,
                   tu.output_tokens AS output_tokens,
                   tu.reasoning_output_tokens AS reasoning_output_tokens,
                   tu.total_tokens AS total_tokens,
                   tu.runtime_reported_total_tokens AS runtime_reported_total_tokens,
                   tu.cache_hit_rate AS cache_hit_rate,
                   tu.coverage_reason AS coverage_reason,
                   tu.observed_at_ms AS observed_at_ms
              {_PROMPT_HISTORY_FROM}{where_sql}
             ORDER BY {order_expr}{limit_sql}
            """,
            tuple(query_params),
        )
        return PromptUsageHistoryPage(
            items=tuple(decode_prompt_history_item(row) for row in rows),
            total_count=total_count,
        )

    async def query_analytics_usage(
        self,
        *,
        since_ms: int | None = None,
        until_ms: int | None = None,
        project_id: str | None = None,
        run_id: str | None = None,
    ) -> list[AnalyticsUsageRecord]:
        """Query latest-epoch turn usage across all turn kinds and outcomes via LEFT JOINs."""
        clauses = [
            """NOT EXISTS (
                SELECT 1
                  FROM turn_usage tu2
                 WHERE tu2.thread_id = tu.thread_id
                   AND tu2.turn_id = tu.turn_id
                   AND tu2.counter_epoch > tu.counter_epoch
            )"""
        ]
        params: list[SqlParam] = []
        if since_ms is not None:
            clauses.append("COALESCE(t.started_at_ms, tu.observed_at_ms) >= ?")
            params.append(since_ms)
        if until_ms is not None:
            clauses.append("COALESCE(t.started_at_ms, tu.observed_at_ms) <= ?")
            params.append(until_ms)
        if project_id is not None:
            clauses.append("COALESCE(pr.project_id, tsk.project_id, wr.project_id) = ?")
            params.append(project_id)
        if run_id is not None:
            clauses.append("COALESCE(pr.run_id, tsk.run_id) = ?")
            params.append(run_id)

        where_sql = " AND ".join(clauses)
        rows = await self._db.fetch_all(
            f"""
            SELECT tu.id AS usage_id,
                   tu.thread_id AS thread_id,
                   thr.parent_thread_id AS parent_thread_id,
                   tu.turn_id AS turn_id,
                   tu.prompt_id AS prompt_id,
                   COALESCE(pr.project_id, tsk.project_id, wr.project_id) AS project_id,
                   COALESCE(pr.run_id, tsk.run_id) AS run_id,
                   COALESCE(a.task_id, pr.task_id, pa.task_id) AS task_id,
                   COALESCE(t.attempt_id, pr.attempt_id) AS attempt_id,
                   COALESCE(a.agent_id, pr.agent_id, pa.agent_id) AS agent_id,
                   COALESCE(agt.logical_name, t.turn_kind, pr.source, 'unknown') AS agent_label,
                   prof.role AS agent_role,
                   t.turn_kind AS turn_kind,
                   t.normalized_status AS turn_status,
                   tu.status AS usage_status,
                   tu.source AS usage_source,
                   tu.usage_scope AS usage_scope,
                   tu.parent_turn_usage_id AS parent_turn_usage_id,
                   0 AS shared_turn_usage,
                   tu.input_tokens AS input_tokens,
                   tu.cached_input_tokens AS cached_input_tokens,
                   tu.uncached_input_tokens AS uncached_input_tokens,
                   tu.cache_write_input_tokens AS cache_write_input_tokens,
                   tu.output_tokens AS output_tokens,
                   tu.reasoning_output_tokens AS reasoning_output_tokens,
                   tu.total_tokens AS total_tokens,
                   tu.runtime_reported_total_tokens AS runtime_reported_total_tokens,
                   tu.cache_hit_rate AS cache_hit_rate,
                   tu.model AS model,
                   tu.effort AS effort,
                   tu.observed_at_ms AS observed_at_ms,
                   tu.finalized_at_ms AS finalized_at_ms,
                   t.started_at_ms AS started_at_ms
              FROM turn_usage tu
              JOIN turns t ON t.id = tu.turn_id
              JOIN threads thr ON thr.id = tu.thread_id
              LEFT JOIN prompt_records pr ON pr.prompt_id = tu.prompt_id
              LEFT JOIN attempts a ON a.id = COALESCE(t.attempt_id, pr.attempt_id)
              LEFT JOIN attempts pa ON pa.id = (
                  SELECT tb.attempt_id
                    FROM thread_bindings tb
                   WHERE thr.parent_thread_id IS NOT NULL AND tb.thread_id = thr.parent_thread_id
                   ORDER BY tb.bound_at_ms DESC
                   LIMIT 1
              )
              LEFT JOIN tasks tsk ON tsk.id = COALESCE(a.task_id, pr.task_id, pa.task_id)
              LEFT JOIN agents agt ON agt.id = COALESCE(a.agent_id, pr.agent_id, pa.agent_id)
              LEFT JOIN agent_profiles prof ON prof.id = agt.profile_id
              LEFT JOIN workflow_runs wr ON wr.id = COALESCE(tsk.run_id, pr.run_id)
             WHERE {where_sql}
             ORDER BY t.started_at_ms ASC, tu.observed_at_ms ASC
            """,
            tuple(params),
        )
        return [decode_analytics_usage(row) for row in rows]
