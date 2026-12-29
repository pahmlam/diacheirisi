"""Per-turn token usage accounting, prompt tracking, staging, and baseline seeding."""

from __future__ import annotations

import hashlib
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import cast

import structlog

from diacheirisi.codex_adapter.protocol import RuntimeEvent
from diacheirisi.core.redaction import redact_text
from diacheirisi.core.usage import (
    TokenUsageSnapshot,
    TurnUsageState,
    apply_usage_snapshot,
    build_unallocated_usage_gap,
    create_turn_usage_state,
    mark_shared_turn_usage,
    mark_turn_finalized,
    seed_baseline_from_attach,
    to_turn_usage_record,
    validate_usage_snapshot,
)
from diacheirisi.schemas.domain import PromptRecord, TurnUsageRecord
from diacheirisi.schemas.enums import (
    BudgetScopeType,
    DispatchState,
    Severity,
    TurnKind,
    TurnStatus,
    UsageScopeKind,
    UsageStatus,
)
from diacheirisi.schemas.events import EventScope
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.server.orchestrator.budget_service import BudgetService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.database import Database
from diacheirisi.store.repos.budgets import BudgetRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.tasks import TaskRepository
from diacheirisi.store.repos.usage import UsageRepository, UsageSampleRecord, UsageUnallocatedRecord

_LOG = structlog.get_logger(__name__)
_MAX_FINALIZED_CACHE = 128
_MAX_STAGED_TURNS = 256


def _as_dict(value: object) -> dict[str, object] | None:
    """Narrow an arbitrary object into a string-keyed dictionary."""
    if not isinstance(value, dict):
        return None
    mapping = cast("dict[object, object]", value)
    return {str(k): v for k, v in mapping.items()}


def _as_int(value: object) -> int | None:
    """Narrow an object to int while rejecting booleans."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _parse_total_dict(total_raw: dict[str, object]) -> TokenUsageSnapshot | None:
    """Parse a raw total token dictionary into TokenUsageSnapshot."""
    inp = _as_int(total_raw.get("inputTokens"))
    cached = _as_int(total_raw.get("cachedInputTokens"))
    cache_write = _as_int(total_raw.get("cacheWriteInputTokens"))
    out = _as_int(total_raw.get("outputTokens"))
    reasoning = _as_int(total_raw.get("reasoningOutputTokens"))
    total_tokens = _as_int(total_raw.get("totalTokens"))

    if inp is None or out is None:
        return None

    return TokenUsageSnapshot(
        input_tokens=inp,
        cached_input_tokens=cached,
        cache_write_input_tokens=cache_write,
        output_tokens=out,
        reasoning_output_tokens=reasoning,
        runtime_reported_total_tokens=total_tokens,
    )


def _extract_total_snapshot(
    params: dict[str, object],
) -> tuple[TokenUsageSnapshot | None, dict[str, object]]:
    """Extract cumulative `tokenUsage.total` (never `last`) into TokenUsageSnapshot."""
    token_usage = _as_dict(params.get("tokenUsage")) or params
    total_raw = _as_dict(token_usage.get("total"))
    if total_raw is None:
        return None, {}

    return _parse_total_dict(total_raw), total_raw


def _parse_stored_sample_snapshot(raw_counter: dict[str, object]) -> TokenUsageSnapshot | None:
    """Parse persisted UsageSampleRecord.raw_counter (stored unwrapped or wrapped)."""
    snapshot = _parse_total_dict(raw_counter)
    if snapshot is not None:
        return snapshot
    wrapped, _ = _extract_total_snapshot(raw_counter)
    return wrapped


@dataclass(frozen=True, slots=True)
class _StagedSample:
    """Usage sample staged before turn/start returns its codex_turn_id."""

    sample: UsageSampleRecord
    snapshot: TokenUsageSnapshot


class UsageService:
    """Tracks prompt records, cumulative thread baselines, and per-turn token deltas."""

    def __init__(
        self,
        *,
        db: Database,
        usage_repo: UsageRepository,
        runtime_repo: RuntimeRepository,
        artifacts: ArtifactStore,
        broker: EventBroker,
        tasks_repo: TaskRepository | None = None,
        budgets_repo: BudgetRepository | None = None,
        budget_service: BudgetService | None = None,
    ) -> None:
        """Initialize usage service bound to repositories, artifact store, and SSE broker."""
        self._db = db
        self._usage_repo = usage_repo
        self._runtime_repo = runtime_repo
        self._artifacts = artifacts
        self._broker = broker
        self._tasks_repo = tasks_repo
        self._budgets_repo = budgets_repo
        self._budget_service = budget_service

        # Keyed by internal thread_id -> latest verified cumulative snapshot and counter epoch.
        self._thread_baselines: dict[str, tuple[TokenUsageSnapshot, str | None]] = {}
        self._thread_epochs: dict[str, int] = {}
        # Keyed by (internal_thread_id, codex_turn_id) -> TurnUsageState & internal turn_id.
        self._turn_states: dict[tuple[str, str], TurnUsageState] = {}
        self._internal_turn_ids: dict[tuple[str, str], str] = {}
        self._turn_scopes: dict[tuple[str, str], EventScope] = {}
        self._turn_usage_scopes: dict[tuple[str, str], UsageScopeKind] = {}
        self._turn_parent_usage_ids: dict[tuple[str, str], str] = {}
        self._turn_charge_budget: dict[tuple[str, str], bool] = {}
        self._staged: dict[tuple[str, str], list[_StagedSample]] = {}
        self._attaching_threads: dict[str, str | None] = {}
        self._finalized_order: deque[tuple[str, str]] = deque()

    def bind_budget_controls(
        self,
        *,
        tasks_repo: TaskRepository,
        budgets_repo: BudgetRepository,
        budget_service: BudgetService,
    ) -> None:
        """Attach task/budget dependencies after context wiring."""
        self._tasks_repo = tasks_repo
        self._budgets_repo = budgets_repo
        self._budget_service = budget_service

    async def rehydrate_from_db(self) -> None:
        """Restore per-thread latest verified baselines and counter epochs from SQLite (AC-49)."""
        samples = await self._usage_repo.list_latest_valid_samples_per_thread()
        for sample in samples:
            snapshot = _parse_stored_sample_snapshot(sample.raw_counter)
            if snapshot is None:
                continue
            prev_epoch = self._thread_epochs.get(sample.thread_id, 0)
            if sample.counter_epoch >= prev_epoch:
                self._thread_epochs[sample.thread_id] = sample.counter_epoch
                self._thread_baselines[sample.thread_id] = (snapshot, sample.sample_id)

    async def _rehydrate_turn_if_missing(
        self,
        internal_thread_id: str,
        codex_turn_id: str,
    ) -> bool:
        """Lazily restore TurnUsageState from SQLite on cache miss or post-restart (AC-50)."""
        key = (internal_thread_id, codex_turn_id)
        if key in self._turn_states:
            return True
        turn_rec = await self._runtime_repo.get_turn_by_codex_id(internal_thread_id, codex_turn_id)
        if turn_rec is None:
            return False
        existing = await self._usage_repo.get_turn_usage_by_internal_turn(
            internal_thread_id, turn_rec.id
        )
        if existing is None:
            return False

        samples = await self._usage_repo.list_samples_for_thread_epoch(
            internal_thread_id, existing.counter_epoch
        )
        by_id = {s.sample_id: s for s in samples}

        baseline_snap = TokenUsageSnapshot.zero()
        if existing.baseline_sample_id and existing.baseline_sample_id in by_id:
            parsed_base = _parse_stored_sample_snapshot(
                by_id[existing.baseline_sample_id].raw_counter
            )
            if parsed_base is not None:
                baseline_snap = parsed_base

        latest_snap: TokenUsageSnapshot | None = None
        latest_obs_ms: int | None = None
        end_sample: UsageSampleRecord | None = None
        if existing.end_sample_id and existing.end_sample_id in by_id:
            end_sample = by_id[existing.end_sample_id]
            parsed_end = _parse_stored_sample_snapshot(end_sample.raw_counter)
            if parsed_end is not None:
                latest_snap = parsed_end
                latest_obs_ms = int(end_sample.observed_at.timestamp() * 1000)

        seen_ids: set[str] = set()
        seen_snaps: set[TokenUsageSnapshot] = set()
        if end_sample is not None:
            # Never treat unapplied samples persisted before a crash as already applied (AC-56).
            for smp in samples:
                if smp.turn_id != codex_turn_id:
                    continue
                if (
                    smp.sample_id != end_sample.sample_id
                    and smp.observed_at > end_sample.observed_at
                ):
                    continue
                seen_ids.add(smp.sample_id)
                if smp.validation_state == "valid":
                    snap_obj = _parse_stored_sample_snapshot(smp.raw_counter)
                    if snap_obj is not None:
                        seen_snaps.add(snap_obj)

        thread_rec = await self._runtime_repo.get_thread(internal_thread_id)
        acct_ns = thread_rec.account_scope if thread_rec is not None else "acct_unknown"
        is_anomalous = (
            existing.status in {UsageStatus.UNKNOWN, UsageStatus.PARTIAL}
            and existing.coverage_reason is not None
        )
        self._turn_states[key] = TurnUsageState(
            record_id=existing.id,
            account_namespace=acct_ns,
            thread_id=internal_thread_id,
            turn_id=codex_turn_id,
            counter_epoch=existing.counter_epoch,
            prompt_id=existing.prompt_id,
            baseline_total=baseline_snap,
            baseline_sample_id=existing.baseline_sample_id,
            latest_total=latest_snap,
            latest_sample_id=existing.end_sample_id,
            latest_observed_at_ms=latest_obs_ms,
            seen_sample_ids=frozenset(seen_ids),
            seen_snapshots=frozenset(seen_snaps),
            revision=existing.revision,
            status=existing.status,
            source=existing.source,
            shared_turn_usage=existing.shared_turn_usage,
            is_anomalous=is_anomalous,
            coverage_reason=existing.coverage_reason,
        )
        self._internal_turn_ids[key] = turn_rec.id

        project_id: str | None = None
        run_id: str | None = None
        task_id: str | None = None
        agent_id: str | None = None
        if self._tasks_repo is not None and turn_rec.attempt_id is not None:
            attempt = await self._tasks_repo.get_attempt(turn_rec.attempt_id)
            if attempt is not None:
                agent_id = attempt.agent_id
                task_id = attempt.task_id
                task = await self._tasks_repo.get_task(attempt.task_id)
                if task is not None:
                    project_id = task.project_id
                    run_id = task.run_id
        elif existing.prompt_id is not None:
            prompt_rec = await self._usage_repo.get_prompt_record(existing.prompt_id)
            if prompt_rec is not None:
                project_id = prompt_rec.project_id
                run_id = prompt_rec.run_id
                task_id = prompt_rec.task_id
                agent_id = prompt_rec.agent_id
        if (
            project_id is None
            and thread_rec is not None
            and thread_rec.parent_thread_id is not None
            and self._tasks_repo is not None
        ):
            parent_scope = await self._resolve_parent_thread_scope(thread_rec.parent_thread_id)
            project_id = parent_scope.project_id
            run_id = parent_scope.run_id
            task_id = parent_scope.task_id
            agent_id = parent_scope.agent_id
        self._turn_scopes[key] = EventScope(
            project_id=project_id,
            run_id=run_id,
            task_id=task_id,
            attempt_id=turn_rec.attempt_id,
            agent_id=agent_id,
            thread_id=internal_thread_id,
            turn_id=turn_rec.id,
        )
        self._turn_usage_scopes[key] = existing.usage_scope
        self._turn_charge_budget[key] = turn_rec.turn_kind != TurnKind.SUPERVISOR.value
        if existing.parent_turn_usage_id is not None:
            self._turn_parent_usage_ids[key] = existing.parent_turn_usage_id
        return True

    async def _resolve_parent_thread_scope(self, parent_thread_id: str) -> EventScope:
        """Resolve project/run/task/agent scope from a parent thread's latest turn or binding."""
        parent_usages = await self._usage_repo.list_turn_usage(thread_id=parent_thread_id)
        if parent_usages:
            latest = parent_usages[-1]
            parent_turn = await self._runtime_repo.get_turn(latest.turn_id)
            if (
                parent_turn is not None
                and parent_turn.attempt_id is not None
                and self._tasks_repo is not None
            ):
                att = await self._tasks_repo.get_attempt(parent_turn.attempt_id)
                if att is not None:
                    tsk = await self._tasks_repo.get_task(att.task_id)
                    if tsk is not None:
                        return EventScope(
                            project_id=tsk.project_id,
                            run_id=tsk.run_id,
                            task_id=tsk.id,
                            attempt_id=att.id,
                            agent_id=att.agent_id,
                            thread_id=parent_thread_id,
                        )
        return EventScope(thread_id=parent_thread_id)

    async def mark_thread_usage_scope(
        self,
        internal_thread_id: str,
        usage_scope: UsageScopeKind,
        *,
        reason: str | None = None,
    ) -> None:
        """Update cached and persisted usage_scope on active/latest turns of internal_thread_id."""
        for key in [k for k in self._turn_states if k[0] == internal_thread_id]:
            self._turn_usage_scopes[key] = usage_scope
        existing = await self._usage_repo.list_turn_usage(thread_id=internal_thread_id)
        if not existing:
            return
        latest = existing[-1]
        if latest.usage_scope is usage_scope:
            return
        updated = latest.model_copy(
            update={
                "usage_scope": usage_scope,
                "revision": latest.revision + 1,
                "coverage_reason": reason if reason is not None else latest.coverage_reason,
            }
        )
        async with self._db.write_tx() as tx:
            await self._usage_repo.upsert_turn_usage(
                tx,
                updated,
                revision_reason=reason or f"usage_scope:{usage_scope.value}",
            )

    def mark_thread_attaching(
        self,
        internal_thread_id: str,
        *,
        expected_historical_codex_turn_id: str | None,
    ) -> None:
        """Expect a historical attach usage snapshot on thread/resume or thread/fork."""
        self._attaching_threads[internal_thread_id] = expected_historical_codex_turn_id

    def get_baseline(self, internal_thread_id: str) -> tuple[TokenUsageSnapshot, str | None]:
        """Return the current cumulative baseline snapshot and sample ID for a thread."""
        return self._thread_baselines.get(internal_thread_id, (TokenUsageSnapshot.zero(), None))

    def get_epoch(self, internal_thread_id: str) -> int:
        """Return the active counter epoch for a thread."""
        return self._thread_epochs.get(internal_thread_id, 0)

    def bump_epoch(self, internal_thread_id: str) -> int:
        """Advance counter epoch when a thread attaches/resumes or counters reset."""
        next_epoch = self._thread_epochs.get(internal_thread_id, 0) + 1
        self._thread_epochs[internal_thread_id] = next_epoch
        return next_epoch

    async def create_prompt_record(
        self,
        *,
        source: str,
        input_kind: str,
        prompt_text: str,
        project_id: str | None,
        run_id: str | None,
        task_id: str | None,
        attempt_id: str | None,
        agent_id: str | None,
        thread_id: str | None,
        turn_id: str | None = None,
        shared_turn_usage: bool = False,
    ) -> PromptRecord:
        """Redact, hash, and persist a PromptRecord before sending a start/steer prompt."""
        now = datetime.now(UTC)
        prompt_hash = f"sha256:{hashlib.sha256(prompt_text.encode('utf-8')).hexdigest()}"
        preview_text = redact_text(prompt_text)[:512]
        blob = await self._artifacts.store_text(preview_text, redact=True)
        prompt_id = new_ulid("pmt")
        async with self._db.write_tx() as tx:
            art = await self._artifacts.record_metadata(
                tx,
                blob=blob,
                producer_ref=prompt_id,
                artifact_type="prompt_preview",
                created_at=now,
            )
            record = PromptRecord(
                prompt_id=prompt_id,
                source=source,
                input_kind=input_kind,
                prompt_hash=prompt_hash,
                redacted_preview_ref=art.id,
                project_id=project_id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=attempt_id,
                agent_id=agent_id,
                thread_id=thread_id,
                turn_id=turn_id,
                dispatch_state=DispatchState.PENDING,
                shared_turn_usage=shared_turn_usage,
                submitted_at=now,
            )
            await self._usage_repo.create_prompt_record(tx, record)
        return record

    async def mark_prompt_dispatched(
        self,
        prompt_id: str,
        *,
        dispatch_state: DispatchState,
        internal_turn_id: str | None = None,
        shared_turn_usage: bool | None = None,
    ) -> PromptRecord:
        """Update prompt dispatch outcome and correlated internal turn ID."""
        async with self._db.write_tx() as tx:
            return await self._usage_repo.update_prompt_dispatch(
                tx,
                prompt_id,
                dispatch_state=dispatch_state,
                turn_id=internal_turn_id,
                shared_turn_usage=shared_turn_usage,
            )

    async def register_turn_started(
        self,
        *,
        account_scope: str,
        internal_thread_id: str,
        internal_turn_id: str,
        codex_turn_id: str,
        prompt_id: str | None,
        scope: EventScope,
        model: str | None = None,
        effort: str | None = None,
        usage_scope: UsageScopeKind = UsageScopeKind.SELF_ONLY,
        parent_turn_usage_id: str | None = None,
        charge_budget: bool = True,
    ) -> TurnUsageRecord:
        """Initialize TurnUsageState from current baseline and flush any staged samples."""
        baseline, baseline_sample_id = self.get_baseline(internal_thread_id)
        epoch = self.get_epoch(internal_thread_id)
        state = create_turn_usage_state(
            record_id=new_ulid("smp"),
            account_namespace=account_scope,
            thread_id=internal_thread_id,
            turn_id=codex_turn_id,
            counter_epoch=epoch,
            baseline_total=baseline,
            baseline_sample_id=baseline_sample_id,
            prompt_id=prompt_id,
        )
        key = (internal_thread_id, codex_turn_id)
        self._turn_states[key] = state
        self._internal_turn_ids[key] = internal_turn_id
        self._turn_scopes[key] = scope
        self._turn_usage_scopes[key] = usage_scope
        self._turn_charge_budget[key] = charge_budget
        if parent_turn_usage_id is not None:
            self._turn_parent_usage_ids[key] = parent_turn_usage_id

        now = datetime.now(UTC)
        # Convert TurnUsageState (which stores codex_turn_id for event matching) to DB row
        # backed by internal_turn_id FK.
        db_record = to_turn_usage_record(state, observed_at=now).model_copy(
            update={
                "turn_id": internal_turn_id,
                "usage_scope": usage_scope,
                "parent_turn_usage_id": parent_turn_usage_id,
            }
        )
        async with self._db.write_tx() as tx:
            persisted = await self._usage_repo.upsert_turn_usage(
                tx,
                db_record,
                model=model,
                effort=effort,
            )
        self._turn_states[key] = replace(state, record_id=persisted.id)

        staged_items = self._staged.pop(key, [])
        for staged in staged_items:
            await self._apply_and_persist(
                key=key,
                snapshot=staged.snapshot,
                sample=staged.sample,
                is_final_boundary=False,
            )
        return persisted

    async def mark_steer_shared(
        self,
        *,
        internal_thread_id: str,
        codex_turn_id: str,
        prompt_id: str,
    ) -> None:
        """Mark both PromptRecord and TurnUsageRecord as shared_turn_usage on steer (AC-52)."""
        key = (internal_thread_id, codex_turn_id)
        async with self._db.write_tx() as tx:
            await self._usage_repo.update_prompt_dispatch(
                tx,
                prompt_id,
                dispatch_state=DispatchState.DISPATCHED,
                turn_id=self._internal_turn_ids.get(key),
                shared_turn_usage=True,
            )
            state = self._turn_states.get(key)
            if state is not None:
                updated_state = mark_shared_turn_usage(state)
                self._turn_states[key] = updated_state
                internal_tid = self._internal_turn_ids[key]
                db_rec = to_turn_usage_record(
                    updated_state, observed_at=datetime.now(UTC)
                ).model_copy(update={"turn_id": internal_tid})
                await self._usage_repo.upsert_turn_usage(tx, db_rec)

    async def handle_usage_event(
        self,
        event: RuntimeEvent,
        *,
        account_scope: str,
    ) -> None:
        """Ingest `thread/tokenUsage/updated`, staging early samples and computing deltas."""
        if event.thread_id is None:
            return
        thread_rec = await self._runtime_repo.get_thread_by_codex_id(account_scope, event.thread_id)
        if thread_rec is None:
            return

        params = _as_dict(event.payload.get("params")) or event.payload
        snapshot, raw_total = _extract_total_snapshot(params)
        if snapshot is None:
            _LOG.warning(
                "usage.sample.missing_total",
                thread_id=thread_rec.id,
                generation=event.connection_generation,
            )
            return

        codex_turn_id = event.turn_id
        if codex_turn_id is None:
            raw_tid = params.get("turnId")
            codex_turn_id = raw_tid if isinstance(raw_tid, str) else None

        # Rehydrate turn state before persisting the incoming sample so it is not marked seen.
        rehydrated = False
        if (
            thread_rec.id not in self._attaching_threads
            and codex_turn_id is not None
            and (thread_rec.id, codex_turn_id) not in self._turn_states
        ):
            rehydrated = await self._rehydrate_turn_if_missing(thread_rec.id, codex_turn_id)

        is_valid, invalid_reason = validate_usage_snapshot(snapshot)
        sample = UsageSampleRecord(
            sample_id=new_ulid("smp"),
            account_namespace=account_scope,
            thread_id=thread_rec.id,
            turn_id=codex_turn_id,
            counter_epoch=self.get_epoch(thread_rec.id),
            connection_generation=event.connection_generation,
            scope="thread_total",
            raw_counter=raw_total,
            native_event_ref=f"{event.method}:{codex_turn_id or ''}",
            observed_at=event.received_at,
            validation_state="valid" if is_valid else "invalid",
        )

        if thread_rec.id in self._attaching_threads:
            expected_hist = self._attaching_threads.get(thread_rec.id)
            key_candidate = (thread_rec.id, codex_turn_id or "")
            if key_candidate not in self._turn_states:
                async with self._db.write_tx() as tx:
                    await self._usage_repo.record_usage_sample(tx, sample)
                # P0 D-2: seed baseline from historical attach snapshot without inflating next turn.
                seeded, ok, reason = seed_baseline_from_attach(
                    snapshot,
                    snapshot_turn_id=codex_turn_id,
                    expected_historical_turn_id=expected_hist,
                )
                if ok:
                    self._thread_baselines[thread_rec.id] = (seeded, sample.sample_id)
                else:
                    _LOG.warning("usage.attach.invalid_baseline", reason=reason)
                self._attaching_threads.pop(thread_rec.id, None)
                return

        if codex_turn_id is None:
            async with self._db.write_tx() as tx:
                await self._usage_repo.record_usage_sample(tx, sample)
            return

        key = (thread_rec.id, codex_turn_id)
        if (
            key not in self._turn_states
            and not rehydrated
            and thread_rec.parent_thread_id is not None
        ):
            existing_turn = await self._runtime_repo.get_turn_by_codex_id(
                thread_rec.id, codex_turn_id
            )
            if existing_turn is None:
                async with self._db.write_tx() as tx:
                    existing_turn = await self._runtime_repo.create_turn(
                        tx,
                        thread_id=thread_rec.id,
                        attempt_id=None,
                        turn_kind=TurnKind.NATIVE_CHILD.value,
                        codex_turn_id=codex_turn_id,
                        raw_status="inProgress",
                        normalized_status=TurnStatus.IN_PROGRESS,
                        input_hash=hashlib.sha256(
                            f"native_child:{thread_rec.id}:{codex_turn_id}".encode()
                        ).hexdigest(),
                    )
            parent_usages = await self._usage_repo.list_turn_usage(
                thread_id=thread_rec.parent_thread_id
            )
            parent_usage_id = parent_usages[-1].id if parent_usages else None
            parent_scope = await self._resolve_parent_thread_scope(thread_rec.parent_thread_id)
            child_scope = parent_scope.model_copy(
                update={
                    "thread_id": thread_rec.id,
                    "turn_id": existing_turn.id,
                    "connection_generation": event.connection_generation,
                }
            )
            await self.register_turn_started(
                account_scope=account_scope,
                internal_thread_id=thread_rec.id,
                internal_turn_id=existing_turn.id,
                codex_turn_id=codex_turn_id,
                prompt_id=None,
                scope=child_scope,
                usage_scope=UsageScopeKind(thread_rec.usage_scope),
                parent_turn_usage_id=parent_usage_id,
            )

        if key not in self._turn_states and not rehydrated:
            async with self._db.write_tx() as tx:
                await self._usage_repo.record_usage_sample(tx, sample)
            # Stage event arriving before turn/start response correlates codex_turn_id.
            if key not in self._staged and len(self._staged) >= _MAX_STAGED_TURNS:
                oldest_key = next(iter(self._staged))
                self._staged.pop(oldest_key, None)
            self._staged.setdefault(key, []).append(_StagedSample(sample=sample, snapshot=snapshot))
            return

        if not is_valid:
            _LOG.warning(
                "usage.sample.invalid",
                thread_id=thread_rec.id,
                turn_id=codex_turn_id,
                reason=invalid_reason,
            )

        await self._apply_and_persist(
            key=key,
            snapshot=snapshot,
            sample=sample,
            is_final_boundary=False,
        )

    async def finalize_turn(
        self,
        *,
        internal_thread_id: str,
        codex_turn_id: str,
    ) -> TurnUsageRecord | None:
        """Finalize turn usage at verified turn terminal boundary."""
        key = (internal_thread_id, codex_turn_id)
        if key not in self._turn_states:
            await self._rehydrate_turn_if_missing(internal_thread_id, codex_turn_id)
        state = self._turn_states.get(key)
        internal_turn_id = self._internal_turn_ids.get(key)
        if state is None or internal_turn_id is None:
            return None

        final_state = mark_turn_finalized(state)
        if final_state.status is not state.status and final_state.revision == state.revision:
            final_state = replace(final_state, revision=final_state.revision + 1)
        self._turn_states[key] = final_state
        if not final_state.is_anomalous and final_state.latest_total is not None:
            self._thread_baselines[internal_thread_id] = (
                final_state.latest_total,
                final_state.latest_sample_id,
            )

        now = datetime.now(UTC)
        thread_rec = await self._runtime_repo.get_thread(internal_thread_id)
        eff_usage_scope = (
            UsageScopeKind(thread_rec.usage_scope)
            if thread_rec is not None
            else self._turn_usage_scopes.get(key, UsageScopeKind.SELF_ONLY)
        )
        db_rec = to_turn_usage_record(
            final_state,
            observed_at=now,
            finalized_at=now if final_state.status is UsageStatus.FINAL else None,
        ).model_copy(
            update={
                "turn_id": internal_turn_id,
                "usage_scope": eff_usage_scope,
                "parent_turn_usage_id": self._turn_parent_usage_ids.get(key),
            }
        )
        scope = self._turn_scopes.get(
            key, EventScope(thread_id=internal_thread_id, turn_id=internal_turn_id)
        )
        async with self._db.write_tx() as tx:
            persisted = await self._usage_repo.upsert_turn_usage(
                tx,
                db_rec,
                revision_reason="turn_finalized",
                evidence_refs=(
                    (final_state.latest_sample_id,) if final_state.latest_sample_id else ()
                ),
            )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="runtime.usage.turn.finalized",
                source="orchestrator.usage",
                scope=scope,
                payload={"turnUsage": persisted.model_dump(by_alias=True, mode="json")},
                severity=(
                    Severity.WARNING if persisted.status is UsageStatus.UNKNOWN else Severity.INFO
                ),
            )
        if env is not None:
            self._broker.publish_envelope(env)
        self._record_finalized_and_prune(key)
        return persisted

    def _record_finalized_and_prune(self, key: tuple[str, str]) -> None:
        """Bound in-memory turn state and staged caches after a turn reaches terminal state."""
        self._staged.pop(key, None)
        if key not in self._finalized_order:
            self._finalized_order.append(key)
        while len(self._finalized_order) > _MAX_FINALIZED_CACHE:
            evicted = self._finalized_order.popleft()
            self._turn_states.pop(evicted, None)
            self._internal_turn_ids.pop(evicted, None)
            self._turn_scopes.pop(evicted, None)
            self._turn_usage_scopes.pop(evicted, None)
            self._turn_parent_usage_ids.pop(evicted, None)
            self._turn_charge_budget.pop(evicted, None)

    def _budget_scopes_for_event(self, scope: EventScope) -> tuple[tuple[str, str], ...]:
        """Derive hierarchical budget ledger scopes from an EventScope."""
        scopes: list[tuple[str, str]] = [(BudgetScopeType.GLOBAL.value, "global")]
        if scope.project_id is not None:
            scopes.append((BudgetScopeType.PROJECT.value, scope.project_id))
        if scope.run_id is not None:
            scopes.append((BudgetScopeType.RUN.value, scope.run_id))
        if scope.task_id is not None:
            scopes.append((BudgetScopeType.TASK.value, scope.task_id))
        return tuple(scopes)

    async def reconcile_thread_usage_gap(
        self,
        *,
        account_namespace: str,
        internal_thread_id: str,
        counter_epoch: int,
        interval_start_turn_id: str | None,
        interval_end_turn_id: str | None,
        baseline_total: TokenUsageSnapshot,
        end_total: TokenUsageSnapshot,
        affected_internal_turn_ids: Sequence[str] = (),
        scope: EventScope | None = None,
        reason: str = "missing_intermediate_turn_snapshots",
    ) -> UsageUnallocatedRecord:
        """Record an unallocated multi-turn usage jump without splitting tokens evenly (AC-51)."""
        gap = build_unallocated_usage_gap(
            account_namespace=account_namespace,
            thread_id=internal_thread_id,
            counter_epoch=counter_epoch,
            interval_start_turn_id=interval_start_turn_id,
            interval_end_turn_id=interval_end_turn_id,
            baseline_total=baseline_total,
            end_total=end_total,
            reason=reason,
        )
        delta_payload = gap.breakdown.model_dump(by_alias=True, mode="json")
        unknown_tokens = gap.breakdown.total_tokens or 0
        eff_scope = scope if scope is not None else EventScope(thread_id=internal_thread_id)
        budget_scopes = self._budget_scopes_for_event(eff_scope)
        now = datetime.now(UTC)

        async with self._db.write_tx() as tx:
            rec = await self._usage_repo.record_usage_unallocated(
                tx,
                account_namespace=account_namespace,
                thread_id=internal_thread_id,
                counter_epoch=counter_epoch,
                interval_start_turn_id=interval_start_turn_id,
                interval_end_turn_id=interval_end_turn_id,
                delta=delta_payload,
                reason=gap.reason,
                now=now,
            )
            for internal_tid in affected_internal_turn_ids:
                existing = await self._usage_repo.get_turn_usage_by_internal_turn(
                    internal_thread_id, internal_tid
                )
                if existing is not None:
                    next_status = (
                        UsageStatus.PARTIAL
                        if existing.breakdown.total_tokens is not None
                        else UsageStatus.UNKNOWN
                    )
                    updated_rec = existing.model_copy(
                        update={
                            "revision": existing.revision + 1,
                            "status": next_status,
                            "coverage_reason": gap.reason,
                        }
                    )
                    await self._usage_repo.upsert_turn_usage(
                        tx,
                        updated_rec,
                        revision_reason="unallocated_multi_turn_gap",
                        evidence_refs=(rec.id,),
                    )
            if unknown_tokens > 0 and self._budgets_repo is not None and budget_scopes:
                await self._budgets_repo.apply_token_delta(
                    tx,
                    scopes=budget_scopes,
                    delta_consumed=0,
                    delta_unknown=unknown_tokens,
                    now=now,
                )
            env = await self._broker.emit_in_tx(
                tx,
                event_type="runtime.usage.gap_recorded",
                source="orchestrator.usage",
                scope=eff_scope,
                payload={"unallocatedId": rec.id, "reason": gap.reason, "delta": delta_payload},
                severity=Severity.WARNING,
            )
        if env is not None:
            self._broker.publish_envelope(env)
        return rec

    async def _apply_and_persist(
        self,
        *,
        key: tuple[str, str],
        snapshot: TokenUsageSnapshot,
        sample: UsageSampleRecord,
        is_final_boundary: bool,
    ) -> None:
        """Apply cumulative snapshot, atomically persist usage + budget ledger delta (AC-56)."""
        state = self._turn_states[key]
        internal_turn_id = self._internal_turn_ids[key]
        obs_ms = int(sample.observed_at.timestamp() * 1000)
        result = apply_usage_snapshot(
            state,
            sample_id=sample.sample_id,
            observed_at_ms=obs_ms,
            total_snapshot=snapshot,
            snapshot_turn_id=key[1],
            is_final_boundary=is_final_boundary,
        )
        if result.is_duplicate:
            return

        self._turn_states[key] = result.state
        if not result.state.is_anomalous and result.state.latest_total is not None:
            self._thread_baselines[key[0]] = (
                result.state.latest_total,
                result.state.latest_sample_id,
            )

        thread_rec = await self._runtime_repo.get_thread(key[0])
        eff_usage_scope = (
            UsageScopeKind(thread_rec.usage_scope)
            if thread_rec is not None
            else self._turn_usage_scopes.get(key, UsageScopeKind.SELF_ONLY)
        )
        db_rec = to_turn_usage_record(
            result.state,
            observed_at=sample.observed_at,
            finalized_at=sample.observed_at if result.state.status is UsageStatus.FINAL else None,
        ).model_copy(
            update={
                "turn_id": internal_turn_id,
                "usage_scope": eff_usage_scope,
                "parent_turn_usage_id": self._turn_parent_usage_ids.get(key),
            }
        )
        scope = self._turn_scopes.get(key, EventScope(thread_id=key[0], turn_id=internal_turn_id))
        event_type = (
            "runtime.usage.turn.corrected" if result.is_correction else "runtime.usage.turn.updated"
        )
        reason = (
            result.state.coverage_reason
            if not result.is_valid_sample
            else ("late_correction" if result.is_correction else "usage_delta_updated")
        )
        charge_budget = self._turn_charge_budget.get(key, True)
        has_budget = self._budgets_repo is not None or self._budget_service is not None
        budget_scopes = self._budget_scopes_for_event(scope) if charge_budget and has_budget else ()
        became_anomalous = not state.is_anomalous and result.state.is_anomalous

        async with self._db.write_tx() as tx:
            (
                persisted,
                _delta_consumed,
                updated_ledgers,
            ) = await self._usage_repo.ingest_turn_usage_and_update_ledgers(
                tx,
                sample=sample,
                record=db_rec,
                budget_scopes=budget_scopes,
                revision_reason=reason,
                evidence_refs=(sample.sample_id,),
                now=sample.observed_at,
            )
            if became_anomalous and self._budgets_repo is not None and budget_scopes:
                extra_ledgers = await self._budgets_repo.apply_token_delta(
                    tx,
                    scopes=budget_scopes,
                    delta_consumed=0,
                    delta_unknown=1,
                    now=sample.observed_at,
                )
                updated_ledgers = extra_ledgers
            env = await self._broker.emit_in_tx(
                tx,
                event_type=event_type,
                source="orchestrator.usage",
                scope=scope,
                payload={"turnUsage": persisted.model_dump(by_alias=True, mode="json")},
                severity=Severity.WARNING if not result.is_valid_sample else Severity.INFO,
            )
        if env is not None:
            self._broker.publish_envelope(env)
        if updated_ledgers and self._budget_service is not None:
            await self._budget_service.process_updated_ledgers(updated_ledgers)
