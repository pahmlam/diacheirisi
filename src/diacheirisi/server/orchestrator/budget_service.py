"""Hierarchical budget ledger initialization, slot reservations, headroom, and thresholds."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime

from diacheirisi.core.budget import (
    BudgetAdmissionResult,
    evaluate_budget_admission,
    evaluate_budget_thresholds,
)
from diacheirisi.core.budget import (
    BudgetLedgerRecord as CoreBudgetLedgerRecord,
)
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.enums import BudgetDimension, BudgetScopeType, Severity
from diacheirisi.schemas.events import EventScope
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.database import Database, WriteTransaction
from diacheirisi.store.repos.budgets import BudgetLedgerRecord as StoreBudgetLedgerRecord
from diacheirisi.store.repos.budgets import BudgetRepository
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.tasks import TaskRecord

_GLOBAL_SCOPE_ID = "global"


def to_core_ledger(rec: StoreBudgetLedgerRecord) -> CoreBudgetLedgerRecord:
    """Convert a store BudgetLedgerRecord into a core BudgetLedgerRecord."""
    return CoreBudgetLedgerRecord(
        id=rec.id,
        scope_type=BudgetScopeType(rec.scope_type),
        scope_id=rec.scope_id,
        dimension=BudgetDimension(rec.dimension),
        limit_value=rec.limit_value,
        reserved=rec.reserved,
        consumed=rec.consumed,
        unknown_amount=rec.unknown_amount,
        warned_at_ms=None if rec.warned_at is None else int(rec.warned_at.timestamp() * 1000),
        halted_at_ms=None if rec.halted_at is None else int(rec.halted_at.timestamp() * 1000),
        freshness_ms=int(rec.freshness.timestamp() * 1000),
        version=rec.version,
        updated_at_ms=int(rec.updated_at.timestamp() * 1000),
    )


class BudgetService:
    """Coordinates durable budget ledgers, slot accounting, headroom, and threshold alerts."""

    def __init__(
        self,
        *,
        db: Database,
        budgets_repo: BudgetRepository,
        projects_repo: ProjectRepository,
        broker: EventBroker,
        config_getter: Callable[[], DiacheirisiConfig],
    ) -> None:
        """Initialize budget service with repository, event broker, and config hook."""
        self._db = db
        self._budgets_repo = budgets_repo
        self._projects_repo = projects_repo
        self._broker = broker
        self._config_getter = config_getter
        self._interrupt_run_cb: Callable[[str, str], Awaitable[int]] | None = None

    def set_interrupt_run_cb(self, cb: Callable[[str, str], Awaitable[int]]) -> None:
        """Register callback to interrupt active turns in a run on budget exceed."""
        self._interrupt_run_cb = cb

    async def initialize_run_ledgers(
        self,
        tx: WriteTransaction,
        *,
        project_id: str,
        run_id: str,
        soft_token_limit: int | None,
        max_active_tasks: int,
        tasks: Sequence[TaskRecord],
        now: datetime | None = None,
    ) -> None:
        """Initialize global, project, run, and task budget ledgers atomically at run creation."""
        cfg = self._config_getter()
        ts = datetime.now(UTC) if now is None else now
        await self._budgets_repo.ensure_ledger(
            tx,
            scope_type=BudgetScopeType.GLOBAL.value,
            scope_id=_GLOBAL_SCOPE_ID,
            dimension=BudgetDimension.SLOTS.value,
            limit_value=cfg.scheduler.max_active_managed_attempts,
            now=ts,
        )
        await self._budgets_repo.ensure_ledger(
            tx,
            scope_type=BudgetScopeType.GLOBAL.value,
            scope_id=_GLOBAL_SCOPE_ID,
            dimension=BudgetDimension.TOKENS.value,
            limit_value=cfg.budget.default_soft_token_limit,
            now=ts,
        )
        await self._budgets_repo.ensure_ledger(
            tx,
            scope_type=BudgetScopeType.PROJECT.value,
            scope_id=project_id,
            dimension=BudgetDimension.SLOTS.value,
            limit_value=cfg.scheduler.max_active_per_project,
            now=ts,
        )
        await self._budgets_repo.ensure_ledger(
            tx,
            scope_type=BudgetScopeType.RUN.value,
            scope_id=run_id,
            dimension=BudgetDimension.SLOTS.value,
            limit_value=max_active_tasks,
            now=ts,
        )
        await self._budgets_repo.ensure_ledger(
            tx,
            scope_type=BudgetScopeType.RUN.value,
            scope_id=run_id,
            dimension=BudgetDimension.TOKENS.value,
            limit_value=(
                soft_token_limit
                if soft_token_limit is not None
                else cfg.budget.default_soft_token_limit
            ),
            now=ts,
        )
        for task in tasks:
            await self._budgets_repo.ensure_ledger(
                tx,
                scope_type=BudgetScopeType.TASK.value,
                scope_id=task.id,
                dimension=BudgetDimension.ATTEMPTS.value,
                limit_value=task.contract.budget.max_attempts,
                now=ts,
            )
            await self._budgets_repo.ensure_ledger(
                tx,
                scope_type=BudgetScopeType.TASK.value,
                scope_id=task.id,
                dimension=BudgetDimension.TURNS.value,
                limit_value=task.contract.budget.max_turns_per_attempt,
                now=ts,
            )
            await self._budgets_repo.ensure_ledger(
                tx,
                scope_type=BudgetScopeType.TASK.value,
                scope_id=task.id,
                dimension=BudgetDimension.TOKENS.value,
                limit_value=task.contract.budget.soft_token_limit,
                now=ts,
            )

    async def reserve_task_slot(
        self,
        tx: WriteTransaction,
        *,
        project_id: str,
        run_id: str,
        task_id: str,
        now: datetime | None = None,
    ) -> None:
        """Reserve concurrency slots across global, project, and run ledgers."""
        for scope_type, scope_id in (
            (BudgetScopeType.GLOBAL.value, _GLOBAL_SCOPE_ID),
            (BudgetScopeType.PROJECT.value, project_id),
            (BudgetScopeType.RUN.value, run_id),
        ):
            await self._budgets_repo.reserve_slot(
                tx,
                scope_type,
                scope_id,
                dimension=BudgetDimension.SLOTS.value,
                amount=1,
                now=now,
            )
        await self._budgets_repo.increment_consumed(
            tx,
            scope_type=BudgetScopeType.TASK.value,
            scope_id=task_id,
            dimension=BudgetDimension.ATTEMPTS.value,
            delta=1,
            now=now,
        )

    async def release_task_slot(
        self,
        tx: WriteTransaction,
        *,
        project_id: str,
        run_id: str,
        now: datetime | None = None,
    ) -> None:
        """Release reserved concurrency slots across global, project, and run ledgers."""
        for scope_type, scope_id in (
            (BudgetScopeType.GLOBAL.value, _GLOBAL_SCOPE_ID),
            (BudgetScopeType.PROJECT.value, project_id),
            (BudgetScopeType.RUN.value, run_id),
        ):
            await self._budgets_repo.release_slot(
                tx,
                scope_type,
                scope_id,
                dimension=BudgetDimension.SLOTS.value,
                amount=1,
                now=now,
            )

    async def get_ledgers_for_task(
        self,
        *,
        project_id: str,
        run_id: str,
        task_id: str,
    ) -> list[StoreBudgetLedgerRecord]:
        """Fetch all applicable ledgers across global, project, run, and task scopes."""
        return await self._budgets_repo.get_ledgers_for_scopes(
            (
                (BudgetScopeType.GLOBAL.value, _GLOBAL_SCOPE_ID),
                (BudgetScopeType.PROJECT.value, project_id),
                (BudgetScopeType.RUN.value, run_id),
                (BudgetScopeType.TASK.value, task_id),
            )
        )

    async def get_run_ledgers(
        self, *, project_id: str, run_id: str
    ) -> list[StoreBudgetLedgerRecord]:
        """Fetch global, project, and run ledgers for RunDetailResponse summary."""
        return await self._budgets_repo.get_ledgers_for_scopes(
            (
                (BudgetScopeType.GLOBAL.value, _GLOBAL_SCOPE_ID),
                (BudgetScopeType.PROJECT.value, project_id),
                (BudgetScopeType.RUN.value, run_id),
            )
        )

    async def check_admission_budget(
        self,
        *,
        project_id: str,
        run_id: str,
        task_id: str,
        exclude_slots: bool = False,
    ) -> BudgetAdmissionResult:
        """Check token headroom, unknown usage tolerance, and attempt limits (AC-64)."""
        cfg = self._config_getter()
        ledgers = await self.get_ledgers_for_task(
            project_id=project_id,
            run_id=run_id,
            task_id=task_id,
        )
        core_ledgers = [
            to_core_ledger(rec)
            for rec in ledgers
            if not (exclude_slots and rec.dimension == BudgetDimension.SLOTS.value)
        ]
        return evaluate_budget_admission(
            core_ledgers,
            admission_headroom_percent=cfg.budget.admission_headroom_percent,
            unknown_usage_tolerance=cfg.budget.unknown_usage_tolerance,
        )

    async def process_updated_ledgers(
        self,
        updated_ledgers: Sequence[StoreBudgetLedgerRecord],
    ) -> None:
        """Emit budget.warning / budget.exceeded on threshold crossings and interrupt if enabled."""
        if not updated_ledgers:
            return
        cfg = self._config_getter()
        now = datetime.now(UTC)
        runs_to_interrupt: list[tuple[str, str]] = []

        for ledger in updated_ledgers:
            status = evaluate_budget_thresholds(
                to_core_ledger(ledger),
                warn_percent=cfg.budget.warn_percent,
            )
            if not status.should_warn and not status.should_halt:
                continue

            async with self._db.write_tx() as tx:
                await self._budgets_repo.mark_threshold_flags(
                    tx,
                    scope_type=ledger.scope_type,
                    scope_id=ledger.scope_id,
                    dimension=ledger.dimension,
                    warned_at=now if status.should_warn else None,
                    halted_at=now if status.should_halt else None,
                    now=now,
                )
                scope = self._scope_for_ledger(ledger)
                if status.should_warn:
                    warn_env = await self._broker.emit_in_tx(
                        tx,
                        event_type="budget.warning",
                        source="orchestrator.budget",
                        scope=scope,
                        payload={
                            "scopeType": ledger.scope_type,
                            "scopeId": ledger.scope_id,
                            "dimension": ledger.dimension,
                            "consumed": ledger.consumed,
                            "limitValue": ledger.limit_value,
                            "warnPercent": cfg.budget.warn_percent,
                        },
                        severity=Severity.WARNING,
                    )
                    if warn_env is not None:
                        self._broker.publish_envelope(warn_env)
                if status.should_halt:
                    halt_env = await self._broker.emit_in_tx(
                        tx,
                        event_type="budget.exceeded",
                        source="orchestrator.budget",
                        scope=scope,
                        payload={
                            "scopeType": ledger.scope_type,
                            "scopeId": ledger.scope_id,
                            "dimension": ledger.dimension,
                            "consumed": ledger.consumed,
                            "limitValue": ledger.limit_value,
                            "overshoot": status.is_overshoot,
                        },
                        severity=Severity.ERROR,
                    )
                    if halt_env is not None:
                        self._broker.publish_envelope(halt_env)

            if status.should_halt and ledger.scope_type == BudgetScopeType.RUN.value:
                run = await self._projects_repo.get_run(ledger.scope_id)
                if run is not None and bool(run.policy_overrides.get("interruptOnBudgetExceeded")):
                    runs_to_interrupt.append(
                        (
                            run.id,
                            f"Run token soft limit exceeded "
                            f"({ledger.consumed}/{ledger.limit_value})",
                        )
                    )

        if self._interrupt_run_cb is not None:
            for run_id, reason in runs_to_interrupt:
                await self._interrupt_run_cb(run_id, reason)

    @staticmethod
    def _scope_for_ledger(ledger: StoreBudgetLedgerRecord) -> EventScope:
        """Build an EventScope matching the ledger's scope_type and scope_id."""
        if ledger.scope_type == BudgetScopeType.PROJECT.value:
            return EventScope(project_id=ledger.scope_id)
        if ledger.scope_type == BudgetScopeType.RUN.value:
            return EventScope(run_id=ledger.scope_id)
        if ledger.scope_type == BudgetScopeType.TASK.value:
            return EventScope(task_id=ledger.scope_id)
        return EventScope()
