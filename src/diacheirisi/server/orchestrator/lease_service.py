"""Generation-fenced lease management, background ttl/3 renewal, and expiry reconciliation."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from datetime import UTC, datetime

import structlog

from diacheirisi.core.leases import (
    LeaseRecord as CoreLeaseRecord,
)
from diacheirisi.core.leases import (
    assert_lease_fenced,
    compute_renew_interval_ms,
)
from diacheirisi.core.state_machines import transition_attempt, transition_task
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.enums import (
    AttemptState,
    LeaseResourceType,
    LeaseState,
    Severity,
    TaskStatus,
)
from diacheirisi.schemas.errors import DiacheirisiError, StateConflictError
from diacheirisi.schemas.events import EventScope
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.database import Database, WriteTransaction
from diacheirisi.store.repos.leases import LeaseRecord as StoreLeaseRecord
from diacheirisi.store.repos.leases import LeaseRepository, PathReservationRecord
from diacheirisi.store.repos.tasks import TaskRepository

_LOG = structlog.get_logger(__name__)


def _to_core_lease(rec: StoreLeaseRecord) -> CoreLeaseRecord:
    """Convert a store LeaseRecord into a core generation-fenced LeaseRecord."""
    return CoreLeaseRecord(
        id=rec.id,
        resource_type=LeaseResourceType(rec.resource_type),
        resource_key=rec.resource_key,
        owner_id=rec.owner_id,
        generation=rec.generation,
        ttl_seconds=rec.ttl_seconds,
        expires_at_ms=int(rec.expires_at.timestamp() * 1000),
        renewed_at_ms=int(rec.renewed_at.timestamp() * 1000),
        state=LeaseState(rec.state),
        created_at_ms=int(rec.created_at.timestamp() * 1000),
        updated_at_ms=int(rec.updated_at.timestamp() * 1000),
    )


class LeaseService:
    """Manages monotonic attempt/integration/workspace leases and ttl/3 renewal loops."""

    def __init__(
        self,
        *,
        db: Database,
        leases_repo: LeaseRepository,
        tasks_repo: TaskRepository,
        broker: EventBroker,
        config_getter: Callable[[], DiacheirisiConfig],
        runtime_connected_getter: Callable[[], bool],
    ) -> None:
        """Initialize lease service with store repositories and runtime connectivity probe."""
        self._db = db
        self._leases_repo = leases_repo
        self._tasks_repo = tasks_repo
        self._broker = broker
        self._config_getter = config_getter
        self._runtime_connected_getter = runtime_connected_getter
        self._renewal_task: asyncio.Task[None] | None = None
        self._ttl_override_seconds: float | None = None

    def set_ttl_override_seconds(self, ttl_seconds: float | None) -> None:
        """Configure a sub-second renewal cadence override for fast deterministic tests."""
        self._ttl_override_seconds = ttl_seconds

    def _effective_ttl_seconds(self) -> int:
        """Return configured integer lease TTL seconds."""
        return max(1, self._config_getter().scheduler.lease_ttl_seconds)

    def _renew_interval_seconds(self) -> float:
        """Compute background renewal sleep interval as ttl/3 seconds."""
        if self._ttl_override_seconds is not None and self._ttl_override_seconds > 0:
            return max(0.02, self._ttl_override_seconds / 3.0)
        return compute_renew_interval_ms(self._effective_ttl_seconds()) / 1000.0

    def start(self) -> None:
        """Start the background lease renewal and expiry sweep loop."""
        if self._renewal_task is not None and not self._renewal_task.done():
            return
        self._renewal_task = asyncio.create_task(self._renewal_loop())

    async def stop(self) -> None:
        """Stop the background lease renewal loop cleanly during shutdown."""
        if self._renewal_task is not None and not self._renewal_task.done():
            self._renewal_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._renewal_task
        self._renewal_task = None

    async def _renewal_loop(self) -> None:
        """Periodically renew observed leases and reconcile expired leases at ttl/3 cadence."""
        while True:
            await asyncio.sleep(self._renew_interval_seconds())
            try:
                await self.renew_observed_leases()
                await self.reconcile_expired_leases()
            except DiacheirisiError as exc:
                _LOG.warning("lease.renewal_sweep_failed", code=exc.code, error=exc.message)

    async def acquire_attempt_lease(
        self,
        tx: WriteTransaction,
        *,
        task_id: str,
        attempt_id: str,
        ttl_seconds: int | None = None,
        now: datetime | None = None,
    ) -> StoreLeaseRecord:
        """Acquire a monotonic generation-fenced lease for a task attempt inside tx."""
        ttl = self._effective_ttl_seconds() if ttl_seconds is None else max(1, ttl_seconds)
        return await self._leases_repo.acquire_lease(
            tx,
            resource_type=LeaseResourceType.ATTEMPT.value,
            resource_key=task_id,
            owner_id=attempt_id,
            ttl_seconds=ttl,
            now=now,
        )

    async def acquire_integration_lease(
        self,
        tx: WriteTransaction,
        *,
        repo_identity: str,
        run_id: str,
        ttl_seconds: int | None = None,
        now: datetime | None = None,
    ) -> StoreLeaseRecord:
        """Acquire an exclusive generation-fenced integration lease for repo_identity."""
        ttl = self._effective_ttl_seconds() if ttl_seconds is None else max(1, ttl_seconds)
        return await self._leases_repo.acquire_lease(
            tx,
            resource_type=LeaseResourceType.INTEGRATION.value,
            resource_key=repo_identity,
            owner_id=run_id,
            ttl_seconds=ttl,
            now=now,
        )

    async def reacquire_attempt_lease_preserving_reservations(
        self,
        tx: WriteTransaction,
        *,
        task_id: str,
        attempt_id: str,
        ttl_seconds: int | None = None,
        now: datetime | None = None,
    ) -> StoreLeaseRecord:
        """Renew or re-acquire an ACTIVE attempt lease while preserving path reservations."""
        ts = datetime.now(UTC) if now is None else now
        existing = await self._leases_repo.get_active_lease(
            LeaseResourceType.ATTEMPT.value,
            task_id,
        )
        if existing is not None:
            if existing.state == LeaseState.ACTIVE.value and existing.owner_id == attempt_id:
                renewed = await self._leases_repo.renew_active_leases(
                    tx, owner_ids=[attempt_id], now=ts
                )
                if renewed:
                    return renewed[0]
            # Transition RECONCILING/prior lease to RELEASED without releasing path_reservations.
            await self._leases_repo.transition_lease_state(
                tx,
                existing.id,
                expected_generation=existing.generation,
                state=LeaseState.RELEASED.value,
                now=ts,
            )
        return await self.acquire_attempt_lease(
            tx,
            task_id=task_id,
            attempt_id=attempt_id,
            ttl_seconds=ttl_seconds,
            now=ts,
        )

    async def assert_active_lease(
        self,
        lease_id: str,
        expected_generation: int,
        *,
        now: datetime | None = None,
    ) -> StoreLeaseRecord:
        """Assert that lease_id is ACTIVE, unexpired, and matches expected_generation."""
        rec = await self._leases_repo.get_lease(lease_id)
        ts = datetime.now(UTC) if now is None else now
        assert_lease_fenced(
            None if rec is None else _to_core_lease(rec),
            expected_lease_id=lease_id,
            expected_generation=expected_generation,
            now_ms=int(ts.timestamp() * 1000),
        )
        assert rec is not None
        return rec

    async def list_active_path_reservations(
        self, repo_identity: str
    ) -> list[PathReservationRecord]:
        """List ACTIVE path reservations for a repository common-dir identity."""
        return await self._leases_repo.list_active_path_reservations(repo_identity)

    async def get_active_attempt_lease(self, task_id: str) -> StoreLeaseRecord | None:
        """Return ACTIVE or RECONCILING attempt lease for task_id, if any."""
        return await self._leases_repo.get_active_lease(
            LeaseResourceType.ATTEMPT.value,
            task_id,
        )

    async def assert_active_attempt_lease(
        self,
        *,
        task_id: str,
        attempt_id: str,
        now: datetime | None = None,
    ) -> StoreLeaseRecord:
        """Assert the active lease for task_id/attempt_id is ACTIVE, unexpired, and owned."""
        active = await self._leases_repo.get_active_lease(
            LeaseResourceType.ATTEMPT.value,
            task_id,
        )
        if active is None:
            raise StateConflictError(
                f"Lease fencing violation: no active lease for attempt '{attempt_id}'",
                code="LEASE_FENCING_VIOLATION",
                details={"taskId": task_id, "attemptId": attempt_id},
            )
        if active.owner_id != attempt_id:
            raise StateConflictError(
                f"Lease fencing violation: lease owned by '{active.owner_id}', not '{attempt_id}'",
                code="LEASE_FENCING_VIOLATION",
                details={"taskId": task_id, "attemptId": attempt_id, "ownerId": active.owner_id},
            )
        return await self.assert_active_lease(active.id, active.generation, now=now)

    async def release_lease(
        self,
        tx: WriteTransaction,
        lease_id: str,
        *,
        expected_generation: int,
        now: datetime | None = None,
    ) -> StoreLeaseRecord:
        """Release a fenced lease and its active path reservations inside tx."""
        return await self._leases_repo.release_lease(
            tx,
            lease_id,
            expected_generation=expected_generation,
            now=now,
        )

    async def release_attempt_lease(
        self,
        tx: WriteTransaction,
        *,
        task_id: str,
        attempt_id: str,
        now: datetime | None = None,
    ) -> bool:
        """Release active lease and reservations owned by attempt_id; return True if released."""
        await self._leases_repo.release_path_reservations_for_attempt(tx, attempt_id, now=now)
        active = await self._leases_repo.get_active_lease(
            LeaseResourceType.ATTEMPT.value,
            task_id,
        )
        if active is not None and active.owner_id == attempt_id:
            await self._leases_repo.release_lease(
                tx,
                active.id,
                expected_generation=active.generation,
                now=now,
            )
            return True
        return False

    async def mark_lease_reconciling(
        self,
        tx: WriteTransaction,
        *,
        lease_id: str,
        expected_generation: int,
        now: datetime | None = None,
    ) -> StoreLeaseRecord:
        """Transition an ACTIVE lease to RECONCILING while retaining path locks."""
        return await self._leases_repo.transition_lease_state(
            tx,
            lease_id,
            expected_generation=expected_generation,
            state=LeaseState.RECONCILING.value,
            now=now,
        )

    async def renew_observed_leases(self, *, now: datetime | None = None) -> int:
        """Renew ACTIVE leases whose owners are actively observed by this runtime host."""
        if not self._runtime_connected_getter():
            return 0
        active_leases = await self._leases_repo.list_active_leases()
        observed_owners: list[str] = []
        for lease in active_leases:
            if lease.state != LeaseState.ACTIVE.value:
                continue
            if lease.resource_type == LeaseResourceType.INTEGRATION.value:
                observed_owners.append(lease.owner_id)
            elif lease.resource_type == LeaseResourceType.ATTEMPT.value:
                attempt = await self._tasks_repo.get_attempt(lease.owner_id)
                if attempt is not None and attempt.state in {
                    AttemptState.CREATED,
                    AttemptState.DISPATCHING,
                    AttemptState.ACTIVE,
                    AttemptState.STOP_REQUESTED,
                }:
                    observed_owners.append(lease.owner_id)
        if not observed_owners:
            return 0
        async with self._db.write_tx() as tx:
            renewed = await self._leases_repo.renew_active_leases(
                tx,
                owner_ids=observed_owners,
                now=now,
            )
        return len(renewed)

    async def reconcile_expired_leases(self, *, now: datetime | None = None) -> int:
        """Move expired ACTIVE leases to RECONCILING and fence owning attempts without retry."""
        ts = datetime.now(UTC) if now is None else now
        async with self._db.write_tx() as tx:
            expired = await self._leases_repo.mark_expired_leases_reconciling(tx, now=ts)

        for lease in expired:
            if lease.resource_type != LeaseResourceType.ATTEMPT.value:
                continue
            attempt = await self._tasks_repo.get_attempt(lease.owner_id)
            if attempt is None:
                continue
            task = await self._tasks_repo.get_task(attempt.task_id)
            async with self._db.write_tx() as tx:
                if attempt.state in {
                    AttemptState.CREATED,
                    AttemptState.DISPATCHING,
                    AttemptState.ACTIVE,
                    AttemptState.STOP_REQUESTED,
                }:
                    next_att = transition_attempt(attempt.state, AttemptState.RECONCILING)
                    await self._tasks_repo.update_attempt_state(
                        tx,
                        attempt.id,
                        state=next_att,
                        failure_code="LEASE_EXPIRED",
                        now=ts,
                    )
                if task is not None and task.status in {TaskStatus.RESERVED, TaskStatus.RUNNING}:
                    next_task = transition_task(task.status, TaskStatus.RECONCILING)
                    await self._tasks_repo.update_task_status(
                        tx,
                        task.id,
                        expected_version=task.version,
                        status=next_task,
                        last_error_code="LEASE_EXPIRED",
                        now=ts,
                    )
                env = await self._broker.emit_in_tx(
                    tx,
                    event_type="lease.expired",
                    source="orchestrator.lease",
                    scope=EventScope(
                        project_id=task.project_id if task else None,
                        run_id=task.run_id if task else None,
                        task_id=attempt.task_id,
                        attempt_id=attempt.id,
                    ),
                    payload={
                        "leaseId": lease.id,
                        "generation": lease.generation,
                        "resourceKey": lease.resource_key,
                    },
                    severity=Severity.WARNING,
                )
            if env is not None:
                self._broker.publish_envelope(env)
        return len(expired)
