"""Tests for ArtifactStore, CommandJournal, IdempotencyStore (AC-41), and AuditRepository."""

import hashlib
from datetime import UTC, datetime
from pathlib import Path

import pytest

from diacheirisi.schemas.domain import CommandIntent
from diacheirisi.schemas.enums import CommandState
from diacheirisi.schemas.errors import IdempotencyConflictError, StateConflictError, StorageError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store.artifacts import ArtifactStore
from diacheirisi.store.audit import AuditRepository
from diacheirisi.store.database import Database
from diacheirisi.store.journal import CommandJournal, IdempotencyStore
from diacheirisi.store.migrator import apply_migrations


# Verify ArtifactStore redacts secrets before hashing/writing and persists metadata cleanly.
async def test_artifact_store_redacts_before_hashing_and_reads_verified(tmp_path: Path) -> None:
    db_path = tmp_path / "artifacts.sqlite"
    store = ArtifactStore(tmp_path / "artifacts")
    raw_secret_text = (
        "Authorization: Bearer top_secret_jwt_12345\n"
        "token=sk-proj-abcdefghijklmnopqrstuvwxyz123456\n"
        "ok output\n"
    )

    blob = await store.store_text(raw_secret_text, redact=True)
    disk_path = store.root / blob.storage_key
    assert disk_path.is_file()
    disk_text = disk_path.read_text(encoding="utf-8")
    assert "top_secret_jwt_12345" not in disk_text
    assert "sk-proj-" not in disk_text
    assert "[REDACTED]" in disk_text
    assert blob.sha256 == hashlib.sha256(disk_text.encode("utf-8")).hexdigest()
    assert await store.read_text(blob.sha256) == disk_text

    async with Database(db_path) as db:
        await apply_migrations(db)
        async with db.write_tx() as tx:
            meta = await store.record_metadata(
                tx,
                blob=blob,
                producer_ref="att_test",
                artifact_type="turn_output",
                provenance={"turnId": "trn_1"},
            )
        fetched = await store.get_metadata(db, meta.id)
        assert fetched is not None
        assert fetched.sha256 == blob.sha256
        assert await store.list_referenced_sha256s(db) == {blob.sha256}


# Verify ArtifactStore detects SHA-256 corruption on read and sweeps orphan files.
async def test_artifact_store_detects_hash_mismatch_and_sweeps_orphans(tmp_path: Path) -> None:
    store = ArtifactStore(tmp_path / "artifacts")
    keep_blob = await store.store_text("keep this artifact", redact=False)
    drop_blob = await store.store_text("orphan artifact", redact=False)

    orphan_tmp = store.root / keep_blob.sha256[:2] / f".{keep_blob.sha256}.tmp.123"
    orphan_tmp.write_text("partial", encoding="utf-8")

    removed = await store.sweep_orphans({keep_blob.sha256})
    assert removed == 2
    assert (store.root / keep_blob.storage_key).is_file()
    assert not (store.root / drop_blob.storage_key).exists()
    assert not orphan_tmp.exists()

    # Corrupt the kept blob on disk and verify read fails closed with StorageError.
    (store.root / keep_blob.storage_key).write_text("tampered content", encoding="utf-8")
    with pytest.raises(StorageError, match="SHA-256"):
        await store.read_bytes(keep_blob.sha256)


# Verify CommandJournal persists write-ahead intents, enforces valid transitions, and lists active.
async def test_command_journal_lifecycle_and_unresolved_listing(tmp_path: Path) -> None:
    db_path = tmp_path / "journal.sqlite"
    async with Database(db_path) as db:
        await apply_migrations(db)
        journal = CommandJournal(db)
        now = datetime(2026, 6, 1, 0, 0, 0, tzinfo=UTC)

        op_obs = new_ulid("op")
        op_unk = new_ulid("op")
        async with db.write_tx() as tx:
            await journal.record_intent(
                tx,
                CommandIntent(
                    operation_id=op_obs,
                    idempotency_key="k1",
                    actor="user",
                    target="task:t1",
                    target_generation=1,
                    expected_version=1,
                    intent_hash="h1",
                    created_at=now,
                    updated_at=now,
                ),
            )
            await journal.record_intent(
                tx,
                CommandIntent(
                    operation_id=op_unk,
                    idempotency_key="k2",
                    actor="user",
                    target="task:t2",
                    target_generation=1,
                    expected_version=1,
                    intent_hash="h2",
                    created_at=now,
                    updated_at=now,
                ),
            )

        async with db.write_tx() as tx:
            await journal.transition_state(tx, op_obs, CommandState.IN_FLIGHT)
            await journal.transition_state(tx, op_obs, CommandState.ACKNOWLEDGED)
            await journal.transition_state(tx, op_obs, CommandState.OBSERVED, result_ref="att_123")
            await journal.transition_state(tx, op_unk, CommandState.UNKNOWN)

        observed = await journal.get_operation(op_obs)
        assert observed is not None
        assert observed.state is CommandState.OBSERVED
        assert observed.result_ref == "att_123"

        unresolved = await journal.list_unresolved()
        assert [item.operation_id for item in unresolved] == [op_unk]

        with pytest.raises(StateConflictError):
            async with db.write_tx() as tx:
                await journal.transition_state(tx, op_obs, CommandState.IN_FLIGHT)


# Verify AC-41 IdempotencyStore replays identical payloads and rejects conflicting payload hashes.
async def test_ac41_idempotency_store_replay_and_conflict(tmp_path: Path) -> None:
    db_path = tmp_path / "idempotency.sqlite"
    async with Database(db_path) as db:
        await apply_migrations(db)
        idem = IdempotencyStore(db)

        async with db.write_tx() as tx:
            saved = await idem.save(
                tx,
                actor="local-session",
                route="POST:/api/v1/projects/p1/tasks",
                key="req-001",
                payload_hash="sha256:aaa",
                response_status=201,
                response_json='{"id":"task_1"}',
            )
            assert saved.response_status == 201

        replayed = await idem.lookup(
            actor="local-session",
            route="POST:/api/v1/projects/p1/tasks",
            key="req-001",
            payload_hash="sha256:aaa",
        )
        assert replayed is not None
        assert replayed.response_json == '{"id":"task_1"}'

        with pytest.raises(IdempotencyConflictError) as lookup_exc:
            await idem.lookup(
                actor="local-session",
                route="POST:/api/v1/projects/p1/tasks",
                key="req-001",
                payload_hash="sha256:bbb",
            )
        assert lookup_exc.value.code == "IDEMPOTENCY_CONFLICT"
        assert lookup_exc.value.http_status == 409

        with pytest.raises(IdempotencyConflictError):
            async with db.write_tx() as tx:
                await idem.save(
                    tx,
                    actor="local-session",
                    route="POST:/api/v1/projects/p1/tasks",
                    key="req-001",
                    payload_hash="sha256:bbb",
                    response_status=201,
                    response_json='{"id":"task_2"}',
                )


# Verify AuditRepository appends immutable redacted entries ordered newest-first.
async def test_audit_repository_appends_redacted_entries_in_order(tmp_path: Path) -> None:
    db_path = tmp_path / "audit.sqlite"
    async with Database(db_path) as db:
        await apply_migrations(db)
        audit = AuditRepository(db)

        async with db.write_tx() as tx:
            await audit.append(
                tx,
                actor="user",
                action="approval.decide",
                target="apr_1",
                reason="approved with Bearer leak_token_12345",
                created_at=datetime(2026, 6, 1, 0, 0, 1, tzinfo=UTC),
            )
            await audit.append(
                tx,
                actor="user",
                action="task.dispatch",
                target="task_1",
                reason="initial dispatch",
                created_at=datetime(2026, 6, 1, 0, 0, 2, tzinfo=UTC),
            )

        all_entries = await audit.list_entries()
        assert [entry.action for entry in all_entries] == ["task.dispatch", "approval.decide"]
        apr_entries = await audit.list_entries(target="apr_1")
        assert len(apr_entries) == 1
        assert "leak_token_12345" not in apr_entries[0].reason
        assert "[REDACTED]" in apr_entries[0].reason
