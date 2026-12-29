"""Direct unit tests for Phase 4 Store repositories and queries."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from diacheirisi.schemas.domain import PromptRecord, TaskContract, TurnUsageRecord, UsageBreakdown
from diacheirisi.schemas.enums import (
    AlertSeverity,
    AlertState,
    ApprovalDecisionChoice,
    ApprovalProfile,
    ApprovalState,
    AttemptState,
    DetectorKey,
    DispatchState,
    ExternalSessionOrigin,
    RecommendationStatus,
    RuntimeHostMode,
    SessionCompleteness,
    SupervisorRecommendationType,
    TurnKind,
    TurnStatus,
    UsageSource,
    UsageStatus,
)
from diacheirisi.schemas.errors import NotFoundError, StaleVersionError, StateConflictError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.schemas.supervisor import SupervisorRecommendationDetail
from diacheirisi.store.database import Database
from diacheirisi.store.migrator import apply_migrations
from diacheirisi.store.repos.alerts import AlertRepository
from diacheirisi.store.repos.approvals import ApprovalRepository
from diacheirisi.store.repos.external_sessions import ExternalSessionRepository
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.runtime import RuntimeRepository
from diacheirisi.store.repos.tasks import TaskRepository
from diacheirisi.store.repos.usage import UsageRepository


# Seed minimal project, run, profile, agent, and task rows inside a migrated SQLite DB.
async def _seed_base(db: Database) -> tuple[str, str, str, str]:
    proj_repo = ProjectRepository(db)
    task_repo = TaskRepository(db)
    async with db.write_tx() as tx:
        proj = await proj_repo.create_project(
            tx,
            repo_identity="/tmp/p4_repos/.git",
            canonical_root="/tmp/p4_repos",
            name="p4-repos",
        )
        goal = await proj_repo.create_goal(tx, project_id=proj.id, user_request="Repo unit tests")
        run = await proj_repo.create_run(
            tx,
            project_id=proj.id,
            goal_id=goal.id,
            base_sha="a" * 40,
            target_ref="main",
            approval_profile=ApprovalProfile.BALANCED,
        )
        await task_repo.ensure_profile(
            tx,
            profile_id="default@1",
            name="default",
            version=1,
            role="implementer",
            instructions="Implement",
        )
        agent = await task_repo.create_agent(
            tx,
            project_id=proj.id,
            profile_id="default@1",
            logical_name="worker-repo",
        )
        task = await task_repo.create_task(
            tx,
            project_id=proj.id,
            contract=TaskContract(
                id=new_ulid("task"),
                workflow_run_id=run.id,
                title="Repo Task",
                objective="Verify Phase 4 store methods",
            ),
        )
    return proj.id, run.id, agent.id, task.id


# Verify AlertRepository upsert/reopen, transition_alert, and mark_stale_for_target.
async def test_alert_repository_upsert_reopen_transitions_and_mark_stale(tmp_path: object) -> None:
    from pathlib import Path

    assert isinstance(tmp_path, Path)
    async with Database(tmp_path / "alerts.sqlite") as db:
        await apply_migrations(db)
        project_id, run_id, agent_id, task_id = await _seed_base(db)
        task_repo = TaskRepository(db)
        alerts_repo = AlertRepository(db)
        now = datetime(2026, 7, 1, 12, 0, 0, tzinfo=UTC)

        async with db.write_tx() as tx:
            att = await task_repo.create_attempt(
                tx,
                task_id=task_id,
                agent_id=agent_id,
                attempt_no=1,
                base_sha="a" * 40,
                lease_generation=2,
            )
            created = await alerts_repo.upsert_alert(
                tx,
                fingerprint="fp_repo_1",
                detector_key=DetectorKey.REPEATED_FAILURE,
                detector_version="detectors-v1",
                target_ref=att.id,
                severity=AlertSeverity.WARNING,
                confidence="high",
                title="Repeated fail",
                summary="Failed twice",
                project_id=project_id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=att.id,
                evidence_refs=("evt_1",),
                now=now,
            )
            assert created.state is AlertState.OPEN
            assert created.occurrence_count == 1
            assert created.reopened_count == 0

            # Increment while OPEN merges evidence_refs and bumps occurrence_count/version.
            inc = await alerts_repo.upsert_alert(
                tx,
                fingerprint="fp_repo_1",
                detector_key=DetectorKey.REPEATED_FAILURE,
                detector_version="detectors-v1",
                target_ref=att.id,
                severity=AlertSeverity.WARNING,
                confidence="high",
                title="Repeated fail",
                summary="Failed thrice",
                evidence_refs=("evt_1", "evt_2"),
                now=now + timedelta(seconds=5),
            )
            assert inc.id == created.id
            assert inc.occurrence_count == 2
            assert inc.reopened_count == 0
            assert inc.evidence_refs == ("evt_1", "evt_2")
            assert inc.version == 2

            # Optimistic version mismatch raises StaleVersionError.
            with pytest.raises(StaleVersionError):
                await alerts_repo.transition_alert(
                    tx,
                    created.id,
                    expected_version=1,
                    next_state=AlertState.ACKNOWLEDGED,
                    actor="user",
                )

            resolved = await alerts_repo.transition_alert(
                tx,
                created.id,
                expected_version=2,
                next_state=AlertState.RESOLVED,
                actor="user",
                reason="Fixed",
                now=now + timedelta(seconds=10),
            )
            assert resolved.state is AlertState.RESOLVED

            # Illegal transition RESOLVED -> DISMISSED raises StateConflictError.
            with pytest.raises(StateConflictError):
                await alerts_repo.transition_alert(
                    tx,
                    created.id,
                    expected_version=resolved.version,
                    next_state=AlertState.DISMISSED,
                    actor="user",
                )

            # Recurrence after RESOLVED reopens to OPEN and increments reopened_count.
            reopened = await alerts_repo.upsert_alert(
                tx,
                fingerprint="fp_repo_1",
                detector_key=DetectorKey.REPEATED_FAILURE,
                detector_version="detectors-v1",
                target_ref=att.id,
                severity=AlertSeverity.WARNING,
                confidence="high",
                title="Repeated fail",
                summary="Recurred",
                now=now + timedelta(seconds=20),
            )
            assert reopened.state is AlertState.OPEN
            assert reopened.reopened_count == 1
            assert reopened.occurrence_count == 3

            # mark_stale_for_target transitions matching PENDING recs < generation to STALE.
            rec_old = await alerts_repo.create_recommendation(
                tx,
                alert_id=created.id,
                run_id=run_id,
                task_id=task_id,
                target_attempt_id=att.id,
                target_generation=1,
                recommendation_type=SupervisorRecommendationType.PROPOSE_RETRY,
                assessment="Old gen",
                confidence="high",
                payload=SupervisorRecommendationDetail(
                    type=SupervisorRecommendationType.PROPOSE_RETRY,
                    task_id=task_id,
                    reason="Old gen",
                ),
            )
            rec_cur = await alerts_repo.create_recommendation(
                tx,
                alert_id=created.id,
                run_id=run_id,
                task_id=task_id,
                target_attempt_id=att.id,
                target_generation=2,
                recommendation_type=SupervisorRecommendationType.PROPOSE_RETRY,
                assessment="Current gen",
                confidence="high",
                payload=SupervisorRecommendationDetail(
                    type=SupervisorRecommendationType.PROPOSE_RETRY,
                    task_id=task_id,
                    reason="Current gen",
                ),
            )
            stale_count = await alerts_repo.mark_stale_for_target(
                tx,
                target_attempt_id=att.id,
                stale_below_generation=2,
                reason="attempt_gen_bumped",
            )
            assert stale_count == 1

        old_after = await alerts_repo.get_recommendation(rec_old.id)
        cur_after = await alerts_repo.get_recommendation(rec_cur.id)
        assert old_after is not None and old_after.status is RecommendationStatus.STALE
        assert cur_after is not None and cur_after.status is RecommendationStatus.PENDING


# Verify ExternalSessionRepository CRUD, decoded detail, cursors, and OS notifications.
async def test_external_session_repository_detail_cursors_and_notifications(
    tmp_path: object,
) -> None:
    from pathlib import Path

    assert isinstance(tmp_path, Path)
    async with Database(tmp_path / "external.sqlite") as db:
        await apply_migrations(db)
        repo = ExternalSessionRepository(db)
        now = datetime(2026, 7, 1, 12, 0, 0, tzinfo=UTC)

        async with db.write_tx() as tx:
            created = await repo.upsert_external_session(
                tx,
                account_scope="acct_1",
                codex_thread_id="codex_ext_1",
                origin=ExternalSessionOrigin.OBSERVED,
                source_label="/tmp/rollout.jsonl",
                cwd="/tmp/repo",
                title_preview="Initial preview",
                status="active",
                freshness_at=now,
                completeness=SessionCompleteness.PARTIAL,
                turn_count=1,
                observed_input_tokens=400,
                observed_cached_tokens=100,
                observed_output_tokens=50,
                observed_total_tokens=450,
                snapshot={
                    "turns": [
                        {
                            "turnId": "t_1",
                            "status": "completed",
                            "summary": "Ran tests",
                            "inputTokens": 400,
                            "cachedInputTokens": 100,
                            "outputTokens": 50,
                            "totalTokens": 450,
                        }
                    ]
                },
                now=now,
            )
            updated = await repo.upsert_external_session(
                tx,
                account_scope="acct_1",
                codex_thread_id="codex_ext_1",
                origin=ExternalSessionOrigin.OBSERVED,
                source_label="/tmp/rollout.jsonl",
                status="idle",
                freshness_at=now + timedelta(seconds=10),
                completeness=SessionCompleteness.COMPLETE,
                turn_count=1,
                observed_input_tokens=400,
                observed_cached_tokens=100,
                observed_output_tokens=50,
                observed_total_tokens=450,
                snapshot=created.snapshot,
                now=now + timedelta(seconds=10),
            )
            assert updated.id == created.id

            await repo.upsert_cursor(
                tx,
                file_path="/tmp/rollout.jsonl",
                inode=101,
                byte_offset=512,
                partial_line_buffer="partial",
                last_event_hash="abc",
                parser_status="OK",
                last_seen_at=now,
            )
            cursor2 = await repo.upsert_cursor(
                tx,
                file_path="/tmp/rollout.jsonl",
                inode=102,
                byte_offset=1024,
                partial_line_buffer="",
                last_event_hash="def",
                parser_status="ROTATED",
                last_seen_at=now + timedelta(seconds=5),
            )
            assert cursor2.inode == 102 and cursor2.byte_offset == 1024

            ntf = await repo.record_notification(
                tx,
                fingerprint="fp_ntf_1",
                severity=AlertSeverity.CRITICAL,
                title="Critical alert",
                body_redacted="Body text",
                target_ref="task_1",
                dispatched_os=True,
                now=now,
            )
            assert ntf.id.startswith("ntf_")

        detail = await repo.get_external_session_detail(created.id)
        assert detail is not None
        rec, turns, summary = detail
        assert rec.completeness is SessionCompleteness.COMPLETE
        assert len(turns) == 1 and turns[0].turn_id == "t_1"
        assert summary.total_tokens == 450
        assert summary.weighted_cache_hit_rate == pytest.approx(0.25)

        cur = await repo.get_cursor("/tmp/rollout.jsonl")
        assert cur is not None and cur.parser_status == "ROTATED"
        latest_ntf = await repo.latest_for_fingerprint("fp_ntf_1")
        assert latest_ntf is not None and latest_ntf.dispatched_os is True
        assert len(await repo.list_recent_notifications()) == 1


# Verify UsageRepository.query_prompt_usage_history (start+steer & LEFT JOIN) and analytics.
async def test_usage_repository_prompt_history_start_steer_and_analytics_left_join(
    tmp_path: object,
) -> None:
    from pathlib import Path

    assert isinstance(tmp_path, Path)
    async with Database(tmp_path / "usage.sqlite") as db:
        await apply_migrations(db)
        project_id, run_id, agent_id, task_id = await _seed_base(db)
        task_repo = TaskRepository(db)
        rt_repo = RuntimeRepository(db)
        usage_repo = UsageRepository(db)
        now = datetime(2026, 7, 1, 12, 0, 0, tzinfo=UTC)

        async with db.write_tx() as tx:
            host = await rt_repo.create_runtime_host(
                tx,
                mode=RuntimeHostMode.STDIO_CHILD,
                binary_version="0.179.0",
                protocol_fingerprint="sha256:fp",
                pid=999,
                socket_path=None,
                ownership_nonce="nonce_u",
                account_scope="acct_u",
            )
            att = await task_repo.create_attempt(
                tx, task_id=task_id, agent_id=agent_id, attempt_no=1, base_sha="a" * 40
            )
            thr_worker = await rt_repo.upsert_thread(
                tx,
                runtime_host_ref=host.id,
                account_scope="acct_u",
                codex_thread_id="codex_worker",
            )
            await rt_repo.bind_thread(tx, attempt_id=att.id, thread_id=thr_worker.id, generation=1)
            trn_worker = await rt_repo.create_turn(
                tx,
                thread_id=thr_worker.id,
                attempt_id=att.id,
                turn_kind=TurnKind.MANAGED.value,
                codex_turn_id="c_trn_w",
                input_hash="sha256:w",
                started_at=now,
            )
            await rt_repo.update_turn_status(
                tx, trn_worker.id, raw_status="completed", normalized_status=TurnStatus.COMPLETED
            )

            pmt_start = PromptRecord(
                prompt_id=new_ulid("pmt"),
                source="scheduler",
                input_kind="start",
                prompt_hash="sha256:s",
                project_id=project_id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=att.id,
                agent_id=agent_id,
                thread_id=thr_worker.id,
                turn_id=trn_worker.id,
                dispatch_state=DispatchState.DISPATCHED,
                shared_turn_usage=False,
                submitted_at=now,
            )
            pmt_steer = PromptRecord(
                prompt_id=new_ulid("pmt"),
                source="user",
                input_kind="steer",
                prompt_hash="sha256:st",
                project_id=project_id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=att.id,
                agent_id=agent_id,
                thread_id=thr_worker.id,
                turn_id=trn_worker.id,
                dispatch_state=DispatchState.DISPATCHED,
                shared_turn_usage=True,
                submitted_at=now + timedelta(seconds=1),
            )
            await usage_repo.create_prompt_record(tx, pmt_start)
            await usage_repo.create_prompt_record(tx, pmt_steer)
            await usage_repo.upsert_turn_usage(
                tx,
                TurnUsageRecord(
                    id=new_ulid("smp"),
                    thread_id=thr_worker.id,
                    turn_id=trn_worker.id,
                    prompt_id=pmt_start.prompt_id,
                    counter_epoch=0,
                    breakdown=UsageBreakdown(
                        input_tokens=500,
                        cached_input_tokens=200,
                        uncached_input_tokens=300,
                        output_tokens=50,
                        total_tokens=550,
                        cache_hit_rate=0.4,
                    ),
                    status=UsageStatus.FINAL,
                    source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
                    shared_turn_usage=False,
                    observed_at=now + timedelta(seconds=2),
                ),
            )

            # Supervisor & native_child turns (attempt_id=None) stay visible via LEFT JOIN.
            thr_sup = await rt_repo.upsert_thread(
                tx,
                runtime_host_ref=host.id,
                account_scope="acct_u",
                codex_thread_id="codex_sup",
            )
            trn_sup = await rt_repo.create_turn(
                tx,
                thread_id=thr_sup.id,
                attempt_id=None,
                turn_kind=TurnKind.SUPERVISOR.value,
                codex_turn_id="c_trn_sup",
                input_hash="sha256:sup",
                started_at=now + timedelta(seconds=3),
            )
            pmt_sup = PromptRecord(
                prompt_id=new_ulid("pmt"),
                source="supervisor",
                input_kind="start",
                prompt_hash="sha256:sup_p",
                project_id=project_id,
                run_id=run_id,
                task_id=task_id,
                attempt_id=None,
                agent_id=None,
                thread_id=thr_sup.id,
                turn_id=trn_sup.id,
                dispatch_state=DispatchState.DISPATCHED,
                shared_turn_usage=False,
                submitted_at=now + timedelta(seconds=3),
            )
            await usage_repo.create_prompt_record(tx, pmt_sup)
            await usage_repo.upsert_turn_usage(
                tx,
                TurnUsageRecord(
                    id=new_ulid("smp"),
                    thread_id=thr_sup.id,
                    turn_id=trn_sup.id,
                    prompt_id=pmt_sup.prompt_id,
                    counter_epoch=0,
                    breakdown=UsageBreakdown(
                        input_tokens=200,
                        cached_input_tokens=50,
                        uncached_input_tokens=150,
                        output_tokens=20,
                        total_tokens=220,
                        cache_hit_rate=0.25,
                    ),
                    status=UsageStatus.FINAL,
                    source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
                    observed_at=now + timedelta(seconds=4),
                ),
            )

            thr_child = await rt_repo.upsert_thread(
                tx,
                runtime_host_ref=host.id,
                account_scope="acct_u",
                codex_thread_id="codex_child",
                parent_thread_id=thr_worker.id,
                depth=1,
            )
            trn_child = await rt_repo.create_turn(
                tx,
                thread_id=thr_child.id,
                attempt_id=None,
                turn_kind=TurnKind.NATIVE_CHILD.value,
                codex_turn_id="c_trn_ch",
                input_hash="sha256:ch",
                started_at=now + timedelta(seconds=5),
            )
            await usage_repo.upsert_turn_usage(
                tx,
                TurnUsageRecord(
                    id=new_ulid("smp"),
                    thread_id=thr_child.id,
                    turn_id=trn_child.id,
                    prompt_id=None,
                    counter_epoch=0,
                    breakdown=UsageBreakdown(
                        input_tokens=100,
                        cached_input_tokens=20,
                        uncached_input_tokens=80,
                        output_tokens=10,
                        total_tokens=110,
                        cache_hit_rate=0.2,
                    ),
                    status=UsageStatus.FINAL,
                    source=UsageSource.APP_SERVER_CUMULATIVE_DELTA,
                    observed_at=now + timedelta(seconds=6),
                ),
            )

        page = await usage_repo.query_prompt_usage_history(run_id=run_id, sort_by="time")
        assert page.total_count == 3
        by_prompt = {item.prompt_id: item for item in page.items}
        assert by_prompt[pmt_start.prompt_id].shared_turn_usage is False
        assert by_prompt[pmt_steer.prompt_id].shared_turn_usage is True
        assert by_prompt[pmt_sup.prompt_id].turn_kind is TurnKind.SUPERVISOR
        assert by_prompt[pmt_sup.prompt_id].attempt_id is None

        analytics_rows = await usage_repo.query_analytics_usage(run_id=run_id)
        assert {row.turn_kind for row in analytics_rows} == {
            TurnKind.MANAGED,
            TurnKind.SUPERVISOR,
            TurnKind.NATIVE_CHILD,
        }


# Verify RuntimeRepository detached-host/generation, ApprovalRepository cancel, and reactivate.
async def test_runtime_approval_and_task_repo_phase4_helpers(tmp_path: object) -> None:
    from pathlib import Path

    assert isinstance(tmp_path, Path)
    async with Database(tmp_path / "rt_helpers.sqlite") as db:
        await apply_migrations(db)
        _project_id, _run_id, agent_id, task_id = await _seed_base(db)
        rt_repo = RuntimeRepository(db)
        apr_repo = ApprovalRepository(db)
        task_repo = TaskRepository(db)
        now = datetime(2026, 7, 1, 12, 0, 0, tzinfo=UTC)

        async with db.write_tx() as tx:
            stdio_host = await rt_repo.create_runtime_host(
                tx,
                mode=RuntimeHostMode.STDIO_CHILD,
                binary_version="0.179.0",
                protocol_fingerprint="sha256:fp",
                pid=111,
                socket_path=None,
                ownership_nonce="n_stdio",
                account_scope="acct_1",
                started_at=now,
            )
            stopped_det = await rt_repo.create_runtime_host(
                tx,
                mode=RuntimeHostMode.DETACHED_SOCKET,
                binary_version="0.179.0",
                protocol_fingerprint="sha256:fp",
                pid=222,
                socket_path="/tmp/old.sock",
                ownership_nonce="n_old",
                account_scope="acct_1",
                started_at=now + timedelta(seconds=1),
            )
            await rt_repo.mark_runtime_host_stopped(tx, stopped_det.id)
            active_det = await rt_repo.create_runtime_host(
                tx,
                mode=RuntimeHostMode.DETACHED_SOCKET,
                binary_version="0.179.0",
                protocol_fingerprint="sha256:fp",
                pid=333,
                socket_path="/tmp/live.sock",
                ownership_nonce="n_live",
                account_scope="acct_1",
                started_at=now + timedelta(seconds=2),
                process_start_time_ticks="777",
            )

        assert await rt_repo.get_max_connection_generation(active_det.id) == 0

        async with db.write_tx() as tx:
            conn1 = await rt_repo.create_connection(
                tx, runtime_host_id=active_det.id, connection_generation=1
            )
            await rt_repo.create_connection(
                tx, runtime_host_id=active_det.id, connection_generation=4
            )

            att = await task_repo.create_attempt(
                tx,
                task_id=task_id,
                agent_id=agent_id,
                attempt_no=1,
                base_sha="a" * 40,
                lease_generation=1,
            )
            # Non-RECONCILING attempt cannot be reactivated.
            with pytest.raises(StateConflictError):
                await task_repo.reactivate_reconciling_attempt(
                    tx, att.id, lease_generation=2, now=now
                )
            await task_repo.update_attempt_state(
                tx, att.id, state=AttemptState.RECONCILING, failure_code="LEASE_EXPIRED"
            )
            reactivated = await task_repo.reactivate_reconciling_attempt(
                tx, att.id, lease_generation=3, now=now
            )
            assert reactivated.state is AttemptState.ACTIVE
            assert reactivated.lease_generation == 3
            assert reactivated.failure_code is None

            thr = await rt_repo.upsert_thread(
                tx,
                runtime_host_ref=active_det.id,
                account_scope="acct_1",
                codex_thread_id="codex_thr_cancel",
            )
            trn = await rt_repo.create_turn(
                tx, thread_id=thr.id, attempt_id=att.id, input_hash="sha256:c"
            )
            from diacheirisi.schemas.domain import ApprovalRecord

            unk_old = ApprovalRecord(
                id=new_ulid("apr"),
                connection_generation=1,
                native_request_id="req_1",
                occurrence_id="occ_1",
                thread_id=thr.id,
                turn_id=trn.id,
                method="item/commandExecution/requestApproval",
                state=ApprovalState.UNKNOWN,
                created_at=now,
            )
            pend_same = ApprovalRecord(
                id=new_ulid("apr"),
                connection_generation=4,
                native_request_id="req_1",
                occurrence_id="occ_2",
                thread_id=thr.id,
                turn_id=trn.id,
                method="item/commandExecution/requestApproval",
                state=ApprovalState.PENDING,
                decision=ApprovalDecisionChoice.ALLOW_ONCE,
                created_at=now,
            )
            await apr_repo.create_approval(tx, connection_ref=conn1.id, record=unk_old)
            await apr_repo.create_approval(tx, connection_ref=conn1.id, record=pend_same)

            cancelled = await apr_repo.cancel_superseded_unknown_approvals(
                tx,
                thread_id=thr.id,
                turn_id=trn.id,
                native_request_id="req_1",
                method="item/commandExecution/requestApproval",
                new_generation=4,
                now=now,
            )
            assert cancelled == 1

            with pytest.raises(NotFoundError):
                await task_repo.reactivate_reconciling_attempt(
                    tx, "att_missing", lease_generation=1
                )

        assert await rt_repo.get_max_connection_generation(active_det.id) == 4
        assert await rt_repo.get_max_connection_generation(stdio_host.id) == 0
        latest_det = await rt_repo.find_latest_detached_host()
        assert latest_det is not None and latest_det.id == active_det.id
        unk_after = await apr_repo.get_approval(unk_old.id)
        pend_after = await apr_repo.get_approval(pend_same.id)
        assert unk_after is not None and unk_after.state is ApprovalState.CANCELLED
        assert pend_after is not None and pend_after.state is ApprovalState.PENDING
