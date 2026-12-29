"""Store repository tests for Phase 3 templates, plans, snapshots, messages, handoffs, and gates."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from diacheirisi.core.templates import BUILTIN_WORKFLOW_TEMPLATES
from diacheirisi.schemas.domain import TaskContract
from diacheirisi.schemas.enums import ApprovalProfile, AttemptState
from diacheirisi.schemas.errors import StaleVersionError
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.store.database import Database
from diacheirisi.store.migrator import apply_migrations
from diacheirisi.store.repos.gates import GateRepository
from diacheirisi.store.repos.handoffs import HandoffRepository
from diacheirisi.store.repos.messages import MessageRepository
from diacheirisi.store.repos.plans import PlanRepository
from diacheirisi.store.repos.projects import ProjectRepository
from diacheirisi.store.repos.snapshots import SnapshotRepository
from diacheirisi.store.repos.tasks import TaskRepository
from diacheirisi.store.repos.templates import TemplateRepository, WorkflowTemplateRecord


# Seed minimal project, goal, run, agent, task, and attempt rows for repository tests.
async def _seed_run_and_task(
    db: Database,
) -> tuple[str, str, str, str, str]:
    proj_repo = ProjectRepository(db)
    task_repo = TaskRepository(db)
    async with db.write_tx() as tx:
        project = await proj_repo.create_project(
            tx,
            repo_identity="/tmp/p3-repo/.git",
            canonical_root="/tmp/p3-repo",
            name="p3-store-test",
        )
        goal = await proj_repo.create_goal(tx, project_id=project.id, user_request="Build P3")
        run = await proj_repo.create_run(
            tx,
            project_id=project.id,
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
            instructions="Implement changes",
        )
        agent = await task_repo.create_agent(
            tx, project_id=project.id, profile_id="default@1", logical_name="agt-1"
        )
        task_id = new_ulid("task")
        await task_repo.create_task(
            tx,
            project_id=project.id,
            contract=TaskContract(
                id=task_id, workflow_run_id=run.id, title="Task 1", objective="Obj"
            ),
            logical_key="task_1",
        )
        att = await task_repo.create_attempt(
            tx, task_id=task_id, agent_id=agent.id, attempt_no=1, base_sha="a" * 40
        )
    return project.id, run.id, agent.id, task_id, att.id


# Verify TemplateRepository idempotently seeds built-in templates and filters by category/name.
async def test_template_repository_seeds_and_queries_templates(tmp_path: Path) -> None:
    async with Database(tmp_path / "templates.sqlite") as db:
        await apply_migrations(db)
        repo = TemplateRepository(db)
        now = datetime.now(UTC)
        records = [
            WorkflowTemplateRecord(
                id="",
                name=t.name,
                category=t.category.value,
                version=t.version,
                description=t.description,
                definition_json=t.definition.model_dump_json(by_alias=True),
                definition_hash=t.definition_hash,
                is_builtin=True,
                created_by="system",
                created_at=now,
                updated_at=now,
            )
            for t in BUILTIN_WORKFLOW_TEMPLATES
        ]
        async with db.write_tx() as tx:
            first = await repo.ensure_builtin_templates(tx, records, now=now)
            second = await repo.ensure_builtin_templates(tx, records, now=now)

        assert len(first) == 5
        assert [r.id for r in first] == [r.id for r in second]
        feature_list = await repo.list_templates(category="feature")
        assert len(feature_list) == 1 and feature_list[0].name == "Feature"
        fetched = await repo.get_template_by_name("Bug fix")
        assert fetched is not None and fetched.category == "bug_fix"


# Verify PlanRepository sequences revisions, enforces hash on approval, and tracks replan proposals.
async def test_plan_repository_revisions_hash_approval_and_replans(tmp_path: Path) -> None:
    async with Database(tmp_path / "plans.sqlite") as db:
        await apply_migrations(db)
        _proj_id, run_id, _agt_id, _task_id, _att_id = await _seed_run_and_task(db)
        plan_repo = PlanRepository(db)

        async with db.write_tx() as tx:
            rev1 = await plan_repo.create_revision(
                tx,
                run_id=run_id,
                source="planner",
                proposal_json={"v": 1},
                definition_json={"name": "p1"},
                plan_hash="sha256:rev1",
                validation_json={"valid": True},
            )
            rev2 = await plan_repo.create_revision(
                tx,
                run_id=run_id,
                source="user",
                proposal_json={"v": 2},
                definition_json={"name": "p2"},
                plan_hash="sha256:rev2",
                validation_json={"valid": True},
            )
        assert rev1.revision == 1 and rev2.revision == 2
        latest = await plan_repo.get_latest_revision(run_id)
        assert latest is not None and latest.id == rev2.id

        async with db.write_tx() as tx:
            with pytest.raises(StaleVersionError):
                await plan_repo.mark_revision_approved(
                    tx, rev2.id, expected_hash="sha256:wrong", actor="local_user"
                )
            approved = await plan_repo.mark_revision_approved(
                tx, rev2.id, expected_hash="sha256:rev2", actor="local_user"
            )
            assert approved.approved_by == "local_user" and approved.approved_at is not None

            prop = await plan_repo.create_replan_proposal(
                tx,
                run_id=run_id,
                base_plan_revision=2,
                proposed_revision_id=rev2.id,
                trigger_type="blocker",
                reason="Blocked on schema",
                change_kind="scope_or_gate_change",
            )
            decided = await plan_repo.update_replan_proposal_status(
                tx,
                prop.id,
                status="APPROVED",
                decided_by="local_user",
                decision_reason="Looks good",
            )
            assert decided.status == "APPROVED" and decided.decided_by == "local_user"


# Verify SnapshotRepository reuse, staleness, and GateRepository snapshot_id + new gate types.
async def test_snapshot_and_gate_repositories_reuse_stale_and_new_types(tmp_path: Path) -> None:
    async with Database(tmp_path / "snapshots.sqlite") as db:
        await apply_migrations(db)
        proj_id, run_id, _agt_id, task_id, _att_id = await _seed_run_and_task(db)
        snap_repo = SnapshotRepository(db)
        gate_repo = GateRepository(db)

        async with db.write_tx() as tx:
            snap = await snap_repo.create_snapshot(
                tx,
                run_id=run_id,
                project_id=proj_id,
                upstream_set_hash="sha256:up1",
                upstream_task_ids=[task_id],
                upstream_candidate_shas={task_id: "b" * 40},
                branch_ref="refs/heads/diacheirisi/snap-1",
                base_sha="a" * 40,
            )
            snap_ready = await snap_repo.update_snapshot(
                tx,
                snap.id,
                expected_version=snap.version,
                state="READY",
                snapshot_sha="c" * 40,
                gate_summary={"scope": "PASS"},
            )
            with pytest.raises(StaleVersionError):
                await snap_repo.update_snapshot(tx, snap.id, expected_version=1, state="STALE")

            c_def = await gate_repo.upsert_gate_definition(
                tx,
                project_id=proj_id,
                name="api-contract",
                version=1,
                gate_type="contract",
                config={"mode": "schema_diff"},
                config_hash="sha256:cfg1",
            )
            s_def = await gate_repo.upsert_gate_definition(
                tx,
                project_id=proj_id,
                name="secret-scan",
                version=1,
                gate_type="security",
                config={"entropyThreshold": 4.5},
                config_hash="sha256:cfg2",
            )
            assert c_def.type == "contract" and s_def.type == "security"

            g_run = await gate_repo.create_gate_run(
                tx,
                project_id=proj_id,
                run_id=run_id,
                snapshot_id=snap_ready.id,
                gate_definition_id=c_def.id,
                gate_id="api-contract",
                gate_version=1,
                gate_type="contract",
                executor="diacheirisi",
                config_hash="sha256:cfg1",
                result="PASS",
            )

        reusable = await snap_repo.find_reusable_snapshot(run_id, "sha256:up1")
        assert reusable is not None and reusable.id == snap_ready.id
        snap_gates = await gate_repo.list_gate_runs(run_id=run_id, snapshot_id=snap_ready.id)
        assert len(snap_gates) == 1 and snap_gates[0].id == g_run.id

        async with db.write_tx() as tx:
            marked_snaps = await snap_repo.mark_snapshots_stale(
                tx, [snap_ready.id], reason="upstream_changed"
            )
            marked_gates = await gate_repo.mark_gate_runs_stale(
                tx, run_id=run_id, snapshot_id=snap_ready.id, reason="snapshot_stale"
            )
        assert marked_snaps == 1 and marked_gates == 1
        assert await snap_repo.find_reusable_snapshot(run_id, "sha256:up1") is None


# Verify MessageRepository delivery/expiration and HandoffRepository creation/target binding.
async def test_message_and_handoff_repositories(tmp_path: Path) -> None:
    async with Database(tmp_path / "msg_hnd.sqlite") as db:
        await apply_migrations(db)
        _proj_id, run_id, agt_id, task_id, att1_id = await _seed_run_and_task(db)
        task_repo = TaskRepository(db)
        msg_repo = MessageRepository(db)
        handoff_repo = HandoffRepository(db)

        async with db.write_tx() as tx:
            q_msg = await msg_repo.create_message(
                tx,
                run_id=run_id,
                producer_ref=att1_id,
                recipient_scope="user",
                task_id=task_id,
                attempt_id=att1_id,
                msg_type="QUESTION",
                content={"text": "Use Postgres?"},
                trust_level="untrusted_agent",
            )
            a_msg = await msg_repo.create_message(
                tx,
                run_id=run_id,
                producer_ref="local_user",
                recipient_scope=f"task:{task_id}",
                recipient_task_id=task_id,
                msg_type="ANSWER",
                content={"text": "Yes"},
                trust_level="user",
                reply_to_message_id=q_msg.id,
                delivery_attempt_id=att1_id,
            )
            expired_cnt = await msg_repo.expire_messages_for_attempt(tx, att1_id, reason="handoff")
            assert expired_cnt == 2

            hnd = await handoff_repo.create_handoff(
                tx,
                run_id=run_id,
                task_id=task_id,
                task_revision=1,
                from_attempt_id=att1_id,
                from_agent_id=agt_id,
                bundle_json={"objective": "Obj"},
                bundle_hash="sha256:hnd1",
                created_by="local_user",
                reason="Escalate",
            )
            await task_repo.update_attempt_state(tx, att1_id, state=AttemptState.FAILED)
            att2 = await task_repo.create_attempt(
                tx, task_id=task_id, agent_id=agt_id, attempt_no=2, base_sha="a" * 40
            )
            bound = await handoff_repo.bind_target_attempt(
                tx, hnd.id, to_attempt_id=att2.id, to_agent_id=agt_id
            )

        assert (await msg_repo.get_message(a_msg.id)) is not None
        assert (await msg_repo.get_message(q_msg.id)).state == "EXPIRED"  # type: ignore[union-attr]
        assert bound.to_attempt_id == att2.id
        assert len(await handoff_repo.list_handoffs_for_task(task_id)) == 1
