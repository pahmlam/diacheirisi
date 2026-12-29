"""Deterministic synthetic workload and scale DB seeder for Phase 5 NFR benchmarks."""

from __future__ import annotations

import json
import math
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from diacheirisi.schemas.domain import TaskContract, TaskDependency, TaskScope
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    DependencyCondition,
    ExecutionTrust,
    RunStatus,
    TaskStatus,
    TaskType,
    TrustStatus,
    WorkspaceMode,
)
from diacheirisi.schemas.ids import new_ulid
from diacheirisi.schemas.workflow import WorkflowDefinition, WorkflowTaskTemplate
from diacheirisi.store.database import Database
from diacheirisi.store.migrator import apply_migrations


@dataclass(frozen=True, slots=True)
class SeedScaleResult:
    """Identifiers and counts produced by seeding a 10p / 1kt / 100ke workload DB."""

    db_path: Path
    project_ids: tuple[str, ...]
    run_ids: tuple[str, ...]
    task_ids: tuple[str, ...]
    trigger_run_id: str
    trigger_upstream_task_id: str
    trigger_downstream_task_id: str
    thread_id: str
    event_count: int
    db_size_bytes: int


# Compute exact nearest-rank percentile (p in 0..100) for sorted or unsorted samples.
def percentile(samples_ms: list[float], pct: float) -> float:
    """Return the nearest-rank percentile of a non-empty list of latency samples."""
    if not samples_ms:
        raise ValueError("Cannot compute percentile of empty sample list")
    ordered = sorted(samples_ms)
    rank = max(1, math.ceil((pct / 100.0) * len(ordered)))
    return ordered[min(len(ordered) - 1, rank - 1)]


# Seed a deterministic SQLite database with 10 projects, 1,000 tasks, and 100,000 events.
async def seed_scale_database(
    db_path: Path,
    *,
    project_count: int = 10,
    tasks_per_project: int = 100,
    event_count: int = 100_000,
    prompt_count: int = 500,
    base_repo_dir: Path | None = None,
) -> SeedScaleResult:
    """Populate SQLite with deterministic scale fixtures using batched transactions."""
    async with Database(db_path) as db:
        await apply_migrations(db)

    now = datetime.now(UTC)
    now_ms = int(now.timestamp() * 1000)
    root_prefix = str(base_repo_dir) if base_repo_dir is not None else "/tmp/nfr_repos"
    base_sha = "a" * 40

    project_ids: list[str] = []
    run_ids: list[str] = []
    task_ids: list[str] = []
    trigger_run_id = ""
    trigger_upstream_task_id = ""
    trigger_downstream_task_id = ""
    first_agent_id = ""

    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = NORMAL")
        conn.execute("BEGIN")

        profile_id = "default@1"
        conn.execute(
            """
            INSERT OR IGNORE INTO agent_profiles (
                id, name, version, role, instructions, config_json, enabled, created_at_ms
            ) VALUES (?, 'default', 1, 'implementer', 'Execute NFR workload.', '{}', 1, ?)
            """,
            (profile_id, now_ms),
        )

        # Create a single synthetic runtime host + thread for prompt/usage linkage.
        host_id = new_ulid("host")
        conn.execute(
            """
            INSERT INTO runtime_hosts (
                id, mode, binary_version, protocol_fingerprint, pid, started_at_ms,
                socket_path, ownership_nonce, account_scope, health
            ) VALUES (?, 'stdio-child', '0.180.0', 'sha256:nfr', 99999, ?, NULL,
                      'nonce-nfr', 'acct_fake_01', 'STOPPED')
            """,
            (host_id, now_ms),
        )
        thread_id = new_ulid("thr")
        conn.execute(
            """
            INSERT INTO threads (
                id, runtime_host_ref, account_scope, codex_thread_id, origin, ownership,
                parent_thread_id, snapshot_json, created_at_ms, updated_at_ms
            ) VALUES (?, ?, 'acct_fake_01', 'codex_nfr_thr_01', 'MANAGED', 'MANAGED',
                      NULL, NULL, ?, ?)
            """,
            (thread_id, host_id, now_ms, now_ms),
        )

        for p_idx in range(project_count):
            proj_id = new_ulid("proj")
            project_ids.append(proj_id)
            repo_dir = f"{root_prefix}/project_{p_idx:02d}"
            conn.execute(
                """
                INSERT INTO projects (
                    id, repo_identity, canonical_root, name, trust_status, execution_trust,
                    approval_profile, default_base_ref, policy_id, revision,
                    created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'main', NULL, 1, ?, ?)
                """,
                (
                    proj_id,
                    f"{repo_dir}/.git",
                    repo_dir,
                    f"nfr-project-{p_idx:02d}",
                    TrustStatus.TRUSTED.value,
                    ExecutionTrust.NONE.value,
                    ApprovalProfile.BALANCED.value,
                    now_ms,
                    now_ms,
                ),
            )
            agent_id = new_ulid("agt")
            if not first_agent_id:
                first_agent_id = agent_id
            conn.execute(
                """
                INSERT INTO agents (
                    id, project_id, profile_id, logical_name, state, managed_mode,
                    created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, ?, 'IDLE', 'MANAGED', ?, ?)
                """,
                (agent_id, proj_id, profile_id, f"worker-{p_idx:02d}", now_ms, now_ms),
            )

            goal_id = new_ulid("goal")
            conn.execute(
                """
                INSERT INTO goals (
                    id, project_id, revision, user_request, constraints_json, criteria_json,
                    approved_by, created_at_ms, updated_at_ms
                ) VALUES (?, ?, 1, ?, '[]', '[]', 'nfr-seed', ?, ?)
                """,
                (goal_id, proj_id, f"NFR goal {p_idx}", now_ms, now_ms),
            )

            wf_def_id = new_ulid("wdef")
            wf_def = WorkflowDefinition(
                name=f"nfr-wf-{p_idx}",
                version=1,
                description="NFR synthetic workflow",
                tasks=(
                    WorkflowTaskTemplate(
                        logical_key="t0",
                        title="Initial NFR task",
                        objective="Synthetic NFR workflow root task",
                    ),
                ),
            )
            conn.execute(
                """
                INSERT INTO workflow_definitions (
                    id, project_id, name, version, definition_json, schema_version,
                    hash, created_by, created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, 1, ?, 1, ?, 'nfr-seed', ?, ?)
                """,
                (
                    wf_def_id,
                    proj_id,
                    f"nfr-wf-{p_idx}",
                    wf_def.model_dump_json(by_alias=True),
                    f"sha256:wf_{p_idx}",
                    now_ms,
                    now_ms,
                ),
            )

            run_id = new_ulid("run")
            run_ids.append(run_id)
            run_status = RunStatus.RUNNING.value if p_idx == 0 else RunStatus.PAUSED.value
            conn.execute(
                """
                INSERT INTO workflow_runs (
                    id, project_id, goal_id, definition_id, definition_version, plan_revision,
                    status, blocking_reasons_json, base_sha, target_ref, policy_snapshot_id,
                    approval_profile, version, created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, ?, 1, 1, ?, '[]', ?, 'main', NULL, ?, 1, ?, ?)
                """,
                (
                    run_id,
                    proj_id,
                    goal_id,
                    wf_def_id,
                    run_status,
                    base_sha,
                    ApprovalProfile.BALANCED.value,
                    now_ms,
                    now_ms,
                ),
            )

            prev_task_id: str | None = None
            for t_idx in range(tasks_per_project):
                task_id = new_ulid("task")
                task_ids.append(task_id)
                is_trigger_pair = p_idx == 0 and t_idx in {0, 1}
                if p_idx == 0 and t_idx == 0:
                    trigger_run_id = run_id
                    trigger_upstream_task_id = task_id
                elif p_idx == 0 and t_idx == 1:
                    trigger_downstream_task_id = task_id

                # Keep most tasks COMPLETED/PENDING; keep trigger pair RUNNING->PENDING.
                if is_trigger_pair:
                    status = TaskStatus.RUNNING if t_idx == 0 else TaskStatus.PENDING
                elif t_idx < tasks_per_project // 2:
                    status = TaskStatus.COMPLETED
                else:
                    status = TaskStatus.PENDING

                deps: tuple[TaskDependency, ...] = ()
                if prev_task_id is not None:
                    deps = (
                        TaskDependency(
                            task_id=prev_task_id,
                            condition=DependencyCondition.ACCEPTED,
                        ),
                    )
                contract = TaskContract(
                    id=task_id,
                    workflow_run_id=run_id,
                    title=f"Task {p_idx:02d}-{t_idx:03d}",
                    type=TaskType.IMPLEMENTATION,
                    objective="Synthetic NFR scale task",
                    depends_on=deps,
                    scope=TaskScope(
                        workspace_mode=WorkspaceMode.READ_ONLY,
                        write_paths=(f"src/mod_{p_idx}_{t_idx}/**",),
                    ),
                    status=status,
                )
                reasons_json = '["DEPENDENCY"]' if status is TaskStatus.PENDING else "[]"
                conn.execute(
                    """
                    INSERT INTO tasks (
                        id, project_id, run_id, logical_key, revision, profile_id,
                        title, type, objective, contract_json, status, blocking_reasons_json,
                        version, created_at_ms, updated_at_ms
                    ) VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
                    """,
                    (
                        task_id,
                        proj_id,
                        run_id,
                        f"task-{p_idx:02d}-{t_idx:03d}",
                        profile_id,
                        contract.title,
                        contract.type.value,
                        contract.objective,
                        contract.model_dump_json(by_alias=True),
                        status.value,
                        reasons_json,
                        now_ms,
                        now_ms,
                    ),
                )
                if prev_task_id is not None:
                    conn.execute(
                        """
                        INSERT INTO task_dependencies (
                            id, run_id, task_id, predecessor_id, condition,
                            required_artifact_type, optional, fallback_ref,
                            manual_satisfied, manual_satisfied_by, manual_satisfied_at_ms,
                            created_at_ms
                        ) VALUES (?, ?, ?, ?, 'accepted', NULL, 0, NULL, 0, NULL, NULL, ?)
                        """,
                        (new_ulid("tdep"), run_id, task_id, prev_task_id, now_ms),
                    )
                prev_task_id = task_id

        # Seed prompt_records and turn_usage rows for paginated /usage/prompts NFR-03 tests.
        seed_attempt_id = new_ulid("att")
        conn.execute(
            """
            INSERT INTO attempts (
                id, task_id, agent_id, attempt_no, state, lease_generation, workspace_id,
                base_sha, policy_snapshot_id, failure_code, created_at_ms, updated_at_ms
            ) VALUES (?, ?, ?, 1, 'EXECUTION_ENDED', 1, NULL, ?, NULL, NULL, ?, ?)
            """,
            (seed_attempt_id, task_ids[0], first_agent_id, base_sha, now_ms, now_ms),
        )
        usage_rows: list[tuple[object, ...]] = []
        prompt_rows: list[tuple[object, ...]] = []
        turn_rows: list[tuple[object, ...]] = []
        for idx in range(prompt_count):
            t_id = new_ulid("trn")
            p_id = new_ulid("pmt")
            u_id = new_ulid("smp")
            p_proj = project_ids[idx % len(project_ids)]
            p_run = run_ids[idx % len(run_ids)]
            p_task = task_ids[idx % len(task_ids)]
            ts_ms = now_ms - (prompt_count - idx) * 1000
            turn_rows.append(
                (
                    t_id,
                    thread_id,
                    seed_attempt_id,
                    "managed",
                    f"codex_nfr_trn_{idx}",
                    f"hash_{idx}",
                    "completed",
                    "COMPLETED",
                    ts_ms,
                    ts_ms + 500,
                )
            )
            prompt_rows.append(
                (
                    p_id,
                    "scheduler",
                    "start",
                    f"sha256:prompt_{idx:05d}",
                    None,
                    p_proj,
                    p_run,
                    p_task,
                    seed_attempt_id,
                    first_agent_id,
                    thread_id,
                    t_id,
                    "dispatched",
                    0,
                    ts_ms,
                )
            )
            usage_rows.append(
                (
                    u_id,
                    thread_id,
                    t_id,
                    p_id,
                    0,
                    None,
                    None,
                    1000 + idx,
                    400,
                    600 + idx,
                    0,
                    150,
                    40,
                    1150 + idx,
                    1150 + idx,
                    0.4,
                    "final",
                    "app_server_cumulative_delta",
                    "self_only",
                    0,
                    None,
                    1,
                    ts_ms + 500,
                )
            )
        conn.executemany(
            """
            INSERT INTO turns (
                id, thread_id, attempt_id, turn_kind, codex_turn_id, input_hash,
                raw_status, normalized_status, started_at_ms, ended_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            turn_rows,
        )
        conn.executemany(
            """
            INSERT INTO prompt_records (
                prompt_id, source, input_kind, prompt_hash, redacted_preview_ref,
                project_id, run_id, task_id, attempt_id, agent_id, thread_id, turn_id,
                dispatch_state, shared_turn_usage, submitted_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            prompt_rows,
        )
        conn.executemany(
            """
            INSERT INTO turn_usage (
                id, thread_id, turn_id, prompt_id, counter_epoch,
                baseline_sample_id, end_sample_id,
                input_tokens, cached_input_tokens, uncached_input_tokens,
                cache_write_input_tokens, output_tokens, reasoning_output_tokens,
                total_tokens, runtime_reported_total_tokens, cache_hit_rate,
                status, source, usage_scope, shared_turn_usage, coverage_reason,
                revision, observed_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            usage_rows,
        )

        # Seed 100,000 events cleanly in batches for fast setup (<1s).
        prov_json = json.dumps(
            {"method": "nfr_seed", "confidence": "authoritative", "redacted": True}
        )
        start_ms = int((now - timedelta(hours=2)).timestamp() * 1000)
        batch_size = 5000
        for base in range(0, event_count, batch_size):
            end = min(event_count, base + batch_size)
            batch: list[tuple[object, ...]] = []
            for idx in range(base, end):
                ts_ms = start_ms + idx
                proj_id = project_ids[idx % len(project_ids)]
                run_id = run_ids[idx % len(run_ids)]
                task_id = task_ids[idx % len(task_ids)]
                evt_type = (
                    "runtime.item.agentMessage.delta" if idx % 3 != 0 else "task.status.changed"
                )
                payload = json.dumps({"idx": idx, "delta": "tick"})
                batch.append(
                    (
                        new_ulid("evt"),
                        evt_type,
                        "nfr.synthetic",
                        ts_ms,
                        ts_ms,
                        proj_id,
                        run_id,
                        task_id,
                        "info",
                        prov_json,
                        payload,
                    )
                )
            conn.executemany(
                """
                INSERT INTO events (
                    event_id, schema_version, type, source, occurred_at_ms, received_at_ms,
                    project_id, run_id, task_id, attempt_id, agent_id, runtime_host_id,
                    connection_generation, thread_id, turn_id, item_id,
                    correlation_id, causation_id, severity, provenance_json, payload_json
                ) VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                          NULL, NULL, ?, ?, ?)
                """,
                batch,
            )

        conn.commit()
    finally:
        conn.close()

    wal_path = Path(f"{db_path}-wal")
    total_size = db_path.stat().st_size + (wal_path.stat().st_size if wal_path.is_file() else 0)
    return SeedScaleResult(
        db_path=db_path,
        project_ids=tuple(project_ids),
        run_ids=tuple(run_ids),
        task_ids=tuple(task_ids),
        trigger_run_id=trigger_run_id,
        trigger_upstream_task_id=trigger_upstream_task_id,
        trigger_downstream_task_id=trigger_downstream_task_id,
        thread_id=thread_id,
        event_count=event_count,
        db_size_bytes=total_size,
    )
