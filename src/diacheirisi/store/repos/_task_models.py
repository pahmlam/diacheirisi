"""Internal dataclasses and SQLite decoders for tasks, agents, attempts, and workspaces."""

import sqlite3
from dataclasses import dataclass
from datetime import datetime

from diacheirisi.schemas.domain import TaskContract
from diacheirisi.schemas.enums import (
    AttemptState,
    BlockingReason,
    TaskStatus,
    TaskType,
    WorkspaceState,
)
from diacheirisi.store._row_decode import (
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


@dataclass(frozen=True, slots=True)
class TaskRecord:
    """Persisted task row including optimistic version and blocking reasons."""

    id: str
    project_id: str
    run_id: str
    logical_key: str
    revision: int
    profile_id: str
    title: str
    type: TaskType
    objective: str
    contract: TaskContract
    status: TaskStatus
    blocking_reasons: tuple[BlockingReason, ...]
    version: int
    created_at: datetime
    updated_at: datetime
    ready_at: datetime | None = None
    last_error_code: str | None = None
    stale_reason: str | None = None
    stale_source_ref: str | None = None
    affected_attempt_id: str | None = None


@dataclass(frozen=True, slots=True)
class AgentProfileRecord:
    """Persisted agent profile version."""

    id: str
    name: str
    version: int
    role: str
    instructions: str
    config: dict[str, object]
    enabled: bool
    created_at: datetime


@dataclass(frozen=True, slots=True)
class AgentRecord:
    """Persisted logical agent bound to a project and profile."""

    id: str
    project_id: str
    profile_id: str
    logical_name: str
    state: str
    managed_mode: str
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class AttemptRecord:
    """Persisted single execution attempt for a task."""

    id: str
    task_id: str
    agent_id: str
    attempt_no: int
    state: AttemptState
    lease_generation: int
    workspace_id: str | None
    base_sha: str
    policy_snapshot_id: str | None
    failure_code: str | None
    created_at: datetime
    updated_at: datetime
    deadline_at: datetime | None = None
    handoff_bundle_id: str | None = None
    inherited_budget_tokens: int | None = None


@dataclass(frozen=True, slots=True)
class WorkspaceRecord:
    """Persisted managed Git worktree workspace record."""

    id: str
    project_id: str
    owner_attempt_id: str | None
    owner_run_id: str | None
    kind: str
    canonical_path: str
    branch_ref: str
    base_sha: str
    candidate_sha: str | None
    state: WorkspaceState
    created_at: datetime
    updated_at: datetime
    expected_head_sha: str | None = None
    external_modified: bool = False


def decode_profile(row: sqlite3.Row) -> AgentProfileRecord:
    """Decode a SQLite agent_profiles row into AgentProfileRecord."""
    return AgentProfileRecord(
        id=row_str(row, "id"),
        name=row_str(row, "name"),
        version=row_int(row, "version"),
        role=row_str(row, "role"),
        instructions=row_str(row, "instructions"),
        config=loads_dict(row_str(row, "config_json")),
        enabled=bool(row_int(row, "enabled")),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
    )


def decode_agent(row: sqlite3.Row) -> AgentRecord:
    """Decode a SQLite agents row into AgentRecord."""
    return AgentRecord(
        id=row_str(row, "id"),
        project_id=row_str(row, "project_id"),
        profile_id=row_str(row, "profile_id"),
        logical_name=row_str(row, "logical_name"),
        state=row_str(row, "state"),
        managed_mode=row_str(row, "managed_mode"),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
    )


def decode_task(row: sqlite3.Row) -> TaskRecord:
    """Decode a SQLite tasks row into TaskRecord."""
    contract = TaskContract.model_validate_json(row_str(row, "contract_json"))
    raw_reasons = loads_str_tuple(row_str(row, "blocking_reasons_json"))
    reasons = tuple(BlockingReason(r) for r in raw_reasons)
    keys = row.keys()
    return TaskRecord(
        id=row_str(row, "id"),
        project_id=row_str(row, "project_id"),
        run_id=row_str(row, "run_id"),
        logical_key=row_str(row, "logical_key"),
        revision=row_int(row, "revision"),
        profile_id=row_str(row, "profile_id"),
        title=row_str(row, "title"),
        type=parse_enum(TaskType, row["type"]),
        objective=row_str(row, "objective"),
        contract=contract,
        status=parse_enum(TaskStatus, row["status"]),
        blocking_reasons=reasons,
        version=row_int(row, "version"),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
        ready_at=opt_ms_to_dt(row["ready_at_ms"]) if "ready_at_ms" in keys else None,
        last_error_code=opt_str(row["last_error_code"]) if "last_error_code" in keys else None,
        stale_reason=opt_str(row["stale_reason"]) if "stale_reason" in keys else None,
        stale_source_ref=opt_str(row["stale_source_ref"]) if "stale_source_ref" in keys else None,
        affected_attempt_id=(
            opt_str(row["affected_attempt_id"]) if "affected_attempt_id" in keys else None
        ),
    )


def decode_attempt(row: sqlite3.Row) -> AttemptRecord:
    """Decode a SQLite attempts row into AttemptRecord."""
    keys = row.keys()
    return AttemptRecord(
        id=row_str(row, "id"),
        task_id=row_str(row, "task_id"),
        agent_id=row_str(row, "agent_id"),
        attempt_no=row_int(row, "attempt_no"),
        state=parse_enum(AttemptState, row["state"]),
        lease_generation=row_int(row, "lease_generation"),
        workspace_id=opt_str(row["workspace_id"]),
        base_sha=row_str(row, "base_sha"),
        policy_snapshot_id=opt_str(row["policy_snapshot_id"]),
        failure_code=opt_str(row["failure_code"]),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
        deadline_at=opt_ms_to_dt(row["deadline_at_ms"]) if "deadline_at_ms" in keys else None,
        handoff_bundle_id=(
            opt_str(row["handoff_bundle_id"]) if "handoff_bundle_id" in keys else None
        ),
        inherited_budget_tokens=(
            opt_int(row["inherited_budget_tokens"]) if "inherited_budget_tokens" in keys else None
        ),
    )


def decode_workspace(row: sqlite3.Row) -> WorkspaceRecord:
    """Decode a SQLite workspaces row into WorkspaceRecord."""
    keys = row.keys()
    ext_mod = (
        bool(row_int(row, "external_modified"))
        if "external_modified" in keys and row["external_modified"] is not None
        else False
    )
    return WorkspaceRecord(
        id=row_str(row, "id"),
        project_id=row_str(row, "project_id"),
        owner_attempt_id=opt_str(row["owner_attempt_id"]),
        owner_run_id=opt_str(row["owner_run_id"]),
        kind=row_str(row, "kind"),
        canonical_path=row_str(row, "canonical_path"),
        branch_ref=row_str(row, "branch_ref"),
        base_sha=row_str(row, "base_sha"),
        candidate_sha=opt_str(row["candidate_sha"]),
        state=parse_enum(WorkspaceState, row["state"]),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
        expected_head_sha=(
            opt_str(row["expected_head_sha"]) if "expected_head_sha" in keys else None
        ),
        external_modified=ext_mod,
    )
