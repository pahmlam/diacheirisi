"""Internal row dataclasses and SQLite decoders for projects, goals, and workflow runs."""

import sqlite3
from dataclasses import dataclass, field
from datetime import datetime

from diacheirisi.schemas.domain import Project
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    BlockingReason,
    ExecutionTrust,
    RunStatus,
    TrustStatus,
)
from diacheirisi.store._row_decode import (
    loads_dict,
    loads_str_tuple,
    ms_to_dt,
    opt_ms_to_dt,
    opt_str,
    parse_enum,
    row_int,
    row_str,
)


@dataclass(frozen=True, slots=True)
class GoalRecord:
    """Persisted goal specification attached to a project."""

    id: str
    project_id: str
    revision: int
    user_request: str
    constraints: tuple[str, ...]
    criteria: tuple[str, ...]
    approved_by: str | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class WorkflowRunRecord:
    """Persisted workflow run (single-task container in Phase 1)."""

    id: str
    project_id: str
    goal_id: str
    definition_id: str | None
    definition_version: int | None
    plan_revision: int
    status: RunStatus
    blocking_reasons: tuple[BlockingReason, ...]
    base_sha: str
    target_ref: str
    policy_snapshot_id: str | None
    approval_profile: ApprovalProfile
    version: int
    created_at: datetime
    updated_at: datetime
    goal_revision: int = 1
    policy_overrides: dict[str, object] = field(default_factory=dict[str, object])
    current_plan_hash: str | None = None
    replan_count: int = 0
    last_replan_at: datetime | None = None
    stale_stall_count: int = 0


def decode_project(row: sqlite3.Row) -> Project:
    """Decode a SQLite projects row into a Project Pydantic model."""
    return Project(
        id=row_str(row, "id"),
        repo_identity=row_str(row, "repo_identity"),
        canonical_root=row_str(row, "canonical_root"),
        name=row_str(row, "name"),
        trust_status=parse_enum(TrustStatus, row["trust_status"]),
        execution_trust=parse_enum(ExecutionTrust, row["execution_trust"]),
        approval_profile=parse_enum(ApprovalProfile, row["approval_profile"]),
        default_base_ref=row_str(row, "default_base_ref"),
        revision=row_int(row, "revision"),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
    )


def decode_goal(row: sqlite3.Row) -> GoalRecord:
    """Decode a SQLite goals row into GoalRecord."""
    return GoalRecord(
        id=row_str(row, "id"),
        project_id=row_str(row, "project_id"),
        revision=row_int(row, "revision"),
        user_request=row_str(row, "user_request"),
        constraints=loads_str_tuple(row_str(row, "constraints_json")),
        criteria=loads_str_tuple(row_str(row, "criteria_json")),
        approved_by=opt_str(row["approved_by"]),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
    )


def decode_run(row: sqlite3.Row) -> WorkflowRunRecord:
    """Decode a SQLite workflow_runs row into WorkflowRunRecord."""
    raw_reasons = loads_str_tuple(row_str(row, "blocking_reasons_json"))
    def_ver = row["definition_version"]
    keys = row.keys()
    goal_revision = (
        row_int(row, "goal_revision")
        if "goal_revision" in keys and row["goal_revision"] is not None
        else 1
    )
    raw_overrides = (
        opt_str(row["policy_overrides_json"]) if "policy_overrides_json" in keys else None
    )
    policy_overrides = loads_dict(raw_overrides) if raw_overrides is not None else {}
    current_plan_hash = opt_str(row["current_plan_hash"]) if "current_plan_hash" in keys else None
    replan_count = (
        row_int(row, "replan_count")
        if "replan_count" in keys and row["replan_count"] is not None
        else 0
    )
    last_replan_at = opt_ms_to_dt(row["last_replan_at_ms"]) if "last_replan_at_ms" in keys else None
    stale_stall_count = (
        row_int(row, "stale_stall_count")
        if "stale_stall_count" in keys and row["stale_stall_count"] is not None
        else 0
    )
    return WorkflowRunRecord(
        id=row_str(row, "id"),
        project_id=row_str(row, "project_id"),
        goal_id=row_str(row, "goal_id"),
        definition_id=opt_str(row["definition_id"]),
        definition_version=None if def_ver is None else int(def_ver),
        plan_revision=row_int(row, "plan_revision"),
        status=parse_enum(RunStatus, row["status"]),
        blocking_reasons=tuple(BlockingReason(item) for item in raw_reasons),
        base_sha=row_str(row, "base_sha"),
        target_ref=row_str(row, "target_ref"),
        policy_snapshot_id=opt_str(row["policy_snapshot_id"]),
        approval_profile=parse_enum(ApprovalProfile, row["approval_profile"]),
        version=row_int(row, "version"),
        created_at=ms_to_dt(row_int(row, "created_at_ms")),
        updated_at=ms_to_dt(row_int(row, "updated_at_ms")),
        goal_revision=goal_revision,
        policy_overrides=policy_overrides,
        current_plan_hash=current_plan_hash,
        replan_count=replan_count,
        last_replan_at=last_replan_at,
        stale_stall_count=stale_stall_count,
    )
