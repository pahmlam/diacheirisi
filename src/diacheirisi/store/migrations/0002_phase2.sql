-- Phase 2 schema additions for Diacheirisi (Spec §18.1).
-- Adds DAG definitions, dependencies, leases, path reservations, gates,
-- budget ledgers, integration candidates, and unallocated usage tracking.

-- 1. Existing table extensions (additive only; preserve P1 column defaults and P1 row decoders).
ALTER TABLE workflow_runs ADD COLUMN goal_revision INTEGER NOT NULL DEFAULT 1 CHECK (goal_revision >= 1);
ALTER TABLE workflow_runs ADD COLUMN policy_overrides_json TEXT NOT NULL DEFAULT '{}';

ALTER TABLE tasks ADD COLUMN ready_at_ms INTEGER;
ALTER TABLE tasks ADD COLUMN last_error_code TEXT;

ALTER TABLE attempts ADD COLUMN deadline_at_ms INTEGER;

ALTER TABLE workspaces ADD COLUMN expected_head_sha TEXT;
ALTER TABLE workspaces ADD COLUMN external_modified INTEGER NOT NULL DEFAULT 0 CHECK (external_modified IN (0, 1));

-- 2. Workflow definitions (FR-WF-01).
CREATE TABLE workflow_definitions (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE RESTRICT,
    name TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    definition_json TEXT NOT NULL,
    schema_version INTEGER NOT NULL DEFAULT 1 CHECK (schema_version = 1),
    hash TEXT NOT NULL,
    created_by TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    UNIQUE (project_id, name, version)
);

CREATE INDEX idx_workflow_definitions_project ON workflow_definitions(project_id, name, version);

-- 3. Task and artifact dependencies (FR-TASK-01, FR-WF-01).
CREATE TABLE task_dependencies (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE RESTRICT,
    predecessor_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE RESTRICT,
    condition TEXT NOT NULL CHECK (condition IN ('artifact', 'code', 'accepted', 'manual')),
    required_artifact_type TEXT,
    optional INTEGER NOT NULL DEFAULT 0 CHECK (optional IN (0, 1)),
    fallback_ref TEXT,
    manual_satisfied INTEGER NOT NULL DEFAULT 0 CHECK (manual_satisfied IN (0, 1)),
    manual_satisfied_by TEXT,
    manual_satisfied_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL,
    CHECK (task_id <> predecessor_id)
);

CREATE UNIQUE INDEX uq_task_deps_unique
    ON task_dependencies(task_id, predecessor_id, condition, COALESCE(required_artifact_type, ''));
CREATE INDEX idx_task_deps_run ON task_dependencies(run_id, task_id);
CREATE INDEX idx_task_deps_pred ON task_dependencies(predecessor_id);

CREATE TABLE artifact_dependencies (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    consumer_task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE RESTRICT,
    consumer_task_revision INTEGER NOT NULL CHECK (consumer_task_revision >= 1),
    artifact_id TEXT NOT NULL REFERENCES artifacts(id) ON DELETE RESTRICT,
    expected_hash TEXT NOT NULL,
    usage_type TEXT NOT NULL CHECK (usage_type IN ('input', 'fallback')),
    created_at_ms INTEGER NOT NULL,
    UNIQUE (consumer_task_id, consumer_task_revision, artifact_id, usage_type)
);

CREATE INDEX idx_artifact_deps_consumer ON artifact_dependencies(consumer_task_id, consumer_task_revision);

-- 4. Leases & fencing (FR-SCH-02, AC-59).
CREATE TABLE leases (
    id TEXT PRIMARY KEY,
    resource_type TEXT NOT NULL CHECK (resource_type IN ('attempt', 'integration', 'workspace')),
    resource_key TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    generation INTEGER NOT NULL CHECK (generation >= 1),
    ttl_seconds INTEGER NOT NULL CHECK (ttl_seconds >= 1),
    expires_at_ms INTEGER NOT NULL,
    renewed_at_ms INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('ACTIVE', 'RECONCILING', 'EXPIRED', 'RELEASED')),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE UNIQUE INDEX uq_leases_active_resource
    ON leases(resource_type, resource_key)
    WHERE state IN ('ACTIVE', 'RECONCILING');

CREATE INDEX idx_leases_state_expires ON leases(state, expires_at_ms);

-- 5. Path reservations (FR-GIT-02, AC-12).
CREATE TABLE path_reservations (
    id TEXT PRIMARY KEY,
    lease_id TEXT NOT NULL REFERENCES leases(id) ON DELETE RESTRICT,
    run_id TEXT NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE RESTRICT,
    attempt_id TEXT REFERENCES attempts(id) ON DELETE RESTRICT,
    repo_identity TEXT NOT NULL,
    canonical_scope TEXT NOT NULL,
    access_mode TEXT NOT NULL CHECK (access_mode IN ('read', 'write', 'exclusive_integration')),
    override_policy_id TEXT REFERENCES policy_decisions(id) ON DELETE RESTRICT,
    state TEXT NOT NULL CHECK (state IN ('ACTIVE', 'RELEASED')),
    created_at_ms INTEGER NOT NULL,
    released_at_ms INTEGER
);

CREATE INDEX idx_path_reservations_active_repo
    ON path_reservations(repo_identity, state, access_mode);

CREATE UNIQUE INDEX uq_path_reservations_active_exclusive
    ON path_reservations(repo_identity, canonical_scope)
    WHERE state = 'ACTIVE' AND access_mode = 'exclusive_integration';

-- 6. Integration candidates & review package (defined before gate_runs for FK; FR-GIT-05, AC-14, AC-15, AC-45).
CREATE TABLE integration_candidates (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE RESTRICT,
    workspace_id TEXT REFERENCES workspaces(id) ON DELETE RESTRICT,
    branch_ref TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    candidate_sha TEXT,
    target_ref TEXT NOT NULL,
    target_head_sha_at_build TEXT NOT NULL,
    status TEXT NOT NULL CHECK (
        status IN ('BUILDING', 'READY', 'STALE', 'CONFLICT', 'ACCEPTED', 'APPLIED', 'REJECTED')
    ),
    commit_mapping_json TEXT NOT NULL DEFAULT '[]',
    conflict_details_json TEXT NOT NULL DEFAULT '[]',
    diff_summary_json TEXT NOT NULL DEFAULT '{}',
    review_package_json TEXT NOT NULL DEFAULT '{}',
    accepted_by TEXT,
    accepted_at_ms INTEGER,
    applied_by TEXT,
    applied_at_ms INTEGER,
    applied_target_sha TEXT,
    version INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_integration_candidates_run ON integration_candidates(run_id, created_at_ms);

-- 7. Gate definitions & gate runs (FR-GATE-01..04, AC-20, AC-25, AC-26, AC-43, AC-61).
CREATE TABLE gate_definitions (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE RESTRICT,
    name TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    type TEXT NOT NULL CHECK (
        type IN (
            'schema',
            'scope',
            'build',
            'lint',
            'tests',
            'independent_review',
            'mergeability',
            'human_acceptance'
        )
    ),
    config_json TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    mandatory INTEGER NOT NULL DEFAULT 1 CHECK (mandatory IN (0, 1)),
    waive_allowed INTEGER NOT NULL DEFAULT 0 CHECK (waive_allowed IN (0, 1)),
    approved_by TEXT,
    approved_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL,
    UNIQUE (project_id, name, version)
);

CREATE INDEX idx_gate_definitions_project ON gate_definitions(project_id, type);

CREATE TABLE gate_runs (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE RESTRICT,
    run_id TEXT NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    task_id TEXT REFERENCES tasks(id) ON DELETE RESTRICT,
    attempt_id TEXT REFERENCES attempts(id) ON DELETE RESTRICT,
    snapshot_id TEXT,
    candidate_id TEXT REFERENCES integration_candidates(id) ON DELETE RESTRICT,
    gate_definition_id TEXT REFERENCES gate_definitions(id) ON DELETE RESTRICT,
    gate_id TEXT NOT NULL,
    gate_version INTEGER NOT NULL CHECK (gate_version >= 1),
    gate_type TEXT NOT NULL CHECK (
        gate_type IN (
            'schema',
            'scope',
            'build',
            'lint',
            'tests',
            'independent_review',
            'mergeability',
            'human_acceptance'
        )
    ),
    executor TEXT NOT NULL CHECK (
        executor IN (
            'diacheirisi',
            'runtime-sandboxed',
            'verified-local-isolation',
            'trusted-host',
            'manual',
            'reviewer-thread'
        )
    ),
    candidate_sha TEXT,
    base_sha TEXT,
    input_hashes_json TEXT NOT NULL DEFAULT '{}',
    config_hash TEXT NOT NULL,
    env_fingerprint TEXT NOT NULL DEFAULT '',
    result TEXT NOT NULL CHECK (
        result IN ('PASS', 'FAIL', 'ERROR', 'UNKNOWN', 'WAIVED', 'NOT_APPLICABLE')
    ),
    exit_code INTEGER,
    evidence_artifact_id TEXT REFERENCES artifacts(id) ON DELETE RESTRICT,
    findings_json TEXT NOT NULL DEFAULT '[]',
    reason TEXT,
    stale INTEGER NOT NULL DEFAULT 0 CHECK (stale IN (0, 1)),
    stale_reason TEXT,
    waived_by TEXT,
    waive_reason TEXT,
    duration_ms INTEGER CHECK (duration_ms IS NULL OR duration_ms >= 0),
    created_at_ms INTEGER NOT NULL,
    completed_at_ms INTEGER
);

CREATE INDEX idx_gate_runs_run_task ON gate_runs(run_id, task_id, stale, created_at_ms);
CREATE INDEX idx_gate_runs_candidate ON gate_runs(candidate_id, stale);

-- 8. Budget ledgers (FR-BUD-02, AC-29, AC-56, AC-64).
CREATE TABLE budget_ledgers (
    id TEXT PRIMARY KEY,
    scope_type TEXT NOT NULL CHECK (scope_type IN ('global', 'project', 'run', 'task', 'attempt')),
    scope_id TEXT NOT NULL,
    dimension TEXT NOT NULL CHECK (
        dimension IN ('slots', 'attempts', 'turns', 'wall_time_seconds', 'tokens')
    ),
    limit_value INTEGER CHECK (limit_value IS NULL OR limit_value >= 0),
    reserved INTEGER NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    consumed INTEGER NOT NULL DEFAULT 0 CHECK (consumed >= 0),
    unknown_amount INTEGER NOT NULL DEFAULT 0 CHECK (unknown_amount >= 0),
    warned_at_ms INTEGER,
    halted_at_ms INTEGER,
    freshness_ms INTEGER NOT NULL,
    version INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
    updated_at_ms INTEGER NOT NULL,
    UNIQUE (scope_type, scope_id, dimension)
);

CREATE INDEX idx_budget_ledgers_scope ON budget_ledgers(scope_type, scope_id);

-- 9. Unallocated usage gaps across turns (FR-BUD-05, AC-51).
CREATE TABLE usage_unallocated (
    id TEXT PRIMARY KEY,
    account_namespace TEXT NOT NULL,
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE RESTRICT,
    counter_epoch INTEGER NOT NULL CHECK (counter_epoch >= 0),
    interval_start_turn_id TEXT,
    interval_end_turn_id TEXT,
    delta_json TEXT NOT NULL,
    reason TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('UNALLOCATED', 'RECONCILED', 'WRITTEN_OFF')),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_usage_unallocated_thread ON usage_unallocated(thread_id, counter_epoch, state);
