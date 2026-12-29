-- Phase 1 initial schema for Diacheirisi (Spec §18.1).
-- All timestamps are UTC epoch milliseconds (INTEGER); enums use CHECK constraints.

CREATE TABLE projects (
    id TEXT PRIMARY KEY,
    repo_identity TEXT NOT NULL,
    canonical_root TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    trust_status TEXT NOT NULL CHECK (trust_status IN ('untrusted', 'trusted')),
    execution_trust TEXT NOT NULL CHECK (execution_trust IN ('none', 'trusted-host')),
    approval_profile TEXT NOT NULL CHECK (
        approval_profile IN ('strict', 'balanced', 'autonomous-readonly')
    ),
    default_base_ref TEXT NOT NULL,
    policy_id TEXT,
    revision INTEGER NOT NULL CHECK (revision >= 1),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_projects_repo_identity ON projects(repo_identity);

CREATE TABLE policy_versions (
    id TEXT PRIMARY KEY,
    scope_type TEXT NOT NULL CHECK (scope_type IN ('global', 'project', 'run', 'profile', 'task')),
    scope_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    rules_json TEXT NOT NULL,
    hash TEXT NOT NULL,
    actor TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    UNIQUE (scope_type, scope_id, version)
);

CREATE TABLE policy_decisions (
    id TEXT PRIMARY KEY,
    policy_snapshot_hash TEXT NOT NULL,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    target_ref TEXT NOT NULL,
    decision TEXT NOT NULL CHECK (decision IN ('ALLOW', 'DENY', 'REQUIRE_HUMAN', 'UNSUPPORTED')),
    enforcement TEXT NOT NULL CHECK (
        enforcement IN (
            'runtime-enforced',
            'Diacheirisi-enforced',
            'verified-after-execution',
            'advisory'
        )
    ),
    facts_hash TEXT NOT NULL,
    matched_rules_json TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE TABLE goals (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE RESTRICT,
    revision INTEGER NOT NULL CHECK (revision >= 1),
    user_request TEXT NOT NULL,
    constraints_json TEXT NOT NULL,
    criteria_json TEXT NOT NULL,
    approved_by TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE TABLE workflow_runs (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE RESTRICT,
    goal_id TEXT NOT NULL REFERENCES goals(id) ON DELETE RESTRICT,
    definition_id TEXT,
    definition_version INTEGER,
    plan_revision INTEGER NOT NULL DEFAULT 1 CHECK (plan_revision >= 1),
    status TEXT NOT NULL CHECK (
        status IN (
            'DRAFT',
            'AWAITING_PLAN_APPROVAL',
            'RUNNING',
            'PAUSING',
            'PAUSED',
            'RECONCILING',
            'AWAITING_ACCEPTANCE',
            'COMPLETED',
            'CANCELLING',
            'CANCELLED',
            'FAILED'
        )
    ),
    blocking_reasons_json TEXT NOT NULL DEFAULT '[]',
    base_sha TEXT NOT NULL,
    target_ref TEXT NOT NULL,
    policy_snapshot_id TEXT REFERENCES policy_versions(id) ON DELETE RESTRICT,
    approval_profile TEXT NOT NULL CHECK (
        approval_profile IN ('strict', 'balanced', 'autonomous-readonly')
    ),
    version INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_workflow_runs_project_status ON workflow_runs(project_id, status);

CREATE TABLE agent_profiles (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    role TEXT NOT NULL,
    instructions TEXT NOT NULL,
    config_json TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    created_at_ms INTEGER NOT NULL,
    UNIQUE (name, version)
);

CREATE TABLE agents (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE RESTRICT,
    profile_id TEXT NOT NULL REFERENCES agent_profiles(id) ON DELETE RESTRICT,
    logical_name TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('IDLE', 'ACTIVE', 'STOPPED', 'QUARANTINED')),
    managed_mode TEXT NOT NULL CHECK (managed_mode IN ('MANAGED', 'IMPORTED', 'OBSERVED')),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE TABLE tasks (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE RESTRICT,
    run_id TEXT NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    logical_key TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1 CHECK (revision >= 1),
    profile_id TEXT NOT NULL REFERENCES agent_profiles(id) ON DELETE RESTRICT,
    title TEXT NOT NULL,
    type TEXT NOT NULL CHECK (
        type IN (
            'analysis',
            'contract',
            'implementation',
            'testing',
            'review',
            'integration',
            'documentation',
            'manual'
        )
    ),
    objective TEXT NOT NULL,
    contract_json TEXT NOT NULL,
    status TEXT NOT NULL CHECK (
        status IN (
            'PENDING',
            'READY',
            'RESERVED',
            'RUNNING',
            'VALIDATING',
            'REVIEWING',
            'AWAITING_ACCEPTANCE',
            'COMPLETED',
            'RETRY_WAIT',
            'RECONCILING',
            'STALE',
            'SKIPPED',
            'CANCELLING',
            'CANCELLED',
            'FAILED'
        )
    ),
    blocking_reasons_json TEXT NOT NULL DEFAULT '[]',
    version INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    UNIQUE (run_id, logical_key)
);

CREATE INDEX idx_tasks_run_status ON tasks(run_id, status);

CREATE TABLE runtime_hosts (
    id TEXT PRIMARY KEY,
    mode TEXT NOT NULL CHECK (mode IN ('stdio-child', 'detached-socket')),
    binary_version TEXT NOT NULL,
    protocol_fingerprint TEXT NOT NULL,
    pid INTEGER,
    started_at_ms INTEGER NOT NULL,
    socket_path TEXT,
    ownership_nonce TEXT NOT NULL,
    account_scope TEXT NOT NULL,
    health TEXT NOT NULL CHECK (health IN ('STARTING', 'HEALTHY', 'DEGRADED', 'STOPPED'))
);

CREATE TABLE connections (
    id TEXT PRIMARY KEY,
    runtime_host_id TEXT NOT NULL REFERENCES runtime_hosts(id) ON DELETE RESTRICT,
    connection_generation INTEGER NOT NULL CHECK (connection_generation >= 1),
    opened_at_ms INTEGER NOT NULL,
    closed_at_ms INTEGER,
    close_reason TEXT,
    UNIQUE (runtime_host_id, connection_generation)
);

CREATE TABLE threads (
    id TEXT PRIMARY KEY,
    runtime_host_ref TEXT NOT NULL REFERENCES runtime_hosts(id) ON DELETE RESTRICT,
    account_scope TEXT NOT NULL,
    codex_thread_id TEXT NOT NULL,
    origin TEXT NOT NULL CHECK (origin IN ('MANAGED', 'IMPORTED', 'OBSERVED')),
    ownership TEXT NOT NULL CHECK (ownership IN ('MANAGED', 'EXTERNAL')),
    parent_thread_id TEXT REFERENCES threads(id) ON DELETE RESTRICT,
    snapshot_json TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    UNIQUE (account_scope, codex_thread_id)
);

CREATE TABLE workspaces (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE RESTRICT,
    owner_attempt_id TEXT,
    owner_run_id TEXT REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    kind TEXT NOT NULL CHECK (kind IN ('writer', 'readonly', 'snapshot', 'integration')),
    canonical_path TEXT NOT NULL UNIQUE,
    branch_ref TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    candidate_sha TEXT,
    state TEXT NOT NULL CHECK (
        state IN (
            'ALLOCATING',
            'READY',
            'IN_USE',
            'CANDIDATE',
            'INTEGRATED',
            'CLEANUP_PENDING',
            'REMOVED',
            'DIRTY',
            'QUARANTINED'
        )
    ),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE TABLE attempts (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE RESTRICT,
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE RESTRICT,
    attempt_no INTEGER NOT NULL CHECK (attempt_no >= 1),
    state TEXT NOT NULL CHECK (
        state IN (
            'CREATED',
            'DISPATCHING',
            'ACTIVE',
            'STOP_REQUESTED',
            'EXECUTION_ENDED',
            'VALIDATED',
            'ACCEPTED',
            'RECONCILING',
            'FAILED',
            'CANCELLED',
            'QUARANTINED'
        )
    ),
    lease_generation INTEGER NOT NULL DEFAULT 0 CHECK (lease_generation >= 0),
    workspace_id TEXT REFERENCES workspaces(id) ON DELETE RESTRICT,
    base_sha TEXT NOT NULL,
    policy_snapshot_id TEXT REFERENCES policy_versions(id) ON DELETE RESTRICT,
    failure_code TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    UNIQUE (task_id, attempt_no)
);

CREATE UNIQUE INDEX uq_attempts_active_per_task
    ON attempts(task_id)
    WHERE state IN ('CREATED', 'DISPATCHING', 'ACTIVE', 'STOP_REQUESTED', 'RECONCILING');

CREATE TABLE thread_bindings (
    id TEXT PRIMARY KEY,
    attempt_id TEXT NOT NULL REFERENCES attempts(id) ON DELETE RESTRICT,
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE RESTRICT,
    generation INTEGER NOT NULL CHECK (generation >= 1),
    bound_at_ms INTEGER NOT NULL,
    released_at_ms INTEGER
);

CREATE UNIQUE INDEX uq_thread_bindings_active_per_thread
    ON thread_bindings(thread_id)
    WHERE released_at_ms IS NULL;

CREATE UNIQUE INDEX uq_thread_bindings_active_per_attempt
    ON thread_bindings(attempt_id)
    WHERE released_at_ms IS NULL;

CREATE TABLE turns (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE RESTRICT,
    attempt_id TEXT NOT NULL REFERENCES attempts(id) ON DELETE RESTRICT,
    codex_turn_id TEXT,
    raw_status TEXT NOT NULL,
    normalized_status TEXT NOT NULL CHECK (
        normalized_status IN (
            'START_REQUESTED',
            'IN_PROGRESS',
            'INTERRUPT_REQUESTED',
            'COMPLETED',
            'FAILED',
            'INTERRUPTED',
            'UNKNOWN'
        )
    ),
    started_at_ms INTEGER NOT NULL,
    ended_at_ms INTEGER,
    input_hash TEXT NOT NULL,
    UNIQUE (thread_id, codex_turn_id)
);

CREATE INDEX idx_turns_attempt ON turns(attempt_id, started_at_ms);

CREATE TABLE artifacts (
    id TEXT PRIMARY KEY,
    producer_ref TEXT NOT NULL,
    type TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    storage_key TEXT NOT NULL,
    size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
    sensitivity TEXT NOT NULL CHECK (sensitivity IN ('public', 'internal', 'redacted')),
    provenance_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_artifacts_sha256 ON artifacts(sha256);

CREATE TABLE items (
    id TEXT PRIMARY KEY,
    turn_id TEXT NOT NULL REFERENCES turns(id) ON DELETE RESTRICT,
    native_item_id TEXT,
    item_type TEXT NOT NULL,
    status TEXT NOT NULL,
    summary TEXT NOT NULL,
    artifact_ref TEXT REFERENCES artifacts(id) ON DELETE RESTRICT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    UNIQUE (turn_id, native_item_id)
);

CREATE TABLE approvals (
    id TEXT PRIMARY KEY,
    connection_ref TEXT NOT NULL REFERENCES connections(id) ON DELETE RESTRICT,
    connection_generation INTEGER NOT NULL CHECK (connection_generation >= 1),
    native_request_id TEXT NOT NULL,
    occurrence_id TEXT NOT NULL,
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE RESTRICT,
    turn_id TEXT NOT NULL REFERENCES turns(id) ON DELETE RESTRICT,
    item_id TEXT,
    method TEXT NOT NULL,
    command TEXT,
    cwd TEXT,
    available_decisions_json TEXT,
    state TEXT NOT NULL CHECK (
        state IN (
            'PENDING',
            'DECISION_RECORDED',
            'SENT',
            'RESOLVED',
            'EXPIRED',
            'CANCELLED',
            'UNKNOWN'
        )
    ),
    decision TEXT CHECK (decision IS NULL OR decision IN ('allow_once', 'deny')),
    decision_json TEXT,
    policy_decision_id TEXT REFERENCES policy_decisions(id) ON DELETE RESTRICT,
    reason TEXT,
    expires_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL,
    resolved_at_ms INTEGER,
    UNIQUE (connection_ref, native_request_id, occurrence_id)
);

CREATE INDEX idx_approvals_state ON approvals(state, created_at_ms);

CREATE TABLE prompt_records (
    prompt_id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    input_kind TEXT NOT NULL CHECK (input_kind IN ('start', 'steer')),
    prompt_hash TEXT NOT NULL,
    redacted_preview_ref TEXT REFERENCES artifacts(id) ON DELETE RESTRICT,
    project_id TEXT REFERENCES projects(id) ON DELETE RESTRICT,
    run_id TEXT REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    task_id TEXT REFERENCES tasks(id) ON DELETE RESTRICT,
    attempt_id TEXT REFERENCES attempts(id) ON DELETE RESTRICT,
    agent_id TEXT REFERENCES agents(id) ON DELETE RESTRICT,
    thread_id TEXT REFERENCES threads(id) ON DELETE RESTRICT,
    turn_id TEXT REFERENCES turns(id) ON DELETE RESTRICT,
    dispatch_state TEXT NOT NULL CHECK (
        dispatch_state IN ('pending', 'dispatched', 'rejected', 'ambiguous')
    ),
    shared_turn_usage INTEGER NOT NULL DEFAULT 0 CHECK (shared_turn_usage IN (0, 1)),
    submitted_at_ms INTEGER NOT NULL
);

CREATE TABLE usage_samples (
    sample_id TEXT PRIMARY KEY,
    account_namespace TEXT NOT NULL,
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE RESTRICT,
    turn_id TEXT,
    counter_epoch INTEGER NOT NULL CHECK (counter_epoch >= 0),
    connection_generation INTEGER NOT NULL CHECK (connection_generation >= 1),
    scope TEXT NOT NULL,
    raw_counter_json TEXT NOT NULL,
    native_event_ref TEXT,
    observed_at_ms INTEGER NOT NULL,
    validation_state TEXT NOT NULL CHECK (validation_state IN ('valid', 'invalid', 'anomalous'))
);

CREATE INDEX idx_usage_samples_thread_epoch
    ON usage_samples(thread_id, counter_epoch, observed_at_ms);

CREATE TABLE turn_usage (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE RESTRICT,
    turn_id TEXT NOT NULL REFERENCES turns(id) ON DELETE RESTRICT,
    prompt_id TEXT REFERENCES prompt_records(prompt_id) ON DELETE RESTRICT,
    counter_epoch INTEGER NOT NULL CHECK (counter_epoch >= 0),
    revision INTEGER NOT NULL DEFAULT 1 CHECK (revision >= 1),
    baseline_sample_id TEXT REFERENCES usage_samples(sample_id) ON DELETE RESTRICT,
    end_sample_id TEXT REFERENCES usage_samples(sample_id) ON DELETE RESTRICT,
    input_tokens INTEGER CHECK (input_tokens IS NULL OR input_tokens >= 0),
    cached_input_tokens INTEGER CHECK (cached_input_tokens IS NULL OR cached_input_tokens >= 0),
    uncached_input_tokens INTEGER CHECK (
        uncached_input_tokens IS NULL OR uncached_input_tokens >= 0
    ),
    cache_write_input_tokens INTEGER CHECK (
        cache_write_input_tokens IS NULL OR cache_write_input_tokens >= 0
    ),
    output_tokens INTEGER CHECK (output_tokens IS NULL OR output_tokens >= 0),
    reasoning_output_tokens INTEGER CHECK (
        reasoning_output_tokens IS NULL OR reasoning_output_tokens >= 0
    ),
    total_tokens INTEGER CHECK (total_tokens IS NULL OR total_tokens >= 0),
    runtime_reported_total_tokens INTEGER CHECK (
        runtime_reported_total_tokens IS NULL OR runtime_reported_total_tokens >= 0
    ),
    cache_hit_rate REAL CHECK (
        cache_hit_rate IS NULL OR (cache_hit_rate >= 0.0 AND cache_hit_rate <= 1.0)
    ),
    model TEXT,
    effort TEXT,
    status TEXT NOT NULL CHECK (
        status IN ('pending', 'live', 'final', 'partial', 'unknown', 'not_applicable')
    ),
    source TEXT NOT NULL CHECK (
        source IN ('app_server_cumulative_delta', 'verified_turn_report', 'unknown')
    ),
    shared_turn_usage INTEGER NOT NULL DEFAULT 0 CHECK (shared_turn_usage IN (0, 1)),
    coverage_reason TEXT,
    observed_at_ms INTEGER NOT NULL,
    finalized_at_ms INTEGER,
    UNIQUE (thread_id, turn_id, counter_epoch)
);

CREATE TABLE usage_revisions (
    id TEXT PRIMARY KEY,
    turn_usage_id TEXT NOT NULL REFERENCES turn_usage(id) ON DELETE RESTRICT,
    revision INTEGER NOT NULL CHECK (revision >= 1),
    prior_values_json TEXT NOT NULL,
    new_values_json TEXT NOT NULL,
    evidence_refs_json TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    UNIQUE (turn_usage_id, revision)
);

CREATE TABLE commands (
    operation_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL,
    actor TEXT NOT NULL,
    target TEXT NOT NULL,
    target_generation INTEGER NOT NULL CHECK (target_generation >= 0),
    expected_version INTEGER,
    intent_hash TEXT NOT NULL,
    state TEXT NOT NULL CHECK (
        state IN ('PENDING', 'IN_FLIGHT', 'ACKNOWLEDGED', 'OBSERVED', 'FAILED', 'UNKNOWN')
    ),
    result_ref TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_commands_state ON commands(state, updated_at_ms);

CREATE TABLE idempotency_keys (
    actor TEXT NOT NULL,
    route TEXT NOT NULL,
    key TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    response_status INTEGER NOT NULL,
    response_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (actor, route, key)
);

-- Spec §18.1: events omit foreign keys so early/unknown runtime events can stage cleanly.
CREATE TABLE events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    schema_version INTEGER NOT NULL DEFAULT 1 CHECK (schema_version = 1),
    type TEXT NOT NULL,
    source TEXT NOT NULL,
    occurred_at_ms INTEGER NOT NULL,
    received_at_ms INTEGER NOT NULL,
    project_id TEXT,
    run_id TEXT,
    task_id TEXT,
    attempt_id TEXT,
    agent_id TEXT,
    runtime_host_id TEXT,
    connection_generation INTEGER,
    thread_id TEXT,
    turn_id TEXT,
    item_id TEXT,
    correlation_id TEXT,
    causation_id TEXT,
    severity TEXT NOT NULL CHECK (severity IN ('debug', 'info', 'warning', 'error', 'critical')),
    provenance_json TEXT NOT NULL,
    payload_json TEXT NOT NULL
);

CREATE INDEX idx_events_type ON events(type, seq);
CREATE INDEX idx_events_task ON events(task_id, seq);

CREATE TABLE audit_entries (
    id TEXT PRIMARY KEY,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    target TEXT NOT NULL,
    before_hash TEXT,
    after_hash TEXT,
    reason TEXT NOT NULL,
    operation_id TEXT,
    event_seq INTEGER,
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_audit_target ON audit_entries(target, created_at_ms);

CREATE TABLE settings (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1 CHECK (revision >= 1),
    updated_by TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE TABLE sessions (
    id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK (kind IN ('bootstrap', 'session')),
    consumed_at_ms INTEGER,
    revoked_at_ms INTEGER,
    expires_at_ms INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_sessions_expires ON sessions(expires_at_ms);
