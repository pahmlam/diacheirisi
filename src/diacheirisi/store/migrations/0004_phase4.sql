-- Phase 4 schema additions for Diacheirisi (Spec §5.2, §5.7, §6.5, §13.2-13.4, §16.5, §18.1, §20.4).
-- Adds alerts, supervisor recommendations, external/observed sessions, log watcher cursors,
-- OS notifications, detached-socket PID reuse protection, and parent/child usage scope tracking.

-- 1. Additive columns on existing P1-P3 tables.
ALTER TABLE runtime_hosts ADD COLUMN process_start_time_ticks TEXT;
ALTER TABLE runtime_hosts ADD COLUMN stopped_at_ms INTEGER;

ALTER TABLE threads ADD COLUMN agent_path TEXT;
ALTER TABLE threads ADD COLUMN depth INTEGER NOT NULL DEFAULT 0 CHECK (depth >= 0);
ALTER TABLE threads ADD COLUMN parent_relation_source TEXT CHECK (
    parent_relation_source IS NULL
    OR parent_relation_source IN ('subAgentActivity', 'collabAgentToolCall', 'thread_spawn', 'manual')
);
ALTER TABLE threads ADD COLUMN freshness_at_ms INTEGER;
ALTER TABLE threads ADD COLUMN completeness TEXT NOT NULL DEFAULT 'complete' CHECK (
    completeness IN ('complete', 'partial', 'unreliable', 'unknown')
);
ALTER TABLE threads ADD COLUMN usage_scope TEXT NOT NULL DEFAULT 'self_only' CHECK (
    usage_scope IN ('self_only', 'includes_descendants', 'unknown_overlap')
);

-- 1b. FK-safe rebuild of turns -> items/approvals/prompt_records -> turn_usage -> usage_revisions
--     inside migrator's active BEGIN IMMEDIATE transaction (PRAGMA foreign_keys = ON) so
--     Supervisor, Planner, Reviewer, and native-child turns can persist turn_usage (AC-53, AC-55)
--     with attempt_id NULL while enforcing attempt_id NOT NULL for managed worker turns.
CREATE TABLE turns_new (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE RESTRICT,
    attempt_id TEXT REFERENCES attempts(id) ON DELETE RESTRICT,
    turn_kind TEXT NOT NULL DEFAULT 'managed' CHECK (
        turn_kind IN ('managed', 'supervisor', 'planner', 'reviewer', 'native_child')
    ),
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
    CHECK (turn_kind <> 'managed' OR attempt_id IS NOT NULL),
    UNIQUE (thread_id, codex_turn_id)
);

INSERT INTO turns_new (
    id, thread_id, attempt_id, turn_kind, codex_turn_id, raw_status,
    normalized_status, started_at_ms, ended_at_ms, input_hash
)
SELECT id, thread_id, attempt_id, 'managed', codex_turn_id, raw_status,
       normalized_status, started_at_ms, ended_at_ms, input_hash
  FROM turns;

CREATE TABLE items_new (
    id TEXT PRIMARY KEY,
    turn_id TEXT NOT NULL REFERENCES turns_new(id) ON DELETE RESTRICT,
    native_item_id TEXT,
    item_type TEXT NOT NULL,
    status TEXT NOT NULL,
    summary TEXT NOT NULL,
    artifact_ref TEXT REFERENCES artifacts(id) ON DELETE RESTRICT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    UNIQUE (turn_id, native_item_id)
);

INSERT INTO items_new
SELECT id, turn_id, native_item_id, item_type, status, summary, artifact_ref,
       created_at_ms, updated_at_ms
  FROM items;

CREATE TABLE approvals_new (
    id TEXT PRIMARY KEY,
    connection_ref TEXT NOT NULL REFERENCES connections(id) ON DELETE RESTRICT,
    connection_generation INTEGER NOT NULL CHECK (connection_generation >= 1),
    native_request_id TEXT NOT NULL,
    occurrence_id TEXT NOT NULL,
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE RESTRICT,
    turn_id TEXT NOT NULL REFERENCES turns_new(id) ON DELETE RESTRICT,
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

INSERT INTO approvals_new
SELECT id, connection_ref, connection_generation, native_request_id, occurrence_id,
       thread_id, turn_id, item_id, method, command, cwd, available_decisions_json,
       state, decision, decision_json, policy_decision_id, reason, expires_at_ms,
       created_at_ms, resolved_at_ms
  FROM approvals;

CREATE TABLE prompt_records_new (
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
    turn_id TEXT REFERENCES turns_new(id) ON DELETE RESTRICT,
    dispatch_state TEXT NOT NULL CHECK (
        dispatch_state IN ('pending', 'dispatched', 'rejected', 'ambiguous')
    ),
    shared_turn_usage INTEGER NOT NULL DEFAULT 0 CHECK (shared_turn_usage IN (0, 1)),
    submitted_at_ms INTEGER NOT NULL
);

INSERT INTO prompt_records_new
SELECT prompt_id, source, input_kind, prompt_hash, redacted_preview_ref,
       project_id, run_id, task_id, attempt_id, agent_id, thread_id, turn_id,
       dispatch_state, shared_turn_usage, submitted_at_ms
  FROM prompt_records;

CREATE TABLE turn_usage_new (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE RESTRICT,
    turn_id TEXT NOT NULL REFERENCES turns_new(id) ON DELETE RESTRICT,
    prompt_id TEXT REFERENCES prompt_records_new(prompt_id) ON DELETE RESTRICT,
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
    usage_scope TEXT NOT NULL DEFAULT 'self_only' CHECK (
        usage_scope IN ('self_only', 'includes_descendants', 'unknown_overlap')
    ),
    parent_turn_usage_id TEXT REFERENCES turn_usage_new(id) ON DELETE RESTRICT,
    coverage_reason TEXT,
    observed_at_ms INTEGER NOT NULL,
    finalized_at_ms INTEGER,
    UNIQUE (thread_id, turn_id, counter_epoch)
);

INSERT INTO turn_usage_new (
    id, thread_id, turn_id, prompt_id, counter_epoch, revision,
    baseline_sample_id, end_sample_id, input_tokens, cached_input_tokens,
    uncached_input_tokens, cache_write_input_tokens, output_tokens,
    reasoning_output_tokens, total_tokens, runtime_reported_total_tokens,
    cache_hit_rate, model, effort, status, source, shared_turn_usage,
    usage_scope, parent_turn_usage_id, coverage_reason, observed_at_ms, finalized_at_ms
)
SELECT id, thread_id, turn_id, prompt_id, counter_epoch, revision,
       baseline_sample_id, end_sample_id, input_tokens, cached_input_tokens,
       uncached_input_tokens, cache_write_input_tokens, output_tokens,
       reasoning_output_tokens, total_tokens, runtime_reported_total_tokens,
       cache_hit_rate, model, effort, status, source, shared_turn_usage,
       'self_only', NULL, coverage_reason, observed_at_ms, finalized_at_ms
  FROM turn_usage;

CREATE TABLE usage_revisions_new (
    id TEXT PRIMARY KEY,
    turn_usage_id TEXT NOT NULL REFERENCES turn_usage_new(id) ON DELETE RESTRICT,
    revision INTEGER NOT NULL CHECK (revision >= 1),
    prior_values_json TEXT NOT NULL,
    new_values_json TEXT NOT NULL,
    evidence_refs_json TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    UNIQUE (turn_usage_id, revision)
);

INSERT INTO usage_revisions_new
SELECT id, turn_usage_id, revision, prior_values_json, new_values_json,
       evidence_refs_json, reason, created_at_ms
  FROM usage_revisions;

DROP TABLE usage_revisions;
DROP TABLE turn_usage;
DROP TABLE prompt_records;
DROP TABLE approvals;
DROP TABLE items;
DROP TABLE turns;

ALTER TABLE turns_new RENAME TO turns;
ALTER TABLE items_new RENAME TO items;
ALTER TABLE approvals_new RENAME TO approvals;
ALTER TABLE prompt_records_new RENAME TO prompt_records;
ALTER TABLE turn_usage_new RENAME TO turn_usage;
ALTER TABLE usage_revisions_new RENAME TO usage_revisions;

CREATE INDEX idx_turns_attempt ON turns(attempt_id, started_at_ms);
CREATE INDEX idx_approvals_state ON approvals(state, created_at_ms);
CREATE INDEX idx_turn_usage_parent ON turn_usage(parent_turn_usage_id);

-- 2. Deterministic detector alerts & lifecycle (FR-SUP-02, FR-SUP-03, AC-23).
CREATE TABLE alerts (
    id TEXT PRIMARY KEY,
    fingerprint TEXT NOT NULL UNIQUE,
    detector_key TEXT NOT NULL CHECK (
        detector_key IN (
            'repeated_failure',
            'no_progress',
            'command_overtime',
            'scope_violation',
            'file_overlap',
            'repeated_gate_failure',
            'resource_pressure',
            'budget_near_limit',
            'approval_backlog',
            'runtime_disconnected',
            'unexpected_change',
            'task_drift'
        )
    ),
    detector_version TEXT NOT NULL,
    project_id TEXT REFERENCES projects(id) ON DELETE RESTRICT,
    run_id TEXT REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    task_id TEXT REFERENCES tasks(id) ON DELETE RESTRICT,
    attempt_id TEXT REFERENCES attempts(id) ON DELETE RESTRICT,
    target_ref TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('INFO', 'WARNING', 'HIGH', 'CRITICAL')),
    state TEXT NOT NULL CHECK (state IN ('OPEN', 'ACKNOWLEDGED', 'RESOLVED', 'DISMISSED')),
    confidence TEXT NOT NULL CHECK (confidence IN ('high', 'medium', 'low')),
    occurrence_count INTEGER NOT NULL DEFAULT 1 CHECK (occurrence_count >= 1),
    reopened_count INTEGER NOT NULL DEFAULT 0 CHECK (reopened_count >= 0),
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    evidence_refs_json TEXT NOT NULL DEFAULT '[]',
    metrics_json TEXT NOT NULL DEFAULT '{}',
    auto_paused_admission INTEGER NOT NULL DEFAULT 0 CHECK (auto_paused_admission IN (0, 1)),
    acknowledged_by TEXT,
    acknowledged_at_ms INTEGER,
    resolved_by TEXT,
    resolved_at_ms INTEGER,
    resolution_reason TEXT,
    first_seen_at_ms INTEGER NOT NULL,
    last_seen_at_ms INTEGER NOT NULL,
    version INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1)
);

CREATE INDEX idx_alerts_state_severity ON alerts(state, severity, last_seen_at_ms);
CREATE INDEX idx_alerts_run_task ON alerts(run_id, task_id, state);

-- 3. Semantic Codex Supervisor recommendations (FR-SUP-04, AC-24).
CREATE TABLE recommendations (
    id TEXT PRIMARY KEY,
    alert_id TEXT NOT NULL REFERENCES alerts(id) ON DELETE RESTRICT,
    run_id TEXT REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    task_id TEXT REFERENCES tasks(id) ON DELETE RESTRICT,
    target_attempt_id TEXT REFERENCES attempts(id) ON DELETE RESTRICT,
    target_turn_id TEXT,
    target_generation INTEGER NOT NULL DEFAULT 0 CHECK (target_generation >= 0),
    target_task_version INTEGER,
    supervisor_thread_id TEXT REFERENCES threads(id) ON DELETE RESTRICT,
    supervisor_attempt_id TEXT,
    recommendation_type TEXT NOT NULL CHECK (
        recommendation_type IN (
            'NO_ACTION',
            'NOTIFY',
            'PROPOSE_STEER',
            'PROPOSE_INTERRUPT',
            'PROPOSE_RETRY',
            'PROPOSE_HANDOFF',
            'PROPOSE_REPLAN',
            'PROPOSE_GATE',
            'REQUEST_HUMAN_INPUT'
        )
    ),
    assessment TEXT NOT NULL,
    confidence TEXT NOT NULL CHECK (confidence IN ('high', 'medium', 'low')),
    evidence_refs_json TEXT NOT NULL DEFAULT '[]',
    payload_json TEXT NOT NULL,
    alternatives_json TEXT NOT NULL DEFAULT '[]',
    uncertainties_json TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL CHECK (
        status IN ('PENDING', 'APPROVED', 'REJECTED', 'STALE', 'EXPIRED', 'FAILED')
    ),
    decision_ref TEXT,
    decided_by TEXT,
    decided_at_ms INTEGER,
    decision_reason TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_recommendations_alert_status ON recommendations(alert_id, status, created_at_ms);
CREATE INDEX idx_recommendations_run_status ON recommendations(run_id, status, created_at_ms);

-- 4. Read-only IMPORTED and OBSERVED external Codex sessions (FR-RT-07, AC-33).
CREATE TABLE external_sessions (
    id TEXT PRIMARY KEY,
    thread_id TEXT REFERENCES threads(id) ON DELETE RESTRICT,
    account_scope TEXT NOT NULL,
    codex_thread_id TEXT NOT NULL,
    origin TEXT NOT NULL CHECK (origin IN ('IMPORTED', 'OBSERVED')),
    source_label TEXT NOT NULL,
    cwd TEXT,
    title_preview TEXT,
    status TEXT NOT NULL,
    freshness_at_ms INTEGER NOT NULL,
    completeness TEXT NOT NULL CHECK (
        completeness IN ('complete', 'partial', 'unreliable', 'unknown')
    ),
    completeness_reason TEXT,
    turn_count INTEGER NOT NULL DEFAULT 0 CHECK (turn_count >= 0),
    observed_input_tokens INTEGER CHECK (
        observed_input_tokens IS NULL OR observed_input_tokens >= 0
    ),
    observed_cached_tokens INTEGER CHECK (
        observed_cached_tokens IS NULL OR observed_cached_tokens >= 0
    ),
    observed_output_tokens INTEGER CHECK (
        observed_output_tokens IS NULL OR observed_output_tokens >= 0
    ),
    observed_total_tokens INTEGER CHECK (
        observed_total_tokens IS NULL OR observed_total_tokens >= 0
    ),
    included_in_managed_quota INTEGER NOT NULL DEFAULT 0 CHECK (included_in_managed_quota IN (0, 1)),
    snapshot_json TEXT NOT NULL DEFAULT '{}',
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    UNIQUE (account_scope, codex_thread_id, origin)
);

CREATE INDEX idx_external_sessions_origin ON external_sessions(origin, freshness_at_ms);

-- 5. Incremental read-only Codex Home JSONL watcher cursors (WS-6).
CREATE TABLE observed_log_cursors (
    file_path TEXT PRIMARY KEY,
    inode INTEGER,
    byte_offset INTEGER NOT NULL DEFAULT 0 CHECK (byte_offset >= 0),
    partial_line_buffer TEXT NOT NULL DEFAULT '',
    last_event_hash TEXT,
    last_seen_at_ms INTEGER NOT NULL,
    parser_status TEXT NOT NULL CHECK (
        parser_status IN ('OK', 'PARSE_ERROR', 'ROTATED', 'DISABLED')
    ),
    error_detail TEXT
);

-- 6. Local OS notification audit & dedupe records (WS-8, §20.4).
CREATE TABLE os_notifications (
    id TEXT PRIMARY KEY,
    fingerprint TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('INFO', 'WARNING', 'HIGH', 'CRITICAL')),
    title TEXT NOT NULL,
    body_redacted TEXT NOT NULL,
    target_ref TEXT,
    dispatched_os INTEGER NOT NULL DEFAULT 0 CHECK (dispatched_os IN (0, 1)),
    suppressed_reason TEXT,
    acknowledged_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_os_notifications_fp ON os_notifications(fingerprint, created_at_ms);
