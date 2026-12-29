-- Phase 3 schema additions for Diacheirisi (Spec §8.2-8.4, §10.4, §11.3-11.4, §15.2, §18.1).
-- Adds workflow templates, plan revisions, replan proposals, integration snapshots,
-- basic message bus, handoff bundles, and expands gate_type CHECK constraints for contract/security.

-- 1. Existing table extensions (additive only; preserve P1/P2 decoders on NULL defaults).
ALTER TABLE workflow_runs ADD COLUMN current_plan_hash TEXT;
ALTER TABLE workflow_runs ADD COLUMN replan_count INTEGER NOT NULL DEFAULT 0 CHECK (replan_count >= 0);
ALTER TABLE workflow_runs ADD COLUMN last_replan_at_ms INTEGER;
ALTER TABLE workflow_runs ADD COLUMN stale_stall_count INTEGER NOT NULL DEFAULT 0 CHECK (stale_stall_count >= 0);

ALTER TABLE tasks ADD COLUMN stale_reason TEXT;
ALTER TABLE tasks ADD COLUMN stale_source_ref TEXT;
ALTER TABLE tasks ADD COLUMN affected_attempt_id TEXT;

ALTER TABLE attempts ADD COLUMN handoff_bundle_id TEXT;
ALTER TABLE attempts ADD COLUMN inherited_budget_tokens INTEGER CHECK (
    inherited_budget_tokens IS NULL OR inherited_budget_tokens >= 0
);

-- 2. Workflow templates (FR-WF-03).
CREATE TABLE workflow_templates (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    category TEXT NOT NULL CHECK (
        category IN ('feature', 'bug_fix', 'code_review', 'refactor', 'research')
    ),
    version INTEGER NOT NULL CHECK (version >= 1),
    description TEXT NOT NULL,
    definition_json TEXT NOT NULL,
    definition_hash TEXT NOT NULL,
    is_builtin INTEGER NOT NULL DEFAULT 0 CHECK (is_builtin IN (0, 1)),
    created_by TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    UNIQUE (name, version)
);

CREATE INDEX idx_workflow_templates_category ON workflow_templates(category, version);

-- 3. Plan revisions & planner transcripts (FR-WF-02, FR-WF-04).
CREATE TABLE plan_revisions (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    revision INTEGER NOT NULL CHECK (revision >= 1),
    source TEXT NOT NULL CHECK (source IN ('planner', 'user', 'replan', 'template')),
    proposal_json TEXT NOT NULL,
    definition_json TEXT NOT NULL,
    plan_hash TEXT NOT NULL,
    diff_json TEXT NOT NULL DEFAULT '{}',
    validation_json TEXT NOT NULL DEFAULT '{}',
    answers_json TEXT NOT NULL DEFAULT '{}',
    planner_thread_id TEXT REFERENCES threads(id) ON DELETE RESTRICT,
    repair_turns_used INTEGER NOT NULL DEFAULT 0 CHECK (repair_turns_used >= 0),
    approved_by TEXT,
    approved_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL,
    UNIQUE (run_id, revision)
);

CREATE INDEX idx_plan_revisions_run ON plan_revisions(run_id, revision);

-- 4. Replan proposals (FR-WF-04).
CREATE TABLE replan_proposals (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    base_plan_revision INTEGER NOT NULL CHECK (base_plan_revision >= 1),
    proposed_revision_id TEXT REFERENCES plan_revisions(id) ON DELETE RESTRICT,
    trigger_type TEXT NOT NULL CHECK (
        trigger_type IN (
            'blocker',
            'contract_changed',
            'repeated_gate_failure',
            'integration_conflict',
            'goal_revision',
            'user_request'
        )
    ),
    trigger_ref TEXT,
    reason TEXT NOT NULL,
    change_kind TEXT NOT NULL CHECK (change_kind IN ('reorder_only', 'scope_or_gate_change')),
    requires_approval INTEGER NOT NULL DEFAULT 1 CHECK (requires_approval IN (0, 1)),
    status TEXT NOT NULL CHECK (
        status IN ('PENDING', 'APPROVED', 'AUTO_APPLIED', 'REJECTED', 'EXPIRED')
    ),
    diff_json TEXT NOT NULL DEFAULT '{}',
    decided_by TEXT,
    decided_at_ms INTEGER,
    decision_reason TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_replan_proposals_run_status ON replan_proposals(run_id, status, created_at_ms);

-- 5. Intermediate integration snapshots for condition='code' (FR-GIT-04, AC-60).
CREATE TABLE integration_snapshots (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE RESTRICT,
    upstream_set_hash TEXT NOT NULL,
    upstream_task_ids_json TEXT NOT NULL,
    upstream_candidate_shas_json TEXT NOT NULL,
    branch_ref TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    snapshot_sha TEXT,
    workspace_id TEXT REFERENCES workspaces(id) ON DELETE RESTRICT,
    state TEXT NOT NULL CHECK (state IN ('BUILDING', 'READY', 'FAILED', 'CONFLICT', 'STALE')),
    gate_summary_json TEXT NOT NULL DEFAULT '{}',
    conflict_details_json TEXT NOT NULL DEFAULT '[]',
    stale_reason TEXT,
    version INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_integration_snapshots_run_hash
    ON integration_snapshots(run_id, upstream_set_hash, state);
CREATE INDEX idx_integration_snapshots_run_state
    ON integration_snapshots(run_id, state, created_at_ms);

-- 6. Rebuild gate_definitions and gate_runs to add 'contract' and 'security' (FR-GATE-02)
--    and bind gate_runs.snapshot_id to integration_snapshots(id) ON DELETE RESTRICT.
CREATE TABLE gate_definitions_new (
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
            'contract',
            'security',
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

INSERT INTO gate_definitions_new
SELECT id, project_id, name, version, type, config_json, config_hash,
       mandatory, waive_allowed, approved_by, approved_at_ms, created_at_ms
  FROM gate_definitions;

CREATE TABLE gate_runs_new (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE RESTRICT,
    run_id TEXT NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    task_id TEXT REFERENCES tasks(id) ON DELETE RESTRICT,
    attempt_id TEXT REFERENCES attempts(id) ON DELETE RESTRICT,
    snapshot_id TEXT REFERENCES integration_snapshots(id) ON DELETE RESTRICT,
    candidate_id TEXT REFERENCES integration_candidates(id) ON DELETE RESTRICT,
    gate_definition_id TEXT REFERENCES gate_definitions_new(id) ON DELETE RESTRICT,
    gate_id TEXT NOT NULL,
    gate_version INTEGER NOT NULL CHECK (gate_version >= 1),
    gate_type TEXT NOT NULL CHECK (
        gate_type IN (
            'schema',
            'scope',
            'build',
            'lint',
            'tests',
            'contract',
            'security',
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

INSERT INTO gate_runs_new
SELECT id, project_id, run_id, task_id, attempt_id, snapshot_id,
       candidate_id, gate_definition_id, gate_id, gate_version, gate_type,
       executor, candidate_sha, base_sha, input_hashes_json, config_hash,
       env_fingerprint, result, exit_code, evidence_artifact_id,
       findings_json, reason, stale, stale_reason, waived_by,
       waive_reason, duration_ms, created_at_ms, completed_at_ms
  FROM gate_runs;

DROP TABLE gate_runs;
DROP TABLE gate_definitions;

ALTER TABLE gate_definitions_new RENAME TO gate_definitions;
ALTER TABLE gate_runs_new RENAME TO gate_runs;

CREATE INDEX idx_gate_definitions_project ON gate_definitions(project_id, type);
CREATE INDEX idx_gate_runs_run_task ON gate_runs(run_id, task_id, stale, created_at_ms);
CREATE INDEX idx_gate_runs_candidate ON gate_runs(candidate_id, stale);
CREATE INDEX idx_gate_runs_snapshot ON gate_runs(snapshot_id, stale);

-- 7. Basic message bus (FR-MSG-01).
CREATE TABLE messages (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    producer_ref TEXT NOT NULL,
    recipient_scope TEXT NOT NULL,
    recipient_task_id TEXT REFERENCES tasks(id) ON DELETE RESTRICT,
    task_id TEXT REFERENCES tasks(id) ON DELETE RESTRICT,
    attempt_id TEXT REFERENCES attempts(id) ON DELETE RESTRICT,
    type TEXT NOT NULL CHECK (type IN ('BLOCKER', 'QUESTION', 'ANSWER', 'CONTRACT_CHANGED')),
    content_json TEXT NOT NULL,
    artifact_refs_json TEXT NOT NULL DEFAULT '[]',
    trust_level TEXT NOT NULL CHECK (trust_level IN ('untrusted_agent', 'user', 'system')),
    sensitivity TEXT NOT NULL CHECK (sensitivity IN ('public', 'internal', 'redacted')),
    correlation_id TEXT,
    reply_to_message_id TEXT REFERENCES messages(id) ON DELETE RESTRICT,
    state TEXT NOT NULL CHECK (
        state IN ('PENDING', 'SENT', 'ACKNOWLEDGED', 'EXPIRED', 'FAILED', 'UNKNOWN')
    ),
    delivery_attempt_id TEXT REFERENCES attempts(id) ON DELETE RESTRICT,
    delivery_error TEXT,
    expires_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_messages_run_state ON messages(run_id, state, created_at_ms);
CREATE INDEX idx_messages_task ON messages(task_id, type, created_at_ms);

-- 8. Immutable handoff bundles (FR-MSG-02, AC-40).
CREATE TABLE handoff_bundles (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE RESTRICT,
    task_revision INTEGER NOT NULL CHECK (task_revision >= 1),
    from_attempt_id TEXT NOT NULL REFERENCES attempts(id) ON DELETE RESTRICT,
    to_attempt_id TEXT REFERENCES attempts(id) ON DELETE RESTRICT,
    from_agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE RESTRICT,
    to_agent_id TEXT REFERENCES agents(id) ON DELETE RESTRICT,
    bundle_json TEXT NOT NULL,
    bundle_hash TEXT NOT NULL,
    artifact_id TEXT REFERENCES artifacts(id) ON DELETE RESTRICT,
    created_by TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX idx_handoff_bundles_task ON handoff_bundles(task_id, created_at_ms);
