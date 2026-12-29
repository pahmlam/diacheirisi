-- Phase 5 schema additions for Diacheirisi (P5_SPEC §1.3, WS-1 NFR-03, WS-4 Retention & Backup).
-- Adds query/retention indexes and backup/retention execution history tables.

-- 1. Query & retention performance indexes (NFR-03, WS-4).
CREATE INDEX IF NOT EXISTS idx_events_received_at ON events(received_at_ms, seq);
CREATE INDEX IF NOT EXISTS idx_events_run_seq ON events(run_id, seq);
CREATE INDEX IF NOT EXISTS idx_audit_created_at ON audit_entries(created_at_ms);
CREATE INDEX IF NOT EXISTS idx_artifacts_created_at ON artifacts(created_at_ms);
CREATE INDEX IF NOT EXISTS idx_prompt_records_submitted ON prompt_records(submitted_at_ms);

-- 2. SQLite backup & manifest history records (AC-37).
CREATE TABLE backup_records (
    id TEXT PRIMARY KEY,
    backup_path TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    db_sha256 TEXT NOT NULL,
    schema_version INTEGER NOT NULL CHECK (schema_version >= 1),
    artifact_count INTEGER NOT NULL CHECK (artifact_count >= 0),
    total_bytes INTEGER NOT NULL CHECK (total_bytes >= 0),
    created_by TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_backup_records_created_at
    ON backup_records(created_at_ms DESC);

-- 3. Retention prune & export history records (AC-36).
CREATE TABLE retention_runs (
    id TEXT PRIMARY KEY,
    export_path TEXT,
    export_sha256 TEXT,
    pruned_events INTEGER NOT NULL DEFAULT 0 CHECK (pruned_events >= 0),
    pruned_items INTEGER NOT NULL DEFAULT 0 CHECK (pruned_items >= 0),
    pruned_diagnostics INTEGER NOT NULL DEFAULT 0 CHECK (pruned_diagnostics >= 0),
    pruned_audit_entries INTEGER NOT NULL DEFAULT 0 CHECK (pruned_audit_entries >= 0),
    pruned_artifacts INTEGER NOT NULL DEFAULT 0 CHECK (pruned_artifacts >= 0),
    executed_by TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_retention_runs_created_at
    ON retention_runs(created_at_ms DESC);
