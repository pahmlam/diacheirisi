# Changelog

All notable changes to Diacheirisi are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-29

First release of **Diacheirisi**, a local-first orchestrator and control plane for the official Codex App Server (`codex-cli 0.180.0`, Python `>= 3.14`, SQLite `>= 3.35.0`, Git `>= 2.34.1`).

### Added
- **Phase 0 & Protocol Pinning (`WS-6`):**
  - Canonical JSON Schema codegen (`tools.codex_gen`), schema diffing (`tools.codex_diff`), and automated upgrade helper (`tools.codex_upgrade`) pinned to `codex-cli 0.180.0` in `compat.json` (with `0.179.0` and `0.180.0` redacted replay fixtures).
  - `CompatManifest.sqlite` minimum version verification (`>= 3.35.0`, WAL + `Connection.backup()` API checked in `diacheirisi doctor`).
- **Phase 1 — Managed Single-Agent Core:**
  - Single-instance local daemon (`diacheirisi start/stop/status/doctor/config`), loopback-only FastAPI server with fragment-only (`#token=`) pairing, `HttpOnly`/`SameSite=Strict` cookies, Host/Origin/CSRF protection, and strict CSP.
  - SQLite WAL storage with versioned migrations (`0001`–`0005`), SHA-256 content-addressed artifact store, durable command journal (`PENDING -> IN_FLIGHT -> ACKNOWLEDGED -> OBSERVED | FAILED | UNKNOWN`), and `stdio-child` Codex App Server adapter.
  - Exact per-turn token accounting (`thread/tokenUsage/updated` cumulative baseline-delta algorithm, never summing `last`), steer/interrupt/follow-up controls, allow-once/deny approval inbox (`approvalsReviewer: "user"`), SSE cursor/resync (`stream.gap`), and persistent Emergency Stop (`[ E-STOP ]`).
- **Phase 2 — Multi-Task DAG, Scheduler, Gates & Final Integration:**
  - Deterministic workflow DAG validation, scheduler admission (`maxActiveManagedAttempts: 3`, `maxActivePerProject: 2`, aging, lease renewal & generation fencing), and path reservation locks.
  - Isolated Git worktrees (`GitCli` with `core.hooksPath`, `diff.external`, `filter.*`, and `fsmonitor` neutralized), automatic `scope` gate, `runtime-sandboxed` (`command/exec` on Linux), opt-in `trusted-host`, and `manual` gate executors.
  - Independent read-only Reviewer thread, final integration candidate builder, explicit `accept` -> `export-patch` / clean-HEAD-guarded `apply` (`git merge --ff-only`, never auto-applied or pushed), and `balanced`/`strict` approval profiles.
- **Phase 3 — Read-Only Planner, Code Snapshots, Invalidation & Handoff:**
  - Read-only Codex Planner with bounded `<= 2` repair turns, 5 built-in workflow templates, structural plan diff, and `(revision, planHash)` optimistic approval.
  - Topological `condition: code` integration snapshots (`Q-09` default gates: `scope + build` or `scope + mergeability`), transitive `STALE` invalidation, bounded approval-gated replanning, immutable SHA-256 handoff bundles, run-scoped message bus, `contract` and non-waivable `security` gates, and `autonomous-readonly` profile.
- **Phase 4 — Detectors, Semantic Supervisor, Usage Analytics & Extended Capabilities:**
  - 11 deterministic anomaly detectors (`detectors-v1`), `risk-v1` scoring, and read-only semantic Supervisor (`IsolatedNoNativeHost`) with NFKC-hardened recommendation allowlist.
  - Prompt Usage History (`/usage`), Analytics (`/analytics`), weighted cache-hit calculation, and formula-safe CSV/JSON export.
  - Linux `detached-socket` transport (`--listen unix://` WS-over-UDS with 5-point `/proc` ownership marker), read-only `IMPORTED` / `OBSERVED` external sessions, native/hybrid subagent tree tracking with disjoint `usage_scope`, and opt-in OS notifications.
- **Phase 5 — Hardening, Retention, Backup/Restore, Accessibility & Packaging:**
  - Export-before-prune retention engine (`POST /api/v1/retention/prune`, `POST /api/v1/exports`, `AC-36`) protecting referenced artifacts, active tasks, unresolved commands, and active `turn_usage` baselines.
  - Credential-free SQLite + artifact backup (`diacheirisi backup`, `POST /api/v1/backups`), pre-migration automatic backups, offline `diacheirisi restore` with WAL/SHM archival and `PAUSED`/`RECONCILING` normalization (`AC-37`), and corrupt-DB `--diagnostic-readonly` mode.
  - Mid-run `account_scope` mismatch fail-closed guard (`INV-04`), `0600` log/export file permissions, and `GET /api/v1/usage/export` audit logging.
  - WCAG AA contrast tokens (`--dc-text-muted: #808080`, `--dc-border-box: #606060`), skip link, `ConfirmDialog` focus trap/`Escape` restore, ARIA `tablist` and `aria-live` regions, and `375x812` responsive Approvals / `[ E-STOP ]` layout (`NFR-11`).
  - NFR performance/scale suite (`NFR-01`..`NFR-06`, `NFR-16`, `AC-39`), security suite (`SEC-01`..`SEC-15`, `NFR-10`), fault injection suite (`§25.2`), 3-OS GitHub Actions CI & Release workflows, user guide, Codex upgrade runbook, and single-file binary evaluation.
