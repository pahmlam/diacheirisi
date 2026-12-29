# Diacheirisi

**Local-first multi-agent orchestrator and control plane for the official Codex App Server.**

> **You set the goal and boundaries. Diacheirisi manages workflows, Git isolation, approvals, quality gates, and recovery. Official Codex does the coding.**

![Python 3.14+](https://img.shields.io/badge/python-3.14%2B-111111?style=flat-square)
![Codex App Server 0.180.0](https://img.shields.io/badge/codex--app--server-0.180.0-111111?style=flat-square)
![Local-First](https://img.shields.io/badge/architecture-local--first-111111?style=flat-square)
![Version 0.1.0](https://img.shields.io/badge/version-0.1.0-111111?style=flat-square)

---

![Diacheirisi Run Control Room](docs/guide/images/04-run-control-room.png)

## Why Diacheirisi?

Codex excels at reading code, editing files, and running tools inside a single session. Running multiple tasks across real Git repositories introduces project-level orchestration problems: task dependencies, file-ownership conflicts, budget limits, human approvals, independent verification, and crash recovery.

Diacheirisi wraps the official `codex app-server` binary in a deterministic local control plane — **without replacing Codex or calling any Model API directly**.

### Core Safety Invariants

- **Codex-native only:** All AI work (planning, coding, independent review, semantic supervision) runs strictly through the official `codex` binary using your existing `codex login` session — never direct Model APIs, never hidden auth fallbacks.
- **Execution is not completion:** A finished agent turn never marks a task done by itself. Completion requires passing quality gates and evidence bound to the exact commit SHA.
- **Your branches stay protected:** Writer agents work in isolated Git worktrees (`diacheirisi/<run>/...`). Accepting a candidate never modifies your branch; `apply` is a separate explicit `--ff-only` check and Diacheirisi **never runs `git push`**.
- **Fail-closed by default:** Approval timeouts, closing the browser, storage errors, or missing isolation capabilities never auto-allow or silently fall back to unrestricted host execution.
- **Honest accounting:** Missing metrics are `N/A` (never `0`), token budgets are transparently soft with headroom admission, and stale evidence is automatically flagged `[STALE]`.

---

## Key Capabilities

| Area | What Diacheirisi Provides |
|---|---|
| **Workflow DAG & Planner** | Directed acyclic task graphs (`artifact`, `code`, `accepted`, `manual` edges), 5 built-in templates (`feature`, `bug_fix`, `code_review`, `refactor`, `research`), read-only AI Planner with strict schema validation and plan revision diffs |
| **Isolated Git Worktrees** | Per-attempt worktrees from fixed `baseSha`, scheduler path reservations, upstream integration snapshots for `code` dependencies, final candidate build, `.patch` export, and guarded local `apply` |
| **Human Approvals & Controls** | Approval profiles (`strict`, `balanced`, `autonomous-readonly`), keyboard-driven Approvals Inbox (`j`/`k`/`a`/`d`, allow-once only), live `steer` / `follow-up` / `interrupt` / `handoff`, and persistent global **`[ E-STOP ]`** |
| **Quality Gates & Review** | Deterministic `scope`, `contract`, `security`, `mergeability`, `build`/`lint`/`tests` gates (`runtime-sandboxed` via `command/exec`, opt-in `trusted-host`, or `manual`) plus an Independent Reviewer on a separate read-only thread |
| **Per-Turn Token Accounting** | Exact per-turn token cards (`input`, `cached`, `uncached`, `output`, `cache hit %`) computed from cumulative deltas, searchable Prompt Usage History, and CSV/JSON export |
| **Recovery & Operations** | SQLite WAL + durable command journal, crash reconciliation, retention pruning with pre-delete export, online credential-free backups, and offline verified restore |

---

## Interface Tour

| Review & Guarded Acceptance (`/review`) | Per-Turn Prompt Usage History (`/usage`) |
|---|---|
| ![Review and Acceptance](docs/guide/images/07-review-acceptance.png) | ![Prompt Usage History](docs/guide/images/09-usage-history.png) |

<details>
<summary><strong>More screenshots (Overview, Approvals Inbox, Agent Console, Settings)</strong></summary>

#### Overview & Quick Manual Task Dispatch (`/overview`)
![Overview](docs/guide/images/08-overview.png)

#### Approvals Inbox (`/approvals`)
![Approvals Inbox](docs/guide/images/06-approvals.png)

#### Agent Console & Per-Turn Usage Card (`/agents`)
![Agent Console](docs/guide/images/05-agent-console.png)

#### Settings, Retention & Backup (`/settings`)
![Settings](docs/guide/images/10-settings.png)

</details>

---

## How It Works

```mermaid
flowchart LR
    U["Local User\n(Browser UI)"] --> API["Local Control Plane\nFastAPI + SSE (127.0.0.1)"]
    API --> CORE["Deterministic Core\nDAG · Scheduler · Policy · Gates"]
    CORE --> DB[("SQLite WAL\n+ Artifact Store")]
    CORE --> GIT["Git Worktrees\n& Integration Snapshots"]
    CORE <--> RT["Official Codex App Server\n(stdio-child / detached-socket)"]
```

Once started, you do **not** need to open a separate Codex terminal to prompt — submit goals, manual tasks, live `steer` instructions, and approvals directly in the local web UI.

---

## Prerequisites

- **Python** `>= 3.14`
- **[`uv`](https://docs.astral.sh/uv/)**
- **Git** `>= 2.34.1`
- **Codex CLI** (`0.180.0` pinned in [`compat.json`](compat.json)), authenticated via `codex login`
- **Node.js `24` and `pnpm`** *(only needed when building the `web/` frontend from source)*

## Setup (From Source)

```bash
# Backend dependencies
uv sync

# Frontend dependencies
pnpm --dir web install --frozen-lockfile
```

## Installation (One-Time)

From the repository root, choose one of the two options below:

- **Option 1 — Editable install** *(recommended while developing or updating the repo)*:

  ```bash
  uv tool install --editable .
  ```

  Python edits in the repository take effect immediately. If you modify the `web/` UI, rebuild the static bundle with `pnpm --dir web build`.

- **Option 2 — Standalone packaged install** *(bundles the pre-built UI inside the package)*:

  ```bash
  pnpm --dir web build
  uv tool install --force .
  ```

  *(Skip `pnpm --dir web build` if `src/diacheirisi/server/static/` is already built. Re-run both commands whenever you update backend or UI code.)*

### Running from Any Terminal

Once installed, run `diacheirisi` directly from any directory:

```bash
diacheirisi doctor   # check codex, git, login status, and schema compatibility
diacheirisi start    # start background daemon on http://127.0.0.1:8765 and print the pairing URL
diacheirisi status   # check daemon health and status
diacheirisi stop     # stop the daemon cleanly
```

Open the one-time `Pair browser once: http://127.0.0.1:8765/#token=...` URL printed by `diacheirisi start` to pair your browser session (`HttpOnly`, `SameSite=Strict` cookie).

To uninstall:

```bash
uv tool uninstall diacheirisi
```

---

## Documentation

- **Full Illustrated User Guide (Vietnamese):** [`docs/USER-GUIDE.md`](docs/USER-GUIDE.md) — step-by-step walkthrough with screenshots from setup to review and apply.

---

## Project Architecture

```text
diacheirisi/
├─ src/diacheirisi/
│  ├─ core/            # Pure domain logic: state machines, DAG, scheduler, policy, usage, supervisor (no I/O)
│  ├─ schemas/         # Single source of truth Pydantic v2 models (API, config, plan, contracts)
│  ├─ codex_protocol/  # Generated Pydantic models from `codex app-server generate-json-schema`
│  ├─ codex_adapter/   # Typed JSON-RPC client, stdio/socket transports, capability matrix, log watcher
│  ├─ store/           # SQLite WAL, SQL migrations, repositories, content-addressed artifacts, backups
│  ├─ gitops/          # Worktree manager, integration snapshots, scope/contract/security gates, cleanup
│  ├─ server/          # FastAPI app, orchestrator services, local session auth, SSE event stream
│  └─ cli/             # Typer CLI (`start`, `stop`, `status`, `doctor`, `backup`, `restore`, `config`)
├─ web/                # React + TypeScript + Vite terminal UI (builds into server/static/)
├─ tests/              # Unit, property-based (Hypothesis), security, fault, NFR, challenger & Playwright E2E
├─ fixtures/           # Redacted Codex App Server contract replay fixtures
└─ compat.json         # Pinned Codex/Python/Git compatibility metadata & schema fingerprint
```

---

## Verification & Test Commands

### Backend

```bash
uv run ruff check .
uv run ruff format --check .
uv run pyright
uv run lint-imports
uv run pytest -m "not live_smoke and not e2e and not nfr"
uv run pytest -m e2e
```

### Frontend

```bash
pnpm --dir web lint
pnpm --dir web format:check
pnpm --dir web typecheck
pnpm --dir web test
pnpm --dir web build
```

---

## Commit Conventions

Commits follow [Conventional Commits](https://www.conventionalcommits.org/):

```text
<type>(<scope>): <description>
```

Common types: `feat`, `fix`, `refactor`, `perf`, `test`, `docs`, `build`, `ci`, `chore`.
Use lowercase, imperative descriptions focused on a single logical change.
