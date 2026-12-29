# Diacheirisi

Local-first orchestrator and control plane for the official Codex App Server.

## Prerequisites

- Python `>= 3.14`
- [`uv`](https://docs.astral.sh/uv/)
- Node.js `24` and `pnpm` (for building the `web/` frontend)
- `git` and `codex` CLI (for live runtime verification)

## Setup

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

To uninstall:

```bash
uv tool uninstall diacheirisi
```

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

## Commit Conventions

Commits follow [Conventional Commits](https://www.conventionalcommits.org/):

```text
<type>(<scope>): <description>
```

Common types: `feat`, `fix`, `refactor`, `perf`, `test`, `docs`, `build`, `ci`, `chore`.
Use lowercase, imperative descriptions focused on a single logical change.

## User Guide

See [docs/USER-GUIDE.md](docs/USER-GUIDE.md).
