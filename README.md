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
