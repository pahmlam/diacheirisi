"""Manual on-demand live smoke test against real Codex App Server (`codex 0.180.0`)."""

from __future__ import annotations

import asyncio
import os
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import pytest

from diacheirisi.codex_adapter.protocol import ThreadSpec, TurnInput
from diacheirisi.codex_adapter.stdio_adapter import StdioCodexAdapter
from diacheirisi.core.usage import (
    TokenUsageSnapshot,
    apply_usage_snapshot,
    create_turn_usage_state,
    mark_turn_finalized,
)
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.scope_gate import evaluate_scope_gate
from diacheirisi.gitops.snapshot import capture_worktree_snapshot
from diacheirisi.gitops.worktree import create_worktree, remove_worktree
from diacheirisi.schemas.enums import CapabilityState, UsageStatus


# Create a tiny disposable Git repository with two files and a clean initial commit.
def _init_disposable_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi Live Smoke"),
        ("config", "user.email", "smoke@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "README.md").write_text("# Fixture Repo\n", encoding="utf-8")
    (repo_path / "src").mkdir()
    (repo_path / "src" / "hello.py").write_text(
        "def greet() -> str:\n    return 'hi'\n", encoding="utf-8"
    )
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "initial fixture"],
        check=True,
        capture_output=True,
    )
    res = subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    )
    return res.stdout.strip()


# Extract an integer token count from a JSON object, defaulting to 0 when absent.
def _int_field(mapping: dict[str, object], key: str) -> int:
    val = mapping.get(key)
    return val if isinstance(val, int) and not isinstance(val, bool) else 0


# Verify AC-02, AC-11, and AC-46 end-to-end against real `codex app-server` on a tiny fixture.
@pytest.mark.live_smoke
async def test_live_smoke_real_codex_single_low_quota_turn(tmp_path: Path) -> None:
    codex_bin = os.environ.get("DIACHEIRISI_CODEX_BIN", "/home/pahmlam/.local/bin/codex")
    repo_path = tmp_path / "live_fixture_repo"
    worktrees_root = tmp_path / "worktrees"
    base_sha = _init_disposable_repo(repo_path)

    # Dirty main repo slightly to prove AC-11 leaves original working tree untouched.
    (repo_path / "README.md").write_text("# Fixture Repo (dirty)\n", encoding="utf-8")
    status_before = subprocess.run(
        ["git", "-C", str(repo_path), "status", "--porcelain"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout

    git = GitCli()
    adapter = StdioCodexAdapter(binary=codex_bin, request_timeout_seconds=30.0)
    wt_handle = None
    try:
        wt_handle = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_live",
            run_id="run_live",
            task_id="task_live",
            attempt_no=1,
            owner_attempt_id="att_live",
            base_sha=base_sha,
        )

        # AC-02: Real ChatGPT-authenticated session connects without API key fallback.
        caps = await adapter.connect()
        assert caps.entries["protocol.schemaMatch"].state is CapabilityState.SUPPORTED
        account = await adapter.account_info()
        assert account.authenticated is True

        thread_ref = await adapter.start_thread(
            ThreadSpec(
                cwd=wt_handle.worktree_path,
                sandbox="read-only",
                approval_policy="on-request",
                approvals_reviewer="user",
            )
        )
        turn_ref = await adapter.start_turn(
            thread_ref,
            TurnInput(
                text="Reply with the single word OK and do not edit any files.",
                effort="low",
                approvals_reviewer="user",
            ),
        )

        usage_state = create_turn_usage_state(
            record_id="u_live",
            account_namespace=account.account_scope or "acct_live",
            thread_id=thread_ref.thread_id,
            turn_id=turn_ref.turn_id,
            counter_epoch=0,
            baseline_total=TokenUsageSnapshot.zero(),
        )
        sample_seq = 0

        async def _consume_until_completed() -> None:
            nonlocal usage_state, sample_seq
            async for event in adapter.events():
                if (
                    event.method == "thread/tokenUsage/updated"
                    and event.turn_id == turn_ref.turn_id
                ):
                    params_obj = event.payload.get("params")
                    if isinstance(params_obj, dict):
                        params = cast("dict[str, object]", params_obj)
                        tu_obj = params.get("tokenUsage")
                        if isinstance(tu_obj, dict):
                            tu = cast("dict[str, object]", tu_obj)
                            total_obj = tu.get("total")
                            if isinstance(total_obj, dict):
                                total = cast("dict[str, object]", total_obj)
                                sample_seq += 1
                                raw_total = total.get("totalTokens")
                                snap = TokenUsageSnapshot(
                                    input_tokens=_int_field(total, "inputTokens"),
                                    cached_input_tokens=_int_field(total, "cachedInputTokens"),
                                    cache_write_input_tokens=_int_field(
                                        total, "cacheWriteInputTokens"
                                    ),
                                    output_tokens=_int_field(total, "outputTokens"),
                                    reasoning_output_tokens=_int_field(
                                        total, "reasoningOutputTokens"
                                    ),
                                    runtime_reported_total_tokens=(
                                        raw_total
                                        if isinstance(raw_total, int)
                                        and not isinstance(raw_total, bool)
                                        else None
                                    ),
                                )
                                res = apply_usage_snapshot(
                                    usage_state,
                                    sample_id=f"live_smp_{sample_seq}",
                                    observed_at_ms=int(datetime.now(UTC).timestamp() * 1000),
                                    total_snapshot=snap,
                                    snapshot_turn_id=turn_ref.turn_id,
                                )
                                usage_state = res.state
                if event.method == "turn/completed" and event.turn_id == turn_ref.turn_id:
                    break

        await asyncio.wait_for(_consume_until_completed(), timeout=45.0)
        final_usage = mark_turn_finalized(usage_state)
        assert final_usage.status is UsageStatus.FINAL
        assert final_usage.latest_total is not None
        assert final_usage.latest_total.input_tokens > 0

        snap = await capture_worktree_snapshot(
            git, Path(wt_handle.worktree_path), baseline_sha=base_sha
        )
        gate_res = evaluate_scope_gate(
            worktree_path=Path(wt_handle.worktree_path),
            snapshot=snap,
            write_paths=("src/**",),
        )
        assert gate_res.passed is True

        # AC-11: Dirty original repo remains untouched.
        status_after = subprocess.run(
            ["git", "-C", str(repo_path), "status", "--porcelain"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout
        assert status_after == status_before
    finally:
        await adapter.disconnect()
        if wt_handle is not None:
            await remove_worktree(
                git,
                repo_path=repo_path,
                worktrees_root=worktrees_root,
                handle=wt_handle,
                force=True,
                delete_branch=True,
            )
        git.close()
