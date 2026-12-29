"""Tests for Phase 2 GitOps candidate commit, AC-31 integrity, AC-14 integration, AC-15 apply."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from pathlib import Path

import pytest

from diacheirisi.gitops.cleanup import cleanup_workspace
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.integration import (
    TaskCandidateInput,
    apply_candidate_to_target,
    build_integration_candidate,
    export_candidate_patch,
)
from diacheirisi.gitops.worktree import (
    create_worktree,
    finalize_candidate_commit,
    verify_worktree_integrity,
)
from diacheirisi.schemas.errors import (
    PolicyDeniedError,
    TargetDivergedError,
    WorkspaceQuarantinedError,
)


# Run a raw git command directly inside repo_path for test setup.
async def _raw_git(repo_path: Path, args: Sequence[str]) -> str:
    proc = await asyncio.create_subprocess_exec(
        "git",
        "-C",
        str(repo_path),
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    assert proc.returncode == 0, f"git {' '.join(args)} failed: {stderr.decode()}"
    return stdout.decode("utf-8", errors="replace").strip()


# Initialize a clean test Git repository with `main` branch and initial commit.
async def _init_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    await _raw_git(repo_path, ("init", "-b", "main"))
    await _raw_git(repo_path, ("config", "user.name", "Diacheirisi Test"))
    await _raw_git(repo_path, ("config", "user.email", "test@diacheirisi.local"))
    (repo_path / "src").mkdir()
    (repo_path / "src" / "shared.py").write_text("VALUE = 1\n", encoding="utf-8")
    await _raw_git(repo_path, ("add", "."))
    await _raw_git(repo_path, ("commit", "-m", "initial commit"))
    return await _raw_git(repo_path, ("rev-parse", "HEAD"))


# Verify finalize_candidate_commit and AC-31 verify_worktree_integrity detect clean/dirty/drift.
async def test_ac31_finalize_candidate_commit_and_worktree_integrity(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    worktrees_root = tmp_path / "worktrees"
    base_sha = await _init_repo(repo_path)

    git = GitCli()
    try:
        handle = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_intg",
            run_id="run_intg",
            task_id="task_intg",
            attempt_no=1,
            owner_attempt_id="att_intg",
            base_sha=base_sha,
        )
        wt_path = Path(handle.worktree_path)

        no_change = await finalize_candidate_commit(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=handle,
            commit_message="noop",
        )
        assert no_change.committed is False
        assert no_change.head_sha == base_sha

        (wt_path / "src" / "feature.py").write_text("def run() -> int:\n    return 1\n", "utf-8")
        committed = await finalize_candidate_commit(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=handle,
            commit_message="add feature",
        )
        assert committed.committed is True
        assert committed.head_sha != base_sha
        assert committed.changed_paths == ("src/feature.py",)

        report = await verify_worktree_integrity(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=handle,
            expected_head_sha=committed.head_sha,
        )
        assert report.is_clean is True
        assert report.external_modified is False

        # External dirty edit triggers AC-31 quarantine unless allow_dirty=True.
        (wt_path / "src" / "feature.py").write_text("tampered\n", encoding="utf-8")
        with pytest.raises(WorkspaceQuarantinedError):
            await verify_worktree_integrity(
                git,
                repo_path=repo_path,
                worktrees_root=worktrees_root,
                handle=handle,
                expected_head_sha=committed.head_sha,
            )
        allowed = await verify_worktree_integrity(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=handle,
            expected_head_sha=committed.head_sha,
            allow_dirty=True,
        )
        assert allowed.is_clean is False
        assert allowed.dirty_paths == ("src/feature.py",)
    finally:
        git.close()


# Verify AC-14 build_integration_candidate handles clean topo merge, conflicts, and zero-diff.
async def test_ac14_build_integration_candidate_topo_conflict_and_zero_diff(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    worktrees_root = tmp_path / "worktrees"
    base_sha = await _init_repo(repo_path)

    git = GitCli()
    try:
        h1 = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_t1",
            run_id="run_1",
            task_id="task_1",
            attempt_no=1,
            owner_attempt_id="att_1",
            base_sha=base_sha,
        )
        (Path(h1.worktree_path) / "src" / "a.py").write_text("A = 1\n", encoding="utf-8")
        c1 = await finalize_candidate_commit(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=h1,
            commit_message="task 1",
        )

        h2 = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_t2",
            run_id="run_1",
            task_id="task_2",
            attempt_no=1,
            owner_attempt_id="att_2",
            base_sha=base_sha,
        )
        (Path(h2.worktree_path) / "src" / "b.py").write_text("B = 2\n", encoding="utf-8")
        c2 = await finalize_candidate_commit(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=h2,
            commit_message="task 2",
        )

        ready = await build_integration_candidate(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_int_ok",
            run_id="run_1",
            base_sha=base_sha,
            target_ref="main",
            tasks=(
                TaskCandidateInput(
                    task_id="task_1",
                    title="Task 1",
                    branch_ref=h1.branch_ref,
                    base_sha=base_sha,
                    candidate_sha=c1.head_sha,
                ),
                TaskCandidateInput(
                    task_id="task_2",
                    title="Task 2",
                    branch_ref=h2.branch_ref,
                    base_sha=base_sha,
                    candidate_sha=c2.head_sha,
                ),
            ),
        )
        assert ready.status == "READY"
        assert ready.candidate_sha is not None and ready.candidate_sha != base_sha
        assert [m.task_id for m in ready.commit_mapping] == ["task_1", "task_2"]
        assert ready.diff_summary.files_changed == 2

        patch = await export_candidate_patch(
            git,
            worktree_path=Path(ready.worktree_path),
            base_sha=base_sha,
            candidate_sha=ready.candidate_sha,
        )
        assert "src/a.py" in patch and "src/b.py" in patch

        # Zero-diff build produces READY with candidate_sha == base_sha and empty patch.
        zero_res = await build_integration_candidate(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_int_zero",
            run_id="run_zero",
            base_sha=base_sha,
            target_ref="main",
            tasks=(),
        )
        assert zero_res.status == "READY"
        assert zero_res.candidate_sha == base_sha
        assert zero_res.diff_summary.files_changed == 0
        assert (
            await export_candidate_patch(
                git,
                worktree_path=Path(zero_res.worktree_path),
                base_sha=base_sha,
                candidate_sha=base_sha,
            )
            == ""
        )

        # Conflicting edits on src/shared.py yield CONFLICT with file path and task_id.
        h3 = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_c1",
            run_id="run_conf",
            task_id="task_c1",
            attempt_no=1,
            owner_attempt_id="att_c1",
            base_sha=base_sha,
        )
        (Path(h3.worktree_path) / "src" / "shared.py").write_text("VALUE = 100\n", "utf-8")
        c3 = await finalize_candidate_commit(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=h3,
            commit_message="conflict 1",
        )
        h4 = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_c2",
            run_id="run_conf",
            task_id="task_c2",
            attempt_no=1,
            owner_attempt_id="att_c2",
            base_sha=base_sha,
        )
        (Path(h4.worktree_path) / "src" / "shared.py").write_text("VALUE = 200\n", "utf-8")
        c4 = await finalize_candidate_commit(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=h4,
            commit_message="conflict 2",
        )
        conf_res = await build_integration_candidate(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_int_conf",
            run_id="run_conf",
            base_sha=base_sha,
            target_ref="main",
            tasks=(
                TaskCandidateInput(
                    task_id="task_c1",
                    title="Conflict 1",
                    branch_ref=h3.branch_ref,
                    base_sha=base_sha,
                    candidate_sha=c3.head_sha,
                ),
                TaskCandidateInput(
                    task_id="task_c2",
                    title="Conflict 2",
                    branch_ref=h4.branch_ref,
                    base_sha=base_sha,
                    candidate_sha=c4.head_sha,
                ),
            ),
        )
        assert conf_res.status == "CONFLICT"
        assert conf_res.candidate_sha is None
        assert any(
            item.path == "src/shared.py" and item.task_id == "task_c2"
            for item in conf_res.conflict_details
        )
    finally:
        git.close()


# Verify AC-15 apply_candidate_to_target guards dirty/diverged/detached HEAD and clean ff-only.
async def test_ac15_apply_candidate_to_target_guards_and_ff_only(tmp_path: Path) -> None:
    repo_path = tmp_path / "repo"
    worktrees_root = tmp_path / "worktrees"
    base_sha = await _init_repo(repo_path)

    git = GitCli()
    try:
        h = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_app",
            run_id="run_app",
            task_id="task_app",
            attempt_no=1,
            owner_attempt_id="att_app",
            base_sha=base_sha,
        )
        (Path(h.worktree_path) / "src" / "applied.py").write_text("OK = True\n", "utf-8")
        cand = await finalize_candidate_commit(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=h,
            commit_message="ready to apply",
        )
        assert cand.committed is True

        # 1. Dirty target worktree -> 409 TARGET_DIVERGED.
        dirty_file = repo_path / "dirty_local.txt"
        dirty_file.write_text("dirty\n", encoding="utf-8")
        with pytest.raises(TargetDivergedError) as dirty_exc:
            await apply_candidate_to_target(
                git,
                repo_path=repo_path,
                target_ref="main",
                base_sha=base_sha,
                candidate_sha=cand.head_sha,
                expected_target_sha=base_sha,
            )
        assert dirty_exc.value.code == "TARGET_DIVERGED"
        assert dirty_exc.value.http_status == 409
        dirty_file.unlink()

        # 2. Diverged target HEAD (main moved forward) -> 409 TARGET_DIVERGED.
        (repo_path / "upstream_move.txt").write_text("moved\n", encoding="utf-8")
        await _raw_git(repo_path, ("add", "upstream_move.txt"))
        await _raw_git(repo_path, ("commit", "-m", "advance main"))
        with pytest.raises(TargetDivergedError) as div_exc:
            await apply_candidate_to_target(
                git,
                repo_path=repo_path,
                target_ref="main",
                base_sha=base_sha,
                candidate_sha=cand.head_sha,
                expected_target_sha=base_sha,
            )
        assert div_exc.value.code == "TARGET_DIVERGED"
        assert div_exc.value.http_status == 409
        await _raw_git(repo_path, ("reset", "--hard", base_sha))

        # 3. Detached HEAD -> 409 TARGET_DIVERGED.
        await _raw_git(repo_path, ("checkout", "--detach", "HEAD"))
        with pytest.raises(TargetDivergedError):
            await apply_candidate_to_target(
                git,
                repo_path=repo_path,
                target_ref="main",
                base_sha=base_sha,
                candidate_sha=cand.head_sha,
                expected_target_sha=base_sha,
            )
        await _raw_git(repo_path, ("checkout", "main"))

        # 4. Zero-diff apply succeeds cleanly as no-op.
        zero_apply = await apply_candidate_to_target(
            git,
            repo_path=repo_path,
            target_ref="main",
            base_sha=base_sha,
            candidate_sha=base_sha,
            expected_target_sha=base_sha,
        )
        assert zero_apply.was_zero_diff is True
        assert zero_apply.applied_target_sha == base_sha

        # 5. Clean ff-only apply advances main to candidate SHA.
        applied = await apply_candidate_to_target(
            git,
            repo_path=repo_path,
            target_ref="main",
            base_sha=base_sha,
            candidate_sha=cand.head_sha,
            expected_target_sha=base_sha,
        )
        assert applied.was_zero_diff is False
        assert applied.applied_target_sha == cand.head_sha
        assert await _raw_git(repo_path, ("rev-parse", "HEAD")) == cand.head_sha
    finally:
        git.close()


# Verify AC-15 cleanup_workspace previews and blocks unconfirmed dirty/unmerged deletion.
async def test_ac15_cleanup_workspace_preview_and_dirty_unmerged_protection(
    tmp_path: Path,
) -> None:
    repo_path = tmp_path / "repo"
    worktrees_root = tmp_path / "worktrees"
    base_sha = await _init_repo(repo_path)

    git = GitCli()
    try:
        # Unmerged + dirty workspace cannot be removed without confirmed_dirty_cleanup=True.
        dirty_handle = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_dirty",
            run_id="run_clean",
            task_id="task_dirty",
            attempt_no=1,
            owner_attempt_id="att_dirty",
            base_sha=base_sha,
        )
        wt_dirty = Path(dirty_handle.worktree_path)
        (wt_dirty / "src" / "new.py").write_text("x = 1\n", encoding="utf-8")
        await finalize_candidate_commit(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=dirty_handle,
            commit_message="unmerged commit",
        )
        (wt_dirty / "scratch.txt").write_text("dirty edit\n", encoding="utf-8")

        preview_res = await cleanup_workspace(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=dirty_handle,
            preview=True,
            delete_branch=True,
            target_ref="main",
        )
        assert preview_res.removed is False
        assert preview_res.preview.dirty_paths == ("scratch.txt",)
        assert preview_res.preview.unmerged_commits_count == 1
        assert preview_res.preview.requires_force_confirm is True

        with pytest.raises(PolicyDeniedError) as block_exc:
            await cleanup_workspace(
                git,
                repo_path=repo_path,
                worktrees_root=worktrees_root,
                handle=dirty_handle,
                preview=False,
                confirmed_dirty_cleanup=False,
                delete_branch=True,
                target_ref="main",
            )
        assert block_exc.value.code == "POLICY_DENIED"
        assert wt_dirty.is_dir()

        confirmed = await cleanup_workspace(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=dirty_handle,
            preview=False,
            confirmed_dirty_cleanup=True,
            delete_branch=True,
            target_ref="main",
        )
        assert confirmed.removed is True
        assert confirmed.branch_deleted is True
        assert not wt_dirty.exists()

        # Clean worktree with zero unmerged commits cleans up without force confirmation.
        clean_handle = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_ok",
            run_id="run_clean",
            task_id="task_ok",
            attempt_no=1,
            owner_attempt_id="att_ok",
            base_sha=base_sha,
        )
        clean_res = await cleanup_workspace(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=clean_handle,
            preview=False,
            confirmed_dirty_cleanup=False,
            delete_branch=True,
            target_ref="main",
        )
        assert clean_res.removed is True
        assert not Path(clean_handle.worktree_path).exists()
    finally:
        git.close()
