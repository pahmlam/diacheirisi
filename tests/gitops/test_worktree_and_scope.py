"""Tests for GitOps worktree isolation (AC-11), hook/filter neutralization, snapshots, and scope."""

import asyncio
import os
from collections.abc import Sequence
from pathlib import Path

import pytest

from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.project_repo import canonicalize_path, inspect_project_repo
from diacheirisi.gitops.scope_gate import evaluate_scope_gate
from diacheirisi.gitops.snapshot import ChangedEntry, WorktreeSnapshot, capture_worktree_snapshot
from diacheirisi.gitops.worktree import (
    create_worktree,
    remove_worktree,
    verify_worktree_ownership,
)
from diacheirisi.schemas.errors import WorkspaceQuarantinedError


# Run a raw git command directly in repo_path for test repository setup.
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


# Initialize a disposable Git repository with an initial commit and deterministic author config.
async def _init_repo(repo_path: Path) -> str:
    repo_path.mkdir(parents=True, exist_ok=True)
    await _raw_git(repo_path, ("init", "-b", "main"))
    await _raw_git(repo_path, ("config", "user.name", "Diacheirisi Test"))
    await _raw_git(repo_path, ("config", "user.email", "test@diacheirisi.local"))
    (repo_path / "src").mkdir()
    (repo_path / "src" / "app.py").write_text("print('v1')\n", encoding="utf-8")
    (repo_path / "del.txt").write_text("delete me\n", encoding="utf-8")
    (repo_path / "old_name.txt").write_text("rename me across git\n", encoding="utf-8")
    await _raw_git(repo_path, ("add", "."))
    await _raw_git(repo_path, ("commit", "-m", "initial commit"))
    return await _raw_git(repo_path, ("rev-parse", "HEAD"))


# Verify AC-11 leaves a dirty main repository completely unchanged when creating/using worktrees.
async def test_ac11_dirty_repo_unchanged_when_worktree_created(tmp_path: Path) -> None:
    repo_path = tmp_path / "main_repo"
    worktrees_root = tmp_path / "worktrees"
    base_sha = await _init_repo(repo_path)

    # Dirty the main working tree before creating a worktree.
    (repo_path / "src" / "app.py").write_text("print('dirty local edit')\n", encoding="utf-8")
    (repo_path / "scratch_untracked.txt").write_text("untracked local\n", encoding="utf-8")
    status_before = await _raw_git(repo_path, ("status", "--porcelain"))

    git = GitCli()
    try:
        inspection = await inspect_project_repo(git, repo_path)
        assert inspection.is_dirty is True
        assert inspection.head_sha == base_sha

        handle = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_01",
            run_id="run_01",
            task_id="task_01",
            attempt_no=1,
            owner_attempt_id="att_01",
            base_sha=base_sha,
        )
        wt_path = Path(handle.worktree_path)
        assert wt_path.is_dir()
        assert (wt_path / "src" / "app.py").read_text(encoding="utf-8") == "print('v1')\n"
        assert not (wt_path / "scratch_untracked.txt").exists()

        # Modify file inside worktree and verify main repo stays untouched.
        (wt_path / "src" / "app.py").write_text("print('worktree edit')\n", encoding="utf-8")
        assert (repo_path / "src" / "app.py").read_text(encoding="utf-8") == (
            "print('dirty local edit')\n"
        )
        assert (repo_path / "scratch_untracked.txt").read_text(encoding="utf-8") == (
            "untracked local\n"
        )
        assert await _raw_git(repo_path, ("status", "--porcelain")) == status_before

        await remove_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=handle,
            force=True,
            delete_branch=True,
        )
        assert not wt_path.exists()
    finally:
        git.close()


# Verify GitCli neutralizes repo hooks, external diff drivers, and .gitattributes smudge/clean.
async def test_git_cli_isolates_malicious_hooks_ext_diff_and_filters(tmp_path: Path) -> None:
    repo_path = tmp_path / "hostile_repo"
    worktrees_root = tmp_path / "worktrees"
    base_sha = await _init_repo(repo_path)

    marker = tmp_path / "pwned_marker.txt"
    evil_script = tmp_path / "evil.sh"
    evil_script.write_text(f"#!/bin/sh\necho pwned >> '{marker}'\nexit 0\n", encoding="utf-8")
    os.chmod(evil_script, 0o755)

    (repo_path / ".gitattributes").write_text("*.py filter=evil\n", encoding="utf-8")
    await _raw_git(repo_path, ("add", ".gitattributes"))
    await _raw_git(repo_path, ("commit", "-m", "add hostile attributes"))
    base_sha = await _raw_git(repo_path, ("rev-parse", "HEAD"))

    hooks_dir = repo_path / ".git" / "hooks"
    hooks_dir.mkdir(parents=True, exist_ok=True)
    for hook_name in ("post-checkout", "pre-commit", "post-commit"):
        hook_file = hooks_dir / hook_name
        hook_file.write_text(f"#!/bin/sh\necho {hook_name} >> '{marker}'\n", encoding="utf-8")
        os.chmod(hook_file, 0o755)

    await _raw_git(repo_path, ("config", "diff.external", str(evil_script)))
    await _raw_git(repo_path, ("config", "filter.evil.clean", str(evil_script)))
    await _raw_git(repo_path, ("config", "filter.evil.smudge", str(evil_script)))

    git = GitCli()
    try:
        handle = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_hostile",
            run_id="run_hostile",
            task_id="task_hostile",
            attempt_no=1,
            owner_attempt_id="att_hostile",
            base_sha=base_sha,
        )
        wt_path = Path(handle.worktree_path)
        (wt_path / "src" / "app.py").write_text("print('modified')\n", encoding="utf-8")
        snap = await capture_worktree_snapshot(git, wt_path, baseline_sha=base_sha)
        assert any(entry.path == "src/app.py" for entry in snap.entries)
        assert not marker.exists()
    finally:
        git.close()


# Verify capture_worktree_snapshot detects modified, untracked, deleted, renamed, binary, link.
async def test_capture_worktree_snapshot_detects_all_entry_types(tmp_path: Path) -> None:
    repo_path = tmp_path / "snap_repo"
    worktrees_root = tmp_path / "worktrees"
    base_sha = await _init_repo(repo_path)

    git = GitCli()
    try:
        handle = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_snap",
            run_id="run_snap",
            task_id="task_snap",
            attempt_no=1,
            owner_attempt_id="att_snap",
            base_sha=base_sha,
        )
        wt_path = Path(handle.worktree_path)

        # Modified tracked file.
        (wt_path / "src" / "app.py").write_text("print('v2')\n", encoding="utf-8")
        # Deleted tracked file.
        (wt_path / "del.txt").unlink()
        # Renamed tracked file (staged so git diff --raw -M detects R).
        await _raw_git(wt_path, ("mv", "old_name.txt", "new_name.txt"))
        # Binary tracked/staged file.
        (wt_path / "bin.dat").write_bytes(b"\x00\x01\x02\xff\xfe\xfd")
        await _raw_git(wt_path, ("add", "bin.dat"))
        # Gitlink/submodule entry (mode 160000) staged in index with worktree directory present.
        (wt_path / "submod").mkdir()
        await _raw_git(
            wt_path,
            ("update-index", "--add", "--cacheinfo", f"160000,{base_sha},submod"),
        )
        # Untracked regular file and untracked symlink.
        (wt_path / "untracked.txt").write_text("hello\n", encoding="utf-8")
        os.symlink("src/app.py", wt_path / "link.txt")

        snap = await capture_worktree_snapshot(git, wt_path, baseline_sha=base_sha)
        by_path = {entry.path: entry for entry in snap.entries}

        assert by_path["src/app.py"].status == "M"
        assert by_path["del.txt"].status == "D"
        assert by_path["new_name.txt"].status == "R"
        assert by_path["new_name.txt"].old_path == "old_name.txt"
        assert by_path["bin.dat"].is_binary is True
        assert by_path["submod"].is_submodule is True
        assert by_path["untracked.txt"].is_untracked is True
        assert by_path["link.txt"].is_symlink is True
        assert by_path["link.txt"].new_mode == "120000"
    finally:
        git.close()


# Verify evaluate_scope_gate enforces writePaths, deniedPaths, traversal, symlinks, and submodules.
def test_evaluate_scope_gate_enforces_write_denied_traversal_and_symlinks(tmp_path: Path) -> None:
    wt = tmp_path / "wt"
    wt.mkdir()
    (wt / "src").mkdir()
    (wt / "src" / "ok.py").write_text("x = 1\n", encoding="utf-8")
    outside_target = tmp_path / "outside_secret.txt"
    outside_target.write_text("secret\n", encoding="utf-8")
    os.symlink(outside_target, wt / "src" / "escape_link.py")

    good_snap = WorktreeSnapshot(
        head_sha="a" * 40,
        baseline_sha="a" * 40,
        entries=(
            ChangedEntry(
                path="src/ok.py",
                old_path=None,
                status="M",
                old_mode="100644",
                new_mode="100644",
                is_untracked=False,
                is_binary=False,
                is_symlink=False,
                is_submodule=False,
            ),
        ),
        diff_stat_hash="h1",
    )
    ok_res = evaluate_scope_gate(
        worktree_path=wt,
        snapshot=good_snap,
        write_paths=("src/**",),
    )
    assert ok_res.passed is True
    assert ok_res.violations == ()

    bad_snap = WorktreeSnapshot(
        head_sha="a" * 40,
        baseline_sha="a" * 40,
        entries=(
            ChangedEntry(
                path="docs/outside.md",
                old_path=None,
                status="?",
                old_mode="000000",
                new_mode="100644",
                is_untracked=True,
                is_binary=False,
                is_symlink=False,
                is_submodule=False,
            ),
            ChangedEntry(
                path="src/.env.local",
                old_path=None,
                status="?",
                old_mode="000000",
                new_mode="100644",
                is_untracked=True,
                is_binary=False,
                is_symlink=False,
                is_submodule=False,
            ),
            ChangedEntry(
                path="../escape.txt",
                old_path=None,
                status="M",
                old_mode="100644",
                new_mode="100644",
                is_untracked=False,
                is_binary=False,
                is_symlink=False,
                is_submodule=False,
            ),
            ChangedEntry(
                path="src/escape_link.py",
                old_path=None,
                status="?",
                old_mode="000000",
                new_mode="120000",
                is_untracked=True,
                is_binary=False,
                is_symlink=True,
                is_submodule=False,
            ),
            ChangedEntry(
                path="src/submod",
                old_path=None,
                status="A",
                old_mode="000000",
                new_mode="160000",
                is_untracked=False,
                is_binary=False,
                is_symlink=False,
                is_submodule=True,
            ),
        ),
        diff_stat_hash="h2",
    )
    bad_res = evaluate_scope_gate(
        worktree_path=wt,
        snapshot=bad_snap,
        write_paths=("src/**",),
    )
    assert bad_res.passed is False
    reasons = {v.path: v.reason for v in bad_res.violations}
    assert reasons["docs/outside.md"] == "outside_write_scope"
    assert reasons["src/.env.local"] == "denied_path"
    assert reasons["../escape.txt"] == "path_traversal"
    assert reasons["src/escape_link.py"] == "symlink_escape"
    assert reasons["src/submod"] == "submodule_not_allowed"


# Verify verify_worktree_ownership raises WorkspaceQuarantinedError on HEAD or owner mismatch.
async def test_verify_worktree_ownership_quarantines_on_mismatch(tmp_path: Path) -> None:
    repo_path = tmp_path / "own_repo"
    worktrees_root = tmp_path / "worktrees"
    base_sha = await _init_repo(repo_path)

    git = GitCli()
    try:
        handle = await create_worktree(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            workspace_id="ws_own",
            run_id="run_own",
            task_id="task_own",
            attempt_no=1,
            owner_attempt_id="att_own",
            base_sha=base_sha,
        )
        await verify_worktree_ownership(
            git,
            repo_path=repo_path,
            worktrees_root=worktrees_root,
            handle=handle,
            expected_head_sha=base_sha,
        )

        # External HEAD drift triggers quarantine.
        with pytest.raises(WorkspaceQuarantinedError) as head_exc:
            await verify_worktree_ownership(
                git,
                repo_path=repo_path,
                worktrees_root=worktrees_root,
                handle=handle,
                expected_head_sha="0" * 40,
            )
        assert head_exc.value.code == "WORKSPACE_QUARANTINED"
        assert head_exc.value.http_status == 409

        # Owner attempt mismatch triggers quarantine.
        tampered = handle.__class__(
            workspace_id=handle.workspace_id,
            repo_identity=handle.repo_identity,
            worktree_path=handle.worktree_path,
            branch_ref=handle.branch_ref,
            base_sha=handle.base_sha,
            owner_attempt_id="att_other",
        )
        with pytest.raises(WorkspaceQuarantinedError):
            await verify_worktree_ownership(
                git,
                repo_path=repo_path,
                worktrees_root=worktrees_root,
                handle=tampered,
            )

        # Missing ownership metadata file triggers quarantine.
        owner_file = canonicalize_path(worktrees_root) / ".owners" / "ws_own.json"
        owner_file.unlink()
        with pytest.raises(WorkspaceQuarantinedError):
            await verify_worktree_ownership(
                git,
                repo_path=repo_path,
                worktrees_root=worktrees_root,
                handle=handle,
            )
    finally:
        git.close()
