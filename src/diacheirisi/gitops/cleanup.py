"""Ownership-verified workspace cleanup preview and dirty/unmerged protection (AC-15)."""

from dataclasses import dataclass
from pathlib import Path

from diacheirisi.gitops.git_cli import GitCli, GitCommandError
from diacheirisi.gitops.project_repo import (
    _parse_porcelain_v2_paths,  # pyright: ignore[reportPrivateUsage]
    canonicalize_path,
    resolve_commit_sha,
)
from diacheirisi.gitops.worktree import (
    WorktreeHandle,
    remove_worktree,
    verify_worktree_ownership,
)
from diacheirisi.schemas.enums import WorkspaceState
from diacheirisi.schemas.errors import PolicyDeniedError, ValidationError


@dataclass(frozen=True, slots=True)
class CleanupPreview:
    """Dry-run inspection summary before removing a managed Git worktree."""

    workspace_id: str
    dirty_paths: tuple[str, ...]
    unmerged_commits_count: int
    would_remove_branch: bool
    requires_force_confirm: bool
    blocked_reason: str | None


@dataclass(frozen=True, slots=True)
class CleanupResult:
    """Outcome of previewing or executing managed workspace cleanup."""

    preview: CleanupPreview
    removed: bool
    branch_deleted: bool


async def _count_commits_ahead(
    git: GitCli,
    worktree_path: Path,
    base_or_target_ref: str,
) -> int:
    """Count commits reachable from worktree HEAD that are not in base_or_target_ref."""
    res = await git.run(
        worktree_path,
        ("rev-list", "--count", f"{base_or_target_ref}..HEAD"),
        check=False,
    )
    if res.returncode != 0:
        return 0
    raw = res.stdout_text.strip()
    return int(raw) if raw.isdigit() else 0


async def preview_workspace_cleanup(
    git: GitCli,
    *,
    repo_path: Path,
    worktrees_root: Path,
    handle: WorktreeHandle,
    delete_branch: bool = False,
    target_ref: str = "HEAD",
    workspace_state: WorkspaceState | None = None,
) -> CleanupPreview:
    """Verify ownership and inspect dirty/unmerged worktree state without mutating Git."""
    await verify_worktree_ownership(
        git,
        repo_path=repo_path,
        worktrees_root=worktrees_root,
        handle=handle,
    )
    canonical_repo = canonicalize_path(repo_path)
    canonical_wt = canonicalize_path(handle.worktree_path)
    status_res = await git.run(
        canonical_wt,
        ("status", "--porcelain=v2", "-z", "--untracked-files=all"),
    )
    dirty_paths = _parse_porcelain_v2_paths(status_res.stdout)

    compare_ref = handle.base_sha
    try:
        if target_ref == "HEAD":
            head_res = await git.run(canonical_repo, ("rev-parse", "--abbrev-ref", "HEAD"))
            if head_res.stdout_text.strip() != "HEAD":
                compare_ref = await resolve_commit_sha(git, canonical_repo, target_ref)
        else:
            compare_ref = await resolve_commit_sha(git, canonical_repo, target_ref)
    except GitCommandError, ValidationError:
        compare_ref = handle.base_sha

    unmerged_count = await _count_commits_ahead(git, canonical_wt, compare_ref)
    if (
        workspace_state is WorkspaceState.CANDIDATE
        and unmerged_count == 0
        and compare_ref == handle.base_sha
    ):
        # Spec §4.2.6: unintegrated CANDIDATE commits ahead of base_sha require confirmation.
        unmerged_count = await _count_commits_ahead(git, canonical_wt, handle.base_sha)

    requires_force = len(dirty_paths) > 0 or unmerged_count > 0
    blocked_reason = (
        "Workspace has dirty files or unmerged commits requiring explicit confirmation"
        if requires_force
        else None
    )
    return CleanupPreview(
        workspace_id=handle.workspace_id,
        dirty_paths=dirty_paths,
        unmerged_commits_count=unmerged_count,
        would_remove_branch=delete_branch,
        requires_force_confirm=requires_force,
        blocked_reason=blocked_reason,
    )


async def cleanup_workspace(
    git: GitCli,
    *,
    repo_path: Path,
    worktrees_root: Path,
    handle: WorktreeHandle,
    preview: bool = True,
    confirmed_dirty_cleanup: bool = False,
    delete_branch: bool = False,
    target_ref: str = "HEAD",
    workspace_state: WorkspaceState | None = None,
) -> CleanupResult:
    """Preview or execute ownership-verified cleanup, blocking unconfirmed dirty/unmerged."""
    plan = await preview_workspace_cleanup(
        git,
        repo_path=repo_path,
        worktrees_root=worktrees_root,
        handle=handle,
        delete_branch=delete_branch,
        target_ref=target_ref,
        workspace_state=workspace_state,
    )
    if preview:
        return CleanupResult(preview=plan, removed=False, branch_deleted=False)

    if plan.requires_force_confirm and not confirmed_dirty_cleanup:
        raise PolicyDeniedError(
            plan.blocked_reason
            or "Dirty or unmerged workspace cleanup requires explicit confirmation",
            details={
                "workspaceId": handle.workspace_id,
                "dirtyPaths": list(plan.dirty_paths),
                "unmergedCommitsCount": plan.unmerged_commits_count,
            },
        )

    await remove_worktree(
        git,
        repo_path=repo_path,
        worktrees_root=worktrees_root,
        handle=handle,
        force=confirmed_dirty_cleanup,
        delete_branch=delete_branch,
    )
    return CleanupResult(preview=plan, removed=True, branch_deleted=delete_branch)
