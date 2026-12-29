"""Git integration branch builder, diff summary, patch export, and guarded apply."""

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from diacheirisi.gitops.git_cli import GitCli, GitCommandError
from diacheirisi.gitops.project_repo import (
    _parse_porcelain_v2_paths,  # pyright: ignore[reportPrivateUsage]
    canonicalize_path,
    resolve_commit_sha,
)
from diacheirisi.gitops.worktree import (
    WorktreeHandle,
    _validate_segment,  # pyright: ignore[reportPrivateUsage]
    allocate_branch_worktree,
    list_worktrees,
)
from diacheirisi.schemas.errors import TargetDivergedError


@dataclass(frozen=True, slots=True)
class TaskCandidateInput:
    """Committed task branch metadata passed in topological order for integration."""

    task_id: str
    title: str
    branch_ref: str
    base_sha: str
    candidate_sha: str


@dataclass(frozen=True, slots=True)
class IntegratedCommitMapEntry:
    """Mapping from source task commit SHA to integrated commit SHA."""

    task_id: str
    source_sha: str
    integrated_sha: str
    title: str


@dataclass(frozen=True, slots=True)
class IntegrationConflictItem:
    """Structured conflict descriptor emitted on INTEGRATION_CONFLICT."""

    path: str
    base_sha: str
    candidate_sha: str
    task_id: str


@dataclass(frozen=True, slots=True)
class DiffSummary:
    """Aggregate numstat diff summary between base_sha and candidate_sha."""

    files_changed: int
    insertions: int
    deletions: int
    binary_count: int


@dataclass(frozen=True, slots=True)
class IntegrationBuildResult:
    """Result of building an integration candidate branch in an ephemeral worktree."""

    status: Literal["READY", "CONFLICT"]
    handle: WorktreeHandle
    branch_ref: str
    worktree_path: str
    base_sha: str
    candidate_sha: str | None
    target_ref: str
    target_head_sha_at_build: str
    commit_mapping: tuple[IntegratedCommitMapEntry, ...]
    conflict_details: tuple[IntegrationConflictItem, ...]
    diff_summary: DiffSummary


@dataclass(frozen=True, slots=True)
class TargetApplyResult:
    """Outcome of explicit fast-forward apply onto the local target branch."""

    applied_target_sha: str
    was_zero_diff: bool


def _parse_numstat_summary(raw: bytes) -> DiffSummary:
    """Parse NUL-delimited `git diff --numstat -z` output into DiffSummary counts."""
    if not raw:
        return DiffSummary(files_changed=0, insertions=0, deletions=0, binary_count=0)
    tokens = raw.split(b"\x00")
    idx = 0
    files = 0
    insertions = 0
    deletions = 0
    binary_count = 0
    while idx < len(tokens):
        tok = tokens[idx]
        idx += 1
        if not tok:
            continue
        text = tok.decode("utf-8", errors="replace")
        parts = text.split("\t", 2)
        if len(parts) != 3:
            continue
        added, deleted, path_part = parts
        if path_part == "" and idx + 1 < len(tokens):
            idx += 2
        files += 1
        if added == "-" and deleted == "-":
            binary_count += 1
        else:
            if added.isdigit():
                insertions += int(added)
            if deleted.isdigit():
                deletions += int(deleted)
    return DiffSummary(
        files_changed=files,
        insertions=insertions,
        deletions=deletions,
        binary_count=binary_count,
    )


async def compute_diff_summary(
    git: GitCli,
    repo_path: Path,
    base_sha: str,
    candidate_sha: str,
) -> DiffSummary:
    """Compute numstat diff counts between base_sha and candidate_sha."""
    canonical = canonicalize_path(repo_path)
    resolved_base = await resolve_commit_sha(git, canonical, base_sha)
    resolved_cand = await resolve_commit_sha(git, canonical, candidate_sha)
    if resolved_base == resolved_cand:
        return DiffSummary(files_changed=0, insertions=0, deletions=0, binary_count=0)
    res = await git.run(canonical, ("diff", "--numstat", "-z", f"{resolved_base}..{resolved_cand}"))
    return _parse_numstat_summary(res.stdout)


async def _collect_unmerged_conflicts(
    git: GitCli,
    worktree_path: Path,
    *,
    base_sha: str,
    candidate_sha: str,
    task_id: str,
) -> tuple[IntegrationConflictItem, ...]:
    """Read unmerged paths from a conflicted integration worktree before aborting."""
    diff_res = await git.run(
        worktree_path,
        ("diff", "--name-only", "--diff-filter=U"),
        check=False,
    )
    paths = [line.strip() for line in diff_res.stdout_text.splitlines() if line.strip()]
    if not paths:
        return (
            IntegrationConflictItem(
                path="",
                base_sha=base_sha,
                candidate_sha=candidate_sha,
                task_id=task_id,
            ),
        )
    return tuple(
        IntegrationConflictItem(
            path=path,
            base_sha=base_sha,
            candidate_sha=candidate_sha,
            task_id=task_id,
        )
        for path in paths
    )


async def build_integration_candidate(
    git: GitCli,
    *,
    repo_path: Path,
    worktrees_root: Path,
    workspace_id: str,
    run_id: str,
    base_sha: str,
    target_ref: str,
    tasks: Sequence[TaskCandidateInput],
    strategy: Literal["cherry_pick", "merge_no_ff"] = "cherry_pick",
    branch_prefix: str = "diacheirisi/",
) -> IntegrationBuildResult:
    """Assemble an integration candidate branch in topological order in a clean worktree."""
    safe_run = _validate_segment(run_id, label="run_id")
    canonical_repo = canonicalize_path(repo_path)
    resolved_base = await resolve_commit_sha(git, canonical_repo, base_sha)
    target_head_sha = await resolve_commit_sha(git, canonical_repo, target_ref)

    normalized_prefix = branch_prefix if branch_prefix.endswith("/") else f"{branch_prefix}/"
    branch_name = f"{normalized_prefix}{safe_run}/integration"
    canonical_root = canonicalize_path(worktrees_root)
    safe_ws = _validate_segment(workspace_id, label="workspace_id")
    target_branch_ref = f"refs/heads/{branch_name}"
    if canonical_root.exists():
        for entry in await list_worktrees(git, canonical_repo):
            if entry.branch_ref != target_branch_ref:
                continue
            entry_path = Path(entry.path)
            if entry_path != canonical_repo and entry_path.is_relative_to(canonical_root):
                if entry.is_prunable or not entry_path.is_dir():
                    await git.run(canonical_repo, ("worktree", "prune"))
                elif entry_path == canonical_root / safe_ws:
                    await git.run(
                        canonical_repo,
                        ("worktree", "remove", "--force", entry.path),
                    )
                else:
                    # Detach older integration worktrees holding this branch so `-B`
                    # can recreate `refs/heads/{branch_name}` cleanly on rebuild.
                    await git.run(entry_path, ("checkout", "--detach", "HEAD"))

    handle = await allocate_branch_worktree(
        git,
        repo_path=canonical_repo,
        worktrees_root=worktrees_root,
        workspace_id=workspace_id,
        branch_name=branch_name,
        owner_attempt_id=f"integration-{safe_run}",
        base_sha=resolved_base,
        force_branch=True,
    )
    canonical_wt = canonicalize_path(handle.worktree_path)

    mapping: list[IntegratedCommitMapEntry] = []
    for task in tasks:
        task_base = await resolve_commit_sha(git, canonical_repo, task.base_sha)
        task_cand = await resolve_commit_sha(git, canonical_repo, task.candidate_sha)
        if task_base == task_cand:
            continue

        if strategy == "merge_no_ff":
            merge_res = await git.run(
                canonical_wt,
                (
                    "-c",
                    "user.name=Diacheirisi",
                    "-c",
                    "user.email=diacheirisi@local",
                    "merge",
                    "--no-ff",
                    "--no-edit",
                    task_cand,
                ),
                check=False,
            )
            if merge_res.returncode != 0:
                conflicts = await _collect_unmerged_conflicts(
                    git,
                    canonical_wt,
                    base_sha=resolved_base,
                    candidate_sha=task_cand,
                    task_id=task.task_id,
                )
                await git.run(canonical_wt, ("merge", "--abort"), check=False)
                return IntegrationBuildResult(
                    status="CONFLICT",
                    handle=handle,
                    branch_ref=handle.branch_ref,
                    worktree_path=handle.worktree_path,
                    base_sha=resolved_base,
                    candidate_sha=None,
                    target_ref=target_ref,
                    target_head_sha_at_build=target_head_sha,
                    commit_mapping=tuple(mapping),
                    conflict_details=conflicts,
                    diff_summary=DiffSummary(0, 0, 0, 0),
                )
            integrated_sha = await resolve_commit_sha(git, canonical_wt, "HEAD")
            mapping.append(
                IntegratedCommitMapEntry(
                    task_id=task.task_id,
                    source_sha=task_cand,
                    integrated_sha=integrated_sha,
                    title=task.title,
                )
            )
            continue

        rev_res = await git.run(
            canonical_wt,
            ("rev-list", "--reverse", f"{task_base}..{task_cand}"),
        )
        commit_shas = [line.strip() for line in rev_res.stdout_text.splitlines() if line.strip()]
        for src_sha in commit_shas:
            cp_res = await git.run(
                canonical_wt,
                (
                    "-c",
                    "user.name=Diacheirisi",
                    "-c",
                    "user.email=diacheirisi@local",
                    "cherry-pick",
                    src_sha,
                ),
                check=False,
            )
            if cp_res.returncode != 0:
                conflicts = await _collect_unmerged_conflicts(
                    git,
                    canonical_wt,
                    base_sha=resolved_base,
                    candidate_sha=src_sha,
                    task_id=task.task_id,
                )
                await git.run(canonical_wt, ("cherry-pick", "--abort"), check=False)
                return IntegrationBuildResult(
                    status="CONFLICT",
                    handle=handle,
                    branch_ref=handle.branch_ref,
                    worktree_path=handle.worktree_path,
                    base_sha=resolved_base,
                    candidate_sha=None,
                    target_ref=target_ref,
                    target_head_sha_at_build=target_head_sha,
                    commit_mapping=tuple(mapping),
                    conflict_details=conflicts,
                    diff_summary=DiffSummary(0, 0, 0, 0),
                )
            integrated_sha = await resolve_commit_sha(git, canonical_wt, "HEAD")
            mapping.append(
                IntegratedCommitMapEntry(
                    task_id=task.task_id,
                    source_sha=src_sha,
                    integrated_sha=integrated_sha,
                    title=task.title,
                )
            )

    final_sha = await resolve_commit_sha(git, canonical_wt, "HEAD")
    diff_summary = await compute_diff_summary(git, canonical_wt, resolved_base, final_sha)
    return IntegrationBuildResult(
        status="READY",
        handle=handle,
        branch_ref=handle.branch_ref,
        worktree_path=handle.worktree_path,
        base_sha=resolved_base,
        candidate_sha=final_sha,
        target_ref=target_ref,
        target_head_sha_at_build=target_head_sha,
        commit_mapping=tuple(mapping),
        conflict_details=(),
        diff_summary=diff_summary,
    )


async def export_candidate_patch(
    git: GitCli,
    *,
    worktree_path: Path,
    base_sha: str,
    candidate_sha: str,
) -> str:
    """Generate a unified binary-safe patch from base_sha..candidate_sha."""
    canonical_wt = canonicalize_path(worktree_path)
    resolved_base = await resolve_commit_sha(git, canonical_wt, base_sha)
    resolved_cand = await resolve_commit_sha(git, canonical_wt, candidate_sha)
    if resolved_base == resolved_cand:
        return ""
    res = await git.run(
        canonical_wt,
        ("diff", "--binary", f"{resolved_base}..{resolved_cand}"),
    )
    return res.stdout_text


async def apply_candidate_to_target(
    git: GitCli,
    *,
    repo_path: Path,
    target_ref: str,
    base_sha: str,
    candidate_sha: str,
    expected_target_sha: str,
) -> TargetApplyResult:
    """Fast-forward local target_ref to candidate_sha after clean-HEAD and branch guards."""
    canonical_repo = canonicalize_path(repo_path)
    expected_branch = (
        target_ref[len("refs/heads/") :] if target_ref.startswith("refs/heads/") else target_ref
    )
    head_ref_res = await git.run(canonical_repo, ("rev-parse", "--abbrev-ref", "HEAD"))
    actual_branch = head_ref_res.stdout_text.strip()
    if actual_branch == "HEAD" or (expected_branch != "HEAD" and actual_branch != expected_branch):
        raise TargetDivergedError(
            f"Target repository is on '{actual_branch}', expected '{expected_branch}'",
            details={"expectedBranch": expected_branch, "actualBranch": actual_branch},
        )

    expected_resolved = await resolve_commit_sha(git, canonical_repo, expected_target_sha)
    actual_head = await resolve_commit_sha(git, canonical_repo, "HEAD")
    if actual_head != expected_resolved:
        raise TargetDivergedError(
            "Target branch HEAD moved; rebuild candidate before applying",
            details={"expectedTargetSha": expected_resolved, "actualTargetSha": actual_head},
        )

    status_res = await git.run(
        canonical_repo,
        ("status", "--porcelain=v2", "-z", "--untracked-files=all"),
    )
    dirty_paths = _parse_porcelain_v2_paths(status_res.stdout)
    if dirty_paths:
        raise TargetDivergedError(
            "Target repository has uncommitted changes",
            details={"dirtyPaths": list(dirty_paths)},
        )

    resolved_base = await resolve_commit_sha(git, canonical_repo, base_sha)
    resolved_cand = await resolve_commit_sha(git, canonical_repo, candidate_sha)
    if resolved_base != actual_head:
        raise TargetDivergedError(
            "Target branch HEAD differs from candidate base SHA; rebuild candidate before applying",
            details={"baseSha": resolved_base, "actualTargetSha": actual_head},
        )

    if resolved_cand == resolved_base:
        return TargetApplyResult(applied_target_sha=actual_head, was_zero_diff=True)

    try:
        await git.run(canonical_repo, ("merge", "--ff-only", resolved_cand))
    except GitCommandError as exc:
        raise TargetDivergedError(
            f"Fast-forward apply to '{expected_branch}' failed: {exc.message}",
            details={"candidateSha": resolved_cand, "targetSha": actual_head},
        ) from exc

    applied_sha = await resolve_commit_sha(git, canonical_repo, "HEAD")
    return TargetApplyResult(applied_target_sha=applied_sha, was_zero_diff=False)
