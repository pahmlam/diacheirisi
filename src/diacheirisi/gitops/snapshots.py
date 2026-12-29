"""Intermediate Git integration snapshot builder for condition='code' DAG edges."""

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.integration import (
    DiffSummary,
    IntegratedCommitMapEntry,
    IntegrationConflictItem,
    TaskCandidateInput,
    compute_diff_summary,
)
from diacheirisi.gitops.project_repo import canonicalize_path, resolve_commit_sha
from diacheirisi.gitops.worktree import (
    WorktreeHandle,
    _validate_segment,  # pyright: ignore[reportPrivateUsage]
    allocate_branch_worktree,
    list_worktrees,
)


@dataclass(frozen=True, slots=True)
class SnapshotBuildResult:
    """Result of assembling an intermediate integration snapshot in an isolated worktree."""

    status: Literal["READY", "CONFLICT"]
    handle: WorktreeHandle
    branch_ref: str
    worktree_path: str
    base_sha: str
    snapshot_sha: str | None
    commit_mapping: tuple[IntegratedCommitMapEntry, ...]
    conflict_details: tuple[IntegrationConflictItem, ...]
    diff_summary: DiffSummary


def compute_upstream_set_hash(
    base_sha: str,
    upstream_inputs: Sequence[tuple[str, str]],
) -> str:
    """Compute canonical SHA-256 hash over base_sha and sorted (task_id, candidate_sha) pairs."""
    normalized = [
        [str(task_id), str(candidate_sha)] for task_id, candidate_sha in sorted(upstream_inputs)
    ]
    payload = json.dumps(
        {"baseSha": base_sha, "upstreams": normalized},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return f"sha256:{hashlib.sha256(payload).hexdigest()}"


async def _collect_snapshot_conflicts(
    git: GitCli,
    worktree_path: Path,
    *,
    base_sha: str,
    candidate_sha: str,
    task_id: str,
) -> tuple[IntegrationConflictItem, ...]:
    """Read unmerged paths from a conflicted snapshot worktree before aborting."""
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


async def build_integration_snapshot(
    git: GitCli,
    *,
    repo_path: Path,
    worktrees_root: Path,
    workspace_id: str,
    run_id: str,
    snapshot_seq: int | str = 1,
    base_sha: str,
    tasks: Sequence[TaskCandidateInput],
    strategy: Literal["cherry_pick", "merge_no_ff"] = "cherry_pick",
    branch_prefix: str = "diacheirisi/",
) -> SnapshotBuildResult:
    """Build an isolated integration snapshot branch from base_sha + topo-ordered upstreams."""
    safe_run = _validate_segment(run_id, label="run_id")
    safe_ws = _validate_segment(workspace_id, label="workspace_id")
    safe_seq = _validate_segment(str(snapshot_seq), label="snapshot_seq")
    canonical_repo = canonicalize_path(repo_path)
    resolved_base = await resolve_commit_sha(git, canonical_repo, base_sha)

    normalized_prefix = branch_prefix if branch_prefix.endswith("/") else f"{branch_prefix}/"
    branch_name = f"{normalized_prefix}{safe_run}/snap-{safe_seq}"
    target_branch_ref = f"refs/heads/{branch_name}"
    canonical_root = canonicalize_path(worktrees_root)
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
                    await git.run(entry_path, ("checkout", "--detach", "HEAD"))

    handle = await allocate_branch_worktree(
        git,
        repo_path=canonical_repo,
        worktrees_root=worktrees_root,
        workspace_id=safe_ws,
        branch_name=branch_name,
        owner_attempt_id=f"snapshot-{safe_run}-{safe_seq}",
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
                conflicts = await _collect_snapshot_conflicts(
                    git,
                    canonical_wt,
                    base_sha=resolved_base,
                    candidate_sha=task_cand,
                    task_id=task.task_id,
                )
                # Abort conflict only inside the ephemeral snapshot worktree.
                await git.run(canonical_wt, ("merge", "--abort"), check=False)
                return SnapshotBuildResult(
                    status="CONFLICT",
                    handle=handle,
                    branch_ref=handle.branch_ref,
                    worktree_path=handle.worktree_path,
                    base_sha=resolved_base,
                    snapshot_sha=None,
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
                conflicts = await _collect_snapshot_conflicts(
                    git,
                    canonical_wt,
                    base_sha=resolved_base,
                    candidate_sha=src_sha,
                    task_id=task.task_id,
                )
                # Abort conflict only inside the ephemeral snapshot worktree.
                await git.run(canonical_wt, ("cherry-pick", "--abort"), check=False)
                return SnapshotBuildResult(
                    status="CONFLICT",
                    handle=handle,
                    branch_ref=handle.branch_ref,
                    worktree_path=handle.worktree_path,
                    base_sha=resolved_base,
                    snapshot_sha=None,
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
    return SnapshotBuildResult(
        status="READY",
        handle=handle,
        branch_ref=handle.branch_ref,
        worktree_path=handle.worktree_path,
        base_sha=resolved_base,
        snapshot_sha=final_sha,
        commit_mapping=tuple(mapping),
        conflict_details=(),
        diff_summary=diff_summary,
    )
