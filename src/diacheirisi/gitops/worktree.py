"""Managed Git worktree allocation, ownership verification, quarantine, and removal."""

import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from diacheirisi.gitops.git_cli import GitCli, GitCommandError
from diacheirisi.gitops.project_repo import (
    _parse_porcelain_v2_paths,  # pyright: ignore[reportPrivateUsage]
    canonicalize_path,
    resolve_commit_sha,
)
from diacheirisi.schemas.errors import ValidationError, WorkspaceQuarantinedError

_SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_OWNER_DIR_NAME = ".owners"


@dataclass(frozen=True, slots=True)
class WorktreeEntry:
    """Single stanza parsed from `git worktree list --porcelain`."""

    path: str
    head_sha: str | None
    branch_ref: str | None
    is_bare: bool
    is_detached: bool
    is_locked: bool
    is_prunable: bool
    prunable_reason: str | None


@dataclass(frozen=True, slots=True)
class WorktreeHandle:
    """Verified managed worktree identity and ownership metadata."""

    workspace_id: str
    repo_identity: str
    worktree_path: str
    branch_ref: str
    base_sha: str
    owner_attempt_id: str


@dataclass(frozen=True, slots=True)
class CandidateCommitResult:
    """Outcome of finalizing committed worktree changes onto a managed branch."""

    committed: bool
    head_sha: str
    base_sha: str
    changed_paths: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class WorktreeIntegrityReport:
    """Result of AC-31 idle worktree integrity and external modification checks."""

    is_clean: bool
    head_sha: str
    dirty_paths: tuple[str, ...]
    external_modified: bool
    reason: str | None


def _validate_segment(value: str, *, label: str) -> str:
    """Validate that an ID segment used in paths or branch names is traversal-safe."""
    if not value or value in {".", ".."} or _SAFE_SEGMENT_RE.match(value) is None:
        raise ValidationError(f"Unsafe {label} segment '{value}' for Git worktree/branch")
    return value


def _owner_file_path(worktrees_root: Path, workspace_id: str) -> Path:
    """Return the external ownership metadata file path outside the Git worktree."""
    safe_ws = _validate_segment(workspace_id, label="workspace_id")
    return canonicalize_path(worktrees_root) / _OWNER_DIR_NAME / f"{safe_ws}.json"


def _parse_worktree_list_porcelain(output: str) -> list[WorktreeEntry]:
    """Parse stanzas emitted by `git worktree list --porcelain`."""
    entries: list[WorktreeEntry] = []
    stanzas = [block.strip() for block in output.strip().split("\n\n") if block.strip()]
    for stanza in stanzas:
        wt_path = ""
        head_sha: str | None = None
        branch_ref: str | None = None
        is_bare = False
        is_detached = False
        is_locked = False
        is_prunable = False
        prunable_reason: str | None = None
        for line in stanza.splitlines():
            if line.startswith("worktree "):
                wt_path = str(canonicalize_path(line[len("worktree ") :]))
            elif line.startswith("HEAD "):
                head_sha = line[len("HEAD ") :].strip()
            elif line.startswith("branch "):
                branch_ref = line[len("branch ") :].strip()
            elif line == "bare":
                is_bare = True
            elif line == "detached":
                is_detached = True
            elif line == "locked" or line.startswith("locked "):
                is_locked = True
            elif line == "prunable" or line.startswith("prunable "):
                is_prunable = True
                prunable_reason = line[len("prunable ") :].strip() if " " in line else ""
        if wt_path:
            entries.append(
                WorktreeEntry(
                    path=wt_path,
                    head_sha=head_sha,
                    branch_ref=branch_ref,
                    is_bare=is_bare,
                    is_detached=is_detached,
                    is_locked=is_locked,
                    is_prunable=is_prunable,
                    prunable_reason=prunable_reason,
                )
            )
    return entries


async def list_worktrees(git: GitCli, repo_path: Path) -> list[WorktreeEntry]:
    """List all Git worktrees registered under the repository's common-dir."""
    res = await git.run(canonicalize_path(repo_path), ("worktree", "list", "--porcelain"))
    return _parse_worktree_list_porcelain(res.stdout_text)


def _write_ownership_metadata(worktrees_root: Path, handle: WorktreeHandle) -> None:
    """Persist ownership marker JSON outside the worktree with 0600 permissions."""
    owner_path = _owner_file_path(worktrees_root, handle.workspace_id)
    owner_path.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(owner_path.parent, 0o700)
    payload = {
        "workspaceId": handle.workspace_id,
        "repoIdentity": handle.repo_identity,
        "worktreePath": handle.worktree_path,
        "branchRef": handle.branch_ref,
        "baseSha": handle.base_sha,
        "ownerAttemptId": handle.owner_attempt_id,
    }
    tmp_path = owner_path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    os.chmod(tmp_path, 0o600)
    os.replace(tmp_path, owner_path)


def _read_ownership_metadata(worktrees_root: Path, workspace_id: str) -> dict[str, str]:
    """Read and validate the external ownership marker JSON for a workspace."""
    owner_path = _owner_file_path(worktrees_root, workspace_id)
    if not owner_path.is_file():
        raise WorkspaceQuarantinedError(
            f"Missing ownership metadata for workspace '{workspace_id}'",
            details={"workspaceId": workspace_id},
        )
    raw = cast("object", json.loads(owner_path.read_text(encoding="utf-8")))
    if not isinstance(raw, dict):
        raise WorkspaceQuarantinedError(
            f"Corrupted ownership metadata for workspace '{workspace_id}'",
            details={"workspaceId": workspace_id},
        )
    typed = cast("dict[object, object]", raw)
    return {str(k): str(v) for k, v in typed.items()}


async def allocate_branch_worktree(
    git: GitCli,
    *,
    repo_path: Path,
    worktrees_root: Path,
    workspace_id: str,
    branch_name: str,
    owner_attempt_id: str,
    base_sha: str,
    force_branch: bool = False,
) -> WorktreeHandle:
    """Create a managed worktree for an explicit branch_name and write ownership metadata."""
    safe_ws = _validate_segment(workspace_id, label="workspace_id")
    _validate_segment(owner_attempt_id, label="owner_attempt_id")

    canonical_repo = canonicalize_path(repo_path)
    resolved_base = await resolve_commit_sha(git, canonical_repo, base_sha)
    common_res = await git.run(canonical_repo, ("rev-parse", "--git-common-dir"))
    raw_common = Path(common_res.stdout_text.strip())
    repo_identity = str(
        canonicalize_path(raw_common if raw_common.is_absolute() else canonical_repo / raw_common)
    )
    branch_ref = f"refs/heads/{branch_name}"

    worktrees_root.mkdir(parents=True, exist_ok=True)
    os.chmod(worktrees_root, 0o700)
    canonical_root = canonicalize_path(worktrees_root)
    wt_path = canonical_root / safe_ws

    # AC-11: create linked worktree directly at fixed base_sha; main working tree stays untouched.
    branch_flag = "-B" if force_branch else "-b"
    await git.run(
        canonical_repo,
        ("worktree", "add", branch_flag, branch_name, str(wt_path), resolved_base),
    )
    canonical_wt = str(canonicalize_path(wt_path))

    entries = await list_worktrees(git, canonical_repo)
    matched = next((entry for entry in entries if entry.path == canonical_wt), None)
    if (
        matched is None
        or matched.branch_ref != branch_ref
        or matched.head_sha != resolved_base
        or matched.is_prunable
    ):
        raise WorkspaceQuarantinedError(
            f"Worktree '{canonical_wt}' failed post-creation Git verification",
            details={"workspaceId": safe_ws, "branchRef": branch_ref},
        )

    handle = WorktreeHandle(
        workspace_id=safe_ws,
        repo_identity=repo_identity,
        worktree_path=canonical_wt,
        branch_ref=branch_ref,
        base_sha=resolved_base,
        owner_attempt_id=owner_attempt_id,
    )
    _write_ownership_metadata(canonical_root, handle)
    return handle


async def create_worktree(
    git: GitCli,
    *,
    repo_path: Path,
    worktrees_root: Path,
    workspace_id: str,
    run_id: str,
    task_id: str,
    attempt_no: int,
    owner_attempt_id: str,
    base_sha: str,
    branch_prefix: str = "diacheirisi/",
) -> WorktreeHandle:
    """Create a managed worktree from fixed base_sha without altering the main repository."""
    if attempt_no < 1:
        raise ValidationError("attempt_no must be >= 1")
    safe_run = _validate_segment(run_id, label="run_id")
    safe_task = _validate_segment(task_id, label="task_id")
    normalized_prefix = branch_prefix if branch_prefix.endswith("/") else f"{branch_prefix}/"
    branch_name = f"{normalized_prefix}{safe_run}/{safe_task}-{attempt_no}"
    return await allocate_branch_worktree(
        git,
        repo_path=repo_path,
        worktrees_root=worktrees_root,
        workspace_id=workspace_id,
        branch_name=branch_name,
        owner_attempt_id=owner_attempt_id,
        base_sha=base_sha,
    )


async def verify_worktree_ownership(
    git: GitCli,
    *,
    repo_path: Path,
    worktrees_root: Path,
    handle: WorktreeHandle,
    expected_head_sha: str | None = None,
) -> None:
    """Verify worktree path, common-dir, branch, HEAD, and ownership metadata or quarantine."""
    canonical_wt = canonicalize_path(handle.worktree_path)
    if not canonical_wt.is_dir():
        raise WorkspaceQuarantinedError(
            f"Managed worktree directory missing: '{canonical_wt}'",
            details={"workspaceId": handle.workspace_id},
        )

    meta = _read_ownership_metadata(worktrees_root, handle.workspace_id)
    if (
        meta.get("workspaceId") != handle.workspace_id
        or meta.get("ownerAttemptId") != handle.owner_attempt_id
        or meta.get("repoIdentity") != handle.repo_identity
        or meta.get("worktreePath") != str(canonical_wt)
        or meta.get("branchRef") != handle.branch_ref
    ):
        raise WorkspaceQuarantinedError(
            f"Ownership metadata mismatch for workspace '{handle.workspace_id}'",
            details={"workspaceId": handle.workspace_id},
        )

    try:
        common_res = await git.run(canonical_wt, ("rev-parse", "--git-common-dir"))
        head_sha = await resolve_commit_sha(git, canonical_wt, "HEAD")
    except (GitCommandError, ValidationError) as exc:
        raise WorkspaceQuarantinedError(
            f"Worktree '{canonical_wt}' Git inspection failed",
            details={"workspaceId": handle.workspace_id},
        ) from exc

    raw_common = Path(common_res.stdout_text.strip())
    wt_common = str(
        canonicalize_path(raw_common if raw_common.is_absolute() else canonical_wt / raw_common)
    )
    if wt_common != handle.repo_identity:
        raise WorkspaceQuarantinedError(
            f"Worktree common-dir mismatch for '{handle.workspace_id}'",
            details={"expected": handle.repo_identity, "actual": wt_common},
        )

    entries = await list_worktrees(git, repo_path)
    matched = next((entry for entry in entries if entry.path == str(canonical_wt)), None)
    if matched is None or matched.is_prunable or matched.branch_ref != handle.branch_ref:
        raise WorkspaceQuarantinedError(
            f"Worktree '{canonical_wt}' is missing or detached from '{handle.branch_ref}'",
            details={"workspaceId": handle.workspace_id},
        )

    if expected_head_sha is not None and head_sha != expected_head_sha:
        raise WorkspaceQuarantinedError(
            "Worktree HEAD changed unexpectedly outside Diacheirisi",
            details={"expectedHead": expected_head_sha, "actualHead": head_sha},
        )


async def remove_worktree(
    git: GitCli,
    *,
    repo_path: Path,
    worktrees_root: Path,
    handle: WorktreeHandle,
    force: bool = False,
    delete_branch: bool = False,
) -> None:
    """Safely remove a verified managed worktree and optionally delete its branch."""
    await verify_worktree_ownership(
        git, repo_path=repo_path, worktrees_root=worktrees_root, handle=handle
    )
    canonical_repo = canonicalize_path(repo_path)
    args: list[str] = ["worktree", "remove"]
    if force:
        args.append("--force")
    args.append(handle.worktree_path)
    await git.run(canonical_repo, args)

    owner_path = _owner_file_path(worktrees_root, handle.workspace_id)
    owner_path.unlink(missing_ok=True)

    # P0 D-8: `git worktree remove` leaves the branch intact; delete explicitly when requested.
    if delete_branch and handle.branch_ref.startswith("refs/heads/"):
        short_branch = handle.branch_ref[len("refs/heads/") :]
        await git.run(canonical_repo, ("branch", "-D", short_branch))


async def finalize_candidate_commit(
    git: GitCli,
    *,
    repo_path: Path,
    worktrees_root: Path,
    handle: WorktreeHandle,
    commit_message: str,
    expected_head_sha: str | None = None,
) -> CandidateCommitResult:
    """Commit verified worktree changes onto the managed branch after scope_gate passes."""
    await verify_worktree_ownership(
        git,
        repo_path=repo_path,
        worktrees_root=worktrees_root,
        handle=handle,
        expected_head_sha=expected_head_sha,
    )
    canonical_wt = canonicalize_path(handle.worktree_path)
    resolved_base = await resolve_commit_sha(git, canonical_wt, handle.base_sha)
    status_res = await git.run(
        canonical_wt,
        ("status", "--porcelain=v2", "-z", "--untracked-files=all"),
    )
    dirty_paths = _parse_porcelain_v2_paths(status_res.stdout)
    if not dirty_paths:
        head_sha = await resolve_commit_sha(git, canonical_wt, "HEAD")
        return CandidateCommitResult(
            committed=False,
            head_sha=head_sha,
            base_sha=resolved_base,
            changed_paths=(),
        )

    await git.run(canonical_wt, ("add", "-A"))
    await git.run(
        canonical_wt,
        (
            "-c",
            "user.name=Diacheirisi",
            "-c",
            "user.email=diacheirisi@local",
            "commit",
            "--no-verify",
            "-m",
            commit_message,
        ),
    )
    new_head = await resolve_commit_sha(git, canonical_wt, "HEAD")
    return CandidateCommitResult(
        committed=True,
        head_sha=new_head,
        base_sha=resolved_base,
        changed_paths=dirty_paths,
    )


async def verify_worktree_integrity(
    git: GitCli,
    *,
    repo_path: Path,
    worktrees_root: Path,
    handle: WorktreeHandle,
    expected_head_sha: str,
    allow_dirty: bool = False,
) -> WorktreeIntegrityReport:
    """Verify AC-31 ownership, expected HEAD SHA, and idle clean state or quarantine."""
    await verify_worktree_ownership(
        git,
        repo_path=repo_path,
        worktrees_root=worktrees_root,
        handle=handle,
        expected_head_sha=expected_head_sha,
    )
    canonical_wt = canonicalize_path(handle.worktree_path)
    status_res = await git.run(
        canonical_wt,
        ("status", "--porcelain=v2", "-z", "--untracked-files=all"),
    )
    dirty_paths = _parse_porcelain_v2_paths(status_res.stdout)
    if dirty_paths and not allow_dirty:
        raise WorkspaceQuarantinedError(
            "Idle worktree contains unexpected external modifications",
            details={
                "workspaceId": handle.workspace_id,
                "dirtyPaths": list(dirty_paths),
            },
        )
    return WorktreeIntegrityReport(
        is_clean=len(dirty_paths) == 0,
        head_sha=expected_head_sha,
        dirty_paths=dirty_paths,
        external_modified=False,
        reason=None,
    )
