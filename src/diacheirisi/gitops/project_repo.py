"""Project repository canonicalization, common-dir identity, and baseline inspection."""

import os
from dataclasses import dataclass
from pathlib import Path

from diacheirisi.gitops.git_cli import GitCli, GitCommandError
from diacheirisi.schemas.errors import ValidationError


@dataclass(frozen=True, slots=True)
class RepoInspection:
    """Canonical Git repository inspection summary (FR-PRJ-01)."""

    canonical_root: str
    repo_identity: str
    head_sha: str
    head_ref: str
    is_dirty: bool
    dirty_paths: tuple[str, ...]


def canonicalize_path(path: Path | str) -> Path:
    """Resolve symlinks and relative segments into a canonical absolute Path."""
    return Path(os.path.realpath(path))


def _parse_porcelain_v2_paths(raw: bytes) -> tuple[str, ...]:
    """Extract dirty/untracked paths from NUL-delimited `git status --porcelain=v2 -z`."""
    if not raw:
        return ()
    tokens = raw.split(b"\x00")
    paths: list[str] = []
    idx = 0
    while idx < len(tokens):
        entry = tokens[idx]
        idx += 1
        if not entry:
            continue
        text = entry.decode("utf-8", errors="replace")
        if text.startswith("1 ") or text.startswith("u "):
            # Ordinary changed or unmerged entry: fixed fields then path after 8th or 10th space.
            parts = text.split(" ", 8 if text.startswith("1 ") else 10)
            if parts:
                paths.append(parts[-1])
        elif text.startswith("2 "):
            # Rename/copy entry: path follows fixed fields, then extra NUL token for origPath.
            parts = text.split(" ", 9)
            if parts:
                paths.append(parts[-1])
            if idx < len(tokens):
                idx += 1
        elif text.startswith("? ") or text.startswith("! "):
            paths.append(text[2:])
    return tuple(paths)


async def resolve_commit_sha(git: GitCli, repo_path: Path, ref: str = "HEAD") -> str:
    """Resolve a Git ref or SHA to a verified full commit SHA."""
    canonical = canonicalize_path(repo_path)
    try:
        res = await git.run(canonical, ("rev-parse", "--verify", f"{ref}^{{commit}}"))
    except GitCommandError as exc:
        raise ValidationError(
            f"Cannot resolve commit ref '{ref}' in '{canonical}'",
            details={"ref": ref, "path": str(canonical)},
        ) from exc
    sha = res.stdout_text.strip()
    if len(sha) < 40:
        raise ValidationError(f"Resolved invalid commit SHA '{sha}' for ref '{ref}'")
    return sha


async def inspect_project_repo(git: GitCli, path: Path | str) -> RepoInspection:
    """Validate local Git repo and return canonical root, common-dir identity, and status."""
    candidate = canonicalize_path(path)
    if not candidate.is_dir():
        raise ValidationError(
            f"Repository path does not exist or is not a directory: '{candidate}'"
        )

    try:
        top_res = await git.run(candidate, ("rev-parse", "--show-toplevel"))
        common_res = await git.run(candidate, ("rev-parse", "--git-common-dir"))
    except GitCommandError as exc:
        raise ValidationError(
            f"Path is not a valid Git repository: '{candidate}'",
            details={"path": str(candidate)},
        ) from exc

    canonical_root = canonicalize_path(top_res.stdout_text.strip())
    raw_common = Path(common_res.stdout_text.strip())
    common_path = raw_common if raw_common.is_absolute() else (canonical_root / raw_common)
    repo_identity = str(canonicalize_path(common_path))

    head_sha = await resolve_commit_sha(git, canonical_root, "HEAD")
    ref_res = await git.run(canonical_root, ("rev-parse", "--abbrev-ref", "HEAD"))
    head_ref = ref_res.stdout_text.strip()

    status_res = await git.run(
        canonical_root,
        ("status", "--porcelain=v2", "-z", "--untracked-files=all"),
    )
    dirty_paths = _parse_porcelain_v2_paths(status_res.stdout)

    return RepoInspection(
        canonical_root=str(canonical_root),
        repo_identity=repo_identity,
        head_sha=head_sha,
        head_ref=head_ref,
        is_dirty=len(dirty_paths) > 0,
        dirty_paths=dirty_paths,
    )
