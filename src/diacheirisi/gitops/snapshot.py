"""Before/after turn Git status and diff snapshot capture for scope and evidence."""

import contextlib
import hashlib
import os
import stat
from dataclasses import dataclass
from pathlib import Path

from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.project_repo import canonicalize_path, resolve_commit_sha


@dataclass(frozen=True, slots=True)
class ChangedEntry:
    """Normalized changed or untracked filesystem entry inside a worktree."""

    path: str
    old_path: str | None
    status: str
    old_mode: str
    new_mode: str
    is_untracked: bool
    is_binary: bool
    is_symlink: bool
    is_submodule: bool


@dataclass(frozen=True, slots=True)
class WorktreeSnapshot:
    """Point-in-time snapshot of a worktree relative to a baseline commit SHA."""

    head_sha: str
    baseline_sha: str
    entries: tuple[ChangedEntry, ...]
    diff_stat_hash: str


def _parse_numstat_z(raw: bytes) -> set[str]:
    """Extract binary file paths from NUL-delimited `git diff --numstat -M -z` output."""
    if not raw:
        return set()
    binary_paths: set[str] = set()
    tokens = raw.split(b"\x00")
    idx = 0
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
        if path_part == "":
            # Rename/copy in numstat -z puts old_path and new_path in the next two NUL tokens.
            if idx + 1 < len(tokens):
                _old_path = tokens[idx].decode("utf-8", errors="replace")
                new_path = tokens[idx + 1].decode("utf-8", errors="replace")
                idx += 2
                if added == "-" and deleted == "-":
                    binary_paths.add(new_path)
        else:
            if added == "-" and deleted == "-":
                binary_paths.add(path_part)
    return binary_paths


def _parse_raw_diff_z(raw: bytes, binary_paths: set[str]) -> list[ChangedEntry]:
    """Parse NUL-delimited `git diff --raw -M -z` entries into ChangedEntry records."""
    if not raw:
        return []
    entries: list[ChangedEntry] = []
    tokens = raw.split(b"\x00")
    idx = 0
    while idx < len(tokens):
        header_bytes = tokens[idx]
        idx += 1
        if not header_bytes:
            continue
        header = header_bytes.decode("utf-8", errors="replace")
        if not header.startswith(":"):
            continue
        fields = header[1:].split(" ")
        if len(fields) < 5:
            continue
        old_mode, new_mode, _old_sha, _new_sha, raw_status = fields[:5]
        status_code = raw_status[0]
        old_path: str | None = None
        if status_code in {"R", "C"}:
            if idx + 1 >= len(tokens):
                break
            old_path = tokens[idx].decode("utf-8", errors="replace")
            path = tokens[idx + 1].decode("utf-8", errors="replace")
            idx += 2
        else:
            if idx >= len(tokens):
                break
            path = tokens[idx].decode("utf-8", errors="replace")
            idx += 1

        is_symlink = old_mode == "120000" or new_mode == "120000"
        is_submodule = old_mode == "160000" or new_mode == "160000"
        entries.append(
            ChangedEntry(
                path=path,
                old_path=old_path,
                status=status_code,
                old_mode=old_mode,
                new_mode=new_mode,
                is_untracked=False,
                is_binary=path in binary_paths,
                is_symlink=is_symlink,
                is_submodule=is_submodule,
            )
        )
    return entries


def _stat_entry_mode(abs_path: Path) -> tuple[str, bool]:
    """Inspect abs_path via lstat without following symlinks and return (git_mode, is_symlink)."""
    is_symlink = False
    new_mode = "100644"
    with contextlib.suppress(OSError):
        st = os.lstat(abs_path)
        if stat.S_ISLNK(st.st_mode):
            is_symlink = True
            new_mode = "120000"
        elif stat.S_ISDIR(st.st_mode):
            new_mode = "040000"
        elif st.st_mode & stat.S_IXUSR:
            new_mode = "100755"
    return new_mode, is_symlink


def _make_untracked_entry(rel_path: str, abs_path: Path) -> ChangedEntry:
    """Construct an untracked ChangedEntry from lstat metadata at abs_path."""
    new_mode, is_symlink = _stat_entry_mode(abs_path)
    return ChangedEntry(
        path=rel_path,
        old_path=None,
        status="?",
        old_mode="000000",
        new_mode=new_mode,
        is_untracked=True,
        is_binary=False,
        is_symlink=is_symlink,
        is_submodule=False,
    )


def _parse_untracked_porcelain_v2(raw: bytes, worktree_root: Path) -> list[ChangedEntry]:
    """Extract untracked paths from `git status --porcelain=v2 -z` with lstat symlink checks."""
    if not raw:
        return []
    entries: list[ChangedEntry] = []
    tokens = raw.split(b"\x00")
    idx = 0
    while idx < len(tokens):
        tok = tokens[idx]
        idx += 1
        if not tok:
            continue
        text = tok.decode("utf-8", errors="replace")
        if text.startswith("2 "):
            # Skip extra origPath NUL token for renames.
            if idx < len(tokens):
                idx += 1
            continue
        if not text.startswith("? "):
            continue
        rel_path = text[2:]
        entries.append(_make_untracked_entry(rel_path, worktree_root / rel_path))
    return entries


def _collect_nested_git_tree(
    git_dir: Path,
    git_rel_path: str,
    existing_paths: set[str],
) -> list[ChangedEntry]:
    """Collect entries inside a nested .git directory without following symlinks."""
    collected: list[ChangedEntry] = []
    stack: list[tuple[Path, str]] = [(git_dir, git_rel_path)]
    while stack:
        current_dir, rel_prefix = stack.pop()
        with contextlib.suppress(OSError), os.scandir(current_dir) as entries_iter:
            for entry in entries_iter:
                rel_path = f"{rel_prefix}/{entry.name}"
                abs_path = current_dir / entry.name
                if entry.is_symlink():
                    if rel_path not in existing_paths:
                        collected.append(_make_untracked_entry(rel_path, abs_path))
                elif entry.is_dir(follow_symlinks=False):
                    stack.append((abs_path, rel_path))
                elif rel_path not in existing_paths:
                    collected.append(_make_untracked_entry(rel_path, abs_path))
    if not collected and git_rel_path not in existing_paths:
        collected.append(_make_untracked_entry(git_rel_path, git_dir))
    return collected


def _scan_nested_git_entries(
    worktree_root: Path,
    existing_paths: set[str],
) -> list[ChangedEntry]:
    """Detect nested .git dirs/files/symlinks omitted by `git status --porcelain=v2`."""
    nested: list[ChangedEntry] = []
    stack: list[tuple[Path, str]] = [(worktree_root, "")]
    while stack:
        current_dir, rel_prefix = stack.pop()
        with contextlib.suppress(OSError), os.scandir(current_dir) as entries_iter:
            for entry in entries_iter:
                if not rel_prefix and entry.name == ".git":
                    # Root .git belongs to the worktree itself, never a nested repo.
                    continue
                rel_path = entry.name if not rel_prefix else f"{rel_prefix}/{entry.name}"
                abs_path = current_dir / entry.name
                if entry.name == ".git":
                    if entry.is_dir(follow_symlinks=False):
                        nested.extend(_collect_nested_git_tree(abs_path, rel_path, existing_paths))
                    elif rel_path not in existing_paths:
                        nested.append(_make_untracked_entry(rel_path, abs_path))
                    continue
                if entry.is_dir(follow_symlinks=False):
                    stack.append((abs_path, rel_path))
    return nested


async def capture_worktree_snapshot(
    git: GitCli,
    worktree_path: Path,
    *,
    baseline_sha: str | None = None,
) -> WorktreeSnapshot:
    """Capture tracked diff vs baseline_sha plus untracked entries inside a worktree."""
    canonical_wt = canonicalize_path(worktree_path)
    head_sha = await resolve_commit_sha(git, canonical_wt, "HEAD")
    effective_base = (
        head_sha
        if baseline_sha is None
        else await resolve_commit_sha(git, canonical_wt, baseline_sha)
    )

    raw_diff_res = await git.run(canonical_wt, ("diff", "--raw", "-M", "-z", effective_base))
    numstat_res = await git.run(canonical_wt, ("diff", "--numstat", "-M", "-z", effective_base))
    status_res = await git.run(
        canonical_wt,
        ("status", "--porcelain=v2", "-z", "--untracked-files=all"),
    )

    binary_paths = _parse_numstat_z(numstat_res.stdout)
    tracked_entries = _parse_raw_diff_z(raw_diff_res.stdout, binary_paths)
    untracked_entries = _parse_untracked_porcelain_v2(status_res.stdout, canonical_wt)
    existing_paths = {entry.path for entry in tracked_entries} | {
        entry.path for entry in untracked_entries
    }
    nested_git_entries = _scan_nested_git_entries(canonical_wt, existing_paths)

    all_entries = tuple(
        sorted(
            [*tracked_entries, *untracked_entries, *nested_git_entries],
            key=lambda item: item.path,
        )
    )
    hasher = hashlib.sha256()
    hasher.update(head_sha.encode("ascii"))
    hasher.update(b"\x00")
    hasher.update(effective_base.encode("ascii"))
    for entry in all_entries:
        line = (
            f"\x00{entry.status}:{entry.old_mode}:{entry.new_mode}:"
            f"{entry.path}:{entry.old_path or ''}"
        )
        hasher.update(line.encode())

    return WorktreeSnapshot(
        head_sha=head_sha,
        baseline_sha=effective_base,
        entries=all_entries,
        diff_stat_hash=hasher.hexdigest(),
    )
