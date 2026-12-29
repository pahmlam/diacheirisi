"""Scope gate verifying changed/untracked worktree paths against writePaths and deniedPaths."""

import contextlib
import os
import stat
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from diacheirisi.gitops.snapshot import WorktreeSnapshot

MANDATORY_DENIED_PATHS: tuple[str, ...] = (".git/**", ".env*")


@dataclass(frozen=True, slots=True)
class ScopeViolation:
    """Single path policy or filesystem containment violation detected by the scope gate."""

    path: str
    reason: str
    detail: str


@dataclass(frozen=True, slots=True)
class ScopeGateResult:
    """Deterministic outcome of evaluating a WorktreeSnapshot against a TaskScope."""

    passed: bool
    checked_paths: tuple[str, ...]
    violations: tuple[ScopeViolation, ...]


def _normalize_rel_path(raw_path: str) -> str | None:
    """Normalize a relative POSIX path and reject absolute paths, backslashes, or `..`."""
    if not raw_path or "\x00" in raw_path or "\\" in raw_path:
        return None
    if raw_path.startswith("/"):
        return None
    posix = PurePosixPath(raw_path)
    if posix.is_absolute() or ".." in posix.parts or "." in posix.parts:
        return None
    return posix.as_posix()


def merge_denied_paths(extra_patterns: Sequence[str] = ()) -> tuple[str, ...]:
    """Combine mandatory global denied paths with task-configured patterns deterministically."""
    return tuple(sorted({*MANDATORY_DENIED_PATHS, *extra_patterns}))


def _matches_denied_pattern(posix_path: PurePosixPath, pattern: str) -> bool:
    """Match denied_paths glob patterns, blocking bare names and nested .git trees."""
    cleaned = pattern.strip().lstrip("/")
    if not cleaned:
        return False
    if cleaned in {".git", ".git/**", "**/.git", "**/.git/**"} and ".git" in posix_path.parts:
        return True
    if posix_path.full_match(cleaned):
        return True
    if cleaned.endswith("/**") and posix_path.full_match(cleaned[:-3]):
        return True
    return bool("/" not in cleaned and posix_path.full_match(f"**/{cleaned}"))


def _matches_write_pattern(posix_path: PurePosixPath, pattern: str) -> bool:
    """Match write_paths glob patterns strictly against normalized POSIX path."""
    cleaned = pattern.strip().lstrip("/")
    if not cleaned:
        return False
    return posix_path.full_match(cleaned)


def _check_containment(worktree_real: Path, rel_path: str) -> tuple[bool, bool, str]:
    """Verify via lstat and realpath that rel_path does not escape worktree_real."""
    candidate = worktree_real / rel_path
    is_symlink = False
    try:
        # Deleted paths still need ancestor-symlink resolution via realpath below.
        with contextlib.suppress(FileNotFoundError):
            st = os.lstat(candidate)
            is_symlink = stat.S_ISLNK(st.st_mode)
    except OSError as exc:
        return False, is_symlink, f"lstat failed: {exc}"

    resolved = Path(os.path.realpath(candidate))
    if resolved == worktree_real or resolved.is_relative_to(worktree_real):
        return True, is_symlink, str(resolved)
    return False, is_symlink, f"realpath '{resolved}' escapes worktree '{worktree_real}'"


def evaluate_scope_gate(
    *,
    worktree_path: Path,
    snapshot: WorktreeSnapshot,
    write_paths: tuple[str, ...],
    denied_paths: tuple[str, ...] = (".git/**", ".env*"),
    allow_symlinks: bool = False,
    allow_submodules: bool = False,
) -> ScopeGateResult:
    """Verify every changed/untracked path in snapshot satisfies containment and scope policy."""
    worktree_real = Path(os.path.realpath(worktree_path))
    checked: list[str] = []
    violations: list[ScopeViolation] = []

    for entry in snapshot.entries:
        paths_to_check = [entry.path]
        if entry.old_path is not None:
            paths_to_check.append(entry.old_path)

        for raw_rel in paths_to_check:
            norm = _normalize_rel_path(raw_rel)
            if norm is None:
                checked.append(raw_rel)
                violations.append(
                    ScopeViolation(
                        path=raw_rel,
                        reason="path_traversal",
                        detail="Path contains traversal, absolute prefix, or invalid characters",
                    )
                )
                continue

            checked.append(norm)
            posix_path = PurePosixPath(norm)

            if any(_matches_denied_pattern(posix_path, pat) for pat in denied_paths):
                violations.append(
                    ScopeViolation(
                        path=norm,
                        reason="denied_path",
                        detail="Path matches deniedPaths policy",
                    )
                )
                continue

            is_contained, lstat_symlink, contain_detail = _check_containment(worktree_real, norm)
            if not is_contained:
                violations.append(
                    ScopeViolation(
                        path=norm,
                        reason="symlink_escape",
                        detail=contain_detail,
                    )
                )
                continue

            if (entry.is_symlink or lstat_symlink) and not allow_symlinks:
                violations.append(
                    ScopeViolation(
                        path=norm,
                        reason="symlink_not_allowed",
                        detail="Symlink modification or creation is disallowed by scope policy",
                    )
                )
                continue

            if entry.is_submodule and not allow_submodules:
                violations.append(
                    ScopeViolation(
                        path=norm,
                        reason="submodule_not_allowed",
                        detail="Submodule changes are disallowed by scope policy",
                    )
                )
                continue

            if not write_paths or not any(
                _matches_write_pattern(posix_path, pat) for pat in write_paths
            ):
                violations.append(
                    ScopeViolation(
                        path=norm,
                        reason="outside_write_scope",
                        detail="Path is outside configured writePaths",
                    )
                )

    return ScopeGateResult(
        passed=len(violations) == 0,
        checked_paths=tuple(checked),
        violations=tuple(violations),
    )
