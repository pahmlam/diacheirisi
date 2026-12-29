"""Pure repo-relative path normalization and conservative scope-overlap math (Spec §10.2)."""

from collections.abc import Sequence
from pathlib import PurePosixPath

_GLOB_CHARS = frozenset("*?[")
PATH_RESERVATION_LABEL = "Path Reservation (scheduler admission guard — not an OS sandbox)"
RUNTIME_SANDBOX_LABEL = "Runtime Sandbox (OS/Codex enforcement)"


def _has_glob(segment: str) -> bool:
    """Return True if a path segment contains glob wildcard metacharacters."""
    return any(ch in _GLOB_CHARS for ch in segment)


def normalize_scope_pattern(pattern: str, *, case_sensitive: bool = True) -> str:
    """Validate and canonicalize a repo-relative POSIX path or glob scope pattern."""
    if not pattern or not pattern.strip():
        raise ValueError("Scope path pattern cannot be empty or whitespace-only")
    if "\x00" in pattern:
        raise ValueError("Scope path pattern cannot contain NUL bytes")
    if "\\" in pattern:
        raise ValueError(f"Scope path pattern must use POSIX '/' separators: '{pattern}'")
    if pattern.startswith("/"):
        raise ValueError(f"Scope path pattern must be repo-relative: '{pattern}'")
    if len(pattern) >= 2 and pattern[0].isalpha() and pattern[1] == ":":
        raise ValueError(f"Scope path pattern cannot use a Windows drive prefix: '{pattern}'")

    raw_segments = pattern.split("/")
    if ".." in raw_segments:
        raise ValueError(f"Scope path pattern cannot contain '..' traversal segments: '{pattern}'")

    canonical = PurePosixPath(pattern).as_posix()
    return canonical if case_sensitive else canonical.lower()


def _split_static_prefix(normalized_pattern: str) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Split normalized pattern into static leading segments and trailing wildcard segments."""
    if normalized_pattern == ".":
        return (), (".",)
    parts = tuple(normalized_pattern.split("/"))
    for idx, part in enumerate(parts):
        if _has_glob(part):
            return parts[:idx], parts[idx:]
    return parts, ()


def _exact_matches_glob(exact_path: str, glob_pattern: str) -> bool:
    """Check whether a concrete normalized path matches a normalized glob pattern."""
    if glob_pattern == ".":
        return True
    candidate = PurePosixPath(exact_path)
    return candidate.full_match(glob_pattern)


def _single_segment_extensions_disjoint(seg_a: str, seg_b: str) -> bool:
    """Return True when two single-segment filename globs have disjoint literal extensions."""
    if "**" in seg_a or "**" in seg_b:
        return False
    if "." not in seg_a or "." not in seg_b:
        return False
    ext_a = seg_a.rsplit(".", 1)[-1]
    ext_b = seg_b.rsplit(".", 1)[-1]
    if not ext_a or not ext_b or _has_glob(ext_a) or _has_glob(ext_b):
        return False
    return ext_a != ext_b


def patterns_overlap(pattern_a: str, pattern_b: str, *, case_sensitive: bool = True) -> bool:
    """Return True if two scope patterns overlap or cannot be statically proven disjoint."""
    norm_a = normalize_scope_pattern(pattern_a, case_sensitive=case_sensitive)
    norm_b = normalize_scope_pattern(pattern_b, case_sensitive=case_sensitive)

    prefix_a, rest_a = _split_static_prefix(norm_a)
    prefix_b, rest_b = _split_static_prefix(norm_b)

    min_len = min(len(prefix_a), len(prefix_b))
    if prefix_a[:min_len] != prefix_b[:min_len]:
        return False

    if not rest_a and not rest_b:
        return prefix_a == prefix_b
    if not rest_a:
        return _exact_matches_glob(norm_a, norm_b)
    if not rest_b:
        return _exact_matches_glob(norm_b, norm_a)

    # Spec §10.2: fall back conservatively whenever complex globs cannot be proven disjoint.
    return not (
        len(prefix_a) == len(prefix_b)
        and len(rest_a) == 1
        and len(rest_b) == 1
        and _single_segment_extensions_disjoint(rest_a[0], rest_b[0])
    )


def scopes_overlap(
    patterns_a: Sequence[str],
    patterns_b: Sequence[str],
    *,
    case_sensitive: bool = True,
) -> bool:
    """Return True if any write/scope pattern in patterns_a may intersect patterns_b."""
    if not patterns_a or not patterns_b:
        return False
    return any(
        patterns_overlap(pat_a, pat_b, case_sensitive=case_sensitive)
        for pat_a in patterns_a
        for pat_b in patterns_b
    )
