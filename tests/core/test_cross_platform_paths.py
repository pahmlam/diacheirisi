"""Cross-platform path normalization tests for pure core scope and retention helpers."""

from __future__ import annotations

import pytest

from diacheirisi.core.path_scope import normalize_scope_pattern, scopes_overlap
from diacheirisi.core.retention import classify_artifact_retention, extract_artifact_ids


# Verify normalize_scope_pattern rejects Windows drive, UNC, WSL UNC, and traversal paths.
@pytest.mark.parametrize(
    "bad_pattern",
    [
        r"C:\repo\src\app.py",
        "C:/repo/src/app.py",
        r"D:relative\file.py",
        r"\\server\share\repo\file.py",
        r"\\wsl$\Ubuntu\home\dev\repo\file.py",
        r"\\wsl.localhost\Ubuntu\home\dev\repo\file.py",
        r"src\nested\file.py",
        "/etc/passwd",
        "/mnt/c/Users/dev/file.py",
        "src/../secrets.env",
        "src/file\x00.py",
        "   ",
    ],
)
def test_normalize_scope_pattern_rejects_windows_unc_wsl_and_traversal(bad_pattern: str) -> None:
    with pytest.raises(ValueError):
        normalize_scope_pattern(bad_pattern)


# Verify POSIX relative patterns preserve case sensitivity toggle across OS conventions.
def test_scopes_overlap_respects_case_sensitivity_flag() -> None:
    assert normalize_scope_pattern("src/App.py", case_sensitive=True) == "src/App.py"
    assert normalize_scope_pattern("src/App.py", case_sensitive=False) == "src/app.py"
    assert scopes_overlap(("src/App.py",), ("src/app.py",), case_sensitive=True) is False
    assert scopes_overlap(("src/App.py",), ("src/app.py",), case_sensitive=False) is True


# Verify pure retention classification and soft-ref extraction have no OS path assumptions.
def test_retention_helpers_are_os_independent() -> None:
    assert classify_artifact_retention("raw_diagnostics") == "diagnostics"
    assert classify_artifact_retention("item_output") == "event"
    assert classify_artifact_retention("scope_gate_report") == "audit"
    extracted = extract_artifact_ids('{"refs": ["art_01JAAAAAAAAAAAAAAAAAAAAAAA"]}')
    assert extracted == frozenset({"art_01JAAAAAAAAAAAAAAAAAAAAAAA"})
