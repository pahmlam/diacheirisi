"""Cross-platform path tests for GitOps scope gate and Windows-native vs POSIX/WSL separation."""

from __future__ import annotations

import platform
from pathlib import Path, PureWindowsPath

import pytest

from diacheirisi.gitops.scope_gate import evaluate_scope_gate
from diacheirisi.gitops.snapshot import ChangedEntry, WorktreeSnapshot
from diacheirisi.server.daemon import resolve_data_dir


# Verify scope gate rejects Windows backslashes, UNC/WSL UNC shares, POSIX abs paths, and traversal.
@pytest.mark.parametrize(
    "bad_rel_path",
    [
        r"C:\Users\dev\repo\a.py",
        r"\\server\share\repo\a.py",
        r"\\wsl$\Ubuntu\home\dev\repo\a.py",
        r"\\wsl.localhost\Ubuntu\home\dev\repo\a.py",
        r"src\sub\file.py",
        "/etc/passwd",
        "/mnt/c/Users/dev/a.py",
        "src/../outside.py",
        r"D:\repo\a.py",
        "src/bad\x00.py",
    ],
)
def test_scope_gate_rejects_cross_platform_traversal_and_unc_paths(
    tmp_path: Path, bad_rel_path: str
) -> None:
    snapshot = WorktreeSnapshot(
        head_sha="0" * 40,
        baseline_sha="0" * 40,
        diff_stat_hash="abc",
        entries=(
            ChangedEntry(
                path=bad_rel_path,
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
    )
    result = evaluate_scope_gate(
        worktree_path=tmp_path,
        snapshot=snapshot,
        write_paths=("src/**",),
    )
    assert result.passed is False
    assert result.violations[0].reason == "path_traversal"


# Verify resolve_data_dir separates Windows native LOCALAPPDATA from POSIX/WSL XDG_DATA_HOME.
def test_resolve_data_dir_separates_windows_native_and_posix_wsl(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DIACHEIRISI_DATA_DIR", raising=False)
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "xdg"))
    monkeypatch.setenv("LOCALAPPDATA", r"C:\Users\dev\AppData\Local")

    monkeypatch.setattr(platform, "system", lambda: "Linux")
    posix_dir = resolve_data_dir()
    assert posix_dir == (tmp_path / "xdg" / "diacheirisi").resolve()
    assert "AppData" not in str(posix_dir)

    monkeypatch.setattr(platform, "system", lambda: "Windows")
    win_dir = resolve_data_dir()
    assert win_dir.name == "diacheirisi"
    assert "xdg" not in str(win_dir)


# Verify explicit WSL /mnt/c path is preserved as POSIX without rewriting to C:\.
def test_wsl_mnt_path_preserved_and_project_name_extracted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wsl_path = Path("/mnt/c/Users/dev/repos/diacheirisi")
    monkeypatch.setenv("DIACHEIRISI_DATA_DIR", str(wsl_path))
    resolved = resolve_data_dir()
    assert resolved.as_posix().startswith("/mnt/c/")
    assert "\\" not in str(resolved)
    assert PureWindowsPath(r"C:\Users\dev\repos\my-project").name == "my-project"
    assert Path("/mnt/c/Users/dev/repos/my-project").name == "my-project"
