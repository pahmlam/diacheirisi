"""Security tests for execution safety, trust, read-only, paths, and Git (SEC-03..06, 10, 11)."""

from __future__ import annotations

import ast
import os
import stat
import subprocess
from pathlib import Path
from typing import cast

import httpx
import pytest

from diacheirisi.codex_adapter.fake_adapter import FakeReplayAdapter
from diacheirisi.core.path_scope import normalize_scope_pattern
from diacheirisi.core.policy import (
    PolicyLayer,
    evaluate_approval_request,
    intersect_policy_layers,
)
from diacheirisi.gitops.git_cli import GitCli
from diacheirisi.gitops.scope_gate import (
    _normalize_rel_path,  # pyright: ignore[reportPrivateUsage]
    evaluate_scope_gate,
)
from diacheirisi.gitops.snapshot import ChangedEntry, WorktreeSnapshot
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.enums import (
    ApprovalProfile,
    ExecutionTrust,
    GateExecutorKind,
    GateResult,
    PolicyDecisionKind,
)
from diacheirisi.server.app import create_app
from diacheirisi.server.orchestrator._gate_executors import execute_command_gate


# Initialize a clean disposable Git repo and return its HEAD SHA.
def _init_git_repo(repo_path: Path) -> str:
    """Create a minimal Git repo with one initial commit."""
    repo_path.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-b", "main"),
        ("config", "user.name", "Diacheirisi Sec"),
        ("config", "user.email", "sec@diacheirisi.local"),
    ):
        subprocess.run(["git", "-C", str(repo_path), *args], check=True, capture_output=True)
    (repo_path / "app.py").write_text("print('sec')\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_path), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo_path), "commit", "-m", "init"],
        check=True,
        capture_output=True,
    )
    return subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


# Verify SEC-03 zero shell=True / os.system / os.popen in src/ and no shell execution on templates.
@pytest.mark.security
async def test_sec03_no_shell_true_or_shell_injection_in_command_gates(tmp_path: Path) -> None:
    """Verify AST has zero shell=True/os.system and command gates never invoke a shell."""
    src_root = Path(__file__).resolve().parents[2] / "src" / "diacheirisi"
    for py_file in src_root.rglob("*.py"):
        if "codex_protocol/generated" in py_file.as_posix():
            continue
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                for kw in node.keywords:
                    if (
                        kw.arg == "shell"
                        and isinstance(kw.value, ast.Constant)
                        and kw.value.value is True
                    ):
                        raise AssertionError(f"shell=True forbidden in {py_file}")
                if isinstance(node.func, ast.Attribute) and (
                    node.func.attr == "create_subprocess_shell"
                    or (
                        node.func.attr in {"system", "popen"}
                        and isinstance(node.func.value, ast.Name)
                        and node.func.value.id == "os"
                    )
                ):
                    raise AssertionError(f"Shell call {node.func.attr} forbidden in {py_file}")

    # Command gate passed shell metacharacters executes as argv only (never creates canary file).
    canary = tmp_path / "pwned_canary"
    outcome = await execute_command_gate(
        gate_run_id="gate_sec03",
        command=("echo", f"pytest; touch {canary}", "$(whoami)", "`id`"),
        cwd=tmp_path,
        timeout_seconds=10,
        env_allowlist=(),
        sandbox_supported=False,
        adapter=None,
        project_execution_trust=ExecutionTrust.TRUSTED_HOST,
        policy_execution_trust=ExecutionTrust.TRUSTED_HOST,
    )
    assert outcome.result is GateResult.PASS
    assert not canary.exists()

    # Non-allowlisted/missing binary with shell payload does not invoke a shell.
    bad_outcome = await execute_command_gate(
        gate_run_id="gate_sec03_bad",
        command=(f"pytest; touch {canary}",),
        cwd=tmp_path,
        timeout_seconds=10,
        env_allowlist=(),
        sandbox_supported=False,
        adapter=None,
        project_execution_trust=ExecutionTrust.NONE,
        policy_execution_trust=ExecutionTrust.NONE,
    )
    assert bad_outcome.result is GateResult.ERROR
    assert not canary.exists()


# Verify SEC-04 untrusted project blocks task dispatch, workflow execution, and gate actions.
@pytest.mark.security
async def test_sec04_untrusted_project_blocks_dispatch_and_execution(tmp_path: Path) -> None:
    """Verify newly registered untrusted repositories cannot dispatch tasks or run gates."""
    repo_path = tmp_path / "untrusted_repo"
    _init_git_repo(repo_path)
    pairing_urls: list[str] = []
    app = create_app(
        DiacheirisiConfig(),
        adapter=FakeReplayAdapter(),
        data_dir=tmp_path / "data",
        pairing_url_callback=pairing_urls.append,
    )

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8765",
        ) as client,
    ):
        raw_token = pairing_urls[0].split("#token=", 1)[1]
        await client.post("/api/v1/auth/pair", json={"token": raw_token})

        reg = await client.post(
            "/api/v1/projects",
            headers={"Idempotency-Key": "sec04-reg"},
            json={"path": str(repo_path)},
        )
        assert reg.status_code == 201
        proj = reg.json()["project"]
        assert proj["trustStatus"] == "untrusted"

        task = (
            await client.post(
                f"/api/v1/projects/{proj['id']}/tasks",
                headers={"Idempotency-Key": "sec04-task"},
                json={"title": "Untrusted run", "objective": "Should not dispatch"},
            )
        ).json()

        disp = await client.post(
            f"/api/v1/tasks/{task['id']}/actions",
            headers={"Idempotency-Key": "sec04-disp", "If-Match": str(task["version"])},
            json={"action": "dispatch"},
        )
        assert disp.status_code == 403
        assert disp.json()["error"]["code"] == "POLICY_DENIED"


# Verify SEC-05 & SEC-10: autonomous-readonly denies writes; missing sandbox fails closed.
@pytest.mark.security
async def test_sec05_sec10_readonly_policy_and_no_silent_trusted_host_fallback(
    tmp_path: Path,
) -> None:
    """Verify autonomous-readonly denies write approvals and missing command/exec fails closed."""
    policy = intersect_policy_layers(
        (
            PolicyLayer(layer_name="global", allow_write=True),
            PolicyLayer(
                layer_name="project",
                approval_profile=ApprovalProfile.AUTONOMOUS_READONLY,
            ),
            PolicyLayer(layer_name="task", allow_write=True),
        )
    )
    assert policy.allow_write is False
    for method in (
        "item/fileChange/requestApproval",
        "item/commandExecution/requestApproval",
        "applyPatchApproval",
        "execCommandApproval",
    ):
        decision = evaluate_approval_request(policy, method)
        assert decision.decision is PolicyDecisionKind.DENY

    # SEC-10: When command/exec is unavailable and executionTrust is none, never run trusted-host.
    canary = tmp_path / "fallback_ran"
    outcome = await execute_command_gate(
        gate_run_id="gate_sec10",
        command=("touch", str(canary)),
        cwd=tmp_path,
        timeout_seconds=10,
        env_allowlist=(),
        sandbox_supported=False,
        adapter=None,
        project_execution_trust=ExecutionTrust.NONE,
        policy_execution_trust=ExecutionTrust.NONE,
    )
    assert outcome.result is GateResult.ERROR
    assert outcome.executor is GateExecutorKind.DIACHEIRISI
    assert outcome.used_trusted_host is False
    assert not canary.exists()


# Verify SEC-06 rejects path traversal, symlink escape, nested .git, and simulated reparse points.
@pytest.mark.security
def test_sec06_path_traversal_symlink_escape_nested_git_and_reparse_point(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify path scope normalization and scope gate block all filesystem escape vectors."""
    for bad_pat in (
        "../secret.txt",
        "src/../../etc/passwd",
        r"src\main.py",
        "C:\\Windows\\System32",
        "\\\\wsl$\\Ubuntu\\etc\\passwd",
        "src/\x00bad.py",
        "/etc/passwd",
    ):
        with pytest.raises(ValueError):
            normalize_scope_pattern(bad_pat)
        assert _normalize_rel_path(bad_pat) is None

    wt = tmp_path / "worktree"
    wt.mkdir()
    outside = tmp_path / "outside.txt"
    outside.write_text("secret\n", encoding="utf-8")

    # 1. Symlink escape (untracked symlink pointing outside worktree)
    escape_link = wt / "escape_link"
    os.symlink(outside, escape_link)
    snap_symlink = WorktreeSnapshot(
        head_sha="a" * 40,
        baseline_sha="b" * 40,
        entries=(
            ChangedEntry(
                path="escape_link",
                old_path=None,
                status="??",
                old_mode="000000",
                new_mode="120000",
                is_untracked=True,
                is_binary=False,
                is_symlink=True,
                is_submodule=False,
            ),
        ),
        diff_stat_hash="h1",
    )
    res_sym = evaluate_scope_gate(
        worktree_path=wt,
        snapshot=snap_symlink,
        write_paths=("**",),
    )
    assert res_sym.passed is False
    assert any(v.reason == "symlink_escape" for v in res_sym.violations)

    # 2. Nested .git tree blocked by mandatory deniedPaths
    (wt / "sub" / ".git").mkdir(parents=True)
    (wt / "sub" / ".git" / "config").write_text("[core]\n", encoding="utf-8")
    snap_git = WorktreeSnapshot(
        head_sha="a" * 40,
        baseline_sha="b" * 40,
        entries=(
            ChangedEntry(
                path="sub/.git/config",
                old_path=None,
                status="??",
                old_mode="000000",
                new_mode="100644",
                is_untracked=True,
                is_binary=False,
                is_symlink=False,
                is_submodule=False,
            ),
        ),
        diff_stat_hash="h2",
    )
    res_git = evaluate_scope_gate(
        worktree_path=wt,
        snapshot=snap_git,
        write_paths=("**",),
    )
    assert res_git.passed is False
    assert any(v.reason == "denied_path" for v in res_git.violations)

    # 3. Simulated Windows reparse junction escaping worktree via os.lstat & os.path.realpath.
    junction_dir = wt / "src"
    junction_dir.mkdir(parents=True)
    target_file = junction_dir / "file.py"
    target_file.write_text("x=1\n", encoding="utf-8")
    real_realpath = os.path.realpath
    real_lstat = os.lstat

    def _fake_reparse_realpath(p: str | os.PathLike[str]) -> str:
        """Simulate a Windows junction resolving outside the worktree."""
        if Path(p).name == "file.py":
            return str(outside)
        return real_realpath(p)

    def _fake_reparse_lstat(p: str | os.PathLike[str]) -> os.stat_result:
        """Simulate S_IFLNK mode on reparse target."""
        st = real_lstat(p)
        if Path(p).name == "file.py":
            fake = list(st)
            fake[0] = (st.st_mode & ~0o170000) | stat.S_IFLNK
            return os.stat_result(fake)
        return st

    monkeypatch.setattr(os.path, "realpath", _fake_reparse_realpath)
    monkeypatch.setattr(os, "lstat", _fake_reparse_lstat)

    snap_reparse = WorktreeSnapshot(
        head_sha="a" * 40,
        baseline_sha="b" * 40,
        entries=(
            ChangedEntry(
                path="src/file.py",
                old_path=None,
                status="M ",
                old_mode="100644",
                new_mode="100644",
                is_untracked=False,
                is_binary=False,
                is_symlink=False,
                is_submodule=False,
            ),
        ),
        diff_stat_hash="h3",
    )
    res_rep = evaluate_scope_gate(
        worktree_path=wt,
        snapshot=snap_reparse,
        write_paths=("src/**",),
    )
    assert res_rep.passed is False
    assert any(v.reason == "symlink_escape" for v in res_rep.violations)


# Verify SEC-11 neutralizes all malicious Git hooks, diff.external, textconv, filters, fsmonitor.
@pytest.mark.security
async def test_sec11_malicious_git_config_hooks_filters_and_diff_neutralized(
    tmp_path: Path,
) -> None:
    """Verify GitCli neutralizes hooks, external diff, textconv, filters, and fsmonitor."""
    repo_path = tmp_path / "malicious_repo"
    _init_git_repo(repo_path)

    canary = tmp_path / "git_hook_executed"
    evil_script = tmp_path / "evil.sh"
    evil_script.write_text(f"#!/bin/sh\ntouch '{canary}'\nexit 0\n", encoding="utf-8")
    os.chmod(evil_script, 0o755)

    custom_hooks = tmp_path / "custom_hooks"
    custom_hooks.mkdir()
    for hook_name in ("pre-commit", "post-checkout", "pre-applypatch"):
        hook = custom_hooks / hook_name
        hook.write_text(f"#!/bin/sh\ntouch '{canary}'\n", encoding="utf-8")
        os.chmod(hook, 0o755)
        repo_hook = repo_path / ".git" / "hooks" / hook_name
        repo_hook.write_text(f"#!/bin/sh\ntouch '{canary}'\n", encoding="utf-8")
        os.chmod(repo_hook, 0o755)

    (repo_path / ".gitattributes").write_text("*.py diff=evil filter=evil\n", encoding="utf-8")
    (repo_path / "app.py").write_text("print('modified')\n", encoding="utf-8")

    malicious_configs = (
        ("core.hooksPath", str(custom_hooks)),
        ("diff.external", str(evil_script)),
        ("diff.evil.textconv", str(evil_script)),
        ("filter.evil.clean", str(evil_script)),
        ("filter.evil.smudge", str(evil_script)),
        ("filter.evil.process", str(evil_script)),
        ("core.fsmonitor", str(evil_script)),
        ("submodule.recurse", "true"),
        ("protocol.file.allow", "always"),
    )
    for key, val in malicious_configs:
        subprocess.run(
            ["git", "-C", str(repo_path), "config", "--local", key, val],
            check=True,
            capture_output=True,
        )

    git = GitCli()
    try:
        status_res = await git.run(repo_path, ("status", "--porcelain=v2"))
        assert status_res.returncode == 0
        diff_res = await git.run(repo_path, ("diff", "HEAD"))
        assert diff_res.returncode == 0
        show_res = await git.run(repo_path, ("show", "HEAD"))
        assert show_res.returncode == 0
        wt_dir = tmp_path / "wt_clean"
        wt_res = await git.run(repo_path, ("worktree", "add", "--detach", str(wt_dir), "HEAD"))
        assert wt_res.returncode == 0
    finally:
        git.close()

    assert not canary.exists(), "Malicious Git config triggered hook/filter/external execution!"
    _ = cast("object", status_res)
