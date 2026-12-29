"""Low-level command gate executors (`runtime-sandboxed`, `trusted-host`, fail-closed) and DTOs."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from diacheirisi.codex_adapter.protocol import CodingRuntimeAdapter, SandboxedCommandSpec
from diacheirisi.gitops.git_cli import GitCli, GitCommandError
from diacheirisi.gitops.project_repo import canonicalize_path
from diacheirisi.schemas.enums import ExecutionTrust, GateExecutorKind, GateResult, GateType
from diacheirisi.schemas.errors import DiacheirisiError
from diacheirisi.schemas.workflow import GateDefinitionView, GateRunView, ReviewFinding
from diacheirisi.store.repos.gates import GateDefinitionRecord, GateRunRecord

_BASE_ENV_KEYS: tuple[str, ...] = ("PATH", "LANG", "LC_ALL")
_OUTPUT_CAP_BYTES = 262_144


@dataclass(frozen=True, slots=True)
class CommandGateOutcome:
    """Outcome from running a command gate template via a resolved executor."""

    result: GateResult
    executor: GateExecutorKind
    exit_code: int | None
    reason: str
    log_text: str
    duration_ms: int
    used_trusted_host: bool = False


def compute_gate_config_hash(config: dict[str, object]) -> str:
    """Compute canonical SHA-256 hash of a gate configuration dictionary."""
    encoded = json.dumps(config, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return f"sha256:{hashlib.sha256(encoded).hexdigest()}"


def to_gate_definition_view(rec: GateDefinitionRecord) -> GateDefinitionView:
    """Convert a store GateDefinitionRecord into API GateDefinitionView."""
    return GateDefinitionView(
        id=rec.id,
        project_id=rec.project_id,
        name=rec.name,
        version=rec.version,
        type=GateType(rec.type),
        config=rec.config,
        config_hash=rec.config_hash,
        mandatory=rec.mandatory,
        waive_allowed=rec.waive_allowed,
        approved_by=rec.approved_by,
        approved_at=rec.approved_at,
        created_at=rec.created_at,
    )


def to_gate_run_view(rec: GateRunRecord) -> GateRunView:
    """Convert a store GateRunRecord into API GateRunView."""
    parsed_findings = tuple(ReviewFinding.model_validate(item) for item in rec.findings)
    return GateRunView(
        id=rec.id,
        project_id=rec.project_id,
        run_id=rec.run_id,
        task_id=rec.task_id,
        attempt_id=rec.attempt_id,
        candidate_id=rec.candidate_id,
        gate_definition_id=rec.gate_definition_id,
        gate_id=rec.gate_id,
        gate_version=rec.gate_version,
        gate_type=GateType(rec.gate_type),
        executor=GateExecutorKind(rec.executor),
        candidate_sha=rec.candidate_sha,
        base_sha=rec.base_sha,
        config_hash=rec.config_hash,
        result=GateResult(rec.result),
        exit_code=rec.exit_code,
        evidence_artifact_id=rec.evidence_artifact_id,
        findings=parsed_findings,
        reason=rec.reason,
        stale=rec.stale,
        stale_reason=rec.stale_reason,
        waived_by=rec.waived_by,
        waive_reason=rec.waive_reason,
        duration_ms=rec.duration_ms,
        created_at=rec.created_at,
        completed_at=rec.completed_at,
    )


def _build_filtered_env(allowlist: tuple[str, ...]) -> dict[str, str]:
    """Construct minimal allowlisted environment stripping auth and unrelated secrets."""
    allowed_keys = set(_BASE_ENV_KEYS) | set(allowlist)
    env: dict[str, str] = {}
    for key in allowed_keys:
        if key in os.environ:
            env[key] = os.environ[key]
    if "PATH" not in env:
        env["PATH"] = "/usr/bin:/bin"
    return env


def parse_command_config(
    config: dict[str, object],
) -> tuple[tuple[str, ...], int, tuple[str, ...]]:
    """Extract command argv, timeout seconds, and env allowlist from gate config."""
    raw_cmd = config.get("command")
    cmd: list[str] = []
    if isinstance(raw_cmd, (list, tuple)):
        for item in cast("list[object] | tuple[object, ...]", raw_cmd):
            cmd.append(str(item))
    raw_timeout = config.get("timeoutSeconds", 300)
    timeout = int(raw_timeout) if isinstance(raw_timeout, int) and raw_timeout >= 5 else 300
    raw_env = config.get("envAllowlist", ())
    allowlist: list[str] = []
    if isinstance(raw_env, (list, tuple)):
        for item in cast("list[object] | tuple[object, ...]", raw_env):
            allowlist.append(str(item))
    return tuple(cmd), timeout, tuple(allowlist)


@contextlib.asynccontextmanager
async def detached_snapshot_worktree(
    git: GitCli,
    *,
    repo_path: Path,
    worktrees_root: Path,
    snapshot_id: str,
    commit_sha: str,
) -> AsyncGenerator[Path]:
    """Create an ephemeral detached worktree at commit_sha and remove it cleanly on exit."""
    snap_root = canonicalize_path(worktrees_root) / ".gate_snapshots"
    snap_root.mkdir(parents=True, exist_ok=True)
    os.chmod(snap_root, 0o700)
    snap_dir = snap_root / snapshot_id
    canonical_repo = canonicalize_path(repo_path)
    created = False
    try:
        await git.run(
            canonical_repo,
            ("worktree", "add", "--detach", str(snap_dir), commit_sha),
        )
        created = True
        yield snap_dir
    finally:
        if created:
            with contextlib.suppress(GitCommandError, DiacheirisiError):
                await git.run(
                    canonical_repo,
                    ("worktree", "remove", "--force", str(snap_dir)),
                    check=False,
                )


async def execute_command_gate(
    *,
    gate_run_id: str,
    command: tuple[str, ...],
    cwd: Path,
    timeout_seconds: int,
    env_allowlist: tuple[str, ...],
    sandbox_supported: bool,
    adapter: CodingRuntimeAdapter | None,
    project_execution_trust: ExecutionTrust,
    policy_execution_trust: ExecutionTrust,
) -> CommandGateOutcome:
    """Execute a command gate via runtime-sandboxed, opt-in trusted-host, or fail closed."""
    started = asyncio.get_running_loop().time()
    if not command:
        return CommandGateOutcome(
            result=GateResult.ERROR,
            executor=GateExecutorKind.DIACHEIRISI,
            exit_code=None,
            reason="Gate definition has empty command",
            log_text="",
            duration_ms=0,
        )

    env = _build_filtered_env(env_allowlist)

    if sandbox_supported and adapter is not None:
        try:
            cmd_res = await adapter.exec_command(
                SandboxedCommandSpec(
                    command=command,
                    cwd=str(cwd),
                    writable_roots=(str(cwd),),
                    read_only=False,
                    network_access=False,
                    timeout_ms=timeout_seconds * 1000,
                    output_bytes_cap=_OUTPUT_CAP_BYTES,
                    env=env,
                    process_id=f"gate_{gate_run_id}",
                    stream_output=False,
                )
            )
        except DiacheirisiError as exc:
            elapsed = max(0, int((asyncio.get_running_loop().time() - started) * 1000))
            return CommandGateOutcome(
                result=GateResult.ERROR,
                executor=GateExecutorKind.RUNTIME_SANDBOXED,
                exit_code=None,
                reason=f"Sandboxed gate execution failed: {exc.message}",
                log_text="",
                duration_ms=elapsed,
            )
        elapsed = max(0, int((asyncio.get_running_loop().time() - started) * 1000))
        combined = f"$ {' '.join(command)}\n{cmd_res.stdout}\n{cmd_res.stderr}".strip()
        if cmd_res.timed_out:
            return CommandGateOutcome(
                result=GateResult.ERROR,
                executor=GateExecutorKind.RUNTIME_SANDBOXED,
                exit_code=cmd_res.exit_code,
                reason=f"Command gate timed out after {timeout_seconds}s",
                log_text=combined,
                duration_ms=elapsed,
            )
        passed = cmd_res.exit_code == 0
        return CommandGateOutcome(
            result=GateResult.PASS if passed else GateResult.FAIL,
            executor=GateExecutorKind.RUNTIME_SANDBOXED,
            exit_code=cmd_res.exit_code,
            reason=(
                "Command gate passed inside runtime sandbox"
                if passed
                else f"Command gate exited with status {cmd_res.exit_code}"
            ),
            log_text=combined,
            duration_ms=elapsed,
        )

    # AC-43: never fall back to host unless project AND policy explicitly allow TRUSTED_HOST.
    if (
        project_execution_trust is ExecutionTrust.TRUSTED_HOST
        and policy_execution_trust is ExecutionTrust.TRUSTED_HOST
    ):
        proc = await asyncio.create_subprocess_exec(
            *command,
            cwd=str(cwd),
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        timed_out = False
        try:
            out_b, err_b = await asyncio.wait_for(proc.communicate(), timeout=timeout_seconds)
        except TimeoutError:
            timed_out = True
            proc.kill()
            out_b, err_b = await proc.communicate()
        elapsed = max(0, int((asyncio.get_running_loop().time() - started) * 1000))
        stdout_txt = out_b[:_OUTPUT_CAP_BYTES].decode("utf-8", errors="replace")
        stderr_txt = err_b[:_OUTPUT_CAP_BYTES].decode("utf-8", errors="replace")
        combined = f"$ {' '.join(command)}\n{stdout_txt}\n{stderr_txt}".strip()
        if timed_out:
            return CommandGateOutcome(
                result=GateResult.ERROR,
                executor=GateExecutorKind.TRUSTED_HOST,
                exit_code=proc.returncode,
                reason=f"Trusted-host gate timed out after {timeout_seconds}s",
                log_text=combined,
                duration_ms=elapsed,
                used_trusted_host=True,
            )
        exit_code = proc.returncode if proc.returncode is not None else -1
        passed = exit_code == 0
        return CommandGateOutcome(
            result=GateResult.PASS if passed else GateResult.FAIL,
            executor=GateExecutorKind.TRUSTED_HOST,
            exit_code=exit_code,
            reason=(
                "Command gate passed under explicit trusted-host execution"
                if passed
                else f"Trusted-host command gate exited with status {exit_code}"
            ),
            log_text=combined,
            duration_ms=elapsed,
            used_trusted_host=True,
        )

    elapsed = max(0, int((asyncio.get_running_loop().time() - started) * 1000))
    return CommandGateOutcome(
        result=GateResult.ERROR,
        executor=GateExecutorKind.DIACHEIRISI,
        exit_code=None,
        reason=(
            "No sandboxed gate executor available and trusted-host is disabled for this project"
        ),
        log_text="",
        duration_ms=elapsed,
    )
