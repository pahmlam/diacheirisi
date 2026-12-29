"""Hardened async Git CLI subprocess runner applying P0 D-8 isolation mitigations."""

import asyncio
import os
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from diacheirisi.schemas.errors import DiacheirisiError, UnknownOutcomeError

_DIFF_SUBCOMMANDS: frozenset[str] = frozenset(
    {"diff", "show", "log", "diff-tree", "diff-index", "diff-files"}
)


class GitCommandError(DiacheirisiError):
    """Raised when a Git CLI invocation exits non-zero."""

    code = "GIT_COMMAND_FAILED"
    http_status = 500


@dataclass(frozen=True, slots=True)
class GitResult:
    """Captured output and exit status from an async Git CLI invocation."""

    returncode: int
    stdout: bytes
    stderr: bytes

    @property
    def stdout_text(self) -> str:
        """Decode stdout as UTF-8 with replacement for invalid sequences."""
        return self.stdout.decode("utf-8", errors="replace")

    @property
    def stderr_text(self) -> str:
        """Decode stderr as UTF-8 with replacement for invalid sequences."""
        return self.stderr.decode("utf-8", errors="replace")


def _extract_filter_names(config_output: str) -> tuple[str, ...]:
    """Parse unique filter driver names from `git config --local --get-regexp '^filter\\.'`."""
    names: set[str] = set()
    for line in config_output.splitlines():
        if not line.strip():
            continue
        key = line.split(None, 1)[0]
        if not key.startswith("filter.") or "." not in key[len("filter.") :]:
            continue
        # Key format is filter.<name>.<attr>; strip leading "filter." and trailing ".<attr>".
        rest = key[len("filter.") :]
        filter_name, _attr = rest.rsplit(".", 1)
        if filter_name:
            names.add(filter_name)
    return tuple(sorted(names))


def _ensure_empty_hooks_dir(hooks_dir: Path) -> Path:
    """Ensure the isolated hooks directory exists with 0700 permissions and contains no files."""
    hooks_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(hooks_dir, 0o700)
    for child in hooks_dir.iterdir():
        if child.is_dir():
            raise GitCommandError(f"Unexpected directory inside empty hooks dir: '{child}'")
        child.unlink()
    return hooks_dir


class GitCli:
    """Async Git runner neutralizing hooks, external diff/textconv, filters, and prompts."""

    def __init__(self, *, hooks_dir: Path | None = None, git_binary: str = "git") -> None:
        """Configure Git binary and isolated empty 0o700 hooks directory."""
        self._git_binary = git_binary
        self._owned_temp_dir: tempfile.TemporaryDirectory[str] | None = None
        if hooks_dir is None:
            self._owned_temp_dir = tempfile.TemporaryDirectory(prefix="diacheirisi_hooks_")
            self._hooks_dir = Path(self._owned_temp_dir.name)
        else:
            self._hooks_dir = hooks_dir
        _ensure_empty_hooks_dir(self._hooks_dir)

    @property
    def hooks_dir(self) -> Path:
        """Return the isolated empty hooks directory path."""
        return self._hooks_dir

    def close(self) -> None:
        """Clean up owned temporary hooks directory if created automatically."""
        if self._owned_temp_dir is not None:
            self._owned_temp_dir.cleanup()
            self._owned_temp_dir = None

    def _build_env(self, filter_names: tuple[str, ...]) -> dict[str, str]:
        """Construct minimal sanitized environment with prompt suppression and filter overrides."""
        env: dict[str, str] = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "LC_ALL": "C",
            "LANG": "C",
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_PAGER": "cat",
        }
        # P0 D-8: use GIT_CONFIG_COUNT (>= 2.31) to neutralize all discovered filter.<name>.* keys.
        overrides: list[tuple[str, str]] = []
        for name in filter_names:
            overrides.append((f"filter.{name}.clean", ""))
            overrides.append((f"filter.{name}.smudge", ""))
            overrides.append((f"filter.{name}.process", ""))
            overrides.append((f"filter.{name}.required", "false"))
        env["GIT_CONFIG_COUNT"] = str(len(overrides))
        for idx, (key, value) in enumerate(overrides):
            env[f"GIT_CONFIG_KEY_{idx}"] = key
            env[f"GIT_CONFIG_VALUE_{idx}"] = value
        return env

    def _build_argv(self, repo_path: Path, args: Sequence[str]) -> list[str]:
        """Build hardened git argument array, injecting diff flags only on diff subcommands."""
        _ensure_empty_hooks_dir(self._hooks_dir)
        sub_args = list(args)
        if sub_args and sub_args[0] in _DIFF_SUBCOMMANDS:
            # P0 D-8: diff/show require --no-ext-diff --no-textconv; -c diff.external= alone fails.
            extra_flags: list[str] = []
            if "--no-ext-diff" not in sub_args:
                extra_flags.append("--no-ext-diff")
            if "--no-textconv" not in sub_args:
                extra_flags.append("--no-textconv")
            sub_args = [sub_args[0], *extra_flags, *sub_args[1:]]

        return [
            self._git_binary,
            "-C",
            str(repo_path),
            "--no-pager",
            "-c",
            f"core.hooksPath={self._hooks_dir}",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "submodule.recurse=false",
            "-c",
            "protocol.file.allow=never",
            *sub_args,
        ]

    async def _exec(
        self,
        argv: Sequence[str],
        env: dict[str, str],
        *,
        timeout_seconds: float,
    ) -> GitResult:
        """Spawn git subprocess via create_subprocess_exec (no shell) with bounded timeout."""
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
        )
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout_seconds)
        except TimeoutError as exc:
            proc.kill()
            await proc.communicate()
            raise UnknownOutcomeError(
                f"Git command timed out after {timeout_seconds}s: {' '.join(argv[:4])}",
                details={"timeoutSeconds": timeout_seconds},
            ) from exc
        assert proc.returncode is not None
        return GitResult(returncode=proc.returncode, stdout=stdout, stderr=stderr)

    async def _discover_filters(
        self, repo_path: Path, *, timeout_seconds: float
    ) -> tuple[str, ...]:
        """Inspect local repository config safely to enumerate custom filter.<name>.* drivers."""
        argv = self._build_argv(
            repo_path,
            ("config", "--local", "--get-regexp", r"^filter\."),
        )
        res = await self._exec(argv, self._build_env(()), timeout_seconds=timeout_seconds)
        # git config --get-regexp exits 1 when no keys match (and 128 outside a git repo).
        if res.returncode != 0:
            return ()
        return _extract_filter_names(res.stdout_text)

    async def run(
        self,
        repo_path: Path,
        args: Sequence[str],
        *,
        check: bool = True,
        discover_filters: bool = True,
        timeout_seconds: float = 30.0,
    ) -> GitResult:
        """Run a hardened Git command against repo_path and raise on non-zero exit if check."""
        filter_names: tuple[str, ...] = ()
        if discover_filters and not (len(args) >= 2 and args[0] == "config" and "--local" in args):
            filter_names = await self._discover_filters(repo_path, timeout_seconds=timeout_seconds)
        argv = self._build_argv(repo_path, args)
        env = self._build_env(filter_names)
        result = await self._exec(argv, env, timeout_seconds=timeout_seconds)
        if check and result.returncode != 0:
            raise GitCommandError(
                f"Git command failed ({result.returncode}): {result.stderr_text.strip()}",
                details={
                    "returncode": result.returncode,
                    "args": list(args),
                    "stderr": result.stderr_text.strip(),
                },
            )
        return result
