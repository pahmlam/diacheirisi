"""Runtime capability matrix builder and schema fingerprint verification (Spec §5.1, AC-03)."""

from __future__ import annotations

import asyncio
import json
import os
import platform
import shutil
import tempfile
from pathlib import Path
from typing import cast

from diacheirisi.codex_protocol.fingerprint import (
    CompatManifest,
    compute_schema_fingerprint,
    load_compat_manifest,
)
from diacheirisi.schemas.domain import CapabilityEntry, RuntimeCapabilities
from diacheirisi.schemas.enums import CapabilityState, RuntimeHostMode
from diacheirisi.schemas.errors import SetupRequiredError, UnsupportedCapabilityError

CORE_CLIENT_METHODS: tuple[str, ...] = (
    "initialize",
    "thread/start",
    "thread/resume",
    "thread/read",
    "thread/list",
    "thread/fork",
    "turn/start",
    "turn/steer",
    "turn/interrupt",
    "review/start",
    "account/read",
    "account/rateLimits/read",
    "command/exec",
)

CORE_SERVER_SIGNALS: tuple[str, ...] = (
    "thread/tokenUsage/updated",
    "item/commandExecution/requestApproval",
    "item/fileChange/requestApproval",
    "serverRequest/resolved",
)


# Extract declared method names from a JSON Schema oneOf envelope file.
def _read_envelope_methods(envelope_path: Path) -> set[str]:
    if not envelope_path.is_file():
        return set()
    raw: object = json.loads(envelope_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        return set()
    raw_dict = cast("dict[object, object]", raw)
    variants = raw_dict.get("oneOf")
    if not isinstance(variants, list):
        return set()

    methods: set[str] = set()
    for variant in cast("list[object]", variants):
        if not isinstance(variant, dict):
            continue
        props = cast("dict[object, object]", variant).get("properties")
        if not isinstance(props, dict):
            continue
        method_obj = cast("dict[object, object]", props).get("method")
        if not isinstance(method_obj, dict):
            continue
        method_dict = cast("dict[object, object]", method_obj)
        const_val = method_dict.get("const")
        if isinstance(const_val, str):
            methods.add(const_val)
        enum_val = method_dict.get("enum")
        if isinstance(enum_val, list):
            for entry in cast("list[object]", enum_val):
                if isinstance(entry, str):
                    methods.add(entry)
    return methods


# Collect all client, notification, and server-request method names from a schema directory.
def extract_schema_methods(schema_dir: Path) -> set[str]:
    methods: set[str] = set()
    for filename in ("ClientRequest.json", "ServerNotification.json", "ServerRequest.json"):
        methods.update(_read_envelope_methods(schema_dir / filename))
    return methods


# Run a Codex CLI probe command safely with an argument list and sanitized environment.
async def _run_codex_probe(
    argv: list[str],
    *,
    env: dict[str, str],
    timeout: float = 15.0,
) -> tuple[int, str, str]:
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
        )
    except FileNotFoundError as exc:
        msg = f"Codex binary not found: {argv[0]}"
        raise SetupRequiredError(msg, details={"binary": argv[0]}) from exc

    try:
        stdout_b, stderr_b = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except TimeoutError as exc:
        proc.kill()
        await proc.wait()
        msg = f"Timed out running Codex probe: {' '.join(argv)}"
        raise SetupRequiredError(msg, details={"argv": argv}) from exc

    return (
        proc.returncode or 0,
        stdout_b.decode("utf-8", errors="replace").strip(),
        stderr_b.decode("utf-8", errors="replace").strip(),
    )


# Probe binary version and live schema fingerprint/methods via `codex app-server`.
async def probe_codex_binary(
    binary: str,
    *,
    env: dict[str, str],
) -> tuple[str, str, set[str]]:
    rc, version_out, version_err = await _run_codex_probe([binary, "--version"], env=env)
    if rc != 0 or not version_out:
        msg = f"Failed to query Codex version ({rc}): {version_err or version_out}"
        raise SetupRequiredError(msg, details={"binary": binary, "returncode": rc})
    runtime_version = version_out.split()[-1]

    with tempfile.TemporaryDirectory(prefix="diacheirisi_cap_") as tmp_dir:
        schema_dir = Path(tmp_dir)
        rc_s, out_s, err_s = await _run_codex_probe(
            [binary, "app-server", "generate-json-schema", "--out", str(schema_dir)],
            env=env,
            timeout=30.0,
        )
        if rc_s != 0:
            msg = f"Failed to generate Codex JSON schema ({rc_s}): {err_s or out_s}"
            raise SetupRequiredError(msg, details={"binary": binary, "returncode": rc_s})
        fingerprint = compute_schema_fingerprint(schema_dir)
        methods = extract_schema_methods(schema_dir)

    return runtime_version, fingerprint, methods


# Build a RuntimeCapabilities matrix comparing live version/schema against compat.json.
def build_runtime_capabilities(
    *,
    runtime_version: str,
    schema_fingerprint: str,
    host_mode: RuntimeHostMode,
    manifest: CompatManifest | None = None,
    available_methods: set[str] | None = None,
    os_name: str | None = None,
    allow_observed_sessions: bool = False,
    os_notifications_enabled: bool = False,
    os_notifier_available: bool | None = None,
) -> RuntimeCapabilities:
    compat = manifest if manifest is not None else load_compat_manifest()
    current_os = (os_name or platform.system()).lower()
    version_ok = runtime_version == compat.codex.pinned_version
    fingerprint_ok = schema_fingerprint == compat.codex.schema_fingerprint
    schema_matches = version_ok and fingerprint_ok

    entries: dict[str, CapabilityEntry] = {}
    if schema_matches:
        entries["protocol.schemaMatch"] = CapabilityEntry(
            name="protocol.schemaMatch",
            state=CapabilityState.SUPPORTED,
            reason=f"Matched pinned Codex {compat.codex.pinned_version}",
        )
    else:
        entries["protocol.schemaMatch"] = CapabilityEntry(
            name="protocol.schemaMatch",
            state=CapabilityState.UNSUPPORTED,
            reason=(
                f"Runtime mismatch: expected {compat.codex.pinned_version} "
                f"({compat.codex.schema_fingerprint}), got {runtime_version} ({schema_fingerprint})"
            ),
        )

    for method in (*CORE_CLIENT_METHODS, *CORE_SERVER_SIGNALS):
        entries[method] = _classify_method(
            method=method,
            available_methods=available_methods,
            schema_matches=schema_matches,
            current_os=current_os,
        )

    entries["nativeDelegation.disable"] = CapabilityEntry(
        name="nativeDelegation.disable",
        state=CapabilityState.SUPPORTED if schema_matches else CapabilityState.UNKNOWN,
        reason="Enforced via agents.enabled=false (P0 D-6)" if schema_matches else "Unverified",
    )
    entries["nativeDelegation.enforceLimits"] = CapabilityEntry(
        name="nativeDelegation.enforceLimits",
        state=CapabilityState.SUPPORTED if schema_matches else CapabilityState.UNKNOWN,
        reason=(
            "Enforced via agents.enabled, agents.max_concurrent_threads_per_session, "
            "and agents.max_depth (P0 D-6)"
            if schema_matches
            else "Unverified"
        ),
    )
    entries["host.detachedSocket"] = _classify_detached_socket(
        current_os=current_os,
        schema_matches=schema_matches,
    )
    entries["sessions.imported"] = _classify_imported_sessions(
        available_methods=available_methods,
        schema_matches=schema_matches,
    )
    entries["sessions.observed"] = CapabilityEntry(
        name="sessions.observed",
        state=CapabilityState.SUPPORTED if allow_observed_sessions else CapabilityState.OFF,
        reason=(
            "Opt-in read-only Codex session log tailer enabled"
            if allow_observed_sessions
            else "Observed external sessions are disabled (opt-in)"
        ),
        experimental=True,
    )
    entries["notifications.os"] = _classify_os_notifications(
        current_os=current_os,
        enabled=os_notifications_enabled,
        notifier_available=os_notifier_available,
    )

    return RuntimeCapabilities(
        runtime_version=runtime_version,
        schema_fingerprint=schema_fingerprint,
        host_mode=host_mode,
        entries=entries,
    )


# Classify detached-socket capability based on OS and pinned schema verification.
def _classify_detached_socket(*, current_os: str, schema_matches: bool) -> CapabilityEntry:
    if current_os != "linux":
        return CapabilityEntry(
            name="host.detachedSocket",
            state=CapabilityState.UNSUPPORTED,
            reason=f"detached-socket is only verified on Linux (not {current_os})",
            experimental=True,
        )
    if not schema_matches:
        return CapabilityEntry(
            name="host.detachedSocket",
            state=CapabilityState.UNKNOWN,
            reason="Schema mismatch prevented verifying detached-socket",
            experimental=True,
        )
    return CapabilityEntry(
        name="host.detachedSocket",
        state=CapabilityState.SUPPORTED,
        reason="Verified RFC 6455 WebSocket over Unix domain socket on Linux (P0 D-5)",
        experimental=True,
    )


# Classify read-only IMPORTED session capability using thread/list and thread/read readiness.
def _classify_imported_sessions(
    *,
    available_methods: set[str] | None,
    schema_matches: bool,
) -> CapabilityEntry:
    if available_methods is not None and (
        "thread/list" not in available_methods or "thread/read" not in available_methods
    ):
        return CapabilityEntry(
            name="sessions.imported",
            state=CapabilityState.UNSUPPORTED,
            reason="thread/list or thread/read absent from live Codex schema",
        )
    if not schema_matches:
        return CapabilityEntry(
            name="sessions.imported",
            state=CapabilityState.UNKNOWN,
            reason="Runtime version/fingerprint differs from pinned compat.json",
        )
    return CapabilityEntry(
        name="sessions.imported",
        state=CapabilityState.SUPPORTED,
        reason="Read-only snapshots via thread/list and thread/read",
    )


# Classify local OS notification dispatch capability based on opt-in flag and local notifier.
def _classify_os_notifications(
    *,
    current_os: str,
    enabled: bool,
    notifier_available: bool | None,
) -> CapabilityEntry:
    if not enabled:
        return CapabilityEntry(
            name="notifications.os",
            state=CapabilityState.OFF,
            reason="OS notifications are disabled in monitoring settings (opt-in)",
        )
    if notifier_available is None:
        has_display = any(
            bool(os.environ.get(var))
            for var in ("DISPLAY", "WAYLAND_DISPLAY", "DBUS_SESSION_BUS_ADDRESS")
        )
        available = (
            current_os == "linux" and shutil.which("notify-send") is not None and has_display
        )
    else:
        available = notifier_available
    if available:
        return CapabilityEntry(
            name="notifications.os",
            state=CapabilityState.SUPPORTED,
            reason="Local OS notifier available",
        )
    return CapabilityEntry(
        name="notifications.os",
        state=CapabilityState.RESTRICTED,
        reason="Headless environment or OS notification binary unavailable; in-app alerts active",
    )


# Determine CapabilityEntry state for a single Codex RPC method or notification.
def _classify_method(
    *,
    method: str,
    available_methods: set[str] | None,
    schema_matches: bool,
    current_os: str,
) -> CapabilityEntry:
    if available_methods is not None and method not in available_methods:
        return CapabilityEntry(
            name=method,
            state=CapabilityState.UNSUPPORTED,
            reason=f"Method {method} absent from live Codex schema",
        )

    if not schema_matches:
        return CapabilityEntry(
            name=method,
            state=CapabilityState.UNKNOWN,
            reason=(
                "Schema mismatch prevented verifying command/exec"
                if method == "command/exec"
                else "Runtime version/fingerprint differs from pinned compat.json"
            ),
        )

    if method == "command/exec":
        if current_os == "linux":
            return CapabilityEntry(
                name=method,
                state=CapabilityState.SUPPORTED,
                reason="Verified on Linux with excludeSlashTmp=true and excludeTmpdirEnvVar=true",
            )
        return CapabilityEntry(
            name=method,
            state=CapabilityState.RESTRICTED,
            reason=f"command/exec sandbox isolation not yet verified on {current_os}",
        )

    return CapabilityEntry(
        name=method,
        state=CapabilityState.SUPPORTED,
        reason="Verified in pinned schema",
    )


# Raise UnsupportedCapabilityError unless the named capability is supported or restricted.
def require_capability(capabilities: RuntimeCapabilities, name: str) -> CapabilityEntry:
    entry = capabilities.entries.get(name)
    if entry is None:
        msg = f"Capability {name!r} is not reported by runtime {capabilities.runtime_version}"
        raise UnsupportedCapabilityError(msg, details={"capability": name})
    if entry.state in (
        CapabilityState.UNSUPPORTED,
        CapabilityState.UNKNOWN,
        CapabilityState.OFF,
    ):
        msg = f"Capability {name!r} is {entry.state}: {entry.reason or 'unavailable'}"
        raise UnsupportedCapabilityError(
            msg,
            details={"capability": name, "state": str(entry.state), "reason": entry.reason},
        )
    return entry
