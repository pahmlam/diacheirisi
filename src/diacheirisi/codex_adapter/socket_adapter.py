"""Detached-socket CodingRuntimeAdapter over RFC 6455 WebSocket on Unix Domain Socket."""

from __future__ import annotations

import platform
from pathlib import Path

from diacheirisi.codex_adapter._socket_transport import (
    DetachedHostOwnershipMarker,
    SocketJsonRpcTransport,
    WsConnector,
    is_pid_alive,
    verify_detached_host_ownership,
)
from diacheirisi.codex_adapter._stdio_transport import (
    build_sanitized_codex_env,
    check_codex_login_status,
)
from diacheirisi.codex_adapter.capability import (
    build_runtime_capabilities,
    probe_codex_binary,
    require_capability,
)
from diacheirisi.codex_adapter.jsonl import MAX_JSONL_FRAME_BYTES
from diacheirisi.codex_adapter.protocol import AccountSummary, RuntimeHealth
from diacheirisi.codex_adapter.redactor import AdapterRedactor
from diacheirisi.codex_adapter.stdio_adapter import BaseJsonRpcCodexAdapter
from diacheirisi.codex_protocol.fingerprint import CompatManifest, load_compat_manifest
from diacheirisi.schemas.domain import RuntimeCapabilities
from diacheirisi.schemas.enums import CapabilityState, RuntimeHostMode
from diacheirisi.schemas.errors import StateConflictError, UnsupportedCapabilityError


class SocketCodexAdapter(BaseJsonRpcCodexAdapter):
    """Manages a detached `codex app-server --listen unix://` host via WS-over-UDS."""

    # Configure a detached-socket Codex App Server adapter without spawning or attaching yet.
    def __init__(
        self,
        *,
        data_dir: Path | None = None,
        socket_path: Path | None = None,
        binary: str = "codex",
        codex_home: Path | None = None,
        disable_native_delegation: bool = True,
        enable_native_delegation: bool | None = None,
        max_concurrent_threads: int = 2,
        max_depth: int = 1,
        request_timeout_seconds: float = 30.0,
        max_frame_bytes: int = MAX_JSONL_FRAME_BYTES,
        redactor: AdapterRedactor | None = None,
        probe_schema_on_connect: bool = True,
        compat_manifest: CompatManifest | None = None,
        initial_generation: int = 0,
        attach_marker: DetachedHostOwnershipMarker | None = None,
        expected_account_scope: str | None = None,
        os_name: str | None = None,
        allow_observed_sessions: bool = False,
        os_notifications_enabled: bool = False,
        ws_connector: WsConnector | None = None,
        proc_root: Path = Path("/proc"),
    ) -> None:
        self._binary = binary
        self._codex_home = codex_home
        self._enable_native_delegation = (
            enable_native_delegation
            if enable_native_delegation is not None
            else not disable_native_delegation
        )
        self._disable_native_delegation = not self._enable_native_delegation
        self._redactor = redactor if redactor is not None else AdapterRedactor.with_defaults()
        self._probe_schema_on_connect = probe_schema_on_connect
        self._compat_manifest = compat_manifest
        self._attach_marker = attach_marker
        self._expected_account_scope = expected_account_scope
        self._os_name = os_name
        self._allow_observed_sessions = allow_observed_sessions
        self._os_notifications_enabled = os_notifications_enabled
        self._proc_root = proc_root

        if socket_path is not None:
            resolved_socket = socket_path
            runtime_dir = (data_dir / "runtime") if data_dir is not None else socket_path.parent
        else:
            base_dir = data_dir if data_dir is not None else Path.cwd()
            runtime_dir = base_dir / "runtime"
            resolved_socket = runtime_dir / "codex.sock"

        self._socket_path = resolved_socket
        self._runtime_dir = runtime_dir
        effective_max_frame_bytes = max(MAX_JSONL_FRAME_BYTES, max_frame_bytes)
        self._transport = SocketJsonRpcTransport(
            binary=binary,
            codex_home=codex_home,
            socket_path=resolved_socket,
            runtime_dir=runtime_dir,
            enable_native_delegation=self._enable_native_delegation,
            max_concurrent_threads=max_concurrent_threads,
            max_depth=max_depth,
            request_timeout_seconds=request_timeout_seconds,
            max_frame_bytes=effective_max_frame_bytes,
            redactor=self._redactor,
            initial_generation=initial_generation,
            ws_connector=ws_connector,
        )
        self._jsonrpc_transport = self._transport
        self._capabilities: RuntimeCapabilities | None = None
        self._account: AccountSummary | None = None
        self._host_marker: DetachedHostOwnershipMarker | None = attach_marker
        self._runtime_identity = f"codex-detached-socket:{binary}"

    # Return the active ownership marker for the connected or spawned detached host.
    @property
    def host_marker(self) -> DetachedHostOwnershipMarker | None:
        return self._host_marker

    # Return the configured Unix domain socket path.
    @property
    def socket_path(self) -> Path:
        return self._socket_path

    # Return the host mode implemented by this adapter.
    @property
    def host_mode(self) -> RuntimeHostMode:
        return RuntimeHostMode.DETACHED_SOCKET

    # Verify Linux/auth/ownership, attach or spawn detached host, and handshake over WS-UDS.
    async def connect(self) -> RuntimeCapabilities:
        if self._transport.connected:
            assert self._capabilities is not None
            return self._capabilities

        current_os = (self._os_name or platform.system()).lower()
        if current_os != "linux":
            raise UnsupportedCapabilityError(
                f"detached-socket is only verified on Linux (not {current_os})",
                details={"capability": "host.detachedSocket", "os": current_os},
            )

        env = build_sanitized_codex_env(self._codex_home)
        if self._probe_schema_on_connect:
            await check_codex_login_status(self._binary, env, self._redactor)

        manifest = (
            self._compat_manifest if self._compat_manifest is not None else load_compat_manifest()
        )
        if self._probe_schema_on_connect:
            version, fingerprint, methods = await probe_codex_binary(self._binary, env=env)
        else:
            version = manifest.codex.pinned_version
            fingerprint = manifest.codex.schema_fingerprint
            methods = None

        capabilities = build_runtime_capabilities(
            runtime_version=version,
            schema_fingerprint=fingerprint,
            host_mode=RuntimeHostMode.DETACHED_SOCKET,
            manifest=manifest,
            available_methods=methods,
            os_name=self._os_name,
            allow_observed_sessions=self._allow_observed_sessions,
            os_notifications_enabled=self._os_notifications_enabled,
        )
        require_capability(capabilities, "host.detachedSocket")

        spawned_here = False
        if self._attach_marker is not None:
            ok, reason = verify_detached_host_ownership(
                self._attach_marker,
                expected_account_scope=self._expected_account_scope,
                proc_root=self._proc_root,
            )
            if not ok:
                raise StateConflictError(
                    f"Detached runtime host ownership verification failed: {reason}",
                    details={"socketPath": str(self._socket_path), "pid": self._attach_marker.pid},
                )
            marker = self._attach_marker
            self._transport.host_pid = marker.pid
            self._transport.ownership_nonce = marker.ownership_nonce
        else:
            marker = await self._transport.spawn_detached_host(env)
            spawned_here = True

        await self._transport.connect_socket()
        try:
            account = await self._perform_handshake()
            actual_scope = account.account_scope or "acct_unknown"
            if not spawned_here and marker.account_scope != actual_scope:
                raise StateConflictError(
                    "Detached host account scope does not match active Codex session",
                    details={"expected": marker.account_scope, "actual": actual_scope},
                )
            marker = DetachedHostOwnershipMarker(
                pid=marker.pid,
                process_start_time_ticks=marker.process_start_time_ticks,
                socket_path=marker.socket_path,
                ownership_nonce=marker.ownership_nonce,
                account_scope=actual_scope,
            )
        except Exception:
            if spawned_here:
                await self._transport.terminate_host()
            else:
                await self._transport.disconnect_client()
            raise

        self._host_marker = marker
        self._capabilities = capabilities
        self._account = account
        self._transport.connected = True
        self._transport.last_error = None
        return capabilities

    # Close the WebSocket client cleanly WITHOUT terminating the detached host process.
    async def disconnect(self) -> None:
        await self._transport.disconnect_client()

    # Explicitly kill the owned detached Codex host process and clean up its socket.
    async def terminate_host(self) -> None:
        await self._transport.terminate_host()

    # Return current runtime health, detached host liveness, and connection generation.
    async def health(self) -> RuntimeHealth:
        host_alive = self._transport.host_pid is None or is_pid_alive(self._transport.host_pid)
        if not self._transport.connected or not self._transport.is_socket_open or not host_alive:
            return RuntimeHealth(
                healthy=False,
                host_mode=RuntimeHostMode.DETACHED_SOCKET,
                status="disconnected",
                binary_version=self._capabilities.runtime_version if self._capabilities else None,
                connection_generation=self._transport.generation,
                reason=self._transport.last_error or "Detached socket disconnected",
            )
        assert self._capabilities is not None
        schema_entry = self._capabilities.entries.get("protocol.schemaMatch")
        degraded = schema_entry is not None and schema_entry.state != CapabilityState.SUPPORTED
        return RuntimeHealth(
            healthy=not degraded,
            host_mode=RuntimeHostMode.DETACHED_SOCKET,
            status="degraded" if degraded else "healthy",
            binary_version=self._capabilities.runtime_version,
            connection_generation=self._transport.generation,
            reason=schema_entry.reason if degraded and schema_entry is not None else None,
        )
