"""Shared isolated agents.enabled=false adapter host for read-only auxiliary turns (G-06)."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable

import structlog

from diacheirisi.codex_adapter.jsonl import MAX_JSONL_FRAME_BYTES
from diacheirisi.codex_adapter.protocol import CodingRuntimeAdapter, RuntimeEvent
from diacheirisi.codex_adapter.stdio_adapter import BaseJsonRpcCodexAdapter, StdioCodexAdapter
from diacheirisi.schemas.config import DiacheirisiConfig
from diacheirisi.schemas.errors import DiacheirisiError, SetupRequiredError

_LOG = structlog.get_logger(__name__)


class IsolatedNoNativeHost:
    """Provides an isolated agents.enabled=false StdioCodexAdapter when main host enables it."""

    def __init__(
        self,
        *,
        owner_name: str,
        config_getter: Callable[[], DiacheirisiConfig],
        adapter_getter: Callable[[], CodingRuntimeAdapter | None],
        event_cb: Callable[[RuntimeEvent], bool],
        usage_event_cb: Callable[[RuntimeEvent], Awaitable[None]] | None = None,
    ) -> None:
        """Initialize lazy isolated adapter host with event and optional usage handlers."""
        self._owner_name = owner_name
        self._config_getter = config_getter
        self._adapter_getter = adapter_getter
        self._event_cb = event_cb
        self._usage_event_cb = usage_event_cb
        self._adapter: StdioCodexAdapter | None = None
        self._event_task: asyncio.Task[None] | None = None

    async def resolve_adapter(self) -> CodingRuntimeAdapter:
        """Return main adapter or connected isolated agents.enabled=false helper adapter."""
        adapter = self._adapter_getter()
        if adapter is None:
            raise SetupRequiredError(f"Codex runtime is not connected for {self._owner_name}")
        cfg = self._config_getter()
        if cfg.multi_agent.native_delegation_default and isinstance(
            adapter, BaseJsonRpcCodexAdapter
        ):
            if self._adapter is not None:
                health = await self._adapter.health()
                if not health.healthy:
                    if self._event_task is not None and not self._event_task.done():
                        self._event_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await self._event_task
                    self._event_task = None
                    with contextlib.suppress(DiacheirisiError, ConnectionError):
                        await self._adapter.disconnect()
                    try:
                        await self._adapter.connect()
                    except DiacheirisiError, ConnectionError:
                        self._adapter = None
            if self._adapter is None:
                self._adapter = StdioCodexAdapter(
                    binary=cfg.runtime.binary,
                    disable_native_delegation=True,
                    max_frame_bytes=max(
                        MAX_JSONL_FRAME_BYTES,
                        cfg.monitoring.output_max_bytes_per_item + 65_536,
                    ),
                )
                await self._adapter.connect()
            if self._event_task is None or self._event_task.done():
                self._event_task = asyncio.create_task(self._consume_events())
            return self._adapter
        return adapter

    async def _consume_events(self) -> None:
        """Stream events from the isolated agents.enabled=false adapter into owner callbacks."""
        if self._adapter is None:
            return
        try:
            async for event in self._adapter.events():
                if event.method == "thread/tokenUsage/updated" and self._usage_event_cb is not None:
                    await self._usage_event_cb(event)
                else:
                    self._event_cb(event)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            _LOG.warning(
                "isolated_adapter.events_ended",
                owner=self._owner_name,
                error=str(exc),
            )

    async def stop(self) -> None:
        """Cancel isolated event consumer and disconnect helper adapter."""
        if self._event_task is not None and not self._event_task.done():
            self._event_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._event_task
        self._event_task = None
        if self._adapter is not None:
            with contextlib.suppress(DiacheirisiError, ConnectionError):
                await self._adapter.disconnect()
            self._adapter = None
