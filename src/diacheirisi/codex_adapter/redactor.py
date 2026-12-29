"""Adapter-level redaction wrapper for stderr diagnostics and RPC payloads."""

from __future__ import annotations

import os
import platform
from dataclasses import dataclass, field
from pathlib import Path
from typing import cast

from diacheirisi.core.redaction import redact_mapping, redact_text, redact_value

_CODEX_SENSITIVE_KEYS: frozenset[str] = frozenset(
    {
        "accountid",
        "account_id",
        "accesstoken",
        "chatgptaccountid",
        "email",
        "idtoken",
        "refreshtoken",
        "servername",
        "userid",
        "user_id",
        "workspacename",
    }
)
_REDACTED = "[REDACTED]"


@dataclass(frozen=True)
class AdapterRedactor:
    """Redacts credentials, PII, hostnames, and local home/repo paths for runtime logs."""

    extra_paths: tuple[str, ...] = field(default_factory=tuple)
    extra_literals: tuple[str, ...] = field(default_factory=tuple)

    # Build an AdapterRedactor preloaded with user home, username, hostname, and extra paths.
    @classmethod
    def with_defaults(cls, *, extra_paths: tuple[Path, ...] = ()) -> AdapterRedactor:
        resolved_paths: list[str] = []
        for path in sorted(extra_paths, key=lambda item: len(str(item)), reverse=True):
            resolved_paths.append(str(path.resolve()))
            raw = str(path)
            if raw != resolved_paths[-1]:
                resolved_paths.append(raw)
        resolved_paths.append(str(Path.home()))

        literals: list[str] = []
        for env_key in ("USER", "USERNAME"):
            val = os.environ.get(env_key)
            if val and len(val) >= 3:
                literals.append(val)
        node_name = platform.node()
        if node_name and len(node_name) >= 3:
            literals.append(node_name)

        return cls(extra_paths=tuple(resolved_paths), extra_literals=tuple(literals))

    # Redact secrets, paths, and configured literals from plain diagnostic text.
    def redact_text(self, text: str) -> str:
        out = redact_text(text, extra_paths=self.extra_paths)
        for literal in self.extra_literals:
            out = out.replace(literal, "<REDACTED_USER>")
        return out

    # Recursively redact both keys and values inside a decoded JSON-RPC mapping.
    def redact_payload(self, payload: dict[str, object]) -> dict[str, object]:
        base = redact_mapping(payload, extra_paths=self.extra_paths)
        return self._redact_codex_dict(base)

    # Scrub Codex-specific sensitive keys and literal paths inside a mapping.
    def _redact_codex_dict(self, mapping: dict[str, object]) -> dict[str, object]:
        out: dict[str, object] = {}
        for k, v in mapping.items():
            key_str = self.redact_text(k)
            out[key_str] = self._redact_codex_keys(v, parent_key=k)
        return out

    # Apply Codex-specific key scrubbing and literal text replacement recursively.
    def _redact_codex_keys(self, value: object, *, parent_key: str | None = None) -> object:
        if parent_key is not None and parent_key.lower() in _CODEX_SENSITIVE_KEYS:
            return None if value is None else _REDACTED
        if isinstance(value, str):
            return self.redact_text(value)
        if isinstance(value, list):
            items = cast("list[object]", value)
            return [self._redact_codex_keys(item) for item in items]
        if isinstance(value, dict):
            mapping = cast("dict[object, object]", value)
            return self._redact_codex_dict({str(k): v for k, v in mapping.items()})
        return redact_value(value, extra_paths=self.extra_paths)
