"""Mandatory redaction of tokens, paths, account identifiers, and secrets."""

from __future__ import annotations

import os
import platform
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import cast

_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_BEARER_RE = re.compile(r"(?i)\b(Bearer\s+)[A-Za-z0-9._\-+/=]{8,}")
_JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b")
_SK_TOKEN_RE = re.compile(
    r"\b(sk-[A-Za-z0-9_-]{12,}|ghp_[A-Za-z0-9]{20,}|xox[baprs]-[A-Za-z0-9-]{10,})\b"
)
_UNIX_HOME_RE = re.compile(r"/(?:home|Users)/[A-Za-z0-9._-]+")
_WIN_HOME_RE = re.compile(r"[A-Za-z]:\\Users\\[A-Za-z0-9._-]+")
_SENSITIVE_ASSIGN_RE = re.compile(
    r"(?im)^(\s*(?:API_KEY|SECRET|TOKEN|PASSWORD|ACCESS_TOKEN|REFRESH_TOKEN|OPENAI_API_KEY)"
    r"\s*=\s*)(.+)$"
)

_SENSITIVE_KEY_NAMES = frozenset(
    {
        "accesstoken",
        "access_token",
        "apikey",
        "api_key",
        "authorization",
        "chatgptaccountid",
        "email",
        "idtoken",
        "id_token",
        "password",
        "refreshtoken",
        "refresh_token",
        "secret",
        "servername",
        "token",
        "accountid",
        "account_id",
        "userid",
        "user_id",
        "workspacename",
    }
)


@dataclass(frozen=True)
class Redactor:
    """Deterministic secret, path, and PII redactor applied before persisting fixtures."""

    path_replacements: tuple[tuple[str, str], ...] = field(default_factory=tuple)
    extra_literals: tuple[str, ...] = field(default_factory=tuple)

    # Construct a redactor with current user home, username, and optional extra paths.
    @classmethod
    def with_defaults(
        cls,
        *,
        extra_paths: dict[Path, str] | None = None,
        extra_literals: tuple[str, ...] = (),
    ) -> Redactor:
        replacements: list[tuple[str, str]] = []
        if extra_paths:
            # Replace longer paths first so subpaths do not leave partial raw prefixes.
            for path, label in sorted(
                extra_paths.items(),
                key=lambda item: len(str(item[0])),
                reverse=True,
            ):
                resolved = str(path.resolve())
                raw = str(path)
                replacements.append((resolved, label))
                if raw != resolved:
                    replacements.append((raw, label))
        home_str = str(Path.home())
        replacements.append((home_str, "<HOME>"))

        literals = list(extra_literals)
        user_env = os.environ.get("USER") or os.environ.get("USERNAME")
        if user_env and len(user_env) >= 3:
            literals.append(user_env)
        node_name = platform.node()
        if node_name and len(node_name) >= 3:
            literals.append(node_name)

        return cls(
            path_replacements=tuple(replacements),
            extra_literals=tuple(literals),
        )

    # Redact secrets, emails, home paths, and configured literals inside a string.
    def redact_text(self, value: str) -> str:
        text = value
        for target, placeholder in self.path_replacements:
            if target:
                text = text.replace(target, placeholder)
        text = _UNIX_HOME_RE.sub("<HOME>", text)
        text = _WIN_HOME_RE.sub("<HOME>", text)
        text = _JWT_RE.sub("<REDACTED_JWT>", text)
        text = _SK_TOKEN_RE.sub("<REDACTED_TOKEN>", text)
        text = _BEARER_RE.sub(r"\1<REDACTED_TOKEN>", text)
        text = _EMAIL_RE.sub("<REDACTED_EMAIL>", text)
        text = _SENSITIVE_ASSIGN_RE.sub(r"\1<REDACTED_SECRET>", text)
        for literal in self.extra_literals:
            if literal:
                text = text.replace(literal, "<REDACTED_USER>")
        return text

    # Recursively redact any JSON-compatible value while preserving structure.
    def redact_value(self, value: object, *, parent_key: str | None = None) -> object:
        if parent_key is not None and parent_key.lower() in _SENSITIVE_KEY_NAMES:
            if value is None:
                return None
            return "<REDACTED>"

        if isinstance(value, str):
            return self.redact_text(value)
        if isinstance(value, list):
            items = cast(list[object], value)
            return [self.redact_value(item) for item in items]
        if isinstance(value, dict):
            mapping = cast(dict[object, object], value)
            out: dict[str, object] = {}
            for k, v in mapping.items():
                key_str = str(k)
                redacted_key = self.redact_text(key_str)
                out[redacted_key] = self.redact_value(v, parent_key=key_str)
            return out
        return value
