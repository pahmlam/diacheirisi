"""Pure secret and sensitive path redaction utilities for logs, events, and artifacts."""

import re
from typing import cast

_REDACTED = "[REDACTED]"
_REDACTED_HOME = "<HOME>"

# Bound scheme length and anchor on a delimiter to prevent ReDoS on long alphanumeric runs.
_URL_CRED_PATTERN = re.compile(
    r"(?:^|(?<=[\s\"'(=,]))([a-zA-Z][a-zA-Z0-9+.-]{0,31}://)[^/\s:@]+:[^/\s@]+@"
)
_URL_CRED_REPLACEMENT = rf"\1{_REDACTED}@"

_TEXT_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    # Authorization / Bearer tokens
    (
        re.compile(r"(?i)(authorization\s*[:=]\s*bearer\s+)[^\s\"']+"),
        rf"\1{_REDACTED}",
    ),
    (re.compile(r"(?i)\bbearer\s+[A-Za-z0-9\-._~+/]+=*"), f"Bearer {_REDACTED}"),
    # HTTP header secrets
    (
        re.compile(r"(?im)^((?:cookie|set-cookie|x-api-key|authorization)\s*:\s*).+$"),
        rf"\1{_REDACTED}",
    ),
    # OpenAI / Anthropic / GitHub / AWS / JWT tokens
    (re.compile(r"\bsk-(?:proj-|ant-|live-|test-)?[A-Za-z0-9_\-]{16,}\b"), _REDACTED),
    (re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b"), _REDACTED),
    (re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"), _REDACTED),
    (re.compile(r"\bAKIA[0-9A-Z]{16}\b"), _REDACTED),
    (
        re.compile(r"\beyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\b"),
        _REDACTED,
    ),
    # Home path hints across Linux, macOS, and Windows
    (re.compile(r"/home/[A-Za-z0-9._-]+"), _REDACTED_HOME),
    (re.compile(r"/Users/[A-Za-z0-9._-]+"), _REDACTED_HOME),
    (re.compile(r"(?i)C:\\Users\\[A-Za-z0-9._-]+"), _REDACTED_HOME),
)

_SENSITIVE_KEYS: frozenset[str] = frozenset(
    {
        "authorization",
        "cookie",
        "set-cookie",
        "set_cookie",
        "x-api-key",
        "x_api_key",
        "api_key",
        "apikey",
        "access_token",
        "refresh_token",
        "id_token",
        "bearer_token",
        "secret",
        "client_secret",
        "password",
        "passwd",
        "private_key",
        "session_token",
        "token",
    }
)


def redact_text(text: str, *, extra_paths: tuple[str, ...] = ()) -> str:
    """Redact credentials, auth headers, tokens, and home path hints from text."""
    result = text
    for path in extra_paths:
        if path:
            result = result.replace(path, _REDACTED_HOME)
    if "://" in result:
        result = _URL_CRED_PATTERN.sub(_URL_CRED_REPLACEMENT, result)
    for pattern, replacement in _TEXT_PATTERNS:
        result = pattern.sub(replacement, result)
    return result


def redact_value(value: object, *, extra_paths: tuple[str, ...] = ()) -> object:
    """Recursively redact strings and sensitive keys inside arbitrary structured values."""
    if isinstance(value, str):
        return redact_text(value, extra_paths=extra_paths)
    if isinstance(value, dict):
        typed_dict = cast("dict[object, object]", value)
        return redact_mapping(
            {str(k): v for k, v in typed_dict.items()},
            extra_paths=extra_paths,
        )
    if isinstance(value, list):
        typed_list = cast("list[object]", value)
        return [redact_value(item, extra_paths=extra_paths) for item in typed_list]
    if isinstance(value, tuple):
        typed_tuple = cast("tuple[object, ...]", value)
        return tuple(redact_value(item, extra_paths=extra_paths) for item in typed_tuple)
    return value


def redact_mapping(
    mapping: dict[str, object],
    *,
    extra_paths: tuple[str, ...] = (),
) -> dict[str, object]:
    """Return a copy of mapping with sensitive key values and embedded secrets redacted."""
    redacted: dict[str, object] = {}
    for key, val in mapping.items():
        if key.lower() in _SENSITIVE_KEYS:
            redacted[key] = _REDACTED
        else:
            redacted[key] = redact_value(val, extra_paths=extra_paths)
    return redacted
