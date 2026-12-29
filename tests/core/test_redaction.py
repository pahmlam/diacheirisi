"""Tests for secret, credential, and sensitive path redaction."""

from typing import cast

from diacheirisi.core.redaction import redact_mapping, redact_text, redact_value


# Verify redact_text scrubs bearer tokens, provider keys, embedded URL passwords, and home paths.
def test_redact_text_scrubs_tokens_headers_and_home_paths() -> None:
    raw = (
        "Authorization: Bearer secret_jwt_token_12345\n"
        "Cookie: session=abc123\n"
        "https://alice:hunter2@git.example.com/repo.git\n"
        "sk-proj-abcdefghijklmnopqrstuvwxyz123456\n"
        "ghp_1234567890abcdefghijklmnopqr\n"
        "AKIA1234567890ABCDEF\n"
        "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.signature123456\n"
        "/home/alice/project /Users/bob/work C:\\Users\\carol\\repo"
    )
    redacted = redact_text(raw, extra_paths=("/custom/secret/root",))
    assert "secret_jwt_token_12345" not in redacted
    assert "session=abc123" not in redacted
    assert "hunter2" not in redacted
    assert "sk-proj-" not in redacted
    assert "ghp_" not in redacted
    assert "AKIA1234567890ABCDEF" not in redacted
    assert "eyJhbGciOiJIUzI1NiJ9" not in redacted
    assert "/home/alice" not in redacted
    assert "/Users/bob" not in redacted
    assert "C:\\Users\\carol" not in redacted
    assert "[REDACTED]" in redacted
    assert "<HOME>" in redacted


# Verify redact_mapping and redact_value recursively mask sensitive keys without mutating inputs.
def test_redact_mapping_masks_sensitive_keys_recursively() -> None:
    original: dict[str, object] = {
        "token": "top-secret",
        "nested": {
            "api_key": "raw-api-key",
            "path": "/home/dev/repo",
            "items": ["Bearer abcdef123456", ("ok", {"password": "pw"})],
        },
        "safe": "visible",
    }
    redacted = redact_mapping(original)
    assert original["token"] == "top-secret"
    assert redacted["token"] == "[REDACTED]"

    nested_obj = redacted["nested"]
    assert isinstance(nested_obj, dict)
    nested = cast("dict[str, object]", nested_obj)
    assert nested["api_key"] == "[REDACTED]"
    assert nested["path"] == "<HOME>/repo"
    items_obj = nested["items"]
    assert isinstance(items_obj, list)
    items = cast("list[object]", items_obj)
    assert "abcdef123456" not in str(items[0])
    assert isinstance(items[1], tuple)
    pair = cast("tuple[object, object]", items[1])
    assert pair[1] == {"password": "[REDACTED]"}
    assert redact_value(42) == 42
