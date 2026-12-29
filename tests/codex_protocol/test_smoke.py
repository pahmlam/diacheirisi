"""Smoke tests for the diacheirisi.codex_protocol subpackage."""

from diacheirisi import codex_protocol


# Verify that diacheirisi.codex_protocol is importable.
def test_codex_protocol_is_importable() -> None:
    assert codex_protocol.__name__ == "diacheirisi.codex_protocol"
