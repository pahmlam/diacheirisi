"""Smoke tests for the diacheirisi.codex_adapter subpackage."""

from diacheirisi import codex_adapter


# Verify that diacheirisi.codex_adapter is importable.
def test_codex_adapter_is_importable() -> None:
    assert codex_adapter.__name__ == "diacheirisi.codex_adapter"
