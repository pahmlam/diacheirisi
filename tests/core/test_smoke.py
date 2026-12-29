"""Smoke tests for the diacheirisi.core subpackage."""

from diacheirisi import core


# Verify that diacheirisi.core is importable.
def test_core_is_importable() -> None:
    assert core.__name__ == "diacheirisi.core"
