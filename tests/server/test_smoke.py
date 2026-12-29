"""Smoke tests for the diacheirisi.server subpackage."""

from diacheirisi import server


# Verify that diacheirisi.server is importable.
def test_server_is_importable() -> None:
    assert server.__name__ == "diacheirisi.server"
