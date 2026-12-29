"""Smoke tests for the diacheirisi.store subpackage."""

from diacheirisi import store


# Verify that diacheirisi.store is importable.
def test_store_is_importable() -> None:
    assert store.__name__ == "diacheirisi.store"
