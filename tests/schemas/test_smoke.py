"""Smoke tests for the diacheirisi.schemas subpackage."""

from diacheirisi import schemas


# Verify that diacheirisi.schemas is importable.
def test_schemas_is_importable() -> None:
    assert schemas.__name__ == "diacheirisi.schemas"
