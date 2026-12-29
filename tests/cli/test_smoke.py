"""Smoke tests for the diacheirisi.cli subpackage."""

from diacheirisi import cli


# Verify that diacheirisi.cli is importable.
def test_cli_is_importable() -> None:
    assert cli.__name__ == "diacheirisi.cli"
