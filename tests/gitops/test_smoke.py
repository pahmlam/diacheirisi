"""Smoke tests for the diacheirisi.gitops subpackage."""

from diacheirisi import gitops


# Verify that diacheirisi.gitops is importable.
def test_gitops_is_importable() -> None:
    assert gitops.__name__ == "diacheirisi.gitops"
