"""Pure domain dependency ports implemented by outer infrastructure adapters."""

from datetime import datetime
from typing import Protocol

from diacheirisi.schemas.ids import IdPrefix


class ClockPort(Protocol):
    """Port providing timezone-aware UTC timestamps and epoch milliseconds."""

    def now_utc(self) -> datetime:
        """Return the current timezone-aware UTC datetime."""
        ...

    def now_ms(self) -> int:
        """Return the current UTC time in epoch milliseconds."""
        ...


class IdGeneratorPort(Protocol):
    """Port generating prefixed domain identifiers."""

    def new_id(self, prefix: IdPrefix) -> str:
        """Return a new prefixed identifier for the given entity prefix."""
        ...
