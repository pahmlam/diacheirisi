"""Shared Pydantic base models, UTC datetime validation, and token count serialization."""

from datetime import UTC, datetime
from typing import Annotated

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, PlainSerializer
from pydantic.alias_generators import to_camel


def _require_utc_datetime(value: datetime) -> datetime:
    """Validate that a datetime is timezone-aware and normalize it to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Datetime must be timezone-aware")
    return value.astimezone(UTC)


def _serialize_token_count(value: int) -> str:
    """Serialize non-negative integer token counts as decimal strings for JSON."""
    # Spec §16.4: keep int64-safe token precision across JSON/JavaScript boundaries.
    return str(value)


UtcDatetime = Annotated[datetime, AfterValidator(_require_utc_datetime)]
TokenCount = Annotated[
    int,
    Field(ge=0),
    PlainSerializer(_serialize_token_count, return_type=str, when_used="json"),
]


class StrictCamelModel(BaseModel):
    """Frozen, strict Pydantic model with camelCase JSON aliases."""

    model_config = ConfigDict(
        frozen=True,
        extra="forbid",
        alias_generator=to_camel,
        populate_by_name=True,
    )
