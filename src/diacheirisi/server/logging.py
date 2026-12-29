"""Structured JSON logging configuration with automatic secret redaction."""

from __future__ import annotations

import logging
from typing import cast

import structlog

from diacheirisi.core.redaction import redact_mapping


def _redact_event_dict(
    _logger: object,
    _method_name: str,
    event_dict: dict[str, object],
) -> dict[str, object]:
    """Redact credentials, tokens, cookies, and home path hints from log records."""
    return redact_mapping(event_dict)


def configure_logging(*, level: int = logging.INFO) -> None:
    """Configure structlog to emit JSON lines with secret redaction and UTC timestamps."""
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            cast("structlog.types.Processor", _redact_event_dict),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(level),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=False,
    )
