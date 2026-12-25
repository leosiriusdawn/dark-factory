"""Instants as the verify-cache stores and documents keep them: timezone-aware, and ISO-8601 text in a table."""

from __future__ import annotations

from datetime import UTC, datetime


def utc_now() -> datetime:
    return datetime.now(UTC)


def require_aware(where: str, value: datetime | None) -> None:
    """ValueError naming *where* unless *value* is timezone-aware; None is no instant, and passes."""
    if value is not None and value.utcoffset() is None:
        raise ValueError(f'{where} must be timezone-aware, got {value.isoformat()}')


def iso_or_none(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat()


def datetime_or_none(text: str | None) -> datetime | None:
    return None if text is None else datetime.fromisoformat(text)
