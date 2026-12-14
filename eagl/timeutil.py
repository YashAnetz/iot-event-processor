"""Time helpers. Everything stored internally is timezone-aware UTC."""

from __future__ import annotations

from datetime import datetime, timezone


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def to_utc(value: datetime) -> datetime:
    """Normalise a datetime to aware UTC.

    Naive datetimes are interpreted as local time (the same convention as
    ``datetime.astimezone``), so ``datetime.now()`` and ``datetime.now(timezone.utc)``
    refer to the same instant.
    """
    if not isinstance(value, datetime):
        raise TypeError(f"expected datetime, got {type(value).__name__}")
    return value.astimezone(timezone.utc)
