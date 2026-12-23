"""Read the timestamps that the SOQL-polled sources store as watermarks."""

from __future__ import annotations

from datetime import UTC, datetime


def watermark_datetime(value: str) -> datetime | None:
    """Parse a watermark string to an aware datetime, or None if unparseable."""
    if not value:
        return None
    try:
        # Do not widen parsing to accept Z as a date/time separator.
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))  # noqa: FURB162
    except ValueError:
        return None
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
