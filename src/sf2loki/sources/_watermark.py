"""Convert watermark timestamps for source resumption and commit metrics."""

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


def watermark_metric_seconds(value: str) -> float:
    """Convert a watermark to epoch seconds, falling back to now if unparseable."""
    try:
        dt = watermark_datetime(value)
    except AttributeError, TypeError:
        dt = None
    return (dt if dt is not None else datetime.now(UTC)).timestamp()
