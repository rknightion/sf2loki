"""Row shaping and timestamp parsing shared by live and backfilled EventLogFiles."""

from __future__ import annotations

import json
from contextlib import suppress
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from sf2loki.model import LogEntry
from sf2loki.shaping import extract_timestamp_checked, promote_labels, route_fields

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from sf2loki.model import CheckpointToken
    from sf2loki.shaping import LabelCardinalityGuard

CHECKPOINT_WATERMARK_FIELD = "last_created"


def parse_created(value: str) -> datetime | None:
    """Parse an ELF CreatedDate, reading a missing offset as UTC, or return None."""
    for fmt in ("%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%dT%H:%M:%S%z"):
        with suppress(ValueError):
            parsed = datetime.strptime(value, fmt)
            break
    else:
        try:
            # Do not widen parsing to accept Z as a date/time separator.
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))  # noqa: FURB162
        except ValueError:
            return None
    # strptime can return a naive datetime even with %z on Python 3.15.
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _is_valid_watermark(value: str) -> bool:
    # Match the parser used by to_soql_datetime_literal, including the UTC
    # conversion for offset timestamps near datetime's representable bounds.
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))  # noqa: FURB162
        if dt.tzinfo is not None:
            dt.astimezone(UTC)
    except ValueError, OverflowError:
        return False
    return True


def parse_checkpoint(raw: str) -> tuple[str, dict[str, object]] | None:
    """Validate the shared watermark; callers decode their own id window.

    Keep the original timestamp spelling for CreatedDate boundary comparisons.
    A bare timestamp (e.g. from ``state set``) carries no ids.
    """
    try:
        parsed = json.loads(raw)
    except ValueError, RecursionError:
        return (raw, {}) if _is_valid_watermark(raw) else None
    if not isinstance(parsed, dict):
        return None
    since = parsed.get(CHECKPOINT_WATERMARK_FIELD)
    if not isinstance(since, str) or not _is_valid_watermark(since):
        return None
    return since, parsed


def shape_row(
    row: dict[str, str],
    *,
    event_type: str,
    timestamp_column: str,
    created: datetime | None,
    sm_fields: Sequence[str],
    label_fields: Sequence[str],
    label_guard: LabelCardinalityGuard,
    checkpoint: CheckpointToken,
    static_labels: Mapping[str, str] | None = None,
) -> tuple[LogEntry, bool]:
    """Shape a redacted CSV row and report whether its timestamp fell back."""
    # The file CreatedDate is stable across replays. The timestamp helper clamps
    # older fallbacks when needed to keep them inside Loki's out-of-order window.
    ts, used_fallback = extract_timestamp_checked(
        row, field_names=(timestamp_column, "TIMESTAMP"), fallback=created
    )
    line, sm = route_fields(row, sm_fields)
    labels, demoted = label_guard.filter(event_type, promote_labels(row, label_fields))
    sm.update(demoted)
    if static_labels:
        labels.update(static_labels)
    # ELF identity wins over both promoted columns and static labels.
    labels.update(source="eventlogfile", event_type=event_type)
    entry = LogEntry(
        timestamp=ts,
        labels=labels,
        line=line,
        structured_metadata=sm,
        checkpoint=checkpoint,
    )
    return entry, used_fallback
