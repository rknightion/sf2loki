"""Shared event-shaping helpers used by every source.

Kept source-agnostic (and out of the Loki sink) so Pub/Sub and SOQL sources
produce identically-shaped entries.
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from sf2loki.obs.metrics import Metrics

_log = logging.getLogger(__name__)

# Sampling resolution: keep rates are quantised to 1/10_000 (0.01%), fine enough
# for any realistic volume-control fraction and cheap to compute.
_SAMPLE_BUCKETS = 10_000


def should_keep(row_key: str, rate: float) -> bool:
    """Deterministic keep/drop decision for a row, given a keep *rate* in (0, 1].

    NEVER random: the decision is a pure function of *row_key* (a stable per-row
    identity — a replay_id, record Id, or canonical JSON), so a replay samples
    identically and Loki's byte-identical dedup stays intact. ``rate >= 1.0``
    short-circuits to True (keep everything).
    """
    if rate >= 1.0:
        return True
    bucket = int.from_bytes(hashlib.sha256(row_key.encode()).digest()[:8], "big") % _SAMPLE_BUCKETS
    return bucket < rate * _SAMPLE_BUCKETS


def route_fields(
    payload: Mapping[str, object],
    sm_fields: Sequence[str],
    *,
    omit_nulls: bool = False,
    level_field: str | None = None,
) -> tuple[str, dict[str, str]]:
    """Split a decoded event into a log line and structured metadata.

    The full payload becomes a canonical (sorted-key) JSON line (optionally
    omitting top-level keys whose value is ``None`` when *omit_nulls* is true).
    Any ``sm_fields`` that are present and non-null are promoted to structured
    metadata (stringified). High-cardinality fields therefore never become
    stream labels.

    A ``level`` structured-metadata field is always injected (see
    :func:`derive_level`) so Grafana/Loki colour and filter lines by severity
    instead of falling back to ``unknown``. ``level`` is one of Loki's recognised
    level-field names: its distributor normalises it and copies it into the
    ``detected_level`` metadata Grafana keys off — emitting ``level`` (rather than
    ``detected_level`` directly) is the portable convention and works even where
    Loki's ``discover_log_levels`` is disabled. Metadata only — never added to the
    log line body.
    """
    sm = {k: str(payload[k]) for k in sm_fields if payload.get(k) is not None}
    sm["level"] = derive_level(payload, level_field=level_field)
    line_payload = {k: v for k, v in payload.items() if v is not None} if omit_nulls else payload
    line = json.dumps(line_payload, sort_keys=True, default=str)
    return line, sm


# Salesforce has no single "log level" field. Instead each event type carries
# its own success/failure signal; derive_level maps whichever is present to a
# Grafana-recognised level ("info" / "warn" / "error"), preferring Salesforce's
# own value and only defaulting to "info" when nothing indicates otherwise.
# Fields are an explicit allowlist (checked in priority order) so lookalikes
# such as SessionLevel/SESSION_LEVEL, LoginType, or UserType are never mistaken
# for a severity.
_CUSTOM_LEVEL_MAP: dict[str, str] = {
    "DEBUG": "debug",
    "FINE": "debug",
    "FINER": "debug",
    "FINEST": "debug",
    "INFO": "info",
    "WARN": "warn",
    "WARNING": "warn",
    "ERROR": "error",
    "FATAL": "error",
    "CRITICAL": "error",
    "SEVERE": "error",
}
_SUCCESS_TOKENS: frozenset[str] = frozenset(
    {"s", "success", "successful", "ok", "complete", "completed", "true"}
)
# Values that mean "field is effectively empty" (so it carries no error signal).
_ABSENT_TOKENS: frozenset[str] = frozenset({"", "0", "none", "null", "na", "n/a"})


def _present(payload: Mapping[str, object], key: str) -> str | None:
    """Return the stripped string value of *key* if meaningfully present, else None."""
    value = payload.get(key)
    if value is None:
        return None
    text = str(value).strip()
    return text if text.lower() not in _ABSENT_TOKENS else None


def _http_level(code_text: str) -> str | None:
    """Map an HTTP-style status code to a level, or None if not a 3-digit code."""
    if not code_text.isdigit():
        return None
    code = int(code_text)
    if code >= 500:
        return "error"
    if code >= 400:
        return "warn"
    if 100 <= code < 400:
        return "info"
    return None


def derive_level(payload: Mapping[str, object], *, level_field: str | None = None) -> str:
    """Best-effort severity for an event, as a Grafana-recognised level string.

    Returns ``"error"``, ``"warn"``, ``"info"``, or ``"debug"``. When
    *level_field* is given and holds a recognised severity token, that level is
    returned; otherwise uses Salesforce's own status fields where present
    (explicit exceptions/errors, HTTP status codes, and the various per-type
    S/F status columns) and falls back to ``"info"`` otherwise.
    """
    if level_field is not None:
        raw_level = payload.get(level_field)
        if raw_level is not None:
            mapped = _CUSTOM_LEVEL_MAP.get(str(raw_level).strip().upper())
            if mapped is not None:
                return mapped

    # 1. An explicit exception or error field means it failed server-side.
    for key in ("EXCEPTION_MESSAGE", "EXCEPTION_TYPE", "ERROR_MESSAGE", "ERROR_CODE"):
        if _present(payload, key) is not None:
            return "error"

    # 2. HTTP status code (RestApi / ApiTotalUsage STATUS_CODE).
    code_text = _present(payload, "STATUS_CODE")
    if code_text is not None:
        level = _http_level(code_text)
        if level is not None:
            return level

    # 3. Generic request status (RestApi / API REQUEST_STATUS: "S" / "F").
    request_status = _present(payload, "REQUEST_STATUS")
    if request_status is not None:
        return "info" if request_status.lower() in _SUCCESS_TOKENS else "warn"

    # 4. Login outcome (ELF Login LOGIN_STATUS: "LOGIN_NO_ERROR" vs a failure).
    login_status = _present(payload, "LOGIN_STATUS")
    if login_status is not None:
        return "info" if login_status.upper() == "LOGIN_NO_ERROR" else "warn"

    # 5. Operation status (OneCommerceUsage OPERATION_STATUS) and streaming Status
    #    (e.g. LoginEventStream.Status, free text like "Success" / a failure reason).
    for key in ("OPERATION_STATUS", "Status"):
        status = _present(payload, key)
        if status is not None:
            return "info" if status.lower() in _SUCCESS_TOKENS else "warn"

    return "info"


def promote_labels(payload: Mapping[str, object], label_fields: Sequence[str]) -> dict[str, str]:
    """Promote selected payload fields to (stringified) stream labels.

    Only fields present and non-null are promoted. Callers should pass the
    resulting candidates through :class:`LabelCardinalityGuard` before adding
    any stream identity labels.
    """
    return {k: str(payload[k]) for k in label_fields if payload.get(k) is not None}


class LabelCardinalityGuard:
    """Bound promotion per event type and configured column for one source or run.

    Pass only configured event type/label pairs so the number of tracked pairs
    is bounded by config, not by incoming payloads. Retain the first values
    so an in-process replay cannot move an already emitted row to a new stream.
    """

    def __init__(self, limit: int, *, metrics: Metrics | None = None) -> None:
        self._limit = limit
        self._metrics = metrics
        self._values: dict[tuple[str, str], set[str]] = {}
        self._reported: set[tuple[str, str]] = set()

    def filter(
        self, event_type: str, labels: dict[str, str]
    ) -> tuple[dict[str, str], dict[str, str]]:
        """Return kept stream labels and original values to route to metadata."""
        if self._limit <= 0 or not labels:
            return labels, {}
        kept: dict[str, str] = {}
        demoted: dict[str, str] = {}
        for label, value in labels.items():
            key = (event_type, label)
            seen = self._values.get(key)
            if seen is None:
                seen = self._values[key] = set()
            if value in seen or len(seen) < self._limit:
                seen.add(value)
                kept[label] = value
                continue
            if key not in self._reported:
                self._reported.add(key)
                if self._metrics is not None:
                    self._metrics.label_cardinality_exceeded.labels(
                        event_type=event_type, label=label
                    ).inc()
                _log.error(
                    "EventLogFile type %s column %s exceeded the promoted label limit "
                    "(%d distinct values, limit %d); routing new values to structured metadata. "
                    "Remove it from labels and use structured_metadata_fields instead.",
                    event_type,
                    label,
                    len(seen) + 1,
                    self._limit,
                )
            demoted[label] = value
        return kept, demoted


_TRUNCATION_MARKER = "…[truncated, original {orig} bytes]"


def cap_line(line: str, max_bytes: int) -> tuple[str, bool]:
    """Cap *line* to at most *max_bytes* UTF-8 bytes, returning (line, truncated).

    A non-positive *max_bytes* disables the cap. When the line fits it is
    returned unchanged. Otherwise it is truncated on a UTF-8 character boundary
    (never splitting a multibyte char) and a marker noting the original size is
    appended; the marker is included in the byte budget so the result never
    exceeds *max_bytes*. Idempotent: re-capping an already-capped line is a
    no-op. If the budget is too small to fit even the marker, the line is hard
    cut to *max_bytes* with no marker.
    """
    if max_bytes <= 0:
        return line, False
    encoded = line.encode("utf-8")
    if len(encoded) <= max_bytes:
        return line, False

    marker = _TRUNCATION_MARKER.format(orig=len(encoded))
    marker_bytes = len(marker.encode("utf-8"))
    budget = max_bytes - marker_bytes
    if budget <= 0:
        # Marker won't fit; hard-cut to the limit on a char boundary, no marker.
        return encoded[:max_bytes].decode("utf-8", errors="ignore"), True
    head = encoded[:budget].decode("utf-8", errors="ignore")
    return head + marker, True


def _parse_ts_value(value: object) -> datetime | None:
    """Parse a single timestamp value, or return None if it can't be parsed.

    Accepts epoch-millis (int/float), ISO-8601 strings (with or without a 'Z'
    or offset), and the EventLogFile compact ``yyyyMMddHHmmss.SSS`` format.
    Any naive result is coerced to UTC so callers always get an aware datetime.
    """
    if isinstance(value, int | float):
        return datetime.fromtimestamp(value / 1000, tz=UTC)
    text = str(value)
    try:
        # Do not widen parsing to accept Z as a date/time separator.
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))  # noqa: FURB162
    except ValueError:
        try:
            # ELF legacy TIMESTAMP column, e.g. "20231231130000.000" (UTC).
            dt = datetime.strptime(text, "%Y%m%d%H%M%S.%f")
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt


# Loki (Grafana Cloud) rejects entries more than ~1h older than the newest
# entry in their stream (out-of-order window). A stable fallback older than
# that would make the whole row bounce on the 400 path — dropped entirely,
# which is worse than a duplicate on replay — so it is clamped near now
# instead (fresh-but-nondeterministic is the unavoidable lesser evil there).
_MAX_FALLBACK_AGE = timedelta(hours=1)
_FALLBACK_CLAMP_MARGIN = timedelta(minutes=5)


def extract_timestamp_checked(
    payload: Mapping[str, object],
    field_names: Sequence[str] = ("EventDate", "CreatedDate"),
    *,
    fallback: datetime | None = None,
) -> tuple[datetime, bool]:
    """Like :func:`extract_timestamp`, but reports whether a fallback was used.

    Returns ``(timestamp, used_fallback)`` so call sites can count fallbacks
    (``timestamp_fallbacks`` metric). When no field parses:

    - with a *fallback* (an aware datetime — e.g. the ELF file's CreatedDate or
      the previous poll watermark) the fallback is used, so replayed rows keep
      byte-identical timestamps and dedup in Loki — UNLESS it is older than
      ~1h, in which case it is clamped to now-minus-margin to stay inside
      Loki's out-of-order window (see ``_MAX_FALLBACK_AGE`` above);
    - without one, ingest time is used (the legacy behavior).
    """
    for field_name in field_names:
        value = payload.get(field_name)
        if value is None:
            continue
        parsed = _parse_ts_value(value)
        if parsed is not None:
            return parsed, False

    now = datetime.now(UTC)
    if fallback is None:
        return now, True
    if now - fallback > _MAX_FALLBACK_AGE:
        return now - _FALLBACK_CLAMP_MARGIN, True
    return fallback, True


def extract_timestamp(
    payload: Mapping[str, object],
    field_names: Sequence[str] = ("EventDate", "CreatedDate"),
    fallback: datetime | None = None,
) -> datetime:
    """Best-effort event occurrence time, always timezone-aware (UTC).

    Tries each name in *field_names* in order (default ``EventDate`` then
    ``CreatedDate``; EventLogFile passes ``TIMESTAMP_DERIVED``/``TIMESTAMP``),
    accepting epoch-millis, ISO-8601, or the ELF compact format. When no field
    yields a parseable value, falls back to *fallback* (clamped to Loki's
    out-of-order window) if given, else to ingest time. Use
    :func:`extract_timestamp_checked` when the caller needs to count fallbacks.
    """
    ts, _ = extract_timestamp_checked(payload, field_names, fallback=fallback)
    return ts
