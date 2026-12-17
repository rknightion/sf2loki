"""`sf2loki backfill`: one-shot historical EventLogFile backfill into Loki.

Resumable and safe to run alongside the daemon: uses the configured state
backend with a separate checkpoint document and a ``backfill:`` key namespace.
Solves Loki's out-of-order window with distinct ``backfill="true"`` streams (default) or
ingest-time timestamps with the true event time in structured metadata.

Checkpoint format (JSON, per ``backfill:{interval}:{event_type}`` key —
``backfill:org={name}:{interval}:{event_type}`` when backfilling a named org
in a multi-org config, see ``_backfill_checkpoint_key``):
``{"last_created": "<iso CreatedDate>", "done_ids": ["<file id>", ...]}``.
Unlike the daemon's carried-ids window (which must survive an unbounded
polling loop), a backfill run processes a bounded window once, so ``done_ids``
is simply every file id already pushed AT ``last_created`` — files with a
CreatedDate strictly newer than the watermark are always new; a re-listed
file at exactly the watermark boundary is skipped only if its id is in
``done_ids``. A file that yields zero rows to push (empty CSV, or every row
filtered out) never advances the checkpoint — mirrors the daemon's own
"nothing to lose, safe to re-list" behavior (see eventlogfile_source.py).

Files are pushed oldest first by ``(CreatedDate, Id)``, regardless of download
completion order. A sliding window holds at most ``concurrency`` spooled
files (8 MiB per spool before rollover to disk), including the file being
pushed. Prefetch reads only the first row; remaining rows are shaped into
one batch at a time, with at most one entry carried across a byte boundary.
Label mode sorts timestamps within each batch, not across an entire file;
Loki's out-of-order window must cover any regression between batches.
Ingest timestamps remain monotonic across batches. Each event type is listed
in pages until a short page or the ``until`` cutoff exhausts the window.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import sys
import time
from collections import deque
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from contextlib import AsyncExitStack, aclosing
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any, cast

import httpx

# Reuse the daemon's label policy rather than duplicating it. app does not import backfill.
from sf2loki.app import build_static_labels, deployment_static_labels
from sf2loki.auth.jwt_auth import AuthError, TokenProvider
from sf2loki.config import (
    EVENT_TYPE_WILDCARD,
    Config,
    ConfigError,
    EventLogFileTypeConfig,
    LokiConfig,
    StateConfig,
)
from sf2loki.deadletter import build_writer
from sf2loki.model import Batch, CheckpointToken, LogEntry
from sf2loki.obs.logging import get_logger
from sf2loki.obs.metrics import Metrics, record_entries_dropped
from sf2loki.salesforce.eventlogfile_client import (
    EventLogFileClient,
    EventLogFileError,
    EventLogFileMeta,
)
from sf2loki.shaping import (
    LabelCardinalityGuard,
    extract_timestamp_checked,
    promote_labels,
    route_fields,
)
from sf2loki.sinks.base import PermanentSinkError, RetryableSinkError
from sf2loki.sinks.loki.sink import CappedLokiEntryRejected, LokiSink
from sf2loki.sources.eventlogfile_source import _parse_checkpoint
from sf2loki.state import build_store
from sf2loki.state.base import CheckpointStore
from sf2loki.transforms import compile_rules

log = get_logger(__name__)

_LOG_PREFIX = "sf2loki backfill"

# Same bad-config exit code as the CLI's other entry points.
_CONFIG_ERROR_EXIT_CODE = 2

# Same shared-client timeout as the daemon (app.py._HTTP_TIMEOUT) — large ELF
# blobs and slow Loki pushes churn as transport errors under httpx's 5s default.
_HTTP_TIMEOUT = httpx.Timeout(connect=10.0, read=30.0, write=30.0, pool=30.0)

# Our own retry loop on top of LokiSink's internal (tenacity) retries — this is
# a foreground CLI, not a daemon, so a persistently-failing sink aborts the
# whole run loudly instead of retrying forever.
_RETRY_BACKOFF_BASE = 1.0
_RETRY_BACKOFF_MAX = 30.0
_MAX_CONSECUTIVE_PUSH_FAILURES = 10

# Guard thresholds (module docstring / issue #23).
_RETENTION_WARN_AGE = timedelta(days=30)
_LOKI_OOO_WARN_AGE = timedelta(days=7)


def parse_backfill_date(value: str) -> datetime:
    """Parse a YYYY-MM-DD CLI argument into an aware UTC midnight datetime."""
    try:
        d = date.fromisoformat(value)
    except ValueError:
        raise ValueError(f"invalid date {value!r} (expected YYYY-MM-DD)") from None
    return datetime(d.year, d.month, d.day, tzinfo=UTC)


# A row filter takes a downloaded CSV row and returns the (possibly mutated)
# row to ship, or None to skip it entirely. run_backfill wires this to the
# same transforms engine the daemon's EventLogFile source uses.
RowFilter = Callable[[dict[str, str]], dict[str, Any] | None]


def _apply_row_filters(row: dict[str, str]) -> dict[str, Any] | None:
    """Default row filter: identity (used when no transforms are configured)."""
    return row


def _parse_created(created_date: str) -> datetime | None:
    """Parse a Salesforce CreatedDate literal to an aware datetime, or None.

    Mirrors ``eventlogfile_source._parse_created`` (kept local rather than
    imported since that module is owned by another lane): handles both the
    SOQL ``+0000`` offset form and an ISO ``Z`` form (echoed back from a
    checkpoint).
    """
    for fmt in ("%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%dT%H:%M:%S%z"):
        try:
            return datetime.strptime(created_date, fmt)
        except ValueError:
            continue
    try:
        # Do not widen parsing to accept Z as a date/time separator.
        parsed = datetime.fromisoformat(created_date.replace("Z", "+00:00"))  # noqa: FURB162
    except ValueError:
        return None
    # Match SOQL literal conversion for operator-entered timestamps with no offset.
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


# Sentinel for an unparseable CreatedDate when sorting/filtering — sorts first
# (oldest) rather than crashing, and never accidentally satisfies `< until`
# comparisons against a real cutoff in a way that hides the file (it does
# satisfy `< until` for any real `until`, but an unparseable CreatedDate is a
# Salesforce data anomaly outside this module's ability to reason about).
_UNPARSEABLE_SENTINEL = datetime.min.replace(tzinfo=UTC)


def _since_literal(dt: datetime) -> str:
    """Format an aware datetime as the ``since`` literal EventLogFileClient expects."""
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


class _IngestClock:
    """Monotonically increasing timestamp source for ``--ingest-timestamps`` mode.

    Ticks by one microsecond per call so pushed timestamps never regress
    regardless of concurrent download completion order (rows are always
    shaped and ticked from the single-threaded main flow, in file/row order).
    """

    def __init__(self, start: datetime) -> None:
        self._next = start

    def next(self) -> datetime:
        ts = self._next
        self._next = self._next + timedelta(microseconds=1)
        return ts


@dataclass
class _RunStats:
    """Accumulated counters for the end-of-run summary."""

    files_processed: int = 0
    rows_attempted: int = 0
    rows_disposed: int = 0  # Acknowledged or permanently dropped in completed chunks.
    bytes_attempted: int = 0
    api_calls: int = 0


@dataclass
class _TypeCursor:
    """In-memory view of a per-event-type checkpoint, advanced as files succeed."""

    last_created: str | None
    done_ids: list[str] = field(default_factory=list)

    def advance(self, file_meta: EventLogFileMeta) -> None:
        if self.last_created == file_meta.created_date:
            if file_meta.id not in self.done_ids:
                self.done_ids.append(file_meta.id)
        else:
            self.last_created = file_meta.created_date
            self.done_ids = [file_meta.id]

    def serialize(self) -> str:
        return json.dumps(
            {"last_created": self.last_created, "done_ids": self.done_ids}, sort_keys=True
        )


def _dropped_from_metrics(metrics: Metrics) -> int:
    """Sum all drop series from this run's private metrics instance.

    LokiSink counts rejected entries during a split without raising to the
    caller. Its counts and backfill's own counts go to the same instrument.
    """
    return int(metrics.registry.sum_samples("sf2loki_loki_entries_dropped_total"))


def _warn_retention(since: datetime, ingest_timestamps: bool) -> None:
    """Warn on stderr when the requested window risks ELF retention or Loki rejects."""
    age = datetime.now(UTC) - since
    if age > _RETENTION_WARN_AGE:
        msg = (
            f"{_LOG_PREFIX}: --since is {age.days}d in the past, beyond ELF retention "
            "with the add-on; free tier keeps 1 day"
        )
        print(msg, file=sys.stderr)
    if not ingest_timestamps and age > _LOKI_OOO_WARN_AGE:
        msg = (
            f"{_LOG_PREFIX}: --since is {age.days}d in the past; Loki's "
            "reject_old_samples_max_age default is 168h (7d) — raise it or use "
            "--ingest-timestamps"
        )
        print(msg, file=sys.stderr)


async def _resolve_event_types(
    cfg: Config,
    client: EventLogFileClient,
    event_types: list[str] | None,
    interval: str,
) -> list[str] | None:
    """Resolve ELF EventTypes, or return None if discovery failed."""
    if event_types != [EVENT_TYPE_WILDCARD]:
        if event_types:
            return list(dict.fromkeys(event_types))
        configured = [
            t.name for t in cfg.sources.eventlogfile.event_types if t.name != EVENT_TYPE_WILDCARD
        ]
        if configured:
            return list(dict.fromkeys(configured))
    try:
        return await client.list_event_types(interval)
    except EventLogFileError as exc:
        print(f"{_LOG_PREFIX}: EventType discovery failed: {exc}", file=sys.stderr)
        return None


def _resolve_type_overrides(cfg: Config, event_type: str) -> tuple[Sequence[str], Sequence[str]]:
    """Per-type structured-metadata/label overrides, mirroring EventLogFileSource."""
    type_cfg: EventLogFileTypeConfig | None = next(
        (t for t in cfg.sources.eventlogfile.event_types if t.name == event_type), None
    )
    sm_fields = (
        type_cfg.structured_metadata_fields
        if type_cfg is not None and type_cfg.structured_metadata_fields is not None
        else cfg.sink.loki.structured_metadata_fields
    )
    label_fields = type_cfg.labels if type_cfg is not None else []
    return sm_fields, label_fields


def _shape_row(
    raw_row: dict[str, str],
    *,
    event_type: str,
    key: str,
    created: datetime | None,
    timestamp_column: str,
    sm_fields: Sequence[str],
    label_fields: Sequence[str],
    static_labels: Mapping[str, str],
    ingest_timestamps: bool,
    ingest_clock: _IngestClock,
    row_filter: RowFilter,
    label_guard: LabelCardinalityGuard,
) -> LogEntry | None:
    """Filter and shape a single CSV row, preserving true event time in either mode."""
    row = row_filter(dict(raw_row))
    if row is None:
        return None
    line, sm = route_fields(row, sm_fields)
    promoted, demoted = label_guard.filter(event_type, promote_labels(row, label_fields))
    sm.update(demoted)
    labels: dict[str, str] = {
        **promoted,
        **static_labels,
        "source": "eventlogfile",
        "event_type": event_type,
    }
    ts, _ = extract_timestamp_checked(
        row, field_names=(timestamp_column, "TIMESTAMP"), fallback=created
    )
    if ingest_timestamps:
        sm = {**sm, "event_time": ts.isoformat()}
        ts = ingest_clock.next()
    else:
        labels["backfill"] = "true"
    return LogEntry(
        timestamp=ts,
        labels=labels,
        line=line,
        structured_metadata=sm,
        checkpoint=CheckpointToken(key=key, value=""),
    )


async def _push_with_retry(sink: LokiSink, batch: Batch, metrics: Metrics) -> bool:
    """Push *batch*, retrying RetryableSinkError with capped backoff.

    Returns True once the batch is disposed of — either pushed, or
    permanently rejected (dropped + counted, see PermanentSinkError). Returns
    False when the run must abort: :data:`_MAX_CONSECUTIVE_PUSH_FAILURES`
    straight RetryableSinkErrors, each already having exhausted LokiSink's own
    internal retry budget.
    """
    backoff = _RETRY_BACKOFF_BASE
    failures = 0
    while True:
        try:
            await sink.push(batch)
        except RetryableSinkError as exc:
            failures += 1
            log.warning("backfill: loki push failed, retrying", attempt=failures, error=str(exc))
            if failures >= _MAX_CONSECUTIVE_PUSH_FAILURES:
                msg = (
                    f"{_LOG_PREFIX}: aborting after {failures} consecutive Loki push "
                    f"failures: {exc}"
                )
                log.error(msg)
                print(msg, file=sys.stderr)
                return False
            await asyncio.sleep(min(backoff, _RETRY_BACKOFF_MAX))
            backoff = min(backoff * 2, _RETRY_BACKOFF_MAX)
            continue
        except PermanentSinkError as exc:
            if isinstance(exc, CappedLokiEntryRejected):
                await sink.capture_drop([exc.entry], exc.reason, truncated={id(exc.entry)})
            else:
                await sink.capture_drop(batch.entries, exc.reason)
            record_entries_dropped(metrics, batch.entries, exc.reason)
            log.error(
                "backfill: dropping undeliverable batch",
                entries=len(batch.entries),
                reason=exc.reason,
                error=str(exc),
            )
            return True
        else:
            return True


async def _prime_download(
    rows: AsyncGenerator[dict[str, str]], stats: _RunStats
) -> dict[str, str] | None:
    """Fetch the body to the spool and read just its first row, if any."""
    stats.api_calls += 1
    return await anext(rows, None)


async def _process_file(
    *,
    file_meta: EventLogFileMeta,
    rows: AsyncGenerator[dict[str, str]],
    first_row: dict[str, str] | None,
    event_type: str,
    key: str,
    cfg: Config,
    sink: LokiSink,
    store: CheckpointStore,
    metrics: Metrics,
    sm_fields: Sequence[str],
    label_fields: Sequence[str],
    static_labels: Mapping[str, str],
    ingest_timestamps: bool,
    ingest_clock: _IngestClock,
    stats: _RunStats,
    cursor: _TypeCursor,
    label_guard: LabelCardinalityGuard,
    row_filter: RowFilter = _apply_row_filters,
) -> bool:
    """Shape, batch, and push one file's rows; commit its checkpoint on success.

    Returns False only when a push had to abort the whole run (retries
    exhausted) — everything else (including permanently-dropped rows) is
    still a "success" from this file's point of view: it was disposed of and
    the checkpoint can safely advance past it.
    """

    async def push_chunk(chunk: list[LogEntry], size: int) -> bool:
        if not ingest_timestamps:
            chunk.sort(key=lambda entry: entry.timestamp)
        stats.rows_attempted += len(chunk)
        stats.bytes_attempted += size
        if not await _push_with_retry(sink, Batch(entries=chunk), metrics):
            return False
        stats.rows_disposed += len(chunk)
        return True

    created = _parse_created(file_meta.created_date)
    batch_cfg = cfg.sink.loki.batch
    max_bytes = batch_cfg.max_bytes
    max_entries = batch_cfg.max_entries
    if max_bytes <= 0 and max_entries <= 0:
        max_entries = 1  # Never accumulate a whole file if both limits are disabled.

    row = first_row
    chunk: list[LogEntry] = []
    size = 0
    pushed = False
    while row is not None:
        entry = _shape_row(
            row,
            event_type=event_type,
            key=key,
            created=created,
            timestamp_column=cfg.sources.eventlogfile.timestamp_column,
            sm_fields=sm_fields,
            label_fields=label_fields,
            static_labels=static_labels,
            ingest_timestamps=ingest_timestamps,
            ingest_clock=ingest_clock,
            row_filter=row_filter,
            label_guard=label_guard,
        )
        if entry is not None:
            entry_bytes = len(entry.line.encode("utf-8"))
            if chunk and max_bytes > 0 and size + entry_bytes > max_bytes:
                if not await push_chunk(chunk, size):
                    return False
                pushed = True
                chunk, size = [], 0
            chunk.append(entry)
            size += entry_bytes
            # An oversized entry goes alone, leaving the sink's line handling intact.
            if (0 < max_entries <= len(chunk)) or (0 < max_bytes <= size):
                if not await push_chunk(chunk, size):
                    return False
                pushed = True
                chunk, size = [], 0
        row = await anext(rows, None)

    if chunk and not await push_chunk(chunk, size):
        return False
    stats.files_processed += 1
    if pushed or chunk:
        # Commit only after the iterator has reached EOF and all batches are disposed of.
        cursor.advance(file_meta)
        await store.commit(key, cursor.serialize())
    return True


# Outcomes for one event type's listing page (see _process_event_type).
_CONTINUE = "continue"  # keep listing further pages for this type
_STOP_TYPE = "stop_type"  # non-fatal: give up on this type, move to the next
_ABORT_RUN = "abort_run"  # fatal: push retries exhausted, exit the whole run


def _backfill_checkpoint_key(interval: str, event_type: str, org_name: str = "") -> str:
    """Checkpoint key for one (interval, event_type), namespaced per org.

    An empty ``org_name`` (single-org / legacy mode, see ``config.resolved_orgs``)
    keeps the pre-multi-org unprefixed key ``backfill:{interval}:{event_type}``
    bit-identical. A non-empty org name yields
    ``backfill:org={name}:{interval}:{event_type}`` so two orgs backfilling the
    same interval/event-type against the same state file never share a
    watermark (issue #40) — mirroring ``state/org_view.org_prefix``, but with
    the org component nested inside the ``backfill:`` namespace rather than
    wrapping the whole key, since a backfill run's state file only ever holds
    ``backfill:`` keys.
    """
    if not org_name:
        return f"backfill:{interval}:{event_type}"
    return f"backfill:org={org_name}:{interval}:{event_type}"


async def _process_files(
    files: list[EventLogFileMeta],
    *,
    event_type: str,
    key: str,
    cfg: Config,
    client: EventLogFileClient,
    sink: LokiSink,
    store: CheckpointStore,
    metrics: Metrics,
    sm_fields: Sequence[str],
    label_fields: Sequence[str],
    static_labels: Mapping[str, str],
    ingest_timestamps: bool,
    ingest_clock: _IngestClock,
    concurrency: int,
    stats: _RunStats,
    cursor: _TypeCursor,
    label_guard: LabelCardinalityGuard,
    row_filter: RowFilter = _apply_row_filters,
) -> str:
    """Download (bounded concurrency) and push *files* in order; return an outcome."""
    remaining = iter(files)
    window: deque[
        tuple[EventLogFileMeta, AsyncGenerator[dict[str, str]], asyncio.Task[dict[str, str] | None]]
    ] = deque()

    def start_download(file_meta: EventLogFileMeta) -> None:
        # The concrete client's download is an async generator owning the spool.
        rows = cast("AsyncGenerator[dict[str, str]]", client.download(file_meta))
        task = asyncio.create_task(_prime_download(rows, stats))
        window.append((file_meta, rows, task))

    try:
        for _ in range(max(1, concurrency)):
            file_meta = next(remaining, None)
            if file_meta is None:
                break
            start_download(file_meta)

        while window:
            file_meta, rows, task = window[0]
            try:
                ok = await _process_file(
                    file_meta=file_meta,
                    rows=rows,
                    first_row=await task,
                    event_type=event_type,
                    key=key,
                    cfg=cfg,
                    sink=sink,
                    store=store,
                    metrics=metrics,
                    sm_fields=sm_fields,
                    label_fields=label_fields,
                    static_labels=static_labels,
                    ingest_timestamps=ingest_timestamps,
                    ingest_clock=ingest_clock,
                    stats=stats,
                    cursor=cursor,
                    label_guard=label_guard,
                    row_filter=row_filter,
                )
            except EventLogFileError as exc:
                msg = f"{_LOG_PREFIX}: download of {file_meta.id} ({event_type}) failed: {exc}"
                log.error(msg)
                print(msg, file=sys.stderr)
                return _STOP_TYPE
            if not ok:
                return _ABORT_RUN

            await rows.aclose()
            window.popleft()
            del rows, task  # Drop the task's first-row result before starting a replacement.
            next_file = next(remaining, None)
            if next_file is not None:
                start_download(next_file)
        return _CONTINUE
    finally:
        for _, _, task in window:
            if not task.done():
                task.cancel()
        if window:
            # Settle readers (including failed prefetches) before closing their generators.
            await asyncio.gather(*(task for _, _, task in window), return_exceptions=True)
        for _, rows, _ in window:
            await rows.aclose()


async def _load_type_cursor(
    store: CheckpointStore, interval: str, event_type: str, org_name: str, legacy_fallback: bool
) -> tuple[str, _TypeCursor]:
    key = _backfill_checkpoint_key(interval, event_type, org_name)
    load_key = key
    raw = await store.load(load_key)
    if raw is None and org_name and legacy_fallback:
        # Transparent migration, mirroring state/org_view.py's OrgCheckpointView:
        # the first configured org falls back to the pre-existing unprefixed
        # legacy key on a load miss. `key` (already the prefixed form) is what
        # gets committed below, so the next commit completes the migration.
        load_key = f"backfill:{interval}:{event_type}"
        raw = await store.load(load_key)
    checkpoint = _parse_checkpoint(raw) if raw is not None else None
    cursor = _TypeCursor(last_created=None)
    if checkpoint is not None:
        last_created, parsed = checkpoint
        raw_ids = parsed.get("done_ids")
        cursor = _TypeCursor(
            last_created=last_created,
            done_ids=[str(i) for i in raw_ids] if isinstance(raw_ids, list) else [],
        )
    elif raw is not None:
        msg = (
            f"{_LOG_PREFIX}: invalid checkpoint {load_key}; restarting this type from --since "
            "without completed ids. Check the backfill state file if this repeats"
        )
        print(msg, file=sys.stderr)
    return key, cursor


async def _list_pages(
    client: EventLogFileClient,
    event_type: str,
    interval: str,
    page_size: int,
    since: datetime,
    until: datetime | None,
    cursor: _TypeCursor,
) -> AsyncGenerator[list[EventLogFileMeta]]:
    # Seed listing progress from the saved checkpoint, but don't advance it.
    # Listings include their lower bound, so remember which IDs were already
    # seen there. An empty CSV (or a preview) never advances durable progress.
    lower = _since_literal(since)
    lower_date = since
    seen: set[str] = set()
    if cursor.last_created is not None:
        saved = _parse_created(cursor.last_created)
        if saved is not None and saved >= since:
            lower = cursor.last_created
            lower_date = saved
            seen.update(cursor.done_ids)

    while True:
        raw_files = await client.list_files(event_type, interval, lower, page_size)
        if not raw_files:
            return

        ordered = sorted(
            ((_parse_created(f.created_date) or _UNPARSEABLE_SENTINEL, f) for f in raw_files),
            key=lambda item: (item[0], item[1].id),
        )
        if until is not None and ordered[0][0] >= until:
            return
        last_date, last_file = ordered[-1]
        files = [
            f
            for created, f in ordered
            if (until is None or created < until) and not (created == lower_date and f.id in seen)
        ]
        if files:
            yield files
        if len(raw_files) < page_size or (until is not None and last_date >= until):
            return
        if last_date <= lower_date:
            # A full page at one CreatedDate cannot advance an inclusive query.
            raise EventLogFileError(
                f"a full page ({page_size} files) shares one CreatedDate boundary; "
                "increase sources.eventlogfile.page_size to fully list this window"
            )
        lower = last_file.created_date
        lower_date = last_date
        seen = {f.id for created, f in ordered if created == last_date}


async def _process_event_type(
    *,
    event_type: str,
    cfg: Config,
    client: EventLogFileClient,
    sink: LokiSink,
    store: CheckpointStore,
    metrics: Metrics,
    since: datetime,
    until: datetime | None,
    interval: str,
    ingest_timestamps: bool,
    concurrency: int,
    static_labels: Mapping[str, str],
    ingest_clock: _IngestClock,
    stats: _RunStats,
    label_guard: LabelCardinalityGuard,
    row_filter: RowFilter = _apply_row_filters,
    org_name: str = "",
    legacy_fallback: bool = False,
) -> bool:
    """Backfill one EventType; return False only if delivery must abort the run."""
    key, cursor = await _load_type_cursor(store, interval, event_type, org_name, legacy_fallback)
    sm_fields, label_fields = _resolve_type_overrides(cfg, event_type)
    try:
        async with aclosing(
            _list_pages(
                client,
                event_type,
                interval,
                cfg.sources.eventlogfile.page_size,
                since,
                until,
                cursor,
            )
        ) as pages:
            async for files in pages:
                outcome = await _process_files(
                    files,
                    event_type=event_type,
                    key=key,
                    cfg=cfg,
                    client=client,
                    sink=sink,
                    store=store,
                    metrics=metrics,
                    sm_fields=sm_fields,
                    label_fields=label_fields,
                    static_labels=static_labels,
                    ingest_timestamps=ingest_timestamps,
                    ingest_clock=ingest_clock,
                    concurrency=concurrency,
                    stats=stats,
                    cursor=cursor,
                    label_guard=label_guard,
                    row_filter=row_filter,
                )
                if outcome != _CONTINUE:
                    return outcome == _STOP_TYPE
    except EventLogFileError as exc:
        print(f"{_LOG_PREFIX}: listing {event_type} stopped: {exc}", file=sys.stderr)
    return True


@dataclass
class _PreviewEstimate:
    files: int = 0
    source_csv_bytes: int = 0
    earliest_created: datetime | None = None
    latest_created: datetime | None = None

    def add(
        self, files: int, source_csv_bytes: int, earliest: datetime | None, latest: datetime | None
    ) -> None:
        self.files += files
        self.source_csv_bytes += source_csv_bytes
        if earliest is not None and (
            self.earliest_created is None or earliest < self.earliest_created
        ):
            self.earliest_created = earliest
        if latest is not None and (self.latest_created is None or latest > self.latest_created):
            self.latest_created = latest

    def report(self) -> dict[str, int | str | None]:
        return {
            "files": self.files,
            "source_csv_bytes": self.source_csv_bytes,
            "api_calls_if_run": self.files,
            "earliest_created": self.earliest_created.isoformat()
            if self.earliest_created
            else None,
            "latest_created": self.latest_created.isoformat() if self.latest_created else None,
        }


_PREVIEW_NOTES = (
    (
        "Source CSV bytes (LogFileLength) are only a proxy for pushed bytes. Backfill encodes rows "
        "as JSON with labels and structured metadata; transforms can change or remove rows."
    ),
    (
        "One blob GET per file, excluding retries, authentication and listing. Preview itself "
        "uses Salesforce listing calls but makes no blob GETs or Loki writes."
    ),
    "Backfill does not apply per-type sampling and is not bounded by sink.loki.egress.",
)


async def _preview_backfill(
    client: EventLogFileClient,
    store: CheckpointStore,
    event_types: list[str] | None,
    *,
    interval: str,
    since: datetime,
    until: datetime | None,
    page_size: int,
    org_name: str,
    legacy_fallback: bool,
    json_output: bool,
) -> int:
    complete = event_types is not None
    estimates = {}
    total = _PreviewEstimate()
    for event_type in event_types or []:
        _, cursor = await _load_type_cursor(store, interval, event_type, org_name, legacy_fallback)
        estimate = _PreviewEstimate()
        try:
            async for files in _list_pages(
                client, event_type, interval, page_size, since, until, cursor
            ):
                for meta in files:
                    created = _parse_created(meta.created_date)
                    created_utc = created.astimezone(UTC) if created is not None else None
                    estimate.add(1, meta.length, created_utc, created_utc)
        except AuthError:
            print(
                f"{_LOG_PREFIX}: listing {event_type} stopped: Salesforce authentication failed",
                file=sys.stderr,
            )
            complete = False
        except EventLogFileError as exc:
            print(f"{_LOG_PREFIX}: listing {event_type} stopped: {exc}", file=sys.stderr)
            complete = False
        estimates[event_type] = estimate.report()
        total.add(
            estimate.files,
            estimate.source_csv_bytes,
            estimate.earliest_created,
            estimate.latest_created,
        )

    if json_output:
        print(
            json.dumps(
                {
                    "complete": complete,
                    "event_types": estimates,
                    "total": total.report(),
                    "notes": _PREVIEW_NOTES,
                }
            )
        )
    else:
        status = "remaining work" if complete else "partial estimate - listing incomplete"
        print(f"{_LOG_PREFIX} preview: {status}")
        print(
            f"{'EventType':<24} {'Files':>8} {'Source CSV bytes':>16} {'Blob GETs':>10}  "
            "Earliest CreatedDate / Latest CreatedDate (UTC)"
        )
        for name, row in [*estimates.items(), ("Total", total.report())]:
            print(
                f"{name:<24} {row['files']:>8} {row['source_csv_bytes']:>16} "
                f"{row['api_calls_if_run']:>10}  "
                f"{row['earliest_created'] or '-'} / {row['latest_created'] or '-'}"
            )
        for note in _PREVIEW_NOTES:
            print(note)
    return 0 if complete else 1


def _print_summary(stats: _RunStats, metrics: Metrics, elapsed: float) -> None:
    dropped = _dropped_from_metrics(metrics)
    pushed = stats.rows_disposed - dropped
    # A failed push may have delivered part of a split. The sink only finalises
    # the outcome of the whole chunk on success, so treat that chunk as unknown.
    unknown = stats.rows_attempted - stats.rows_disposed
    print(
        f"{_LOG_PREFIX} summary: files={stats.files_processed} rows_pushed={pushed} "
        f"rows_dropped={dropped} bytes_pushed={stats.bytes_attempted} "
        f"api_calls={stats.api_calls} elapsed={elapsed:.1f}s "
        f"rows_attempted={stats.rows_attempted} rows_delivery_unknown={unknown}"
    )


def _backfill_state_config(state: StateConfig) -> StateConfig:
    """Keep backend settings but isolate the document from the daemon's lock or CAS."""
    if state.store == "s3":
        s3 = state.s3.model_copy(update={"key": f"{state.s3.key}-backfill"})
        return state.model_copy(update={"s3": s3})
    if state.store == "gcs":
        gcs = state.gcs.model_copy(update={"object_name": f"{state.gcs.object_name}-backfill"})
        return state.model_copy(update={"gcs": gcs})
    if state.store == "azure":
        azure = state.azure.model_copy(update={"blob_name": f"{state.azure.blob_name}-backfill"})
        return state.model_copy(update={"azure": azure})
    if state.store == "configmap":
        cm = state.configmap.model_copy(update={"name": f"{state.configmap.name}-backfill"})
        return state.model_copy(update={"configmap": cm})
    path = state.file.path
    target = path.with_name(f"{path.stem}-backfill{path.suffix}")
    return state.model_copy(update={"file": state.file.model_copy(update={"path": target})})


async def _close_store(store: CheckpointStore) -> None:
    # The file backend releases its flock synchronously; the cloud clients are async.
    close = getattr(store, "close", None)
    if close is not None:
        result = close()
        if inspect.isawaitable(result):
            await result


async def run_backfill(
    cfg: Config,
    *,
    since: datetime,
    until: datetime | None,
    event_types: list[str] | None,
    interval: str,
    ingest_timestamps: bool,
    concurrency: int,
    org_name: str = "",
    legacy_fallback: bool = False,
    dry_run: bool = False,
    json_output: bool = False,
    loki_route: LokiConfig | None = None,
) -> int:
    """Backfill ELF history for [since, until) into Loki; return an exit code.

    In ``dry_run`` mode, report remaining files from Salesforce metadata only.
    ``json_output`` selects the machine-readable preview instead of a table.

    ``cfg`` must be a single-org view (see ``config.as_single_org_view``): the CLI
    resolves ``--org`` and its optional ``loki_route`` before calling, so
    ``cfg.salesforce`` is set and the push uses the selected route if present.
    ``event_types`` is a validated list of names, ``["*"]`` to force discovery for
    ``interval``, or ``None`` to use the configured types and their discovery fallback.

    ``org_name`` labels the stream and namespaces the checkpoint key per org.
    The CLI should pass the resolved org's ``name`` (``config.select_org``/
    ``resolved_orgs()``; empty for single-org configs, which keeps the legacy
    unprefixed key). ``legacy_fallback`` should be set only for the FIRST
    configured org (mirroring ``app.py``'s ``legacy_fallback=(index == 0)`` for
    the live daemon's ``OrgCheckpointView``), so an upgraded single-org
    deployment resumes from its pre-existing unprefixed state.
    """
    assert cfg.salesforce is not None, "run_backfill needs a single-org config view"
    state = _backfill_state_config(cfg.state)
    try:
        store = build_store(state, exclusive_lock=not dry_run)
    except ConfigError as exc:
        extra = "k8s" if state.store == "configmap" else state.store
        print(
            f"{_LOG_PREFIX}: {exc} (for pip, install the extra: pip install 'sf2loki[{extra}]')",
            file=sys.stderr,
        )
        return _CONFIG_ERROR_EXIT_CODE

    async with AsyncExitStack() as stack:
        stack.push_async_callback(_close_store, store)
        if state.store == "file":
            # Load the document before network I/O. Only a real run takes the sidecar lock.
            try:
                await store.load("")
            except OSError as exc:
                access = "readable" if dry_run else "readable, writable"
                print(
                    f"{_LOG_PREFIX}: cannot use state directory {state.file.path.parent} "
                    f"as uid {os.geteuid()}: {exc.strerror or exc}. "
                    f"Set state.file.path to a {access} location or fix its permissions.",
                    file=sys.stderr,
                )
                return _CONFIG_ERROR_EXIT_CODE

        _warn_retention(since, ingest_timestamps)
        sf_http = await stack.enter_async_context(httpx.AsyncClient(timeout=_HTTP_TIMEOUT))
        metrics = Metrics()
        tokens = TokenProvider(cfg.salesforce, sf_http, metrics=metrics)
        client = EventLogFileClient(cfg.salesforce, tokens, sf_http, metrics=metrics)
        if dry_run:
            try:
                resolved_types = await _resolve_event_types(cfg, client, event_types, interval)
            except AuthError:
                print(
                    f"{_LOG_PREFIX}: EventType discovery failed: Salesforce authentication failed",
                    file=sys.stderr,
                )
                resolved_types = None
            return await _preview_backfill(
                client,
                store,
                resolved_types,
                interval=interval,
                since=since,
                until=until,
                page_size=cfg.sources.eventlogfile.page_size,
                org_name=org_name,
                legacy_fallback=legacy_fallback,
                json_output=json_output,
            )

        sink = LokiSink(
            cfg.sink.loki if loki_route is None else loki_route,
            httpx.AsyncClient(timeout=_HTTP_TIMEOUT),
            metrics=metrics,
            org=org_name if loki_route is not None else None,
            dead_letter=build_writer(cfg.sink.loki.dead_letter),
        )
        stack.push_async_callback(sink.aclose)

        stats = _RunStats()
        ingest_clock = _IngestClock(datetime.now(UTC))
        try:
            # TokenProvider uses the configured ID when set, otherwise Salesforce userinfo.
            org_id: object = await tokens.org_id()
        except AuthError, KeyError, TypeError, ValueError:
            org_id = None
        if not isinstance(org_id, str) or not org_id.strip():
            # AuthError can include a raw OAuth response. Print the remedy, not the body.
            msg = (
                f"{_LOG_PREFIX}: could not resolve the Salesforce org ID; "
                "check Salesforce authentication and the openid scope, "
                "or configure salesforce.org_id for the selected org"
            )
            log.error(msg)
            print(msg, file=sys.stderr)
            return 1

        operator_labels = cfg.sink.loki.labels
        if org_name:
            # The original multi-org config forbids static per-org identity labels.
            # Keep the selected org authoritative even in a derived config view.
            static_labels = {
                **deployment_static_labels(operator_labels),
                "org": org_name,
                "environment": cfg.salesforce.environment,
                "sf_org_id": org_id,
            }
        else:
            static_labels = build_static_labels(
                environment=cfg.salesforce.environment,
                org_id=org_id,
                operator_labels=operator_labels,
            )
        # Same redaction/filter rules the daemon's EventLogFile source applies —
        # backfilled history must not leak fields the live path redacts.
        salt = cfg.sources.transform_salt.get_secret_value() if cfg.sources.transform_salt else ""
        pipeline = compile_rules(
            cfg.sources.eventlogfile.transforms, salt=salt, source="eventlogfile", metrics=metrics
        )
        row_filter: RowFilter = pipeline.apply if pipeline else _apply_row_filters
        label_guard = LabelCardinalityGuard(cfg.sources.label_value_limit, metrics=metrics)
        t0 = time.monotonic()
        exit_code = 0
        resolved_types = await _resolve_event_types(cfg, client, event_types, interval)
        for event_type in resolved_types or []:
            ok = await _process_event_type(
                event_type=event_type,
                cfg=cfg,
                client=client,
                sink=sink,
                store=store,
                metrics=metrics,
                since=since,
                until=until,
                interval=interval,
                ingest_timestamps=ingest_timestamps,
                concurrency=concurrency,
                static_labels=static_labels,
                ingest_clock=ingest_clock,
                stats=stats,
                label_guard=label_guard,
                row_filter=row_filter,
                org_name=org_name,
                legacy_fallback=legacy_fallback,
            )
            if not ok:
                exit_code = 1
                break

    _print_summary(stats, metrics, time.monotonic() - t0)
    return exit_code
