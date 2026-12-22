"""EventLog Objects source: polls Salesforce SOQL for EventLog object records.

Ref: docs/sources/eventlog-objects.md.

Supports any sObject that Salesforce surfaces as a queryable EventLog object
(e.g. LoginEvent, ApiEvent). Uses FIELDS(ALL) which requires LIMIT <=200
(Salesforce documented constraint).

Checkpoints store ``last_ts`` and, for standard objects, a rolling ``ids``
window. The ASC path adds the usual ``Id`` tiebreak once an Id is known. A
record with an invalid timestamp can ship with the previous good watermark.

Stored RTEM Big Objects reject ascending and compound order. Their ``Id`` is
a placeholder, so the DESC drain uses ``EventIdentifier`` and stores all
committed keys at ``last_ts`` in the additive ``event_identifiers`` field.
The inclusive timestamp cursor can then refetch the boundary without
re-emitting any recorded row. Bare timestamp and older JSON checkpoints
retain their watermark, but carry no usable Big Object dedup keys.

A full page at one timestamp is drained through bounded identifier ranges at
that instant before moving below it. If the sweep fails, no partial window is
emitted. Otherwise the oldest uncommitted slice (at most ``max_catchup_records``,
0 = unbounded) ships oldest-first. Newer overflow is picked up on a later poll;
the cap is not a limit on the number of committed keys at one timestamp.
Big Object entries share immutable cursor snapshots within a timestamp to
bound serialization work; a crash between snapshots can replay a suffix.

checkpoint_only advance (issue #64): when a cycle's cursor advances (rows were
fetched and their ids entered the dedup window) but every row was dropped by a
transform or deterministic sampling, no real LogEntry is emitted — without a
durable commit the next cycle would re-fetch and re-drop the identical window
forever. In that case one checkpoint_only :class:`~sf2loki.model.LogEntry`
(empty line, no labels) carrying the final watermark/window rides through the
same pipeline FIFO path as a real entry (mirrors pubsub_source's keepalive
token for a sampled-out event).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
from collections import OrderedDict
from collections.abc import AsyncIterator, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from sf2loki.config import EventLogObjectConfig, EventLogObjectsConfig
from sf2loki.model import CheckpointToken, LogEntry
from sf2loki.obs.collection import Collection, collect
from sf2loki.obs.metrics import Metrics
from sf2loki.obs.tracing import Tracing
from sf2loki.salesforce.soql_client import (
    SoqlClient,
    SoqlError,
    SoqlThrottledError,
    escape_soql_string,
    to_soql_datetime_literal,
)
from sf2loki.shaping import extract_timestamp_checked, route_fields, should_keep
from sf2loki.state.base import CheckpointStore
from sf2loki.transforms import compile_rules

# FIELDS(ALL) requires LIMIT <=200 (Salesforce documented constraint).
_PAGE_LIMIT = 200

# Rolling Id tail for the ASC path only. Big Objects keep the whole current
# boundary and do not carry keys from older timestamps.
_MAX_CARRIED_IDS = 500

# Consecutive per-object cycle failures at which the skip log escalates to ERROR.
_ERROR_LOG_THRESHOLD = 3

_log = logging.getLogger(__name__)


def select_clause(obj: EventLogObjectConfig) -> str:
    """Return the SOQL SELECT list for *obj* (``FIELDS(ALL)`` when ``fields`` is empty)."""
    if not obj.fields:
        return "FIELDS(ALL)"
    key_field = "EventIdentifier" if obj.big_object else "Id"
    candidates = [*obj.fields, key_field, obj.timestamp_field]
    if obj.level_field is not None:
        candidates.append(obj.level_field)
    selected: list[str] = []
    seen: set[str] = set()
    for field in candidates:
        lowered = field.lower()
        if lowered not in seen:
            seen.add(lowered)
            selected.append(field)
    return ", ".join(selected)


def _is_valid_watermark(value: str) -> bool:
    """True when *value* parses as an ISO-8601-ish datetime (SF ``+0000`` included)."""
    return _watermark_datetime(value) is not None


def _watermark_datetime(value: str) -> datetime | None:
    """Parse a watermark string to an aware datetime, or None if unparseable."""
    if not value:
        return None
    try:
        # Do not widen parsing to accept Z as a date/time separator.
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))  # noqa: FURB162
    except ValueError:
        return None
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)


def _parse_checkpoint(raw: str, *, big_object: bool = False) -> tuple[str, list[str]]:
    """Read the same watermark across modes, but never trust a legacy Big Object Id."""
    try:
        parsed = json.loads(raw)
    except ValueError:
        return raw, []
    if isinstance(parsed, dict):
        wm = str(parsed.get("last_ts") or "")
        raw_ids = parsed.get("event_identifiers" if big_object else "ids", [])
        ids = [str(i) for i in raw_ids] if isinstance(raw_ids, list) else []
        return wm, ids
    # Some other JSON scalar (a legacy value that happened to parse): treat the
    # raw string as the timestamp.
    return raw, []


def _id_of(record: dict[str, object]) -> str:
    return str(record.get("Id") or "")


def _event_identifier_of(record: dict[str, object]) -> str:
    value = record.get("EventIdentifier")
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise SoqlError(
            "Big Object row has no usable EventIdentifier; check field access and object support"
        )
    return value


def _ts_of(record: dict[str, object], field: str) -> str:
    return str(record.get(field) or "")


@dataclass(frozen=True, slots=True)
class _BigObjectRow:
    identifier: str
    timestamp: datetime
    record: dict[str, object]


class EventLogObjectsSource:
    """Polls Salesforce EventLog sObjects via SOQL and yields :class:`~sf2loki.model.LogEntry`.

    Satisfies the :class:`~sf2loki.sources.base.Source` protocol. SOQL failures
    are contained per cycle (WARNING, escalating to ERROR after repeated
    consecutive failures) — the poll loop sleeps and retries; checkpoints make
    the retry safe. A 403 ``REQUEST_LIMIT_EXCEEDED`` aborts the rest of the
    cycle so an exhausted API budget isn't hammered further.
    """

    name = "eventlog_objects"

    def __init__(
        self,
        cfg: EventLogObjectsConfig,
        soql: SoqlClient,
        *,
        sm_fields: Sequence[str],
        metrics: Metrics | None = None,
        poll_once: bool = False,
        transform_salt: str = "",
        tracing: Tracing | None = None,
    ) -> None:
        self._tracing = tracing if tracing is not None else Tracing()
        self._cfg = cfg
        self._soql = soql
        self._sm_fields = sm_fields
        self._metrics = metrics if metrics is not None else Metrics()
        # Replaced for each poll cycle by ``events``.
        self._collection = Collection(self._metrics, self.name)
        # poll_once=True runs a single cycle and returns (useful in tests to avoid
        # an infinite polling loop).
        self._poll_once = poll_once
        self._consecutive_failures: dict[str, int] = {}
        self._cycle_throttled = False
        # With settling enabled, remember where this run started until the first
        # durable checkpoint. An empty poll must not slide the lookback past rows
        # that only become eligible on a later poll.
        self._settled_starts: dict[str, str] = {}
        # Per-object watermark stall boundary from the LAST cycle that stalled
        # (issue #38 item 3): a repeat at the SAME boundary escalates WARNING
        # -> ERROR + a metric, since that means the tiebreak/escape itself
        # can't make progress (a permanent halt), not just a busy poll.
        self._stall_boundaries: dict[str, str] = {}
        # Per-key cache of the last (watermark, window) -> serialized
        # checkpoint JSON (issue #69): reused verbatim when unchanged (e.g. a
        # run of consecutive dropped rows with no Id and no valid timestamp),
        # avoiding a wasted re-serialization of the up-to-500-entry id window.
        self._checkpoint_cache: dict[str, tuple[str, tuple[str, ...], str]] = {}
        # Precompiled redaction/filter pipeline (empty when no transforms).
        self._transforms = compile_rules(
            cfg.transforms, salt=transform_salt, source=self.name, metrics=self._metrics
        )

    async def events(
        self,
        state: CheckpointStore,
        stop: asyncio.Event,
    ) -> AsyncIterator[LogEntry]:
        """Yield log entries for all enabled EventLog objects.

        Each wake of the polling loop, per DUE object (each object is scheduled
        on its OWN ``poll_interval``, with ±10% jitter):
        1. Load the stored watermark + id window, or start from the lookback.
        2. Query and deduplicate pages, capping the window at the cycle's
           ``now - settle_window`` cutoff when settling is enabled.
        3. Yield a :class:`~sf2loki.model.LogEntry` per new record, with a
           :class:`~sf2loki.model.CheckpointToken` carrying the advanced
           watermark + id window (so the pipeline can commit it after push).
        4. Sleep until the earliest per-object due time (stop-aware).

        Stop semantics: checks ``stop`` before each cycle and between records;
        returns promptly when set.

        The pipeline (not this source) is responsible for committing checkpoints
        to ``state``; we only read the watermark here.
        """
        if not self._cfg.objects:
            return

        loop = asyncio.get_running_loop()
        # Per-object next-due times on the monotonic loop clock; every object
        # is due immediately on startup.
        next_due: dict[str, float] = dict.fromkeys(
            (obj.name for obj in self._cfg.objects), loop.time()
        )

        while True:
            if stop.is_set():
                return

            with collect(self._metrics, self.name, stop) as self._collection:
                self._cycle_throttled = False
                wake = loop.time()
                for obj in self._cfg.objects:
                    if next_due[obj.name] > wake:
                        continue  # not due yet: its own interval hasn't elapsed
                    if stop.is_set():
                        return

                    async for entry in self._process_object(obj, state, stop):
                        yield entry

                    next_due[obj.name] = loop.time() + self._jittered_interval(obj)

                    if self._cycle_throttled:
                        # API budget exhausted: defer every still-due object a full
                        # interval — polling them now would burn more of the
                        # exhausted budget.
                        now = loop.time()
                        for other in self._cfg.objects:
                            if next_due[other.name] <= now:
                                next_due[other.name] = now + self._jittered_interval(other)
                        break

            if self._poll_once:
                return

            timeout = max(0.0, min(next_due.values()) - loop.time())
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=timeout)

    @staticmethod
    def _jittered_interval(obj: EventLogObjectConfig) -> float:
        """The object's poll interval in seconds, with ±10% jitter.

        Jitter desynchronizes multi-instance / multi-object cycles (same idiom
        as the EventLogFile source).
        """
        interval = obj.poll_interval.total_seconds()
        if interval > 0:
            interval *= random.uniform(0.9, 1.1)  # jitter, not cryptographic
        return interval

    async def _process_object(
        self,
        obj: EventLogObjectConfig,
        state: CheckpointStore,
        stop: asyncio.Event,
    ) -> AsyncIterator[LogEntry]:
        key = f"eventlog_objects:{obj.name}"

        # --- 1. Resolve watermark + id window ---
        raw = await state.load(key)
        if raw is None:
            watermark = ""
            window: list[str] = []
        else:
            watermark, window = _parse_checkpoint(raw, big_object=obj.big_object)

        settled_before = None
        if obj.settle_window:
            cutoff = datetime.now(UTC) - obj.settle_window
            # SOQL literals truncate to milliseconds. Use that same exclusive
            # instant for both the query and the DESC response-bound check.
            settled_before = cutoff.replace(microsecond=cutoff.microsecond // 1000 * 1000)

        if _is_valid_watermark(watermark):
            self._settled_starts.pop(key, None)
        else:
            if raw is not None:
                # A stored-but-garbage watermark ("", "None", junk) would render a
                # malformed WHERE clause and crash-loop until hand-edited.
                _log.warning(
                    "eventlog_objects[%s]: stored watermark %r is not a valid "
                    "datetime; falling back to lookback (%s)",
                    obj.name,
                    watermark,
                    obj.lookback,
                )
            if settled_before is None:
                default_wm = datetime.now(UTC) - obj.lookback
                watermark = default_wm.strftime("%Y-%m-%dT%H:%M:%SZ")
            else:
                if key not in self._settled_starts:
                    start = settled_before - obj.lookback
                    self._settled_starts[key] = start.isoformat(timespec="milliseconds")
                watermark = self._settled_starts[key]
            if obj.big_object:
                window = []  # Those keys were scoped to a watermark we no longer know.

        if obj.big_object:
            try:
                with self._tracing.span("eventlog_objects.drain_segment") as span:
                    records = await self._drain_big_object(
                        obj, watermark, set(window), stop, settled_before=settled_before
                    )
                    span.set_attribute("record_count", len(records))
            except SoqlThrottledError as exc:
                self._cycle_throttled = True
                self._collection.error(exc)
                self._metrics.soql_poll_errors.labels(
                    collector="eventlog_objects", object=obj.name
                ).inc()
                _log.error(
                    "eventlog_objects[%s]: Salesforce API request limit exceeded; "
                    "backing off until the next poll interval: %s",
                    obj.name,
                    exc,
                )
                return
            except SoqlError as exc:
                count = self._consecutive_failures.get(obj.name, 0) + 1
                self._consecutive_failures[obj.name] = count
                self._collection.error(exc)
                self._metrics.soql_poll_errors.labels(
                    collector="eventlog_objects", object=obj.name
                ).inc()
                level = logging.ERROR if count >= _ERROR_LOG_THRESHOLD else logging.WARNING
                _log.log(
                    level,
                    "eventlog_objects[%s]: big-object SOQL poll failed (%d consecutive "
                    "failure(s); will retry next cycle): %s",
                    obj.name,
                    count,
                    exc,
                )
                return

            for entry in self._big_object_entries(obj, key, records, watermark, window, stop):
                yield entry
            self._consecutive_failures.pop(obj.name, None)
            return

        # issue #64: a fully filtered/sampled ASC cycle needs a checkpoint-only token.
        initial_watermark, initial_window = watermark, window
        emitted_any = False
        settled_clause = ""
        if settled_before is not None:
            literal = to_soql_datetime_literal(settled_before.isoformat())
            settled_clause = f" AND {obj.timestamp_field} < {literal}"

        # --- 2/3. Drain pages until a short page (or no progress) ---
        while True:
            # A stored watermark is the raw value Salesforce returned (e.g.
            # "…+0000"), which is NOT a legal SOQL literal — reformat before
            # interpolating it into the WHERE clause.
            # FIELDS(ALL) is a Salesforce convenience that selects every field;
            # it requires LIMIT <=200 (platform constraint). Once a prior Id is
            # known (issue #38), the cursor adds an Id tiebreak (``ts > wm OR
            # (ts = wm AND Id > last_id)``, ordered by both) so a full page of
            # timestamp ties still advances; before that (nothing seen yet)
            # plain ``>=`` covers a resumed boundary tie via the id window.
            last_id = window[-1] if window else ""
            ts_lit = to_soql_datetime_literal(watermark)
            if last_id:
                where = (
                    f"({obj.timestamp_field} > {ts_lit} OR "
                    f"({obj.timestamp_field} = {ts_lit} AND "
                    f"Id > '{escape_soql_string(last_id)}'))"
                )
            else:
                where = f"{obj.timestamp_field} >= {ts_lit}"
            soql = (
                f"SELECT {select_clause(obj)} FROM {obj.name} "
                f"WHERE {where}{settled_clause} "
                f"ORDER BY {obj.timestamp_field} ASC, Id ASC "
                f"LIMIT {_PAGE_LIMIT}"
            )

            try:
                page = [record async for record in self._soql.query(soql)]
            except SoqlThrottledError as exc:
                self._cycle_throttled = True
                self._collection.error(exc)
                self._metrics.soql_poll_errors.labels(
                    collector="eventlog_objects", object=obj.name
                ).inc()
                _log.error(
                    "eventlog_objects[%s]: Salesforce API request limit exceeded; "
                    "backing off until the next poll interval: %s",
                    obj.name,
                    exc,
                )
                return
            except SoqlError as exc:
                count = self._consecutive_failures.get(obj.name, 0) + 1
                self._consecutive_failures[obj.name] = count
                self._collection.error(exc)
                self._metrics.soql_poll_errors.labels(
                    collector="eventlog_objects", object=obj.name
                ).inc()
                level = logging.ERROR if count >= _ERROR_LOG_THRESHOLD else logging.WARNING
                _log.log(
                    level,
                    "eventlog_objects[%s]: SOQL poll failed (%d consecutive "
                    "failure(s); will retry next cycle): %s",
                    obj.name,
                    count,
                    exc,
                )
                if "BIG_OBJECT_UNSUPPORTED_OPERATION" in str(exc):
                    _log.warning(
                        "eventlog_objects[%s]: this looks like a Salesforce Big Object "
                        "(it rejected ORDER BY ASC). Set `big_object: true` on this "
                        "object in config to poll it (DESC descending-drain mode).",
                        obj.name,
                    )
                return

            seen = set(window)
            new_records = [r for r in page if _id_of(r) not in seen]

            if not new_records:
                if len(page) >= _PAGE_LIMIT:
                    self._record_watermark_stall(
                        obj,
                        watermark,
                        f"eventlog_objects[{obj.name}]: a full page at watermark {watermark} "
                        f"contained only already-seen records (>{_PAGE_LIMIT} records share "
                        "one timestamp?); stopping this cycle to avoid a hot loop",
                    )
                break

            self._stall_boundaries.pop(obj.name, None)
            for record in new_records:
                if stop.is_set():
                    return
                entry, watermark, window = self._emit_record(obj, key, record, watermark, window)
                if entry is not None:
                    emitted_any = True
                    yield entry

            self._consecutive_failures.pop(obj.name, None)

            if len(page) < _PAGE_LIMIT:
                break  # short page: caught up for this cycle

        if not emitted_any and (watermark, window) != (initial_watermark, initial_window):
            yield self._checkpoint_only_entry(key, watermark, window)

    def _big_object_entries(
        self,
        obj: EventLogObjectConfig,
        key: str,
        records: list[_BigObjectRow],
        watermark: str,
        window: list[str],
        stop: asyncio.Event,
    ) -> Iterator[LogEntry]:
        """Emit forward-only snapshots of the processed prefix of each timestamp."""
        timestamp = _watermark_datetime(watermark)
        snapshot: CheckpointToken | None = None
        # JSON key bytes are within a constant factor of this weight, even
        # with escaping. Include the durable prefix: doubling just the new
        # key count would copy a large resumed boundary at every checkpoint.
        weight = sum(len(identifier) + 1 for identifier in window)
        next_snapshot_at = 0
        dirty = False
        for index, row in enumerate(records):
            if stop.is_set():
                return
            if row.timestamp != timestamp:
                timestamp = row.timestamp
                snapshot, window, weight = None, [], 0
            watermark = _ts_of(row.record, obj.timestamp_field)
            window.append(row.identifier)
            weight += len(row.identifier) + 1
            dirty = True
            if not self._keep_record(obj, row.record, row.identifier):
                continue
            group_end = index + 1 == len(records) or records[index + 1].timestamp != timestamp
            if snapshot is None or weight >= next_snapshot_at or group_end:
                value = self._checkpoint_value(key, window, watermark, big_object=True)
                snapshot = CheckpointToken(key=key, value=value)
                next_snapshot_at = 2 * weight
                dirty = False
            # Only this entry and entries yielded earlier (or intentionally
            # filtered/sampled) can be covered by the token.
            yield self._build_entry(obj, row.record, timestamp, snapshot)

        if dirty and not stop.is_set():
            # The retained slice ended with filtered/sampled rows. Queue their
            # advance behind the real entries, never ahead of them.
            yield self._checkpoint_only_entry(key, watermark, window, big_object=True)

    def _emit_record(
        self,
        obj: EventLogObjectConfig,
        key: str,
        record: dict[str, object],
        watermark: str,
        window: list[str],
    ) -> tuple[LogEntry | None, str, list[str]]:
        """Advance the ASC cursor from the original record before shaping."""
        ts_field_val = _ts_of(record, obj.timestamp_field)
        timestamp = _watermark_datetime(ts_field_val)
        record_id = _id_of(record)
        if record_id:
            window = [*window, record_id][-_MAX_CARRIED_IDS:]
        if timestamp is not None:
            watermark = ts_field_val

        if not self._keep_record(obj, record, record_id):
            return None, watermark, window
        checkpoint = CheckpointToken(key=key, value=self._checkpoint_value(key, window, watermark))
        entry = self._build_entry(
            obj, record, timestamp or _watermark_datetime(watermark), checkpoint
        )
        return entry, watermark, window

    def _keep_record(
        self, obj: EventLogObjectConfig, record: dict[str, object], record_id: str
    ) -> bool:
        """Apply transforms in place, then decide whether to sample out the row."""
        if self._transforms.apply(record) is None:
            return False
        if obj.sample < 1.0 and not should_keep(
            record_id or json.dumps(record, sort_keys=True, default=str), obj.sample
        ):
            self._metrics.entries_sampled_out.labels(
                collector="eventlog_objects", event_type=obj.name
            ).inc()
            return False
        return True

    def _build_entry(
        self,
        obj: EventLogObjectConfig,
        record: dict[str, object],
        fallback: datetime | None,
        checkpoint: CheckpointToken,
    ) -> LogEntry:
        ts, used_fallback = extract_timestamp_checked(
            record,
            field_names=(obj.timestamp_field, "EventDate", "CreatedDate"),
            fallback=fallback,
        )
        if used_fallback:
            self._metrics.timestamp_fallbacks.labels(collector="eventlog_objects").inc()
        line, sm = route_fields(
            record,
            self._sm_fields,
            omit_nulls=obj.omit_nulls,
            level_field=obj.level_field,
        )

        return LogEntry(
            timestamp=ts,
            labels={"source": "eventlog_objects", "event_type": obj.name},
            line=line,
            structured_metadata=sm,
            checkpoint=checkpoint,
        )

    def _checkpoint_value(
        self, key: str, window: list[str], watermark: str, *, big_object: bool = False
    ) -> str:
        """Serialize the checkpoint JSON, reusing the previous string verbatim
        when (watermark, window) is unchanged since the last call for *key*
        (issue #69) — avoids re-serializing the up-to-500-entry id window when
        nothing actually changed (e.g. consecutive rows with no Id and no
        valid timestamp).
        """
        if big_object:
            return json.dumps({"last_ts": watermark, "ids": [], "event_identifiers": window})

        window_t = tuple(window)
        cached = self._checkpoint_cache.get(key)
        if cached is not None and cached[0] == watermark and cached[1] == window_t:
            return cached[2]
        value = json.dumps({"ids": window, "last_ts": watermark}, sort_keys=True)
        self._checkpoint_cache[key] = (watermark, window_t, value)
        return value

    def _checkpoint_only_entry(
        self, key: str, watermark: str, window: list[str], *, big_object: bool = False
    ) -> LogEntry:
        """Advance a filtered/sampled tail through the FIFO queue without a log line."""
        value = self._checkpoint_value(key, window, watermark, big_object=big_object)
        return LogEntry(
            timestamp=datetime.now(UTC),
            labels={},
            line="",
            structured_metadata={},
            checkpoint=CheckpointToken(key=key, value=value),
            checkpoint_only=True,
        )

    def _record_watermark_stall(
        self, obj: EventLogObjectConfig, boundary: str, message: str
    ) -> None:
        """Log (+ maybe count) a poll cycle that made no progress at *boundary*.

        Escalates WARNING -> ERROR and increments ``metrics.watermark_stalls``
        when THIS SAME boundary already stalled on a previous cycle — a repeat
        means the tiebreak/escape itself can't get past it (a permanent halt,
        not a one-off busy poll), which is worth alerting on (issue #38).
        """
        repeat = self._stall_boundaries.get(obj.name) == boundary
        if repeat:
            _log.error(message)
            self._metrics.watermark_stalls.labels(
                collector="eventlog_objects", object=obj.name
            ).inc()
        else:
            _log.warning(message)
        self._stall_boundaries[obj.name] = boundary

    async def _drain_big_object(
        self,
        obj: EventLogObjectConfig,
        watermark: str,
        seen: set[str],
        stop: asyncio.Event,
        *,
        settled_before: datetime | None,
    ) -> list[_BigObjectRow]:
        """Sweep newest-first, then emit the oldest uncommitted slice first.

        Never return a partial sweep on shutdown or a failed query: its newer
        rows could move the watermark past an unproven older boundary.
        """
        cap = obj.max_catchup_records
        collected: OrderedDict[str, _BigObjectRow] = OrderedDict()
        floor = f"{obj.timestamp_field} >= {to_soql_datetime_literal(watermark)}"
        upper = settled_before
        upper_exclusive = upper is not None
        boundary_keys: set[str] = set()

        def collect(row: _BigObjectRow) -> None:
            # Committed boundary rows must not take up buffer slots. Otherwise
            # a cap smaller than a tie can keep admitting only known rows.
            if row.identifier not in seen and row.identifier not in collected:
                collected[row.identifier] = row
                if cap and len(collected) > cap:
                    collected.popitem(last=False)

        while not stop.is_set():
            where = floor
            if upper is not None:
                op = "<" if upper_exclusive else "<="
                literal = to_soql_datetime_literal(upper.isoformat())
                where += f" AND {obj.timestamp_field} {op} {literal}"
            page = await self._query_big_object_page(obj, where)
            if upper is not None and page:
                newest = page[0].timestamp
                if newest > upper or (upper_exclusive and newest == upper):
                    raise SoqlError("Big Object DESC page did not respect its upper time bound")

            if len(page) < _PAGE_LIMIT:
                for row in page:
                    collect(row)
                break

            oldest = page[-1].timestamp
            if oldest != upper:
                boundary_keys.clear()
            upper = oldest
            upper_exclusive = page[0].timestamp == upper
            if upper_exclusive:
                # Timestamp alone cannot page through this group. Only move
                # strictly below it after every identifier range is drained.
                async for row in self._drain_big_object_tie(obj, page, boundary_keys, stop):
                    collect(row)
                boundary_keys.clear()
                if upper == _watermark_datetime(watermark):
                    break  # The inclusive lower boundary was just drained.
            else:
                for row in page:
                    collect(row)
                    if row.timestamp == upper:
                        boundary_keys.add(row.identifier)
        if stop.is_set():
            return []
        return sorted(collected.values(), key=lambda r: r.timestamp)

    async def _query_big_object_page(
        self, obj: EventLogObjectConfig, where: str
    ) -> list[_BigObjectRow]:
        soql = (
            f"SELECT {select_clause(obj)} FROM {obj.name} "
            f"WHERE {where} ORDER BY {obj.timestamp_field} DESC LIMIT {_PAGE_LIMIT}"
        )
        page: list[_BigObjectRow] = []
        page_keys: set[str] = set()
        async for record in self._soql.query(soql):
            identifier = _event_identifier_of(record)
            timestamp = _watermark_datetime(_ts_of(record, obj.timestamp_field))
            if timestamp is None or (page and timestamp > page[-1].timestamp):
                raise SoqlError("Big Object DESC page has an invalid or out-of-order timestamp")
            if identifier in page_keys:
                raise SoqlError("Big Object page has duplicate EventIdentifier values")
            page_keys.add(identifier)
            page.append(_BigObjectRow(identifier, timestamp, record))
        return page

    async def _drain_big_object_tie(
        self,
        obj: EventLogObjectConfig,
        seed: list[_BigObjectRow],
        boundary_keys: set[str],
        stop: asyncio.Event,
    ) -> AsyncIterator[_BigObjectRow]:
        """Bisect a full timestamp page using bounded EventIdentifier predicates.

        Pivot on a key from a full page so both children narrow the range even
        if keys cluster. Bounds are inclusive; the right child does not emit
        its shared endpoint twice. Short leaves, not the parent samples, are
        the proof that a range was drained.
        """
        timestamp = seed[0].timestamp
        literal = to_soql_datetime_literal(timestamp.isoformat())
        # The original full page already proves the whole domain needs splitting.
        pending: list[tuple[str | None, str | None, list[_BigObjectRow] | None]] = [
            (None, None, seed)
        ]
        expected = boundary_keys | {r.identifier for r in seed}
        while pending and not stop.is_set():
            lower, upper, page = pending.pop()
            if page is None:
                where = f"{obj.timestamp_field} = {literal}"
                if lower is not None:
                    where += f" AND EventIdentifier >= '{escape_soql_string(lower)}'"
                if upper is not None:
                    where += f" AND EventIdentifier <= '{escape_soql_string(upper)}'"
                page = await self._query_big_object_page(obj, where)
            if any(
                r.timestamp != timestamp
                or (lower is not None and r.identifier < lower)
                or (upper is not None and r.identifier > upper)
                for r in page
            ):
                raise SoqlError("Big Object tie page did not respect its timestamp or key bounds")
            if len(page) >= _PAGE_LIMIT:
                keys = sorted(r.identifier for r in page)
                pivot = keys[len(keys) // 2]
                if (lower is not None and pivot <= lower) or (upper is not None and pivot >= upper):
                    raise SoqlError("Big Object tie range cannot be split safely")
                # The pivot must be returned by its owning leaf before the
                # neighbouring leaf can ignore the overlap.
                expected.add(pivot)
                pending.append((pivot, upper, None))
                pending.append((lower, pivot, None))
            else:
                for row in page:
                    if lower is None or row.identifier != lower:
                        expected.discard(row.identifier)
                        yield row

        if expected and not stop.is_set():
            raise SoqlError("Big Object tie ranges omitted a key observed at that timestamp")
