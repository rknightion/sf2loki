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
import re
from collections import OrderedDict
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from sf2loki.config import EventLogObjectConfig, EventLogObjectsConfig
from sf2loki.model import CheckpointToken, LogEntry
from sf2loki.obs.metrics import Metrics
from sf2loki.salesforce.soql_client import (
    SoqlClient,
    SoqlError,
    SoqlThrottledError,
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

# Fixed-width hex identifiers sort in the same order as their string bounds.
# Only the tied-timestamp escape needs this domain; ordinary short pages don't.
_TIE_IDENTIFIER = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
_TIE_FIRST = "00000000-0000-0000-0000-000000000000"
_TIE_LAST = "ffffffff-ffff-ffff-ffff-ffffffffffff"

# Consecutive per-object cycle failures at which the skip log escalates to ERROR.
_ERROR_LOG_THRESHOLD = 3

_log = logging.getLogger(__name__)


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


def _escape_soql_string(value: str) -> str:
    """Escape a value for interpolation into a SOQL string literal."""
    return value.replace("\\", "\\\\").replace("'", "\\'")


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
    ) -> None:
        self._cfg = cfg
        self._soql = soql
        self._sm_fields = sm_fields
        self._metrics = metrics if metrics is not None else Metrics()
        # poll_once=True runs a single cycle and returns (useful in tests to avoid
        # an infinite polling loop).
        self._poll_once = poll_once
        self._consecutive_failures: dict[str, int] = {}
        self._cycle_throttled = False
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
        1. Load the stored watermark + id window (or default to now-lookback).
        2. Issue SOQL ``WHERE timestamp_field >= <watermark> ORDER BY ASC LIMIT 200``,
           repeating while full pages return (drain-until-short-page), deduping
           already-seen record ids.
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

        if not _is_valid_watermark(watermark):
            if raw is not None:
                # A stored-but-garbage watermark ("", "None", junk) would render a
                # malformed WHERE clause and crash-loop until hand-edited.
                _log.warning(
                    "eventlog_objects[%s]: stored watermark %r is not a valid "
                    "datetime; falling back to now-lookback (%s)",
                    obj.name,
                    watermark,
                    obj.lookback,
                )
            default_wm = datetime.now(UTC) - obj.lookback
            # Format as SOQL datetime literal: ISO-8601 with Z suffix.
            watermark = default_wm.strftime("%Y-%m-%dT%H:%M:%SZ")
            if obj.big_object:
                window = []  # Those keys were scoped to a watermark we no longer know.

        # issue #64: track whether the cursor moves without anything actually
        # being emitted (every row dropped/sampled out), so a checkpoint_only
        # token can still durably commit the advance at cycle end.
        initial_watermark, initial_window = watermark, list(window)
        emitted_any = False

        if obj.big_object:
            try:
                records = await self._drain_big_object(obj, watermark, set(window), stop)
            except SoqlThrottledError as exc:
                self._cycle_throttled = True
                self._metrics.soql_poll_errors.labels(
                    source="eventlog_objects", object=obj.name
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
                self._metrics.soql_poll_errors.labels(
                    source="eventlog_objects", object=obj.name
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

            for record in records:
                if stop.is_set():
                    return
                entry, watermark, window = self._emit_record(obj, key, record, watermark, window)
                if entry is not None:
                    emitted_any = True
                    yield entry
            self._consecutive_failures.pop(obj.name, None)
            if not emitted_any and (watermark, window) != (initial_watermark, initial_window):
                yield self._checkpoint_only_entry(key, watermark, window, big_object=True)
            return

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
                    f"Id > '{_escape_soql_string(last_id)}'))"
                )
            else:
                where = f"{obj.timestamp_field} >= {ts_lit}"
            soql = (
                f"SELECT FIELDS(ALL) FROM {obj.name} "
                f"WHERE {where} "
                f"ORDER BY {obj.timestamp_field} ASC, Id ASC "
                f"LIMIT {_PAGE_LIMIT}"
            )

            try:
                page = [record async for record in self._soql.query(soql)]
            except SoqlThrottledError as exc:
                self._cycle_throttled = True
                self._metrics.soql_poll_errors.labels(
                    source="eventlog_objects", object=obj.name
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
                self._metrics.soql_poll_errors.labels(
                    source="eventlog_objects", object=obj.name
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

    def _emit_record(
        self,
        obj: EventLogObjectConfig,
        key: str,
        record: dict[str, object],
        watermark: str,
        window: list[str],
    ) -> tuple[LogEntry | None, str, list[str]]:
        """Advance the cursor from *record* and build its LogEntry (or None if dropped).

        Advance from the original record before transforms or sampling. The ASC
        path keeps the Id tail. The Big Object path needs every EventIdentifier
        at the current watermark, since its next query includes the whole boundary.
        """
        ts_field_val = _ts_of(record, obj.timestamp_field)
        timestamp = _watermark_datetime(ts_field_val)
        if obj.big_object:
            record_id = _event_identifier_of(record)  # Already validated during the drain.
            if timestamp != _watermark_datetime(watermark):
                window = []
            window.append(record_id)
        else:
            record_id = _id_of(record)
            if record_id:
                window = [*window, record_id][-_MAX_CARRIED_IDS:]
        if timestamp is not None:
            watermark = ts_field_val

        if self._transforms.apply(record) is None:
            return None, watermark, window
        if obj.sample < 1.0 and not should_keep(
            record_id or json.dumps(record, sort_keys=True, default=str), obj.sample
        ):
            self._metrics.entries_sampled_out.labels(
                source="eventlog_objects", event_type=obj.name
            ).inc()
            return None, watermark, window

        ts, used_fallback = extract_timestamp_checked(
            record,
            field_names=(obj.timestamp_field, "EventDate", "CreatedDate"),
            fallback=_watermark_datetime(watermark),
        )
        if used_fallback:
            self._metrics.timestamp_fallbacks.labels(source="eventlog_objects").inc()
        line, sm = route_fields(record, self._sm_fields)

        labels: dict[str, str] = {"source": "eventlog_objects", "event_type": obj.name}
        checkpoint = CheckpointToken(
            key=key, value=self._checkpoint_value(key, window, watermark, big_object=obj.big_object)
        )
        entry = LogEntry(
            timestamp=ts,
            labels=labels,
            line=line,
            structured_metadata=sm,
            checkpoint=checkpoint,
        )
        return entry, watermark, window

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
        """A checkpoint_only LogEntry so a fully-filtered/sampled cycle still
        durably advances the stored watermark (issue #64; mirrors
        ``pubsub_source._keepalive_entry``): the cursor moved (rows were
        dropped/sampled, each still entering the id-dedup window) but nothing
        was emitted, so without this token the next cycle would deterministically
        re-fetch and re-drop the identical window forever.
        """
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
            self._metrics.watermark_stalls.labels(source="eventlog_objects", object=obj.name).inc()
        else:
            _log.warning(message)
        self._stall_boundaries[obj.name] = boundary

    async def _drain_big_object(
        self,
        obj: EventLogObjectConfig,
        watermark: str,
        seen: set[str],
        stop: asyncio.Event,
    ) -> list[dict[str, object]]:
        """Sweep newest-first, then emit the oldest uncommitted slice first.

        Never return a partial sweep on shutdown or a failed query: its newer
        rows could move the watermark past an unproven older boundary.
        """
        cap = obj.max_catchup_records
        collected: OrderedDict[str, _BigObjectRow] = OrderedDict()
        floor = f"{obj.timestamp_field} >= {to_soql_datetime_literal(watermark)}"
        upper: datetime | None = None
        upper_exclusive = False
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
        return [r.record for r in sorted(collected.values(), key=lambda r: r.timestamp)]

    async def _query_big_object_page(
        self, obj: EventLogObjectConfig, where: str
    ) -> list[_BigObjectRow]:
        soql = (
            f"SELECT FIELDS(ALL) FROM {obj.name} "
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
        pending: list[tuple[str, str, bool, list[_BigObjectRow] | None]] = [
            (_TIE_FIRST, _TIE_LAST, True, seed)
        ]
        expected = boundary_keys | {r.identifier for r in seed}
        if any(not _TIE_IDENTIFIER.fullmatch(k) for k in expected):
            raise SoqlError("Big Object tie requires fixed-width hex EventIdentifier values")
        while pending and not stop.is_set():
            lower, upper, include_lower, page = pending.pop()
            if page is None:
                page = await self._query_big_object_page(
                    obj,
                    f"{obj.timestamp_field} = {literal} "
                    f"AND EventIdentifier >= '{lower}' AND EventIdentifier <= '{upper}'",
                )
            if any(
                r.timestamp != timestamp
                or not _TIE_IDENTIFIER.fullmatch(r.identifier)
                or not lower <= r.identifier <= upper
                for r in page
            ):
                raise SoqlError("Big Object tie page did not respect its timestamp or key bounds")
            if len(page) >= _PAGE_LIMIT:
                keys = sorted(r.identifier for r in page)
                pivot = keys[len(keys) // 2]
                if not lower < pivot < upper:
                    raise SoqlError("Big Object tie range cannot be split safely")
                # The pivot must be returned by its owning leaf before the
                # other leaf can ignore the overlap.
                expected.add(pivot)
                pending.append((pivot, upper, False, None))
                pending.append((lower, pivot, include_lower, None))
            else:
                for row in page:
                    if include_lower or row.identifier != lower:
                        expected.discard(row.identifier)
                        yield row

        if expected and not stop.is_set():
            raise SoqlError("Big Object tie ranges omitted a key observed at that timestamp")
