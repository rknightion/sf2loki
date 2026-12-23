"""ApexLog source: polls Salesforce debug logs via the Tooling API.

Ref: issue #33. Mirrors the eventlog_objects watermark/dedup design (StartTime
cursor + rolling Id window + drain-until-short-page) since ApexLog is a
timestamped, id-keyed sObject. One Loki entry per log: the raw debug-log body is
the line (capped downstream by sink.loki.batch.max_line_bytes); the metadata
(LogUserId, Operation, Status, ...) goes to structured metadata. Logs whose
LogLength exceeds ``max_body_bytes`` skip the body download entirely (saving the
API call) and ship a metadata-only line flagged ``body_skipped``.

TraceFlags are NOT managed here — ApexLog only exists while a TraceFlag is active
(24h retention); operators enable them out-of-band (``sf debug`` / Setup).

Ref: issue #39. The listing cursor is a compound ``(StartTime, Id)`` pair, not a
bare ``StartTime``: :meth:`ApexLogClient.list_logs` accepts a ``since_id``
tiebreak so a resumed poll asks for ``StartTime > since OR (StartTime = since
AND Id > since_id)`` instead of a plain ``StartTime >= since``. Without the Id
tiebreak, >``_PAGE_LIMIT`` ApexLog rows sharing one ``StartTime`` (parallel
batch/async Apex is the realistic trigger) would return the identical page
forever — the watermark can only advance past a StartTime a full page doesn't
exceed. A full page that is STILL all-already-seen after the Id tiebreak is
applied (i.e. the cursor isn't making forward progress — a backend/logic bug,
not expected in normal operation) is a genuine stall: the first occurrence logs
a WARNING, a repeat escalates to ERROR and increments
``metrics.watermark_stalls``.

Ref: issue #64. A cycle whose rows are all dropped by transforms/sampling still
advances the in-memory (watermark, window) cursor, but if nothing gets yielded
the pipeline never durably commits that advance — the next cycle (and every
cycle after a restart) re-fetches and re-drops the identical window. When a
cycle makes cursor progress but ends without a real entry, one ``checkpoint_only``
:class:`~sf2loki.model.LogEntry` carries the final position instead.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime

from sf2loki.config import ApexLogConfig
from sf2loki.model import CheckpointToken, LogEntry
from sf2loki.obs.collection import Collection, collect
from sf2loki.obs.metrics import Metrics
from sf2loki.salesforce.apexlog_client import (
    ApexLogClient,
    ApexLogError,
    ApexLogMeta,
    ApexLogThrottledError,
)
from sf2loki.salesforce.soql_client import is_salesforce_id
from sf2loki.shaping import extract_timestamp_checked, route_fields, should_keep
from sf2loki.sources._poll_failures import PollFailures
from sf2loki.sources._watermark import watermark_datetime, watermark_metric_seconds
from sf2loki.state.base import CheckpointStore
from sf2loki.transforms import compile_rules

_PAGE_LIMIT = 200
_MAX_CARRIED_IDS = 500
_CHECKPOINT_KEY = "apexlog"
_WATERMARK_FIELD = "last_ts"

_log = logging.getLogger(__name__)


def _parse_checkpoint(raw: str) -> tuple[str, list[str]]:
    try:
        parsed = json.loads(raw)
    except ValueError:
        return raw, []
    except RecursionError:
        # Nested too deeply to decode: no watermark, so the caller takes the lookback.
        return "", []
    if isinstance(parsed, dict):
        wm = str(parsed.get(_WATERMARK_FIELD) or "")
        raw_ids = parsed.get("ids", [])
        ids = [str(i) for i in raw_ids] if isinstance(raw_ids, list) else []
        return wm, ids
    return raw, []


def _meta_payload(m: ApexLogMeta) -> dict[str, object]:
    """The metadata fields, always promoted to structured metadata + the fallback line."""
    return {
        "Id": m.id,
        "LogUserId": m.log_user_id,
        "LogLength": m.log_length,
        "Operation": m.operation,
        "Request": m.request,
        "Status": m.status,
        "StartTime": m.start_time,
        "Application": m.application,
        "DurationMilliseconds": m.duration_ms,
        "Location": m.location,
    }


class ApexLogSource:
    """Polls ApexLog via the Tooling API and yields one :class:`LogEntry` per log."""

    name = "apexlog"

    @staticmethod
    def record_checkpoint_metric(
        key: str, value: str, metrics: Metrics, org_label: dict[str, str]
    ) -> bool:
        """Record the ApexLog watermark from a matching checkpoint's JSON."""
        if key != _CHECKPOINT_KEY:
            return False
        try:
            parsed = json.loads(value)
        except ValueError, TypeError:
            parsed = None
        ts = parsed.get(_WATERMARK_FIELD) if isinstance(parsed, dict) else None
        metrics.watermark_ts.labels(
            collector=ApexLogSource.name, object=ApexLogSource.name, **org_label
        ).set(watermark_metric_seconds(ts if isinstance(ts, str) else ""))
        return True

    def __init__(
        self,
        cfg: ApexLogConfig,
        client: ApexLogClient,
        *,
        sm_fields: Sequence[str],
        metrics: Metrics | None = None,
        poll_once: bool = False,
        transform_salt: str = "",
    ) -> None:
        self._cfg = cfg
        self._client = client
        self._sm_fields = sm_fields
        self._metrics = metrics if metrics is not None else Metrics()
        # Replaced for each poll cycle by ``events``.
        self._collection = Collection(self._metrics, self.name)
        # Keys whose unreadable value is already counted: it stays stored until
        # a push commits over it, and every poll until then reads it again.
        self._bad_checkpoints: set[str] = set()
        self._poll_once = poll_once
        self._failures = PollFailures()
        self._deferred_lookback: str | None = None
        # Consecutive cycles where a full page at the current watermark was
        # entirely already-seen (see #39) — 1 is logged at WARNING (could be a
        # transient replication skew); a repeat escalates to ERROR + a metric,
        # since the (StartTime, Id) cursor should make forward progress every
        # cycle in normal operation.
        self._consecutive_stalls = 0
        self._transforms = compile_rules(
            cfg.transforms, salt=transform_salt, source=self.name, metrics=self._metrics
        )

    async def events(self, state: CheckpointStore, stop: asyncio.Event) -> AsyncIterator[LogEntry]:
        if not self._cfg.enabled:
            return

        while True:
            if stop.is_set():
                return
            with collect(self._metrics, self.name, stop) as self._collection:
                async for entry in self._poll(state, stop):
                    yield entry
            if self._poll_once:
                return
            interval = self._cfg.poll_interval.total_seconds()
            if interval > 0:
                interval *= random.uniform(0.9, 1.1)  # jitter, not cryptographic
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=max(0.0, interval))

    async def _poll(self, state: CheckpointStore, stop: asyncio.Event) -> AsyncIterator[LogEntry]:
        raw = await state.load(_CHECKPOINT_KEY)
        watermark: str = ""
        window: list[str] = []
        if raw is not None:
            watermark, window = _parse_checkpoint(raw)
        window = window[-_MAX_CARRIED_IDS:]

        lookback_start = None
        if watermark_datetime(watermark) is not None:
            self._deferred_lookback = None
            self._bad_checkpoints.discard(_CHECKPOINT_KEY)
        else:
            if raw is not None:
                if _CHECKPOINT_KEY not in self._bad_checkpoints:
                    self._bad_checkpoints.add(_CHECKPOINT_KEY)
                    self._metrics.checkpoint_load_errors.labels(collector=self.name).inc()
                _log.warning(
                    "apexlog: stored watermark %r invalid; falling back to lookback (%s)",
                    watermark,
                    self._cfg.lookback,
                )
            else:
                self._bad_checkpoints.discard(_CHECKPOINT_KEY)
            lookback_start = self._deferred_lookback or (
                datetime.now(UTC) - self._cfg.lookback
            ).strftime("%Y-%m-%dT%H:%M:%SZ")
            watermark = lookback_start

        # Compound-cursor tiebreak (#39): the most recently advanced id at the
        # current watermark, so the listing query resumes exactly after it
        # instead of re-fetching the whole StartTime bucket every cycle.
        since_id = window[-1] if window else ""
        replay_boundary = bool(window) and not is_salesforce_id(since_id)
        if replay_boundary:
            _log.warning("apexlog: invalid stored Id cursor; replaying from the timestamp boundary")
            window.pop()
            since_id = ""
        # A page of known rows can move the query cursor during replay, but it
        # must not change the checkpoint attached to an emitted entry.
        replay_after: tuple[str, str] | None = None
        replayed_ids: set[str] = set()
        emitted_any = False
        any_progress = False

        while True:
            query_ts, query_id = replay_after or (watermark, since_id)
            try:
                page = await self._client.list_logs(
                    since=query_ts, users=self._cfg.users, page_size=_PAGE_LIMIT, since_id=query_id
                )
            except ApexLogThrottledError as exc:
                self._collection.error(exc)
                self._metrics.soql_poll_errors.labels(collector="apexlog", object="apexlog").inc()
                _log.error("apexlog: API request limit exceeded; backing off: %s", exc)
                return
            except ApexLogError as exc:
                count, level = self._failures.record(self.name)
                self._collection.error(exc)
                self._metrics.soql_poll_errors.labels(collector="apexlog", object="apexlog").inc()
                _log.log(level, "apexlog: listing failed (%d consecutive): %s", count, exc)
                return

            self._failures.clear(self.name)
            seen = set(window)
            new_logs = [m for m in page if m.id and m.id not in seen]
            if not new_logs:
                if len(page) >= _PAGE_LIMIT:
                    if replay_boundary and not stop.is_set():
                        # The inclusive replay can start with a whole page of
                        # already committed rows. Page over them without emitting.
                        tail = page[-1]
                        tail_ts = watermark_datetime(tail.start_time)
                        query_dt = watermark_datetime(query_ts)
                        if (
                            is_salesforce_id(tail.id)
                            and tail_ts is not None
                            and query_dt is not None
                            and tail_ts >= query_dt
                            and tail.id != query_id
                            and tail.id not in replayed_ids
                            and all(m.id in seen for m in page)
                        ):
                            replayed_ids.add(tail.id)
                            replay_after = (tail.start_time, tail.id)
                            continue
                    # With the (StartTime, Id) cursor in place this should not
                    # happen in normal operation — it means the tiebreak isn't
                    # making forward progress (a backend/logic bug), which is
                    # exactly the class of bug #39 fixes. One occurrence is
                    # logged quietly; a repeat is escalated as a real alarm.
                    self._consecutive_stalls += 1
                    if self._consecutive_stalls >= 2:
                        self._metrics.watermark_stalls.labels(
                            collector="apexlog", object="apexlog"
                        ).inc()
                        _log.error(
                            "apexlog: full page at watermark %s all already-seen for "
                            "%d consecutive cycles — the (StartTime, Id) cursor is not "
                            "making forward progress; newer logs may be silently dropped",
                            watermark,
                            self._consecutive_stalls,
                        )
                    else:
                        _log.warning(
                            "apexlog: full page at watermark %s all already-seen; "
                            "stopping cycle to avoid a hot loop",
                            watermark,
                        )
                break

            replay_after = None
            self._consecutive_stalls = 0
            any_progress = True

            for m in new_logs:
                if stop.is_set():
                    return
                start_time = watermark_datetime(m.start_time)
                if start_time is not None:
                    watermark = m.start_time
                # Mutate in place (append + trim) rather than rebuilding the
                # whole list via `[*window, m.id][-N:]` every row (#69) — each
                # row still gets its own freshly-serialized checkpoint value
                # below (required for crash-safety: a mid-page crash must
                # resume after exactly the last PUSHED row, never later).
                window.append(m.id)
                if len(window) > _MAX_CARRIED_IDS:
                    del window[0]
                since_id = m.id

                payload = _meta_payload(m)
                if self._transforms.apply(payload) is None:
                    continue
                if self._cfg.sample < 1.0 and not should_keep(m.id, self._cfg.sample):
                    self._metrics.entries_sampled_out.labels(
                        collector="apexlog", event_type="apexlog"
                    ).inc()
                    continue

                body = ""
                skip_reason = ""
                if m.log_length > self._cfg.max_body_bytes:
                    skip_reason = "size"
                else:
                    try:
                        body = await self._client.download_body(m.id)
                    except ApexLogThrottledError as exc:
                        self._collection.error(exc)
                        self._metrics.soql_poll_errors.labels(
                            collector="apexlog", object="apexlog"
                        ).inc()
                        _log.error("apexlog: body download throttled; backing off: %s", exc)
                        return
                    except ApexLogError as exc:
                        if (
                            start_time is not None
                            and datetime.now(UTC) - start_time <= self._cfg.download_max_age
                        ):
                            self._collection.error(exc)
                            _log.warning(
                                "apexlog: body download failed for %s; deferring to next poll: %s",
                                m.id,
                                exc,
                            )
                            # On a fresh store, don't let the moving lookback drop the
                            # deferred row (or an earlier entry not yet committed).
                            self._deferred_lookback = lookback_start
                            # Do not fall through to the checkpoint-only path: our
                            # in-memory cursor already includes the failed row.
                            return
                        _log.warning(
                            "apexlog: body download failed for %s outside the retry window; "
                            "shipping metadata only: %s",
                            m.id,
                            exc,
                        )
                        self._collection.error(exc, failed=False)
                        skip_reason = "download_error"

                ckpt = json.dumps(
                    {"ids": list(window), _WATERMARK_FIELD: watermark}, sort_keys=True
                )
                yield self._build_entry(payload, watermark, ckpt, body, skip_reason)
                emitted_any = True
                self._metrics.apexlog_logs_ingested.inc()

            if len(page) < _PAGE_LIMIT:
                break

        self._deferred_lookback = None
        if any_progress and not emitted_any:
            # #64: every row this cycle was filtered/sampled out, but the
            # cursor still advanced — without a durable token the next cycle
            # (and every cycle after a restart) re-fetches and re-drops the
            # identical window forever. Commit the final position via a
            # checkpoint_only entry instead (never sent to the sink).
            ckpt = json.dumps({"ids": list(window), _WATERMARK_FIELD: watermark}, sort_keys=True)
            yield LogEntry(
                timestamp=datetime.now(UTC),
                labels={},
                line="",
                structured_metadata={},
                checkpoint=CheckpointToken(key=_CHECKPOINT_KEY, value=ckpt),
                checkpoint_only=True,
            )

    def _build_entry(
        self,
        payload: dict[str, object],
        watermark: str,
        checkpoint_value: str,
        body: str,
        skip_reason: str,
    ) -> LogEntry:
        # route_fields on the metadata gives us the configured sm_fields + level;
        # we then always promote the core metadata and use the body as the line.
        _discarded_line, sm = route_fields(payload, self._sm_fields)
        for k, v in payload.items():
            if v is not None and str(v) != "":
                sm.setdefault(k, str(v))

        line = body
        if skip_reason:
            self._metrics.apexlog_bodies_skipped.labels(reason=skip_reason).inc()
            sm["body_skipped"] = "true"
            sm["body_skip_reason"] = skip_reason
            line = json.dumps(payload, sort_keys=True, default=str)

        ts, used_fallback = extract_timestamp_checked(
            payload, field_names=("StartTime",), fallback=watermark_datetime(watermark)
        )
        if used_fallback:
            self._metrics.timestamp_fallbacks.labels(collector="apexlog").inc()

        return LogEntry(
            timestamp=ts,
            labels={"source": "apexlog", "event_type": "apexlog"},
            line=line,
            structured_metadata=sm,
            checkpoint=CheckpointToken(key=_CHECKPOINT_KEY, value=checkpoint_value),
        )
