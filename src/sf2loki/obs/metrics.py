"""OpenTelemetry-native metrics for sf2loki.

All metrics are emitted via OTLP/HTTP (push). There is no Prometheus scrape
endpoint — sf2loki is OTLP-native. An always-attached in-memory reader backs a
small Prometheus-compatible read shim (:attr:`Metrics.registry`) used by tests.

Call-site ergonomics (``.labels(**kw).inc()/.set()/.observe()``) are preserved
by thin wrappers over OTel instruments, so sources/sink/pipeline/auth call sites
are unchanged.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Protocol, cast

from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import (
    InMemoryMetricReader,
    MetricReader,
    PeriodicExportingMetricReader,
)

from sf2loki import __version__
from sf2loki.obs._generated import semconv
from sf2loki.obs.resource import build_resource

if TYPE_CHECKING:
    from opentelemetry.metrics import Meter

    from sf2loki.config import TelemetryConfig
    from sf2loki.model import LogEntry

_DROP_ATTR_KEYS = ("source", "event_type", "org")


def record_entries_dropped(metrics: Metrics, entries: Sequence[LogEntry], reason: str) -> None:
    """Count losses by stream identity, omitting missing or empty attributes.

    Only source, event type and configured org name are copied from the
    entry labels. Salesforce IDs and payload metadata are not attributes.
    """
    groups: Counter[tuple[tuple[str, str], ...]] = Counter()
    for entry in entries:
        key = tuple(
            (name, entry.labels[name]) for name in _DROP_ATTR_KEYS if entry.labels.get(name)
        )
        groups[key] += 1
    for key, count in groups.items():
        attrs = {"collector" if name == "source" else name: value for name, value in key}
        metrics.loki_entries_dropped.labels(reason=reason, **attrs).inc(count)


# Bucket boundaries for a collection's duration. The SDK defaults suit milliseconds.
_DURATION_BUCKETS = [0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1800]


def _attributes(kwargs: dict[str, str]) -> dict[str, str]:
    """Spell the ``collector`` keyword as the shared attribute name."""
    collector = kwargs.pop("collector", None)
    if collector is not None:
        kwargs[semconv.ATTR_IO_M7KNI_EXPORTER_COLLECTOR_NAME] = collector
    if "error_type" in kwargs:
        kwargs[semconv.ATTR_ERROR_TYPE] = kwargs.pop("error_type")
    return kwargs


# Empty attribute mapping reused for unlabelled instruments.
_NO_ATTRS: dict[str, str] = {}


# Structural protocols for the OTel instruments we use (the synchronous Gauge
# type is not publicly exported by opentelemetry.metrics, so we match by shape).
class _AddInstrument(Protocol):
    def add(self, amount: float, attributes: Mapping[str, str] | None = ...) -> None: ...


class _SetInstrument(Protocol):
    def set(self, amount: float, attributes: Mapping[str, str] | None = ...) -> None: ...


class _RecordInstrument(Protocol):
    def record(self, amount: float, attributes: Mapping[str, str] | None = ...) -> None: ...


# ---------------------------------------------------------------------------
# Thin wrappers giving OTel instruments the prometheus_client call surface.


class _BoundCounter:
    __slots__ = ("_attrs", "_instr")

    def __init__(self, instr: _AddInstrument, attrs: Mapping[str, str]) -> None:
        self._instr = instr
        self._attrs = attrs

    def inc(self, amount: float = 1) -> None:
        self._instr.add(amount, self._attrs)


class _Counter:
    __slots__ = ("_instr",)

    def __init__(self, instr: _AddInstrument) -> None:
        self._instr = instr

    def labels(self, **kwargs: str) -> _BoundCounter:
        return _BoundCounter(self._instr, _attributes(kwargs))

    def inc(self, amount: float = 1) -> None:
        self._instr.add(amount, _NO_ATTRS)


class _BoundGauge:
    __slots__ = ("_attrs", "_instr")

    def __init__(self, instr: _SetInstrument, attrs: Mapping[str, str]) -> None:
        self._instr = instr
        self._attrs = attrs

    def set(self, value: float) -> None:
        self._instr.set(value, self._attrs)


class _Gauge:
    __slots__ = ("_instr",)

    def __init__(self, instr: _SetInstrument) -> None:
        self._instr = instr

    def labels(self, **kwargs: str) -> _BoundGauge:
        return _BoundGauge(self._instr, _attributes(kwargs))

    def set(self, value: float) -> None:
        self._instr.set(value, _NO_ATTRS)


class _BoundHistogram:
    __slots__ = ("_attrs", "_instr")

    def __init__(self, instr: _RecordInstrument, attrs: Mapping[str, str]) -> None:
        self._instr = instr
        self._attrs = attrs

    def observe(self, value: float) -> None:
        self._instr.record(value, self._attrs)


class _Histogram:
    __slots__ = ("_instr",)

    def __init__(self, instr: _RecordInstrument) -> None:
        self._instr = instr

    def labels(self, **kwargs: str) -> _BoundHistogram:
        return _BoundHistogram(self._instr, _attributes(kwargs))

    def observe(self, value: float) -> None:
        self._instr.record(value, _NO_ATTRS)


def _counter(meter: Meter, spec: semconv.Metric) -> _Counter:
    return _Counter(meter.create_counter(spec.name, unit=spec.unit, description=spec.description))


def _gauge(meter: Meter, spec: semconv.Metric) -> _Gauge:
    return _Gauge(meter.create_gauge(spec.name, unit=spec.unit, description=spec.description))


def _histogram(
    meter: Meter, spec: semconv.Metric, buckets: list[float] | None = None
) -> _Histogram:
    return _Histogram(
        meter.create_histogram(
            spec.name,
            unit=spec.unit,
            description=spec.description,
            explicit_bucket_boundaries_advisory=buckets,
        )
    )


# ---------------------------------------------------------------------------
# Per-org proxies: inject an ``org=<name>`` attribute into every measurement of a
# per-org component (token provider, clients, sources, limits poller) without
# touching a single call-site. Built once per org in _OrgMetrics.__init__.


class _OrgCounter:
    __slots__ = ("_inner", "_org")

    def __init__(self, inner: _Counter, org: str) -> None:
        self._inner = inner
        self._org = org

    def labels(self, **kwargs: str) -> _BoundCounter:
        return self._inner.labels(org=self._org, **kwargs)

    def inc(self, amount: float = 1) -> None:
        self._inner.labels(org=self._org).inc(amount)


class _OrgGauge:
    __slots__ = ("_inner", "_org")

    def __init__(self, inner: _Gauge, org: str) -> None:
        self._inner = inner
        self._org = org

    def labels(self, **kwargs: str) -> _BoundGauge:
        return self._inner.labels(org=self._org, **kwargs)

    def set(self, value: float) -> None:
        self._inner.labels(org=self._org).set(value)


class _OrgHistogram:
    __slots__ = ("_inner", "_org")

    def __init__(self, inner: _Histogram, org: str) -> None:
        self._inner = inner
        self._org = org

    def labels(self, **kwargs: str) -> _BoundHistogram:
        return self._inner.labels(org=self._org, **kwargs)

    def observe(self, value: float) -> None:
        self._inner.labels(org=self._org).observe(value)


class _OrgMetrics:
    """A ``Metrics``-shaped facade that stamps ``org=<name>`` onto every instrument.

    Wraps each ``_Counter``/``_Gauge``/``_Histogram`` attribute of the shared
    ``Metrics`` with an org-injecting proxy (built once, here — not per call).
    Any non-instrument attribute or method (``registry``, ``force_flush``,
    ``shutdown``, ...) delegates to the wrapped instance via ``__getattr__``.
    """

    def __init__(self, inner: Metrics, org: str) -> None:
        self._inner = inner
        self._org = org
        for attr_name, attr in vars(inner).items():
            if isinstance(attr, _Counter):
                setattr(self, attr_name, _OrgCounter(attr, org))
            elif isinstance(attr, _Gauge):
                setattr(self, attr_name, _OrgGauge(attr, org))
            elif isinstance(attr, _Histogram):
                setattr(self, attr_name, _OrgHistogram(attr, org))

    def __getattr__(self, name: str) -> object:
        # Only reached for attributes NOT set in __init__ (the instrument
        # proxies above shadow the originals); delegates registry/force_flush/etc.
        return getattr(self._inner, name)


# ---------------------------------------------------------------------------
# Prometheus-compatible read shim over the in-memory reader (test introspection).


class _MetricsView:
    """Resolves prometheus-style sample names against an OTel in-memory reader.

    Mirrors prometheus_client's ``CollectorRegistry.get_sample_value`` so tests
    keep working: counters are queried with a ``_total`` suffix, histograms with
    ``_count`` / ``_sum``, gauges by their bare name.
    """

    def __init__(self, reader: InMemoryMetricReader) -> None:
        self._reader = reader
        # (instrument_name, sorted-attrs) -> {field: value}. On locked
        # opentelemetry-sdk 1.46.1, cumulative gauges keep exporting their
        # last written value on every collection (see
        # docs/observability/metrics.md); _cache retains last-seen samples
        # across test reads for uniform lookup.
        self._cache: dict[tuple[str, tuple[tuple[str, str], ...]], dict[str, float]] = {}

    @staticmethod
    def _candidate(name: str) -> tuple[str, str]:
        """Map a requested prometheus name → (otel instrument name, field)."""
        if name.endswith("_total"):
            return name[: -len("_total")], "value"
        if name.endswith("_count"):
            return name[: -len("_count")], "count"
        if name.endswith("_sum"):
            return name[: -len("_sum")], "sum"
        return name, "value"

    def _refresh(self) -> None:
        data = self._reader.get_metrics_data()
        if data is None:
            return
        for rm in data.resource_metrics:
            for sm in rm.scope_metrics:
                for metric in sm.metrics:
                    for dp in metric.data.data_points:
                        attrs = tuple(sorted((k, str(v)) for k, v in (dp.attributes or {}).items()))
                        rec: dict[str, float] = {}
                        for f in ("value", "count", "sum"):
                            v = getattr(dp, f, None)
                            if v is not None:
                                rec[f] = float(v)
                        self._cache[(metric.name, attrs)] = rec

    def get_sample_value(self, name: str, labels: Mapping[str, str] | None = None) -> float | None:
        self._refresh()
        base, field = self._candidate(name)
        want = tuple(sorted((k, str(v)) for k, v in (labels or {}).items()))
        rec = self._cache.get((base, want))
        return None if rec is None else rec.get(field)

    def sum_samples(self, name: str) -> float:
        """Sum one sample across every attribute set; return zero if absent."""
        self._refresh()
        base, field = self._candidate(name)
        return sum(
            rec.get(field, 0.0)
            for (instrument, _), rec in self._cache.items()
            if instrument == base
        )


class ArchiveMetrics:
    """Deployment-wide archive signals, registered only when the archive is configured."""

    def __init__(self, meter: Meter) -> None:
        self.objects = _counter(meter, semconv.SF2LOKI_ARCHIVE_OBJECTS)
        self.bytes = _counter(meter, semconv.SF2LOKI_ARCHIVE_BYTES)
        self.write_duration = _histogram(meter, semconv.SF2LOKI_ARCHIVE_WRITE_DURATION)
        self.entries_dropped = _counter(meter, semconv.SF2LOKI_ARCHIVE_ENTRIES_DROPPED)
        self.failing = _gauge(meter, semconv.SF2LOKI_ARCHIVE_FAILING)


class Metrics:
    """Container for all sf2loki metrics, backed by an OTel ``MeterProvider``.

    Each instance owns its own provider + in-memory reader, so tests can build
    isolated instances freely. When ``telemetry.enabled`` is set, a periodic
    OTLP/HTTP exporter is attached and metrics are pushed to ``telemetry.endpoint``
    using ``otlp_headers`` (resolved by the caller — e.g. Basic auth).
    """

    def __init__(
        self,
        *,
        version: str = __version__,
        telemetry: TelemetryConfig | None = None,
        otlp_headers: Mapping[str, str] | None = None,
    ) -> None:
        self._in_memory = InMemoryMetricReader()
        readers: list[MetricReader] = [self._in_memory]

        if telemetry is not None and telemetry.enabled:
            from opentelemetry.exporter.otlp.proto.http.metric_exporter import (
                OTLPMetricExporter,
            )

            headers = dict(otlp_headers) if otlp_headers is not None else dict(telemetry.headers)
            exporter = OTLPMetricExporter(
                endpoint=telemetry.endpoint or None,
                headers=headers or None,
            )
            readers.append(
                PeriodicExportingMetricReader(
                    exporter,
                    export_interval_millis=int(telemetry.export_interval.total_seconds() * 1000),
                )
            )

        self._provider = MeterProvider(
            metric_readers=readers,
            resource=build_resource(
                version,
                telemetry.resource_attributes if telemetry else None,
                include_service_version=False,
            ),
        )
        meter = self._provider.get_meter("sf2loki")
        self.registry = _MetricsView(self._in_memory)

        # --- Shared with other exporters (io.m7kni.exporter registry) ---
        self.collector_last_success = _gauge(
            meter, semconv.IO_M7KNI_EXPORTER_COLLECTOR_LAST_SUCCESS_TIMESTAMP
        )
        self.collector_duration = _histogram(
            meter, semconv.IO_M7KNI_EXPORTER_COLLECTOR_DURATION, buckets=_DURATION_BUCKETS
        )
        self.collector_errors = _counter(meter, semconv.IO_M7KNI_EXPORTER_COLLECTOR_ERRORS)

        self.events_ingested = _counter(meter, semconv.SF2LOKI_EVENTS_INGESTED)
        self.decode_errors = _counter(meter, semconv.SF2LOKI_DECODE_ERRORS)
        self.loki_push = _counter(meter, semconv.SF2LOKI_LOKI_PUSH)
        self.loki_entries_dropped = _counter(meter, semconv.SF2LOKI_LOKI_ENTRIES_DROPPED)
        self.deadletter_entries_written = _counter(
            meter, semconv.SF2LOKI_DEADLETTER_ENTRIES_WRITTEN
        )
        self.deadletter_bytes_written = _counter(meter, semconv.SF2LOKI_DEADLETTER_BYTES_WRITTEN)
        self.deadletter_write_errors = _counter(meter, semconv.SF2LOKI_DEADLETTER_WRITE_ERRORS)
        self.pipeline_entries_abandoned = _counter(
            meter, semconv.SF2LOKI_PIPELINE_ENTRIES_ABANDONED
        )
        self.loki_push_duration = _histogram(meter, semconv.SF2LOKI_LOKI_PUSH_DURATION_SECONDS)
        self.loki_bytes_pushed = _counter(meter, semconv.SF2LOKI_LOKI_BYTES_PUSHED)
        self.last_push_success_ts = _gauge(
            meter, semconv.SF2LOKI_LAST_PUSH_SUCCESS_TIMESTAMP_SECONDS
        )
        # EventLogFile routinely arrives hours late. Keep the Hourly alert
        # threshold on a bucket boundary so interpolation cannot move an
        # entirely below-threshold drain above the alert cutoff.
        self.ingest_lag = _histogram(
            meter,
            semconv.SF2LOKI_INGEST_LAG_SECONDS,
            buckets=[
                1,
                5,
                15,
                60,
                300,
                900,
                1800,
                3600,
                7200,
                14400,
                28800,
                43200,
                86400,
            ],
        )
        self.last_replay_commit_ts = _gauge(
            meter, semconv.SF2LOKI_LAST_REPLAY_COMMIT_TIMESTAMP_SECONDS
        )
        self.pubsub_pending_credits = _gauge(meter, semconv.SF2LOKI_PUBSUB_PENDING_CREDITS)
        self.pubsub_reconnects = _counter(meter, semconv.SF2LOKI_PUBSUB_RECONNECTS)
        self.pubsub_replay_fallbacks = _counter(meter, semconv.SF2LOKI_PUBSUB_REPLAY_FALLBACKS)
        self.pubsub_stream_stalls = _counter(meter, semconv.SF2LOKI_PUBSUB_STREAM_STALLS)
        self.salesforce_api_throttled = _counter(meter, semconv.SF2LOKI_SALESFORCE_API_THROTTLED)
        self.pubsub_stream_up = _gauge(meter, semconv.SF2LOKI_PUBSUB_STREAM_UP)
        self.pubsub_stream_errors = _counter(meter, semconv.SF2LOKI_PUBSUB_STREAM_ERRORS)
        self.watermark_ts = _gauge(meter, semconv.SF2LOKI_WATERMARK_TIMESTAMP_SECONDS)
        self.watermark_stalls = _counter(meter, semconv.SF2LOKI_WATERMARK_STALLS)
        self.pubsub_managed_commits = _counter(meter, semconv.SF2LOKI_PUBSUB_MANAGED_COMMITS)
        self.pubsub_managed_held = _counter(meter, semconv.SF2LOKI_PUBSUB_MANAGED_HELD)
        self.pubsub_decode_stalls = _counter(meter, semconv.SF2LOKI_PUBSUB_DECODE_STALLS)
        self.checkpoint_load_errors = _counter(meter, semconv.SF2LOKI_CHECKPOINT_LOAD_ERRORS)
        self.auth_refreshes = _counter(meter, semconv.SF2LOKI_AUTH_REFRESHES)
        self.auth_errors = _counter(meter, semconv.SF2LOKI_AUTH_ERRORS)
        self.schema_cache_size = _gauge(meter, semconv.SF2LOKI_SCHEMA_CACHE_SIZE)
        self.queue_depth = _gauge(meter, semconv.SF2LOKI_QUEUE_DEPTH)

        # --- EventLogFile source (Phase 3) ---
        self.eventlogfile_files_processed = _counter(
            meter, semconv.SF2LOKI_EVENTLOGFILE_FILES_PROCESSED
        )
        self.eventlogfile_rows_ingested = _counter(
            meter, semconv.SF2LOKI_EVENTLOGFILE_ROWS_INGESTED
        )
        self.label_cardinality_exceeded = _counter(
            meter, semconv.SF2LOKI_LABEL_CARDINALITY_EXCEEDED
        )
        self.eventlogfile_download_bytes = _counter(
            meter, semconv.SF2LOKI_EVENTLOGFILE_DOWNLOAD_BYTES
        )
        self.eventlogfile_download_errors = _counter(
            meter, semconv.SF2LOKI_EVENTLOGFILE_DOWNLOAD_ERRORS
        )
        self.soql_poll_errors = _counter(meter, semconv.SF2LOKI_SOQL_POLL_ERRORS)
        self.apexlog_logs_ingested = _counter(meter, semconv.SF2LOKI_APEXLOG_LOGS_INGESTED)
        self.apexlog_download_bytes = _counter(meter, semconv.SF2LOKI_APEXLOG_DOWNLOAD_BYTES)
        self.apexlog_bodies_skipped = _counter(meter, semconv.SF2LOKI_APEXLOG_BODIES_SKIPPED)
        self.apexlog_download_errors = _counter(meter, semconv.SF2LOKI_APEXLOG_DOWNLOAD_ERRORS)
        self.timestamp_fallbacks = _counter(meter, semconv.SF2LOKI_TIMESTAMP_FALLBACKS)
        self.lines_truncated = _counter(meter, semconv.SF2LOKI_LINES_TRUNCATED)

        # --- Egress guardrails (sampling / rate cap / daily byte budget) ---
        self.entries_sampled_out = _counter(meter, semconv.SF2LOKI_ENTRIES_SAMPLED_OUT)
        self.rows_filtered = _counter(meter, semconv.SF2LOKI_ROWS_FILTERED)
        self.egress_budget_used_bytes = _gauge(meter, semconv.SF2LOKI_EGRESS_BUDGET_USED_BYTES)
        self.egress_paused = _gauge(meter, semconv.SF2LOKI_EGRESS_PAUSED)

        # --- EventLogFile cycle timing (concurrent per-type processing) ---
        self.eventlogfile_cycle_seconds = _gauge(meter, semconv.SF2LOKI_EVENTLOGFILE_CYCLE_SECONDS)

        # --- HA / leadership ---
        self.leader = _gauge(meter, semconv.SF2LOKI_LEADER)

        # --- Salesforce org limits (API usage, storage, streaming events, ...) ---
        self.salesforce_limit_max = _gauge(meter, semconv.SF2LOKI_SALESFORCE_LIMIT_MAX)
        self.salesforce_limit_remaining = _gauge(meter, semconv.SF2LOKI_SALESFORCE_LIMIT_REMAINING)
        self.salesforce_limits_poll_errors = _counter(
            meter, semconv.SF2LOKI_SALESFORCE_LIMITS_POLL_ERRORS
        )

        self.build_info = _gauge(meter, semconv.SF2LOKI_BUILD_INFO)
        self.build_info.labels(version=version).set(1)

    @cached_property
    def archive(self) -> ArchiveMetrics:
        """Register and return the optional archive instruments."""
        return ArchiveMetrics(self._provider.get_meter("sf2loki"))

    def for_org(self, org: str) -> Metrics:
        """Return a view that stamps ``org=<name>`` onto every measurement.

        ``org == ""`` (single-org / legacy mode) returns ``self`` — zero overhead
        and no ``org`` label, so single-org metrics are bit-identical. A non-empty
        name returns an :class:`_OrgMetrics` facade (cast to ``Metrics`` for the
        call-sites, which are unchanged). Give it to per-org components (token
        provider, Salesforce clients, sources, limits poller); keep the raw
        ``Metrics`` for the deployment-wide pipeline/sink.
        """
        if not org:
            return self
        return cast("Metrics", _OrgMetrics(self, org))

    def force_flush(self, timeout_millis: int = 5000) -> None:
        """Flush any pending exports (best-effort; safe to call when disabled)."""
        self._provider.force_flush(timeout_millis=timeout_millis)

    def shutdown(self, timeout_millis: int = 5000) -> None:
        """Flush and shut down the meter provider (call during graceful shutdown)."""
        self._provider.shutdown(timeout_millis=timeout_millis)
