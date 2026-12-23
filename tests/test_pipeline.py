"""Tests for the Pipeline batching / commit / retry / drop behaviour."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import cramjam
import httpx
import pytest
import structlog.testing
from opentelemetry.sdk.metrics.export import Gauge

from sf2loki import app as app_module
from sf2loki.app import App, Pipeline
from sf2loki.config import Config, DeadLetterConfig, EgressConfig, LokiBatchConfig, LokiConfig
from sf2loki.deadletter import DeadLetterWriter, ReplayScope, build_writer, iter_dead_letters
from sf2loki.egress import EgressGovernor
from sf2loki.model import Batch, CheckpointToken, LogEntry
from sf2loki.obs.metrics import Metrics
from sf2loki.sinks.base import PermanentSinkError, RetryableSinkError
from sf2loki.sinks.loki._generated import loki_push_pb2
from sf2loki.sinks.loki.sink import LokiSink
from sf2loki.sources.eventlog_objects_source import EventLogObjectsSource
from sf2loki.sources.org_adapter import OrgSource
from sf2loki.state.base import CheckpointStore
from sf2loki.state.file_store import FileCheckpointStore

# The `wait_until` fixture (tests/conftest.py): bounded poll-for-condition,
# used throughout this file in place of a fixed `asyncio.sleep(N)` wherever
# the sleep was really "wait for the other task to reach some state" rather
# than an assertion about a real elapsed duration.
WaitUntil = Callable[..., Awaitable[None]]


def _entry(key: str, value: str, line: str = "{}") -> LogEntry:
    return LogEntry(
        timestamp=datetime.now(UTC),
        labels={"source": "test", "event_type": "Thing"},
        line=line,
        structured_metadata={},
        checkpoint=CheckpointToken(key=key, value=value),
    )


def _keepalive(key: str, value: str) -> LogEntry:
    """A checkpoint-only entry (e.g. a Pub/Sub keepalive latest_replay_id)."""
    return LogEntry(
        timestamp=datetime.now(UTC),
        labels={},
        line="",
        structured_metadata={},
        checkpoint=CheckpointToken(key=key, value=value),
        checkpoint_only=True,
    )


class FakeSource:
    name = "test"

    def __init__(self, entries: list[LogEntry], *, block: asyncio.Event | None = None) -> None:
        self._entries = entries
        self._block = block

    async def events(self, state: object, stop: asyncio.Event) -> AsyncIterator[LogEntry]:
        for e in self._entries:
            yield e
        if self._block is not None:
            await self._block.wait()


class FakeSink:
    def __init__(self, *, fail_times: int = 0, permanent: bool = False) -> None:
        self.pushed: list[Batch] = []
        self._fail_times = fail_times
        self._permanent = permanent
        self.attempts = 0

    async def push(self, batch: Batch) -> None:
        self.attempts += 1
        if self._permanent:
            raise PermanentSinkError("nope")
        if self._fail_times > 0:
            self._fail_times -= 1
            raise RetryableSinkError("transient")
        self.pushed.append(batch)

    async def aclose(self) -> None:
        return None


class FakeState:
    def __init__(self) -> None:
        self.committed: dict[str, str] = {}

    async def load(self, key: str) -> str | None:
        return self.committed.get(key)

    async def commit(self, key: str, value: str) -> None:
        self.committed[key] = value


def _batch_cfg(**kw: object) -> LokiBatchConfig:
    base: dict[str, object] = {
        "max_entries": 100,
        "max_bytes": 10**9,
        "flush_interval": timedelta(seconds=0.05),
    }
    base.update(kw)
    return LokiBatchConfig(**base)  # type: ignore[arg-type]


def _pipeline(source: FakeSource, sink: FakeSink, state: FakeState, **kw: object) -> Pipeline:
    return Pipeline(
        sources=[source],
        sink=sink,
        state=state,
        batch=_batch_cfg(**kw),
        metrics=Metrics(),
    )


async def test_happy_path_pushes_and_commits() -> None:
    src = FakeSource([_entry("pubsub:/event/X", "v1"), _entry("pubsub:/event/X", "v2")])
    sink = FakeSink()
    state = FakeState()
    pipe = _pipeline(src, sink, state, max_entries=2)

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    assert sum(len(b.entries) for b in sink.pushed) == 2
    # Last token per key wins.
    assert state.committed == {"pubsub:/event/X": "v2"}


async def test_ingest_lag_identifies_source_and_event_type() -> None:
    class EventLogFile(FakeSource):
        name = "eventlogfile"

    row = _entry("eventlogfile:Login", "cursor")
    row.labels = {"source": "eventlogfile", "event_type": "Login"}
    sink = FakeSink()
    metrics = Metrics()
    pipe = Pipeline(
        sources=[EventLogFile([row, _keepalive("eventlogfile:Login", "cursor")])],
        sink=sink,
        state=FakeState(),
        batch=_batch_cfg(),
        metrics=metrics,
    )

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    assert sum(len(batch.entries) for batch in sink.pushed) == 1
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_ingest_lag_seconds_count",
            {"io.m7kni.exporter.collector.name": "eventlogfile", "event_type": "Login"},
        )
        == 1.0
    )


async def test_pipeline_metrics_omit_org_in_single_org_mode() -> None:
    row = _entry("pubsub:/event/LoginEventStream", "v1")
    row.labels = {"source": "pubsub", "event_type": "Login"}
    metrics = Metrics()
    pipe = Pipeline(
        sources=[FakeSource([row])],
        sink=FakeSink(),
        state=FakeState(),
        batch=_batch_cfg(),
        metrics=metrics,
    )

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    expected_labels = {"io.m7kni.exporter.collector.name": "test", "event_type": "Login"}
    assert (
        metrics.registry.get_sample_value("sf2loki_events_ingested_total", expected_labels) == 1.0
    )
    assert (
        metrics.registry.get_sample_value("sf2loki_ingest_lag_seconds_count", expected_labels)
        == 1.0
    )
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_events_ingested_total", {**expected_labels, "org": ""}
        )
        is None
    )


async def test_pipeline_metrics_carry_org_in_multiorg_mode() -> None:
    prod_row = _entry("pubsub:/event/LoginEventStream", "v1")
    prod_row.labels = {"source": "pubsub", "event_type": "Login"}
    sandbox_row = _entry("pubsub:/event/LoginEventStream", "v2")
    sandbox_row.labels = {"source": "pubsub", "event_type": "Login"}
    metrics = Metrics()
    pipe = Pipeline(
        sources=[
            OrgSource(FakeSource([prod_row]), org="prod", environment="production"),
            OrgSource(FakeSource([sandbox_row]), org="sandbox", environment="sandbox"),
        ],
        sink=FakeSink(),
        state=FakeState(),
        batch=_batch_cfg(),
        metrics=metrics,
    )

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    for org in ("prod", "sandbox"):
        labels = {"io.m7kni.exporter.collector.name": "test", "event_type": "Login", "org": org}
        assert metrics.registry.get_sample_value("sf2loki_events_ingested_total", labels) == 1.0
        assert metrics.registry.get_sample_value("sf2loki_ingest_lag_seconds_count", labels) == 1.0
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_events_ingested_total",
            {"io.m7kni.exporter.collector.name": "test", "event_type": "Login"},
        )
        is None
    )
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_ingest_lag_seconds_count",
            {"io.m7kni.exporter.collector.name": "test", "event_type": "Login"},
        )
        is None
    )


async def test_static_labels_injected() -> None:
    src = FakeSource([_entry("k", "v")])
    sink = FakeSink()
    state = FakeState()
    pipe = _pipeline(src, sink, state)
    pipe.set_static_labels({"job": "sf2loki", "sf_org_id": "00D", "environment": "prod"})

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    (batch,) = sink.pushed
    labels = batch.entries[0].labels
    assert labels["job"] == "sf2loki"
    assert labels["sf_org_id"] == "00D"
    assert labels["environment"] == "prod"
    assert labels["source"] == "test"  # source-set labels preserved


async def test_permanent_error_drops_and_advances() -> None:
    src = FakeSource([_entry("k", "v")])
    sink = FakeSink(permanent=True)
    state = FakeState()
    pipe = _pipeline(src, sink, state)

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    assert sink.pushed == []  # nothing successfully pushed
    assert state.committed == {"k": "v"}  # but the checkpoint advanced past the poison batch


async def test_deadletter_pipeline_captures_permanent_drop_before_commit(tmp_path: Path) -> None:
    path = tmp_path / "spool"
    writer = build_writer(DeadLetterConfig(enabled=True, path=path))
    first, last = _entry("cursor", "first", "雪\n"), _entry("cursor", "second", "other")
    first.structured_metadata = {"sample": "é"}
    scope = ReplayScope("https://loki.example.invalid/push", "fixture-tenant")
    metrics = Metrics()

    class InspectedState(FakeState):
        async def commit(self, key: str, value: str) -> None:
            (file,) = path.glob("*.ndjson")
            records = list(iter_dead_letters(file))
            assert [record.entry for record in records] == [first, last]
            assert [record.reason for record in records] == ["permanent", "permanent"]
            assert all(record.scope == scope and not record.truncated for record in records)
            await super().commit(key, value)

    state = InspectedState()
    pipe = Pipeline(
        sources=[FakeSource([first, last])],
        sink=FakeSink(permanent=True),
        state=state,
        batch=_batch_cfg(),
        metrics=metrics,
        dead_letter=writer,
        dead_letter_scope=lambda _: scope,
    )
    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)
    assert state.committed == {"cursor": "second"}
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_deadletter_entries_written_total", {"reason": "permanent"}
        )
        == 2
    )
    assert metrics.registry.sum_samples("sf2loki_deadletter_bytes_written_total") > 0


@pytest.mark.parametrize(("status", "reason"), [(400, "bad_request"), (413, "oversized_413")])
async def test_deadletter_pipeline_captures_capped_singleton_as_sent(
    tmp_path: Path, status: int, reason: str
) -> None:
    path = tmp_path / "spool"
    spool = DeadLetterConfig(enabled=True, path=path, max_file_bytes=512)
    writer = build_writer(spool)
    batch = _batch_cfg(max_entries=1, max_line_bytes=15)
    scope = ReplayScope("https://loki.example.invalid/push", "fixture-tenant")
    loki = LokiConfig(url=scope.push_url, tenant_id=scope.tenant_id, batch=batch)
    original = "é" * 512
    row = _entry("cursor", "next", original)
    row.structured_metadata = {"sample": "雪"}
    metrics, state = Metrics(), FakeState()
    sent: list[bytes] = []

    def reject(request: httpx.Request) -> httpx.Response:
        assert not state.committed
        assert request.headers["Content-Type"] == "application/x-protobuf"
        body = bytes(cramjam.snappy.decompress_raw(request.content))
        push = loki_push_pb2.PushRequest()
        push.ParseFromString(body)
        (stream,) = push.streams
        (entry,) = stream.entries
        sent.append(entry.line.encode("utf-8"))
        return httpx.Response(status)

    async with httpx.AsyncClient(transport=httpx.MockTransport(reject)) as client:
        pipe = Pipeline(
            sources=[FakeSource([row])],
            sink=LokiSink(loki, client, metrics=metrics, dead_letter=writer),
            state=state,
            batch=batch,
            metrics=metrics,
            dead_letter=writer,
            dead_letter_scope=lambda _: scope,
        )
        await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    assert sent == [("é" * 7).encode("utf-8")]
    assert row.line == original and row.line_nbytes() > spool.max_file_bytes
    assert state.committed == {"cursor": "next"}
    assert metrics.registry.sum_samples("sf2loki_loki_entries_dropped_total") == 1
    assert metrics.registry.sum_samples("sf2loki_deadletter_write_errors_total") == 0
    (segment,) = path.glob("*.ndjson")
    assert segment.stat().st_size <= spool.max_file_bytes
    (record,) = iter_dead_letters(segment)
    assert record.entry.line.encode("utf-8") == sent[0]
    assert (record.truncated, record.reason, record.scope) == (True, reason, scope)
    assert record.entry.checkpoint == row.checkpoint
    assert record.entry.structured_metadata == row.structured_metadata


@pytest.mark.parametrize("include_budget_drops", [False, True])
async def test_deadletter_pipeline_budget_capture_is_opt_in(
    tmp_path: Path, include_budget_drops: bool
) -> None:
    path = tmp_path / "spool"
    metrics, state, sink = Metrics(), FakeState(), FakeSink()
    governor = EgressGovernor(
        EgressConfig(daily_byte_budget=1, budget_action="drop"), state=state, metrics=metrics
    )
    scope = ReplayScope("https://loki.example.invalid/push", None)
    row = _entry("cursor", "next", "over budget")
    config = DeadLetterConfig(enabled=True, path=path, include_budget_drops=include_budget_drops)
    pipe = Pipeline(
        sources=[FakeSource([row])],
        sink=sink,
        state=state,
        batch=_batch_cfg(),
        metrics=metrics,
        governor=governor,
        dead_letter=build_writer(config),
        dead_letter_scope=lambda _: scope,
        capture_budget_drops=config.include_budget_drops,
    )
    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)
    assert state.committed["cursor"] == "next"
    assert not sink.attempts
    if include_budget_drops:
        (file,) = path.glob("*.ndjson")
        (record,) = iter_dead_letters(file)
        assert record.reason == "budget" and record.entry == row
    else:
        assert not path.exists()


@pytest.mark.parametrize("enabled", [False, True], ids=["default", "write-error"])
async def test_deadletter_pipeline_disabled_or_write_failure_preserves_progress(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, enabled: bool
) -> None:
    path = tmp_path / "spool"
    metrics, state = Metrics(), FakeState()
    config = DeadLetterConfig(path=path, **({"enabled": True} if enabled else {}))

    def fail(*args: object, **kwargs: object) -> int:
        raise OSError("synthetic-sensitive-details")

    monkeypatch.setattr(DeadLetterWriter, "write", fail)
    pipe = Pipeline(
        sources=[FakeSource([_entry("cursor", "next")])],
        sink=FakeSink(permanent=True),
        state=state,
        batch=_batch_cfg(),
        metrics=metrics,
        dead_letter=build_writer(config),
        dead_letter_scope=lambda _: ReplayScope("https://loki.example.invalid/push", None),
    )
    with structlog.testing.capture_logs() as captured:
        await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)
    assert state.committed == {"cursor": "next"}
    assert metrics.registry.sum_samples("sf2loki_loki_entries_dropped_total") == 1
    assert metrics.registry.sum_samples("sf2loki_deadletter_write_errors_total") == int(enabled)
    assert any(log["event"] == "dropping undeliverable batch" for log in captured)
    errors = [log for log in captured if log["event"] == "could not capture dead-letter entries"]
    assert len(errors) == int(enabled)
    assert "synthetic-sensitive-details" not in repr(captured)
    assert not path.exists()


async def test_permanent_error_counts_all_dropped_entries() -> None:
    # Count actual entries by stream, not batches, and never promote payload or SF IDs.
    entries = [_entry("k", "1"), _entry("k", "2"), _entry("other", "3")]
    entries[2].labels.update(event_type="Other", org="example-org", sf_org_id="synthetic-sf-id")
    entries[2].structured_metadata = {"org": "payload-org", "record_id": "synthetic-record"}
    src = FakeSource([*entries, _keepalive("other", "4")])
    sink = FakeSink(permanent=True)
    state = FakeState()
    metrics = Metrics()
    pipe = Pipeline(
        sources=[src], sink=sink, state=state, batch=_batch_cfg(max_entries=10), metrics=metrics
    )

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    name = "sf2loki_loki_entries_dropped_total"
    assert (
        metrics.registry.get_sample_value(
            name,
            {
                "reason": "permanent",
                "io.m7kni.exporter.collector.name": "test",
                "event_type": "Thing",
            },
        )
        == 2.0
    )
    assert (
        metrics.registry.get_sample_value(
            name,
            {
                "reason": "permanent",
                "io.m7kni.exporter.collector.name": "test",
                "event_type": "Other",
                "org": "example-org",
            },
        )
        == 1.0
    )
    assert metrics.registry.get_sample_value(name, {"reason": "permanent"}) is None
    assert metrics.registry.sum_samples(name) == 3.0
    # loki_push{outcome} counts batch outcomes only — no "dropped" outcome anymore.
    assert (
        metrics.registry.get_sample_value("sf2loki_loki_push_total", {"outcome": "dropped"}) is None
    )


async def test_permanent_drop_is_logged_with_count_and_reason() -> None:
    src = FakeSource([_entry("k", "1"), _entry("k", "2")])
    sink = FakeSink(permanent=True)
    state = FakeState()
    pipe = _pipeline(src, sink, state, max_entries=10)

    with structlog.testing.capture_logs() as captured:
        await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    drops = [e for e in captured if e["log_level"] == "error" and e.get("entries") == 2]
    assert drops, f"no ERROR drop log with entry count; got {captured}"
    assert drops[0]["reason"] == "permanent"


async def test_retryable_then_success(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(app_module, "_RETRY_BACKOFF_BASE", 0.0)
    src = FakeSource([_entry("k", "v")])
    sink = FakeSink(fail_times=2)
    state = FakeState()
    pipe = _pipeline(src, sink, state)

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    assert sink.attempts == 3  # two failures + one success
    assert len(sink.pushed) == 1
    assert state.committed == {"k": "v"}


async def test_flush_by_interval_before_source_finishes(wait_until: WaitUntil) -> None:
    block = asyncio.Event()
    src = FakeSource([_entry("k", "v")], block=block)
    sink = FakeSink()
    state = FakeState()
    pipe = _pipeline(src, sink, state, max_entries=1000)  # never hit size threshold

    task = asyncio.create_task(pipe.run(asyncio.Event()))
    # Wait for the consumer to hit the flush_interval (0.05s) while the source is blocked.
    await wait_until(lambda: len(sink.pushed) == 1)
    assert len(sink.pushed) == 1  # flushed by interval, not by source completion

    block.set()
    await asyncio.wait_for(task, timeout=2)


async def test_multiple_sources_all_drained() -> None:
    s1 = FakeSource([_entry("a", "1")])
    s2 = FakeSource([_entry("b", "2")])
    sink = FakeSink()
    state = FakeState()
    pipe = Pipeline(
        sources=[s1, s2], sink=sink, state=state, batch=_batch_cfg(max_entries=1), metrics=Metrics()
    )

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    assert state.committed == {"a": "1", "b": "2"}


async def test_no_sources_returns_immediately() -> None:
    pipe = Pipeline(
        sources=[], sink=FakeSink(), state=FakeState(), batch=_batch_cfg(), metrics=Metrics()
    )
    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)


# --- Commit metrics (last_replay_commit_ts / watermark_ts) ------------------


@pytest.mark.parametrize(
    ("key", "value", "instrument", "labels"),
    [
        pytest.param(
            "pubsub:/event/LoginEventStream",
            "AAEC",
            "sf2loki_last_replay_commit_timestamp_seconds",
            {"topic": "/event/LoginEventStream"},
            id="pubsub",
        ),
        pytest.param(
            "eventlog_objects:LoginEvent",
            "2024-06-01T12:00:00Z",
            "sf2loki_watermark_timestamp_seconds",
            {"io.m7kni.exporter.collector.name": "eventlog_objects", "object": "LoginEvent"},
            id="eventlog-objects",
        ),
        pytest.param(
            "eventlogfile:Login",
            '{"last_created":"2024-06-01T12:00:00Z","ids":[]}',
            "sf2loki_watermark_timestamp_seconds",
            {"io.m7kni.exporter.collector.name": "eventlogfile", "object": "Login"},
            id="eventlogfile",
        ),
        pytest.param(
            "apexlog",
            '{"last_ts":"2024-06-01T12:00:00Z","ids":[]}',
            "sf2loki_watermark_timestamp_seconds",
            {"io.m7kni.exporter.collector.name": "apexlog", "object": "apexlog"},
            id="apexlog",
        ),
    ],
)
async def test_commit_metric_for_org_key(
    key: str, value: str, instrument: str, labels: dict[str, str]
) -> None:
    state = FakeState()
    metrics = Metrics()
    pipe = Pipeline(
        sources=[FakeSource([_keepalive(f"org=prod:{key}", value)])],
        sink=FakeSink(),
        state=state,
        batch=_batch_cfg(),
        metrics=metrics,
    )

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    assert state.committed == {f"org=prod:{key}": value}
    sample = metrics.registry.get_sample_value(instrument, {**labels, "org": "prod"})
    if key.startswith("pubsub:"):
        assert sample is not None and sample > 0.0
    else:
        assert sample == datetime(2024, 6, 1, 12, tzinfo=UTC).timestamp()


@pytest.mark.parametrize("multi_org", [True, False], ids=["multi-org", "single-org"])
async def test_app_checkpoint_metric_series(
    multi_org: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    config_with: Callable[..., Config],
) -> None:
    key = "eventlog_objects:LoginEvent"
    reserved = "backfill:Hourly:Login"
    initial = {key: "2024-06-01T11:00:00Z"}
    if multi_org:
        initial[f"org=emea:{key}"] = "2024-06-01T12:00:00Z"
    path = tmp_path / "state.json"
    path.write_text(json.dumps(initial))
    sources = {
        "pubsub": {"enabled": False},
        "eventlog_objects": {"enabled": True, "objects": [{"name": "LoginEvent"}]},
    }
    salesforce = {"client_id": "cid", "username": "svc@example.com", "private_key": "DUMMYKEY"}
    org_config = (
        {
            "salesforce": None,
            "orgs": [
                {"name": name, "salesforce": salesforce, "sources": sources}
                for name in ("prod", "emea")
            ],
        }
        if multi_org
        else {"salesforce": salesforce, "sources": sources}
    )

    async def events(
        _source: EventLogObjectsSource, state: CheckpointStore, _stop: asyncio.Event
    ) -> AsyncIterator[LogEntry]:
        last = await state.load(key)
        assert last is not None
        next_ts = datetime.fromisoformat(last) + timedelta(hours=1)
        entry = _keepalive(key, next_ts.isoformat())
        # Gauge attribution must come from the committed key, not entry labels.
        entry.labels = {"org": "wrong-org", "sf_org_id": "synthetic-id", "environment": "sandbox"}
        yield entry
        yield _keepalive(reserved, "ignored")

    monkeypatch.setattr(EventLogObjectsSource, "events", events)
    app = App.build(config_with(state={"file": {"path": path}}, **org_config))
    try:
        await asyncio.wait_for(app._pipeline.run(asyncio.Event()), timeout=2)
        data = app._metrics._in_memory.get_metrics_data()
    finally:
        app._metrics.shutdown()
        await app._shutdown()

    assert data is not None
    samples = {
        (metric.name, frozenset((point.attributes or {}).items()), point.value)
        for resource in data.resource_metrics
        for scope in resource.scope_metrics
        for metric in scope.metrics
        if metric.name
        in {"sf2loki_watermark_timestamp_seconds", "sf2loki_last_replay_commit_timestamp_seconds"}
        and isinstance(metric.data, Gauge)
        for point in metric.data.data_points
    }
    # Exact series, including absence of org="" and of gauges for the reserved key.
    expected = [("prod", 12), ("emea", 13)] if multi_org else [("", 12)]
    assert samples == {
        (
            "sf2loki_watermark_timestamp_seconds",
            frozenset(
                {
                    "io.m7kni.exporter.collector.name": "eventlog_objects",
                    "object": "LoginEvent",
                    **org_label,
                }.items()
            ),
            datetime(2024, 6, 1, hour, tzinfo=UTC).timestamp(),
        )
        for org, hour in expected
        for org_label in ({"org": org} if org else {},)
    }
    committed = json.loads(path.read_text())
    for org, hour in expected:
        prefix = f"org={org}:" if org else ""
        assert committed[prefix + key] == datetime(2024, 6, 1, hour, tzinfo=UTC).isoformat()
        assert committed[prefix + reserved] == "ignored"


async def test_commit_updates_last_replay_commit_ts_for_pubsub_key() -> None:
    src = FakeSource([_entry("pubsub:/event/LoginEventStream", "AAEC")])
    sink = FakeSink()
    state = FakeState()
    metrics = Metrics()
    pipe = Pipeline(sources=[src], sink=sink, state=state, batch=_batch_cfg(), metrics=metrics)

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    val = metrics.registry.get_sample_value(
        "sf2loki_last_replay_commit_timestamp_seconds",
        {"topic": "/event/LoginEventStream"},
    )
    assert val is not None and val > 0.0


_requires_tzset = pytest.mark.skipif(not hasattr(time, "tzset"), reason="requires Unix time.tzset")


@pytest.mark.parametrize(
    ("timestamp", "host_tz"),
    [
        pytest.param("2024-06-01T12:00:00.000Z", None, id="zulu"),
        # POSIX TZ UTC+8 means local time is eight hours behind UTC.
        pytest.param("2024-06-01T12:00:00", "UTC+8", marks=_requires_tzset, id="naive"),
        pytest.param("2024-06-01T14:00:00+02:00", "UTC+8", marks=_requires_tzset, id="offset"),
    ],
)
async def test_commit_updates_watermark_ts_for_eventlog_objects_key(
    timestamp: str, host_tz: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = "eventlog_objects:LoginEvent"
    src = FakeSource([_entry(key, timestamp)])
    sink = FakeSink()
    state = FakeState()
    metrics = Metrics()
    pipe = Pipeline(sources=[src], sink=sink, state=state, batch=_batch_cfg(), metrics=metrics)

    try:
        with monkeypatch.context() as patch:
            if host_tz is not None:
                patch.setenv("TZ", host_tz)
                time.tzset()
            await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)
    finally:
        if host_tz is not None:
            time.tzset()

    assert state.committed == {key: timestamp}
    val = metrics.registry.get_sample_value(
        "sf2loki_watermark_timestamp_seconds",
        {"io.m7kni.exporter.collector.name": "eventlog_objects", "object": "LoginEvent"},
    )
    expected = datetime(2024, 6, 1, 12, 0, 0, tzinfo=UTC).timestamp()
    assert val is not None and abs(val - expected) < 1.0


@pytest.mark.parametrize(
    "checkpoint_value",
    [
        pytest.param(
            json.dumps({"ids": ["001xx000003DGbYAAW"], "last_ts": "2024-06-01T12:00:00.000Z"}),
            id="asc",
        ),
        pytest.param(
            json.dumps(
                {
                    "last_ts": "2024-06-01T12:00:00.000Z",
                    "ids": [],
                    "event_identifiers": ["ev-1", "ev-2"],
                }
            ),
            id="big-object",
        ),
    ],
)
async def test_commit_updates_watermark_ts_for_eventlog_objects_json_checkpoint(
    checkpoint_value: str,
) -> None:
    src = FakeSource([_entry("eventlog_objects:LoginEvent", checkpoint_value)])
    sink = FakeSink()
    state = FakeState()
    metrics = Metrics()
    pipe = Pipeline(sources=[src], sink=sink, state=state, batch=_batch_cfg(), metrics=metrics)

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    val = metrics.registry.get_sample_value(
        "sf2loki_watermark_timestamp_seconds",
        {"io.m7kni.exporter.collector.name": "eventlog_objects", "object": "LoginEvent"},
    )
    expected = datetime(2024, 6, 1, 12, 0, 0, tzinfo=UTC).timestamp()
    assert val == expected


@pytest.mark.parametrize(
    "checkpoint_value",
    [
        pytest.param("123", id="json-int"),
        pytest.param("[1, 2]", id="json-list"),
        pytest.param("null", id="json-null"),
        pytest.param('"2024-06-01T12:00:00Z"', id="json-string"),
        pytest.param("{}", id="missing-last-ts"),
        pytest.param('{"ids": ["001xx000003DGbYAAW"]}', id="ids-without-last-ts"),
        pytest.param('{"last_ts": null}', id="null-last-ts"),
        pytest.param('{"last_ts": 20240601}', id="non-string-last-ts"),
        pytest.param('{"last_ts": ""}', id="empty-last-ts"),
        pytest.param('{"last_ts": "not-a-timestamp"}', id="invalid-last-ts"),
        pytest.param("not-json-or-timestamp", id="unparseable"),
    ],
)
async def test_commit_eventlog_objects_watermark_falls_back_to_now_on_invalid_payload(
    checkpoint_value: str,
) -> None:
    src = FakeSource([_entry("eventlog_objects:LoginEvent", checkpoint_value)])
    sink = FakeSink()
    state = FakeState()
    metrics = Metrics()
    pipe = Pipeline(sources=[src], sink=sink, state=state, batch=_batch_cfg(), metrics=metrics)

    before = datetime.now(UTC).timestamp() - 1.0
    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)
    after = datetime.now(UTC).timestamp() + 1.0

    val = metrics.registry.get_sample_value(
        "sf2loki_watermark_timestamp_seconds",
        {"io.m7kni.exporter.collector.name": "eventlog_objects", "object": "LoginEvent"},
    )
    assert val is not None and before <= val <= after


async def test_flush_retry_loop_is_stop_aware(
    monkeypatch: pytest.MonkeyPatch, wait_until: WaitUntil
) -> None:
    """Stop fired mid-backoff aborts the retry loop promptly (no full backoff wait)."""
    monkeypatch.setattr(app_module, "_RETRY_BACKOFF_BASE", 5.0)
    src = FakeSource([_entry("k", "v")])
    sink = FakeSink(fail_times=10**6)  # always retryable-fails
    state = FakeState()
    pipe = _pipeline(src, sink, state)

    stop = asyncio.Event()
    task = asyncio.create_task(pipe.run(stop))
    await wait_until(lambda: sink.attempts >= 1)  # first push attempt failed, now in backoff
    stop.set()
    await asyncio.wait_for(task, timeout=0.5)  # would be ~5s without the fix

    # Batch was abandoned uncommitted (not dropped) — it will be retried after restart.
    assert state.committed == {}


async def test_commit_updates_watermark_ts_for_eventlogfile_key() -> None:
    import json

    val_json = json.dumps({"last_created": "2024-06-01T12:00:00.000Z", "ids": ["0AT1"]})
    src = FakeSource([_entry("eventlogfile:Login", val_json)])
    sink = FakeSink()
    state = FakeState()
    metrics = Metrics()
    pipe = Pipeline(sources=[src], sink=sink, state=state, batch=_batch_cfg(), metrics=metrics)

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    val = metrics.registry.get_sample_value(
        "sf2loki_watermark_timestamp_seconds",
        {"io.m7kni.exporter.collector.name": "eventlogfile", "object": "Login"},
    )
    expected = datetime(2024, 6, 1, 12, 0, 0, tzinfo=UTC).timestamp()
    assert val is not None and abs(val - expected) < 1.0


async def test_commit_eventlogfile_watermark_falls_back_on_bad_json() -> None:
    src = FakeSource([_entry("eventlogfile:Login", "not-json")])
    sink = FakeSink()
    state = FakeState()
    metrics = Metrics()
    pipe = Pipeline(sources=[src], sink=sink, state=state, batch=_batch_cfg(), metrics=metrics)

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    val = metrics.registry.get_sample_value(
        "sf2loki_watermark_timestamp_seconds",
        {"io.m7kni.exporter.collector.name": "eventlogfile", "object": "Login"},
    )
    assert val is not None and val > 0.0


# --- Consumer-task death must crash Pipeline.run (A5) -----------------------


class ExplodingState(FakeState):
    """Checkpoint store whose commit fails like a full/read-only volume."""

    async def commit(self, key: str, value: str) -> None:
        raise OSError("disk full")


async def test_consumer_death_crashes_run_instead_of_hanging() -> None:
    """A fatal consumer exception (e.g. checkpoint write OSError) must propagate
    out of Pipeline.run promptly — not leave producers blocked forever."""
    block = asyncio.Event()  # producer never finishes on its own
    src = FakeSource([_entry("k", "v")], block=block)
    sink = FakeSink()
    pipe = _pipeline(src, sink, ExplodingState(), max_entries=1)

    with pytest.raises(OSError, match="disk full"):
        await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)


# --- checkpoint_only entries (A6) --------------------------------------------


async def test_checkpoint_only_rides_batch_but_never_reaches_sink() -> None:
    """Real entry + keepalive for the same key in one flush: the sink sees only
    the real entry; the keepalive's (later) token is committed after the push."""
    src = FakeSource(
        [
            _entry("pubsub:/event/X", "v1", line="real event"),
            _keepalive("pubsub:/event/X", "v2"),
        ]
    )
    sink = FakeSink()
    state = FakeState()
    pipe = _pipeline(src, sink, state, max_entries=2)

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    (batch,) = sink.pushed
    assert [e.line for e in batch.entries] == ["real event"]
    assert all(not e.checkpoint_only for e in batch.entries)
    assert state.committed == {"pubsub:/event/X": "v2"}  # keepalive token won, post-push


async def test_only_keepalives_flush_skips_sink_and_commits_directly() -> None:
    src = FakeSource([_keepalive("pubsub:/event/X", "v9")])
    sink = FakeSink()
    state = FakeState()
    pipe = _pipeline(src, sink, state)

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    assert sink.attempts == 0  # sink never touched
    assert state.committed == {"pubsub:/event/X": "v9"}


async def test_keepalive_token_not_committed_when_push_abandoned(
    monkeypatch: pytest.MonkeyPatch, wait_until: WaitUntil
) -> None:
    """Commit-after-push invariant: a keepalive queued behind a real entry must
    not commit if that entry's push never succeeded."""
    monkeypatch.setattr(app_module, "_RETRY_BACKOFF_BASE", 5.0)
    src = FakeSource([_entry("k", "v1"), _keepalive("k", "v2")])
    sink = FakeSink(fail_times=10**6)
    state = FakeState()
    pipe = _pipeline(src, sink, state, max_entries=2)

    stop = asyncio.Event()
    task = asyncio.create_task(pipe.run(stop))
    await wait_until(lambda: sink.attempts >= 1)  # first push attempt failed, now in backoff
    stop.set()
    await asyncio.wait_for(task, timeout=0.5)

    assert state.committed == {}  # neither the real token nor the keepalive


@pytest.mark.parametrize("later_outcome", ["success", "permanent", "budget"])
async def test_shutdown_abandonment_blocks_later_batch_checkpoint(later_outcome: str) -> None:
    key = "pubsub:/event/X"
    healthy = "pubsub:/event/Y"
    stop = asyncio.Event()

    class ShutdownSink(FakeSink):
        async def push(self, batch: Batch) -> None:
            if self.attempts == 0:
                stop.set()
            elif later_outcome == "permanent":
                self._permanent = True
            await super().push(batch)

    source = FakeSource(
        [
            _entry(key, "v1"),
            _entry(key, "v2"),
            _entry(key, "v3", "over budget"),
            _entry(healthy, "v1"),
        ]
    )
    source.name = "pubsub"
    sink = ShutdownSink(fail_times=1)
    state = FakeState()
    await state.commit(key, "v0")
    metrics = Metrics()
    governor = (
        EgressGovernor(
            EgressConfig(daily_byte_budget=4, budget_action="drop"), state=state, metrics=metrics
        )
        if later_outcome == "budget"
        else None
    )
    pipe = Pipeline(
        sources=[source],
        sink=sink,
        state=state,
        batch=_batch_cfg(max_entries=2, flush_interval=timedelta(seconds=30)),
        metrics=metrics,
        governor=governor,
    )

    await asyncio.wait_for(pipe.run(stop), timeout=2)

    if later_outcome == "success":
        (batch,) = sink.pushed
        assert [entry.checkpoint for entry in batch.entries] == [
            CheckpointToken(key=key, value="v3"),
            CheckpointToken(key=healthy, value="v1"),
        ]
    else:
        assert sink.pushed == []
        assert (
            metrics.registry.get_sample_value(
                "sf2loki_loki_entries_dropped_total",
                {
                    "reason": later_outcome,
                    "io.m7kni.exporter.collector.name": "test",
                    "event_type": "Thing",
                },
            )
            == 2
        )
    assert sink.attempts == (1 if later_outcome == "budget" else 2)
    assert state.committed == {key: "v0", healthy: "v1"}
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_last_replay_commit_timestamp_seconds", {"topic": "/event/X"}
        )
        is None
    )
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_last_replay_commit_timestamp_seconds", {"topic": "/event/Y"}
        )
        is not None
    )


async def test_shutdown_abandonment_blocks_later_keepalive_checkpoint(
    monkeypatch: pytest.MonkeyPatch, wait_until: WaitUntil
) -> None:
    monkeypatch.setattr(app_module, "_RETRY_BACKOFF_BASE", 30.0)
    key = "pubsub:/event/X"
    marker_key = "pubsub:/event/Z"
    healthy = "pubsub:/event/Y"

    class BatchState(FakeState):
        def __init__(self) -> None:
            super().__init__()
            self.writes: list[dict[str, str]] = []

        async def commit_many(self, items: dict[str, str]) -> None:
            self.writes.append(dict(items))
            self.committed.update(items)

    source = FakeSource(
        [
            _entry(key, "v1"),
            _keepalive(marker_key, "v1"),
            _keepalive(key, "v9"),
            _keepalive(marker_key, "v9"),
            _keepalive(healthy, "v1"),
        ]
    )
    source.name = "pubsub"
    sink = FakeSink(fail_times=10**6)  # no recovery: the next batches never touch the sink
    state = BatchState()
    metrics = Metrics()
    pipe = Pipeline(
        sources=[source],
        sink=sink,
        state=state,
        batch=_batch_cfg(max_entries=2, flush_interval=timedelta(seconds=30)),
        metrics=metrics,
    )
    stop = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(pipe.run(stop))
        try:
            await wait_until(lambda: sink.attempts == 1)  # first push failed, retry is in backoff
        finally:
            stop.set()
            await asyncio.wait_for(task, timeout=2)

    assert sink.attempts == 1
    assert sink.pushed == []
    assert state.writes == [{healthy: "v1"}]  # no empty commit_many call for the fenced batch
    for topic in ("/event/X", "/event/Z"):
        assert (
            metrics.registry.get_sample_value(
                "sf2loki_last_replay_commit_timestamp_seconds", {"topic": topic}
            )
            is None
        )
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_pipeline_entries_abandoned_total", {"reason": "shutdown"}
        )
        == 1
    )  # count undelivered log entries, not checkpoint-only tokens
    assert any(
        event["log_level"] == "warning"
        and event.get("checkpoint_keys") == [key, marker_key]
        and event.get("entries") == 1
        for event in captured
    )


async def test_shutdown_abandonment_replays_on_next_run(tmp_path: Path) -> None:
    key = "pubsub:/event/X"
    stop = asyncio.Event()

    class ReplaySource:
        name = "pubsub"

        async def events(
            self, state: CheckpointStore, stop: asyncio.Event
        ) -> AsyncIterator[LogEntry]:
            committed = await state.load(key)
            for value in ("v1", "v2", "v3"):
                if committed is None or value > committed:
                    yield _entry(key, value)

    class ShutdownSink(FakeSink):
        async def push(self, batch: Batch) -> None:
            if self.attempts == 0:
                stop.set()
            await super().push(batch)

    sink = ShutdownSink(fail_times=1)
    store = FileCheckpointStore(tmp_path / "state.json")
    try:
        await store.commit(key, "v0")
        pipe = Pipeline(
            sources=[ReplaySource()],
            sink=sink,
            state=store,
            batch=_batch_cfg(max_entries=1),
            metrics=Metrics(),
        )
        await asyncio.wait_for(
            app_module._drain_with_grace(pipe.run(stop), stop, grace=1), timeout=2
        )
        assert [e.checkpoint.value for batch in sink.pushed for e in batch.entries] == ["v2", "v3"]

        # Match leadership loss/re-acquisition: discard cached state, then run
        # the same pipeline with a fresh stop event and the same resume store.
        pipe.reset_state()
        await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)
        assert [e.checkpoint.value for batch in sink.pushed for e in batch.entries] == [
            "v2",
            "v3",
            "v1",
            "v2",
            "v3",
        ]
        assert await store.load(key) == "v3"
    finally:
        store.close()


async def test_keepalive_skips_static_labels_and_ingest_metrics() -> None:
    keepalive = _keepalive("pubsub:/event/X", "v1")
    src = FakeSource([keepalive])
    sink = FakeSink()
    state = FakeState()
    metrics = Metrics()
    pipe = Pipeline(sources=[src], sink=sink, state=state, batch=_batch_cfg(), metrics=metrics)
    pipe.set_static_labels({"job": "sf2loki"})

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    assert keepalive.labels == {}  # static labels not merged
    ingested = metrics.registry.get_sample_value(
        "sf2loki_events_ingested_total",
        {"io.m7kni.exporter.collector.name": "test", "event_type": "unknown"},
    )
    assert ingested is None  # not counted as an ingested event


async def test_keepalive_commit_fires_commit_metric() -> None:
    src = FakeSource([_keepalive("pubsub:/event/LoginEventStream", "AAEC")])
    sink = FakeSink()
    state = FakeState()
    metrics = Metrics()
    pipe = Pipeline(sources=[src], sink=sink, state=state, batch=_batch_cfg(), metrics=metrics)

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    val = metrics.registry.get_sample_value(
        "sf2loki_last_replay_commit_timestamp_seconds",
        {"topic": "/event/LoginEventStream"},
    )
    assert val is not None and val > 0.0


# --- per-lane queues: bulk cannot starve streaming (issue #53) ---------------


def _lane_entry(source: str, key: str, value: str, line: str = "{}") -> LogEntry:
    """A real entry tagged with a ``source`` label so a lane-aware sink can tell
    which lane pushed it (streaming vs bulk)."""
    return LogEntry(
        timestamp=datetime.now(UTC),
        labels={"source": source, "event_type": "Thing"},
        line=line,
        structured_metadata={},
        checkpoint=CheckpointToken(key=key, value=value),
    )


async def test_saturated_bulk_lane_does_not_starve_streaming(wait_until: WaitUntil) -> None:
    """The core #53 guarantee: while a bulk push is fully blocked, the streaming
    lane keeps pushing to completion — bulk head-of-line-blocking is impossible.

    On the old single-queue/single-consumer pipeline the consumer pulls the
    first-enqueued bulk entry, blocks on its gated push, and NO streaming entry
    is ever pushed (the shared consumer is wedged). With per-source-class lanes
    the streaming consumer drains its own queue independently.
    """
    bulk_gate = asyncio.Event()

    class LaneAwareSink:
        def __init__(self) -> None:
            self.pushed: list[Batch] = []

        async def push(self, batch: Batch) -> None:
            # Block every bulk push until the test opens the gate; stream is free.
            if batch.entries[0].labels.get("source") == "eventlogfile":
                await bulk_gate.wait()
            self.pushed.append(batch)

        async def aclose(self) -> None:
            return None

    bulk_src = FakeSource(
        [_lane_entry("eventlogfile", "eventlogfile:Login", str(i)) for i in range(50)]
    )
    bulk_src.name = "eventlogfile"
    stream_src = FakeSource([_lane_entry("pubsub", "pubsub:/event/X", str(i)) for i in range(3)])
    stream_src.name = "pubsub"

    sink = LaneAwareSink()
    state = FakeState()
    # Bulk source listed first so its producer enqueues entry 0 before the
    # consumer runs — on the old code that deterministically wedges the shared
    # consumer on the gated bulk push.
    pipe = Pipeline(
        sources=[bulk_src, stream_src],
        sink=sink,
        state=state,
        batch=_batch_cfg(max_entries=1),
        metrics=Metrics(),
    )
    stop = asyncio.Event()
    task = asyncio.create_task(pipe.run(stop))
    try:
        # All 3 streaming entries reach the sink while every bulk push is blocked.
        await wait_until(
            lambda: (
                sum(1 for b in sink.pushed for e in b.entries if e.labels.get("source") == "pubsub")
                == 3
            )
        )
        # ...and not a single bulk entry got through (the bulk lane is fully gated).
        assert not any(
            e.labels.get("source") == "eventlogfile" for b in sink.pushed for e in b.entries
        )
        # Release the gate: bulk drains and the whole run completes cleanly.
        bulk_gate.set()
        await asyncio.wait_for(task, timeout=5)
    finally:
        bulk_gate.set()
        stop.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    assert state.committed == {"eventlogfile:Login": "49", "pubsub:/event/X": "2"}


async def test_two_lanes_both_commit_through_real_file_store(tmp_path: object) -> None:
    """Concurrent commits from two lane consumers both persist (issue #53).

    Guards the design's "no shared pipeline lock needed" conclusion: the real
    FileCheckpointStore serialises commit_many under its own asyncio.Lock, so
    two lanes committing disjoint keys never lose an update or self-conflict.
    """
    from pathlib import Path

    from sf2loki.state.file_store import FileCheckpointStore

    assert isinstance(tmp_path, Path)
    store = FileCheckpointStore(tmp_path / "state.json")
    bulk_src = FakeSource(
        [_lane_entry("eventlogfile", "eventlogfile:Login", str(i)) for i in range(20)]
    )
    bulk_src.name = "eventlogfile"
    stream_src = FakeSource([_lane_entry("pubsub", "pubsub:/event/X", str(i)) for i in range(20)])
    stream_src.name = "pubsub"
    pipe = Pipeline(
        sources=[bulk_src, stream_src],
        sink=FakeSink(),
        state=store,
        batch=_batch_cfg(max_entries=1),
        metrics=Metrics(),
    )

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=5)

    assert await store.load("eventlogfile:Login") == "19"
    assert await store.load("pubsub:/event/X") == "19"


# --- queue_depth updated by the producer (A8) --------------------------------


async def test_producer_updates_queue_depth_gauge() -> None:
    """The gauge must reflect queue growth even while the consumer is stuck."""
    metrics = Metrics()
    pipe = Pipeline(
        sources=[], sink=FakeSink(), state=FakeState(), batch=_batch_cfg(), metrics=metrics
    )
    lane = pipe._new_lane()
    src = FakeSource([_entry("k", "1"), _entry("k", "2"), _entry("k", "3")])

    await pipe._produce(src, lane, asyncio.Event())

    # No consumer ran: the gauge was set by the producer after each put.
    assert metrics.registry.get_sample_value("sf2loki_queue_depth") == 3.0


# --- byte-aware queue bounding (issue #16) ---------------------------------


def test_queue_maxsize_defaults_from_batch_config() -> None:
    pipe = Pipeline(
        sources=[],
        sink=FakeSink(),
        state=FakeState(),
        batch=_batch_cfg(queue_maxsize=123),
        metrics=Metrics(),
    )
    assert pipe._queue_maxsize == 123


def test_explicit_queue_maxsize_overrides_batch_config() -> None:
    pipe = Pipeline(
        sources=[],
        sink=FakeSink(),
        state=FakeState(),
        batch=_batch_cfg(queue_maxsize=123),
        metrics=Metrics(),
        queue_maxsize=7,
    )
    assert pipe._queue_maxsize == 7


async def test_producer_blocks_on_byte_budget_and_resumes_as_consumer_drains(
    wait_until: WaitUntil,
) -> None:
    # cost per entry = 100-byte line + 64 overhead = 164; budget 150 admits one
    # entry at a time (admitted while under budget, blocked once at/over it).
    line = "x" * 100
    entries = [_entry("k", str(i), line=line) for i in range(3)]
    pipe = Pipeline(
        sources=[],
        sink=FakeSink(),
        state=FakeState(),
        batch=_batch_cfg(queue_max_bytes=150),
        metrics=Metrics(),
    )
    lane = pipe._new_lane()
    task = asyncio.create_task(pipe._produce(FakeSource(entries), lane, asyncio.Event()))

    await wait_until(lambda: lane.queue.qsize() == 1)  # entry 0 admitted, entry 1 blocked on bytes
    assert not task.done()

    # Drain one item the way the consumer does; the producer resumes.
    item = await lane.queue.get()
    await pipe._release(lane, item)
    await wait_until(lambda: lane.queue.qsize() == 1)  # entry 1 admitted, entry 2 blocked

    item = await lane.queue.get()
    await pipe._release(lane, item)
    item = await asyncio.wait_for(lane.queue.get(), timeout=1)
    await pipe._release(lane, item)
    sentinel = await asyncio.wait_for(lane.queue.get(), timeout=1)
    assert not isinstance(sentinel, LogEntry)
    await asyncio.wait_for(task, timeout=1)


async def test_single_oversized_entry_still_admitted() -> None:
    # An entry whose cost alone exceeds the whole budget must still flow
    # end-to-end (never deadlock the pipeline).
    src = FakeSource([_entry("k", "v", line="y" * 10_000)])
    sink = FakeSink()
    state = FakeState()
    pipe = Pipeline(
        sources=[src],
        sink=sink,
        state=state,
        batch=_batch_cfg(queue_max_bytes=100),
        metrics=Metrics(),
    )

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    assert sum(len(b.entries) for b in sink.pushed) == 1
    assert state.committed == {"k": "v"}


async def test_count_bound_still_enforced_when_byte_accounting_disabled(
    wait_until: WaitUntil,
) -> None:
    entries = [_entry("k", str(i)) for i in range(105)]
    pipe = Pipeline(
        sources=[],
        sink=FakeSink(),
        state=FakeState(),
        batch=_batch_cfg(queue_maxsize=100, queue_max_bytes=0),
        metrics=Metrics(),
    )
    lane = pipe._new_lane()  # queue maxsize == pipe._queue_maxsize (100)
    task = asyncio.create_task(pipe._produce(FakeSource(entries), lane, asyncio.Event()))

    await wait_until(lambda: lane.queue.qsize() == 100)  # count bound reached
    assert not task.done()

    while not task.done():
        await asyncio.wait_for(lane.queue.get(), timeout=1)
        await asyncio.sleep(0)
    await asyncio.wait_for(task, timeout=1)


async def test_checkpoint_only_entries_cost_no_bytes() -> None:
    # Keepalives (and the sentinel) must never block on the byte budget.
    keepalives = [_keepalive("k", str(i)) for i in range(5)]
    pipe = Pipeline(
        sources=[],
        sink=FakeSink(),
        state=FakeState(),
        batch=_batch_cfg(queue_max_bytes=1),
        metrics=Metrics(),
    )
    lane = pipe._new_lane()

    await asyncio.wait_for(pipe._produce(FakeSource(keepalives), lane, asyncio.Event()), timeout=1)

    assert lane.queue.qsize() == 6  # 5 keepalives + sentinel, none blocked


async def test_clean_shutdown_with_byte_blocked_producer(
    monkeypatch: pytest.MonkeyPatch, wait_until: WaitUntil
) -> None:
    """stop must unblock a producer stuck on the byte budget (via consumer drain)."""
    monkeypatch.setattr(app_module, "_RETRY_BACKOFF_BASE", 0.01)
    line = "x" * 200
    src = FakeSource([_entry("k", str(i), line=line) for i in range(10)])
    sink = FakeSink(fail_times=10**6)  # sink down: consumer stuck retrying
    pipe = Pipeline(
        sources=[src],
        sink=sink,
        state=FakeState(),
        batch=_batch_cfg(max_entries=1, queue_max_bytes=100),
        metrics=Metrics(),
    )

    stop = asyncio.Event()
    task = asyncio.create_task(pipe.run(stop))
    await wait_until(lambda: sink.attempts >= 1)  # producer now blocked on bytes, consumer in retry
    assert not task.done()
    stop.set()
    await asyncio.wait_for(task, timeout=2)


# --- sink failing-since + last push success metric (issue #17) ---------------


async def test_flush_success_sets_last_push_metric_and_clears_failing_since(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(app_module, "_RETRY_BACKOFF_BASE", 0.0)
    sink = FakeSink(fail_times=2)
    metrics = Metrics()
    pipe = Pipeline(sources=[], sink=sink, state=FakeState(), batch=_batch_cfg(), metrics=metrics)

    lane = pipe._new_lane()
    await asyncio.wait_for(pipe._flush(lane, [_entry("k", "v")], asyncio.Event()), timeout=2)

    assert pipe.sink_failing_since is None  # cleared on the eventual success
    val = metrics.registry.get_sample_value("sf2loki_last_push_success_timestamp_seconds")
    assert val is not None and val > 0.0


async def test_failing_since_set_while_sink_retries(
    monkeypatch: pytest.MonkeyPatch, wait_until: WaitUntil
) -> None:
    monkeypatch.setattr(app_module, "_RETRY_BACKOFF_BASE", 5.0)
    src = FakeSource([_entry("k", "v")])
    sink = FakeSink(fail_times=10**6)
    pipe = _pipeline(src, sink, FakeState())
    assert pipe.sink_failing_since is None

    stop = asyncio.Event()
    task = asyncio.create_task(pipe.run(stop))
    await wait_until(lambda: pipe.sink_failing_since is not None)
    assert pipe.sink_failing_since is not None
    stop.set()
    await asyncio.wait_for(task, timeout=1)


async def test_permanent_drop_clears_failing_since(monkeypatch: pytest.MonkeyPatch) -> None:
    """A permanent drop advances the pipeline — it is not a stuck sink."""
    monkeypatch.setattr(app_module, "_RETRY_BACKOFF_BASE", 0.0)

    class RetryThenPermanent:
        def __init__(self) -> None:
            self.attempts = 0

        async def push(self, batch: Batch) -> None:
            self.attempts += 1
            if self.attempts <= 2:
                raise RetryableSinkError("transient")
            raise PermanentSinkError("nope")

        async def aclose(self) -> None:
            return None

    src = FakeSource([_entry("k", "v")])
    pipe = _pipeline(src, RetryThenPermanent(), FakeState())  # type: ignore[arg-type]

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    assert pipe.sink_failing_since is None


async def test_commit_watermark_falls_back_to_now_on_unparseable_value() -> None:
    """A checkpoint value that isn't a parseable timestamp doesn't crash the pipeline."""
    src = FakeSource([_entry("eventlog_objects:LoginEvent", "not-a-timestamp")])
    sink = FakeSink()
    state = FakeState()
    metrics = Metrics()
    pipe = Pipeline(sources=[src], sink=sink, state=state, batch=_batch_cfg(), metrics=metrics)

    await asyncio.wait_for(pipe.run(asyncio.Event()), timeout=2)

    val = metrics.registry.get_sample_value(
        "sf2loki_watermark_timestamp_seconds",
        {"io.m7kni.exporter.collector.name": "eventlog_objects", "object": "LoginEvent"},
    )
    assert val is not None and val > 0.0  # best-effort "now" fallback, not a crash
