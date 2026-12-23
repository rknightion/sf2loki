"""Tests for PubSubSource — async generator source consuming Salesforce Pub/Sub API."""

from __future__ import annotations

import asyncio
import base64
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import aclosing
from datetime import UTC, datetime, timedelta
from typing import Any

import grpc
import grpc.aio
import httpx
import pytest
import structlog.testing

from sf2loki.app import Pipeline, _drain_with_grace
from sf2loki.auth.jwt_auth import AccessToken
from sf2loki.config import (
    EventLogObjectConfig,
    EventLogObjectsConfig,
    LokiBatchConfig,
    PubSubConfig,
    SalesforceConfig,
)
from sf2loki.model import Batch, CheckpointToken, LogEntry
from sf2loki.obs.metrics import Metrics
from sf2loki.salesforce._generated import pubsub_api_pb2 as pb
from sf2loki.salesforce._generated import pubsub_api_pb2_grpc as pb_grpc
from sf2loki.salesforce.avro_codec import SchemaFetchError
from sf2loki.salesforce.metadata_client import MetadataClient
from sf2loki.salesforce.pubsub_client import DecodedEvent, KeepaliveEvent, PubSubClient, preset_for
from sf2loki.sources import pubsub_source
from sf2loki.sources.overlap import category_of_stored_object
from sf2loki.sources.pubsub_source import PubSubSource, _Bridge, _jitter

# The `wait_until` fixture (tests/conftest.py): bounded poll-for-condition,
# used below in place of a fixed `asyncio.sleep(N)` wherever the sleep was
# really "wait for the other task to reach some state" rather than an
# assertion about a real elapsed duration.
WaitUntil = Callable[..., Awaitable[None]]

# ---------------------------------------------------------------------------
# Helpers / fakes
# ---------------------------------------------------------------------------

EPOCH_MS = int(datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC).timestamp() * 1000)
REPLAY_ID_1 = b"\x00\x01"
REPLAY_ID_2 = b"\x00\x02"
STORED_REPLAY_ID = b"\x09\x09"
TOPIC = "/event/LoginEventStream"


def make_event(
    topic: str = TOPIC,
    replay_id: bytes = REPLAY_ID_1,
    user_id: str = "005000000000001",
) -> DecodedEvent:
    return DecodedEvent(
        topic=topic,
        replay_id=replay_id,
        schema_id="schema1",
        payload={"EventDate": EPOCH_MS, "UserId": user_id},
    )


class FakeCheckpointStore:
    """In-memory CheckpointStore for tests."""

    def __init__(self, initial: dict[str, str] | None = None) -> None:
        self._data: dict[str, str] = dict(initial or {})

    async def load(self, key: str) -> str | None:
        return self._data.get(key)

    async def commit(self, key: str, value: str) -> None:
        self._data[key] = value


class FakePubSubClient:
    """Fake PubSubClient.

    - Yields a fixed sequence of DecodedEvents on the FIRST subscribe call.
    - On subsequent calls, raises ``StopAsyncIteration`` immediately (empty stream)
      so that reconnect loops inside _run_topic remain live (they'll back off and
      retry) but tests can terminate by setting the stop event.
    - Records call arguments so tests can assert on replay_preset / replay_id.

    The ``stop`` event is set automatically once the first batch of events has been
    yielded, allowing drain loops in tests to terminate promptly without hanging.
    """

    def __init__(
        self,
        events_by_topic: dict[str, list[DecodedEvent]],
        *,
        stop_after_first: asyncio.Event | None = None,
    ) -> None:
        self._events = events_by_topic
        self._call_counts: dict[str, int] = {}
        self._stop_after_first = stop_after_first
        self.calls: list[dict[str, object]] = []

    async def subscribe(
        self,
        topic: str,
        *,
        replay_preset: int,
        replay_id: bytes = b"",
        num_requested: int | None = None,
    ) -> AsyncIterator[DecodedEvent]:
        n = self._call_counts.get(topic, 0)
        self._call_counts[topic] = n + 1
        self.calls.append({"topic": topic, "replay_preset": replay_preset, "replay_id": replay_id})
        if n == 0:
            for ev in self._events.get(topic, []):
                yield ev
            # After exhausting first batch, signal stop so the reconnect loop
            # terminates promptly.
            if self._stop_after_first is not None:
                self._stop_after_first.set()
        # Subsequent calls: empty stream (immediate close) so reconnect backoff
        # triggers; the stop event will interrupt the backoff sleep.

    async def aclose(self) -> None:
        pass


def _rpc_error(code: grpc.StatusCode) -> grpc.aio.AioRpcError:
    """Build a real AioRpcError with the given status code (as raised client-side)."""
    return grpc.aio.AioRpcError(code, grpc.aio.Metadata(), grpc.aio.Metadata(), "rejected", "")


class ScriptedClient:
    """Fake client whose subscribe() follows a per-call script.

    Each script entry is either an Exception (raised after the call is
    recorded) or a list of items; list items are yielded in order, except that
    an Exception inside the list is raised at that point (mid-stream failure).
    After the script is exhausted every stream is empty (immediate clean close).
    ``on_call`` maps a 0-based call index to an asyncio.Event set when that
    call starts, letting tests deterministically wait for a given attempt.
    """

    def __init__(
        self,
        scripts: list[Exception | list[DecodedEvent | KeepaliveEvent | Exception]],
        *,
        on_call: dict[int, asyncio.Event] | None = None,
    ) -> None:
        self.scripts = scripts
        self.calls: list[dict[str, object]] = []
        self._on_call = on_call or {}

    async def subscribe(
        self,
        topic: str,
        *,
        replay_preset: int,
        replay_id: bytes = b"",
        num_requested: int | None = None,
    ) -> AsyncIterator[DecodedEvent | KeepaliveEvent]:
        idx = len(self.calls)
        self.calls.append({"topic": topic, "replay_preset": replay_preset, "replay_id": replay_id})
        signal = self._on_call.get(idx)
        if signal is not None:
            signal.set()
        if idx < len(self.scripts):
            script = self.scripts[idx]
            if isinstance(script, Exception):
                raise script
            for item in script:
                if isinstance(item, Exception):
                    raise item
                yield item
        # Script exhausted: empty stream (immediate clean close).

    async def aclose(self) -> None:
        pass


def make_cfg(
    topics: list[str] | None = None,
    include: list[str] | None = None,
    exclude: list[str] | None = None,
    replay_preset: str = "LATEST",
    expired_replay_fallback: dict[str, str] | None = None,
) -> PubSubConfig:
    kwargs: dict[str, object] = {
        "replay_preset": replay_preset,
        "topics": topics or [TOPIC],
    }
    if include is not None:
        kwargs["include"] = include
    if exclude is not None:
        kwargs["exclude"] = exclude
    if expired_replay_fallback is not None:
        kwargs["expired_replay_fallback"] = expired_replay_fallback
    return PubSubConfig(**kwargs)


def make_source(
    cfg: PubSubConfig | None = None,
    client: FakePubSubClient | None = None,
    sm_fields: list[str] | None = None,
    stop: asyncio.Event | None = None,
    metrics: Metrics | None = None,
) -> PubSubSource:
    if cfg is None:
        cfg = make_cfg()
    if client is None:
        client = FakePubSubClient({TOPIC: [make_event()]}, stop_after_first=stop)
    return PubSubSource(
        cfg, client, sm_fields=sm_fields or [], reconnect_backoff=0.01, metrics=metrics
    )


async def collect_n(
    src: PubSubSource,
    state: FakeCheckpointStore,
    stop: asyncio.Event,
    n: int,
    max_wait: float = 5.0,
) -> list:
    """Consume up to n entries from src.events(), setting stop once n entries are seen.

    Uses wait_for to guard against hangs in tests.
    """
    entries: list = []

    async def _consume() -> None:
        async for entry in src.events(state, stop):
            entries.append(entry)
            if len(entries) >= n:
                stop.set()

    await asyncio.wait_for(_consume(), timeout=max_wait)
    return entries


# ---------------------------------------------------------------------------
# resolve_topics tests
# ---------------------------------------------------------------------------


def test_resolve_topics_no_filters() -> None:
    """All topics pass when include is ['*'] and exclude is empty."""
    cfg = make_cfg(topics=[TOPIC, "/event/Other"])
    src = make_source(cfg=cfg)
    assert src.resolve_topics() == [TOPIC, "/event/Other"]


def test_resolve_topics_include_glob() -> None:
    """Only topics matching include glob are kept."""
    cfg = make_cfg(
        topics=["/event/LoginEventStream", "/event/LogoutEventStream", "/other/Foo"],
        include=["/event/*"],
    )
    src = make_source(cfg=cfg)
    assert src.resolve_topics() == ["/event/LoginEventStream", "/event/LogoutEventStream"]


def test_resolve_topics_exclude_glob() -> None:
    """Topics matching exclude glob are dropped even if they match include."""
    cfg = make_cfg(
        topics=["/event/LoginEventStream", "/event/AnomalyEventStream"],
        include=["/event/*"],
        exclude=["*Anomaly*"],
    )
    src = make_source(cfg=cfg)
    assert src.resolve_topics() == ["/event/LoginEventStream"]


def test_resolve_topics_dedupes() -> None:
    """Duplicate topics are removed, first occurrence wins."""
    cfg = make_cfg(topics=[TOPIC, TOPIC, "/event/Other"])
    src = make_source(cfg=cfg)
    assert src.resolve_topics() == [TOPIC, "/event/Other"]


def test_resolve_topics_globs_match_custom_and_cdc_channels() -> None:
    """Include/exclude globs work against custom platform event (`__e`), CDC
    (`ChangeEvent`) and custom-channel (`__chn`) topic names, not just RTEM."""
    cfg = make_cfg(
        topics=[
            "/event/Order_Shipped__e",
            "/event/My_Event__e",
            "/data/AccountChangeEvent",
            "/data/MyChannel__chn",
        ],
        include=["/event/*__e", "/data/*ChangeEvent"],
        exclude=["*My_Event*"],
    )
    src = make_source(cfg=cfg)
    # `/event/*__e` keeps the custom events, `/data/*ChangeEvent` keeps the CDC
    # topic; the custom channel matches no include; My_Event is excluded.
    assert src.resolve_topics() == ["/event/Order_Shipped__e", "/data/AccountChangeEvent"]


def test_resolve_topics_empty_when_all_excluded() -> None:
    """Empty list returned when all topics are excluded."""
    cfg = make_cfg(
        topics=["/event/LoginEventStream"],
        include=["*"],
        exclude=["*"],
    )
    src = make_source(cfg=cfg)
    assert src.resolve_topics() == []


# ---------------------------------------------------------------------------
# events() basic yield tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_events_yields_log_entry_with_correct_labels() -> None:
    """events() yields a LogEntry with source=pubsub, event_type=LoginEventStream labels."""
    stop = asyncio.Event()
    ev = make_event(replay_id=REPLAY_ID_1)
    client = FakePubSubClient({TOPIC: [ev]}, stop_after_first=stop)
    src = make_source(cfg=make_cfg(topics=[TOPIC]), client=client)
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=1)

    assert len(entries) >= 1
    entry = entries[0]
    assert entry.labels == {"source": "pubsub", "event_type": "LoginEventStream"}


@pytest.mark.asyncio
async def test_events_yields_correct_line() -> None:
    """The log line is canonical (sorted-key) JSON of the full payload."""
    stop = asyncio.Event()
    ev = make_event(replay_id=REPLAY_ID_1)
    client = FakePubSubClient({TOPIC: [ev]}, stop_after_first=stop)
    src = make_source(cfg=make_cfg(topics=[TOPIC]), client=client)
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=1)

    assert len(entries) >= 1
    parsed = json.loads(entries[0].line)
    assert parsed == ev.payload


@pytest.mark.asyncio
async def test_events_yields_correct_checkpoint() -> None:
    """Checkpoint key and value are set correctly from topic and replay_id."""
    stop = asyncio.Event()
    ev = make_event(replay_id=REPLAY_ID_1)
    client = FakePubSubClient({TOPIC: [ev]}, stop_after_first=stop)
    src = make_source(cfg=make_cfg(topics=[TOPIC]), client=client)
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=1)

    assert len(entries) >= 1
    cp = entries[0].checkpoint
    assert cp.key == f"pubsub:{TOPIC}"
    assert cp.value == base64.b64encode(REPLAY_ID_1).decode("ascii")


@pytest.mark.asyncio
async def test_events_yields_correct_timestamp() -> None:
    """Timestamp is extracted from EventDate epoch-millis."""
    stop = asyncio.Event()
    ev = make_event(replay_id=REPLAY_ID_1)
    client = FakePubSubClient({TOPIC: [ev]}, stop_after_first=stop)
    src = make_source(cfg=make_cfg(topics=[TOPIC]), client=client)
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=1)

    expected_ts = datetime.fromtimestamp(EPOCH_MS / 1000, tz=UTC)
    assert entries[0].timestamp == expected_ts


@pytest.mark.asyncio
async def test_cdc_event_timestamp_from_commit_timestamp() -> None:
    """A CDC change event (no EventDate/CreatedDate) uses ChangeEventHeader.commitTimestamp.

    This keeps a replayed CDC duplicate byte-identical (stable timestamp) so Loki's
    native dedup collapses it; otherwise it would fall back to ingest time (now()).
    """
    stop = asyncio.Event()
    cdc = DecodedEvent(
        topic="/data/AccountChangeEvent",
        replay_id=REPLAY_ID_1,
        schema_id="cdc1",
        payload={
            "Name": "Acme",
            "ChangeEventHeader": {
                "entityName": "Account",
                "changeType": "CREATE",
                "commitTimestamp": EPOCH_MS,
            },
        },
    )
    client = FakePubSubClient({"/data/AccountChangeEvent": [cdc]}, stop_after_first=stop)
    src = make_source(cfg=make_cfg(topics=["/data/AccountChangeEvent"]), client=client)
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=1)

    assert entries[0].timestamp == datetime.fromtimestamp(EPOCH_MS / 1000, tz=UTC)


@pytest.mark.asyncio
async def test_eventdate_takes_precedence_over_commit_timestamp() -> None:
    """When both EventDate and a CDC header exist, EventDate wins (top-level event time)."""
    stop = asyncio.Event()
    other_ms = EPOCH_MS + 60_000
    ev = DecodedEvent(
        topic=TOPIC,
        replay_id=REPLAY_ID_1,
        schema_id="s",
        payload={
            "EventDate": EPOCH_MS,
            "ChangeEventHeader": {"commitTimestamp": other_ms},
        },
    )
    client = FakePubSubClient({TOPIC: [ev]}, stop_after_first=stop)
    src = make_source(cfg=make_cfg(topics=[TOPIC]), client=client)
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=1)

    assert entries[0].timestamp == datetime.fromtimestamp(EPOCH_MS / 1000, tz=UTC)


# ---------------------------------------------------------------------------
# Structured metadata tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_structured_metadata_promotion() -> None:
    """sm_fields causes UserId to land in structured_metadata, not a label."""
    stop = asyncio.Event()
    ev = make_event(user_id="005xxx")
    client = FakePubSubClient({TOPIC: [ev]}, stop_after_first=stop)
    src = make_source(cfg=make_cfg(topics=[TOPIC]), client=client, sm_fields=["UserId"])
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=1)

    assert len(entries) >= 1
    entry = entries[0]
    assert entry.structured_metadata.get("UserId") == "005xxx"
    assert "UserId" not in entry.labels


# ---------------------------------------------------------------------------
# Replay / resume tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_replay_resume_uses_stored_checkpoint() -> None:
    """When state has a stored replay_id, subscribe is called with CUSTOM preset + that id."""
    stored_b64 = base64.b64encode(STORED_REPLAY_ID).decode("ascii")
    state = FakeCheckpointStore({f"pubsub:{TOPIC}": stored_b64})
    stop = asyncio.Event()
    client = FakePubSubClient({TOPIC: [make_event()]}, stop_after_first=stop)
    src = make_source(cfg=make_cfg(topics=[TOPIC]), client=client)

    await collect_n(src, state, stop, n=1)

    assert len(client.calls) >= 1
    call = client.calls[0]
    assert call["replay_preset"] == preset_for("CUSTOM")
    assert call["replay_id"] == STORED_REPLAY_ID


@pytest.mark.asyncio
async def test_replay_fallback_when_custom_preset_no_stored_id() -> None:
    """When replay_preset=CUSTOM but no stored id, falls back to LATEST."""
    cfg = make_cfg(topics=[TOPIC], replay_preset="CUSTOM")
    state = FakeCheckpointStore()  # empty - no stored id
    stop = asyncio.Event()
    client = FakePubSubClient({TOPIC: [make_event()]}, stop_after_first=stop)
    metrics = Metrics()
    src = make_source(cfg=cfg, client=client, metrics=metrics)

    await collect_n(src, state, stop, n=1)

    assert len(client.calls) >= 1
    call = client.calls[0]
    assert call["replay_preset"] == preset_for("LATEST")
    assert call["replay_id"] == b""
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_checkpoint_load_errors_total", {"io.m7kni.exporter.collector.name": "pubsub"}
        )
        is None
    )


@pytest.mark.asyncio
async def test_replay_earliest_preset_no_stored_id() -> None:
    """When replay_preset=EARLIEST and no stored id, uses EARLIEST."""
    cfg = make_cfg(topics=[TOPIC], replay_preset="EARLIEST")
    state = FakeCheckpointStore()
    stop = asyncio.Event()
    client = FakePubSubClient({TOPIC: [make_event()]}, stop_after_first=stop)
    src = make_source(cfg=cfg, client=client)

    await collect_n(src, state, stop, n=1)

    assert len(client.calls) >= 1
    call = client.calls[0]
    assert call["replay_preset"] == preset_for("EARLIEST")


# ---------------------------------------------------------------------------
# Termination / backpressure tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_events_terminates_after_finite_stream() -> None:
    """A finite fake stream: stop set after all expected events are yielded."""
    events = [make_event(replay_id=bytes([i])) for i in range(5)]
    stop = asyncio.Event()
    client = FakePubSubClient({TOPIC: events}, stop_after_first=stop)
    src = make_source(cfg=make_cfg(topics=[TOPIC]), client=client)
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=5)
    assert len(entries) == 5


@pytest.mark.asyncio
async def test_events_terminates_multiple_topics() -> None:
    """Events from multiple topics all yield and then terminate cleanly."""
    topic2 = "/event/LogoutEventStream"
    stop = asyncio.Event()

    events1 = [make_event(topic=TOPIC, replay_id=b"\x01")]
    events2 = [make_event(topic=topic2, replay_id=b"\x02")]
    # Do NOT use stop_after_first here — both topics need to yield before stop is set.
    client = FakePubSubClient({TOPIC: events1, topic2: events2})
    cfg = make_cfg(topics=[TOPIC, topic2])
    src = PubSubSource(cfg, client, sm_fields=[], reconnect_backoff=0.01)
    state = FakeCheckpointStore()

    # Collect exactly 2 entries (one per topic) then signal stop.
    entries = await collect_n(src, state, stop, n=2)
    assert len(entries) == 2


@pytest.mark.asyncio
async def test_events_no_topics_terminates_immediately() -> None:
    """When resolve_topics returns [], events() terminates without yielding."""
    cfg = make_cfg(topics=[], include=["*"])
    stop = asyncio.Event()
    client = FakePubSubClient({}, stop_after_first=stop)
    src = make_source(cfg=cfg, client=client)
    state = FakeCheckpointStore()

    entries: list = []

    async def consume() -> None:
        async for entry in src.events(state, stop):
            entries.append(entry)

    await asyncio.wait_for(consume(), timeout=5.0)
    assert entries == []


@pytest.mark.asyncio
async def test_stop_event_causes_prompt_return() -> None:
    """Setting stop while events() is active causes it to return promptly."""

    async def infinite_subscribe(
        topic: str,
        *,
        replay_preset: int,
        replay_id: bytes = b"",
        num_requested: int | None = None,
    ) -> AsyncIterator[DecodedEvent]:
        i = 0
        while True:
            yield make_event(replay_id=bytes([i % 256]))
            i += 1
            await asyncio.sleep(0)  # yield control

    class InfiniteClient:
        subscribe = staticmethod(infinite_subscribe)

        async def aclose(self) -> None:
            pass

    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        InfiniteClient(),  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
    )
    state = FakeCheckpointStore()
    stop = asyncio.Event()

    count = 0

    async def consume() -> None:
        nonlocal count
        async for _ in src.events(state, stop):
            count += 1
            if count >= 3:
                stop.set()

    await asyncio.wait_for(consume(), timeout=5.0)
    assert count >= 3


@pytest.mark.asyncio
async def test_quiet_topics_drain_and_commit_without_waiting_for_keepalive() -> None:
    topics = [TOPIC, "/event/QuietA", "/event/QuietB", "/event/QuietC"]
    stop = asyncio.Event()
    receiving = {topic: asyncio.Event() for topic in topics}
    closed: set[str] = set()
    silent = asyncio.Event()  # Never set, including after stop.
    state = FakeCheckpointStore()
    key = f"pubsub:{TOPIC}"
    pushed: list[bytes] = []

    class SilentClient:
        async def subscribe(
            self, topic: str, **_options: object
        ) -> AsyncIterator[DecodedEvent | KeepaliveEvent]:
            try:
                if topic == TOPIC:
                    yield make_event(replay_id=REPLAY_ID_1)
                    yield make_event(replay_id=REPLAY_ID_2)
                    yield KeepaliveEvent(topic=topic, latest_replay_id=b"later")
                receiving[topic].set()
                await silent.wait()
            finally:
                closed.add(topic)

    class RecordingSink:
        async def push(self, batch: Batch) -> None:
            assert stop.is_set(), "the batch should flush on shutdown"
            assert await state.load(key) is None, "checkpoint advanced before push"
            pushed.extend(base64.b64decode(entry.checkpoint.value) for entry in batch.entries)

        async def aclose(self) -> None:
            pass

    metrics = Metrics()
    source = PubSubSource(make_cfg(topics=topics), SilentClient(), sm_fields=[], metrics=metrics)
    pipeline = Pipeline(
        sources=[source],
        sink=RecordingSink(),
        state=state,
        batch=LokiBatchConfig(max_entries=100, flush_interval=timedelta(hours=1)),
        metrics=metrics,
    )

    with structlog.testing.capture_logs() as logs:
        async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
            run = tasks.create_task(pipeline.run(stop))
            tasks.create_task(_drain_with_grace(run, stop, grace=1.0))
            for ready in receiving.values():
                await ready.wait()
            stop.set()

    assert not any("did not drain" in log["event"] for log in logs), logs
    assert not run.cancelled(), "the pipeline must finish without force-cancellation"
    assert closed == set(topics)
    assert pushed == [REPLAY_ID_1, REPLAY_ID_2]
    assert await state.load(key) == base64.b64encode(b"later").decode("ascii")


@pytest.mark.asyncio
@pytest.mark.parametrize("bridge_max_bytes", [0, 1], ids=["count-bound", "byte-bound"])
@pytest.mark.parametrize("graceful", [True, False], ids=["stop-and-drain", "close"])
async def test_stop_or_close_with_full_bridge(
    bridge_max_bytes: int, graceful: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    bridges: list[_Bridge] = []

    def track_bridge(maxsize: int, max_bytes: int) -> _Bridge:
        bridge = _Bridge(maxsize, max_bytes)
        bridges.append(bridge)
        return bridge

    monkeypatch.setattr(pubsub_source, "_Bridge", track_bridge)
    stop = asyncio.Event()
    full = asyncio.Event()
    receive_tail = asyncio.Event()
    tail_ready = asyncio.Event()
    closed = asyncio.Event()
    unexpected_read = asyncio.Event()

    class BufferedClient:
        async def subscribe(self, topic: str, **_options: object) -> AsyncIterator[DecodedEvent]:
            try:
                yield make_event(topic, b"first")
                yield make_event(topic, b"second")
                # The second entry has crossed the producer side of the bridge.
                # The test still holds the consumer at its first yield.
                full.set()
                await receive_tail.wait()
                # Make the pending receive and stop ready in the same turn.
                stop.set()
                tail_ready.set()
                yield make_event(topic, b"third")
                unexpected_read.set()
                await asyncio.Event().wait()
            finally:
                closed.set()

    src = PubSubSource(
        make_cfg(),
        BufferedClient(),
        sm_fields=[],
        queue_maxsize=1,
        bridge_max_bytes=bridge_max_bytes,
    )
    other_tasks = asyncio.all_tasks()
    async with asyncio.timeout(5):
        entries = src.events(FakeCheckpointStore(), stop)
        try:
            first = await anext(entries)
            await full.wait()
            (bridge,) = bridges
            assert (bridge.queued_bytes > 0) == (bridge_max_bytes > 0)
            if graceful:
                receive_tail.set()
                await tail_ready.wait()
                drained = [first, *[entry async for entry in entries]]
                assert [base64.b64decode(e.checkpoint.value) for e in drained] == [
                    b"first",
                    b"second",
                    b"third",
                ]
        finally:
            # With no drain, this must cancel and join the pending receive
            # even though the sentinel cannot fit in the bridge queue.
            await entries.aclose()

    assert closed.is_set()
    assert not unexpected_read.is_set()
    assert not (asyncio.all_tasks() - other_tasks), "shutdown left pending tasks"
    assert bridge.queued_bytes == 0
    assert bridge.queue.empty()


@pytest.mark.asyncio
@pytest.mark.parametrize("bridge_max_bytes", [1, 0], ids=["bounded", "disabled"])
async def test_pubsub_reuses_source_after_abandoning_buffered_entries(
    bridge_max_bytes: int,
) -> None:
    buffered = asyncio.Event()
    closed = asyncio.Event()

    class BufferedClient:
        async def subscribe(self, topic: str, **_options: object) -> AsyncIterator[DecodedEvent]:
            if closed.is_set():
                yield make_event(topic, b"next run")
                await asyncio.Event().wait()
            else:
                try:
                    yield make_event(topic, b"first")
                    yield make_event(topic, b"unread")
                    # The producer requests more only after enqueueing the unread entry.
                    buffered.set()
                    await asyncio.Event().wait()
                finally:
                    closed.set()

    src = PubSubSource(
        make_cfg(),
        BufferedClient(),
        sm_fields=[],
        queue_maxsize=1,
        bridge_max_bytes=bridge_max_bytes,
    )
    state = FakeCheckpointStore()
    async with aclosing(src.events(state, asyncio.Event())) as entries:
        async with asyncio.timeout(5):
            assert base64.b64decode((await anext(entries)).checkpoint.value) == b"first"
            await buffered.wait()
    assert closed.is_set()

    async with aclosing(src.events(state, asyncio.Event())) as entries:
        fresh = await asyncio.wait_for(anext(entries), timeout=1)
        assert base64.b64decode(fresh.checkpoint.value) == b"next run"


@pytest.mark.asyncio
async def test_pipeline_reuses_pubsub_source_after_cancelling_mid_drain() -> None:
    buffered = asyncio.Event()
    closed = asyncio.Event()
    first_push = asyncio.Event()
    next_stop = asyncio.Event()
    pushed: list[bytes] = []
    state = FakeCheckpointStore()
    key = f"pubsub:{TOPIC}"

    class BufferedClient:
        async def subscribe(self, topic: str, **_options: object) -> AsyncIterator[DecodedEvent]:
            if closed.is_set():
                yield make_event(topic, b"next run")
                await asyncio.Event().wait()
            else:
                try:
                    for replay_id in (b"sink", b"lane", b"producer", b"bridge"):
                        yield make_event(topic, replay_id)
                    # First entry is at the sink, second fills the lane's byte
                    # budget, third is blocked entering the lane, fourth buffered.
                    buffered.set()
                    await asyncio.Event().wait()
                finally:
                    closed.set()

    class BlockingSink:
        async def push(self, batch: Batch) -> None:
            if not closed.is_set():
                first_push.set()
                await asyncio.Event().wait()
            pushed.extend(base64.b64decode(entry.checkpoint.value) for entry in batch.entries)
            next_stop.set()

        async def aclose(self) -> None:
            pass

    metrics = Metrics()
    src = PubSubSource(
        make_cfg(), BufferedClient(), sm_fields=[], bridge_max_bytes=1, metrics=metrics
    )
    pipeline = Pipeline(
        sources=[src],
        sink=BlockingSink(),
        state=state,
        batch=LokiBatchConfig(max_entries=1, queue_max_bytes=1),
        metrics=metrics,
    )
    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        first_run = tasks.create_task(pipeline.run(asyncio.Event()))
        await first_push.wait()
        await buffered.wait()
        first_run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first_run
        await closed.wait()
    assert await state.load(key) is None

    await asyncio.wait_for(pipeline.run(next_stop), timeout=1)
    assert pushed == [b"next run"]
    assert await state.load(key) == base64.b64encode(b"next run").decode("ascii")


# ---------------------------------------------------------------------------
# name attribute test
# ---------------------------------------------------------------------------


def test_source_name() -> None:
    """PubSubSource.name is 'pubsub'."""
    src = make_source()
    assert src.name == "pubsub"


# ---------------------------------------------------------------------------
# Metrics wiring
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_reconnect_increments_metric(wait_until: WaitUntil) -> None:
    """Each reconnect (not the initial connection) increments pubsub_reconnects."""
    stop = asyncio.Event()
    # No stop_after_first: the fake client keeps returning empty streams after the
    # first batch, forcing _run_topic to reconnect repeatedly until stop is set.
    client = FakePubSubClient({TOPIC: [make_event()]})
    metrics = Metrics()
    src = make_source(cfg=make_cfg(topics=[TOPIC]), client=client, metrics=metrics)
    state = FakeCheckpointStore()

    entries: list = []

    async def consume() -> None:
        async for entry in src.events(state, stop):
            entries.append(entry)

    task = asyncio.create_task(consume())

    def _reconnected() -> bool:
        val = metrics.registry.get_sample_value("sf2loki_pubsub_reconnects_total", {"topic": TOPIC})
        return val is not None and val >= 1.0

    await wait_until(_reconnected)  # at least one reconnect cycle elapsed
    stop.set()
    await asyncio.wait_for(task, timeout=5.0)

    val = metrics.registry.get_sample_value("sf2loki_pubsub_reconnects_total", {"topic": TOPIC})
    assert val is not None and val >= 1.0


@pytest.mark.asyncio
async def test_stream_error_is_logged(wait_until: WaitUntil) -> None:
    """A subscribe error is logged (previously swallowed silently, hiding failures)."""

    class RaisingClient:
        async def subscribe(
            self,
            topic: str,
            *,
            replay_preset: int,
            replay_id: bytes = b"",
            num_requested: int | None = None,
        ) -> AsyncIterator[DecodedEvent]:
            if False:  # make this an async generator
                yield  # pragma: no cover
            raise RuntimeError("boom-subscribe")

        async def aclose(self) -> None:
            pass

    stop = asyncio.Event()
    src = PubSubSource(
        make_cfg(topics=[TOPIC]), RaisingClient(), sm_fields=[], reconnect_backoff=0.01
    )
    state = FakeCheckpointStore()

    with structlog.testing.capture_logs() as captured:

        async def consume() -> None:
            async for _ in src.events(state, stop):
                pass

        task = asyncio.create_task(consume())
        await wait_until(lambda: any(e["event"] == "pubsub stream error" for e in captured))
        stop.set()
        await asyncio.wait_for(task, timeout=5.0)

    errors = [e for e in captured if e["event"] == "pubsub stream error"]
    assert errors, "subscribe failure was not logged"
    assert "boom-subscribe" in errors[0]["error"]


# ---------------------------------------------------------------------------
# Replay-id self-healing on INVALID_ARGUMENT (B1)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_invalid_replay_id_falls_back_to_earliest() -> None:
    """INVALID_ARGUMENT while resuming from a stored replay id → resubscribe EARLIEST.

    Salesforce rejects an expired/corrupt CUSTOM replay id with INVALID_ARGUMENT;
    retrying with the same dead id forever is a permanent silent outage. The
    source must discard the id, count a fallback, log ERROR, and go EARLIEST
    (bounded duplicates, deduped by Loki) — never LATEST (guaranteed loss).
    """
    stored_b64 = base64.b64encode(STORED_REPLAY_ID).decode("ascii")
    state = FakeCheckpointStore({f"pubsub:{TOPIC}": stored_b64})
    stop = asyncio.Event()
    client = ScriptedClient(
        [
            _rpc_error(grpc.StatusCode.INVALID_ARGUMENT),
            [make_event(replay_id=REPLAY_ID_1)],
        ]
    )
    metrics = Metrics()
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
        metrics=metrics,
    )

    with structlog.testing.capture_logs() as captured:
        entries = await collect_n(src, state, stop, n=1)

    assert len(entries) == 1
    assert len(client.calls) >= 2
    assert client.calls[0]["replay_preset"] == preset_for("CUSTOM")
    assert client.calls[0]["replay_id"] == STORED_REPLAY_ID
    assert client.calls[1]["replay_preset"] == preset_for("EARLIEST")
    assert client.calls[1]["replay_id"] == b""

    val = metrics.registry.get_sample_value(
        "sf2loki_pubsub_replay_fallbacks_total", {"topic": TOPIC}
    )
    assert val == 1.0

    errors = [e for e in captured if e["log_level"] == "error"]
    assert errors, "replay fallback was not logged at ERROR"
    assert "data gap" in errors[0]["event"]


@pytest.mark.asyncio
async def test_invalid_argument_without_custom_position_retries_loudly() -> None:
    """INVALID_ARGUMENT while NOT resuming from a replay id = config error.

    No replay fallback (there is no id to discard); every attempt logs at
    ERROR so the loop is permanently red and diagnosable, not silent.
    """
    state = FakeCheckpointStore()  # no stored id → LATEST
    stop = asyncio.Event()
    third_call = asyncio.Event()
    client = ScriptedClient(
        [_rpc_error(grpc.StatusCode.INVALID_ARGUMENT)] * 5,
        on_call={2: third_call},
    )
    metrics = Metrics()
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
        metrics=metrics,
    )

    entries: list = []

    async def consume() -> None:
        async for entry in src.events(state, stop):
            entries.append(entry)

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(consume())
        await asyncio.wait_for(third_call.wait(), timeout=5.0)
        stop.set()
        await asyncio.wait_for(task, timeout=5.0)

    errors = [e for e in captured if e["log_level"] == "error"]
    assert len(errors) >= 2, "config-error INVALID_ARGUMENT must log ERROR on every attempt"
    for call in client.calls:
        assert call["replay_preset"] == preset_for("LATEST")
    assert (
        metrics.registry.get_sample_value("sf2loki_pubsub_replay_fallbacks_total", {"topic": TOPIC})
        is None
    )


# ---------------------------------------------------------------------------
# Keepalive checkpointing (B2)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_keepalive_enqueues_checkpoint_only_entry() -> None:
    """A keepalive's latest_replay_id is enqueued as a checkpoint_only LogEntry.

    Routed through the queue (not committed directly) so the pipeline's
    commit-after-push ordering is preserved.
    """
    stop = asyncio.Event()
    ka = KeepaliveEvent(topic=TOPIC, latest_replay_id=b"\x00\x05")
    client = ScriptedClient([[ka]])
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
    )
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=1)

    assert len(entries) == 1
    entry = entries[0]
    assert entry.checkpoint_only is True
    assert entry.line == ""
    assert dict(entry.labels) == {}
    assert dict(entry.structured_metadata) == {}
    assert entry.checkpoint.key == f"pubsub:{TOPIC}"
    assert entry.checkpoint.value == base64.b64encode(b"\x00\x05").decode("ascii")


@pytest.mark.asyncio
async def test_keepalive_with_unchanged_replay_id_is_not_reemitted() -> None:
    """Repeated keepalives with the same latest_replay_id emit only one entry."""
    stop = asyncio.Event()
    ka5 = KeepaliveEvent(topic=TOPIC, latest_replay_id=b"\x00\x05")
    ka5_dup = KeepaliveEvent(topic=TOPIC, latest_replay_id=b"\x00\x05")
    ka6 = KeepaliveEvent(topic=TOPIC, latest_replay_id=b"\x00\x06")
    client = ScriptedClient([[ka5, ka5_dup, ka6]])
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
    )
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=2)

    assert len(entries) == 2
    values = [e.checkpoint.value for e in entries]
    assert values == [
        base64.b64encode(b"\x00\x05").decode("ascii"),
        base64.b64encode(b"\x00\x06").decode("ascii"),
    ]


@pytest.mark.asyncio
async def test_reconnect_resumes_from_keepalive_replay_id() -> None:
    """After a keepalive, a reconnect subscribes CUSTOM from the keepalive's id."""
    stop = asyncio.Event()
    second_call = asyncio.Event()
    ka = KeepaliveEvent(topic=TOPIC, latest_replay_id=b"\x00\x05")
    client = ScriptedClient([[ka]], on_call={1: second_call})
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
    )
    state = FakeCheckpointStore()

    async def consume() -> None:
        async for _ in src.events(state, stop):
            pass

    task = asyncio.create_task(consume())
    await asyncio.wait_for(second_call.wait(), timeout=5.0)
    stop.set()
    await asyncio.wait_for(task, timeout=5.0)

    assert client.calls[1]["replay_preset"] == preset_for("CUSTOM")
    assert client.calls[1]["replay_id"] == b"\x00\x05"


# ---------------------------------------------------------------------------
# Backoff reset + jitter (B5)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_backoff_resets_after_healthy_connection() -> None:
    """Backoff returns to base once a connection delivers an event.

    Without the reset, the known session-expiry churn (a failure every few
    minutes) ratchets every topic to max_backoff permanently.
    """
    base = 0.01
    stop = asyncio.Event()
    fifth_call = asyncio.Event()
    err = _rpc_error(grpc.StatusCode.UNAVAILABLE)
    # Attempts 1-3 fail immediately; attempt 4 delivers an event (healthy) then
    # fails mid-stream; attempt 5 signals the test to stop.
    client = ScriptedClient(
        [err, err, err, [make_event(replay_id=REPLAY_ID_1), err]],
        on_call={4: fifth_call},
    )
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=base,
        max_backoff=30.0,
    )
    state = FakeCheckpointStore()

    async def consume() -> None:
        async for _ in src.events(state, stop):
            pass

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(consume())
        await asyncio.wait_for(fifth_call.wait(), timeout=5.0)
        stop.set()
        await asyncio.wait_for(task, timeout=5.0)

    warnings = [e for e in captured if e["event"] == "pubsub stream error"]
    assert len(warnings) >= 4
    # Attempts 1-3 ratchet the backoff; attempt 4 received an event first, so
    # its failure must be logged with the backoff reset to base.
    assert warnings[2]["backoff"] > base
    assert warnings[3]["backoff"] == pytest.approx(base)


def test_jitter_bounds() -> None:
    """_jitter returns a uniform value in [0, backoff/2]."""
    for _ in range(200):
        j = _jitter(10.0)
        assert 0.0 <= j <= 5.0


@pytest.mark.asyncio
async def test_reconnect_sleep_applies_jitter(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reconnect sleeps include jitter so topics don't reconnect in lockstep."""
    jitter_calls: list[float] = []

    def fake_jitter(backoff: float) -> float:
        jitter_calls.append(backoff)
        return 0.0

    monkeypatch.setattr("sf2loki.sources.pubsub_source._jitter", fake_jitter)

    stop = asyncio.Event()
    second_call = asyncio.Event()
    client = ScriptedClient(
        [_rpc_error(grpc.StatusCode.UNAVAILABLE)],
        on_call={1: second_call},
    )
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
    )
    state = FakeCheckpointStore()

    async def consume() -> None:
        async for _ in src.events(state, stop):
            pass

    task = asyncio.create_task(consume())
    await asyncio.wait_for(second_call.wait(), timeout=5.0)
    stop.set()
    await asyncio.wait_for(task, timeout=5.0)

    assert jitter_calls, "reconnect sleep did not apply jitter"


# ---------------------------------------------------------------------------
# Sentinel put on cancelled shutdown (B7)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cancelled_topic_task_with_full_queue_does_not_hang() -> None:
    """Force-cancelling _run_topic with a full queue must not hang on the sentinel.

    When tasks are force-cancelled the consumer is gone; an awaited put on a
    full queue that nobody drains would block forever.
    """
    stop = asyncio.Event()
    hang = asyncio.Event()
    subscribed = asyncio.Event()  # signals the fake has reached the (hanging) subscribe call

    class HangingClient:
        async def subscribe(
            self,
            topic: str,
            *,
            replay_preset: int,
            replay_id: bytes = b"",
            num_requested: int | None = None,
        ) -> AsyncIterator[DecodedEvent]:
            if False:  # make this an async generator
                yield  # pragma: no cover
            subscribed.set()
            await hang.wait()

        async def aclose(self) -> None:
            pass

    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        HangingClient(),  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
    )
    state = FakeCheckpointStore()
    bridge = _Bridge(maxsize=1, max_bytes=0)
    bridge.queue.put_nowait(None)  # fill the queue so a sentinel put would block

    task = asyncio.create_task(src._run_topic(TOPIC, state, stop, bridge))
    await asyncio.wait_for(subscribed.wait(), timeout=2.0)  # task reached the subscribe await
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=1.0)


# ---------------------------------------------------------------------------
# Topic discovery / "*" wildcard


class FakeStreamDiscoverer:
    def __init__(self, topics: list[str], *, error: bool = False, fail_times: int = 0) -> None:
        self.topics = topics
        self.error = error
        self.fail_times = fail_times
        self.calls = 0

    async def list_event_stream_topics(self) -> list[str]:
        self.calls += 1
        if self.error or self.calls <= self.fail_times:
            raise RuntimeError("discovery down")
        return list(self.topics)


def _resolver_src(topics, *, include=None, exclude=None, discoverer=None) -> PubSubSource:
    cfg = PubSubConfig(topics=topics, include=include or ["/event/*"], exclude=exclude or [])
    return PubSubSource(
        cfg,
        object(),  # type: ignore[arg-type]
        sm_fields=[],
        topic_discoverer=discoverer,
        reconnect_backoff=0.01,  # keep discovery-retry sleeps short in tests
    )


@pytest.mark.asyncio
async def test_wildcard_discovers_and_merges_topics() -> None:
    disc = FakeStreamDiscoverer(["/event/ApiEventStream", "/event/LoginEventStream"])
    src = _resolver_src(["*", "/event/LoginEventStream"], discoverer=disc)
    topics = await src._resolve_topics()
    assert disc.calls == 1
    assert sorted(topics) == ["/event/ApiEventStream", "/event/LoginEventStream"]


@pytest.mark.asyncio
async def test_wildcard_respects_exclude_globs() -> None:
    disc = FakeStreamDiscoverer(["/event/ApiEventStream", "/event/LoginEventStream"])
    src = _resolver_src(["*"], exclude=["*ApiEventStream"], discoverer=disc)
    assert await src._resolve_topics() == ["/event/LoginEventStream"]


@pytest.mark.asyncio
async def test_no_wildcard_skips_discovery() -> None:
    disc = FakeStreamDiscoverer(["/event/ApiEventStream"])
    src = _resolver_src(["/event/LoginEventStream"], discoverer=disc)
    assert await src._resolve_topics() == ["/event/LoginEventStream"]
    assert disc.calls == 0


@pytest.mark.asyncio
async def test_discovery_failure_retries_then_falls_back_to_explicit() -> None:
    """A persistently failing discovery is retried, then falls back with an ERROR log.

    One transient failure must not silently reduce the subscription set for
    the process lifetime (the old behavior tried once and warned).
    """
    disc = FakeStreamDiscoverer([], error=True)
    src = _resolver_src(["*", "/event/LoginEventStream"], discoverer=disc)
    with structlog.testing.capture_logs() as captured:
        assert await src._resolve_topics() == ["/event/LoginEventStream"]
    assert disc.calls == 3, "discovery must be retried before giving up"
    errors = [e for e in captured if e["log_level"] == "error"]
    assert errors, "final discovery failure must be logged at ERROR"


@pytest.mark.asyncio
async def test_discovery_transient_failure_retries_then_succeeds() -> None:
    disc = FakeStreamDiscoverer(["/event/ApiEventStream"], fail_times=2)
    src = _resolver_src(["*", "/event/LoginEventStream"], discoverer=disc)
    topics = await src._resolve_topics()
    assert disc.calls == 3
    assert sorted(topics) == ["/event/ApiEventStream", "/event/LoginEventStream"]


def test_resolve_topics_sync_excludes_wildcard_marker() -> None:
    src = _resolver_src(["*", "/event/LoginEventStream"])
    assert src.resolve_topics() == ["/event/LoginEventStream"]


# ---------------------------------------------------------------------------
# Periodic re-discovery (#14)


class SequenceDiscoverer:
    """Discoverer whose Nth call returns (or raises) the Nth batch; last repeats."""

    def __init__(self, batches: list[list[str] | Exception]) -> None:
        self.batches = batches
        self.calls = 0

    async def list_event_stream_topics(self) -> list[str]:
        batch = self.batches[min(self.calls, len(self.batches) - 1)]
        self.calls += 1
        if isinstance(batch, Exception):
            raise batch
        return list(batch)


def _rediscovery_cfg(interval: timedelta, topics: list[str] | None = None) -> PubSubConfig:
    return PubSubConfig(
        topics=topics or ["*"],
        include=["/event/*"],
        rediscovery_interval=interval,
    )


@pytest.mark.asyncio
async def test_rediscovery_spawns_new_topic_and_its_events_flow() -> None:
    """A topic discovered on a later discovery pass is subscribed and yields events,
    and the source still terminates cleanly on stop with the late-added producer."""
    topic_b = "/event/ApiEventStream"
    disc = SequenceDiscoverer([[TOPIC], [TOPIC, topic_b]])
    client = FakePubSubClient(
        {
            TOPIC: [make_event()],
            topic_b: [make_event(topic=topic_b, replay_id=REPLAY_ID_2)],
        }
    )
    src = PubSubSource(
        _rediscovery_cfg(timedelta(milliseconds=30)),
        client,
        sm_fields=[],
        reconnect_backoff=0.01,
        topic_discoverer=disc,
    )
    state = FakeCheckpointStore()
    stop = asyncio.Event()
    entries: list = []

    async def consume() -> None:
        async for entry in src.events(state, stop):
            entries.append(entry)
            if entry.labels.get("event_type") == "ApiEventStream":
                stop.set()

    # wait_for proves clean termination with a late-spawned producer in play.
    await asyncio.wait_for(consume(), timeout=5.0)

    assert disc.calls >= 2, "periodic re-discovery never ran"
    assert {e.labels.get("event_type") for e in entries} >= {"LoginEventStream", "ApiEventStream"}


@pytest.mark.asyncio
async def test_rediscovery_interval_zero_discovers_exactly_once() -> None:
    """rediscovery_interval=0 disables the loop: discovery runs only at startup."""
    disc = SequenceDiscoverer([[TOPIC]])
    client = FakePubSubClient({TOPIC: [make_event()]})
    src = PubSubSource(
        _rediscovery_cfg(timedelta(0)),
        client,
        sm_fields=[],
        reconnect_backoff=0.01,
        topic_discoverer=disc,
    )
    state = FakeCheckpointStore()
    stop = asyncio.Event()

    async def consume() -> None:
        async for _ in src.events(state, stop):
            pass

    task = asyncio.create_task(consume())
    await asyncio.sleep(0.2)  # several would-be rediscovery intervals elapse
    stop.set()
    await asyncio.wait_for(task, timeout=5.0)

    assert disc.calls == 1


@pytest.mark.asyncio
async def test_rediscovery_failure_only_logs_and_source_survives(wait_until: WaitUntil) -> None:
    """A discovery failure mid-run logs (ERROR after retries) but never kills the source."""
    disc = SequenceDiscoverer([[TOPIC], RuntimeError("discovery down")])
    client = FakePubSubClient({TOPIC: [make_event()]})
    src = PubSubSource(
        _rediscovery_cfg(timedelta(milliseconds=20)),
        client,
        sm_fields=[],
        reconnect_backoff=0.01,
        topic_discoverer=disc,
    )
    state = FakeCheckpointStore()
    stop = asyncio.Event()
    entries: list = []

    async def consume() -> None:
        async for entry in src.events(state, stop):
            entries.append(entry)

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(consume())
        # initial call + one full failed rediscovery pass (3 retry attempts)
        await wait_until(
            lambda: disc.calls >= 4, timeout_s=5.0, interval=0.01
        )  # "rediscovery retries never ran" if this times out
        assert not task.done(), "a rediscovery failure must not kill the source"
        stop.set()
        await asyncio.wait_for(task, timeout=5.0)

    assert len(entries) >= 1  # explicit stream kept flowing throughout
    errors = [e for e in captured if e["log_level"] == "error"]
    assert errors, "persistent rediscovery failure must be logged at ERROR"


# ---------------------------------------------------------------------------
# Owned-category filtering of discovered topics (#15)


@pytest.mark.asyncio
async def test_discovered_topic_in_owned_category_is_skipped_and_logged() -> None:
    disc = FakeStreamDiscoverer(["/event/LoginEventStream", "/event/ApiEventStream"])
    cfg = PubSubConfig(topics=["*"], include=["/event/*"])
    src = PubSubSource(
        cfg,
        object(),  # type: ignore[arg-type]
        sm_fields=[],
        topic_discoverer=disc,
        reconnect_backoff=0.01,
        owned_categories=frozenset({"login"}),
    )

    with structlog.testing.capture_logs() as captured:
        topics = await src._resolve_topics()

    assert topics == ["/event/ApiEventStream"]
    skips = [e for e in captured if e.get("topic") == "/event/LoginEventStream"]
    assert skips, "owned-category skip was not logged"
    assert skips[0]["log_level"] == "info"
    assert skips[0]["category"] == "login"


@pytest.mark.asyncio
@pytest.mark.parametrize("owned", [True, False])
async def test_wildcard_event_store_twin_respects_category_ownership_and_logs(owned: bool) -> None:
    store_name = "ApiAnomalyEventStore"
    anomaly = "/event/ApiAnomalyEvent"
    polling = EventLogObjectsConfig(enabled=owned, objects=[EventLogObjectConfig(name=store_name)])
    categories = (
        frozenset(category_of_stored_object(obj.name) for obj in polling.objects)
        if polling.enabled
        else frozenset()
    )
    metadata = httpx.MockTransport(
        lambda request: httpx.Response(
            200,
            json={
                "sobjects": [
                    {"name": n} for n in ["LoginEventStream", "ApiAnomalyEvent", store_name]
                ]
            },
        )
    )
    sf_cfg = SalesforceConfig(client_id="cid", username="svc@example.com", private_key="K")
    async with httpx.AsyncClient(transport=metadata) as http:
        src = PubSubSource(
            PubSubConfig(topics=["*"]),
            FakePubSubClient({}),
            sm_fields=[],
            topic_discoverer=MetadataClient(sf_cfg, _FakeTokenProvider(), http),
            owned_categories=categories,
        )
        with structlog.testing.capture_logs() as captured:
            topics = await src._resolve_topics()

    assert topics == ([TOPIC] if owned else [anomaly, TOPIC])
    inventory = [entry for entry in captured if "event_store_twin_topics" in entry]
    (entry,) = inventory
    assert entry["log_level"] == "info"
    assert entry["event_stream_topics"] == [TOPIC]
    assert entry["event_store_twin_topics"] == [anomaly]


@pytest.mark.asyncio
async def test_explicit_topic_in_owned_category_is_not_filtered() -> None:
    """The runtime filter applies only to DISCOVERED topics; explicit ones passed the
    startup guard (or the operator opted into overlap) and are never dropped."""
    disc = FakeStreamDiscoverer(["/event/LoginEventStream", "/event/ApiEventStream"])
    cfg = PubSubConfig(topics=["*", "/event/LoginEventStream"], include=["/event/*"])
    src = PubSubSource(
        cfg,
        object(),  # type: ignore[arg-type]
        sm_fields=[],
        topic_discoverer=disc,
        reconnect_backoff=0.01,
        owned_categories=frozenset({"login"}),
    )

    topics = await src._resolve_topics()

    assert sorted(topics) == ["/event/ApiEventStream", "/event/LoginEventStream"]


@pytest.mark.asyncio
async def test_empty_owned_categories_means_no_filtering() -> None:
    disc = FakeStreamDiscoverer(["/event/LoginEventStream", "/event/ApiEventStream"])
    cfg = PubSubConfig(topics=["*"], include=["/event/*"])
    src = PubSubSource(
        cfg,
        object(),  # type: ignore[arg-type]
        sm_fields=[],
        topic_discoverer=disc,
        reconnect_backoff=0.01,
        owned_categories=frozenset(),
    )

    topics = await src._resolve_topics()

    assert sorted(topics) == ["/event/ApiEventStream", "/event/LoginEventStream"]


@pytest.mark.asyncio
async def test_rediscovered_topic_in_owned_category_is_never_subscribed() -> None:
    """The owned-category filter also applies at periodic re-discovery time."""
    topic_b = "/event/ApiEventStream"
    owned_topic = "/event/ReportEventStream"
    disc = SequenceDiscoverer([[TOPIC], [TOPIC, topic_b, owned_topic]])
    client = FakePubSubClient(
        {
            TOPIC: [make_event()],
            topic_b: [make_event(topic=topic_b, replay_id=REPLAY_ID_2)],
        }
    )
    src = PubSubSource(
        _rediscovery_cfg(timedelta(milliseconds=30)),
        client,
        sm_fields=[],
        reconnect_backoff=0.01,
        topic_discoverer=disc,
        owned_categories=frozenset({"report"}),
    )
    state = FakeCheckpointStore()
    stop = asyncio.Event()

    async def consume() -> None:
        async for entry in src.events(state, stop):
            if entry.labels.get("event_type") == "ApiEventStream":
                stop.set()

    await asyncio.wait_for(consume(), timeout=5.0)

    assert disc.calls >= 2
    assert not any(c["topic"] == owned_topic for c in client.calls), (
        "a rediscovered topic in an owned category must never be subscribed"
    )


# ---------------------------------------------------------------------------
# Per-topic stream-up gauge (#17)


@pytest.mark.asyncio
async def test_stream_up_gauge_transitions_across_stream_failure() -> None:
    """Gauge is 1 once a connection proves healthy (first event received), 0 after a
    stream failure (before the reconnect sleep), and 0 on task exit."""
    stop = asyncio.Event()
    release = asyncio.Event()
    second_call = asyncio.Event()

    class OneEventThenErrorClient:
        """First subscribe yields one event, stays open until released, then fails.
        Later subscribes are empty streams."""

        def __init__(self) -> None:
            self.calls = 0

        async def subscribe(
            self,
            topic: str,
            *,
            replay_preset: int,
            replay_id: bytes = b"",
            num_requested: int | None = None,
        ) -> AsyncIterator[DecodedEvent]:
            self.calls += 1
            if self.calls == 1:
                yield make_event()
                await release.wait()
                raise _rpc_error(grpc.StatusCode.UNAVAILABLE)
            second_call.set()

        async def aclose(self) -> None:
            pass

    metrics = Metrics()
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        OneEventThenErrorClient(),  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
        metrics=metrics,
    )
    state = FakeCheckpointStore()
    got_entry = asyncio.Event()

    def gauge() -> float | None:
        return metrics.registry.get_sample_value("sf2loki_pubsub_stream_up", {"topic": TOPIC})

    async def consume() -> None:
        async for _ in src.events(state, stop):
            got_entry.set()

    task = asyncio.create_task(consume())
    await asyncio.wait_for(got_entry.wait(), timeout=5.0)
    assert gauge() == 1.0  # healthy: first event received, stream still open

    release.set()  # stream now fails
    await asyncio.wait_for(second_call.wait(), timeout=5.0)
    assert gauge() == 0.0  # down across the reconnect

    stop.set()
    await asyncio.wait_for(task, timeout=5.0)
    assert gauge() == 0.0  # down on task exit


# ---------------------------------------------------------------------------
# Transforms + deterministic sampling (issues #27 / #26)


from sf2loki.config import TransformRule  # noqa: E402
from sf2loki.shaping import should_keep  # noqa: E402


def _dropped_replay_id(rate: float) -> bytes:
    """A single-byte replay id that deterministic sampling DROPS at *rate*."""
    return next(bytes([i]) for i in range(256) if not should_keep(bytes([i]).hex(), rate))


def _kept_replay_id(rate: float) -> bytes:
    """A single-byte replay id that deterministic sampling KEEPS at *rate*."""
    return next(bytes([i]) for i in range(256) if should_keep(bytes([i]).hex(), rate))


@pytest.mark.asyncio
async def test_sampled_out_event_commits_replay_id_via_checkpoint_only() -> None:
    """A sampled-out event emits a checkpoint_only entry so its replay id STILL commits.

    Dropping the event without committing would replay it forever (load-bearing).
    """
    rate = 0.5
    rid = _dropped_replay_id(rate)
    stop = asyncio.Event()
    ev = make_event(replay_id=rid)
    client = FakePubSubClient({TOPIC: [ev]}, stop_after_first=stop)
    cfg = PubSubConfig(topics=[TOPIC], replay_preset="LATEST", sample={TOPIC: rate})
    metrics = Metrics()
    src = PubSubSource(cfg, client, sm_fields=[], reconnect_backoff=0.01, metrics=metrics)
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=1)

    assert len(entries) == 1
    entry = entries[0]
    assert entry.checkpoint_only is True
    assert entry.line == ""
    assert dict(entry.labels) == {}
    assert entry.checkpoint.key == f"pubsub:{TOPIC}"
    assert entry.checkpoint.value == base64.b64encode(rid).decode("ascii")
    val = metrics.registry.get_sample_value(
        "sf2loki_entries_sampled_out_total",
        {"io.m7kni.exporter.collector.name": "pubsub", "event_type": "LoginEventStream"},
    )
    assert val == 1.0


@pytest.mark.asyncio
async def test_kept_event_is_a_full_entry() -> None:
    """An event the sampler KEEPS still becomes a normal (non-checkpoint-only) entry."""
    rate = 0.5
    rid = _kept_replay_id(rate)
    stop = asyncio.Event()
    ev = make_event(replay_id=rid)
    client = FakePubSubClient({TOPIC: [ev]}, stop_after_first=stop)
    cfg = PubSubConfig(topics=[TOPIC], replay_preset="LATEST", sample={TOPIC: rate})
    src = PubSubSource(cfg, client, sm_fields=[], reconnect_backoff=0.01)
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=1)

    assert len(entries) == 1
    assert entries[0].checkpoint_only is False
    assert entries[0].line != ""


@pytest.mark.parametrize(
    ("rules", "topic", "expected_rate"),
    [
        # Helm toYaml sorts map keys alphabetically, placing "*" before "/".
        # Exact topic matches must still beat "*" regardless of map key order.
        (
            {"*": 0.1, "/event/LoginEventStream": 1.0},
            "/event/LoginEventStream",
            1.0,
        ),
        (
            {"*": 0.1, "/event/LoginEventStream": 1.0},
            "/event/Other__e",
            0.1,
        ),
        # Specific wildcard glob beats catch-all "*" even when "*" comes first.
        (
            {"*": 0.1, "/event/*EventStream": 1.0},
            "/event/LoginEventStream",
            1.0,
        ),
        (
            {"*": 0.1, "/event/*EventStream": 1.0},
            "/event/Other__e",
            0.1,
        ),
        # Exact match beats a wildcard with the same literal prefix, even when listed second.
        (
            {"/event/LoginEventStream*": 0.1, "/event/LoginEventStream": 1.0},
            "/event/LoginEventStream",
            1.0,
        ),
        # Three-tier specificity (Helm alphabetical order): exact > narrower glob > "*".
        (
            {"*": 0.1, "/event/*": 0.5, "/event/LoginEventStream": 1.0},
            "/event/LoginEventStream",
            1.0,
        ),
        (
            {"*": 0.1, "/event/*": 0.5, "/event/LoginEventStream": 1.0},
            "/event/ApiEventStream",
            0.5,
        ),
        (
            {"*": 0.1, "/event/*": 0.5, "/event/LoginEventStream": 1.0},
            "/data/AccountChangeEvent",
            0.1,
        ),
        # Three-tier specificity (reverse insertion order): exact > narrower glob > "*".
        (
            {"/event/LoginEventStream": 1.0, "/event/*": 0.5, "*": 0.1},
            "/event/LoginEventStream",
            1.0,
        ),
        (
            {"/event/LoginEventStream": 1.0, "/event/*": 0.5, "*": 0.1},
            "/event/ApiEventStream",
            0.5,
        ),
        (
            {"/event/LoginEventStream": 1.0, "/event/*": 0.5, "*": 0.1},
            "/data/AccountChangeEvent",
            0.1,
        ),
        # Character class [...] counts as a wildcard, not literal characters.
        (
            {"/event/[LA]*": 0.1, "/event/Login*": 1.0},
            "/event/LoginEventStream",
            1.0,
        ),
        # Equal specificity ties break by insertion order (first wins).
        (
            {"/event/A*": 0.25, "/event/*B": 0.75},
            "/event/AB",
            0.25,
        ),
        # Unmatched topics keep everything.
        (
            {"/event/ApiEventStream": 0.1},
            "/event/LoginEventStream",
            1.0,
        ),
    ],
    ids=[
        "helm-sorted-exact-beats-star",
        "helm-sorted-star-catches-other",
        "helm-sorted-eventstream-glob-beats-star",
        "helm-sorted-star-catches-non-eventstream",
        "exact-beats-prefix-wildcard",
        "three-tier-helm-exact-wins",
        "three-tier-helm-narrow-glob-wins",
        "three-tier-helm-star-wins",
        "three-tier-reverse-exact-wins",
        "three-tier-reverse-narrow-glob-wins",
        "three-tier-reverse-star-wins",
        "literal-prefix-beats-char-class",
        "tie-breaks-by-insertion-order",
        "unmatched-defaults-to-1.0",
    ],
)
def test_sample_rate_most_specific_glob_wins(
    rules: dict[str, float], topic: str, expected_rate: float
) -> None:
    """Most specific matching glob wins regardless of map key order (survives Helm toYaml)."""
    cfg = PubSubConfig(topics=[topic], replay_preset="LATEST", sample=rules)
    src = make_source(cfg=cfg)
    assert src._sample_rate(topic) == expected_rate


@pytest.mark.asyncio
async def test_sample_helm_sorted_keys_end_to_end() -> None:
    """With Helm-sorted sample keys, specific topic rules keep events while '*' drops them."""
    other_topic = "/event/Other__e"
    rid = _dropped_replay_id(0.1)
    stop = asyncio.Event()
    client = FakePubSubClient(
        {
            TOPIC: [make_event(topic=TOPIC, replay_id=rid)],
            other_topic: [make_event(topic=other_topic, replay_id=rid)],
        }
    )
    cfg = PubSubConfig(
        topics=[TOPIC, other_topic],
        replay_preset="LATEST",
        sample={"*": 0.1, TOPIC: 1.0},
    )
    src = PubSubSource(cfg, client, sm_fields=[], reconnect_backoff=0.01)
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=2)

    by_topic = {e.checkpoint.key: e for e in entries}
    assert by_topic[f"pubsub:{TOPIC}"].checkpoint_only is False
    assert by_topic[f"pubsub:{other_topic}"].checkpoint_only is True


@pytest.mark.asyncio
async def test_drop_row_transform_commits_replay_id_via_checkpoint_only() -> None:
    """A drop_row transform match drops the event but still commits its replay id."""
    stop = asyncio.Event()
    ev = make_event(replay_id=REPLAY_ID_1)  # payload has UserId
    client = FakePubSubClient({TOPIC: [ev]}, stop_after_first=stop)
    cfg = PubSubConfig(
        topics=[TOPIC],
        replay_preset="LATEST",
        transforms=[TransformRule(action="drop_row", match={"UserId": "005000000000001"})],
    )
    metrics = Metrics()
    src = PubSubSource(cfg, client, sm_fields=[], reconnect_backoff=0.01, metrics=metrics)
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=1)

    assert len(entries) == 1
    assert entries[0].checkpoint_only is True
    assert entries[0].checkpoint.value == base64.b64encode(REPLAY_ID_1).decode("ascii")
    val = metrics.registry.get_sample_value(
        "sf2loki_rows_filtered_total",
        {"io.m7kni.exporter.collector.name": "pubsub", "rule": "drop_row-0"},
    )
    assert val == 1.0


@pytest.mark.asyncio
async def test_hash_transform_redacts_payload_in_line() -> None:
    """A hash transform redacts the field before it is serialised into the log line."""
    stop = asyncio.Event()
    ev = make_event(replay_id=REPLAY_ID_1, user_id="005SENSITIVE")
    client = FakePubSubClient({TOPIC: [ev]}, stop_after_first=stop)
    cfg = PubSubConfig(
        topics=[TOPIC],
        replay_preset="LATEST",
        transforms=[TransformRule(action="hash", fields=["UserId"])],
    )
    src = PubSubSource(cfg, client, sm_fields=[], reconnect_backoff=0.01, transform_salt="salt")
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=1)

    assert "005SENSITIVE" not in entries[0].line
    parsed = json.loads(entries[0].line)
    assert parsed["UserId"] != "005SENSITIVE"
    assert len(parsed["UserId"]) == 16


# ---------------------------------------------------------------------------
# Deterministic timestamp fallback for fieldless events (issue #42)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_fieldless_event_gets_stable_timestamp_on_redelivery() -> None:
    """A custom/CDC event with no parsable time field (#42) gets a STABLE
    per-topic fallback timestamp — the SAME value both times it's delivered
    (e.g. redelivered after a reconnect) — not a fresh now() each time, which
    would break Loki's byte-identical dedup on replay. Also counted in
    timestamp_fallbacks (unlike the old unchecked extract_timestamp call)."""
    stop = asyncio.Event()
    # Recent (within the 1h clamp window) so the fallback isn't itself
    # re-clamped to a fresh (non-deterministic) now() on each lookup.
    recent_ms = int(datetime.now(UTC).timestamp() * 1000)
    good = DecodedEvent(
        topic=TOPIC, replay_id=b"\x00\x01", schema_id="s", payload={"EventDate": recent_ms}
    )
    fieldless = DecodedEvent(
        topic=TOPIC, replay_id=b"\x00\x02", schema_id="s", payload={"Foo": "bar"}
    )
    client = ScriptedClient(
        [
            [good, fieldless, _rpc_error(grpc.StatusCode.UNAVAILABLE)],
            [fieldless],  # redelivered after the reconnect
        ]
    )
    metrics = Metrics()
    src = PubSubSource(
        make_cfg(topics=[TOPIC]), client, sm_fields=[], reconnect_backoff=0.01, metrics=metrics
    )
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=3)

    assert len(entries) == 3
    first_fieldless, redelivered_fieldless = entries[1], entries[2]
    assert first_fieldless.timestamp == redelivered_fieldless.timestamp
    assert first_fieldless.timestamp == datetime.fromtimestamp(recent_ms / 1000, tz=UTC)
    val = metrics.registry.get_sample_value(
        "sf2loki_timestamp_fallbacks_total", {"io.m7kni.exporter.collector.name": "pubsub"}
    )
    assert val == 2.0


@pytest.mark.asyncio
async def test_field_derived_timestamp_never_counts_fallback() -> None:
    """An event WITH a parsable time field never counts a fallback."""
    stop = asyncio.Event()
    ev = make_event(replay_id=REPLAY_ID_1)  # has EventDate
    client = FakePubSubClient({TOPIC: [ev]}, stop_after_first=stop)
    metrics = Metrics()
    src = make_source(cfg=make_cfg(topics=[TOPIC]), client=client, metrics=metrics)
    state = FakeCheckpointStore()

    await collect_n(src, state, stop, n=1)

    assert (
        metrics.registry.get_sample_value(
            "sf2loki_timestamp_fallbacks_total", {"io.m7kni.exporter.collector.name": "pubsub"}
        )
        is None
    )


# ---------------------------------------------------------------------------
# Checkpoint load moved inside the reconnect loop (issue #45)
# ---------------------------------------------------------------------------


class _FlakyLoadCheckpointStore:
    """CheckpointStore whose load() raises N times before succeeding."""

    def __init__(self, fail_times: int, value: str | None = None) -> None:
        self._fail_times = fail_times
        self._calls = 0
        self._value = value
        self.committed: dict[str, str] = {}

    async def load(self, key: str) -> str | None:
        self._calls += 1
        if self._calls <= self._fail_times:
            raise RuntimeError("transient state store error")
        return self._value

    async def commit(self, key: str, value: str) -> None:
        self.committed[key] = value


@pytest.mark.asyncio
async def test_transient_checkpoint_load_error_retries_without_wedging() -> None:
    """A state.load() that raises transiently must back off and retry — not kill
    the topic task without its sentinel (#45), which would wedge events()
    forever and let the process exit 0 under docker restart:on-failure."""
    stop = asyncio.Event()
    state = _FlakyLoadCheckpointStore(fail_times=2)
    client = FakePubSubClient({TOPIC: [make_event()]}, stop_after_first=stop)
    src = make_source(cfg=make_cfg(topics=[TOPIC]), client=client)

    # wait_for proves events() actually terminates (doesn't wedge) once the
    # load eventually succeeds and the stream delivers + stop fires.
    entries = await collect_n(src, state, stop, n=1)  # type: ignore[arg-type]

    assert len(entries) == 1
    assert state._calls >= 3, "the load must have been retried after failing"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stored", "configured_preset", "expected_preset"),
    [
        pytest.param("not-valid-base64!!!", "LATEST", "LATEST", id="invalid-padding"),
        pytest.param("!!!!", "LATEST", "LATEST", id="all-invalid-characters"),
        pytest.param("CQ!k=", "EARLIEST", "EARLIEST", id="embedded-invalid-character"),
        pytest.param("", "CUSTOM", "LATEST", id="empty-position"),
    ],
)
async def test_corrupt_stored_replay_id_falls_back_with_metric_and_error_log(
    stored: str, configured_preset: str, expected_preset: str
) -> None:
    """An invalid or empty stored replay position falls back immediately,
    with an ERROR log and the checkpoint_load_errors metric (#45)."""
    stop = asyncio.Event()
    state = FakeCheckpointStore({f"pubsub:{TOPIC}": stored})
    client = FakePubSubClient({TOPIC: [make_event()]}, stop_after_first=stop)
    metrics = Metrics()
    src = make_source(
        cfg=make_cfg(topics=[TOPIC], replay_preset=configured_preset),
        client=client,
        metrics=metrics,
    )

    with structlog.testing.capture_logs() as captured:
        entries = await collect_n(src, state, stop, n=1)

    assert len(entries) == 1
    assert client.calls[0]["replay_preset"] == preset_for(expected_preset)
    assert client.calls[0]["replay_id"] == b""
    val = metrics.registry.get_sample_value(
        "sf2loki_checkpoint_load_errors_total", {"io.m7kni.exporter.collector.name": "pubsub"}
    )
    assert val == 1.0
    errors = [e for e in captured if e["log_level"] == "error" and "corrupt" in e["event"]]
    assert errors, "corrupt checkpoint value was not logged at ERROR"


@pytest.mark.asyncio
async def test_checkpoint_load_never_retried_after_first_success(wait_until: WaitUntil) -> None:
    """Once the position is loaded, later reconnects must NOT reload from state
    (they resume from the in-memory replay_id, not the original checkpoint)."""
    stop = asyncio.Event()
    state = _FlakyLoadCheckpointStore(fail_times=0)
    # No stored id: several reconnects happen (empty stream each time after the
    # first delivers one event), but load() must only be called once.
    client = FakePubSubClient({TOPIC: [make_event()]})
    src = make_source(cfg=make_cfg(topics=[TOPIC]), client=client)

    async def consume() -> None:
        async for _ in src.events(state, stop):  # type: ignore[arg-type]
            pass

    task = asyncio.create_task(consume())
    await wait_until(lambda: len(client.calls) >= 3)  # several reconnects have happened
    stop.set()
    await asyncio.wait_for(task, timeout=5.0)

    assert state._calls == 1, "the checkpoint must be loaded exactly once, not per reconnect"


# ---------------------------------------------------------------------------
# Replay corruption gated on the error trailer, not bare INVALID_ARGUMENT (#65)
# ---------------------------------------------------------------------------


def _rpc_error_with_trailer(
    code: grpc.StatusCode, trailer: list[tuple[str, str]]
) -> grpc.aio.AioRpcError:
    return grpc.aio.AioRpcError(
        code, grpc.aio.Metadata(), grpc.aio.Metadata(*trailer), "rejected", ""
    )


@pytest.mark.asyncio
async def test_trailer_confirming_corruption_falls_back_to_earliest() -> None:
    """When the trailer explicitly confirms replay-id corruption/expiry, the
    EARLIEST fallback fires (same as the no-trailer legacy heuristic)."""
    stored_b64 = base64.b64encode(STORED_REPLAY_ID).decode("ascii")
    state = FakeCheckpointStore({f"pubsub:{TOPIC}": stored_b64})
    stop = asyncio.Event()
    client = ScriptedClient(
        [
            _rpc_error_with_trailer(
                grpc.StatusCode.INVALID_ARGUMENT,
                [("error-code", "sf.pubsub.fetch.replayid.corrupted")],
            ),
            [make_event(replay_id=REPLAY_ID_1)],
        ]
    )
    metrics = Metrics()
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
        metrics=metrics,
    )

    entries = await collect_n(src, state, stop, n=1)

    assert len(entries) == 1
    assert client.calls[1]["replay_preset"] == preset_for("EARLIEST")
    assert client.calls[1]["replay_id"] == b""
    val = metrics.registry.get_sample_value(
        "sf2loki_pubsub_replay_fallbacks_total", {"topic": TOPIC}
    )
    assert val == 1.0


@pytest.mark.asyncio
async def test_trailer_not_confirming_corruption_keeps_replay_position() -> None:
    """An INVALID_ARGUMENT while resuming, whose trailer does NOT mention
    replay-id corruption, must NOT trigger the EARLIEST re-drain — that would
    be a large, silent, misattributed re-ingest for an unrelated error (e.g. a
    malformed subscribe argument). Retry normally, keeping the replay id."""
    stored_b64 = base64.b64encode(STORED_REPLAY_ID).decode("ascii")
    state = FakeCheckpointStore({f"pubsub:{TOPIC}": stored_b64})
    stop = asyncio.Event()
    client = ScriptedClient(
        [
            _rpc_error_with_trailer(
                grpc.StatusCode.INVALID_ARGUMENT,
                [("error-message", "num_requested must be positive")],
            ),
            [make_event(replay_id=REPLAY_ID_1)],
        ]
    )
    metrics = Metrics()
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
        metrics=metrics,
    )

    with structlog.testing.capture_logs() as captured:
        entries = await collect_n(src, state, stop, n=1)

    assert len(entries) == 1
    # Replay position kept — still CUSTOM with the originally stored id.
    assert client.calls[1]["replay_preset"] == preset_for("CUSTOM")
    assert client.calls[1]["replay_id"] == STORED_REPLAY_ID
    assert (
        metrics.registry.get_sample_value("sf2loki_pubsub_replay_fallbacks_total", {"topic": TOPIC})
        is None
    )
    errors = [e for e in captured if e["log_level"] == "error"]
    assert errors, "the not-confirmed INVALID_ARGUMENT must still be logged at ERROR"
    assert "does not confirm" in errors[0]["event"]


@pytest.mark.asyncio
async def test_expired_replay_fallback_latest_on_matching_topic() -> None:
    """When expired_replay_fallback maps a topic glob to LATEST, an expired
    replay_id resubscribes at LATEST, logs ERROR noting the gap, and increments
    sf2loki_pubsub_replay_fallbacks."""
    cdc_topic = "/data/AccountChangeEvent"
    stored_b64 = base64.b64encode(STORED_REPLAY_ID).decode("ascii")
    state = FakeCheckpointStore({f"pubsub:{cdc_topic}": stored_b64})
    stop = asyncio.Event()
    client = ScriptedClient(
        [
            _rpc_error_with_trailer(
                grpc.StatusCode.INVALID_ARGUMENT,
                [("error-code", "sf.pubsub.fetch.replayid.corrupted")],
            ),
            [make_event(topic=cdc_topic, replay_id=REPLAY_ID_1)],
        ]
    )
    metrics = Metrics()
    src = PubSubSource(
        make_cfg(topics=[cdc_topic], expired_replay_fallback={"/data/*": "LATEST"}),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
        metrics=metrics,
    )

    with structlog.testing.capture_logs() as captured:
        entries = await collect_n(src, state, stop, n=1)

    assert len(entries) == 1
    assert client.calls[0]["replay_preset"] == preset_for("CUSTOM")
    assert client.calls[0]["replay_id"] == STORED_REPLAY_ID
    assert client.calls[1]["replay_preset"] == preset_for("LATEST")
    assert client.calls[1]["replay_id"] == b""
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_pubsub_replay_fallbacks_total", {"topic": cdc_topic}
        )
        == 1.0
    )
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_pubsub_stream_errors_total",
            {"topic": cdc_topic, "reason": "invalid_replay_id"},
        )
        == 1.0
    )
    errors = [e for e in captured if e["log_level"] == "error"]
    assert errors, "LATEST replay fallback must be logged at ERROR"
    assert errors[0]["fallback"] == "LATEST"
    assert "data gap" in errors[0]["event"]


@pytest.mark.asyncio
async def test_expired_replay_fallback_unmatched_topic_keeps_earliest_default() -> None:
    """Topics not matched by expired_replay_fallback stay on the EARLIEST default."""
    stored_b64 = base64.b64encode(STORED_REPLAY_ID).decode("ascii")
    state = FakeCheckpointStore({f"pubsub:{TOPIC}": stored_b64})
    stop = asyncio.Event()
    client = ScriptedClient(
        [
            _rpc_error_with_trailer(
                grpc.StatusCode.INVALID_ARGUMENT,
                [("error-code", "sf.pubsub.fetch.replayid.corrupted")],
            ),
            [make_event(topic=TOPIC, replay_id=REPLAY_ID_1)],
        ]
    )
    metrics = Metrics()
    src = PubSubSource(
        make_cfg(topics=[TOPIC], expired_replay_fallback={"/data/*": "LATEST"}),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
        metrics=metrics,
    )

    with structlog.testing.capture_logs() as captured:
        entries = await collect_n(src, state, stop, n=1)

    assert len(entries) == 1
    assert client.calls[1]["replay_preset"] == preset_for("EARLIEST")
    assert client.calls[1]["replay_id"] == b""
    assert (
        metrics.registry.get_sample_value("sf2loki_pubsub_replay_fallbacks_total", {"topic": TOPIC})
        == 1.0
    )
    errors = [e for e in captured if e["log_level"] == "error"]
    assert errors
    assert errors[0]["fallback"] == "EARLIEST"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("rules", "topic", "expected_preset"),
    [
        # Helm toYaml sorts map keys alphabetically, placing "*" before "/".
        # Exact topic matches must still beat "*" regardless of map key order.
        (
            {"*": "LATEST", "/event/LoginEventStream": "EARLIEST"},
            "/event/LoginEventStream",
            "EARLIEST",
        ),
        (
            {"*": "LATEST", "/event/LoginEventStream": "EARLIEST"},
            "/event/Custom__e",
            "LATEST",
        ),
        # Specific wildcard glob beats catch-all "*" even when "*" comes first.
        (
            {"*": "LATEST", "/event/*EventStream": "EARLIEST"},
            "/event/LoginEventStream",
            "EARLIEST",
        ),
        (
            {"*": "LATEST", "/event/*EventStream": "EARLIEST"},
            "/event/Custom__e",
            "LATEST",
        ),
        # Exact match beats a wildcard with the same literal prefix, even when listed second.
        (
            {"/event/LoginEventStream*": "LATEST", "/event/LoginEventStream": "EARLIEST"},
            "/event/LoginEventStream",
            "EARLIEST",
        ),
        # Multi-tier specificity: exact > narrower wildcard > catch-all "*".
        (
            {"*": "LATEST", "/event/*": "EARLIEST", "/event/Order_Shipped__e": "LATEST"},
            "/event/Order_Shipped__e",
            "LATEST",
        ),
        (
            {"*": "LATEST", "/event/*": "EARLIEST", "/event/Order_Shipped__e": "LATEST"},
            "/event/LoginEventStream",
            "EARLIEST",
        ),
        (
            {"*": "LATEST", "/event/*": "EARLIEST", "/event/Order_Shipped__e": "LATEST"},
            "/data/AccountChangeEvent",
            "LATEST",
        ),
        # Character class [...] counts as a wildcard, not literal characters.
        (
            {"/event/[LA]*": "LATEST", "/event/Login*": "EARLIEST"},
            "/event/LoginEventStream",
            "EARLIEST",
        ),
    ],
    ids=[
        "helm-sorted-exact-rtem-beats-star",
        "helm-sorted-star-catches-custom-pe",
        "helm-sorted-eventstream-glob-beats-star",
        "helm-sorted-star-catches-non-eventstream",
        "exact-beats-prefix-wildcard",
        "three-tier-exact-wins",
        "three-tier-narrow-glob-wins",
        "three-tier-star-wins",
        "literal-prefix-beats-char-class",
    ],
)
async def test_expired_replay_fallback_most_specific_glob_wins(
    rules: dict[str, str], topic: str, expected_preset: str
) -> None:
    """Most specific matching glob wins regardless of map key order (survives Helm toYaml)."""
    stored_b64 = base64.b64encode(STORED_REPLAY_ID).decode("ascii")
    state = FakeCheckpointStore({f"pubsub:{topic}": stored_b64})
    stop = asyncio.Event()
    client = ScriptedClient(
        [
            _rpc_error_with_trailer(
                grpc.StatusCode.INVALID_ARGUMENT,
                [("error-code", "sf.pubsub.fetch.replayid.corrupted")],
            ),
            [make_event(topic=topic, replay_id=REPLAY_ID_1)],
        ]
    )
    src = PubSubSource(
        make_cfg(topics=[topic], expired_replay_fallback=rules),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
    )

    entries = await collect_n(src, state, stop, n=1)

    assert len(entries) == 1
    assert client.calls[1]["replay_preset"] == preset_for(expected_preset)
    assert client.calls[1]["replay_id"] == b""


@pytest.mark.asyncio
async def test_trailer_not_confirming_corruption_still_keeps_position_with_latest_fallback() -> (
    None
):
    """An unconfirmed INVALID_ARGUMENT trailer must still keep CUSTOM + replay_id
    even when expired_replay_fallback maps the topic to LATEST."""
    cdc_topic = "/data/AccountChangeEvent"
    stored_b64 = base64.b64encode(STORED_REPLAY_ID).decode("ascii")
    state = FakeCheckpointStore({f"pubsub:{cdc_topic}": stored_b64})
    stop = asyncio.Event()
    client = ScriptedClient(
        [
            _rpc_error_with_trailer(
                grpc.StatusCode.INVALID_ARGUMENT,
                [("error-message", "num_requested must be positive")],
            ),
            [make_event(topic=cdc_topic, replay_id=REPLAY_ID_1)],
        ]
    )
    metrics = Metrics()
    src = PubSubSource(
        make_cfg(topics=[cdc_topic], expired_replay_fallback={"*": "LATEST"}),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
        metrics=metrics,
    )

    with structlog.testing.capture_logs() as captured:
        entries = await collect_n(src, state, stop, n=1)

    assert len(entries) == 1
    assert client.calls[1]["replay_preset"] == preset_for("CUSTOM")
    assert client.calls[1]["replay_id"] == STORED_REPLAY_ID
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_pubsub_replay_fallbacks_total", {"topic": cdc_topic}
        )
        is None
    )
    errors = [e for e in captured if e["log_level"] == "error"]
    assert errors
    assert "does not confirm" in errors[0]["event"]


# ---------------------------------------------------------------------------
# Bridge queue byte budget (issue #56)
# ---------------------------------------------------------------------------


def _make_entry(line: str, key: str = TOPIC) -> LogEntry:
    return LogEntry(
        timestamp=datetime.now(UTC),
        labels={},
        line=line,
        structured_metadata={},
        checkpoint=CheckpointToken(key=f"pubsub:{key}", value="v"),
    )


def _make_checkpoint_only_entry(key: str = TOPIC) -> LogEntry:
    return LogEntry(
        timestamp=datetime.now(UTC),
        labels={},
        line="",
        structured_metadata={},
        checkpoint=CheckpointToken(key=f"pubsub:{key}", value="v"),
        checkpoint_only=True,
    )


def test_pubsub_source_accepts_bridge_max_bytes_kwarg() -> None:
    """PubSubSource's ctor accepts bridge_max_bytes (default 0 = disabled, #56)."""
    src = PubSubSource(make_cfg(), FakePubSubClient({}), sm_fields=[], bridge_max_bytes=1024)
    assert src._bridge_max_bytes == 1024
    assert PubSubSource(make_cfg(), FakePubSubClient({}), sm_fields=[])._bridge_max_bytes == 0


@pytest.mark.asyncio
async def test_bridge_charge_blocks_until_release_frees_budget() -> None:
    """A producer blocks at budget until a release frees enough headroom.

    Admit while under budget, so one oversized entry does not deadlock the queue.
    """
    bridge = _Bridge(maxsize=1, max_bytes=100)
    big = _make_entry("x" * 200)  # cost > budget alone — still admitted (first charge).
    await asyncio.wait_for(bridge.charge(big), timeout=1.0)

    small = _make_entry("y")
    blocked = asyncio.create_task(bridge.charge(small))
    # No external signal marks "the task reached the blocking wait_for" (it's the
    # thing under test), so give it a bounded number of scheduler turns instead of
    # a real-time sleep — deterministic regardless of CPU speed/load, since it
    # depends on event-loop turns rather than wall-clock time.
    for _ in range(50):
        if blocked.done():
            break
        await asyncio.sleep(0)
    assert not blocked.done(), "producer should block while over budget"

    await bridge.release(big)
    await asyncio.wait_for(blocked, timeout=1.0)


@pytest.mark.asyncio
async def test_bridge_charge_disabled_when_budget_zero() -> None:
    """bridge_max_bytes=0 (the default) disables byte accounting entirely."""
    bridge = _Bridge(maxsize=1, max_bytes=0)
    big = _make_entry("x" * 10_000)
    # Never blocks, regardless of size, with no prior release.
    await asyncio.wait_for(bridge.charge(big), timeout=0.1)
    await asyncio.wait_for(bridge.charge(big), timeout=0.1)


@pytest.mark.asyncio
async def test_checkpoint_only_and_sentinel_entries_bypass_byte_budget() -> None:
    """Keepalive/dropped/sampled-out (checkpoint_only) entries and the queue
    sentinel are free — they must never block on, or count against, the
    bridge byte budget (mirrors the pipeline's own _entry_cost exemption)."""
    bridge = _Bridge(maxsize=1, max_bytes=1)
    await asyncio.wait_for(bridge.charge(_make_checkpoint_only_entry()), timeout=0.1)
    await asyncio.wait_for(bridge.charge(None), timeout=0.1)
    assert bridge.queued_bytes == 0


@pytest.mark.asyncio
async def test_bridge_max_bytes_end_to_end_does_not_lose_or_hang() -> None:
    """A small bridge_max_bytes still delivers every event through events() —
    it throttles, it never drops or hangs (#56)."""
    events = [make_event(replay_id=bytes([i])) for i in range(5)]
    stop = asyncio.Event()
    client = FakePubSubClient({TOPIC: events}, stop_after_first=stop)
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        client,
        sm_fields=[],
        reconnect_backoff=0.01,
        bridge_max_bytes=1,  # smaller than a single entry — forces one-at-a-time
    )
    state = FakeCheckpointStore()

    entries = await collect_n(src, state, stop, n=5)
    assert len(entries) == 5


@pytest.mark.asyncio
async def test_cancelled_bridge_put_returns_only_the_unqueued_charge(wait_until: WaitUntil) -> None:
    bridge = _Bridge(maxsize=1, max_bytes=1024)
    queued = _make_entry("queued")
    await bridge.enqueue(queued)
    queued_bytes = bridge.queued_bytes
    async with asyncio.TaskGroup() as tasks:
        put = tasks.create_task(bridge.enqueue(_make_entry("never queued")))
        await wait_until(lambda: bridge.queued_bytes > queued_bytes)
        put.cancel()
        with pytest.raises(asyncio.CancelledError):
            await put
    assert bridge.queued_bytes == queued_bytes
    assert bridge.queue.get_nowait() is queued
    assert bridge.queue.empty()


# ---------------------------------------------------------------------------
# PubSubClient: decode_errors topic label + stuck-topic detection (issue #43)
# ---------------------------------------------------------------------------

_STALL_SCHEMA: dict[str, object] = {
    "type": "record",
    "name": "T",
    "fields": [{"name": "Id", "type": "string"}],
}
_STALL_SCHEMA_ID = "stall-schema"
_STALL_SCHEMA_JSON = json.dumps(_STALL_SCHEMA)


class _FakeTokenProvider:
    """Minimal stub satisfying TokenProvider's async interface."""

    def __init__(self) -> None:
        self._token = AccessToken(
            value="tok-test",
            instance_url="https://test.salesforce.com",
            expires_at=datetime(2099, 1, 1, tzinfo=UTC),
        )

    async def token(self) -> AccessToken:
        return self._token

    async def org_id(self) -> str:
        return "00Dtest000org"

    def invalidate(self) -> None:
        pass


def _pubsub_cfg() -> PubSubConfig:
    return PubSubConfig(
        enabled=True,
        endpoint="ignored-in-tests",
        default_num_requested=10,
        replay_preset="LATEST",
        topics=["/event/StallEventStream"],
    )


class _AllBadBatchesServicer(pb_grpc.PubSubServicer):
    """Yields N FetchResponses, each with one undecodable event, then closes."""

    def __init__(self, n_batches: int) -> None:
        self._n_batches = n_batches

    async def GetSchema(
        self, request: pb.SchemaRequest, context: grpc.aio.ServicerContext[Any, Any]
    ) -> pb.SchemaInfo:
        return pb.SchemaInfo(schema_json=_STALL_SCHEMA_JSON, schema_id=request.schema_id)

    async def Subscribe(  # type: ignore[override]
        self,
        request_iterator: AsyncIterator[pb.FetchRequest],
        context: grpc.aio.ServicerContext[Any, Any],
    ) -> AsyncIterator[pb.FetchResponse]:
        sent = 0
        async for _req in request_iterator:
            if sent >= self._n_batches:
                return
            sent += 1
            yield pb.FetchResponse(
                events=[
                    pb.ConsumerEvent(
                        event=pb.ProducerEvent(
                            id=f"evt-{sent}",
                            schema_id=_STALL_SCHEMA_ID,
                            payload=b"\xff\xff\xff not valid avro",
                        ),
                        replay_id=bytes([sent]),
                    )
                ],
                latest_replay_id=bytes([sent]),
                rpc_id=f"rpc-{sent}",
                pending_num_requested=5,
            )


class _SchemaFetchAlwaysFailsServicer(pb_grpc.PubSubServicer):
    """GetSchema always aborts; Subscribe delivers one event per call."""

    async def GetSchema(
        self, request: pb.SchemaRequest, context: grpc.aio.ServicerContext[Any, Any]
    ) -> pb.SchemaInfo:
        await context.abort(grpc.StatusCode.UNAVAILABLE, "schema registry down")
        return pb.SchemaInfo()  # pragma: no cover - abort() never returns

    async def Subscribe(  # type: ignore[override]
        self,
        request_iterator: AsyncIterator[pb.FetchRequest],
        context: grpc.aio.ServicerContext[Any, Any],
    ) -> AsyncIterator[pb.FetchResponse]:
        async for _req in request_iterator:
            yield pb.FetchResponse(
                events=[
                    pb.ConsumerEvent(
                        event=pb.ProducerEvent(
                            id="evt-1", schema_id=_STALL_SCHEMA_ID, payload=b"irrelevant"
                        ),
                        replay_id=b"\x01",
                    )
                ],
                latest_replay_id=b"\x01",
                rpc_id="rpc-1",
                pending_num_requested=5,
            )
            return


async def _make_pubsub_client(
    servicer: pb_grpc.PubSubServicer, metrics: Metrics | None = None
) -> tuple[grpc.aio.Server, PubSubClient]:
    server: grpc.aio.Server = grpc.aio.server()
    pb_grpc.add_PubSubServicer_to_server(servicer, server)
    port: int = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    channel: grpc.aio.Channel = grpc.aio.insecure_channel(f"127.0.0.1:{port}")
    client = PubSubClient(_pubsub_cfg(), _FakeTokenProvider(), channel=channel, metrics=metrics)
    return server, client


@pytest.mark.asyncio
async def test_decode_errors_metric_carries_topic_label() -> None:
    """decode_errors is labeled by topic (#43) — without it you can't tell
    which topic is losing events."""
    servicer = _AllBadBatchesServicer(n_batches=1)
    metrics = Metrics()
    server, client = await _make_pubsub_client(servicer, metrics)
    topic = "/event/StallEventStream"

    try:
        async for _ in client.subscribe(topic, replay_preset=pb.LATEST):
            pass
        val = metrics.registry.get_sample_value(
            "sf2loki_decode_errors_total", {"reason": "EOFError", "topic": topic}
        )
        assert val == 1.0
    finally:
        await server.stop(None)
        await client.aclose()


@pytest.mark.asyncio
async def test_consecutive_all_failed_batches_flag_decode_stall() -> None:
    """N consecutive batches at 100% decode failure on one topic is a distinct
    stalled state (#43): pubsub_decode_stalls fires + an ERROR log, once the
    threshold is reached — not before."""
    servicer = _AllBadBatchesServicer(n_batches=3)
    metrics = Metrics()
    server, client = await _make_pubsub_client(servicer, metrics)
    topic = "/event/StallEventStream"

    try:
        with structlog.testing.capture_logs() as captured:
            async for _ in client.subscribe(topic, replay_preset=pb.LATEST):
                pass
        val = metrics.registry.get_sample_value(
            "sf2loki_pubsub_decode_stalls_total", {"topic": topic}
        )
        assert val == 1.0
        errors = [e for e in captured if e["log_level"] == "error" and "stuck" in e["event"]]
        assert errors, "a stuck topic must be logged at ERROR"
    finally:
        await server.stop(None)
        await client.aclose()


@pytest.mark.asyncio
async def test_fewer_than_threshold_failed_batches_does_not_flag_stall() -> None:
    """Below the consecutive-failure threshold, no stall is flagged — a single
    bad batch (or two) must not false-positive."""
    servicer = _AllBadBatchesServicer(n_batches=2)
    metrics = Metrics()
    server, client = await _make_pubsub_client(servicer, metrics)
    topic = "/event/StallEventStream"

    try:
        async for _ in client.subscribe(topic, replay_preset=pb.LATEST):
            pass
        assert (
            metrics.registry.get_sample_value(
                "sf2loki_pubsub_decode_stalls_total", {"topic": topic}
            )
            is None
        )
    finally:
        await server.stop(None)
        await client.aclose()


@pytest.mark.asyncio
async def test_repeated_schema_fetch_failures_across_reconnects_flag_stall() -> None:
    """M consecutive schema-fetch failures on one topic — even across SEPARATE
    subscribe() calls (reconnects), since a SchemaFetchError ends the current
    call — is a distinct stuck state (#43), not indistinguishable from healthy
    reconnect churn (which only increments pubsub_reconnects, owned by the
    source, not this client)."""
    servicer = _SchemaFetchAlwaysFailsServicer()
    metrics = Metrics()
    server, client = await _make_pubsub_client(servicer, metrics)
    topic = "/event/StallEventStream"

    try:
        for _ in range(3):
            with pytest.raises(SchemaFetchError):
                async for _ in client.subscribe(topic, replay_preset=pb.LATEST):
                    pass
        val = metrics.registry.get_sample_value(
            "sf2loki_pubsub_decode_stalls_total", {"topic": topic}
        )
        assert val == 1.0
    finally:
        await server.stop(None)
        await client.aclose()


# ---------------------------------------------------------------------------
# Delivery-limit error handling and per-topic freshness signal (#692)
# ---------------------------------------------------------------------------


def _delivery_limit_error() -> grpc.aio.AioRpcError:
    """Build Salesforce's RESOURCE_EXHAUSTED event delivery-limit AioRpcError."""
    return grpc.aio.AioRpcError(
        grpc.StatusCode.RESOURCE_EXHAUSTED,
        grpc.aio.Metadata(),
        grpc.aio.Metadata(
            ("error-code", "sfdc.platform.eventbus.grpc.subscription.limit.exceeded")
        ),
        "You have exceeded the event delivery limit for your org",
        "",
    )


@pytest.mark.asyncio
async def test_delivery_limit_error_logs_error_counts_metric_and_backs_off_in_minutes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Delivery-limit RESOURCE_EXHAUSTED logs ERROR, counts the bounded reason,
    backs off in minutes (not 30s), and resets after a healthy connection."""
    stop = asyncio.Event()
    sleeps: list[float] = []
    client = ScriptedClient(
        [
            _delivery_limit_error(),
            _delivery_limit_error(),
            [make_event(replay_id=REPLAY_ID_1), _delivery_limit_error()],
        ]
    )
    metrics = Metrics()
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
        max_backoff=30.0,
        metrics=metrics.for_org("prod"),
    )

    async def fake_sleep(stop_ev: asyncio.Event, delay: float) -> bool:
        sleeps.append(delay)
        if len(sleeps) >= 3:
            stop_ev.set()
            return True
        return False

    monkeypatch.setattr(src, "_sleep_or_stop", fake_sleep)
    state = FakeCheckpointStore()
    entries: list[LogEntry] = []

    async def consume() -> None:
        async for entry in src.events(state, stop):
            entries.append(entry)

    with structlog.testing.capture_logs() as captured:
        await asyncio.wait_for(consume(), timeout=5.0)

    assert len(entries) == 1
    assert len(sleeps) == 3
    assert sleeps[0] >= 300.0, f"delivery-limit backoff must be minutes, got {sleeps[0]}s"
    assert sleeps[1] > sleeps[0], "consecutive delivery-limit errors must increase backoff"
    assert sleeps[2] == pytest.approx(sleeps[0]), (
        "delivery-limit backoff must reset after a healthy event"
    )

    errors = [e for e in captured if e["log_level"] == "error" and "delivery limit" in e["event"]]
    assert len(errors) == 3
    assert all(e["topic"] == TOPIC and e["backoff"] >= 300.0 for e in errors)

    val = metrics.registry.get_sample_value(
        "sf2loki_pubsub_stream_errors_total",
        {"topic": TOPIC, "reason": "delivery_limit_exceeded", "org": "prod"},
    )
    assert val == 3.0


@pytest.mark.asyncio
async def test_delivery_limit_backoff_wakes_immediately_on_stop(wait_until: WaitUntil) -> None:
    """A 5-minute delivery-limit backoff still wakes promptly when stop fires."""
    stop = asyncio.Event()
    client = ScriptedClient([_delivery_limit_error()])
    metrics = Metrics()
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
        metrics=metrics,
    )
    state = FakeCheckpointStore()

    async def consume() -> None:
        async for _ in src.events(state, stop):
            pass

    task = asyncio.create_task(consume())
    await wait_until(
        lambda: (
            metrics.registry.get_sample_value(
                "sf2loki_pubsub_stream_errors_total",
                {"topic": TOPIC, "reason": "delivery_limit_exceeded"},
            )
            == 1.0
        )
    )
    stop.set()
    await asyncio.wait_for(task, timeout=1.0)


@pytest.mark.asyncio
async def test_other_resource_exhausted_without_delivery_limit_trailer_uses_normal_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unrelated RESOURCE_EXHAUSTED errors do not trigger delivery-limit classification."""
    stop = asyncio.Event()
    sleeps: list[float] = []
    other_err = _rpc_error_with_trailer(
        grpc.StatusCode.RESOURCE_EXHAUSTED,
        [("error-code", "other.grpc.limit")],
    )
    client = ScriptedClient([other_err])
    metrics = Metrics()
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
        metrics=metrics,
    )

    async def fake_sleep(stop_ev: asyncio.Event, delay: float) -> bool:
        sleeps.append(delay)
        stop_ev.set()
        return True

    monkeypatch.setattr(src, "_sleep_or_stop", fake_sleep)
    state = FakeCheckpointStore()

    with structlog.testing.capture_logs() as captured:
        async for _ in src.events(state, stop):
            pass

    assert sleeps == [pytest.approx(0.01)]
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_pubsub_stream_errors_total",
            {"topic": TOPIC, "reason": "delivery_limit_exceeded"},
        )
        is None
    )
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_pubsub_stream_errors_total",
            {"topic": TOPIC, "reason": "grpc_error"},
        )
        == 1.0
    )
    assert any(
        e["log_level"] == "warning" and e["event"] == "pubsub stream error" for e in captured
    )


@pytest.mark.asyncio
async def test_unchanged_keepalive_advances_freshness_without_enqueuing_checkpoint(
    wait_until: WaitUntil,
) -> None:
    """Keepalives with an unchanged replay_id still advance the freshness timestamp
    for a quiet healthy topic, without enqueuing duplicate checkpoints."""
    stop = asyncio.Event()
    send_second_keepalive = asyncio.Event()
    keepalive_id = b"\x00\x05"

    class QuietKeepaliveClient:
        async def subscribe(
            self,
            topic: str,
            *,
            replay_preset: int,
            replay_id: bytes = b"",
            num_requested: int | None = None,
        ) -> AsyncIterator[DecodedEvent | KeepaliveEvent]:
            yield KeepaliveEvent(topic=topic, latest_replay_id=keepalive_id)
            await send_second_keepalive.wait()
            yield KeepaliveEvent(topic=topic, latest_replay_id=keepalive_id)
            await asyncio.Event().wait()

        async def aclose(self) -> None:
            pass

    metrics = Metrics()
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        QuietKeepaliveClient(),  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
        metrics=metrics,
    )
    state = FakeCheckpointStore()
    entries: list[LogEntry] = []
    before = time.time()

    def freshness() -> float | None:
        return metrics.registry.get_sample_value(
            "io.m7kni.exporter.collector.last_success.timestamp",
            {"io.m7kni.exporter.collector.name": "pubsub", "topic": TOPIC},
        )

    async def consume() -> None:
        async for entry in src.events(state, stop):
            entries.append(entry)

    task = asyncio.create_task(consume())
    try:
        await wait_until(lambda: len(entries) == 1)
        first_ts = freshness()
        assert first_ts is not None and first_ts >= before
        assert (
            metrics.registry.get_sample_value("sf2loki_pubsub_stream_up", {"topic": TOPIC}) == 1.0
        )

        await asyncio.sleep(0.02)
        send_second_keepalive.set()
        await wait_until(lambda: (ts := freshness()) is not None and ts > first_ts)
    finally:
        stop.set()
        await asyncio.wait_for(task, timeout=5.0)

    assert len(entries) == 1, "unchanged keepalive must not emit a duplicate checkpoint entry"


@pytest.mark.asyncio
async def test_startup_failing_topic_emits_down_and_no_freshness(
    wait_until: WaitUntil,
) -> None:
    """A topic that fails from its very first Subscribe emits stream_up=0 and
    reports no last success, because it has never had one."""
    stop = asyncio.Event()
    client = ScriptedClient([_delivery_limit_error()])
    metrics = Metrics()
    src = PubSubSource(
        make_cfg(topics=[TOPIC]),
        client,  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
        metrics=metrics.for_org("emea"),
    )
    state = FakeCheckpointStore()

    async def consume() -> None:
        async for _ in src.events(state, stop):
            pass

    task = asyncio.create_task(consume())
    try:
        await wait_until(
            lambda: (
                metrics.registry.get_sample_value(
                    "sf2loki_pubsub_stream_errors_total",
                    {"topic": TOPIC, "reason": "delivery_limit_exceeded", "org": "emea"},
                )
                == 1.0
            )
        )
        assert (
            metrics.registry.get_sample_value(
                "sf2loki_pubsub_stream_up", {"topic": TOPIC, "org": "emea"}
            )
            == 0.0
        )
        assert (
            metrics.registry.get_sample_value(
                "io.m7kni.exporter.collector.last_success.timestamp",
                {"io.m7kni.exporter.collector.name": "pubsub", "topic": TOPIC, "org": "emea"},
            )
            is None
        )
    finally:
        stop.set()
        await asyncio.wait_for(task, timeout=5.0)


@pytest.mark.asyncio
@pytest.mark.parametrize("omit_nulls", [False, True])
async def test_pubsub_omit_nulls_controls_null_keys_without_affecting_metadata(
    omit_nulls: bool,
) -> None:
    """omit_nulls=True strips None keys from JSON lines while keeping metadata and level intact."""
    channel = "/event/NebulaErrors__chn"
    ev = DecodedEvent(
        topic=channel,
        replay_id=REPLAY_ID_1,
        schema_id="schema1",
        payload={
            "CreatedDate": EPOCH_MS,
            "LoggingLevel__c": "ERROR",
            "Message__c": "boom",
            "TransactionId__c": "tx-1",
            "StackTrace__c": None,
            "UnusedField__c": None,
        },
    )
    cfg = PubSubConfig(
        replay_preset="LATEST",
        topics=[channel],
        omit_nulls=omit_nulls,
        level_field="LoggingLevel__c",
    )
    stop = asyncio.Event()
    src = PubSubSource(
        cfg,
        FakePubSubClient({channel: [ev]}, stop_after_first=stop),  # type: ignore[arg-type]
        sm_fields=["TransactionId__c", "LoggingLevel__c", "StackTrace__c"],
        reconnect_backoff=0.01,
    )
    entries = await collect_n(src, FakeCheckpointStore(), stop, 1)
    assert len(entries) == 1
    body = json.loads(entries[0].line)
    assert body["Message__c"] == "boom"
    assert ("UnusedField__c" in body) is (not omit_nulls)
    assert ("StackTrace__c" in body) is (not omit_nulls)
    assert entries[0].structured_metadata == {
        "TransactionId__c": "tx-1",
        "LoggingLevel__c": "ERROR",
        "level": "error",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("raw_level", "expected_level"),
    [
        ("DEBUG", "debug"),
        ("INFO", "info"),
        ("WARN", "warn"),
        ("ERROR", "error"),
        ("FATAL", "error"),
    ],
)
async def test_pubsub_level_field_maps_custom_levels(raw_level: str, expected_level: str) -> None:
    channel = "/event/NebulaErrors__chn"
    ev = DecodedEvent(
        topic=channel,
        replay_id=REPLAY_ID_1,
        schema_id="schema1",
        payload={
            "CreatedDate": EPOCH_MS,
            "LoggingLevel__c": raw_level,
            "Message__c": "msg",
        },
    )
    cfg = PubSubConfig(
        replay_preset="LATEST",
        topics=[channel],
        level_field="LoggingLevel__c",
    )
    stop = asyncio.Event()
    src = PubSubSource(
        cfg,
        FakePubSubClient({channel: [ev]}, stop_after_first=stop),  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
    )
    entries = await collect_n(src, FakeCheckpointStore(), stop, 1)
    assert len(entries) == 1
    assert entries[0].structured_metadata["level"] == expected_level


@pytest.mark.asyncio
async def test_pubsub_level_field_falls_back_on_rtem_events_lacking_field() -> None:
    """When level_field is configured globally, RTEM topics without it fall back cleanly."""
    rtem_topic = "/event/LoginEventStream"
    ev_plain = DecodedEvent(
        topic=rtem_topic,
        replay_id=REPLAY_ID_1,
        schema_id="schema1",
        payload={"EventDate": EPOCH_MS, "UserId": "005000000000001"},
    )
    ev_failed = DecodedEvent(
        topic=rtem_topic,
        replay_id=REPLAY_ID_2,
        schema_id="schema1",
        payload={"EventDate": EPOCH_MS, "UserId": "005000000000001", "Status": "Failed"},
    )
    cfg = PubSubConfig(
        replay_preset="LATEST",
        topics=[rtem_topic],
        level_field="LoggingLevel__c",
    )
    stop = asyncio.Event()
    src = PubSubSource(
        cfg,
        FakePubSubClient({rtem_topic: [ev_plain, ev_failed]}, stop_after_first=stop),  # type: ignore[arg-type]
        sm_fields=[],
        reconnect_backoff=0.01,
    )
    entries = await collect_n(src, FakeCheckpointStore(), stop, 2)
    assert [e.structured_metadata["level"] for e in entries] == ["info", "warn"]
