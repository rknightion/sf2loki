"""Managed Pub/Sub subscriptions (#309): the server-side cursor advances only on delivery.

These run the real PubSubSource and Pipeline against a fake ManagedSubscribe
stream and a fake sink, and observe the commit requests each stream
connection receives.
"""

from __future__ import annotations

import asyncio
import base64
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Self

import cramjam
import grpc
import grpc.aio
import httpx
import pytest
import structlog.testing

from sf2loki.app import Pipeline
from sf2loki.config import EgressConfig, LokiBatchConfig, LokiConfig, PubSubConfig
from sf2loki.egress import EgressGovernor
from sf2loki.model import Batch, CheckpointToken, LogEntry
from sf2loki.obs.metrics import Metrics
from sf2loki.salesforce.pubsub_client import (
    DecodedEvent,
    KeepaliveEvent,
    ManagedCommits,
    UndecodableEvent,
)
from sf2loki.sinks.base import PermanentSinkError, Sink
from sf2loki.sinks.loki.fanout import FanOutSink
from sf2loki.sinks.loki.sink import LokiSink
from sf2loki.sources.managed_cursor import ManagedCommitRouter
from sf2loki.sources.pubsub_source import PubSubSource

WaitUntil = Callable[..., Awaitable[None]]

MANAGED = "/event/Order__e"
UNMANAGED = "/event/Audit__e"
EPOCH_MS = int(datetime(2026, 1, 15, 12, 0, 0, tzinfo=UTC).timestamp() * 1000)
A, B, C, K = b"\x00\x0a", b"\x00\x0b", b"\x00\x0c", b"\x00\x0f"
K2 = b"\x00\x10"

type ScriptItem = DecodedEvent | KeepaliveEvent | UndecodableEvent | Exception | asyncio.Event


def event(replay_id: bytes, topic: str = MANAGED) -> DecodedEvent:
    return DecodedEvent(
        topic=topic,
        replay_id=replay_id,
        schema_id="schema-1",
        payload={"EventDate": EPOCH_MS, "Id": replay_id.hex()},
    )


def cfg(topics: list[str] | None = None) -> PubSubConfig:
    return PubSubConfig(
        replay_preset="LATEST",
        topics=topics or [MANAGED],
        managed_subscriptions=[{"topic": MANAGED, "developer_name": "sf2loki_orders"}],
    )


@dataclass
class Connection:
    """One fake ManagedSubscribe stream and the commits written to it."""

    developer_name: str | None
    commits: list[bytes] = field(default_factory=list)
    closed: bool = False


class FakeManagedClient:
    """Plays one script per connection; each stream stays open after its script.

    An asyncio.Event in a script pauses the stream until it is set, and an
    Exception ends the connection with that error. Commits are recorded per
    connection, the way the real client writes them on its own stream.
    """

    def __init__(
        self,
        scripts: list[list[ScriptItem]],
        unmanaged: dict[str, list[DecodedEvent]] | None = None,
    ) -> None:
        self._scripts = scripts
        self._unmanaged = unmanaged or {}
        self.connections: list[Connection] = []

    async def managed_subscribe(
        self,
        topic: str,
        *,
        developer_name: str | None = None,
        subscription_id: str | None = None,
        commits: ManagedCommits,
        num_requested: int | None = None,
    ) -> AsyncIterator[DecodedEvent | KeepaliveEvent | UndecodableEvent]:
        index = len(self.connections)
        conn = Connection(developer_name)
        self.connections.append(conn)

        async def write_commits() -> None:
            while (replay_id := await commits.next_commit()) is not None:
                conn.commits.append(replay_id)

        writer = asyncio.create_task(write_commits())
        try:
            for item in self._scripts[index] if index < len(self._scripts) else []:
                if isinstance(item, asyncio.Event):
                    await item.wait()
                elif isinstance(item, Exception):
                    raise item
                else:
                    yield item
            await asyncio.Event().wait()  # open until the source closes it
        finally:
            conn.closed = True
            writer.cancel()
            await asyncio.gather(writer, return_exceptions=True)

    async def subscribe(
        self, topic: str, **_options: object
    ) -> AsyncIterator[DecodedEvent | KeepaliveEvent]:
        for item in self._unmanaged.get(topic, []):
            yield item
        await asyncio.Event().wait()

    async def aclose(self) -> None:
        pass


def replay_of(entry: LogEntry) -> bytes:
    return bytes.fromhex(json.loads(entry.line)["Id"])


class GatedSink:
    """Records pushed replay ids; can hold a record at a gate or reject it."""

    def __init__(
        self,
        gates: dict[bytes, asyncio.Event] | None = None,
        reject: frozenset[bytes] = frozenset(),
    ) -> None:
        self.gates = gates or {}
        self.reject = reject
        self.entered: list[bytes] = []
        self.pushed: list[bytes] = []

    async def push(self, batch: Batch) -> None:
        ids = [replay_of(entry) for entry in batch.entries]
        self.entered.extend(ids)
        for replay_id in ids:
            gate = self.gates.get(replay_id)
            if gate is not None:
                await gate.wait()
        if self.reject.intersection(ids):
            raise PermanentSinkError("rejected by the fake sink")
        self.pushed.extend(ids)

    async def aclose(self) -> None:
        pass


class ConfirmingArchive:
    async def push(self, batch: Batch) -> None:
        pass

    async def aclose(self) -> None:
        pass


class FailingArchive:
    """An archive whose write is never confirmed."""

    async def push(self, batch: Batch) -> None:
        raise PermanentSinkError("archive write failed")

    async def aclose(self) -> None:
        pass


class RecordingStore:
    def __init__(self) -> None:
        self.data: dict[str, str] = {}
        self.loaded: list[str] = []

    async def load(self, key: str) -> str | None:
        self.loaded.append(key)
        return self.data.get(key)

    async def commit(self, key: str, value: str) -> None:
        self.data[key] = value


class FakeSleep:
    """A fake clock for the held-cursor reconnect wait: it never sleeps for real.

    Each call records the delay it was asked for and blocks until the test
    calls :meth:`advance`.
    """

    def __init__(self) -> None:
        self.requested: list[float] = []
        self._waiting: list[asyncio.Event] = []

    async def __call__(self, delay: float) -> None:
        self.requested.append(delay)
        elapsed = asyncio.Event()
        self._waiting.append(elapsed)
        await elapsed.wait()

    def advance(self) -> None:
        """Let every pending wait elapse."""
        for elapsed in self._waiting:
            elapsed.set()
        self._waiting.clear()


class Harness:
    def __init__(
        self,
        client: FakeManagedClient,
        sink: GatedSink,
        *,
        config: PubSubConfig | None = None,
        archive: ConfirmingArchive | FailingArchive | None = None,
        daily_byte_budget: int | None = None,
        batch_entries: int = 1,
        **source_options: object,
    ) -> None:
        self.metrics = Metrics()
        self.store = RecordingStore()
        governor = (
            EgressGovernor(
                EgressConfig(daily_byte_budget=daily_byte_budget, budget_action="drop"),
                state=self.store,
                metrics=self.metrics,
            )
            if daily_byte_budget is not None
            else None
        )
        self.stop = asyncio.Event()
        router = ManagedCommitRouter()
        source = PubSubSource(
            config or cfg(),
            client,  # type: ignore[arg-type]  # Structural fake of PubSubClient.
            sm_fields=[],
            reconnect_backoff=0.01,
            metrics=self.metrics,
            managed_commits=router,
            **source_options,  # type: ignore[arg-type]  # Per-test PubSubSource options.
        )
        # A batch of one flushes each entry alone; a larger batch flushes when
        # full (the long interval keeps the timer out of it).
        flush_interval = timedelta(milliseconds=10 if batch_entries == 1 else 5000)
        self.pipeline = Pipeline(
            sources=[source],
            sink=sink,
            state=self.store,
            batch=LokiBatchConfig(max_entries=batch_entries, flush_interval=flush_interval),
            metrics=self.metrics,
            archive=archive,
            archive_on_error="drop",
            governor=governor,
            managed_commits=router,
        )
        self.task: asyncio.Task[None] | None = None

    async def __aenter__(self) -> Self:
        self.task = asyncio.create_task(self.pipeline.run(self.stop))
        return self

    async def __aexit__(self, *exc: object) -> None:
        self.stop.set()
        assert self.task is not None
        await asyncio.wait_for(self.task, timeout=5)

    def held(self, reason: str) -> float | None:
        return self.metrics.registry.get_sample_value(
            "sf2loki_pubsub_managed_held_total", {"topic": MANAGED, "reason": reason}
        )


@pytest.mark.asyncio
async def test_commit_waits_for_the_sink_to_acknowledge(wait_until: WaitUntil) -> None:
    release = asyncio.Event()
    client = FakeManagedClient([[event(A)]])
    sink = GatedSink(gates={A: release})
    async with Harness(client, sink) as harness:
        await wait_until(lambda: sink.entered == [A])
        conn = client.connections[0]
        assert conn.commits == [], "committed before the sink acknowledged the record"
        release.set()
        await wait_until(lambda: conn.commits == [A])
        assert conn.developer_name == "sf2loki_orders"
    assert harness.store.data == {}, "a managed cursor must never reach the CheckpointStore"
    assert harness.store.loaded == [], "a managed topic loads no local checkpoint"


@pytest.mark.asyncio
async def test_dropped_record_holds_the_cursor(wait_until: WaitUntil) -> None:
    # B is permanently rejected: neither B nor anything after it may commit on
    # this connection, including a later delivered record and a keepalive.
    client = FakeManagedClient([[event(A), event(B), event(C), KeepaliveEvent(MANAGED, K)]])
    sink = GatedSink(reject=frozenset({B}))
    async with Harness(client, sink) as harness:
        await wait_until(lambda: sink.pushed == [A, C])
        await wait_until(lambda: client.connections[0].commits == [A])
        await wait_until(lambda: harness.held("dropped") == 1)
        assert client.connections[0].commits == [A]


@pytest.mark.asyncio
async def test_over_budget_drop_holds_the_cursor(wait_until: WaitUntil) -> None:
    client = FakeManagedClient([[event(A)]])
    sink = GatedSink()
    async with Harness(client, sink, daily_byte_budget=1) as harness:
        await wait_until(lambda: harness.held("dropped") == 1)
        assert sink.entered == []
        assert client.connections[0].commits == []


@pytest.mark.asyncio
async def test_archived_record_counts_as_delivered(wait_until: WaitUntil) -> None:
    client = FakeManagedClient([[event(A), event(B), event(C)]])
    sink = GatedSink(reject=frozenset({B}))
    async with Harness(client, sink, archive=ConfirmingArchive()) as harness:
        await wait_until(lambda: sink.pushed == [A, C])
        await wait_until(lambda: client.connections[0].commits[-1:] == [C])
        assert harness.held("dropped") is None


@pytest.mark.asyncio
async def test_unconfirmed_archive_and_failed_loki_hold_the_cursor(wait_until: WaitUntil) -> None:
    # on_error: drop lets the batch continue to Loki after the archive write
    # failed. B is then rejected permanently, so neither store holds it.
    client = FakeManagedClient([[event(A), event(B), event(C)]])
    sink = GatedSink(reject=frozenset({B}))
    async with Harness(client, sink, archive=FailingArchive()) as harness:
        await wait_until(lambda: sink.pushed == [A, C])
        await wait_until(lambda: harness.held("dropped") == 1)
        assert client.connections[0].commits == [A], "committed past B, which no store holds"


@pytest.mark.asyncio
async def test_undecodable_record_holds_the_cursor(wait_until: WaitUntil) -> None:
    client = FakeManagedClient([[event(A), UndecodableEvent(MANAGED, B), event(C)]])
    sink = GatedSink()
    async with Harness(client, sink) as harness:
        await wait_until(lambda: sink.pushed == [A, C])
        await wait_until(lambda: client.connections[0].commits == [A])
        assert harness.held("undecodable") == 1
        assert client.connections[0].commits == [A]


@pytest.mark.asyncio
async def test_keepalive_commits_once_earlier_records_are_delivered(
    wait_until: WaitUntil,
) -> None:
    client = FakeManagedClient([[event(A), KeepaliveEvent(MANAGED, K)]])
    sink = GatedSink()
    async with Harness(client, sink):
        await wait_until(lambda: sink.pushed == [A])
        await wait_until(lambda: client.connections[0].commits[-1:] == [K])


@pytest.mark.asyncio
async def test_reconnect_discards_pending_commit_state(wait_until: WaitUntil) -> None:
    # B is still in the sink when the stream fails. Its late acknowledgement
    # belongs to the dead stream and must not become a commit on the new one.
    release_b = asyncio.Event()
    fail = asyncio.Event()
    unavailable = grpc.aio.AioRpcError(
        grpc.StatusCode.UNAVAILABLE, grpc.aio.Metadata(), grpc.aio.Metadata(), "gone", ""
    )
    client = FakeManagedClient([[event(A), event(B), fail, unavailable], []])
    sink = GatedSink(gates={B: release_b})
    async with Harness(client, sink):
        await wait_until(lambda: sink.entered == [A, B])
        await wait_until(lambda: client.connections[0].commits == [A])
        fail.set()
        await wait_until(lambda: len(client.connections) == 2)
        release_b.set()
        await wait_until(lambda: sink.pushed == [A, B])
        assert client.connections[1].commits == [], "a stale commit survived the reconnect"
        assert client.connections[0].commits == [A]


@pytest.mark.asyncio
async def test_unmanaged_topic_still_checkpoints_in_the_store(wait_until: WaitUntil) -> None:
    client = FakeManagedClient([[event(A)]], unmanaged={UNMANAGED: [event(C, UNMANAGED)]})
    sink = GatedSink()
    harness = Harness(client, sink, config=cfg([MANAGED, UNMANAGED]))
    async with harness:
        await wait_until(lambda: sorted(sink.pushed) == [A, C])
        await wait_until(lambda: client.connections[0].commits == [A])
        await wait_until(lambda: f"pubsub:{UNMANAGED}" in harness.store.data)
    assert harness.store.data == {f"pubsub:{UNMANAGED}": base64.b64encode(C).decode("ascii")}
    assert harness.store.loaded == [f"pubsub:{UNMANAGED}"]


# ---------------------------------------------------------------------------
# A held cursor forces a reconnect after a bounded wait (#648), so Salesforce
# replays from the last commit instead of the connection holding indefinitely.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_held_cursor_reconnects_after_the_hold_bound(wait_until: WaitUntil) -> None:
    clock = FakeSleep()
    # B cannot be decoded on the first connection; the replay delivers it.
    client = FakeManagedClient(
        [[event(A), UndecodableEvent(MANAGED, B), event(C)], [event(B), event(C)]]
    )
    sink = GatedSink()
    async with Harness(client, sink, hold_reconnect_delay=7.0, hold_sleep=clock):
        await wait_until(lambda: sink.pushed == [A, C])
        await wait_until(lambda: client.connections[0].commits == [A])
        await wait_until(lambda: clock.requested == [7.0])
        # Event-loop turns, not wall-clock time: a stream ended without waiting
        # for the fake clock closes within a few turns.
        for _ in range(50):
            await asyncio.sleep(0)
        assert not client.connections[0].closed, "ended the held stream before the bound"
        assert len(client.connections) == 1, "reconnected before the hold bound elapsed"
        clock.advance()
        await wait_until(lambda: len(client.connections) == 2)
        assert client.connections[0].closed
        await wait_until(lambda: client.connections[1].commits[-1:] == [C])
        assert sink.pushed == [A, C, B, C]
        assert client.connections[0].commits == [A], "committed past held record B"


@pytest.mark.asyncio
async def test_repeated_holds_back_off_until_a_commit_succeeds(wait_until: WaitUntil) -> None:
    # A poison record replays and holds again on every connection. Each such
    # reconnect doubles the wait up to the cap; a connection that readies a
    # commit position (a delivered record) resets it.
    clock = FakeSleep()
    poison = [UndecodableEvent(MANAGED, A)]
    client = FakeManagedClient(
        [poison, poison, poison, [event(A), UndecodableEvent(MANAGED, B)], [event(C)]]
    )
    sink = GatedSink()
    options = {"hold_reconnect_delay": 7.0, "hold_reconnect_max": 20.0, "hold_sleep": clock}
    async with Harness(client, sink, **options):
        for connection, delay in enumerate([7.0, 14.0, 20.0]):
            await wait_until(lambda n=connection + 1: len(clock.requested) == n)
            assert clock.requested[-1] == delay
            clock.advance()
            await wait_until(lambda n=connection + 2: len(client.connections) == n)
        await wait_until(lambda: client.connections[3].commits == [A])
        await wait_until(lambda: len(clock.requested) == 4)
        assert clock.requested[-1] == 20.0, "the wait was reset before a commit"
        clock.advance()
        await wait_until(lambda: len(client.connections) == 5)
        await wait_until(lambda: client.connections[4].commits == [C])
        assert clock.requested == [7.0, 14.0, 20.0, 20.0]


@pytest.mark.asyncio
async def test_hold_wait_resets_after_a_committing_connection(wait_until: WaitUntil) -> None:
    clock = FakeSleep()
    client = FakeManagedClient(
        [
            [UndecodableEvent(MANAGED, A)],
            [event(A), UndecodableEvent(MANAGED, B)],
            [UndecodableEvent(MANAGED, B)],
        ]
    )
    sink = GatedSink()
    async with Harness(client, sink, hold_reconnect_delay=7.0, hold_sleep=clock):
        await wait_until(lambda: clock.requested == [7.0])
        clock.advance()
        await wait_until(
            lambda: len(client.connections) > 1 and client.connections[1].commits == [A]
        )
        await wait_until(lambda: clock.requested == [7.0, 14.0])
        clock.advance()
        await wait_until(lambda: clock.requested == [7.0, 14.0, 7.0])


# ---------------------------------------------------------------------------
# A managed keepalive acknowledges whatever happens to the batch it rode in
# (#652); the prefix rule still keeps it behind an earlier undelivered record.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_keepalive_in_a_failed_mixed_flush_still_commits(wait_until: WaitUntil) -> None:
    resume = asyncio.Event()
    client = FakeManagedClient(
        [[KeepaliveEvent(MANAGED, K), resume, event(A), KeepaliveEvent(MANAGED, K2)]],
        unmanaged={UNMANAGED: [event(C, UNMANAGED)]},
    )
    # Loki permanently rejects the unmanaged record C, which shares a flush
    # with the managed keepalive K.
    sink = GatedSink(reject=frozenset({C}))
    harness = Harness(client, sink, config=cfg([MANAGED, UNMANAGED]), batch_entries=2)
    async with harness:
        await wait_until(lambda: sink.entered == [C])
        await wait_until(lambda: client.connections[0].commits == [K])
        resume.set()
        await wait_until(lambda: sink.pushed == [A])
        await wait_until(lambda: client.connections[0].commits[-1:] == [K2])
        assert harness.held("dropped") is None


@pytest.mark.asyncio
async def test_keepalive_never_commits_past_a_record_rejected_in_its_flush(
    wait_until: WaitUntil,
) -> None:
    client = FakeManagedClient([[event(B), KeepaliveEvent(MANAGED, K)]])
    sink = GatedSink(reject=frozenset({B}))
    async with Harness(client, sink, batch_entries=2) as harness:
        await wait_until(lambda: harness.held("dropped") == 1)
        for _ in range(5):
            await asyncio.sleep(0)  # let a wrongly readied commit reach the writer
        assert client.connections[0].commits == [], "keepalive K committed past rejected B"


# ---------------------------------------------------------------------------
# The commit order rule itself: the pipeline acknowledges in FIFO order, so
# out-of-order acknowledgements can only be exercised on the router directly.
# ---------------------------------------------------------------------------


def _token_entry(value: str) -> LogEntry:
    return LogEntry(
        timestamp=datetime.now(UTC),
        labels={},
        line="{}",
        structured_metadata={},
        checkpoint=CheckpointToken(key=f"pubsub:{MANAGED}", value=value),
    )


@pytest.mark.asyncio
async def test_out_of_order_acks_never_commit_past_an_unacked_record() -> None:
    router = ManagedCommitRouter()
    cursor = router.open(MANAGED, Metrics())
    entries = {
        rid: _token_entry(cursor.token_value(cursor.register(rid), rid)) for rid in (A, B, C)
    }
    commits: list[bytes] = []

    async def write_commits() -> None:
        while (replay_id := await cursor.next_commit()) is not None:
            commits.append(replay_id)

    writer = asyncio.create_task(write_commits())
    try:
        assert router.settle([entries[C]], delivered=True) == []
        await asyncio.sleep(0)
        assert commits == [], "C committed while A and B were unacknowledged"
        router.settle([entries[A]], delivered=True)
        await asyncio.sleep(0)
        assert commits == [A]
        router.settle([entries[B]], delivered=True)
        await asyncio.sleep(0)
        assert commits == [A, C]
    finally:
        cursor.close()
        await writer


# ---------------------------------------------------------------------------
# A real LokiSink splits a rejected batch and returns normally after dropping
# the poison record. That record was not delivered, so it must hold the cursor.
# ---------------------------------------------------------------------------


def _loki_sink(kind: str, http: httpx.AsyncClient, metrics: Metrics) -> Sink:
    loki = LokiConfig(url="https://loki.example.invalid/loki/api/v1/push")
    if kind == "loki":
        return LokiSink(loki, http, metrics=metrics)
    return FanOutSink(loki, {}, client_factory=lambda _url: http, metrics=metrics)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "archived"),
    [("loki", False), ("fanout", False), ("loki", True), ("loki", None)],
    ids=["loki", "fanout", "loki-archived", "loki-archive-unconfirmed"],
)
async def test_record_rejected_inside_a_split_batch_holds_the_cursor(
    kind: str, archived: bool | None, wait_until: WaitUntil
) -> None:
    posts: list[bool] = []
    archives: dict[bool | None, ConfirmingArchive | FailingArchive | None] = {
        False: None,
        True: ConfirmingArchive(),
        None: FailingArchive(),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        body = bytes(cramjam.snappy.decompress_raw(request.content))
        rejected = f'"{B.hex()}"'.encode() in body
        posts.append(rejected)
        return httpx.Response(400 if rejected else 204)

    client = FakeManagedClient([[event(A), event(B), event(C)]])
    metrics = Metrics()
    router = ManagedCommitRouter()
    stop = asyncio.Event()
    batch = LokiBatchConfig(max_entries=3, flush_interval=timedelta(seconds=5))
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        source = PubSubSource(
            cfg(),
            client,  # type: ignore[arg-type]  # Structural fake of PubSubClient.
            sm_fields=[],
            metrics=metrics,
            managed_commits=router,
        )
        pipeline = Pipeline(
            sources=[source],
            sink=_loki_sink(kind, http, metrics),
            state=RecordingStore(),
            batch=batch,
            metrics=metrics,
            archive=archives[archived],
            archive_on_error="drop",
            managed_commits=router,
        )
        task = asyncio.create_task(pipeline.run(stop))
        try:
            # One batch of three, split until B is alone: A and C land, B is dropped.
            await wait_until(lambda: posts.count(False) == 2)
            await wait_until(lambda: bool(client.connections[0].commits))
            held = metrics.registry.get_sample_value(
                "sf2loki_pubsub_managed_held_total", {"topic": MANAGED, "reason": "dropped"}
            )
            if archived:
                # The archive confirmed B before Loki rejected it: that counts.
                assert client.connections[0].commits == [C]
                assert held is None
            else:
                assert client.connections[0].commits == [A], "committed past rejected record B"
                assert held == 1
            assert posts == [True, False, True, True, False]
        finally:
            stop.set()
            await asyncio.wait_for(task, timeout=5)


# ---------------------------------------------------------------------------
# Delivery-limit error handling and freshness on managed subscriptions (#692)
# ---------------------------------------------------------------------------


def _delivery_limit_error() -> grpc.aio.AioRpcError:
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
async def test_managed_delivery_limit_logs_error_counts_reason_and_backs_off_in_minutes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ManagedSubscribe delivery-limit errors log ERROR, count the bounded reason,
    back off in minutes, and reset after a healthy event."""
    sleeps: list[float] = []
    three_sleeps = asyncio.Event()

    async def fake_sleep(_self: PubSubSource, stop_ev: asyncio.Event, delay: float) -> bool:
        sleeps.append(delay)
        if len(sleeps) >= 3:
            three_sleeps.set()
            await stop_ev.wait()
            return True
        return False

    monkeypatch.setattr(PubSubSource, "_sleep_or_stop", fake_sleep)
    client = FakeManagedClient(
        [
            [_delivery_limit_error()],
            [_delivery_limit_error()],
            [event(A), _delivery_limit_error()],
        ]
    )
    sink = GatedSink()

    with structlog.testing.capture_logs() as captured:
        async with Harness(client, sink) as harness:
            await asyncio.wait_for(three_sleeps.wait(), timeout=5.0)

    assert len(sleeps) == 3
    assert sleeps[0] >= 300.0
    assert sleeps[1] > sleeps[0]
    assert sleeps[2] == pytest.approx(sleeps[0])

    errors = [e for e in captured if e["log_level"] == "error" and "delivery limit" in e["event"]]
    assert len(errors) == 3
    assert all(
        e["topic"] == MANAGED and e["subscription"] == "sf2loki_orders" and e["backoff"] >= 300.0
        for e in errors
    )
    val = harness.metrics.registry.get_sample_value(
        "sf2loki_pubsub_stream_errors_total",
        {"topic": MANAGED, "reason": "delivery_limit_exceeded"},
    )
    assert val == 3.0


@pytest.mark.asyncio
async def test_managed_unchanged_keepalive_advances_freshness_without_committing(
    wait_until: WaitUntil,
) -> None:
    """Unchanged keepalives on a managed subscription advance freshness without committing again."""
    send_second = asyncio.Event()
    client = FakeManagedClient(
        [[KeepaliveEvent(MANAGED, K), send_second, KeepaliveEvent(MANAGED, K)]]
    )
    sink = GatedSink()
    before = time.time()

    async with Harness(client, sink) as harness:

        def freshness() -> float | None:
            return harness.metrics.registry.get_sample_value(
                "io.m7kni.exporter.collector.last_success.timestamp",
                {"io.m7kni.exporter.collector.name": "pubsub", "topic": MANAGED},
            )

        await wait_until(lambda: client.connections and client.connections[0].commits == [K])
        first_ts = freshness()
        assert first_ts is not None and first_ts >= before

        await asyncio.sleep(0.02)
        send_second.set()
        await wait_until(lambda: (ts := freshness()) is not None and ts > first_ts)
        assert client.connections[0].commits == [K]


@pytest.mark.asyncio
async def test_managed_startup_failure_emits_down_and_no_freshness(
    wait_until: WaitUntil,
) -> None:
    """A managed topic failing from startup emits stream_up=0 and no last success."""
    client = FakeManagedClient([[_delivery_limit_error()]])
    sink = GatedSink()
    async with Harness(client, sink) as harness:
        await wait_until(
            lambda: (
                harness.metrics.registry.get_sample_value(
                    "sf2loki_pubsub_stream_errors_total",
                    {"topic": MANAGED, "reason": "delivery_limit_exceeded"},
                )
                == 1.0
            )
        )
        assert (
            harness.metrics.registry.get_sample_value(
                "sf2loki_pubsub_stream_up", {"topic": MANAGED}
            )
            == 0.0
        )
        assert (
            harness.metrics.registry.get_sample_value(
                "io.m7kni.exporter.collector.last_success.timestamp",
                {"io.m7kni.exporter.collector.name": "pubsub", "topic": MANAGED},
            )
            is None
        )
