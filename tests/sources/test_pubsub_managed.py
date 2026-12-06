"""Managed Pub/Sub subscriptions (#309): the server-side cursor advances only on delivery.

These run the real PubSubSource and Pipeline against a fake ManagedSubscribe
stream and a fake sink, and observe the commit requests each stream
connection receives.
"""

from __future__ import annotations

import asyncio
import base64
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Self

import cramjam
import grpc
import grpc.aio
import httpx
import pytest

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


class RecordingStore:
    def __init__(self) -> None:
        self.data: dict[str, str] = {}
        self.loaded: list[str] = []

    async def load(self, key: str) -> str | None:
        self.loaded.append(key)
        return self.data.get(key)

    async def commit(self, key: str, value: str) -> None:
        self.data[key] = value


class Harness:
    def __init__(
        self,
        client: FakeManagedClient,
        sink: GatedSink,
        *,
        config: PubSubConfig | None = None,
        archive: ConfirmingArchive | None = None,
        daily_byte_budget: int | None = None,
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
        )
        self.pipeline = Pipeline(
            sources=[source],
            sink=sink,
            state=self.store,
            batch=LokiBatchConfig(max_entries=1, flush_interval=timedelta(milliseconds=10)),
            metrics=self.metrics,
            archive=archive,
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
    [("loki", False), ("fanout", False), ("loki", True)],
    ids=["loki", "fanout", "loki-archived"],
)
async def test_record_rejected_inside_a_split_batch_holds_the_cursor(
    kind: str, archived: bool, wait_until: WaitUntil
) -> None:
    posts: list[bool] = []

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
            archive=ConfirmingArchive() if archived else None,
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
