"""Salesforce Pub/Sub API gRPC client.

Wraps the generated PubSubStub to provide:
- Authenticated bidi-streaming subscriptions with automatic flow-control top-ups.
- Schema fetching via GetSchema (delegated to AvroCodec for caching/decoding).
- Decoded subscription events and topic capability metadata.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncGenerator, AsyncIterator, Sequence
from contextlib import aclosing
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

import grpc
import grpc.aio

from sf2loki.config import PubSubConfig
from sf2loki.obs.logging import get_logger
from sf2loki.obs.metrics import Metrics
from sf2loki.salesforce._generated import pubsub_api_pb2 as pb
from sf2loki.salesforce._generated import pubsub_api_pb2_grpc as pb_grpc
from sf2loki.salesforce.avro_codec import AvroCodec, SchemaFetchError

if TYPE_CHECKING:
    from sf2loki.auth.jwt_auth import AccessToken, TokenProvider

log = get_logger(__name__)

# Low-watermark fraction: send a top-up when outstanding credits drop below
# this fraction of the originally requested batch size.
_TOPUP_THRESHOLD_FRACTION = 0.5

# Consecutive-failure thresholds (#43) at which a topic is considered STUCK
# making zero progress, distinct from healthy reconnect churn:
#   - N consecutive FetchResponse batches where EVERY event failed decode
#     (systemic schema/codec incompatibility — every event dropped, checkpoint
#     still advances past them, so nothing else signals this).
#   - M consecutive schema-fetch failures on the topic (a permanently
#     unfetchable schema looks identical to transient reconnect churn
#     otherwise — only ``pubsub_reconnects`` climbs).
# Chosen small enough to alert promptly, large enough that a single blip
# (one bad batch, one slow GetSchema call) doesn't false-positive.
_DECODE_FAILURE_STALL_BATCHES = 3
_SCHEMA_FETCH_STALL_FAILURES = 3


@dataclass
class _TopicHealth:
    """Per-topic consecutive-failure counters, persisted across reconnects (#43).

    Lives on the client instance (keyed by topic) rather than inside the
    ``subscribe()`` generator body, because a schema-fetch failure ends that
    generator (propagating to the caller's reconnect loop) — a fresh
    generator on the next reconnect would otherwise reset the streak to zero,
    hiding a topic that is permanently stuck.
    """

    consecutive_decode_failure_batches: int = 0
    decode_stall_flagged: bool = False
    consecutive_schema_fetch_failures: int = 0
    schema_stall_flagged: bool = False


# Application-level watchdog: Salesforce guarantees SOME FetchResponse (events
# or an empty keepalive batch with latest_replay_id) at least every 270s while
# flow-control credits are pending. Silence beyond this means a dead (half-open)
# stream, so it is torn down and the source reconnects.
STREAM_STALL_TIMEOUT_SECONDS = 300.0

# HTTP/2 keepalive pings on the owned channel: detect dead transports (NAT/LB
# idle drops) below the application watchdog, without waiting the full 300s.
_CHANNEL_OPTIONS: list[tuple[str, int]] = [
    ("grpc.keepalive_time_ms", 30_000),
    ("grpc.keepalive_timeout_ms", 10_000),
    ("grpc.keepalive_permit_without_calls", 1),
    ("grpc.http2.max_pings_without_data", 0),
]


class StreamStalledError(TimeoutError):
    """No FetchResponse arrived within the stall timeout; stream presumed dead."""


# ---------------------------------------------------------------------------
# Public helpers
# ---------------------------------------------------------------------------


def preset_for(name: str) -> int:
    """Map a replay_preset config string to the corresponding pb enum value.

    Parameters
    ----------
    name:
        One of ``"LATEST"``, ``"EARLIEST"``, or ``"CUSTOM"`` (case-sensitive).

    Raises
    ------
    ValueError
        If *name* is not a recognised preset name.
    """
    _MAP: dict[str, int] = {
        "LATEST": pb.LATEST,  # ty: ignore[missing-attribute]  # Dynamic protobuf enum.
        "EARLIEST": pb.EARLIEST,  # ty: ignore[missing-attribute]  # Dynamic protobuf enum.
        "CUSTOM": pb.CUSTOM,  # ty: ignore[missing-attribute]  # Dynamic protobuf enum.
    }
    if name not in _MAP:
        raise ValueError(f"unknown replay_preset {name!r}; must be LATEST, EARLIEST, or CUSTOM")
    return _MAP[name]


# ---------------------------------------------------------------------------
# DecodedEvent
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class DecodedEvent:
    """A single Salesforce Pub/Sub event after Avro decoding.

    Attributes
    ----------
    topic:
        The Pub/Sub topic name this event was received from.
    replay_id:
        Opaque bytes that can be passed to a subsequent Subscribe call to
        resume from this position (replay_preset=CUSTOM).
    schema_id:
        The Avro schema identifier for this event's payload.
    payload:
        The decoded event record as a plain Python dict.
    """

    topic: str
    replay_id: bytes
    schema_id: str
    payload: dict[str, object]


@dataclass(frozen=True, slots=True)
class KeepaliveEvent:
    """An empty-batch FetchResponse's ``latest_replay_id`` (Salesforce keepalive).

    Salesforce sends one at least every 270s while credits are pending and
    explicitly recommends persisting the id: it is >= every replay_id delivered
    before it, so it is a valid resume position even on a quiet topic — without
    it the stored checkpoint ages out of the 72h replay retention window.
    """

    topic: str
    latest_replay_id: bytes


@dataclass(frozen=True, slots=True)
class UndecodableEvent:
    """A managed-subscription event whose payload failed to decode.

    Only :meth:`PubSubClient.managed_subscribe` yields it: the event was not
    delivered, so it must hold the managed cursor rather than be skipped.
    """

    topic: str
    replay_id: bytes


class ManagedCommits(Protocol):
    """Supplies the replay ids a managed stream should commit, in order."""

    async def next_commit(self) -> bytes | None:
        """The next replay id to commit, or None when there will be no more."""
        ...


@dataclass(frozen=True, slots=True)
class TopicProbe:
    """Topic metadata returned by GetTopic, without tenant identifiers."""

    topic_name: str
    can_subscribe: bool
    schema_id: str


# ---------------------------------------------------------------------------
# PubSubClient
# ---------------------------------------------------------------------------


class PubSubClient:
    """Async client for the Salesforce eventbus.v1.PubSub gRPC service.

    Parameters
    ----------
    cfg:
        Pub/Sub configuration (endpoint, default batch size, replay preset, etc.).
    tokens:
        Token provider supplying access tokens and org ID for gRPC metadata.
    channel:
        Optional injected :class:`grpc.aio.Channel`.  When *None* (production),
        a TLS channel to ``cfg.endpoint`` is created and owned by this client.
        Pass an insecure channel in tests to avoid TLS setup.
    stall_timeout:
        Seconds of stream silence tolerated before the watchdog declares the
        stream dead (default :data:`STREAM_STALL_TIMEOUT_SECONDS`).  Injectable
        for tests.
    """

    def __init__(
        self,
        cfg: PubSubConfig,
        tokens: TokenProvider,
        *,
        channel: grpc.aio.Channel | None = None,
        metrics: Metrics | None = None,
        stall_timeout: float = STREAM_STALL_TIMEOUT_SECONDS,
    ) -> None:
        self._cfg = cfg
        self._tokens = tokens
        self._metrics = metrics if metrics is not None else Metrics()
        self._stall_timeout = stall_timeout

        if channel is None:
            # Production path: the TLS channel is created LAZILY on first use
            # (see _stub()). grpc.aio binds a channel to the event loop that is
            # current when it is created; App.build() constructs this client
            # synchronously *before* the asyncio/uvloop loop starts, so an
            # eagerly-created channel would bind to the wrong loop and Subscribe
            # would silently never deliver. Deferring creation to first use
            # guarantees it binds to the running loop.
            self._channel: grpc.aio.Channel | None = None
            self._owns_channel = True
        else:
            # Injected channel (tests): do not close on aclose().
            self._channel = channel
            self._owns_channel = False

        self._stub_cached: Any = pb_grpc.PubSubStub(channel) if channel is not None else None
        self._codec = AvroCodec(self.get_schema)
        # Per-topic stuck-progress detection (#43); persists across reconnects.
        self._topic_health: dict[str, _TopicHealth] = {}

    def _stub(self) -> Any:
        """Return the gRPC stub, creating the owned channel lazily on first use.

        Must be called from within the running event loop so the channel binds
        to it (see the note in __init__).
        """
        if self._stub_cached is None:
            creds = grpc.ssl_channel_credentials()
            self._channel = grpc.aio.secure_channel(
                self._cfg.endpoint, creds, options=_CHANNEL_OPTIONS
            )
            self._stub_cached = pb_grpc.PubSubStub(self._channel)
        return self._stub_cached

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def get_schema(self, schema_id: str) -> str:
        """Fetch the Avro schema JSON for *schema_id* via GetSchema RPC.

        This is also the fetch_schema callback wired into :class:`AvroCodec`,
        so the codec calls it on cache miss — callers rarely need it directly.
        """
        tok, metadata = await self._metadata()
        try:
            resp = await self._stub().GetSchema(
                pb.SchemaRequest(  # ty: ignore[missing-attribute]  # Dynamic protobuf class.
                    schema_id=schema_id
                ),
                metadata=metadata,
            )
        except grpc.aio.AioRpcError as exc:
            self._handle_rpc_error(exc, tok)
            raise
        return resp.schema_json

    async def get_topic(self, topic: str) -> TopicProbe:
        """Probe *topic* via the GetTopic RPC without subscribing.

        Callers must check ``can_subscribe`` even when the RPC succeeds.
        RPC failures raise the underlying :class:`grpc.aio.AioRpcError`.
        """
        tok, metadata = await self._metadata()
        try:
            resp = await self._stub().GetTopic(
                pb.TopicRequest(  # ty: ignore[missing-attribute]  # Dynamic protobuf class.
                    topic_name=topic
                ),
                metadata=metadata,
            )
        except grpc.aio.AioRpcError as exc:
            self._handle_rpc_error(exc, tok)
            raise
        return TopicProbe(
            topic_name=resp.topic_name,
            can_subscribe=resp.can_subscribe,
            schema_id=resp.schema_id,
        )

    async def subscribe(
        self,
        topic: str,
        *,
        replay_preset: int,
        replay_id: bytes = b"",
        num_requested: int | None = None,
    ) -> AsyncIterator[DecodedEvent | KeepaliveEvent]:
        """Subscribe to *topic* and yield decoded events and keepalive markers.

        Parameters
        ----------
        topic:
            Fully-qualified Pub/Sub topic name (e.g. ``/event/ApexCalloutEventStream``).
        replay_preset:
            One of the ``pb.LATEST``, ``pb.EARLIEST``, or ``pb.CUSTOM`` enum values.
        replay_id:
            When *replay_preset* is ``pb.CUSTOM``, the replay position to start from.
        num_requested:
            Initial batch size.  Defaults to ``cfg.default_num_requested``.

        Yields
        ------
        DecodedEvent
            One per Salesforce event received on the stream.
        KeepaliveEvent
            One per empty-batch FetchResponse carrying a ``latest_replay_id``
            (Salesforce's keepalive) so callers can advance their checkpoint
            on quiet topics.

        Raises
        ------
        StreamStalledError
            When no FetchResponse of any kind arrives within *stall_timeout*
            seconds — the stream is presumed dead (half-open connection).
        """
        n = num_requested if num_requested is not None else self._cfg.default_num_requested
        low_watermark = n // 2

        tok, metadata = await self._metadata()
        call: grpc.aio.StreamStreamCall[Any, Any] | None = None
        try:
            call = self._stub().Subscribe(metadata=metadata)
            assert call is not None  # narrow for the type checker

            # Initial FetchRequest identifies the topic and replay position.
            await call.write(
                pb.FetchRequest(  # ty: ignore[missing-attribute]  # Dynamic protobuf class.
                    topic_name=topic,
                    replay_preset=replay_preset,
                    replay_id=replay_id,
                    num_requested=n,
                )
            )

            responses = call.__aiter__()
            while True:
                # Watchdog: Salesforce guarantees SOME FetchResponse (events or
                # keepalive) at least every 270s while credits are pending, so
                # silence beyond the stall timeout means a dead stream.
                try:
                    response = await asyncio.wait_for(
                        responses.__anext__(), timeout=self._stall_timeout
                    )
                except StopAsyncIteration:
                    break
                except TimeoutError:
                    self._metrics.pubsub_stream_stalls.labels(topic=topic).inc()
                    raise StreamStalledError(
                        f"no FetchResponse on {topic} for {self._stall_timeout}s; "
                        "stream presumed dead"
                    ) from None

                async with aclosing(self._decode_batch(topic, response.events)) as decoded:
                    async for item in decoded:
                        if isinstance(item, DecodedEvent):
                            yield item

                if not response.events and response.latest_replay_id:
                    # Keepalive: empty batch whose latest_replay_id is a valid
                    # resume position — surface it so quiet topics can still
                    # advance their checkpoint.
                    yield KeepaliveEvent(topic=topic, latest_replay_id=response.latest_replay_id)

                self._metrics.pubsub_pending_credits.labels(topic=topic).set(
                    response.pending_num_requested
                )

                # Flow-control: top up when outstanding credits drop to or below
                # the low watermark so the server never runs dry.  This fires on
                # every response (including keepalives), which also satisfies
                # Salesforce's rule that a FetchRequest must arrive within 60s
                # of pending credits hitting 0.  Guard against writing to a
                # stream the server has already half-closed.
                if response.pending_num_requested <= low_watermark:
                    try:
                        await call.write(
                            pb.FetchRequest(  # ty: ignore[missing-attribute]  # Dynamic protobuf class.
                                topic_name=topic,
                                num_requested=n,
                            )
                        )
                    except asyncio.InvalidStateError:
                        # Stream already half-closed by the server — no more
                        # events coming; stop cleanly.
                        break
                    except grpc.aio.AioRpcError as exc:
                        # The server closed the stream between responses (a
                        # benign end-of-stream on the write side). Still
                        # invalidate the stream token on rejection, then stop.
                        self._handle_rpc_error(exc, tok)
                        break
        except grpc.aio.AioRpcError as exc:
            # Reconnect must not reuse a rejected stream token. Use the token
            # from stream creation, not the one now in the shared cache.
            self._handle_rpc_error(exc, tok)
            raise
        finally:
            # Cancel the RPC so it doesn't linger when the generator is closed
            # mid-iteration (GeneratorExit via the stop path) or torn down by
            # the watchdog. A no-op on an already-finished call.
            if call is not None:
                call.cancel()

    async def managed_subscribe(
        self,
        topic: str,
        *,
        developer_name: str | None = None,
        subscription_id: str | None = None,
        commits: ManagedCommits,
        num_requested: int | None = None,
    ) -> AsyncIterator[DecodedEvent | KeepaliveEvent | UndecodableEvent]:
        """Read *topic* through an existing managed subscription (Salesforce Beta).

        The first ManagedFetchRequest names the subscription by developer name
        or record id; Salesforce owns the start position. Each replay id that
        *commits* returns is written as a CommitReplayRequest on this stream.
        Flow control, the stall watchdog and token handling match
        :meth:`subscribe`. An undecodable event is yielded as
        :class:`UndecodableEvent` (not skipped) so the caller can hold the
        cursor at it, and a response that carries a commit result is never
        reported as a keepalive.

        Raises
        ------
        StreamStalledError
            When no response of any kind arrives within *stall_timeout* seconds.
        """
        n = num_requested if num_requested is not None else self._cfg.default_num_requested
        low_watermark = n // 2

        tok, metadata = await self._metadata()
        call: grpc.aio.StreamStreamCall[Any, Any] | None = None
        writer: asyncio.Task[None] | None = None
        write_lock = asyncio.Lock()
        try:
            call = self._stub().ManagedSubscribe(metadata=metadata)
            assert call is not None  # narrow for the type checker
            await call.write(
                pb.ManagedFetchRequest(  # ty: ignore[missing-attribute]  # Dynamic protobuf class.
                    developer_name=developer_name or "",
                    subscription_id=subscription_id or "",
                    num_requested=n,
                )
            )
            writer = asyncio.create_task(self._write_commits(call, topic, commits, write_lock))

            responses = call.__aiter__()
            while True:
                if writer.done():
                    # A commit could not be written: end this stream so the
                    # caller reconnects and Salesforce replays from its commit.
                    failure = None if writer.cancelled() else writer.exception()
                    if failure is not None:
                        raise failure
                    break
                try:
                    response = await asyncio.wait_for(
                        responses.__anext__(), timeout=self._stall_timeout
                    )
                except StopAsyncIteration:
                    break
                except TimeoutError:
                    self._metrics.pubsub_stream_stalls.labels(topic=topic).inc()
                    raise StreamStalledError(
                        f"no ManagedFetchResponse on {topic} for {self._stall_timeout}s; "
                        "stream presumed dead"
                    ) from None

                has_commit_response = response.HasField("commit_response")
                if has_commit_response:
                    self._note_commit_response(topic, response.commit_response)

                async with aclosing(
                    self._decode_batch(topic, response.events, yield_failures=True)
                ) as decoded:
                    async for item in decoded:
                        yield item

                if not response.events and response.latest_replay_id and not has_commit_response:
                    yield KeepaliveEvent(topic=topic, latest_replay_id=response.latest_replay_id)

                self._metrics.pubsub_pending_credits.labels(topic=topic).set(
                    response.pending_num_requested
                )

                # Same low-watermark top-up rule as subscribe().
                if response.pending_num_requested <= low_watermark:
                    try:
                        async with write_lock:
                            await call.write(
                                pb.ManagedFetchRequest(  # ty: ignore[missing-attribute]  # Dynamic protobuf class.
                                    num_requested=n
                                )
                            )
                    except asyncio.InvalidStateError:
                        break
                    except grpc.aio.AioRpcError as exc:
                        self._handle_rpc_error(exc, tok)
                        break
        except grpc.aio.AioRpcError as exc:
            self._handle_rpc_error(exc, tok)
            raise
        finally:
            if writer is not None:
                writer.cancel()
                await asyncio.gather(writer, return_exceptions=True)
            if call is not None:
                call.cancel()

    async def _write_commits(
        self,
        call: grpc.aio.StreamStreamCall[Any, Any],
        topic: str,
        commits: ManagedCommits,
        write_lock: asyncio.Lock,
    ) -> None:
        """Write each ready commit position to the managed stream until it closes."""
        while True:
            replay_id = await commits.next_commit()
            if replay_id is None:
                return
            request = pb.ManagedFetchRequest(  # ty: ignore[missing-attribute]  # Dynamic protobuf class.
                commit_replay_id_request=pb.CommitReplayRequest(  # ty: ignore[missing-attribute]  # Dynamic protobuf class.
                    commit_request_id=uuid.uuid4().hex, replay_id=replay_id
                )
            )
            try:
                async with write_lock:
                    await call.write(request)
            except (asyncio.InvalidStateError, grpc.aio.AioRpcError) as exc:
                log.warning(
                    "pubsub managed commit could not be written; reconnecting",
                    topic=topic,
                    error=repr(exc),
                )
                return
            self._metrics.pubsub_managed_commits.labels(topic=topic, outcome="sent").inc()

    def _note_commit_response(self, topic: str, response: Any) -> None:
        """Count Salesforce's commit result; a failed commit leaves the cursor behind."""
        if response.HasField("error"):
            self._metrics.pubsub_managed_commits.labels(topic=topic, outcome="failed").inc()
            log.error(
                "pubsub managed commit failed: Salesforce did not store the replay id, so "
                "a reconnect replays from an earlier commit",
                topic=topic,
                code=response.error.code,
                error=response.error.msg,
            )
            return
        self._metrics.pubsub_managed_commits.labels(topic=topic, outcome="confirmed").inc()
        self._metrics.last_replay_commit_ts.labels(topic=topic).set(time.time())

    async def _decode_batch(
        self, topic: str, events: Sequence[Any], *, yield_failures: bool = False
    ) -> AsyncGenerator[DecodedEvent | UndecodableEvent]:
        """Decode one response's events in order, tracking the topic's decode health.

        A payload that fails to decode is counted and skipped, or yielded as
        :class:`UndecodableEvent` when *yield_failures* is set. A schema fetch
        failure is not a bad payload and propagates so the stream reconnects.
        """
        batch_total = 0
        batch_decode_failures = 0
        for ce in events:
            batch_total += 1
            schema_id: str = ce.event.schema_id
            try:
                decoded_payload = await self._codec.decode(schema_id, ce.event.payload)
            except SchemaFetchError:
                # Schema fetch/parse failed (e.g. GetSchema RPC error).
                # NOT a poison payload: skipping would advance the
                # checkpoint past the event (silent loss). Propagate so
                # the source reconnects and replays from the checkpoint.
                self._note_schema_fetch_failure(topic)
                raise
            # Schema failures were re-raised above; a bad event must not kill the topic.
            except Exception as exc:  # noqa: BLE001
                batch_decode_failures += 1
                self._metrics.decode_errors.labels(reason=type(exc).__name__, topic=topic).inc()
                if yield_failures:
                    yield UndecodableEvent(topic=topic, replay_id=ce.replay_id)
                continue
            self._note_schema_fetch_success(topic)
            self._metrics.schema_cache_size.set(self._codec.cache_size())
            yield DecodedEvent(
                topic=topic,
                replay_id=ce.replay_id,
                schema_id=schema_id,
                payload=decoded_payload,
            )
        self._note_decode_batch(topic, batch_total, batch_decode_failures)

    async def aclose(self) -> None:
        """Close the underlying gRPC channel (only if owned + actually created)."""
        if self._owns_channel and self._channel is not None:
            await self._channel.close()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _handle_rpc_error(self, exc: grpc.aio.AioRpcError, tok: AccessToken) -> None:
        """Invalidate only the token used by an unauthenticated RPC."""
        if exc.code() == grpc.StatusCode.UNAUTHENTICATED:
            self._tokens.invalidate(tok)

    def _health(self, topic: str) -> _TopicHealth:
        return self._topic_health.setdefault(topic, _TopicHealth())

    def _note_schema_fetch_failure(self, topic: str) -> None:
        """Track a schema-fetch failure on *topic*; flag+alert if stuck (#43)."""
        health = self._health(topic)
        health.consecutive_schema_fetch_failures += 1
        if (
            health.consecutive_schema_fetch_failures >= _SCHEMA_FETCH_STALL_FAILURES
            and not health.schema_stall_flagged
        ):
            health.schema_stall_flagged = True
            log.error(
                "pubsub topic stuck: repeated schema-fetch failures — the schema looks "
                "permanently unfetchable; the topic is replaying the same position forever",
                topic=topic,
                consecutive_failures=health.consecutive_schema_fetch_failures,
            )
            self._metrics.pubsub_decode_stalls.labels(topic=topic).inc()

    def _note_schema_fetch_success(self, topic: str) -> None:
        """A successful decode proves the schema is fetchable — reset the streak."""
        health = self._health(topic)
        health.consecutive_schema_fetch_failures = 0
        health.schema_stall_flagged = False

    def _note_decode_batch(self, topic: str, total: int, failures: int) -> None:
        """Track a batch's decode outcome on *topic*; flag+alert if stuck (#43).

        A no-op for empty batches (keepalives) — they signal neither progress
        nor its absence.
        """
        if total == 0:
            return
        health = self._health(topic)
        if failures == total:
            health.consecutive_decode_failure_batches += 1
            if (
                health.consecutive_decode_failure_batches >= _DECODE_FAILURE_STALL_BATCHES
                and not health.decode_stall_flagged
            ):
                health.decode_stall_flagged = True
                log.error(
                    "pubsub topic stuck: consecutive batches at 100% decode failure — a "
                    "systemic schema/codec incompatibility is dropping every event on "
                    "this topic",
                    topic=topic,
                    consecutive_batches=health.consecutive_decode_failure_batches,
                )
                self._metrics.pubsub_decode_stalls.labels(topic=topic).inc()
        else:
            health.consecutive_decode_failure_batches = 0
            health.decode_stall_flagged = False

    async def _metadata(self) -> tuple[AccessToken, list[tuple[str, str]]]:
        """Build the metadata and retain the exact token presented to the RPC."""
        tok = await self._tokens.token()
        org = await self._tokens.org_id()
        return tok, [
            ("accesstoken", tok.value),
            ("instanceurl", tok.instance_url),
            ("tenantid", org),
        ]
