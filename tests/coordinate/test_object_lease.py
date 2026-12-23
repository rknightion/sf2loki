"""Exercise object lease arbitration through Coordinator.run and controlled storage."""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json
import signal
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any, Self
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from pydantic import ValidationError

from sf2loki import doctor
from sf2loki.app import App
from sf2loki.auth.jwt_auth import TokenProvider
from sf2loki.config import LEASE_PROBE_PREFIX, Config, GcsStateConfig, S3StateConfig
from sf2loki.coordinate import gcs_lease, s3_lease
from sf2loki.coordinate.base import StateFenceError
from sf2loki.coordinate.gcs_lease import GcsLeaseCoordinator
from sf2loki.coordinate.s3_lease import S3LeaseCoordinator
from sf2loki.model import Batch, CheckpointToken, LogEntry
from sf2loki.state._object_store import StateStoreConflictError
from sf2loki.state.base import CheckpointStore
from sf2loki.state.gcs_store import GcsCheckpointStore
from sf2loki.state.s3_store import S3CheckpointStore


@dataclass
class _Config:
    bucket: str = "lease-fixture"
    key: str = "lease.json"
    object_name: str = "lease.json"
    region: str | None = None
    endpoint_url: str | None = None
    service_file: Path | None = None
    ttl: timedelta = timedelta(seconds=30)
    renew_interval: timedelta = timedelta(seconds=5)
    holder_id: str = "same-holder-label"


class _S3Error(Exception):
    def __init__(self, code: str, status: int) -> None:
        super().__init__(code)
        self.response = {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}


class _GcsError(Exception):
    def __init__(self, status: int) -> None:
        super().__init__(status)
        self.status = status


@dataclass
class _Body:
    data: bytes
    headers: dict[str, str]
    closed: bool = False

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        self.closed = True

    async def read(self, size: int = -1) -> bytes:
        end = size if size >= 0 else len(self.data)
        chunk, self.data = self.data[:end], self.data[end:]
        return chunk


@dataclass
class _Backend:
    s3: bool
    data: bytes | None = None
    etag: str | None = None
    generation: int = 0
    reads: int = 0
    write_tokens: list[str] = field(default_factory=list)
    streams: list[_Body] = field(default_factory=list)
    read_error: Exception | None = None
    lose_ack: bool = False
    before_write: Callable[[], Awaitable[None]] | None = None
    bucket: str = "lease-fixture"
    name: str = "lease.json"
    ignore_match: bool = False
    delete_tokens: list[str] = field(default_factory=list)

    @property
    def version(self) -> str | None:
        return self.etag if self.s3 else str(self.generation) if self.data is not None else None

    def set_body(self, data: bytes) -> None:
        self.data = data
        self.generation += 1
        self.etag = f'"{hashlib.sha256(data).hexdigest()}"'

    def _read(self) -> _Body:
        self.reads += 1
        if self.read_error is not None:
            raise self.read_error
        if self.data is None:
            raise _S3Error("NoSuchKey", 404) if self.s3 else _GcsError(404)
        body = _Body(self.data, {"x-goog-generation": str(self.generation)})
        self.streams.append(body)
        return body

    async def _write(self, token: str, data: bytes, *, absent: str) -> None:
        self.write_tokens.append(token)
        if self.before_write is not None:
            await self.before_write()
        ignores_condition = self.ignore_match and token != absent
        if not ignores_condition and token != (self.version if self.data is not None else absent):
            raise _S3Error("PreconditionFailed", 412) if self.s3 else _GcsError(412)
        self.set_body(data)
        if self.lose_ack:
            self.lose_ack = False
            raise TimeoutError

    async def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        assert (Bucket, Key) == (self.bucket, self.name)
        return {"Body": self._read(), "ETag": self.etag}

    async def put_object(self, *, Body: bytes, **kwargs: Any) -> dict[str, str | None]:
        assert (kwargs.pop("Bucket"), kwargs.pop("Key")) == (self.bucket, self.name)
        if self.bucket == "lease-fixture":
            assert kwargs.pop("ContentType") == "application/json"
        ((name, token),) = kwargs.items()
        assert name == ("IfNoneMatch" if token == "*" else "IfMatch")
        await self._write(token, Body, absent="*")
        return {"ETag": self.etag}

    async def delete_object(self, *, Bucket: str, Key: str, IfMatch: str) -> None:
        assert (Bucket, Key) == (self.bucket, self.name)
        self._delete(IfMatch)

    async def download_stream(self, bucket: str, object_name: str) -> _Body:
        assert (bucket, object_name) == (self.bucket, self.name)
        return self._read()

    async def download_metadata(self, bucket: str, object_name: str) -> dict[str, str]:
        assert (bucket, object_name) == (self.bucket, self.name)
        if self.data is None:
            raise _GcsError(404)
        return {"generation": str(self.generation)}

    async def download(self, bucket: str, object_name: str) -> bytes:
        assert (bucket, object_name) == (self.bucket, self.name)
        assert self.data is not None
        return self.data

    async def upload(
        self, bucket: str, object_name: str, data: bytes, **kwargs: Any
    ) -> dict[str, str]:
        assert (bucket, object_name) == (self.bucket, self.name)
        if self.bucket == "lease-fixture":
            assert kwargs["force_resumable_upload"] is False
            assert kwargs["metadata"] == {"cache-control": "no-store"}
        await self._write(kwargs["parameters"]["ifGenerationMatch"], data, absent="0")
        return {"generation": str(self.generation)}

    async def delete(self, bucket: str, object_name: str, *, params: dict[str, str]) -> None:
        assert (bucket, object_name) == (self.bucket, self.name)
        self._delete(params["ifGenerationMatch"])

    def _delete(self, token: str) -> None:
        self.delete_tokens.append(token)
        assert token == self.version
        self.data = self.etag = None


@dataclass
class _Clock:
    now: float = 0
    ticks: asyncio.Queue[tuple[float, asyncio.Event]] = field(default_factory=asyncio.Queue)
    pending: tuple[float, asyncio.Event] | None = None

    def monotonic(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        resumed = asyncio.Event()
        self.ticks.put_nowait((seconds, resumed))
        await resumed.wait()

    async def paused(self) -> None:
        if self.pending is None:
            self.pending = await self.ticks.get()

    async def advance(self, delay: float | None = None) -> None:
        await self.paused()
        assert self.pending is not None
        (seconds, resumed), self.pending = self.pending, None
        self.now += seconds if delay is None else delay
        resumed.set()


class _Replica:
    def __init__(self, backend: _Backend, *, ttl: float = 30) -> None:
        self.clock = _Clock()
        self.stop = asyncio.Event()
        self.closed = False
        self.startup_delay = 0.0
        self.events: list[tuple[str, int | None]] = []
        cls = S3LeaseCoordinator if backend.s3 else GcsLeaseCoordinator

        @asynccontextmanager
        async def factory() -> AsyncGenerator[_Backend]:
            try:
                yield backend
            finally:
                self.closed = True

        self.coordinator = cls(
            _Config(ttl=timedelta(seconds=ttl)),
            client_factory=factory,
            utcnow=lambda: datetime(2030, 1, 1, tzinfo=UTC),
            sleep=self.clock.sleep,
            monotonic=self.clock.monotonic,
        )

    async def acquired(self) -> None:
        self.coordinator.check_fence()
        self.events.append(("acquire", self.coordinator.epoch))
        self.clock.now += self.startup_delay

    async def lost(self) -> None:
        with pytest.raises(StateFenceError):
            self.coordinator.check_fence()
        self.events.append(("lose", self.coordinator.epoch))

    @asynccontextmanager
    async def running(self) -> AsyncGenerator[None]:
        async with asyncio.timeout(3), asyncio.TaskGroup() as group:
            group.create_task(
                self.coordinator.run(on_acquire=self.acquired, on_lose=self.lost, stop=self.stop)
            )
            try:
                yield
            finally:
                self.stop.set()


@pytest.fixture(params=[True, False], ids=["s3", "gcs"])
def backend(request: pytest.FixtureRequest) -> _Backend:
    return _Backend(s3=request.param)


async def test_create_then_renew_with_current_version_and_same_epoch(backend: _Backend) -> None:
    replica = _Replica(backend)
    async with replica.running():
        await replica.clock.paused()
        assert replica.events == [("acquire", 1)]
        first = backend.version
        assert first is not None
        await replica.clock.advance()
        await replica.clock.paused()
        assert backend.write_tokens == ["*" if backend.s3 else "0", first]
        assert backend.version != first
        assert backend.data is not None
        assert json.loads(backend.data)["epoch"] == 1
    assert replica.events == [("acquire", 1), ("lose", 1)]
    assert replica.closed


def _document(*, epoch: int, expires_at: str = "2030-01-01T00:00:00+00:00") -> bytes:
    return json.dumps(
        {"holder": "same-holder-label", "epoch": epoch, "ttl": 30, "expires_at": expires_at}
    ).encode()


@pytest.mark.parametrize("renewal", [False, True], ids=["create", "renew"])
async def test_lost_write_ack_never_grants_or_continues_leadership(
    backend: _Backend, renewal: bool
) -> None:
    replica = _Replica(backend)
    backend.lose_ack = not renewal
    async with replica.running():
        await replica.clock.paused()
        if renewal:
            assert replica.events == [("acquire", 1)]
            backend.lose_ack = True
            await replica.clock.advance()
            await replica.clock.paused()
            expected = [("acquire", 1), ("lose", 1)]
        else:
            expected = []
            await replica.clock.advance()
            await replica.clock.paused()
        assert (
            backend.data is not None
        )  # The write really happened, only its acknowledgement failed.
        assert json.loads(backend.data)["holder"] == replica.coordinator.holder
        assert replica.events == expected
        # Seeing our own label and a newer version must not re-establish ownership.
        confirmed_version = backend.version
        await replica.clock.advance(29)
        await replica.clock.paused()
        assert backend.version == confirmed_version
        assert replica.events == expected
        with pytest.raises(StateFenceError):
            replica.coordinator.check_fence()
        await replica.clock.advance(1)
        await replica.clock.paused()
        assert replica.events == [*expected, ("acquire", 2)]
    assert replica.closed


@pytest.mark.parametrize("expires_at", ["1900-01-01T00:00:00+00:00", "2400-01-01T00:00:00+00:00"])
async def test_two_standbys_contest_only_after_unchanged_version_stales(
    backend: _Backend, expires_at: str
) -> None:
    backend.set_body(_document(epoch=7, expires_at=expires_at))
    first, second = _Replica(backend, ttl=20), _Replica(backend, ttl=20)
    both_writing = asyncio.Event()
    attempts = 0

    async def race() -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 2:
            both_writing.set()
        await both_writing.wait()

    async with first.running(), second.running():
        await first.clock.paused()
        await second.clock.paused()
        assert backend.write_tokens == []  # Even an already-expired wall timestamp is ignored.
        # A different revision restarts the window, although holder and epoch stay the same.
        for replica in (first, second):
            await replica.clock.advance(20)
            await replica.clock.paused()
        assert backend.write_tokens == []  # Use the incumbent's 30s, not our configured 20s.
        backend.set_body(_document(epoch=7, expires_at=expires_at) + b" ")
        old_version = backend.version
        for replica in (first, second):
            await replica.clock.advance(20)
            await replica.clock.paused()
        assert backend.write_tokens == []
        backend.before_write = race
        await first.clock.advance(30)
        await second.clock.advance(30)
        await first.clock.paused()
        await second.clock.paused()
        assert backend.write_tokens == [old_version, old_version]
        assert first.events + second.events == [("acquire", 8)]
        assert backend.data is not None
        assert json.loads(backend.data)["epoch"] == 8
        assert backend.reads == 8  # No post-CAS verification read for either contender.
        assert all(stream.closed for stream in backend.streams)


@pytest.mark.parametrize("failure", ["server", "timeout", "invalid-body"])
async def test_unknown_read_does_not_authorise_a_claim(backend: _Backend, failure: str) -> None:
    body = _document(epoch=7)
    backend.set_body(body)
    replica = _Replica(backend)
    async with replica.running():
        await replica.clock.paused()
        if failure == "server":
            backend.read_error = (
                _S3Error("ServiceUnavailable", 503) if backend.s3 else _GcsError(503)
            )
        elif failure == "timeout":
            backend.read_error = TimeoutError()
        else:
            backend.set_body(b"\xff")
        await replica.clock.advance(31)
        await replica.clock.paused()
        assert backend.write_tokens == []
        assert replica.events == []
        backend.read_error = None
        if failure == "invalid-body":
            backend.set_body(body)
        await replica.clock.advance()
        await replica.clock.paused()
        assert backend.write_tokens == []  # Recovery needs a new observed-staleness window.
        await replica.clock.advance(30)
        await replica.clock.paused()
        assert replica.events == [("acquire", 8)]
        assert all(stream.closed for stream in backend.streams)


async def test_renewal_that_loses_cas_demotes_even_when_holder_label_matches(
    backend: _Backend,
) -> None:
    replica = _Replica(backend)
    async with replica.running():
        await replica.clock.paused()
        first = backend.version

        async def other_holder_won() -> None:
            backend.set_body(_document(epoch=2))

        backend.before_write = other_holder_won
        await replica.clock.advance()
        await replica.clock.paused()
        assert backend.write_tokens == ["*" if backend.s3 else "0", first]
        assert replica.events == [("acquire", 1), ("lose", 1)]
        assert backend.data == _document(epoch=2)
        assert backend.reads == 2  # Initial GET and one standby poll, no verification dance.


async def test_elapsed_startup_cannot_extend_the_prior_confirmation(backend: _Backend) -> None:
    replica = _Replica(backend)
    replica.startup_delay = 30
    async with replica.running():
        await replica.clock.paused()
        assert replica.events == [("acquire", 1), ("lose", 1)]
        assert backend.write_tokens == ["*" if backend.s3 else "0"]


async def test_success_ack_after_prior_deadline_cannot_revive_leader(backend: _Backend) -> None:
    replica = _Replica(backend)
    async with replica.running():
        await replica.clock.paused()
        in_flight, acknowledge = asyncio.Event(), asyncio.Event()

        async def delay_ack() -> None:
            in_flight.set()
            await acknowledge.wait()

        backend.before_write = delay_ack
        await replica.clock.advance()
        await in_flight.wait()
        replica.clock.now = 26  # Past the prior validity (25s), before the proposed new validity.
        with pytest.raises(StateFenceError):
            replica.coordinator.check_fence()
        acknowledge.set()
        await replica.clock.paused()
        assert replica.events == [("acquire", 1), ("lose", 1)]
        assert not replica.coordinator.is_leader


async def test_run_releases_client_and_leadership_when_startup_raises(backend: _Backend) -> None:
    replica = _Replica(backend)

    async def fail_to_start() -> None:
        await replica.acquired()
        msg = "controlled startup failure"
        raise RuntimeError(msg)

    async with asyncio.timeout(3):
        with pytest.raises(RuntimeError, match="controlled startup failure"):
            await replica.coordinator.run(
                on_acquire=fail_to_start, on_lose=replica.lost, stop=replica.stop
            )
    assert replica.events == [("acquire", 1), ("lose", 1)]
    assert replica.closed
    assert not replica.coordinator.is_leader


async def test_access_denied_on_renewal_demotes_and_exits_without_retry(backend: _Backend) -> None:
    replica = _Replica(backend)
    lost = asyncio.Event()

    async def deny_write() -> None:
        raise _S3Error("AccessDenied", 403) if backend.s3 else _GcsError(403)

    async def on_lose() -> None:
        await replica.lost()
        lost.set()

    async with asyncio.timeout(3):
        run = asyncio.create_task(
            replica.coordinator.run(on_acquire=replica.acquired, on_lose=on_lose, stop=replica.stop)
        )
        try:
            await replica.clock.paused()
            backend.before_write = deny_write
            await replica.clock.advance()
            with pytest.raises(RuntimeError, match="refused object lease access"):
                await run
            assert lost.is_set()
            assert replica.closed
            assert len(backend.write_tokens) == 2
            assert backend.reads == 1
        finally:
            replica.stop.set()
            await asyncio.gather(run, return_exceptions=True)


def _config(backend: _Backend, **overrides: Any) -> Config:
    provider = "s3" if backend.s3 else "gcs"
    key_field = "key" if backend.s3 else "object_name"
    coord_type = f"{provider}_lease"
    cfg: dict[str, Any] = {
        "salesforce": {
            "client_id": "cid",
            "username": "svc@example.com",
            "private_key": "DUMMY",
            "org_id": "00D000000000001",
        },
        "sink": {
            "loki": {"url": "http://loki.invalid/loki/api/v1/push", "batch": {"max_entries": 1}}
        },
        "service": {"health_addr": "127.0.0.1:0"},
        "sources": {"pubsub": {"enabled": False}},
        "state": {
            "store": provider,
            provider: {"bucket": "state-fixture", key_field: "state.json"},
        },
        "coordinate": {
            "type": coord_type,
            coord_type: {"bucket": backend.bucket, key_field: backend.name},
        },
    }
    return Config(**(cfg | overrides))


@pytest.mark.parametrize(
    ("field", "value", "error"),
    [
        ("bucket", "   ", "bucket is empty"),
        ("name", "", "is empty"),
        ("name", "state.json.sf2loki-doctor-probe", "reserved doctor probe name"),
        ("name", f"{LEASE_PROBE_PREFIX}live", "reserved doctor probe name"),
        ("ttl", "10s", "less than half the ttl"),
        ("renew_interval", "0s", "renew_interval must be positive"),
    ],
)
def test_invalid_lease_details_rejected_before_wiring(
    backend: _Backend, field: str, value: str, error: str
) -> None:
    config = _config(backend)
    provider = "s3" if backend.s3 else "gcs"
    coord_type = f"{provider}_lease"
    attrs = getattr(config.coordinate, coord_type).model_dump()
    if field == "name":
        field = "key" if backend.s3 else "object_name"
    attrs[field] = value
    with pytest.raises(ValidationError, match=error):
        _config(backend, coordinate={"type": coord_type, coord_type: attrs})


def test_lease_never_shares_checkpoint_object(backend: _Backend) -> None:
    # S3 endpoint aliases must not bypass the collision guard.
    provider = "s3" if backend.s3 else "gcs"
    cfg = {"bucket": backend.bucket}
    if backend.s3:
        cfg.update(key=backend.name, endpoint_url="https://s3-alias.invalid")
    else:
        cfg.update(object_name=backend.name)
    with pytest.raises(ValidationError, match="separate bucket/object pairs"):
        _config(backend, state={"store": provider, provider: cfg})
    with pytest.raises(ValidationError, match=r"requires shared state\.store"):
        _config(backend, state={"store": "file"})
    field = "key" if backend.s3 else "object_name"
    cfg[field], backend.name = "state.json", "state.json-backfill"
    with pytest.raises(ValidationError, match="must not use the backfill checkpoint object"):
        _config(backend, state={"store": provider, provider: cfg})
    cfg[field] = f"{LEASE_PROBE_PREFIX}checkpoint"
    with pytest.raises(ValidationError, match="reserved coordinator doctor probe prefix"):
        _config(backend, state={"store": provider, provider: cfg})


@pytest.mark.parametrize("outcome", ["pass", "permission", "ignores-version"])
async def test_doctor_checks_conditions_without_touching_live_objects(
    backend: _Backend, monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    cfg = _config(backend)
    probe: _Backend | None = None

    @asynccontextmanager
    async def open_probe(probe_cfg: Any) -> AsyncGenerator[_Backend]:
        nonlocal probe
        name = probe_cfg.key if backend.s3 else probe_cfg.object_name
        assert name.startswith(LEASE_PROBE_PREFIX)
        assert name not in {backend.name, "state.json"}
        assert probe_cfg.bucket == backend.bucket
        probe = _Backend(s3=backend.s3, name=name, ignore_match=outcome == "ignores-version")
        if outcome == "permission":

            async def deny() -> None:
                raise _S3Error("AccessDenied", 403) if backend.s3 else _GcsError(403)

            probe.before_write = deny
        yield probe

    monkeypatch.setattr(doctor, "_s3_client" if backend.s3 else "_gcs_client", open_probe)
    kube = AsyncMock(side_effect=AssertionError("object lease must never probe Kubernetes"))
    monkeypatch.setattr(doctor, "_check_coordinator_k8s_lease", kube)

    result = await doctor._check_coordinator(cfg)

    kube.assert_not_called()
    assert probe is not None
    initial_body = b'{"probe":1}'
    first = f'"{hashlib.sha256(initial_body).hexdigest()}"' if backend.s3 else "1"
    absent = "*" if backend.s3 else "0"
    assert probe.data is None  # Removed, or creation denied before any object existed.
    if outcome == "permission":
        assert result.status == "FAIL" and "refused object lease access" in result.detail
        assert probe.write_tokens == [absent]
        assert probe.delete_tokens == []
    else:
        assert probe.write_tokens == [absent, absent, first, first]
        assert len(probe.delete_tokens) == 1
        if outcome == "ignores-version":
            assert result.status == "FAIL" and "stale-version rejection" in result.detail
        else:
            assert result.status == "PASS"


def _store_for(backend: _Backend) -> S3CheckpointStore | GcsCheckpointStore:
    @asynccontextmanager
    async def client() -> AsyncGenerator[_Backend]:
        yield backend

    if backend.s3:
        return S3CheckpointStore(
            S3StateConfig(bucket=backend.bucket, key=backend.name), client_factory=client
        )
    return GcsCheckpointStore(
        GcsStateConfig(bucket=backend.bucket, object_name=backend.name), client_factory=client
    )


@pytest.mark.parametrize("advance_checkpoint", [True, False], ids=["changed", "unchanged"])
async def test_checkpoint_cas_for_pre_takeover_in_flight_write(
    backend: _Backend, advance_checkpoint: bool
) -> None:
    """The checkpoint version, not the lease version, controls an already admitted CAS."""
    state = _Backend(s3=backend.s3, bucket="state-fixture", name="state.json")
    primary, standby = _Replica(backend), _Replica(backend)
    old_store, new_store, reader = (_store_for(state) for _ in range(3))
    old_store.set_fence(primary.coordinator.check_fence)
    new_store.set_fence(standby.coordinator.check_fence)
    submitted, deliver = asyncio.Event(), asyncio.Event()
    old_write: asyncio.Task[None] | None = None

    async def delay_old_checkpoint() -> None:
        submitted.set()
        await deliver.wait()

    try:
        async with primary.running():
            await primary.clock.paused()
            await old_store.commit("source", "initial-pushed")
            before = state.version
            state.before_write = delay_old_checkpoint
            old_write = asyncio.create_task(old_store.commit("source", "old-pushed"))
            await submitted.wait()  # Past the local fence, before the provider compares versions.
            state.before_write = None
            async with standby.running():
                await standby.clock.paused()
                primary.clock.now += 30
                await standby.clock.advance(30)
                await standby.clock.paused()
                assert standby.events == [("acquire", 2)]
                assert not primary.coordinator.is_leader
                if advance_checkpoint:
                    await new_store.commit("source", "new-pushed")
                    assert state.version != before
                deliver.set()
                if advance_checkpoint:
                    with pytest.raises(StateStoreConflictError, match="compare-and-swap race"):
                        await old_write
                    assert await reader.load("source") == "new-pushed"
                else:
                    await old_write
                    assert await reader.load("source") == "old-pushed"
    finally:
        if old_write is not None:
            old_write.cancel()
            await asyncio.gather(old_write, return_exceptions=True)
        for store in (old_store, new_store, reader):
            await store.close()


class _Source:
    name = "offline-source"

    async def events(self, state: CheckpointStore, stop: asyncio.Event) -> AsyncGenerator[LogEntry]:
        yield LogEntry(
            timestamp=datetime(2030, 1, 1, tzinfo=UTC),
            labels={},
            line="synthetic entry",
            structured_metadata={},
            checkpoint=CheckpointToken(key=self.name, value="delivered"),
        )
        await stop.wait()


class _Sink:
    def __init__(self) -> None:
        self.delivered: list[str] = []

    async def push(self, batch: Batch) -> None:
        self.delivered.extend(entry.line for entry in batch.entries)

    async def aclose(self) -> None:
        pass


async def test_app_standby_promotion_and_ambiguous_renewal_fence(
    backend: _Backend, monkeypatch: pytest.MonkeyPatch
) -> None:
    state = _Backend(s3=backend.s3, bucket="state-fixture", name="state.json")
    clock = _Clock()
    backend.set_body(_document(epoch=7))
    spec = Mock(return_value=object())
    monkeypatch.setattr(importlib.util, "find_spec", spec)

    @asynccontextmanager
    async def open_lease() -> AsyncGenerator[_Backend]:
        yield backend

    @asynccontextmanager
    async def open_state(_store: object) -> AsyncGenerator[_Backend]:
        yield state

    module, cls, state_cls = (
        (s3_lease, S3LeaseCoordinator, S3CheckpointStore)
        if backend.s3
        else (gcs_lease, GcsLeaseCoordinator, GcsCheckpointStore)
    )
    monkeypatch.setattr(
        module,
        cls.__name__,
        partial(cls, client_factory=open_lease, sleep=clock.sleep, monotonic=clock.monotonic),
    )
    monkeypatch.setattr(state_cls, "_default_client_factory", open_state)
    # A sentinel method makes accidental epoch wiring observable even though the real
    # stores intentionally do not expose one.
    epoch_set = Mock(side_effect=AssertionError("object lease epoch is diagnostic, not a fence"))
    monkeypatch.setattr(state_cls, "set_epoch", epoch_set, raising=False)
    monkeypatch.setattr(TokenProvider, "token", AsyncMock())
    handlers: dict[signal.Signals, Callable[[], None]] = {}
    monkeypatch.setattr(asyncio.get_running_loop(), "add_signal_handler", handlers.__setitem__)
    app = App.build(_config(backend))
    sink = _Sink()
    app._pipeline._sources = [_Source()]
    app._pipeline._sink = sink
    checkpointed = asyncio.Event()

    async def observe_checkpoint() -> None:
        assert sink.delivered == ["synthetic entry"]  # The real pipeline must push first.
        checkpointed.set()

    state.before_write = observe_checkpoint

    async def check_health(status: int, leader: float) -> None:
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{app._health.port}", trust_env=False
        ) as client:
            assert (await client.get("/healthz")).status_code == 200
            ready = await client.get("/readyz")
            assert (ready.status_code, ready.text) == (status, "ready" if leader else "standby")
        assert app._metrics.registry.get_sample_value("sf2loki_leader") == leader

    store = app._pipeline._state
    async with asyncio.timeout(5), asyncio.TaskGroup() as group:
        group.create_task(app.run())
        try:
            await clock.paused()
            await check_health(503, 0)
            assert sink.delivered == []
            with pytest.raises(StateFenceError):
                await store.commit("offline-source", "standby-write")
            assert state.write_tokens == []

            await clock.advance(30)
            await clock.paused()
            await checkpointed.wait()
            await check_health(200, 1)
            assert sink.delivered == ["synthetic entry"]
            assert await store.load("offline-source") == "delivered"

            backend.lose_ack = True
            await clock.advance()
            await clock.paused()
            await check_health(503, 0)
            with pytest.raises(StateFenceError):
                await store.commit("offline-source", "demoted-write")
            assert len(state.write_tokens) == 1
        finally:
            handlers[signal.SIGTERM]()
    epoch_set.assert_not_called()
