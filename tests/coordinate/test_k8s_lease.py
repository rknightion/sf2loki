"""Tests for the Kubernetes Lease coordinator (fake clock + fake sleep, no real waits).

Mirrors ``tests/coordinate/test_file_lease.py``: same ``FakeClock``/``ScriptedSleep``
helpers, same acquire/hold/run coverage, but the lease lives in an in-memory
``FakeLeaseAdapter`` instead of a file, and races are resolved by HTTP 409
(``resourceVersion`` conflict) instead of a rename-then-verify re-read.
"""

from __future__ import annotations

import asyncio
import json
import sys
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace

import httpx
import pytest

from sf2loki import app as app_module
from sf2loki.app import App
from sf2loki.config import Config, K8sLeaseConfig
from sf2loki.coordinate.base import StateFenceError
from sf2loki.coordinate.k8s_lease import (
    K8sLeaseCoordinator,
    K8sLeaseEpochError,
    _Lease,
    _LeaseBody,
    _RealLeaseAdapter,
)
from sf2loki.model import CheckpointToken, LogEntry
from sf2loki.state.base import CheckpointStore
from sf2loki.state.file_store import FileCheckpointStore

_BASE = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


class FakeClock:
    """Controllable wall clock injected as ``utcnow``."""

    def __init__(self, start: datetime = _BASE) -> None:
        self.now = start

    def utcnow(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


class FakeMonotonic:
    """Controllable monotonic clock injected as ``monotonic``.

    Separate from :class:`FakeClock` (the wall clock / ``utcnow``) on
    purpose: the whole point of the observedTime fix (#51) is that lease
    expiry is judged against THIS clock, never the wall clock either side
    writes into ``renewTime``.
    """

    def __init__(self, start: float = 0.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class ScriptedSleep:
    """Instant async sleep that runs a scripted side-effect per call.

    Each entry in *actions* is a callable (or None) invoked on the matching
    ``sleep`` call, letting a test mutate the fake lease / set the stop event
    at a precise point in the coordinator's loop without ever waiting for
    real time.
    """

    def __init__(self, actions: list[Callable[[], None] | None] | None = None) -> None:
        self._actions = list(actions or [])
        self.calls = 0

    async def __call__(self, seconds: float) -> None:
        idx = self.calls
        self.calls += 1
        if idx < len(self._actions):
            action = self._actions[idx]
            if action is not None:
                action()


class FakeApiException(Exception):
    """Duck-typed exception matching the ``.status`` shape the coordinator inspects."""

    def __init__(self, status: int) -> None:
        super().__init__(f"fake api error: status={status}")
        self.status = status


class FakeLeaseAdapter:
    """In-memory single-lease slot with a ``resourceVersion`` counter.

    Mirrors the narrow adapter contract the coordinator depends on:
    ``read_lease``/``create_lease``/``replace_lease``, each operating on
    ``_LeaseBody``/``_Lease`` — never a real ``kubernetes_asyncio`` type.
    """

    def __init__(self) -> None:
        self._lease: _Lease | None = None
        self._version = 0

    def seed(
        self,
        holder: str,
        renew_time: datetime | None,
        duration: float | None,
        transitions: int | None = None,
    ) -> None:
        self._version += 1
        self._lease = _Lease(
            holder=holder,
            renew_time=renew_time,
            duration=duration,
            resource_version=str(self._version),
            transitions=transitions,
        )

    async def read_lease(self) -> _Lease | None:
        if self._lease is None:
            raise FakeApiException(status=404)
        return self._lease

    async def create_lease(self, body: _LeaseBody) -> _Lease:
        if self._lease is not None:
            raise FakeApiException(status=409)
        self._version += 1
        self._lease = _Lease(
            holder=body.holder,
            renew_time=body.renew_time,
            duration=body.duration,
            resource_version=str(self._version),
            transitions=body.transitions,
        )
        return self._lease

    async def replace_lease(self, body: _LeaseBody) -> _Lease:
        current = self._lease
        if current is None or current.resource_version != body.resource_version:
            raise FakeApiException(status=409)
        self._version += 1
        self._lease = _Lease(
            holder=body.holder,
            renew_time=body.renew_time,
            duration=body.duration,
            resource_version=str(self._version),
            transitions=body.transitions,
        )
        return self._lease


class RecordingApiFactory:
    """Wraps a :class:`FakeLeaseAdapter` in an async-context-manager factory,
    recording whether the CM was entered/exited so ``run`` lifecycle tests can
    assert no session leak."""

    def __init__(self, adapter: FakeLeaseAdapter) -> None:
        self.adapter = adapter
        self.entered = False
        self.exited = False

    def __call__(self) -> AbstractAsyncContextManager[FakeLeaseAdapter]:
        @asynccontextmanager
        async def _cm() -> AsyncGenerator[FakeLeaseAdapter]:
            self.entered = True
            try:
                yield self.adapter
            finally:
                self.exited = True

        return _cm()


def _cfg(*, duration: int = 30, renew: int = 10) -> K8sLeaseConfig:
    return K8sLeaseConfig(
        namespace="ns",
        name="l",
        lease_duration=timedelta(seconds=duration),
        renew_interval=timedelta(seconds=renew),
    )


def _coord(
    adapter: FakeLeaseAdapter,
    *,
    holder: str = "B",
    utcnow: Callable[[], datetime] | None = None,
    sleep: Callable[[float], object] | None = None,
    monotonic: Callable[[], float] | None = None,
    cfg: K8sLeaseConfig | None = None,
) -> K8sLeaseCoordinator:
    coord = K8sLeaseCoordinator(
        cfg or _cfg(),
        holder=holder,
        utcnow=utcnow or FakeClock().utcnow,
        sleep=sleep or ScriptedSleep(),  # type: ignore[arg-type]
        monotonic=monotonic or FakeMonotonic(),
        api_factory=RecordingApiFactory(adapter),  # type: ignore[arg-type]
    )
    coord._api = adapter  # type: ignore[attr-defined]
    return coord


# --------------------------------------------------------------------------
# Adapter read
# --------------------------------------------------------------------------


async def test_read_absent_returns_none() -> None:
    coord = _coord(FakeLeaseAdapter())
    assert await coord._read() is None


async def test_failed_read_is_not_a_confirmed_missing_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter = FakeLeaseAdapter()
    stop = asyncio.Event()
    coord = _coord(adapter, sleep=ScriptedSleep([stop.set]))
    read = adapter.read_lease

    async def unreachable() -> _Lease | None:
        raise FakeApiException(status=500)

    monkeypatch.setattr(adapter, "read_lease", unreachable)
    assert await coord._acquire(stop) is None
    with pytest.raises(FakeApiException, match="404"):
        await read()


async def test_read_existing_lease() -> None:
    adapter = FakeLeaseAdapter()
    adapter.seed("A", _BASE, 30)
    coord = _coord(adapter)
    lease = await coord._read()
    assert lease is not None
    assert lease.holder == "A"
    assert lease.resource_version == "1"


async def test_read_error_is_treated_as_absent_without_clobbering(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter = FakeLeaseAdapter()
    adapter.seed("A", _BASE, 30)
    read = adapter.read_lease
    before = await read()
    assert before is not None and before.holder == "A"
    stop = asyncio.Event()
    coord = _coord(adapter, sleep=ScriptedSleep([None, stop.set]))
    reads = 0

    async def read_after_blip() -> _Lease | None:
        nonlocal reads
        reads += 1
        if reads == 1:
            raise FakeApiException(status=500)
        return await read()

    monkeypatch.setattr(adapter, "read_lease", read_after_blip)

    assert await coord._acquire(stop) is None
    assert stop.is_set()
    assert reads >= 2, "the standby must recover from the read error"
    # Pin the safety outcome, not the implementation's absent-lease sentinel.
    assert await read() == before


# --------------------------------------------------------------------------
# Optional Lease fields (#62): holderIdentity/renewTime/leaseDurationSeconds
# are all OPTIONAL in coordination.k8s.io/v1
# --------------------------------------------------------------------------


def test_lease_is_stale_when_fields_missing() -> None:
    """Missing renewTime/duration means never-renewed -> immediately
    claimable; missing holderIdentity means unheld -> also immediately
    claimable. Only a fully-populated, held lease can be "not stale"."""
    assert _Lease(holder="", renew_time=None, duration=None, resource_version="1").is_stale(0.0)
    assert _Lease(holder="A", renew_time=_BASE, duration=None, resource_version="1").is_stale(0.0)
    assert _Lease(holder="A", renew_time=None, duration=30, resource_version="1").is_stale(0.0)
    assert _Lease(holder="", renew_time=_BASE, duration=30, resource_version="1").is_stale(0.0)

    held = _Lease(holder="A", renew_time=_BASE, duration=30, resource_version="1")
    assert held.is_stale(0.0) is False
    assert held.is_stale(30.0) is True


class _FakeV1Meta:
    def __init__(self, resource_version: str) -> None:
        self.resource_version = resource_version


class _FakeV1Spec:
    def __init__(
        self,
        holder_identity: str | None = None,
        renew_time: datetime | None = None,
        lease_duration_seconds: int | None = None,
        lease_transitions: int | None = None,
    ) -> None:
        self.holder_identity = holder_identity
        self.renew_time = renew_time
        self.lease_duration_seconds = lease_duration_seconds
        self.lease_transitions = lease_transitions


class _FakeV1Lease:
    def __init__(self, spec: _FakeV1Spec, resource_version: str) -> None:
        self.spec = spec
        self.metadata = _FakeV1Meta(resource_version)


def test_from_v1_lease_tolerates_all_null_optional_fields() -> None:
    """A pre-existing Lease with every optional field null (e.g. a bare
    ``kubectl create``d Lease, or one written by another controller) must not
    crash the adapter -- it parses into an immediately-claimable, unheld
    ``_Lease``."""
    v1_lease = _FakeV1Lease(_FakeV1Spec(), resource_version="7")

    lease = _RealLeaseAdapter._from_v1_lease(v1_lease)

    assert lease.holder == ""
    assert lease.renew_time is None
    assert lease.duration is None
    assert lease.transitions is None
    assert lease.resource_version == "7"
    assert lease.is_stale(0.0) is True


def test_from_v1_lease_tolerates_null_duration_only() -> None:
    from sf2loki.coordinate.k8s_lease import _RealLeaseAdapter

    v1_lease = _FakeV1Lease(
        _FakeV1Spec(holder_identity="A", renew_time=_BASE, lease_duration_seconds=None),
        resource_version="2",
    )

    lease = _RealLeaseAdapter._from_v1_lease(v1_lease)

    assert lease.holder == "A"
    assert lease.renew_time == _BASE
    assert lease.duration is None
    assert lease.is_stale(0.0) is True


def test_from_v1_lease_tolerates_null_renew_time_only() -> None:
    from sf2loki.coordinate.k8s_lease import _RealLeaseAdapter

    v1_lease = _FakeV1Lease(
        _FakeV1Spec(holder_identity="A", renew_time=None, lease_duration_seconds=30),
        resource_version="3",
    )

    lease = _RealLeaseAdapter._from_v1_lease(v1_lease)

    assert lease.holder == "A"
    assert lease.renew_time is None
    assert lease.duration == 30.0
    assert lease.is_stale(0.0) is True


async def test_adapter_round_trips_transitions_with_resource_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sdk = ModuleType("kubernetes_asyncio")
    sdk.client = SimpleNamespace(
        V1Lease=SimpleNamespace, V1ObjectMeta=SimpleNamespace, V1LeaseSpec=SimpleNamespace
    )
    monkeypatch.setitem(sys.modules, "kubernetes_asyncio", sdk)

    class Api:
        async def create_namespaced_lease(self, namespace: str, body: SimpleNamespace):
            body.metadata.resource_version = "11"
            return body

        async def replace_namespaced_lease(self, name: str, namespace: str, body: SimpleNamespace):
            assert body.metadata.resource_version == "11"
            body.metadata.resource_version = "12"
            return body

    adapter = _RealLeaseAdapter(Api(), _cfg())
    created = await adapter.create_lease(_LeaseBody("A", _BASE, 30, None, transitions=1))
    taken = await adapter.replace_lease(
        _LeaseBody("B", _BASE, 30, created.resource_version, transitions=2)
    )
    assert (created.transitions, taken.transitions) == (1, 2)
    assert (created.resource_version, taken.resource_version) == ("11", "12")


async def test_adapter_never_advertises_a_shorter_lease_than_the_holder_keeps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The API stores whole seconds. Rounding 2.5 down would let a standby take
    over while the holder still counts itself as leader."""
    sdk = ModuleType("kubernetes_asyncio")
    sdk.client = SimpleNamespace(
        V1Lease=SimpleNamespace, V1ObjectMeta=SimpleNamespace, V1LeaseSpec=SimpleNamespace
    )
    monkeypatch.setitem(sys.modules, "kubernetes_asyncio", sdk)

    class Api:
        async def create_namespaced_lease(self, namespace: str, body: SimpleNamespace):
            body.metadata.resource_version = "11"
            return body

        async def replace_namespaced_lease(self, name: str, namespace: str, body: SimpleNamespace):
            return body

    adapter = _RealLeaseAdapter(Api(), _cfg())
    created = await adapter.create_lease(_LeaseBody("A", _BASE, 2.5, None, transitions=1))
    renewed = await adapter.replace_lease(_LeaseBody("A", _BASE, 2.5, "11", transitions=1))
    assert (created.duration, renewed.duration) == (3.0, 3.0)


async def test_acquire_takes_over_lease_with_null_renew_time_and_duration() -> None:
    """A pre-existing Lease with a null renewTime/duration is treated as
    expired/claimable -- not a crash, and not a doomed ``create_lease`` call
    against an object that already exists (#62)."""
    adapter = FakeLeaseAdapter()
    adapter.seed("", None, None)  # unheld, never renewed

    coord = _coord(adapter, holder="B")
    stop = asyncio.Event()

    acquired = await coord._acquire(stop)
    assert acquired is not None
    lease = await coord._read()
    assert lease is not None
    assert lease.holder == "B"
    assert lease.transitions == coord.epoch == 1


# --------------------------------------------------------------------------
# Acquire / takeover
# --------------------------------------------------------------------------


async def test_takeover_after_expiry() -> None:
    """A standby replaces a foreign lease once ITS OWN (monotonic) observation
    window has elapsed since it first saw this resourceVersion -- not merely
    because the wall-clock renewTime already looks old (the observedTime
    pattern adopted for #51: the leader's/observer's wall clock is never
    trusted for expiry)."""
    adapter = FakeLeaseAdapter()
    adapter.seed("A", _BASE, 30, transitions=3)  # renewTime already looks stale by wall clock

    clock = FakeClock(_BASE + timedelta(seconds=40))  # observer's wall clock: also past expiry
    mono = FakeMonotonic()
    stop = asyncio.Event()

    def advance_past_duration() -> None:
        mono.advance(30)  # >= lease_duration of OBSERVED (monotonic) time

    sleep = ScriptedSleep([advance_past_duration])
    coord = _coord(adapter, holder="B", utcnow=clock.utcnow, sleep=sleep, monotonic=mono)

    acquired = await coord._acquire(stop)
    assert acquired is not None
    lease = await coord._read()
    assert lease is not None
    assert lease.holder == "B"
    assert lease.transitions == coord.epoch == 4


async def test_wall_clock_skew_does_not_trigger_premature_takeover() -> None:
    """A standby whose wall clock races far ahead of the leader's (or whose
    leader's clock runs slow) must not treat a live, actively-renewed lease as
    expired just because renewTime + duration is long past by wall clock --
    expiry is judged purely by how long the OBSERVER has seen this exact
    resourceVersion on its own monotonic clock (#51)."""
    adapter = FakeLeaseAdapter()
    adapter.seed("A", _BASE, 30)  # duration 30s per the (possibly skewed) leader clock

    # The observer's wall clock is wildly ahead of renewTime + duration -- under
    # the old renew_time-vs-observer-wall-clock comparison this would already
    # look expired by 970s.
    clock = FakeClock(_BASE + timedelta(seconds=1000))
    mono = FakeMonotonic()
    stop = asyncio.Event()

    def advance_short_of_duration() -> None:
        mono.advance(29)  # < lease_duration (30) of OBSERVED time

    sleep = ScriptedSleep([advance_short_of_duration, stop.set])
    coord = _coord(adapter, holder="B", utcnow=clock.utcnow, sleep=sleep, monotonic=mono)

    assert await coord._acquire(stop) is None  # never took over
    lease = await coord._read()
    assert lease is not None
    assert lease.holder == "A"


async def test_observation_window_resets_when_lease_renews() -> None:
    """If the leader actually renews (bumping resourceVersion) before the
    observer's window elapses, the staleness clock resets -- an actively
    renewed lease is never taken over, no matter how stale it looks by wall
    clock alone (#51)."""
    adapter = FakeLeaseAdapter()
    adapter.seed("A", _BASE, 30)

    clock = FakeClock(_BASE + timedelta(seconds=1000))  # looks ancient by wall clock
    mono = FakeMonotonic()
    stop = asyncio.Event()

    def renew_then_advance() -> None:
        # Would exceed the window if the renewal did NOT reset it.
        mono.advance(35)
        adapter.seed("A", clock.now, 30)  # leader renews -> new resourceVersion

    sleep = ScriptedSleep([renew_then_advance, stop.set])
    coord = _coord(adapter, holder="B", utcnow=clock.utcnow, sleep=sleep, monotonic=mono)

    assert await coord._acquire(stop) is None
    lease = await coord._read()
    assert lease is not None
    assert lease.holder == "A"


async def test_acquire_absent_lease() -> None:
    adapter = FakeLeaseAdapter()
    clock = FakeClock()
    coord = _coord(adapter, holder="B", utcnow=clock.utcnow, sleep=ScriptedSleep())

    assert await coord._acquire(asyncio.Event()) is not None
    lease = await coord._read()
    assert lease is not None
    assert lease.holder == "B"
    assert lease.transitions == coord.epoch == 1


async def test_acquire_returns_false_when_stop_fires_during_standby() -> None:
    """A live foreign holder keeps us standing by; stop ends the wait, no takeover."""
    adapter = FakeLeaseAdapter()
    adapter.seed("A", _BASE, 30)  # live: expires at +30s

    clock = FakeClock()
    stop = asyncio.Event()
    sleep = ScriptedSleep([stop.set])  # first poll -> shut down
    coord = _coord(adapter, holder="B", utcnow=clock.utcnow, sleep=sleep)

    assert await coord._acquire(stop) is None
    lease = await coord._read()
    assert lease is not None
    assert lease.holder == "A"  # never contested a live lease


async def _assert_acquire_recovers_from_write_error(
    monkeypatch: pytest.MonkeyPatch, *, takeover: bool, stop_on_backoff: bool
) -> None:
    adapter = FakeLeaseAdapter()
    clock = FakeClock()
    mono = FakeMonotonic()
    stop = asyncio.Event()
    operation = "replace_lease" if takeover else "create_lease"
    actions: list[Callable[[], None] | None] = []
    if takeover:
        adapter.seed("A", clock.now, 30)
        actions.append(lambda: mono.advance(30))
    before = await adapter.read_lease() if takeover else None
    write = adapter.replace_lease if takeover else adapter.create_lease
    attempts: list[_LeaseBody] = []

    async def write_after_blip(body: _LeaseBody) -> _Lease:
        attempts.append(body)
        if len(attempts) == 1:
            raise FakeApiException(status=500)
        return await write(body)

    actions.extend([stop.set if stop_on_backoff else lambda: clock.advance(10), stop.set])
    coord = _coord(adapter, utcnow=clock.utcnow, sleep=ScriptedSleep(actions), monotonic=mono)
    monkeypatch.setattr(adapter, operation, write_after_blip)

    acquired = await coord._acquire(stop)

    expected_version = before.resource_version if before else None
    assert [body.resource_version for body in attempts] == [expected_version] * (
        1 if stop_on_backoff else 2
    )
    if stop_on_backoff:
        assert stop.is_set()
        assert acquired is None
        if takeover:
            assert await adapter.read_lease() == before
        else:
            with pytest.raises(FakeApiException) as exc:
                await adapter.read_lease()
            assert exc.value.status == 404
    else:
        assert acquired is not None
        assert acquired == await adapter.read_lease()
        assert acquired.holder == coord.holder
        assert acquired.renew_time == _BASE + timedelta(seconds=10)


@pytest.mark.parametrize("stop_on_backoff", [False, True], ids=["retry", "stop"])
async def test_acquire_retries_on_non_conflict_create_error(
    monkeypatch: pytest.MonkeyPatch, stop_on_backoff: bool
) -> None:
    await _assert_acquire_recovers_from_write_error(
        monkeypatch, takeover=False, stop_on_backoff=stop_on_backoff
    )


@pytest.mark.parametrize("stop_on_backoff", [False, True], ids=["retry", "stop"])
async def test_lost_create_race_backs_off(stop_on_backoff: bool) -> None:
    """Two standbys race to create an absent lease; the loser gets 409 and retries
    without ever declaring leadership."""
    adapter = FakeLeaseAdapter()
    clock = FakeClock()
    stop = asyncio.Event()

    def competitor_creates() -> None:
        adapter.seed("A", clock.now, 30)

    # sleep #0 = back-off after losing the create race; sleep #1 = stop.
    sleep = ScriptedSleep([stop.set] if stop_on_backoff else [None, stop.set])
    coord = _coord(adapter, holder="B", utcnow=clock.utcnow, sleep=sleep)

    # Simulate the competitor landing its create just before ours, by seeding
    # the adapter right before B's create attempt via a patched create_lease.
    orig_create = adapter.create_lease
    call_count = 0

    async def create_with_race(body: _LeaseBody) -> _Lease:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            competitor_creates()
        return await orig_create(body)

    adapter.create_lease = create_with_race  # type: ignore[method-assign]

    assert await coord._acquire(stop) is None
    assert stop.is_set()
    assert sleep.calls == (1 if stop_on_backoff else 2)
    lease = await coord._read()
    assert lease is not None
    assert lease.holder == "A"


@pytest.mark.parametrize("stop_on_backoff", [False, True], ids=["retry", "stop"])
async def test_acquire_retries_on_non_conflict_replace_error(
    monkeypatch: pytest.MonkeyPatch, stop_on_backoff: bool
) -> None:
    await _assert_acquire_recovers_from_write_error(
        monkeypatch, takeover=True, stop_on_backoff=stop_on_backoff
    )


@pytest.mark.parametrize("stop_on_backoff", [False, True], ids=["retry", "stop"])
async def test_lost_replace_race_backs_off(stop_on_backoff: bool) -> None:
    """409 on replacing a lease we've observed as stale (via our own
    monotonic clock, see #51) means we lost the CAS."""
    adapter = FakeLeaseAdapter()
    adapter.seed("A", _BASE, 30)

    clock = FakeClock(_BASE + timedelta(seconds=40))
    mono = FakeMonotonic()
    stop = asyncio.Event()

    orig_replace = adapter.replace_lease
    call_count = 0

    async def replace_with_race(body: _LeaseBody) -> _Lease:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            # Someone else replaced it first, bumping the resource_version
            # and holder out from under our stale-read body.
            adapter.seed("C", clock.now, 30)
        return await orig_replace(body)

    adapter.replace_lease = replace_with_race  # type: ignore[method-assign]

    def advance_past_duration() -> None:
        mono.advance(30)  # reach our own observation window before contesting

    # sleep #0 = standby wait before our observation window elapses;
    # sleep #1 = back-off after losing the replace race;
    # sleep #2 = C's freshly-renewed lease resets our window -> stop.
    sleep = ScriptedSleep(
        [advance_past_duration, stop.set]
        if stop_on_backoff
        else [advance_past_duration, None, stop.set]
    )
    coord = _coord(adapter, holder="B", utcnow=clock.utcnow, sleep=sleep, monotonic=mono)

    assert await coord._acquire(stop) is None
    assert stop.is_set()
    assert sleep.calls == (2 if stop_on_backoff else 3)
    lease = await coord._read()
    assert lease is not None
    assert lease.holder == "C"


# --------------------------------------------------------------------------
# Hold / renew
# --------------------------------------------------------------------------


async def test_hold_renews_until_stop() -> None:
    adapter = FakeLeaseAdapter()
    clock = FakeClock()
    coord = _coord(adapter, holder="B", utcnow=clock.utcnow, sleep=ScriptedSleep())
    acquired = await coord._acquire(asyncio.Event())
    assert acquired is not None

    stop = asyncio.Event()
    coord._sleep = ScriptedSleep([None, None, stop.set])  # type: ignore[assignment]

    await coord._hold(stop, acquired)
    lease = await coord._read()
    assert lease is not None
    assert lease.holder == "B"  # still ours; stop ended the loop, not a loss
    assert lease.resource_version == "3"  # create plus two renews reached the fake API
    assert lease.transitions == coord.epoch == 1


async def test_hold_surrenders_when_reread_shows_foreign_holder() -> None:
    """Surrender when the pre-renew read sees a different holder."""
    adapter = FakeLeaseAdapter()
    clock = FakeClock()
    coord = _coord(adapter, holder="B", utcnow=clock.utcnow, sleep=ScriptedSleep())
    acquired = await coord._acquire(asyncio.Event())
    assert acquired is not None

    def foreign_takes_over() -> None:
        adapter.seed("A", clock.now, 30)

    stop = asyncio.Event()
    coord._sleep = ScriptedSleep([foreign_takes_over, stop.set])  # type: ignore[assignment]

    await coord._hold(stop, acquired)
    assert not stop.is_set(), "a foreign holder must cause surrender before another wait"
    lease = await coord._read()
    assert lease is not None
    assert lease.holder == "A"


async def test_hold_surrenders_on_renewal_cas_conflict(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter = FakeLeaseAdapter()
    clock = FakeClock()
    stop = asyncio.Event()
    coord = _coord(adapter, utcnow=clock.utcnow, sleep=ScriptedSleep([None, stop.set]))
    replace = adapter.replace_lease
    attempts: list[_LeaseBody] = []
    transitions: list[str] = []

    async def replace_after_competitor(body: _LeaseBody) -> _Lease:
        current = await adapter.read_lease()
        assert current is not None
        assert current.holder == coord.holder == body.holder
        assert body.resource_version == current.resource_version
        attempts.append(body)
        # The write between our read and replace makes the fake API reject the CAS.
        adapter.seed("A", clock.now, 30)
        return await replace(body)

    async def on_acquire() -> None:
        coord.check_fence()
        transitions.append("acquire")

    async def on_lose() -> None:
        assert not stop.is_set(), "renewal conflict must demote before another wait"
        assert not coord.is_leader
        with pytest.raises(StateFenceError):
            coord.check_fence()
        transitions.append("lose")

    monkeypatch.setattr(adapter, "replace_lease", replace_after_competitor)
    await coord.run(on_acquire=on_acquire, on_lose=on_lose, stop=stop)

    assert len(attempts) == 1
    assert transitions == ["acquire", "lose"]
    lease = await adapter.read_lease()
    assert lease is not None and lease.holder == "A"


async def test_hold_tolerates_transient_error_below_duration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter = FakeLeaseAdapter()
    clock = FakeClock()
    stop = asyncio.Event()
    sleep = ScriptedSleep([lambda: clock.advance(5), lambda: clock.advance(5), stop.set])
    coord = _coord(adapter, utcnow=clock.utcnow, sleep=sleep)
    replace = adapter.replace_lease
    attempts = 0

    async def replace_after_blip(body: _LeaseBody) -> _Lease:
        nonlocal attempts
        attempts += 1
        coord.check_fence()  # Both attempts must be made with leadership.
        if attempts == 1:
            raise FakeApiException(status=500)
        return await replace(body)

    async def on_acquire() -> None:
        coord.check_fence()

    async def on_lose() -> None:
        assert stop.is_set(), "a single transient renewal failure must not demote"

    monkeypatch.setattr(adapter, "replace_lease", replace_after_blip)
    await coord.run(on_acquire=on_acquire, on_lose=on_lose, stop=stop)

    assert attempts == 2
    lease = await adapter.read_lease()
    assert lease is not None and lease.holder == coord.holder
    assert lease.renew_time == _BASE + timedelta(seconds=10)


async def test_hold_tolerates_transient_api_error_then_surrenders_past_duration() -> None:
    """Renewal failing continuously past one lease_duration means the api is
    unreachable — assume the lease lapsed and surrender."""
    adapter = FakeLeaseAdapter()
    clock = FakeClock()
    mono = FakeMonotonic()
    coord = _coord(adapter, holder="B", utcnow=clock.utcnow, sleep=ScriptedSleep(), monotonic=mono)
    acquired = await coord._acquire(asyncio.Event())
    assert acquired is not None

    def jump_past_duration() -> None:
        clock.advance(31)  # > lease_duration (30)
        mono.advance(31)

    coord._sleep = ScriptedSleep([jump_past_duration])  # type: ignore[assignment]

    async def boom(body: _LeaseBody) -> _Lease:
        raise FakeApiException(status=500)

    adapter.replace_lease = boom  # type: ignore[method-assign]
    stop = asyncio.Event()

    await coord._hold(stop, acquired)  # returns => surrendered after duration of failure


@pytest.mark.parametrize("wall_step", [-3600, 3600], ids=["back", "forward"])
async def test_outage_expiry_ignores_wall_clock_steps(
    monkeypatch: pytest.MonkeyPatch, wall_step: int
) -> None:
    """A standby can take over 30 elapsed seconds after the last good write.

    The holder must be gone before then, but one failed renewal is not enough
    to end its leadership, whatever the wall clock does.
    """
    adapter = FakeLeaseAdapter()
    wall = FakeClock()
    mono = FakeMonotonic()
    stop = asyncio.Event()
    lost_at: list[float] = []
    stepped = False

    async def sleep(seconds: float) -> None:
        nonlocal stepped
        wall.advance(seconds if stepped else wall_step)
        stepped = True
        mono.advance(seconds)
        if mono.now >= 60:
            stop.set()  # bounds the run when the holder never lets go

    async def unreachable(body: _LeaseBody) -> _Lease:
        raise FakeApiException(status=500)

    async def on_acquire() -> None:
        pass

    async def on_lose() -> None:
        lost_at.append(mono.now)
        stop.set()

    monkeypatch.setattr(adapter, "replace_lease", unreachable)
    coord = _coord(adapter, utcnow=wall.utcnow, sleep=sleep, monotonic=mono)
    await coord.run(on_acquire=on_acquire, on_lose=on_lose, stop=stop)

    assert len(lost_at) == 1
    assert 20 <= lost_at[0] < 30


async def test_late_renewal_does_not_keep_leadership(monkeypatch: pytest.MonkeyPatch) -> None:
    """While a renewal is in flight the lease can lapse, so the fence must close
    without waiting for the reply, and a late reply must not reopen it."""
    adapter = FakeLeaseAdapter()
    mono = FakeMonotonic()
    stop = asyncio.Event()
    replace = adapter.replace_lease
    leading_in_flight: list[bool] = []

    async def slow_replace(body: _LeaseBody) -> _Lease:
        mono.advance(30)
        leading_in_flight.append(coord.is_leader)
        return await replace(body)

    async def on_acquire() -> None:
        coord.check_fence()

    async def on_lose() -> None:
        assert not stop.is_set(), "a late renewal must demote before another wait"
        stop.set()

    monkeypatch.setattr(adapter, "replace_lease", slow_replace)
    coord = _coord(adapter, sleep=ScriptedSleep([None, stop.set]), monotonic=mono)
    await coord.run(on_acquire=on_acquire, on_lose=on_lose, stop=stop)

    assert leading_in_flight == [False]


async def test_hung_renewal_ends_leadership(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter = FakeLeaseAdapter()
    stop = asyncio.Event()

    async def hang(body: _LeaseBody) -> _Lease:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    async def on_acquire() -> None:
        pass

    async def on_lose() -> None:
        stop.set()

    monkeypatch.setattr(adapter, "replace_lease", hang)
    # The request limit is a real timeout, so this test uses the real clock and a tiny lease.
    coord = K8sLeaseCoordinator(
        K8sLeaseConfig(
            lease_duration=timedelta(milliseconds=100), renew_interval=timedelta(milliseconds=10)
        ),
        holder="B",
        api_factory=RecordingApiFactory(adapter),  # type: ignore[arg-type]
    )
    await asyncio.wait_for(coord.run(on_acquire=on_acquire, on_lose=on_lose, stop=stop), timeout=5)
    assert stop.is_set()


async def test_claim_confirmed_after_expiry_does_not_lead(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter = FakeLeaseAdapter()
    mono = FakeMonotonic()
    stop = asyncio.Event()
    create = adapter.create_lease

    async def slow_create(body: _LeaseBody) -> _Lease:
        mono.advance(30)
        return await create(body)

    async def unexpected_callback() -> None:
        pytest.fail("the lease had lapsed before the claim was confirmed")

    monkeypatch.setattr(adapter, "create_lease", slow_create)
    coord = _coord(adapter, sleep=ScriptedSleep([stop.set]), monotonic=mono)
    await coord.run(on_acquire=unexpected_callback, on_lose=unexpected_callback, stop=stop)
    assert not coord.is_leader


async def test_hold_surrenders_immediately_when_lease_deleted() -> None:
    """A 404 on renew (the Lease was deleted out from under us) surrenders at
    once — NOT tolerated as a transient error until lease_duration elapses, which
    would leave a bounded split-brain window while a standby recreates the lease."""
    adapter = FakeLeaseAdapter()
    clock = FakeClock()
    coord = _coord(adapter, holder="B", utcnow=clock.utcnow, sleep=ScriptedSleep())
    acquired = await coord._acquire(asyncio.Event())
    assert acquired is not None

    async def deleted(body: _LeaseBody) -> _Lease:
        raise FakeApiException(status=404)

    adapter.replace_lease = deleted  # type: ignore[method-assign]
    # The clock never advances, so the "failing past lease_duration" timeout path
    # cannot be what returns — only the 404 special-case can (otherwise this loops
    # forever, since ScriptedSleep never fires stop).
    stop = asyncio.Event()

    await coord._hold(stop, acquired)  # returns promptly => surrendered on the 404


async def test_hold_does_not_adopt_a_replaced_lease_with_the_same_identity() -> None:
    adapter = FakeLeaseAdapter()
    stop = asyncio.Event()
    coord = _coord(
        adapter,
        sleep=ScriptedSleep([lambda: adapter.seed("B", _BASE, 30, transitions=1), stop.set]),
    )
    acquired = await coord._acquire(stop)
    assert acquired is not None

    await coord._hold(stop, acquired)
    lease = await adapter.read_lease()
    assert lease is not None
    assert lease.resource_version == "2"  # replacement was not renewed by the old holder
    assert not stop.is_set()  # surrendered, rather than the next wait ending the run


async def test_hold_returns_when_stop_fires() -> None:
    adapter = FakeLeaseAdapter()
    clock = FakeClock()
    stop = asyncio.Event()
    coord = _coord(adapter, holder="B", utcnow=clock.utcnow, sleep=ScriptedSleep([stop.set]))
    acquired = await coord._acquire(asyncio.Event())
    assert acquired is not None
    await coord._hold(stop, acquired)  # first pause sets stop -> returns immediately


# --------------------------------------------------------------------------
# Fencing
# --------------------------------------------------------------------------


def test_check_fence_raises_when_not_leader() -> None:
    coord = K8sLeaseCoordinator(_cfg(), holder="B")
    with pytest.raises(StateFenceError):
        coord.check_fence()
    coord._is_leader = True
    coord.check_fence()  # no raise while leading


def test_check_fence_does_not_raise_when_leader() -> None:
    coord = K8sLeaseCoordinator(_cfg(), holder="B")
    coord._is_leader = True
    coord.check_fence()


# --------------------------------------------------------------------------
# run(): strict on_acquire / on_lose alternation + adapter lifecycle
# --------------------------------------------------------------------------


async def test_run_pairs_acquire_and_lose() -> None:
    adapter = FakeLeaseAdapter()
    clock = FakeClock()
    stop = asyncio.Event()
    calls: list[str] = []

    async def on_acquire() -> None:
        calls.append("acquire")

    async def on_lose() -> None:
        calls.append("lose")

    def foreign_after_acquire() -> None:
        adapter.seed("A", clock.now, 30)

    # sleeps in order: #0 hold pause (foreign appears -> lose); #1 standby poll (stop).
    sleep = ScriptedSleep([foreign_after_acquire, stop.set])
    factory = RecordingApiFactory(adapter)
    coord = K8sLeaseCoordinator(
        _cfg(),
        holder="B",
        utcnow=clock.utcnow,
        sleep=sleep,
        api_factory=factory,  # type: ignore[arg-type]
    )

    await coord.run(on_acquire=on_acquire, on_lose=on_lose, stop=stop)

    assert calls == ["acquire", "lose"]
    assert coord.is_leader is False


async def test_run_rejects_unconfirmed_claim_response(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter = FakeLeaseAdapter()
    create = adapter.create_lease

    async def create_without_transitions(body: _LeaseBody) -> _Lease:
        acquired = await create(body)
        return replace(acquired, transitions=None)

    monkeypatch.setattr(adapter, "create_lease", create_without_transitions)
    coord = _coord(adapter)

    async def unexpected_callback() -> None:
        pytest.fail("the write response did not confirm leadership")

    with pytest.raises(K8sLeaseEpochError, match="did not confirm holder and epoch 1"):
        await coord.run(
            on_acquire=unexpected_callback, on_lose=unexpected_callback, stop=asyncio.Event()
        )
    assert not coord.is_leader
    assert coord.epoch == 0


async def test_run_enters_and_exits_api_factory() -> None:
    """The injected factory's CM must be entered on start and exited when run
    returns, so the aiohttp session backing the real adapter can't leak."""
    adapter = FakeLeaseAdapter()
    clock = FakeClock()
    stop = asyncio.Event()
    sleep = ScriptedSleep([stop.set])  # standby poll -> stop immediately
    factory = RecordingApiFactory(adapter)
    coord = K8sLeaseCoordinator(
        _cfg(),
        holder="B",
        utcnow=clock.utcnow,
        sleep=sleep,
        api_factory=factory,  # type: ignore[arg-type]
    )

    async def on_acquire() -> None:
        pass

    async def on_lose() -> None:
        pass

    # No lease present and stop fires during standby -> run returns without
    # ever acquiring, but the factory must still be entered + exited.
    adapter.seed("A", clock.now, 30)  # live foreign holder -> standby path
    assert not factory.entered
    await coord.run(on_acquire=on_acquire, on_lose=on_lose, stop=stop)
    assert factory.entered
    assert factory.exited


class _OneEventSource:
    name = "test"

    async def events(self, state: CheckpointStore, stop: asyncio.Event) -> AsyncIterator[LogEntry]:
        yield LogEntry(
            timestamp=_BASE,
            labels={},
            line="test event",
            structured_metadata={},
            checkpoint=CheckpointToken(key="cursor", value="latest"),
        )


class _FakeTokens:
    async def token(self) -> object:
        return object()

    async def org_id(self) -> str:
        return ""


def _build_k8s_app(
    state_path: Path, monkeypatch: pytest.MonkeyPatch, adapter: FakeLeaseAdapter
) -> App:
    cfg = Config(
        salesforce={"client_id": "cid", "username": "svc@example.invalid", "private_key": "DUMMY"},
        sink={"loki": {"url": "http://loki.invalid/loki/api/v1/push"}},
        service={"health_addr": "127.0.0.1:0"},
        state={"store": "file", "file": {"path": state_path}},
        coordinate={"type": "k8s_lease", "k8s_lease": {"identity": "B"}},
        sources={
            "pubsub": {"enabled": False},
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
        },
    )
    find_spec = app_module.importlib.util.find_spec
    monkeypatch.setattr(
        app_module.importlib.util,
        "find_spec",
        lambda name: object() if name == "kubernetes_asyncio" else find_spec(name),
    )
    monkeypatch.setattr(
        K8sLeaseCoordinator, "_default_api_factory", lambda self: RecordingApiFactory(adapter)()
    )
    appn = App.build(cfg)
    appn._tokens = _FakeTokens()  # type: ignore[assignment]
    appn._pipeline._sources = [_OneEventSource()]
    return appn


@pytest.mark.parametrize("previous_epoch", [None, 7], ids=["bootstrap", "resume"])
async def test_k8s_app_persists_verified_epoch_only_after_push(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, previous_epoch: int | None
) -> None:
    state_path = tmp_path / "checkpoints.json"
    original = {"cursor": "previous", "untouched": "keep"}
    if previous_epoch is not None:
        original["__fence_epoch__"] = str(previous_epoch)
    state_path.write_text(json.dumps(original))
    adapter = FakeLeaseAdapter()
    adapter.seed("", None, None, transitions=previous_epoch)
    appn = _build_k8s_app(state_path, monkeypatch, adapter)
    store = appn._pipeline._state
    with pytest.raises(StateFenceError):
        await store.commit("cursor", "not leader")

    def push(_request: httpx.Request) -> httpx.Response:
        assert json.loads(state_path.read_text()) == original
        return httpx.Response(204)

    async with httpx.AsyncClient(transport=httpx.MockTransport(push)) as client:
        appn._pipeline._sink._client = client  # type: ignore[attr-defined]
        await asyncio.wait_for(appn.run(), timeout=5)

    assert json.loads(state_path.read_text()) == {
        "__fence_epoch__": str((previous_epoch or 0) + 1),
        "cursor": "latest",
        "untouched": "keep",
    }


@pytest.mark.parametrize(
    ("lease", "state_contents", "reason"),
    [
        ("missing", '{"__fence_epoch__": "7"}', "Lease is missing"),
        ("missing", "{}", "Lease is missing"),
        ("no-transitions", '{"__fence_epoch__": "7"}', "below the known epoch 7"),
        ("present", None, "cannot verify checkpoint epoch"),
        ("present", '{"__fence_epoch__": "bad"}', "cannot verify checkpoint epoch"),
    ],
    ids=["deleted", "ambiguous-bootstrap", "reset", "unreadable", "invalid-epoch"],
)
async def test_k8s_app_refuses_unverified_epoch_before_claim_or_push(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    lease: str,
    state_contents: str | None,
    reason: str,
) -> None:
    state_path = tmp_path / "checkpoints.json"
    if state_contents is None:
        state_path.mkdir()  # actual read failure, not a mocked epoch hook
    else:
        state_path.write_text(state_contents)
    adapter = FakeLeaseAdapter()
    if lease != "missing":
        adapter.seed("", None, None, transitions=7 if lease == "present" else None)
    appn = _build_k8s_app(state_path, monkeypatch, adapter)
    pushes: list[httpx.Request] = []

    def push(request: httpx.Request) -> httpx.Response:
        pushes.append(request)
        return httpx.Response(204)

    async with httpx.AsyncClient(transport=httpx.MockTransport(push)) as client:
        appn._pipeline._sink._client = client  # type: ignore[attr-defined]
        try:
            with pytest.raises(K8sLeaseEpochError, match=reason):
                await asyncio.wait_for(appn.run(), timeout=5)
        finally:
            assert pushes == [], "attempted a Loki push without a verified fence epoch"
    if lease == "missing":
        with pytest.raises(FakeApiException, match="404"):
            await adapter.read_lease()
    else:
        current = await adapter.read_lease()
        assert current is not None
        assert current.resource_version == "1"  # no claim was written


async def test_newer_k8s_epoch_fences_checkpoint_while_old_holder_still_leads(
    tmp_path: Path,
) -> None:
    adapter = FakeLeaseAdapter()
    old = _coord(adapter, holder="A")
    mono = FakeMonotonic()
    new = _coord(
        adapter, holder="B", monotonic=mono, sleep=ScriptedSleep([lambda: mono.advance(30)])
    )
    state_path = tmp_path / "checkpoints.json"
    old_store = FileCheckpointStore(state_path, exclusive_lock=False)
    old_store.set_fence(old.check_fence)
    old_store.set_epoch(lambda: old.epoch)
    new_store = FileCheckpointStore(state_path, exclusive_lock=False)
    new_store.set_epoch(lambda: new.epoch)
    stop = asyncio.Event()

    async def old_acquired() -> None:
        await old_store.commit("cursor", "previous")
        assert await new._acquire(stop) is not None
        await new_store.commit("cursor", "latest")
        old.check_fence()  # the old holder does not know that it has lost
        with pytest.raises(StateFenceError, match="epoch"):
            await old_store.commit("cursor", "stale")
        stop.set()

    async def old_lost() -> None:
        pass

    await asyncio.wait_for(old.run(on_acquire=old_acquired, on_lose=old_lost, stop=stop), timeout=5)
    assert json.loads(state_path.read_text()) == {"__fence_epoch__": "2", "cursor": "latest"}


# --------------------------------------------------------------------------
# Default api factory / importability without the extra
# --------------------------------------------------------------------------


def test_module_imports_without_kubernetes_asyncio_installed() -> None:
    """Importing the module must never require ``kubernetes_asyncio`` — it is
    only imported lazily inside ``_default_api_factory``."""
    with pytest.raises(ImportError):
        import kubernetes_asyncio  # noqa: F401

    # If we got here the extra genuinely isn't installed in this env, so the fact
    # that sf2loki.coordinate.k8s_lease imported cleanly proves the lazy boundary
    # holds. Reload to confirm it's still importable now.
    import importlib

    import sf2loki.coordinate.k8s_lease as k8s_lease_module

    importlib.reload(k8s_lease_module)
    assert hasattr(k8s_lease_module, "K8sLeaseCoordinator")


async def test_default_api_factory_used_when_none_injected() -> None:
    """Without an injected api_factory and without the k8s extra installed,
    using the default factory raises ImportError (not a cryptic AttributeError)."""
    coord = K8sLeaseCoordinator(_cfg(), holder="B")
    stop = asyncio.Event()
    stop.set()  # ensure run exits promptly if it somehow gets past the factory

    async def on_acquire() -> None:
        pass

    async def on_lose() -> None:
        pass

    with pytest.raises(ImportError):
        await coord.run(on_acquire=on_acquire, on_lose=on_lose, stop=stop)
