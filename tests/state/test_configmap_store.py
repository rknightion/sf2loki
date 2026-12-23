"""Tests for ConfigMapCheckpointStore: batching, CAS, fencing, and multi-org scale."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

import sf2loki.state.configmap_store as cm_module
from sf2loki.app import Pipeline
from sf2loki.config import ConfigError, ConfigMapStateConfig, LokiBatchConfig, StateConfig
from sf2loki.coordinate.base import StateFenceError
from sf2loki.model import Batch, CheckpointToken, LogEntry
from sf2loki.obs.metrics import Metrics
from sf2loki.sources.org_adapter import OrgSource
from sf2loki.state import build_store
from sf2loki.state._object_store import StateObjectCorruptError, StateStoreConflictError
from sf2loki.state.base import CheckpointStore
from sf2loki.state.configmap_store import (
    _DATA_KEY,
    ConfigMapCheckpointError,
    ConfigMapCheckpointStore,
    _ConfigMap,
)

_K8S_DATA_KEY_RE = re.compile(r"^[-._a-zA-Z0-9]+$")


class FakeK8sError(Exception):
    """Mimics kubernetes_asyncio ApiException status + headers without importing the SDK."""

    def __init__(self, status: int, *, headers: dict[str, str] | None = None) -> None:
        super().__init__(f"synthetic k8s API error {status}")
        self.status = status
        self.headers = headers


class FakeConfigMapBackend:
    """In-memory Kubernetes ConfigMap API enforcing key syntax and resourceVersion CAS."""

    def __init__(self, initial: _ConfigMap | None = None) -> None:
        self.cm: _ConfigMap | None = initial
        self._version = (
            int(initial.resource_version) if (initial and initial.resource_version.isdigit()) else 0
        )
        self.actions: list[str] = []
        self.closed = False
        self.read_errors: list[Exception] = []
        self.write_errors: list[Exception] = []
        self.lose_ack = False
        self.strip_write_id = False
        self.drop_rv_on_write = False
        self.on_write_started: asyncio.Event | None = None
        self.release_write: asyncio.Event | None = None

    @asynccontextmanager
    async def connect(self) -> AsyncGenerator[FakeConfigMapBackend]:
        try:
            yield self
        finally:
            self.closed = True

    def _validate_keys(self, data: dict[str, str]) -> None:
        for key in data:
            assert 1 <= len(key) <= 253 and _K8S_DATA_KEY_RE.match(key), (
                f"invalid Kubernetes ConfigMap data key: {key!r}"
            )

    async def read_config_map(self) -> _ConfigMap | None:
        self.actions.append("get")
        if self.read_errors:
            raise self.read_errors.pop(0)
        if self.cm is None:
            raise FakeK8sError(404)
        return self.cm

    async def _apply_write(
        self,
        op: str,
        data: dict[str, str],
        *,
        resource_version: str | None,
        labels: dict[str, str],
        annotations: dict[str, str],
    ) -> _ConfigMap:
        self.actions.append(op)
        self._validate_keys(data)
        if self.on_write_started is not None:
            self.on_write_started.set()
        if self.release_write is not None:
            await self.release_write.wait()
        if self.write_errors:
            raise self.write_errors.pop(0)
        if op == "create":
            if self.cm is not None:
                raise FakeK8sError(409)
        else:
            if self.cm is None or self.cm.resource_version != resource_version:
                raise FakeK8sError(409)
        self._version += 1
        rv = "" if self.drop_rv_on_write else str(self._version)
        stored_annotations = {} if self.strip_write_id else dict(annotations)
        self.cm = _ConfigMap(
            data=dict(data),
            resource_version=str(self._version),
            labels=dict(labels),
            annotations=stored_annotations,
        )
        if self.lose_ack:
            self.lose_ack = False
            raise FakeK8sError(503)
        return _ConfigMap(
            data=dict(data),
            resource_version=rv,
            labels=dict(labels),
            annotations=stored_annotations,
        )

    async def create_config_map(
        self,
        data: dict[str, str],
        *,
        labels: dict[str, str],
        annotations: dict[str, str],
    ) -> _ConfigMap:
        return await self._apply_write(
            "create", data, resource_version=None, labels=labels, annotations=annotations
        )

    async def replace_config_map(
        self,
        data: dict[str, str],
        *,
        resource_version: str,
        labels: dict[str, str],
        annotations: dict[str, str],
    ) -> _ConfigMap:
        return await self._apply_write(
            "replace",
            data,
            resource_version=resource_version,
            labels=labels,
            annotations=annotations,
        )

    def stored_document(self) -> dict[str, str]:
        assert self.cm is not None
        return json.loads(self.cm.data[_DATA_KEY])


def _make_store(
    backend: FakeConfigMapBackend,
    *,
    batch_interval: timedelta = timedelta(0),
    sleep: Any = None,
    max_bytes: int | None = None,
) -> ConfigMapCheckpointStore:
    cfg = ConfigMapStateConfig(
        namespace="sf2loki", name="sf2loki-checkpoints", batch_interval=batch_interval
    )
    kwargs: dict[str, Any] = {"api_factory": backend.connect}
    if sleep is not None:
        kwargs["sleep"] = sleep
    if max_bytes is not None:
        kwargs["max_bytes"] = max_bytes
    return ConfigMapCheckpointStore(cfg, **kwargs)


# ---------------------------------------------------------------------------
# Config validation and build_store
# ---------------------------------------------------------------------------


def test_configmap_config_defaults_and_validation() -> None:
    cfg = StateConfig(store="configmap")
    assert cfg.configmap.namespace == "default"
    assert cfg.configmap.name == "sf2loki-checkpoints"
    assert cfg.configmap.batch_interval == timedelta(milliseconds=750)
    assert cfg.configmap.kubeconfig is None

    immediate = StateConfig(store="configmap", configmap={"batch_interval": "0s"})
    assert immediate.configmap.batch_interval == timedelta(0)

    with pytest.raises(ValueError, match=r"state\.configmap\.batch_interval"):
        StateConfig(store="configmap", configmap={"batch_interval": -1})
    with pytest.raises(ValueError, match=r"state\.configmap\.namespace"):
        StateConfig(store="configmap", configmap={"namespace": "Bad_Namespace"})
    with pytest.raises(ValueError, match=r"state\.configmap\.name"):
        StateConfig(store="configmap", configmap={"name": "bad/name"})


def test_build_store_configmap_without_extra_raises_actionable_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("sf2loki.state.importlib.util.find_spec", lambda _name: None)
    with pytest.raises(ConfigError, match=r"uv sync --extra k8s"):
        build_store(StateConfig(store="configmap"))


# ---------------------------------------------------------------------------
# Core CRUD, metadata preservation, and valid ConfigMap key shape
# ---------------------------------------------------------------------------


async def test_create_update_batch_delete_preserves_metadata_and_handles_org_keys() -> None:
    initial = _ConfigMap(
        data={},
        resource_version="7",
        labels={"app.kubernetes.io/part-of": "sf2loki"},
        annotations={"operator.example/keep": "yes"},
    )
    backend = FakeConfigMapBackend(initial=initial)
    store = _make_store(backend)
    try:
        key_a = "org=prod:pubsub:/event/LoginEventStream"
        key_b = "org=emea:eventlogfile:ApiTotalUsage"
        assert await store.load(key_a) is None
        await store.commit_many(
            {key_a: "AAAAAQ==", key_b: '{"last_created":"2026-06-01T00:00:00Z"}'}
        )
        assert backend.actions == ["get", "replace"]
        assert backend.stored_document() == {
            key_a: "AAAAAQ==",
            key_b: '{"last_created":"2026-06-01T00:00:00Z"}',
        }
        assert backend.cm is not None
        assert backend.cm.labels == {"app.kubernetes.io/part-of": "sf2loki"}
        assert backend.cm.annotations["operator.example/keep"] == "yes"
        assert await store.load(key_a) == "AAAAAQ=="
        assert await store.load(key_b) == '{"last_created":"2026-06-01T00:00:00Z"}'

        await store.delete(key_a)
        await store.delete(key_a)  # second delete is a no-op (no extra replace)
        assert backend.actions == ["get", "replace", "replace"]
        assert backend.stored_document() == {key_b: '{"last_created":"2026-06-01T00:00:00Z"}'}
        assert not hasattr(store, "set_epoch")
    finally:
        await store.close()
    assert backend.closed


async def test_immediate_mode_does_not_sleep() -> None:
    sleeps: list[float] = []

    async def record_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    backend = FakeConfigMapBackend()
    store = _make_store(backend, batch_interval=timedelta(0), sleep=record_sleep)
    try:
        await store.commit("k1", "v1")
        await store.commit("k2", "v2")
        assert sleeps == []
        assert backend.actions == ["get", "create", "replace"]
        assert backend.stored_document() == {"k1": "v1", "k2": "v2"}
    finally:
        await store.close()


# ---------------------------------------------------------------------------
# Multi-org batching invariants (lessons from genai-otel-bridge)
# ---------------------------------------------------------------------------


async def test_batch_500_loads_and_commits_wait_for_one_durable_write() -> None:
    backend = FakeConfigMapBackend()
    sleep_started = asyncio.Event()
    release_sleep = asyncio.Event()
    sleep_delays: list[float] = []

    async def gated_sleep(seconds: float) -> None:
        sleep_delays.append(seconds)
        sleep_started.set()
        await release_sleep.wait()

    store = _make_store(backend, batch_interval=timedelta(milliseconds=750), sleep=gated_sleep)
    try:
        # 500 concurrent startup loads across multi-org keys share one GET.
        keys = [f"org=org-{i // 10:02d}:pubsub:/event/Topic{i % 10}Stream" for i in range(500)]
        loaded = await asyncio.gather(*(store.load(k) for k in keys))
        assert all(v is None for v in loaded)
        assert backend.actions == ["get"]
        backend.actions.clear()

        # Gate the API create call so we can assert 0 callers return before API ack.
        write_started = asyncio.Event()
        release_write = asyncio.Event()
        backend.on_write_started = write_started
        backend.release_write = release_write

        tasks = [
            asyncio.create_task(store.commit(key, f"val-{idx}")) for idx, key in enumerate(keys)
        ]
        await sleep_started.wait()
        # Give all 500 tasks a chance to join the open batch before timer release.
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert sleep_delays == [0.75]
        assert all(not t.done() for t in tasks)

        release_sleep.set()
        await write_started.wait()
        await asyncio.sleep(0)
        # Durable ack invariant: no caller may return while Create is in flight.
        assert sum(t.done() for t in tasks) == 0

        release_write.set()
        await asyncio.gather(*tasks)
        assert backend.actions == ["create"]
    finally:
        await store.close()

    # Read through a fresh store to prove durability and single-GET startup reload.
    backend.actions.clear()
    backend.on_write_started = None
    backend.release_write = None
    fresh = _make_store(backend, batch_interval=timedelta(milliseconds=750))
    try:
        reloaded = await asyncio.gather(*(fresh.load(k) for k in keys))
        assert reloaded == [f"val-{idx}" for idx in range(500)]
        assert backend.actions == ["get"]
    finally:
        await fresh.close()


async def test_batch_mixed_size_refusals_isolate_oversized_entry() -> None:
    backend = FakeConfigMapBackend()
    release_sleep = asyncio.Event()
    sleep_started = asyncio.Event()

    async def gated_sleep(_seconds: float) -> None:
        sleep_started.set()
        await release_sleep.wait()

    # Test-owned cap (not coupled to production tuning constants).
    store = _make_store(
        backend,
        batch_interval=timedelta(milliseconds=100),
        sleep=gated_sleep,
        max_bytes=128,
    )
    try:
        t_good1 = asyncio.create_task(store.commit("k1", "ok1"))
        t_big = asyncio.create_task(store.commit("k_big", "x" * 200))
        t_good2 = asyncio.create_task(store.commit("k2", "ok2"))
        await sleep_started.wait()
        await asyncio.sleep(0)
        release_sleep.set()

        await t_good1
        await t_good2
        with pytest.raises(ConfigMapCheckpointError, match="ConfigMap limit"):
            await t_big

        assert backend.actions == ["get", "create"]
        assert backend.stored_document() == {"k1": "ok1", "k2": "ok2"}
        assert await store.load("k_big") is None
    finally:
        await store.close()


async def test_batch_all_oversized_makes_no_api_write() -> None:
    backend = FakeConfigMapBackend()
    store = _make_store(backend, batch_interval=timedelta(0), max_bytes=64)
    try:
        with pytest.raises(ConfigMapCheckpointError, match="ConfigMap limit"):
            await store.commit("big", "x" * 100)
        assert backend.actions == ["get"]
        assert backend.cm is None
    finally:
        await store.close()


async def test_default_900_kib_cap_rejects_oversized_document() -> None:
    backend = FakeConfigMapBackend()
    store = _make_store(backend, batch_interval=timedelta(0))
    try:
        with pytest.raises(ConfigMapCheckpointError, match="ConfigMap limit"):
            await store.commit("huge", "x" * (1024 * 1024))
        assert backend.actions == ["get"]
        assert backend.cm is None
    finally:
        await store.close()


async def test_batch_same_key_serializes_into_separate_writes() -> None:
    backend = FakeConfigMapBackend()
    sleep_calls = 0

    async def instant_sleep(_seconds: float) -> None:
        nonlocal sleep_calls
        sleep_calls += 1
        await asyncio.sleep(0)

    store = _make_store(backend, batch_interval=timedelta(milliseconds=100), sleep=instant_sleep)
    try:
        t1 = asyncio.create_task(store.commit("same-key", "first"))
        t2 = asyncio.create_task(store.commit("same-key", "second"))
        await asyncio.gather(t1, t2)
        assert sleep_calls == 2
        assert backend.actions == ["get", "create", "replace"]
        assert backend.stored_document() == {"same-key": "second"}
    finally:
        await store.close()


async def test_batch_owner_cancelled_during_wait_does_not_hang_sibling() -> None:
    backend = FakeConfigMapBackend()
    first_sleep_started = asyncio.Event()
    first_sleep_gate = asyncio.Event()
    calls = 0

    async def controlled_sleep(_seconds: float) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            first_sleep_started.set()
            await first_sleep_gate.wait()

    store = _make_store(backend, batch_interval=timedelta(milliseconds=100), sleep=controlled_sleep)
    try:
        owner = asyncio.create_task(store.commit("owner-key", "v1"))
        await first_sleep_started.wait()
        sibling = asyncio.create_task(store.commit("sibling-key", "v2"))
        await asyncio.sleep(0)

        owner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await owner

        # Sibling wakes, starts a fresh batch, and persists its key cleanly.
        await asyncio.wait_for(sibling, timeout=1.0)
        assert backend.stored_document() == {"sibling-key": "v2"}
    finally:
        await store.close()


async def test_batch_waiter_cancelled_during_wait_drops_only_its_entry() -> None:
    backend = FakeConfigMapBackend()
    sleep_started = asyncio.Event()
    release_sleep = asyncio.Event()

    async def gated_sleep(_seconds: float) -> None:
        sleep_started.set()
        await release_sleep.wait()

    store = _make_store(backend, batch_interval=timedelta(milliseconds=100), sleep=gated_sleep)
    try:
        owner = asyncio.create_task(store.commit("owner-key", "v1"))
        await sleep_started.wait()
        waiter = asyncio.create_task(store.commit("cancelled-key", "v2"))
        await asyncio.sleep(0)

        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter

        release_sleep.set()
        await owner
        assert backend.stored_document() == {"owner-key": "v1"}
    finally:
        await store.close()


async def test_batch_owner_cancelled_mid_write_fails_sibling_and_invalidates_cache() -> None:
    backend = FakeConfigMapBackend()
    write_started = asyncio.Event()
    release_write = asyncio.Event()
    backend.on_write_started = write_started
    backend.release_write = release_write

    sleep_started = asyncio.Event()
    release_sleep = asyncio.Event()

    async def gated_sleep(_seconds: float) -> None:
        sleep_started.set()
        await release_sleep.wait()

    store = _make_store(backend, batch_interval=timedelta(milliseconds=100), sleep=gated_sleep)
    try:
        await store.load("seed")
        owner = asyncio.create_task(store.commit("k1", "v1"))
        await sleep_started.wait()
        sibling = asyncio.create_task(store.commit("k2", "v2"))
        await asyncio.sleep(0)
        release_sleep.set()

        await write_started.wait()
        owner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await owner
        with pytest.raises(ConfigMapCheckpointError, match="cancelled before acknowledgement"):
            await sibling

        # Cache must have been invalidated so a fresh GET happens next.
        backend.on_write_started = None
        backend.release_write = None
        backend.actions.clear()
        assert await store.load("k1") is None
        assert backend.actions == ["get"]
    finally:
        await store.close()


async def test_reset_wakes_sleeping_batch_immediately_and_fence_blocks_writes() -> None:
    backend = FakeConfigMapBackend()
    sleep_started = asyncio.Event()
    never_fires = asyncio.Event()

    async def long_sleep(_seconds: float) -> None:
        sleep_started.set()
        await never_fires.wait()

    leading = True

    def fence() -> None:
        if not leading:
            raise StateFenceError("leadership lost")

    store = _make_store(backend, batch_interval=timedelta(seconds=60), sleep=long_sleep)
    store.set_fence(fence)
    try:
        t1 = asyncio.create_task(store.commit("k1", "v1"))
        await sleep_started.wait()
        t2 = asyncio.create_task(store.commit("k2", "v2"))
        await asyncio.sleep(0)

        # Demotion: fence flips and reset() wakes the batch immediately (no 60s wait).
        leading = False
        store.reset()

        for task in (t1, t2):
            with pytest.raises(StateFenceError):
                await asyncio.wait_for(task, timeout=1.0)
        assert backend.actions == []
    finally:
        await store.close()


# ---------------------------------------------------------------------------
# Transient retries, Retry-After, lost-ack reconciliation, conflicts & corruption
# ---------------------------------------------------------------------------


async def test_transient_retry_honours_retry_after_header(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cm_module, "_WAIT_MIN", 0.0)
    monkeypatch.setattr(cm_module, "_WAIT_MAX", 0.0)
    sleeps: list[float] = []

    async def record_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    backend = FakeConfigMapBackend()
    backend.read_errors = [FakeK8sError(503)]
    backend.write_errors = [FakeK8sError(429, headers={"Retry-After": "3"})]

    store = _make_store(backend, batch_interval=timedelta(0), sleep=record_sleep)
    try:
        assert await store.load("a") is None
        await store.commit("a", "one")
        assert backend.stored_document() == {"a": "one"}
        assert sleeps == [3.0]
    finally:
        await store.close()


async def test_lost_acknowledgement_reconciles_via_write_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cm_module, "_WAIT_MIN", 0.0)
    monkeypatch.setattr(cm_module, "_WAIT_MAX", 0.0)
    backend = FakeConfigMapBackend()
    store = _make_store(backend, batch_interval=timedelta(0))
    try:
        await store.commit("a", "one")
        backend.lose_ack = True
        await store.commit("a", "two")
        assert await store.load("a") == "two"

        # Subsequent write uses the reconciled resourceVersion seamlessly.
        await store.commit("b", "three")
        assert backend.stored_document() == {"a": "two", "b": "three"}
    finally:
        await store.close()


async def test_same_bytes_from_another_writer_do_not_reconcile(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cm_module, "_WAIT_MIN", 0.0)
    monkeypatch.setattr(cm_module, "_WAIT_MAX", 0.0)
    backend = FakeConfigMapBackend()
    store = _make_store(backend, batch_interval=timedelta(0))
    try:
        await store.commit("a", "one")
        backend.lose_ack = True
        backend.strip_write_id = True
        with pytest.raises(StateStoreConflictError):
            await store.commit("a", "two")
    finally:
        await store.close()


async def test_lost_response_invalidates_cache_for_subsequent_load(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cm_module, "_WAIT_MIN", 0.0)
    monkeypatch.setattr(cm_module, "_WAIT_MAX", 0.0)
    backend = FakeConfigMapBackend()
    store = _make_store(backend, batch_interval=timedelta(0))
    try:
        await store.commit("a", "one")
        # Server persists write, drops response, and both retry and reconcile read fail.
        backend.lose_ack = True
        backend.write_errors = []
        backend.read_errors = [FakeK8sError(503)] * 5
        with pytest.raises(StateStoreConflictError):
            await store.commit("a", "two")

        # Next load must re-read from the API server and observe the persisted value.
        backend.read_errors = []
        assert await store.load("a") == "two"
    finally:
        await store.close()


async def test_genuine_409_conflict_is_not_retried() -> None:
    backend = FakeConfigMapBackend()
    leader1 = _make_store(backend, batch_interval=timedelta(0))
    leader2 = _make_store(backend, batch_interval=timedelta(0))
    try:
        await leader1.commit("k", "from-leader-1")
        assert await leader2.load("k") == "from-leader-1"
        await leader2.commit("k", "from-leader-2")

        backend.actions.clear()
        with pytest.raises(StateStoreConflictError):
            await leader1.commit("k", "stale-from-leader-1")
        assert backend.actions == ["replace"]
        assert backend.stored_document() == {"k": "from-leader-2"}
    finally:
        await leader1.close()
        await leader2.close()


async def test_corrupt_and_foreign_configmaps_are_refused() -> None:
    corrupt = _ConfigMap(
        data={_DATA_KEY: '{"broken":'},
        resource_version="1",
        labels={},
        annotations={},
    )
    store_corrupt = _make_store(FakeConfigMapBackend(initial=corrupt))
    try:
        with pytest.raises(StateObjectCorruptError):
            await store_corrupt.commit("a", "1")
    finally:
        await store_corrupt.close()

    foreign = _ConfigMap(
        data={"config.yaml": "state:\n  store: configmap\n"},
        resource_version="2",
        labels={},
        annotations={},
    )
    foreign_backend = FakeConfigMapBackend(initial=foreign)
    store_foreign = _make_store(foreign_backend)
    try:
        with pytest.raises(StateObjectCorruptError, match="unexpected data keys"):
            await store_foreign.commit("a", "1")
        assert foreign_backend.actions == ["get"]
        assert foreign_backend.cm is not None
        assert "config.yaml" in foreign_backend.cm.data
    finally:
        await store_foreign.close()

    binary = _ConfigMap(
        data={},
        resource_version="3",
        labels={},
        annotations={},
        has_binary_data=True,
    )
    store_binary = _make_store(FakeConfigMapBackend(initial=binary))
    try:
        with pytest.raises(StateObjectCorruptError, match="binaryData"):
            await store_binary.commit("a", "1")
    finally:
        await store_binary.close()


async def test_missing_resource_version_is_refused() -> None:
    no_rv = _ConfigMap(data={_DATA_KEY: "{}"}, resource_version="", labels={}, annotations={})
    store = _make_store(FakeConfigMapBackend(initial=no_rv))
    try:
        with pytest.raises(ConfigMapCheckpointError, match="resourceVersion"):
            await store.load("a")
    finally:
        await store.close()


# ---------------------------------------------------------------------------
# End-to-end multi-org Pipeline + failover proof
# ---------------------------------------------------------------------------


class _SyntheticSource:
    def __init__(self, name: str, key: str, value: str) -> None:
        self.name = name
        self._key = key
        self._value = value
        self.loaded: str | None = None

    async def events(self, state: CheckpointStore, stop: asyncio.Event) -> AsyncGenerator[LogEntry]:
        self.loaded = await state.load(self._key)
        yield LogEntry(
            timestamp=datetime(2026, 6, 1, tzinfo=UTC),
            labels={"source": self.name, "event_type": "Login"},
            structured_metadata={},
            line=f'{{"msg":"{self._value}"}}',
            checkpoint=CheckpointToken(self._key, self._value),
        )


class _RecordingSink:
    def __init__(self) -> None:
        self.entries: list[LogEntry] = []

    async def push(self, batch: Batch) -> None:
        self.entries.extend(batch.entries)

    async def aclose(self) -> None:
        pass


async def test_multiorg_pipeline_coalesces_lanes_and_survives_failover() -> None:
    backend = FakeConfigMapBackend()
    sleep_started = asyncio.Event()
    release_sleep = asyncio.Event()

    async def gated_sleep(_seconds: float) -> None:
        sleep_started.set()
        await release_sleep.wait()

    leader1_store = _make_store(
        backend, batch_interval=timedelta(milliseconds=250), sleep=gated_sleep
    )
    sink = _RecordingSink()
    sources = [
        OrgSource(
            _SyntheticSource("pubsub", "pubsub:/event/LoginEventStream", "replay-prod-1"),
            org="prod",
            environment="production",
            org_id_provider=None,
            identity=None,
        ),
        OrgSource(
            _SyntheticSource("eventlogfile", "eventlogfile:Login", '{"last_created":"2026-06-01"}'),
            org="emea",
            environment="production",
            org_id_provider=None,
            identity=None,
        ),
    ]
    pipeline = Pipeline(
        sources=sources,
        sink=sink,
        state=leader1_store,
        batch=LokiBatchConfig(max_entries=10, flush_interval=timedelta(milliseconds=50)),
        metrics=Metrics(),
    )
    stop = asyncio.Event()

    async def run_and_release() -> None:
        run_task = asyncio.create_task(pipeline.run(stop))
        try:
            await asyncio.wait_for(sleep_started.wait(), timeout=2.0)
            # Let both streaming and bulk lanes reach commit_many in the same batch window.
            for _ in range(10):
                await asyncio.sleep(0)
            release_sleep.set()
            await asyncio.wait_for(run_task, timeout=2.0)
        finally:
            if not run_task.done():
                run_task.cancel()
                await asyncio.gather(run_task, return_exceptions=True)

    try:
        await run_and_release()
        assert len(sink.entries) == 2
        # Both lanes (streaming + bulk across two orgs) landed in ONE ConfigMap create.
        assert backend.actions == ["get", "create"]
        assert backend.stored_document() == {
            "org=prod:pubsub:/event/LoginEventStream": "replay-prod-1",
            "org=emea:eventlogfile:Login": '{"last_created":"2026-06-01"}',
        }

        # Failover: Leader 2 takes over on a fresh store and resumes from Leader 1's checkpoints.
        leader2_store = _make_store(backend, batch_interval=timedelta(0))
        try:
            next_src_prod = _SyntheticSource(
                "pubsub", "pubsub:/event/LoginEventStream", "replay-prod-2"
            )
            next_src_emea = _SyntheticSource(
                "eventlogfile", "eventlogfile:Login", '{"last_created":"2026-06-02"}'
            )
            pipeline2 = Pipeline(
                sources=[
                    OrgSource(
                        next_src_prod,
                        org="prod",
                        environment="production",
                        org_id_provider=None,
                        identity=None,
                    ),
                    OrgSource(
                        next_src_emea,
                        org="emea",
                        environment="production",
                        org_id_provider=None,
                        identity=None,
                    ),
                ],
                sink=sink,
                state=leader2_store,
                batch=LokiBatchConfig(max_entries=10, flush_interval=timedelta(milliseconds=50)),
                metrics=Metrics(),
            )
            await pipeline2.run(asyncio.Event())
            assert next_src_prod.loaded == "replay-prod-1"
            assert next_src_emea.loaded == '{"last_created":"2026-06-01"}'
            assert backend.stored_document() == {
                "org=prod:pubsub:/event/LoginEventStream": "replay-prod-2",
                "org=emea:eventlogfile:Login": '{"last_created":"2026-06-02"}',
            }
        finally:
            await leader2_store.close()
    finally:
        await leader1_store.close()


async def test_real_configmap_adapter_translates_v1_configmap_objects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys
    from types import ModuleType

    from sf2loki.state.configmap_store import _RealConfigMapAdapter

    class _FakeObjectMeta:
        def __init__(
            self,
            *,
            name: str,
            resource_version: str | None = None,
            labels: dict[str, str] | None = None,
            annotations: dict[str, str] | None = None,
        ) -> None:
            self.name = name
            self.resource_version = resource_version
            self.labels = labels
            self.annotations = annotations

    class _FakeV1ConfigMap:
        def __init__(
            self,
            *,
            metadata: _FakeObjectMeta,
            data: dict[str, str] | None = None,
            binary_data: dict[str, str] | None = None,
        ) -> None:
            self.metadata = metadata
            self.data = data
            self.binary_data = binary_data

    fake_client_mod = ModuleType("kubernetes_asyncio.client")
    fake_client_mod.V1ConfigMap = _FakeV1ConfigMap  # type: ignore[attr-defined]
    fake_client_mod.V1ObjectMeta = _FakeObjectMeta  # type: ignore[attr-defined]
    fake_pkg = ModuleType("kubernetes_asyncio")
    fake_pkg.client = fake_client_mod  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "kubernetes_asyncio", fake_pkg)
    monkeypatch.setitem(sys.modules, "kubernetes_asyncio.client", fake_client_mod)

    class _FakeCoreApi:
        def __init__(self) -> None:
            self.stored: _FakeV1ConfigMap | None = None

        async def read_namespaced_config_map(self, name: str, namespace: str) -> _FakeV1ConfigMap:
            assert (name, namespace) == ("sf2loki-checkpoints", "sf2loki")
            assert self.stored is not None
            return self.stored

        async def create_namespaced_config_map(
            self, namespace: str, body: _FakeV1ConfigMap
        ) -> _FakeV1ConfigMap:
            assert namespace == "sf2loki"
            body.metadata.resource_version = "1"
            self.stored = body
            return body

        async def replace_namespaced_config_map(
            self, name: str, namespace: str, body: _FakeV1ConfigMap
        ) -> _FakeV1ConfigMap:
            assert (name, namespace) == ("sf2loki-checkpoints", "sf2loki")
            assert body.metadata.resource_version == "1"
            body.metadata.resource_version = "2"
            self.stored = body
            return body

    cfg = ConfigMapStateConfig(namespace="sf2loki", name="sf2loki-checkpoints")
    adapter = _RealConfigMapAdapter(_FakeCoreApi(), cfg)

    created = await adapter.create_config_map(
        {_DATA_KEY: '{"a":"1"}'}, labels={"k": "v"}, annotations={"ann": "1"}
    )
    assert created.resource_version == "1"
    assert created.labels == {"k": "v"}
    assert created.annotations == {"ann": "1"}

    read_back = await adapter.read_config_map()
    assert read_back == created

    replaced = await adapter.replace_config_map(
        {_DATA_KEY: '{"a":"2"}'},
        resource_version="1",
        labels={"k": "v"},
        annotations={"ann": "2"},
    )
    assert replaced.resource_version == "2"
    assert replaced.data == {_DATA_KEY: '{"a":"2"}'}
