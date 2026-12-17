"""Kubernetes ConfigMap checkpoint store with bounded write batching.

Stores the flat ``{str: str}`` checkpoint document under a single ConfigMap
data key (``state.json``) using Kubernetes ``resourceVersion`` optimistic
concurrency (``create`` for the first write, ``replace`` with the cached
``resourceVersion`` for updates). A concurrent writer against the same
ConfigMap gets :class:`~sf2loki.state.s3_store.StateStoreConflictError` rather
than silently clobbering state.

To keep Kubernetes API and etcd write pressure bounded across multi-org
deployments, concurrent commits arriving within ``batch_interval`` (default
750ms) are coalesced into one ConfigMap write. No caller returns until the
API server acknowledges the write. Set ``batch_interval: 0s`` for immediate
writes. The document is bounded to 900 KiB to stay safely below the 1 MiB
Kubernetes object limit.

The optional ``kubernetes_asyncio`` SDK is imported lazily inside the default
adapter factory so this module stays importable and unit-testable with an
injected fake adapter and no ``sf2loki[k8s]`` extra installed.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol
from uuid import uuid4

from sf2loki.config import ConfigError
from sf2loki.state.s3_store import (
    StateObjectCorruptError,
    StateStoreConflictError,
    _decode_state_object,
)

if TYPE_CHECKING:
    from sf2loki.config import ConfigMapStateConfig

log = logging.getLogger(__name__)

ConfigMapApiFactory = Callable[[], AbstractAsyncContextManager[Any]]

_DATA_KEY = "state.json"
_WRITE_ID_ANNOTATION = "sf2loki.io/write-id"
# Headroom under the 1 MiB Kubernetes API / etcd object size limit for
# ObjectMeta, managedFields, labels, annotations and framing.
_MAX_CONFIGMAP_BYTES = 900 * 1024

_NOT_FOUND = 404
_CONFLICT = 409
_TRANSIENT_STATUSES = frozenset({429, 500, 502, 503, 504})
# aiohttp transport errors surfaced by kubernetes_asyncio without an OSError base.
_TRANSIENT_TRANSPORT_ERRORS = frozenset(
    {
        "ClientConnectorError",
        "ClientOSError",
        "ClientPayloadError",
        "ServerDisconnectedError",
        "ServerTimeoutError",
    }
)

# Module-level retry knobs, matching s3_store / gcs_store.
_MAX_ATTEMPTS: int = 4
_WAIT_MIN: float = 0.1
_WAIT_MAX: float = 2.0
_RETRY_AFTER_CAP: float = 10.0

__all__ = [
    "ConfigMapApiFactory",
    "ConfigMapCheckpointError",
    "ConfigMapCheckpointStore",
    "StateObjectCorruptError",
    "StateStoreConflictError",
]


class ConfigMapCheckpointError(RuntimeError):
    """A Kubernetes ConfigMap checkpoint failure safe to display without SDK details."""


@dataclass(frozen=True, slots=True)
class _ConfigMap:
    """Narrow snapshot returned by the ConfigMap adapter."""

    data: dict[str, str]
    resource_version: str
    labels: dict[str, str]
    annotations: dict[str, str]
    has_binary_data: bool = False


class _ConfigMapApi(Protocol):
    """Thin adapter contract keeping ``kubernetes_asyncio`` out of module imports."""

    async def read_config_map(self) -> _ConfigMap | None: ...

    async def create_config_map(
        self,
        data: dict[str, str],
        *,
        labels: dict[str, str],
        annotations: dict[str, str],
    ) -> _ConfigMap: ...

    async def replace_config_map(
        self,
        data: dict[str, str],
        *,
        resource_version: str,
        labels: dict[str, str],
        annotations: dict[str, str],
    ) -> _ConfigMap: ...


@dataclass(slots=True)
class _BatchEntry:
    items: dict[str, str]
    err: BaseException | None = None
    cancelled: bool = False


@dataclass(slots=True)
class _WriteBatch:
    done: asyncio.Event
    wake: asyncio.Event
    keys: set[str]
    entries: list[_BatchEntry]
    generation: int
    err: BaseException | None = None
    aborted: bool = False
    flushing: bool = False


def _status(exc: BaseException) -> int | None:
    """HTTP status from a ``kubernetes_asyncio`` ``ApiException``-shaped error."""
    status = getattr(exc, "status", None)
    return status if isinstance(status, int) else None


def _status_detail(exc: BaseException) -> str:
    status = _status(exc)
    return f" (HTTP {status})" if status is not None else ""


def _is_transient(exc: BaseException) -> bool:
    if not isinstance(exc, Exception):
        return False
    status = _status(exc)
    if status is not None:
        return status in _TRANSIENT_STATUSES
    return isinstance(exc, OSError) or type(exc).__name__ in _TRANSIENT_TRANSPORT_ERRORS


def _retry_after_seconds(exc: BaseException) -> float | None:
    """Parse a numeric ``Retry-After`` header from a 429/503 API error, capped."""
    headers = getattr(exc, "headers", None)
    if headers is None or not hasattr(headers, "items"):
        return None
    raw: object = None
    for key, value in headers.items():
        if isinstance(key, str) and key.lower() == "retry-after":
            raw = value
            break
    if raw is None:
        return None
    try:
        delay = float(str(raw).strip())
    except ValueError:
        return None
    if delay < 0:
        return None
    return min(delay, _RETRY_AFTER_CAP)


def _checked_rv(value: object) -> str | None:
    """Reject missing or blank resourceVersions so updates never become unconditional."""
    return value if isinstance(value, str) and value.strip() else None


def _encode_document(doc: Mapping[str, str]) -> str:
    return json.dumps(doc, separators=(",", ":"))


def _entry_json_bytes(key: str, value: str) -> int:
    """Exact UTF-8 byte length of one ``"k":"v"`` member inside compact JSON."""
    return len(json.dumps(key).encode("utf-8")) + 1 + len(json.dumps(value).encode("utf-8"))


def _document_bytes(encoded: str) -> int:
    return len(_DATA_KEY.encode("utf-8")) + len(encoded.encode("utf-8"))


def _total_configmap_bytes(member_sizes: Mapping[str, int]) -> int:
    """Exact UTF-8 byte length of ``state.json`` key plus compact JSON object."""
    count = len(member_sizes)
    json_bytes = 2 + sum(member_sizes.values()) + (count - 1 if count > 1 else 0)
    return len(_DATA_KEY.encode("utf-8")) + json_bytes


def _decode_config_map_data(
    data: Mapping[str, str], *, has_binary_data: bool, target: str
) -> dict[str, str]:
    """Decode ``state.json`` from ConfigMap data and reject corrupt or foreign ConfigMaps."""
    if has_binary_data:
        raise StateObjectCorruptError(
            f"ConfigMap {target} contains unexpected binaryData; refusing to overwrite a "
            "ConfigMap not dedicated to sf2loki checkpoints"
        )
    extra_keys = set(data) - {_DATA_KEY}
    if extra_keys:
        raise StateObjectCorruptError(
            f"ConfigMap {target} contains unexpected data keys; refusing to overwrite a "
            "ConfigMap not dedicated to sf2loki checkpoints"
        )
    raw = data.get(_DATA_KEY)
    if raw is None:
        return {}
    if not isinstance(raw, str):
        raise StateObjectCorruptError(
            f"ConfigMap {target} key {_DATA_KEY!r} is not a string; refusing to discard checkpoints"
        )
    decoded = _decode_state_object(raw.encode("utf-8"), target)
    if not all(isinstance(k, str) and isinstance(v, str) for k, v in decoded.items()):
        raise StateObjectCorruptError(
            f"state object {target} is corrupt (checkpoint values must be strings). "
            "Stop all writers and restore a known-good copy."
        )
    return decoded


class ConfigMapCheckpointStore:
    """CheckpointStore backed by one Kubernetes ConfigMap with batched CAS commits.

    ``api_factory`` (keyword-only) overrides how the ConfigMap adapter is built;
    it must return an async context manager yielding an object satisfying
    ``read_config_map`` / ``create_config_map`` / ``replace_config_map``. Tests
    inject a fake; production leaves it ``None`` and builds a lazy
    ``kubernetes_asyncio`` ``CoreV1Api`` adapter requiring ``sf2loki[k8s]``.
    """

    def __init__(
        self,
        cfg: ConfigMapStateConfig,
        *,
        api_factory: ConfigMapApiFactory | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        max_bytes: int = _MAX_CONFIGMAP_BYTES,
    ) -> None:
        self._cfg = cfg
        self._api_factory = api_factory or self._default_api_factory
        self._sleep = sleep
        self._max_bytes = max_bytes
        self._batch_interval: float = cfg.batch_interval.total_seconds()

        self._api: _ConfigMapApi | None = None
        self._api_cm: AbstractAsyncContextManager[Any] | None = None
        self._io_lock = asyncio.Lock()
        self._cache: dict[str, str] | None = None
        self._resource_version: str | None = None
        self._labels: dict[str, str] = {}
        self._annotations: dict[str, str] = {}
        self._fence: Callable[[], None] | None = None

        self._pending: _WriteBatch | None = None
        self._generation: int = 0
        self._closed: bool = False

    @property
    def _target(self) -> str:
        return f"configmap://{self._cfg.namespace}/{self._cfg.name}"

    def set_fence(self, fence: Callable[[], None]) -> None:
        """Install a pre-commit fence invoked before batching and before every API write."""
        self._fence = fence

    def reset(self) -> None:
        """Invalidate cached state and resourceVersion, waking any waiting batch.

        Called on leadership loss so a later re-acquisition re-reads the current
        ConfigMap and resourceVersion instead of committing against stale state,
        and so any callers waiting inside ``batch_interval`` fail fast when fenced.
        """
        self._invalidate_cache()
        self._generation += 1
        if self._pending is not None:
            self._pending.wake.set()

    def _invalidate_cache(self) -> None:
        self._cache = None
        self._resource_version = None
        self._labels = {}
        self._annotations = {}

    def _check_fence(self) -> None:
        if self._fence is not None:
            self._fence()

    @asynccontextmanager
    async def _default_api_factory(self) -> AsyncGenerator[_ConfigMapApi]:
        """Build the default ``kubernetes_asyncio`` CoreV1Api adapter (needs ``sf2loki[k8s]``)."""
        from kubernetes_asyncio import client
        from kubernetes_asyncio import config as k8s_config

        configuration = client.Configuration()
        if self._cfg.kubeconfig is not None:
            await k8s_config.load_kube_config(
                config_file=str(self._cfg.kubeconfig),
                client_configuration=configuration,
            )
        else:
            k8s_config.load_incluster_config(client_configuration=configuration)
        api_client = client.ApiClient(configuration=configuration)
        try:
            yield _RealConfigMapAdapter(client.CoreV1Api(api_client), self._cfg)
        finally:
            await api_client.close()

    async def _get_api(self) -> _ConfigMapApi:
        if self._api_cm is None:
            cm = self._api_factory()
            try:
                api: _ConfigMapApi = await cm.__aenter__()
            except ConfigError:
                raise
            except Exception:  # noqa: BLE001 - SDK setup errors can contain client details
                raise ConfigError(
                    "cannot initialise Kubernetes ConfigMap checkpoints; verify the k8s extra, "
                    "in-cluster service account or kubeconfig"
                ) from None
            self._api_cm = cm
            self._api = api
        assert self._api is not None
        return self._api

    async def _backoff(self, attempt: int, exc: BaseException) -> None:
        retry_after = _retry_after_seconds(exc)
        base = min(_WAIT_MAX, _WAIT_MIN * (2**attempt))
        jittered = base * random.uniform(0.5, 1.0) if base > 0 else 0.0
        delay = max(jittered, retry_after) if retry_after is not None else jittered
        if delay > 0:
            await self._sleep(delay)

    async def _read_remote(self) -> _ConfigMap | None:
        api = await self._get_api()
        for attempt in range(_MAX_ATTEMPTS):
            try:
                cm = await api.read_config_map()
            except Exception as exc:  # noqa: BLE001 - classify status without importing SDK errors
                if _status(exc) == _NOT_FOUND:
                    return None
                if _is_transient(exc) and attempt + 1 < _MAX_ATTEMPTS:
                    await self._backoff(attempt, exc)
                    continue
                raise ConfigMapCheckpointError(
                    f"read from {self._target} failed{_status_detail(exc)}; "
                    "check RBAC (get/create/update on this ConfigMap) and API connectivity"
                ) from None
            if cm is None:
                return None
            rv = _checked_rv(cm.resource_version)
            if rv is None:
                raise ConfigMapCheckpointError(
                    f"read from {self._target} returned no usable resourceVersion"
                )
            return _ConfigMap(
                data=dict(cm.data),
                resource_version=rv,
                labels=dict(cm.labels),
                annotations=dict(cm.annotations),
                has_binary_data=cm.has_binary_data,
            )
        raise AssertionError("unreachable")  # pragma: no cover

    async def _ensure_loaded(self) -> None:
        if self._cache is not None:
            return
        cm = await self._read_remote()
        if cm is None:
            self._cache = {}
            self._resource_version = None
            self._labels = {}
            self._annotations = {}
            return
        self._cache = _decode_config_map_data(
            cm.data, has_binary_data=cm.has_binary_data, target=self._target
        )
        self._resource_version = cm.resource_version
        self._labels = cm.labels
        self._annotations = cm.annotations

    async def _reconcile_write(
        self, *, write_id: str, encoded: str, previous_rv: str | None
    ) -> _ConfigMap | None:
        try:
            cm = await self._read_remote()
        except ConfigMapCheckpointError:
            return None
        if cm is None or cm.resource_version == previous_rv:
            return None
        if (
            cm.annotations.get(_WRITE_ID_ANNOTATION) == write_id
            and cm.data.get(_DATA_KEY) == encoded
        ):
            return cm
        return None

    async def _write_document(self, new_cache: dict[str, str]) -> None:
        encoded = _encode_document(new_cache)
        size = _document_bytes(encoded)
        if size > self._max_bytes:
            raise ConfigMapCheckpointError(
                f"checkpoint document for {self._target} ({size} bytes) exceeds the "
                f"{self._max_bytes}-byte ConfigMap limit; use an external object store "
                "(s3, gcs or azure) for larger checkpoint sets"
            )
        api = await self._get_api()
        previous_rv = self._resource_version
        labels = dict(self._labels)
        write_id = uuid4().hex
        annotations = {**self._annotations, _WRITE_ID_ANNOTATION: write_id}
        data = {_DATA_KEY: encoded}

        ambiguous = False
        conflict = False
        failure_detail = ""
        written: _ConfigMap | None = None

        try:
            for attempt in range(_MAX_ATTEMPTS):
                self._check_fence()
                try:
                    if previous_rv is None:
                        result = await api.create_config_map(
                            data, labels=labels, annotations=annotations
                        )
                    else:
                        result = await api.replace_config_map(
                            data,
                            resource_version=previous_rv,
                            labels=labels,
                            annotations=annotations,
                        )
                except Exception as exc:  # noqa: BLE001 - classify status without SDK imports
                    if _is_transient(exc):
                        ambiguous = True
                        failure_detail = _status_detail(exc)
                        if attempt + 1 < _MAX_ATTEMPTS:
                            await self._backoff(attempt, exc)
                            continue
                        break
                    if _status(exc) == _CONFLICT:
                        conflict = True
                        failure_detail = _status_detail(exc)
                        break
                    failure_detail = _status_detail(exc)
                    break

                rv = _checked_rv(result.resource_version)
                if rv is None:
                    ambiguous = True
                    failure_detail = " (missing resourceVersion in response)"
                    break
                written = _ConfigMap(
                    data=dict(result.data),
                    resource_version=rv,
                    labels=dict(result.labels),
                    annotations=dict(result.annotations),
                    has_binary_data=result.has_binary_data,
                )
                break

            if written is None and ambiguous:
                reconciled = await self._reconcile_write(
                    write_id=write_id, encoded=encoded, previous_rv=previous_rv
                )
                if reconciled is not None:
                    self._check_fence()
                    log.warning(
                        "Recovered ConfigMap checkpoint write after losing its acknowledgement"
                    )
                    written = reconciled

            if written is None:
                self._invalidate_cache()
                if conflict:
                    raise StateStoreConflictError(
                        f"write to {self._target} lost a resourceVersion compare-and-swap race; "
                        "another writer modified this ConfigMap"
                    )
                raise ConfigMapCheckpointError(
                    f"write to {self._target} could not be confirmed{failure_detail}; "
                    "check RBAC (get/create/update on this ConfigMap) and API connectivity"
                )
        except BaseException:
            self._invalidate_cache()
            raise

        self._cache = new_cache
        self._resource_version = written.resource_version
        self._labels = written.labels
        self._annotations = written.annotations

    async def _flush_entries(self, entries: list[_BatchEntry]) -> None:
        if not entries:
            return
        async with self._io_lock:
            self._check_fence()
            await self._ensure_loaded()
            assert self._cache is not None
            working = dict(self._cache)
            member_sizes = {k: _entry_json_bytes(k, v) for k, v in working.items()}
            total_bytes = _total_configmap_bytes(member_sizes)
            accepted = False
            for entry in entries:
                # Track exact byte size incrementally so a large batch stays O(N).
                delta = 0
                new_keys = 0
                entry_sizes: dict[str, int] = {}
                for key, value in entry.items.items():
                    size = _entry_json_bytes(key, value)
                    entry_sizes[key] = size
                    old = member_sizes.get(key)
                    if old is None:
                        delta += size
                        new_keys += 1
                    else:
                        delta += size - old
                old_count = len(member_sizes)
                new_count = old_count + new_keys
                old_commas = old_count - 1 if old_count > 1 else 0
                new_commas = new_count - 1 if new_count > 1 else 0
                candidate_bytes = total_bytes + delta + (new_commas - old_commas)
                if candidate_bytes > self._max_bytes:
                    entry.err = ConfigMapCheckpointError(
                        f"checkpoint document for {self._target} ({candidate_bytes} bytes) "
                        f"exceeds the {self._max_bytes}-byte ConfigMap limit; use an external "
                        "object store (s3, gcs or azure) for larger checkpoint sets"
                    )
                    continue
                working.update(entry.items)
                member_sizes.update(entry_sizes)
                total_bytes = candidate_bytes
                accepted = True
            if not accepted:
                return
            await self._write_document(working)

    async def _wait_batch_window(self, batch: _WriteBatch) -> None:
        if batch.wake.is_set():
            return
        sleeper = asyncio.ensure_future(self._sleep(self._batch_interval))
        waker = asyncio.ensure_future(batch.wake.wait())
        try:
            await asyncio.wait({sleeper, waker}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (sleeper, waker):
                if not task.done():
                    task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await task

    async def _enqueue(self, items: Mapping[str, str]) -> None:
        entry = _BatchEntry(items=dict(items))
        while True:
            self._check_fence()
            if self._closed:
                raise ConfigMapCheckpointError(f"checkpoint store {self._target} is closed")

            batch = self._pending
            if batch is not None and bool(batch.keys.intersection(entry.items)):
                # Two concurrent updates to one key need separate durable writes.
                await batch.done.wait()
                continue

            is_owner = batch is None
            if is_owner:
                batch = _WriteBatch(
                    done=asyncio.Event(),
                    wake=asyncio.Event(),
                    keys=set(entry.items),
                    entries=[entry],
                    generation=self._generation,
                )
                self._pending = batch
            else:
                assert batch is not None
                batch.keys.update(entry.items)
                batch.entries.append(entry)

            if is_owner:
                try:
                    await self._wait_batch_window(batch)
                except BaseException:
                    if self._pending is batch:
                        self._pending = None
                    batch.aborted = True
                    batch.done.set()
                    raise

                if self._pending is batch:
                    self._pending = None
                batch.flushing = True

                if batch.generation != self._generation:
                    try:
                        self._check_fence()
                        if self._closed:
                            raise ConfigMapCheckpointError(
                                f"checkpoint store {self._target} is closed"
                            )
                    except BaseException as exc:
                        batch.err = exc
                        batch.done.set()
                        raise
                    batch.aborted = True
                    batch.done.set()
                    continue

                active = [e for e in batch.entries if not e.cancelled]
                try:
                    await self._flush_entries(active)
                except asyncio.CancelledError:
                    batch.err = ConfigMapCheckpointError(
                        f"checkpoint write to {self._target} was cancelled before acknowledgement"
                    )
                    raise
                except Exception as exc:  # noqa: BLE001 - deliver the write error to every batch waiter
                    batch.err = exc
                finally:
                    batch.done.set()
            else:
                try:
                    await batch.done.wait()
                except BaseException:
                    if not batch.flushing:
                        entry.cancelled = True
                        batch.keys.difference_update(entry.items)
                    raise
                if batch.aborted:
                    continue

            if entry.err is not None:
                raise entry.err
            if batch.err is not None:
                raise batch.err
            return

    # ------------------------------------------------------------------
    # CheckpointStore protocol + duck-typed extensions

    async def load(self, key: str) -> str | None:
        if self._closed:
            raise ConfigMapCheckpointError(f"checkpoint store {self._target} is closed")
        async with self._io_lock:
            await self._ensure_loaded()
            assert self._cache is not None
            return self._cache.get(key)

    async def commit(self, key: str, value: str) -> None:
        await self.commit_many({key: value})

    async def commit_many(self, items: Mapping[str, str]) -> None:
        """Persist *items* via one ConfigMap write, coalesced over ``batch_interval``."""
        if self._batch_interval <= 0:
            self._check_fence()
            if self._closed:
                raise ConfigMapCheckpointError(f"checkpoint store {self._target} is closed")
            entry = _BatchEntry(items=dict(items))
            await self._flush_entries([entry])
            if entry.err is not None:
                raise entry.err
            return
        await self._enqueue(items)

    async def delete(self, key: str) -> None:
        """Remove *key* from the ConfigMap document (offline checkpoint repair)."""
        self._check_fence()
        if self._closed:
            raise ConfigMapCheckpointError(f"checkpoint store {self._target} is closed")
        while (pending := self._pending) is not None:
            pending.wake.set()
            await pending.done.wait()
        async with self._io_lock:
            self._check_fence()
            await self._ensure_loaded()
            assert self._cache is not None
            if key not in self._cache:
                return
            await self._write_document({k: v for k, v in self._cache.items() if k != key})

    async def close(self) -> None:
        """Close the Kubernetes API client cleanly (idempotent)."""
        self._closed = True
        self._generation += 1
        if self._pending is not None:
            self._pending.wake.set()
        async with self._io_lock:
            cm, self._api_cm = self._api_cm, None
            self._api = None
            if cm is not None:
                await cm.__aexit__(None, None, None)


class _RealConfigMapAdapter:
    """Translates ``_ConfigMap`` to/from ``kubernetes_asyncio`` ``V1ConfigMap``."""

    def __init__(self, api: Any, cfg: ConfigMapStateConfig) -> None:
        self._api = api
        self._cfg = cfg

    async def read_config_map(self) -> _ConfigMap | None:
        cm = await self._api.read_namespaced_config_map(self._cfg.name, self._cfg.namespace)
        return self._from_v1_config_map(cm)

    async def create_config_map(
        self,
        data: dict[str, str],
        *,
        labels: dict[str, str],
        annotations: dict[str, str],
    ) -> _ConfigMap:
        from kubernetes_asyncio import client

        v1_cm = client.V1ConfigMap(
            metadata=client.V1ObjectMeta(
                name=self._cfg.name,
                labels=labels or None,
                annotations=annotations or None,
            ),
            data=data,
        )
        created = await self._api.create_namespaced_config_map(self._cfg.namespace, v1_cm)
        return self._from_v1_config_map(created)

    async def replace_config_map(
        self,
        data: dict[str, str],
        *,
        resource_version: str,
        labels: dict[str, str],
        annotations: dict[str, str],
    ) -> _ConfigMap:
        from kubernetes_asyncio import client

        v1_cm = client.V1ConfigMap(
            metadata=client.V1ObjectMeta(
                name=self._cfg.name,
                resource_version=resource_version,
                labels=labels or None,
                annotations=annotations or None,
            ),
            data=data,
        )
        replaced = await self._api.replace_namespaced_config_map(
            self._cfg.name, self._cfg.namespace, v1_cm
        )
        return self._from_v1_config_map(replaced)

    @staticmethod
    def _from_v1_config_map(cm: Any) -> _ConfigMap:
        meta = cm.metadata
        return _ConfigMap(
            data=dict(cm.data or {}),
            resource_version=(meta.resource_version or "") if meta is not None else "",
            labels=dict(meta.labels or {}) if meta is not None else {},
            annotations=dict(meta.annotations or {}) if meta is not None else {},
            has_binary_data=bool(cm.binary_data),
        )
