"""Azure Blob checkpoints using conditional writes to a single block blob.

The optional SDK is loaded only when opening the default client. The client
factory seam lets tests exercise the store without Azure or its credentials.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from typing import TYPE_CHECKING, Any, NamedTuple
from uuid import uuid4

from sf2loki.config import ConfigError
from sf2loki.state._object_store import (
    StateStoreConflictError,
    _decode_state_object,
    _retry_transient,
)

if TYPE_CHECKING:
    from sf2loki.config import AzureStateConfig

AzureClientFactory = Callable[[], AbstractAsyncContextManager[Any]]
# Stay on the SDK's single Put Blob path, not staged blocks. This is a small JSON document.
_MAX_PUT_BYTES = 64 * 1024 * 1024
_WRITE_ID = "sf2loki_write_id"


class AzureCheckpointError(RuntimeError):
    """A storage failure safe to display without SDK request details."""


class _BlobSnapshot(NamedTuple):
    body: bytes
    etag: str
    write_id: str | None


def _status(exc: BaseException) -> int | None:
    status = getattr(exc, "status_code", None)
    return status if isinstance(status, int) else None


def _is_transient(exc: BaseException) -> bool:
    status = _status(exc)
    if status is not None:
        return status in {500, 502, 503, 504}
    # azure-core's aiohttp transport wraps connection and read failures in
    # these types. Keep the optional dependency out of the store's imports.
    return type(exc).__name__ in {"ServiceRequestError", "ServiceResponseError"}


def _status_detail(exc: BaseException) -> str:
    status = _status(exc)
    return f" (HTTP {status})" if status is not None else ""


def _checked_etag(value: object) -> str | None:
    # Never send a wildcard or an empty update validator in place of a missing ETag.
    return value if isinstance(value, str) and value.strip() not in {"", "*"} else None


class AzureCheckpointStore:
    """Store checkpoints atomically using If-None-Match on create and If-Match on update."""

    def __init__(
        self, cfg: AzureStateConfig, *, client_factory: AzureClientFactory | None = None
    ) -> None:
        self._cfg = cfg
        self._client_factory = client_factory or self._default_client_factory
        self._client: Any = None
        self._client_cm: AbstractAsyncContextManager[Any] | None = None
        self._lock = asyncio.Lock()
        self._cache: dict[str, str] | None = None
        self._etag: str | None = None
        self._fence: Callable[[], None] | None = None

    @property
    def _target(self) -> str:
        return f"azure://{self._cfg.container}/{self._cfg.blob_name}"

    def set_fence(self, fence: Callable[[], None]) -> None:
        self._fence = fence

    def reset(self) -> None:
        self._cache = None
        self._etag = None

    @asynccontextmanager
    async def _default_client_factory(self) -> AsyncGenerator[Any]:
        from azure.identity.aio import DefaultAzureCredential
        from azure.storage.blob.aio import BlobClient

        # Disable SDK pipeline retries so a lost acknowledgement remains visible
        # and the store can apply the same bounded retry budget as S3.
        options: dict[str, Any] = {"retry_total": 0, "max_single_put_size": _MAX_PUT_BYTES}
        async with AsyncExitStack() as stack:
            path = self._cfg.connection_string_file
            if path is None:
                credential = await stack.enter_async_context(DefaultAzureCredential())
                client = BlobClient(
                    self._cfg.account_url,
                    self._cfg.container,
                    self._cfg.blob_name,
                    credential=credential,
                    **options,
                )
            else:
                client = None
                try:
                    conn_str = (await asyncio.to_thread(path.read_text, encoding="utf-8")).strip()
                    if conn_str:
                        client = BlobClient.from_connection_string(
                            conn_str, self._cfg.container, self._cfg.blob_name, **options
                        )
                except OSError, ValueError:
                    # SDK and decoder errors can include parts of the secret file.
                    pass
                if client is None:
                    raise ConfigError(
                        "cannot use state.azure.connection_string_file; "
                        "mount a readable, valid Azure storage connection string"
                    )
            await stack.enter_async_context(client)
            if not client.url.startswith("https://"):
                raise ConfigError("Azure Blob checkpoints require an HTTPS storage endpoint")
            yield client

    async def _get_client(self) -> Any:
        if self._client_cm is None:
            cm = self._client_factory()
            try:
                self._client = await cm.__aenter__()
            except ConfigError:
                raise
            except Exception:  # noqa: BLE001 - SDK client setup can expose credentials
                message = (
                    "cannot initialise Azure Blob checkpoints; verify the azure extra, "
                    "storage endpoint and credential configuration"
                )
            else:
                self._client_cm = cm
                return self._client
            raise ConfigError(message)
        return self._client

    async def _read_remote(self) -> _BlobSnapshot | None:
        client = await self._get_client()

        async def download() -> _BlobSnapshot | None:
            try:
                response = await client.download_blob()
            except Exception as exc:
                # A missing container is an operator error, not an empty document.
                if _status(exc) == 404 and getattr(exc, "error_code", None) == "BlobNotFound":
                    return None
                raise
            body = await response.readall()
            etag = _checked_etag(response.properties.etag)
            if etag is None:
                raise AzureCheckpointError(f"read from {self._target} returned no usable ETag")
            metadata: dict[str, str] = response.properties.metadata or {}
            write_id = next(
                (value for key, value in metadata.items() if key.lower() == _WRITE_ID), None
            )
            return _BlobSnapshot(body, etag, write_id)

        try:
            return await _retry_transient(download, is_transient=_is_transient)
        except AzureCheckpointError:
            raise
        except Exception as exc:  # noqa: BLE001 - never propagate SDK URLs or response bodies
            message = (
                f"read from {self._target} failed{_status_detail(exc)}; "
                "check the container, connectivity and storage credentials"
            )
        raise AzureCheckpointError(message)

    async def _ensure_loaded(self) -> None:
        if self._cache is not None:
            return
        snapshot = await self._read_remote()
        if snapshot is None:
            self._cache = {}
            self._etag = None
        else:
            self._cache = _decode_state_object(snapshot.body, self._target)
            self._etag = snapshot.etag

    def _check_fence(self) -> None:
        if self._fence is not None:
            self._fence()

    async def _write(self, new_cache: dict[str, str]) -> None:
        body = json.dumps(new_cache).encode("utf-8")
        if len(body) > _MAX_PUT_BYTES:
            raise AzureCheckpointError("checkpoint document exceeds the 64 MiB Azure write limit")
        client = await self._get_client()
        precondition = {"if_none_match": "*"} if self._etag is None else {"if_match": self._etag}
        write_id = uuid4().hex
        ambiguous = False
        conflict = False
        failure_detail = ""

        async def upload() -> str | None:
            nonlocal ambiguous, conflict, failure_detail
            self._check_fence()
            try:
                result = await client.upload_blob(
                    body, overwrite=True, metadata={_WRITE_ID: write_id}, **precondition
                )
            except Exception as exc:
                if _is_transient(exc):
                    ambiguous = True
                    raise
                conflict = _status(exc) in {409, 412}
                failure_detail = _status_detail(exc)
                return None
            etag = _checked_etag(result.get("etag"))
            if etag is None:
                ambiguous = True
            return etag

        try:
            etag = await _retry_transient(upload, is_transient=_is_transient)
        except Exception as exc:
            if not _is_transient(exc):
                # Fence callbacks are outside the SDK error handler.
                raise
            failure_detail = _status_detail(exc)
            etag = None

        if etag is None and ambiguous:
            # A retry can legitimately lose CAS because our first request landed.
            # Matching content alone would mistake an independent writer for us.
            try:
                snapshot = await self._read_remote()
            except AzureCheckpointError:
                snapshot = None
            if snapshot is not None and snapshot.write_id == write_id and snapshot.body == body:
                etag = snapshot.etag

        if etag is None:
            if conflict:
                raise StateStoreConflictError(
                    f"write to {self._target} lost a compare-and-swap race; "
                    "check for another writer using the same checkpoint blob"
                )
            raise AzureCheckpointError(
                f"write to {self._target} could not be confirmed{failure_detail}; "
                "check storage credentials, permissions and connectivity"
            )
        self._cache = new_cache
        self._etag = etag

    async def load(self, key: str) -> str | None:
        async with self._lock:
            await self._ensure_loaded()
            assert self._cache is not None
            return self._cache.get(key)

    async def commit(self, key: str, value: str) -> None:
        await self.commit_many({key: value})

    async def commit_many(self, items: Mapping[str, str]) -> None:
        async with self._lock:
            self._check_fence()
            await self._ensure_loaded()
            assert self._cache is not None
            await self._write({**self._cache, **items})

    async def delete(self, key: str) -> None:
        async with self._lock:
            self._check_fence()
            await self._ensure_loaded()
            assert self._cache is not None
            if key in self._cache:
                await self._write(
                    {name: value for name, value in self._cache.items() if name != key}
                )

    async def close(self) -> None:
        async with self._lock:
            cm, self._client_cm = self._client_cm, None
            self._client = None
            if cm is not None:
                await cm.__aexit__(None, None, None)
