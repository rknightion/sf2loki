"""Google Cloud Storage checkpoint store.

The whole checkpoint document (one small JSON object) lives at a single
bucket/object; commits are conditional writes (GCS ``ifGenerationMatch``
preconditions — ``"0"`` for the first write, the current generation for an
update) so a second writer against the same object fails fast instead of
clobbering — the object-store analogue of the file store's flock. Requires
the ``sf2loki[gcs]`` extra (gcloud-aio-storage).

The module itself never imports ``gcloud.aio.storage`` at top level: the
default GCS client is built lazily on first use, inside
:meth:`GcsCheckpointStore._default_client_factory`. That keeps this module
importable — and unit-testable with an injected fake client — even when the
optional dependency is not installed; only actually *using* the default
factory without the extra installed raises ``ImportError``.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from typing import TYPE_CHECKING, Any

from sf2loki.state._object_store import (
    StateObjectCorruptError,
    StateStoreConflictError,
    _ObjectCheckpointStore,
    _retry_transient,
)

if TYPE_CHECKING:
    from sf2loki.config import GcsStateConfig

GcsClientFactory = Callable[[], AbstractAsyncContextManager[Any]]

__all__ = [
    "GcsCheckpointStore",
    "GcsClientFactory",
    "StateObjectCorruptError",
    "StateStoreConflictError",
]


def _status_code(exc: Exception) -> int | None:
    """Extract the HTTP status from a gcloud-aio / aiohttp ClientResponseError-shaped error.

    Works for real ``aiohttp.ClientResponseError``-shaped exceptions and for
    lightweight test doubles alike — both expose a ``.status`` attribute —
    and duck-typing it here means this module never needs to import
    gcloud-aio-storage or aiohttp just to catch their exception types.
    """
    status = getattr(exc, "status", None)
    return status if isinstance(status, int) else None


_NOT_FOUND = 404
_PRECONDITION_FAILED = 412
# Google lists 408, 429 and 5xx as the responses to retry:
# https://docs.cloud.google.com/storage/docs/retry-strategy
_RETRYABLE_4XX = frozenset({408, 429})


def _is_transient(exc: BaseException) -> bool:
    """True for a transient GCS error that is safe to retry.

    Precondition failures are handled outside the retry loop.
    """
    if not isinstance(exc, Exception):
        return False
    status = _status_code(exc)
    if status == _PRECONDITION_FAILED:
        return False
    if status is not None and (status >= 500 or status in _RETRYABLE_4XX):
        return True
    # The aiohttp transport also raises these on a truncated response body
    # or disconnect before headers; neither inherits from OSError.
    return isinstance(exc, OSError) or type(exc).__name__ in {
        "ClientPayloadError",
        "ServerDisconnectedError",
    }


class GcsCheckpointStore(_ObjectCheckpointStore):
    """CheckpointStore backed by one GCS object with compare-and-swap commits.

    Multi-instance protection: commits are conditional uploads keyed off the
    object's generation (``ifGenerationMatch: "0"`` for the first write, the
    current generation for an update). A second sf2loki instance racing to
    commit the same object loses the compare-and-swap and gets
    :class:`StateStoreConflictError` instead of silently clobbering the first
    instance's checkpoints — the same fail-fast contract as the file store's
    flock, enforced by GCS's generation preconditions rather than an OS lock.

    ``client_factory`` (keyword-only) overrides how the GCS client is built —
    it must return an async context manager yielding a client shaped like
    gcloud-aio-storage's (``download``/``download_metadata``/``upload``
    coroutines), matching ``gcloud.aio.storage.Storage``. Tests inject a
    fake; production leaves it ``None`` and gets a real gcloud-aio-storage
    client built lazily on first use, requiring the ``sf2loki[gcs]`` extra.
    """

    def __init__(
        self,
        cfg: GcsStateConfig,
        *,
        client_factory: GcsClientFactory | None = None,
    ) -> None:
        super().__init__(
            f"gs://{cfg.bucket}/{cfg.object_name}", client_factory, is_transient=_is_transient
        )
        self._cfg = cfg

    _log = logging.getLogger(__name__)
    _recovery_message = "Recovered GCS checkpoint write after losing its acknowledgement"
    _conflict_detail = (
        "Two instances sharing GCS checkpoint state would double-ingest and clobber each other's "
        "checkpoints; point each instance at its own object."
    )

    def _default_client_factory(self) -> AbstractAsyncContextManager[Any]:
        """Build the default gcloud-aio-storage client (lazy import; needs ``sf2loki[gcs]``)."""
        from gcloud.aio.storage import Storage

        kwargs: dict[str, Any] = {}
        if self._cfg.service_file is not None:
            kwargs["service_file"] = str(self._cfg.service_file)
        result: AbstractAsyncContextManager[Any] = Storage(**kwargs)
        return result

    async def _read_generation(self) -> str | None:
        client = await self._get_client()

        async def _do_download_metadata() -> dict[str, Any] | None:
            try:
                result: dict[str, Any] = await client.download_metadata(
                    self._cfg.bucket, self._cfg.object_name
                )
                return result
            except Exception as exc:
                if _status_code(exc) == _NOT_FOUND:
                    return None
                raise

        meta = await _retry_transient(_do_download_metadata, is_transient=self._is_transient)
        return None if meta is None else str(meta["generation"])

    async def _read_body(self) -> bytes:
        client = await self._get_client()

        async def _do_download() -> bytes:
            result: bytes = await client.download(self._cfg.bucket, self._cfg.object_name)
            return result

        body: bytes = await _retry_transient(_do_download, is_transient=self._is_transient)
        return body

    async def _read_object(self) -> tuple[bytes, str] | None:
        generation = await self._read_generation()
        if generation is None:
            return None
        return await self._read_body(), generation

    def _prepare_write(
        self, client: Any, body: bytes, previous: str | None
    ) -> Callable[[], Awaitable[dict[str, Any]]]:
        async def upload() -> dict[str, Any]:
            result: dict[str, Any] = await client.upload(
                self._cfg.bucket,
                self._cfg.object_name,
                body,
                parameters={"ifGenerationMatch": previous or "0"},
            )
            return result

        return upload

    @staticmethod
    def _response_version(response: dict[str, Any]) -> str:
        return str(response["generation"])

    @staticmethod
    def _is_conflict(exc: Exception) -> bool:
        return _status_code(exc) == _PRECONDITION_FAILED

    async def _verify_write(
        self, intended: bytes, previous: str | None, attempts: int, exc: Exception
    ) -> str | None:
        if attempts <= 1:
            return None
        try:
            generation = await self._read_generation()
            if generation is None or generation == previous:
                return None
            # The SDK's public download does not accept generation preconditions.
            # Bracket the bytes with live generation reads so we never adopt a
            # token from an object version other than the one we inspected.
            if await self._read_body() == intended and await self._read_generation() == generation:
                return generation
        except Exception:  # noqa: BLE001 - no proof after any failed read; keep the 412
            return None
        return None
