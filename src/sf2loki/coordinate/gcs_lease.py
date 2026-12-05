"""Active-passive lease using GCS generation preconditions."""

from __future__ import annotations

import asyncio
import re
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol

from sf2loki.coordinate._object_lease import (
    _AccessDenied,
    _Conflict,
    _elapsed_time,
    _LeaseConfig,
    _Object,
    _ObjectLeaseCoordinator,
    _read_body,
    _utcnow,
)


class _Config(_LeaseConfig, Protocol):
    bucket: str
    object_name: str
    service_file: Path | None


def _generation(value: object) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[1-9][0-9]{0,18}", value):
        msg = "GCS lease response has no usable generation"
        raise ValueError(msg)
    return value


def _status(exc: Exception) -> int | None:
    status = getattr(exc, "status", None)
    if status in {401, 403}:
        raise _AccessDenied("GCS refused object lease access; check IAM and credentials") from None
    return status


def _gcs_client(cfg: _Config) -> AbstractAsyncContextManager[Any]:
    from gcloud.aio.storage import Storage

    return Storage(service_file=str(cfg.service_file) if cfg.service_file else None)


class _GcsAdapter:
    def __init__(self, client: Any, cfg: _Config) -> None:
        self._client = client
        self._cfg = cfg

    async def read(self) -> _Object | None:
        try:
            stream = await self._client.download_stream(self._cfg.bucket, self._cfg.object_name)
        except Exception as exc:
            if _status(exc) == 404:
                return None
            raise
        # gcloud-aio-storage's async StreamResponse yields the aiohttp response.
        # Read generation and bytes together; separate metadata/media requests can race.
        async with stream as response:
            generation = _generation(response.headers.get("x-goog-generation"))
            return _Object(await _read_body(stream), generation)

    async def write(self, body: bytes, *, expected: str | None) -> str:
        try:
            result = await self._client.upload(
                self._cfg.bucket,
                self._cfg.object_name,
                body,
                content_type="application/json",
                parameters={"ifGenerationMatch": "0" if expected is None else expected},
                metadata={"cache-control": "no-store"},
                force_resumable_upload=False,
            )
        except Exception as exc:
            if _status(exc) == 412:
                raise _Conflict(412) from exc
            raise
        return _generation(result.get("generation"))


class GcsLeaseCoordinator(_ObjectLeaseCoordinator):
    """Elect a leader using one private GCS object with generation preconditions."""

    def __init__(
        self,
        cfg: _Config,
        *,
        client_factory: Callable[[], AbstractAsyncContextManager[Any]] | None = None,
        utcnow: Callable[[], datetime] = _utcnow,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        monotonic: Callable[[], float] = _elapsed_time,
    ) -> None:
        @asynccontextmanager
        async def adapter_factory() -> AsyncGenerator[_GcsAdapter]:
            async with client_factory() if client_factory else _gcs_client(cfg) as client:
                yield _GcsAdapter(client, cfg)

        super().__init__(
            cfg, adapter_factory=adapter_factory, utcnow=utcnow, sleep=sleep, monotonic=monotonic
        )
