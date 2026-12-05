"""Active-passive lease using S3 conditional PUTs."""

from __future__ import annotations

import asyncio
import re
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import datetime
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
    key: str
    region: str | None
    endpoint_url: str | None


def _etag(value: object) -> str:
    # A literal, strong, quoted ETag; never forward '*' or a list of ETags.
    if not isinstance(value, str) or not re.fullmatch(r'"[\x21\x23-\x2b\x2d-\x7e]+"', value):
        msg = "S3 lease response has no usable ETag"
        raise ValueError(msg)
    return value


def _error(exc: Exception) -> tuple[str | None, int | None]:
    response = getattr(exc, "response", {})
    code, status = (
        response.get("Error", {}).get("Code"),
        response.get("ResponseMetadata", {}).get("HTTPStatusCode"),
    )
    if status in {401, 403} or code in {
        "AccessDenied",
        "ExpiredToken",
        "InvalidAccessKeyId",
        "InvalidToken",
        "SignatureDoesNotMatch",
    }:
        raise _AccessDenied("S3 refused object lease access; check IAM and credentials") from None
    return code, status


def _s3_client(cfg: _Config) -> AbstractAsyncContextManager[Any]:
    from aiobotocore.config import AioConfig
    from aiobotocore.session import get_session

    return get_session().create_client(
        "s3",
        region_name=cfg.region,
        endpoint_url=cfg.endpoint_url,
        config=AioConfig(retries={"total_max_attempts": 1}),
    )


class _S3Adapter:
    def __init__(self, client: Any, cfg: _Config) -> None:
        self._client = client
        self._cfg = cfg

    async def read(self) -> _Object | None:
        try:
            result = await self._client.get_object(Bucket=self._cfg.bucket, Key=self._cfg.key)
        except Exception as exc:
            if _error(exc) == ("NoSuchKey", 404):
                return None
            raise
        stream = result["Body"]
        async with stream:
            return _Object(await _read_body(stream), _etag(result.get("ETag")))

    async def write(self, body: bytes, *, expected: str | None) -> str:
        condition = {"IfNoneMatch": "*"} if expected is None else {"IfMatch": expected}
        try:
            result = await self._client.put_object(
                Bucket=self._cfg.bucket,
                Key=self._cfg.key,
                Body=body,
                ContentType="application/json",
                **condition,
            )
        except Exception as exc:
            status = _error(exc)[1]
            if status in {409, 412}:
                raise _Conflict(status) from exc
            raise
        return _etag(result.get("ETag"))


class S3LeaseCoordinator(_ObjectLeaseCoordinator):
    """Elect a leader using one private S3 object with conditional-write support."""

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
        async def adapter_factory() -> AsyncGenerator[_S3Adapter]:
            async with client_factory() if client_factory else _s3_client(cfg) as client:
                yield _S3Adapter(client, cfg)

        super().__init__(
            cfg, adapter_factory=adapter_factory, utcnow=utcnow, sleep=sleep, monotonic=monotonic
        )
