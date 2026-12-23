"""Shared checkpoint document, errors and retry policy for remote stores."""

from __future__ import annotations

import asyncio
import json
import logging
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from typing import Any
from uuid import uuid4

import tenacity

_MAX_ATTEMPTS: int = 4
_WAIT_MIN: float = 0.1
_WAIT_MAX: float = 2.0


class StateStoreConflictError(RuntimeError):
    """A conditional checkpoint write lost a compare-and-swap race.

    A failed precondition is a conflict unless the store can verify its own
    earlier, unacknowledged write. Never overwrite the current object to
    recover from a failed precondition.
    """


class StateObjectCorruptError(RuntimeError):
    """The checkpoint object exists but does not contain a valid JSON object."""


def _decode_state_object(body: bytes, location: str) -> dict[str, str]:
    """Decode the persisted UTF-8 JSON document without exposing corrupt contents."""
    try:
        data = json.loads(body.decode("utf-8-sig"))
    except UnicodeDecodeError, json.JSONDecodeError:
        reason = "must contain valid UTF-8 JSON"
    else:
        if isinstance(data, dict):
            return data
        reason = f"must contain a JSON object, got {type(data).__name__}"

    # Raise outside the handler: parser exceptions can retain the raw document.
    raise StateObjectCorruptError(
        f"state object {location} is corrupt ({reason}). Stop all writers and "
        "restore a known-good copy. If none is available, back up and remove the "
        "object in storage to reset all checkpoints. `sf2loki state delete` "
        "cannot read a corrupt document."
    )


def _encode_state_write(data: dict[str, str]) -> bytes:
    # Encode a fresh operation ID in trailing JSON whitespace. The flat map
    # has no reserved key, so old readers can still read every checkpoint,
    # while independent writers of the same map send different bytes. Keep
    # the ID in the body so content-derived ETags also see it.
    bits = f"{uuid4().int:0128b}"
    whitespace = bits.translate(str.maketrans("01", " \t")).encode("ascii")
    return json.dumps(data).encode("utf-8") + b"\n" + whitespace


async def _retry_transient(
    attempt: Callable[[], Any], *, is_transient: Callable[[BaseException], bool]
) -> Any:
    """Retry only provider-classified transient errors, surfacing the original exception."""
    retrying: tenacity.AsyncRetrying = tenacity.AsyncRetrying(
        reraise=True,
        stop=tenacity.stop_after_attempt(_MAX_ATTEMPTS),
        wait=tenacity.wait_random_exponential(min=_WAIT_MIN, max=_WAIT_MAX),
        retry=tenacity.retry_if_exception(is_transient),
    )
    return await retrying(attempt)


class _ObjectCheckpointStore(ABC):
    """Serialise whole-document mutations against an opaque remote version."""

    _log: logging.Logger
    _recovery_message: str
    _conflict_detail: str

    def __init__(
        self,
        location: str,
        client_factory: Callable[[], AbstractAsyncContextManager[Any]] | None,
        *,
        is_transient: Callable[[BaseException], bool],
    ) -> None:
        self._location = location
        self._is_transient = is_transient
        self._client_factory = client_factory
        self._client: Any | None = None
        self._client_cm: AbstractAsyncContextManager[Any] | None = None
        self._lock = asyncio.Lock()
        self._cache: dict[str, str] | None = None
        self._version: str | None = None
        self._fence: Callable[[], None] | None = None

    def set_fence(self, fence: Callable[[], None]) -> None:
        """Install the lease check that guards mutations independently of remote CAS."""
        self._fence = fence

    def _check_fence(self) -> None:
        if self._fence is not None:
            self._fence()

    def reset(self) -> None:
        """Forget the document and version on leadership loss."""
        self._cache = None
        self._version = None

    @abstractmethod
    def _default_client_factory(self) -> AbstractAsyncContextManager[Any]: ...

    async def _get_client(self) -> Any:
        if self._client is None:
            factory = self._client_factory or self._default_client_factory
            self._client_cm = factory()
            self._client = await self._client_cm.__aenter__()
        return self._client

    async def close(self) -> None:
        if self._client_cm is not None:
            cm, self._client_cm = self._client_cm, None
            self._client = None
            await cm.__aexit__(None, None, None)

    @abstractmethod
    async def _read_object(self) -> tuple[bytes, str | None] | None: ...

    async def _load_document(self) -> dict[str, str]:
        if self._cache is None:
            result = await self._read_object()
            if result is None:
                self._cache, self._version = {}, None
            else:
                body, version = result
                self._cache = _decode_state_object(body, self._location)
                self._version = version
        return self._cache

    async def load(self, key: str) -> str | None:
        async with self._lock:
            return (await self._load_document()).get(key)

    async def commit(self, key: str, value: str) -> None:
        await self.commit_many({key: value})

    async def commit_many(self, items: Mapping[str, str]) -> None:
        """Merge the batch into the document with one conditional write."""
        async with self._lock:
            self._check_fence()
            current = await self._load_document()
            await self._write({**current, **items}, "commit to")

    async def delete(self, key: str) -> None:
        """Conditionally remove a checkpoint, issuing no write for a missing key."""
        async with self._lock:
            self._check_fence()
            current = await self._load_document()
            if key in current:
                await self._write({k: v for k, v in current.items() if k != key}, "delete on")

    @abstractmethod
    def _prepare_write(
        self, client: Any, body: bytes, previous: str | None
    ) -> Callable[[], Awaitable[dict[str, Any]]]: ...

    @staticmethod
    @abstractmethod
    def _response_version(response: dict[str, Any]) -> str | None: ...

    @staticmethod
    @abstractmethod
    def _is_conflict(exc: Exception) -> bool: ...

    @abstractmethod
    async def _verify_write(
        self, intended: bytes, previous: str | None, attempts: int, exc: Exception
    ) -> str | None: ...

    async def _write(self, new_cache: dict[str, str], action: str) -> None:
        client = await self._get_client()
        # Every retry must send the same operation ID and original precondition.
        body = _encode_state_write(new_cache)
        previous = self._version
        send = self._prepare_write(client, body, previous)
        attempts = 0

        async def attempt() -> dict[str, Any]:
            nonlocal attempts
            if attempts:
                self._check_fence()
            attempts += 1
            return await send()

        try:
            response = await _retry_transient(attempt, is_transient=self._is_transient)
        except Exception as exc:
            if not self._is_conflict(exc):
                raise
            version = await self._verify_write(body, previous, attempts, exc)
            if version is None:
                raise StateStoreConflictError(
                    f"{action} {self._location} lost a compare-and-swap race — another sf2loki "
                    f"instance is writing the same state object. {self._conflict_detail}"
                ) from exc
            self._check_fence()
            self._log.warning(self._recovery_message)
        else:
            version = self._response_version(response)
        self._cache, self._version = new_cache, version
