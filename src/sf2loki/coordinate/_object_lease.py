"""Shared active-passive lease logic for strongly consistent object stores."""

from __future__ import annotations

import asyncio
import json
import math
import os
import socket
import time
import uuid
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

from sf2loki.coordinate.base import StateFenceError
from sf2loki.obs.logging import get_logger

log = get_logger(__name__)
_MAX_BODY = 4096


class _LeaseConfig(Protocol):
    ttl: timedelta
    renew_interval: timedelta
    holder_id: str


@dataclass(frozen=True, slots=True)
class _Object:
    body: bytes
    version: str


class _Conflict(RuntimeError):
    """The provider explicitly reported a conditional write conflict."""

    def __init__(self, status: int) -> None:
        super().__init__(status)
        self.status = status


class _AccessDenied(RuntimeError):
    """The provider refused authentication or access to the object."""


class _Adapter(Protocol):
    async def read(self) -> _Object | None:
        """Return bytes and version from the same read; None only for absence."""
        ...

    async def write(self, body: bytes, *, expected: str | None) -> str:
        """CAS against expected, or create-only for None; return the confirmed version."""
        ...


class _Readable(Protocol):
    async def read(self, size: int) -> bytes: ...


async def _read_body(stream: _Readable) -> bytes:
    body = bytearray()
    while chunk := await stream.read(_MAX_BODY + 1 - len(body)):
        body.extend(chunk)
        if len(body) > _MAX_BODY:
            msg = "object lease exceeds its size limit"
            raise ValueError(msg)
    return bytes(body)


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _elapsed_time() -> float:
    # On Linux, include host suspension as well as pauses in this process.
    if hasattr(time, "CLOCK_BOOTTIME"):
        return time.clock_gettime(time.CLOCK_BOOTTIME)
    return time.monotonic()


@dataclass(frozen=True, slots=True)
class _Claim:
    version: str
    epoch: int
    started: float
    valid_until: float


def _decode(body: bytes) -> tuple[int, float]:
    msg = "invalid object lease document"
    data = json.loads(body)
    if not isinstance(data, dict):
        raise TypeError(msg)
    holder, epoch, ttl = (data.get(key) for key in ("holder", "epoch", "ttl"))
    if (
        not isinstance(holder, str)
        or not holder
        or type(epoch) is not int
        or epoch < 1
        or type(ttl) not in {float, int}
        or not math.isfinite(ttl)
        or ttl <= 0
    ):
        raise ValueError(msg)
    return epoch, float(ttl)


class _ObjectLeaseCoordinator:
    def __init__(
        self,
        cfg: _LeaseConfig,
        *,
        adapter_factory: Callable[[], AbstractAsyncContextManager[_Adapter]],
        utcnow: Callable[[], datetime] = _utcnow,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        monotonic: Callable[[], float] = _elapsed_time,
    ) -> None:
        self._ttl = cfg.ttl.total_seconds()
        self._renew = cfg.renew_interval.total_seconds()
        if not 0 < self._renew < self._ttl / 2:
            msg = "object lease renew_interval must be positive and less than half ttl"
            raise ValueError(msg)
        self._holder = cfg.holder_id or f"{socket.gethostname()}-{os.getpid()}"
        self._adapter_factory = adapter_factory
        self._utcnow = utcnow
        self._sleep = sleep
        self._monotonic = monotonic
        self._claim: _Claim | None = None
        self._epoch: int | None = None

    @property
    def holder(self) -> str:
        return self._holder

    @property
    def epoch(self) -> int | None:
        """Most recently acquired epoch in this process; not a durable checkpoint fence."""
        return self._epoch

    @property
    def is_leader(self) -> bool:
        return self._claim is not None and self._monotonic() < self._claim.valid_until

    def check_fence(self) -> None:
        """Refuse a new checkpoint operation when the local lease is not valid."""
        if not self.is_leader:
            msg = "refusing checkpoint commit: object lease leadership lost"
            raise StateFenceError(msg)

    async def run(
        self,
        *,
        on_acquire: Callable[[], Awaitable[None]],
        on_lose: Callable[[], Awaitable[None]],
        stop: asyncio.Event,
    ) -> None:
        async with self._adapter_factory() as adapter:
            while not stop.is_set():
                claim = await self._acquire(adapter, stop)
                if claim is None or stop.is_set():
                    return
                if self._monotonic() >= claim.valid_until:
                    continue
                self._claim = claim
                self._epoch = claim.epoch
                log.info("acquired object lease", epoch=claim.epoch)
                try:
                    await on_acquire()
                    await self._hold(adapter, claim, stop)
                finally:
                    self._claim = None
                    log.info("released object lease", epoch=claim.epoch)
                    await on_lose()

    async def _acquire(self, adapter: _Adapter, stop: asyncio.Event) -> _Claim | None:
        observed_version: str | None = None
        observed_at = 0.0
        while not stop.is_set():
            try:
                async with asyncio.timeout(self._renew):
                    obj = await adapter.read()
                epoch, ttl = (0, 0.0) if obj is None else _decode(obj.body)
            except _AccessDenied:
                raise
            # Transport, protocol and body errors are unknown, never absence.
            except Exception as exc:  # noqa: BLE001
                log.warning(
                    "cannot observe object lease; standing by", error_type=type(exc).__name__
                )
                observed_version = None
            else:
                version = obj.version if obj is not None else None
                now = self._monotonic()
                if version != observed_version:
                    observed_version, observed_at = version, now
                if not stop.is_set() and (obj is None or now - observed_at >= ttl):
                    claimed = await self._write(adapter, expected=version, epoch=epoch + 1)
                    if claimed is not None:
                        return claimed
                    # A conflict or unknown acknowledgement never conveys ownership.
                    # Start a new observation window even if the pre-write version remains.
                    observed_version = None
            await self._pause(self._renew, stop)
        return None

    async def _hold(self, adapter: _Adapter, claim: _Claim, stop: asyncio.Event) -> None:
        while not stop.is_set() and self.is_leader:
            delay = claim.started + self._renew - self._monotonic()
            if delay > 0:
                await self._pause(delay, stop)
            if stop.is_set() or not self.is_leader:
                return
            renewed = await self._write(
                adapter, expected=claim.version, epoch=claim.epoch, prior_until=claim.valid_until
            )
            if renewed is None:
                return
            claim = self._claim = renewed

    async def _write(
        self, adapter: _Adapter, *, expected: str | None, epoch: int, prior_until: float = math.inf
    ) -> _Claim | None:
        started = self._monotonic()
        # A standby waits the stored ttl on its own clock. The incumbent gives up
        # one interval early as margin for elapsed clock-rate differences.
        valid_until = started + self._ttl - self._renew
        remaining = min(prior_until, valid_until) - started
        if remaining <= 0:
            return None
        # S3 ETags can be content hashes. A fresh write id prevents identical
        # bytes on consecutive renewals (including when the wall clock steps back).
        body = json.dumps(
            {
                "holder": self._holder,
                "epoch": epoch,
                "ttl": self._ttl,
                "expires_at": (self._utcnow() + timedelta(seconds=self._ttl)).isoformat(),
                "write_id": uuid.uuid4().hex,
            }
        ).encode()
        if len(body) > _MAX_BODY:
            msg = "object lease exceeds its size limit; shorten holder_id"
            raise ValueError(msg)
        try:
            async with asyncio.timeout(min(self._renew, remaining)):
                version = await adapter.write(body, expected=expected)
        except _Conflict:
            log.info("object lease write lost a conditional race")
            return None
        except _AccessDenied:
            raise
        # A transport/SDK error may arrive after the server applied the write.
        except Exception as exc:  # noqa: BLE001
            log.warning("cannot confirm object lease write", error_type=type(exc).__name__)
            return None
        if version == expected or self._monotonic() >= min(prior_until, valid_until):
            log.warning(
                "object lease write did not confirm a fresh lease within its validity window"
            )
            return None
        return _Claim(version=version, epoch=epoch, started=started, valid_until=valid_until)

    async def _pause(self, seconds: float, stop: asyncio.Event) -> None:
        if stop.is_set():
            return
        sleeper = asyncio.ensure_future(self._sleep(seconds))
        waiter = asyncio.create_task(stop.wait())
        try:
            done, _ = await asyncio.wait({sleeper, waiter}, return_when=asyncio.FIRST_COMPLETED)
            if sleeper in done:
                await sleeper
        finally:
            sleeper.cancel()
            waiter.cancel()
            await asyncio.gather(sleeper, waiter, return_exceptions=True)
