"""Write post-redaction entries to S3 before Loki can truncate or reject them."""

from __future__ import annotations

import asyncio
import base64
import gzip
import hashlib
import json
from collections import defaultdict, deque
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import quote
from uuid import uuid4
from weakref import WeakKeyDictionary

from sf2loki.model import Batch, LogEntry
from sf2loki.sinks.base import RetryableSinkError

if TYPE_CHECKING:
    from sf2loki.obs.metrics import ArchiveMetrics

ClientFactory = Callable[[], AbstractAsyncContextManager[Any]]
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_REQUEST_TIMEOUT = 45.0
_LOCK_NOT_CONFIGURED = {"ObjectLockConfigurationNotFoundError", "NoSuchObjectLockConfiguration"}


def _utc(value: datetime) -> datetime:
    # Match protobuf Timestamp.FromDatetime: interpret naive datetimes as UTC.
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _epoch_nanos(value: datetime) -> int:
    delta = _utc(value) - _EPOCH
    return ((delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds) * 1_000


def _segment(value: str | None) -> str:
    if not value:
        return "_unknown"
    # Partition labels are data, not paths. Escape slashes, percent signs and
    # standalone dot segments rather than letting clients normalise them.
    return value.replace(".", "%2E") if value in {".", ".."} else quote(value, safe="")


def _encode(entries: list[LogEntry], *, compressed: bool) -> bytes:
    body = b"".join(
        (
            json.dumps(
                {
                    "timestamp": _epoch_nanos(entry.timestamp),
                    "labels": dict(entry.labels),
                    "structured_metadata": dict(entry.structured_metadata),
                    "line": entry.line,
                },
                ensure_ascii=False,
                separators=(",", ":"),
            )
            + "\n"
        ).encode("utf-8")
        for entry in entries
    )
    return gzip.compress(body, mtime=0) if compressed else body


def _error_details(exc: Exception) -> tuple[str, int]:
    response = getattr(exc, "response", None)
    if not isinstance(response, dict):
        return "", 0
    code = response.get("Error", {}).get("Code", "")
    status = response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
    return str(code), status if isinstance(status, int) else 0


@dataclass(slots=True)
class _ObjectWrite:
    params: dict[str, Any]
    entry_count: int
    may_exist: bool = False


@dataclass(slots=True)
class _PendingFlush:
    batch: Batch
    writes: deque[_ObjectWrite]


@dataclass(frozen=True, slots=True)
class ArchiveBucketLock:
    """Object Lock status from bucket metadata, not proof of write permission."""

    enabled: bool
    default_retention: bool


class ArchiveWriteError(RetryableSinkError):
    """An unconfirmed archive write, including entries in unattempted partitions."""

    def __init__(self, unconfirmed_entries: int) -> None:
        super().__init__("archive object write not confirmed")
        self.unconfirmed_entries = unconfirmed_entries


class S3ArchiveSink:
    """Archive a batch with conditional writes, never modifying its entries.

    Callers retry the same Batch in the same consumer task after a retryable
    failure. It resumes at the failed object with the same key and bytes. A
    new batch starts a new write; an ended consumer task releases its state.
    """

    def __init__(
        self,
        *,
        bucket: str,
        prefix: str = "sf2loki/",
        region: str | None = None,
        endpoint_url: str | None = None,
        compression: Literal["gzip", "none"] = "gzip",
        object_lock_mode: Literal["none", "governance", "compliance"] = "none",
        retain_for: timedelta | None = None,
        client_factory: ClientFactory | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        metrics: ArchiveMetrics | None = None,
        retry_failed_writes: bool = True,
    ) -> None:
        if object_lock_mode != "none" and (retain_for is None or retain_for <= timedelta(0)):
            raise ValueError("archive retain_for must be positive with explicit Object Lock")
        self._bucket = bucket
        self._prefix = f"{prefix.rstrip('/')}/" if prefix else ""
        self._region = region
        self._endpoint_url = endpoint_url
        self._compressed = compression == "gzip"
        self._mode = object_lock_mode
        self._retain_for = retain_for
        self._clock = clock
        self._metrics = metrics
        self._retry_failed_writes = retry_failed_writes
        self._client_factory = client_factory or self._default_client_factory
        self._client: Any = None
        self._client_cm: AbstractAsyncContextManager[Any] | None = None
        self._client_lock = asyncio.Lock()
        self._pending: WeakKeyDictionary[asyncio.Task[Any], _PendingFlush] = WeakKeyDictionary()

    def _default_client_factory(self) -> AbstractAsyncContextManager[Any]:
        """Build the client lazily; the SDK must not retry a PUT behind our back."""
        from aiobotocore.config import AioConfig
        from aiobotocore.session import get_session

        result: AbstractAsyncContextManager[Any] = get_session().create_client(
            "s3",
            region_name=self._region,
            endpoint_url=self._endpoint_url,
            config=AioConfig(retries={"total_max_attempts": 1, "mode": "standard"}),
        )
        return result

    async def _get_client(self) -> Any:
        async with self._client_lock:
            if self._client_cm is None:
                cm = self._client_factory()
                self._client = await cm.__aenter__()
                self._client_cm = cm
            return self._client

    def _prepare(self, batch: Batch, now: datetime) -> _PendingFlush:
        groups: dict[tuple[str, str, str, str], list[LogEntry]] = defaultdict(list)
        for entry in batch.entries:
            if entry.checkpoint_only:
                continue
            org, source, kind = (
                _segment(entry.labels.get(name)) for name in ("sf_org_id", "source", "event_type")
            )
            groups[org, source, kind, _utc(entry.timestamp).strftime("%Y/%m/%d")].append(entry)

        writes: deque[_ObjectWrite] = deque()
        suffix = ".ndjson.gz" if self._compressed else ".ndjson"
        epoch_ms = _epoch_nanos(now) // 1_000_000
        for partition, entries in groups.items():
            body = _encode(entries, compressed=self._compressed)
            params: dict[str, Any] = {
                "Bucket": self._bucket,
                "Key": f"{self._prefix}{'/'.join(partition)}/{epoch_ms}-{uuid4().hex}{suffix}",
                "Body": body,
                "ContentType": "application/x-ndjson",
                # A bucket default may impose retention even without explicit
                # lock headers. Supply the checksum on both paths.
                "ContentMD5": base64.b64encode(
                    hashlib.md5(body, usedforsecurity=False).digest()
                ).decode("ascii"),
                "IfNoneMatch": "*",
            }
            if self._compressed:
                params["ContentEncoding"] = "gzip"
            if self._mode != "none":
                params["ObjectLockMode"] = self._mode.upper()
            writes.append(_ObjectWrite(params, len(entries)))
        return _PendingFlush(batch, writes)

    async def _put(self, write: _ObjectWrite) -> None:
        started = False
        try:
            async with asyncio.timeout(_REQUEST_TIMEOUT):
                client = await self._get_client()
                started = True
                await client.put_object(**write.params)
        except Exception as exc:  # noqa: BLE001 - any unconfirmed write must hold the checkpoint
            code, status = _error_details(exc)
            if write.may_exist and (code in {"PreconditionFailed", "412"} or status == 412):
                # A prior attempt at this private random key may have succeeded
                # without an acknowledgement. The condition kept it from being
                # overwritten; no extra immutable version was created.
                return
            if started and (status == 0 or status >= 500):
                write.may_exist = True
        else:
            return
        # SDK errors can carry endpoint details. Raise outside the handler, so
        # the exception chain does not expose the underlying request.
        raise RetryableSinkError("archive object write not confirmed")

    async def push(self, batch: Batch) -> None:
        task = asyncio.current_task()
        assert task is not None
        now = _utc(self._clock())
        pending = self._pending.get(task)
        if pending is None or pending.batch is not batch:
            pending = await asyncio.to_thread(self._prepare, batch, now)
            if self._retry_failed_writes:
                self._pending[task] = pending
        metrics = self._metrics
        loop = asyncio.get_running_loop()
        while pending.writes:
            write = pending.writes[0]
            if self._mode != "none" and self._retain_for is not None:
                # Rebase a still-unwritten object's retention after a stall.
                # An acknowledged earlier PUT remains locked for its original term.
                write.params["ObjectLockRetainUntilDate"] = now + self._retain_for
            started_at = loop.time()
            try:
                await self._put(write)
            except RetryableSinkError:
                if metrics is not None:
                    metrics.objects.labels(outcome="unconfirmed").inc()
                raise ArchiveWriteError(sum(item.entry_count for item in pending.writes)) from None
            else:
                pending.writes.popleft()
                if metrics is not None:
                    metrics.objects.labels(outcome="success").inc()
                    metrics.bytes.inc(len(write.params["Body"]))
            finally:
                if metrics is not None:
                    metrics.write_duration.observe(loop.time() - started_at)
        self._pending.pop(task, None)

    async def inspect_bucket(self) -> ArchiveBucketLock:
        """Check reachability and Object Lock without putting or deleting objects."""
        async with asyncio.timeout(_REQUEST_TIMEOUT), self._client_factory() as client:
            await client.head_bucket(Bucket=self._bucket)
            try:
                response = await client.get_object_lock_configuration(Bucket=self._bucket)
            except Exception as exc:
                if _error_details(exc)[0] in _LOCK_NOT_CONFIGURED:
                    return ArchiveBucketLock(enabled=False, default_retention=False)
                raise
        config = response.get("ObjectLockConfiguration", {})
        default = config.get("Rule", {}).get("DefaultRetention", {})
        enabled = config.get("ObjectLockEnabled") == "Enabled"
        return ArchiveBucketLock(
            enabled=enabled,
            default_retention=enabled
            and default.get("Mode") in {"GOVERNANCE", "COMPLIANCE"}
            and bool(default.get("Days") or default.get("Years")),
        )

    async def aclose(self) -> None:
        self._pending.clear()
        async with self._client_lock:
            if self._client_cm is not None:
                cm, self._client_cm = self._client_cm, None
                self._client = None
                await cm.__aexit__(None, None, None)
