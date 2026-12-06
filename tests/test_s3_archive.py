"""Exercise the archive's S3 boundary without optional dependencies or storage."""

from __future__ import annotations

import base64
import gzip
import hashlib
import json
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

import pytest

from sf2loki.model import Batch, CheckpointToken, LogEntry
from sf2loki.sinks.archive.s3_archive import ArchiveBucketLock, S3ArchiveSink
from sf2loki.sinks.base import RetryableSinkError

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

_FLUSHED = datetime(2025, 1, 2, 3, 4, 5, tzinfo=UTC)
_EVENT = datetime(2025, 1, 1, 1, 2, 3, 456789, tzinfo=timezone(timedelta(hours=2)))


class _S3Error(Exception):
    def __init__(self, code: str, status: int) -> None:
        super().__init__(code)
        self.response = {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}


class _Bucket:
    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []
        self.versions: dict[str, list[bytes]] = {}
        self.reads: list[tuple[str, str]] = []
        self.opens = 0
        self.closes = 0
        self.lock_config: dict[str, Any] | Exception = {}
        self.lose_ack_for: str | None = None

    @asynccontextmanager
    async def open(self) -> AsyncGenerator[_Bucket]:
        self.opens += 1
        try:
            yield self
        finally:
            self.closes += 1

    async def put_object(self, **params: Any) -> None:
        self.requests.append(params)
        key = params["Key"]
        if key in self.versions and params.get("IfNoneMatch") == "*":
            raise _S3Error("PreconditionFailed", 412)
        self.versions.setdefault(key, []).append(params["Body"])
        if self.lose_ack_for and self.lose_ack_for in key:
            raise TimeoutError

    async def head_bucket(self, *, Bucket: str) -> None:
        self.reads.append(("head", Bucket))

    async def get_object_lock_configuration(self, *, Bucket: str) -> dict[str, Any]:
        self.reads.append(("lock", Bucket))
        if isinstance(self.lock_config, Exception):
            raise self.lock_config
        return self.lock_config


def _entry(line: str, *, event_type: str = "Login", checkpoint_only: bool = False) -> LogEntry:
    return LogEntry(
        timestamp=_EVENT,
        labels={"sf_org_id": "example-org", "source": "pubsub", "event_type": event_type},
        line=line,
        structured_metadata={"environment": "lab"},
        checkpoint=CheckpointToken("fixture-cursor", "fixture-value"),
        checkpoint_only=checkpoint_only,
    )


def _checksum(request: dict[str, Any]) -> str:
    return base64.b64encode(hashlib.md5(request["Body"], usedforsecurity=False).digest()).decode()


async def test_archive_ndjson_roundtrip_and_explicit_lock() -> None:
    bucket = _Bucket()
    archive = S3ArchiveSink(
        bucket="example-archive",
        prefix="retention",
        client_factory=bucket.open,
        clock=lambda: _FLUSHED,
        object_lock_mode="compliance",
        retain_for=timedelta(days=2555),
    )
    line = '[redacted]\n café "audit" ' + "x" * 300_000
    try:
        await archive.push(
            Batch([_entry(line), _entry("second"), _entry("", checkpoint_only=True)])
        )
    finally:
        await archive.aclose()

    (request,) = bucket.requests
    key = request["Key"]
    assert key.startswith("retention/example-org/pubsub/Login/2024/12/31/1735787045000-")
    assert key.endswith(".ndjson.gz")
    assert request["ObjectLockMode"] == "COMPLIANCE"
    assert request["ObjectLockRetainUntilDate"] == _FLUSHED + timedelta(days=2555)
    assert request["ContentMD5"] == _checksum(request)
    assert request["ContentEncoding"] == "gzip"
    (body,) = bucket.versions[key]
    assert [json.loads(record) for record in gzip.decompress(body).splitlines()] == [
        {
            "timestamp": 1_735_686_123_456_789_000,
            "labels": {"sf_org_id": "example-org", "source": "pubsub", "event_type": "Login"},
            "structured_metadata": {"environment": "lab"},
            "line": expected_line,
        }
        for expected_line in (line, "second")
    ]
    assert bucket.opens == bucket.closes == 1


async def test_archive_bucket_default_uses_distinct_plain_objects() -> None:
    bucket = _Bucket()
    archive = S3ArchiveSink(
        bucket="example-archive",
        client_factory=bucket.open,
        clock=lambda: _FLUSHED,
        compression="none",
    )
    batch = Batch([_entry("first", event_type="Report/Export")])
    try:
        await archive.push(batch)
        await archive.push(batch)
    finally:
        await archive.aclose()

    first, second = bucket.requests
    assert first["Key"] != second["Key"]
    for request in (first, second):
        assert "/Report%2FExport/" in request["Key"]
        assert request["Key"].endswith(".ndjson")
        assert "ContentEncoding" not in request
        assert "ObjectLockMode" not in request and "ObjectLockRetainUntilDate" not in request
        assert request["ContentMD5"] == _checksum(request)
        assert json.loads(bucket.versions[request["Key"]][0])["line"] == "first"


async def test_checkpoint_only_does_not_open_storage() -> None:
    bucket = _Bucket()
    archive = S3ArchiveSink(bucket="example-archive", client_factory=bucket.open)
    await archive.push(Batch([_entry("", checkpoint_only=True)]))
    await archive.aclose()

    assert bucket.opens == 0
    assert bucket.requests == []


async def test_archive_retry_does_not_rewrite_completed_partitions_or_lost_ack() -> None:
    bucket = _Bucket()
    bucket.lose_ack_for = "/Export/"
    archive = S3ArchiveSink(bucket="example-archive", client_factory=bucket.open)
    batch = Batch([_entry("login"), _entry("export", event_type="Export")])
    try:
        with pytest.raises(RetryableSinkError):
            await archive.push(batch)
        await archive.push(batch)
    finally:
        await archive.aclose()

    first, unconfirmed, retried = bucket.requests
    assert "/Login/" in first["Key"]
    assert "/Export/" in unconfirmed["Key"]
    assert unconfirmed == retried
    assert {
        key: [json.loads(gzip.decompress(body))["line"] for body in versions]
        for key, versions in bucket.versions.items()
    } == {first["Key"]: ["login"], unconfirmed["Key"]: ["export"]}


async def test_archive_does_not_accept_an_unexplained_precondition_failure() -> None:
    class _ConflictBucket(_Bucket):
        async def put_object(self, **_params: Any) -> None:
            raise _S3Error("PreconditionFailed", 412)

    archive = S3ArchiveSink(bucket="example-archive", client_factory=_ConflictBucket().open)
    try:
        with pytest.raises(RetryableSinkError):
            await archive.push(Batch([_entry("ours")]))
    finally:
        await archive.aclose()


@pytest.mark.parametrize(
    ("lock_config", "expected"),
    [
        (
            {
                "ObjectLockConfiguration": {
                    "ObjectLockEnabled": "Enabled",
                    "Rule": {"DefaultRetention": {"Mode": "GOVERNANCE", "Days": 1}},
                }
            },
            ArchiveBucketLock(enabled=True, default_retention=True),
        ),
        (
            {"ObjectLockConfiguration": {"ObjectLockEnabled": "Enabled"}},
            ArchiveBucketLock(enabled=True, default_retention=False),
        ),
        (
            _S3Error("ObjectLockConfigurationNotFoundError", 404),
            ArchiveBucketLock(enabled=False, default_retention=False),
        ),
    ],
)
async def test_archive_bucket_check_is_read_only(
    lock_config: dict[str, Any] | Exception, expected: ArchiveBucketLock
) -> None:
    bucket = _Bucket()
    bucket.lock_config = lock_config
    archive = S3ArchiveSink(bucket="example-archive", client_factory=bucket.open)

    assert await archive.inspect_bucket() == expected
    assert bucket.reads == [("head", "example-archive"), ("lock", "example-archive")]
    assert bucket.requests == []
    assert bucket.opens == bucket.closes == 1
