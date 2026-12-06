"""Archive ordering and failure policy through the daemon's Pipeline entry point."""

from __future__ import annotations

import asyncio
import gzip
import json
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import httpx
import pytest

from sf2loki import app as app_module
from sf2loki.app import App, Pipeline
from sf2loki.config import ArchiveConfig, Config, EgressConfig, LokiBatchConfig, LokiConfig
from sf2loki.doctor import _check_archive
from sf2loki.egress import EgressGovernor
from sf2loki.model import Batch, CheckpointToken, LogEntry
from sf2loki.obs.metrics import Metrics
from sf2loki.sinks.archive import build_archive
from sf2loki.sinks.base import RetryableSinkError
from sf2loki.sinks.loki.sink import LokiSink
from sf2loki.state.file_store import FileCheckpointStore

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Generator
    from pathlib import Path

    from sf2loki.sinks.base import Sink
    from sf2loki.state.base import CheckpointStore

_CURSOR = "fixture:events"
_OTHER_CURSOR = "fixture:keepalive"
_AT = datetime(2025, 1, 2, tzinfo=UTC)


class _S3Error(Exception):
    def __init__(self, code: str, status: int) -> None:
        super().__init__("fixture-provider-only-detail")
        self.response = {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}


class _Bucket:
    def __init__(self) -> None:
        self.opens = 0
        self.requests: list[str] = []
        self.versions: dict[str, list[bytes]] = {}
        self.before_write: Callable[[str], None] | None = None
        self.reads: list[tuple[str, str]] = []
        self.lock: dict[str, Any] | Exception = {}

    @asynccontextmanager
    async def open(self) -> AsyncGenerator[_Bucket]:
        self.opens += 1
        yield self

    async def put_object(self, **params: Any) -> None:
        key: str = params["Key"]
        self.requests.append(key)
        if self.before_write is not None:
            self.before_write(key)
        if key in self.versions and params.get("IfNoneMatch") == "*":
            raise _S3Error("PreconditionFailed", 412)
        self.versions.setdefault(key, []).append(params["Body"])

    async def head_bucket(self, *, Bucket: str) -> None:
        self.reads.append(("head", Bucket))

    async def get_object_lock_configuration(self, *, Bucket: str) -> dict[str, Any]:
        self.reads.append(("lock", Bucket))
        if isinstance(self.lock, Exception):
            raise self.lock
        return self.lock

    def lines(self) -> list[str]:
        return [
            json.loads(row)["line"]
            for versions in self.versions.values()
            for body in versions
            for row in gzip.decompress(body).splitlines()
        ]


def _entry(
    value: int,
    line: str = '{"actor":"[redacted]"}',
    *,
    kind: str = "Login",
    key: str = _CURSOR,
    checkpoint_only: bool = False,
) -> LogEntry:
    return LogEntry(
        timestamp=_AT,
        labels={"source": "pubsub", "event_type": kind, "sf_org_id": "example-org"},
        line=line,
        structured_metadata={"field": "[redacted]"},
        checkpoint=CheckpointToken(key, str(value)),
        checkpoint_only=checkpoint_only,
    )


class _Source:
    name = "pubsub"

    def __init__(self, entries: list[LogEntry]) -> None:
        self._entries = entries

    async def events(self, state: CheckpointStore, _stop: asyncio.Event) -> AsyncIterator[LogEntry]:
        for entry in self._entries:
            token = entry.checkpoint
            if int(token.value) > int(await state.load(token.key) or 0):
                yield entry


class _LokiEdge:
    def __init__(self, send: Callable[[Batch], Awaitable[None]] | None = None) -> None:
        self._send = send
        self.payloads: list[list[str]] = []

    async def push(self, batch: Batch) -> None:
        self.payloads.append([entry.line for entry in batch.entries])
        if self._send is not None:
            await self._send(batch)

    async def aclose(self) -> None:
        pass


@contextmanager
def _state(path: Path) -> Generator[FileCheckpointStore]:
    state = FileCheckpointStore(path)
    try:
        yield state
    finally:
        state.close()


async def _run_pipeline(
    entries: list[LogEntry],
    bucket: _Bucket,
    loki: Sink,
    state: FileCheckpointStore,
    metrics: Metrics,
    *,
    stop: asyncio.Event | None = None,
    cfg: ArchiveConfig | None = None,
    batch: LokiBatchConfig | None = None,
    governor: EgressGovernor | None = None,
) -> None:
    cfg = cfg if cfg is not None else ArchiveConfig(bucket="example-archive")
    archive = build_archive(cfg, metrics=metrics.archive, client_factory=bucket.open)
    pipe = Pipeline(
        sources=[_Source(entries)],
        sink=loki,
        state=state,
        batch=batch if batch is not None else LokiBatchConfig(max_entries=len(entries)),
        metrics=metrics,
        governor=governor,
        archive=archive,
        archive_on_error=cfg.on_error,
    )
    try:
        async with asyncio.timeout(5):
            await pipe.run(stop if stop is not None else asyncio.Event())
    finally:
        await archive.aclose()


async def test_archive_written_once_across_loki_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(app_module, "_RETRY_BACKOFF_BASE", 0.0)
    bucket, metrics = _Bucket(), Metrics()
    row = _entry(1)
    with _state(tmp_path / "state.json") as state:
        seen: list[str] = []

        async def loki_send(_batch: Batch) -> None:
            assert await state.load(_CURSOR) is None
            assert len(bucket.requests) == 1, "Loki retries must not reissue an archive PUT"
            (key,) = bucket.versions
            assert bucket.lines() == [row.line]
            seen.append(key)
            if len(seen) < 3:
                raise RetryableSinkError("fixture retry")

        loki = _LokiEdge(loki_send)
        await _run_pipeline([row], bucket, loki, state, metrics)
        assert await state.load(_CURSOR) == "1"
    assert loki.payloads == [[row.line]] * 3
    assert seen == [bucket.requests[0]] * 3
    assert (
        metrics.registry.get_sample_value("sf2loki_archive_objects_total", {"outcome": "success"})
        == 1
    )
    assert metrics.registry.get_sample_value("sf2loki_archive_bytes_total") == len(
        bucket.versions[seen[0]][0]
    )
    assert metrics.registry.get_sample_value("sf2loki_archive_write_duration_count") == 1


async def test_no_commit_when_archive_write_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(app_module, "_RETRY_BACKOFF_BASE", 0.0)
    bucket, loki, metrics = _Bucket(), _LokiEdge(), Metrics()
    stop = asyncio.Event()

    def fail(_key: str) -> None:
        if len(bucket.requests) == 2:
            stop.set()
        raise _S3Error("AccessDenied", 403)

    bucket.before_write = fail
    row = _entry(1)
    entries = [
        row,
        _entry(1, key=_OTHER_CURSOR, checkpoint_only=True),
        _entry(2, key=_OTHER_CURSOR, checkpoint_only=True),
    ]
    path = tmp_path / "state.json"
    with _state(path) as state:
        await _run_pipeline(
            entries, bucket, loki, state, metrics, stop=stop, batch=LokiBatchConfig(max_entries=2)
        )
        assert loki.payloads == [], "strict archive failure must hold Loki delivery"
        assert await state.load(_CURSOR) is None
        assert await state.load(_OTHER_CURSOR) is None, "later keepalive cannot skip the gap"
    assert len(bucket.requests) == 2 and len(set(bucket.requests)) == 1
    assert not bucket.versions
    assert metrics.registry.sum_samples("sf2loki_loki_push_total") == 0
    assert metrics.registry.get_sample_value("sf2loki_archive_failing", {"lane": "streaming"}) == 1
    assert metrics.registry.sum_samples("sf2loki_archive_entries_dropped_total") == 0

    # New state handle, source, pipeline, S3 adapter and stop signal: replay the
    # event from the last durable cursor, not from the failed consumer's memory.
    recovered = _Bucket()
    with _state(path) as state:
        await _run_pipeline(entries, recovered, loki, state, metrics)
        assert await state.load(_CURSOR) == "1"
        assert await state.load(_OTHER_CURSOR) == "2"
    assert loki.payloads == [[row.line]]
    assert recovered.lines() == [row.line]
    assert metrics.registry.get_sample_value("sf2loki_archive_failing", {"lane": "streaming"}) == 0


async def test_archive_drop_mode_continues_to_loki(tmp_path: Path) -> None:
    bucket, metrics = _Bucket(), Metrics()
    rows = [_entry(1, "login"), _entry(2, "export", kind="Export"), _entry(3, "api", kind="Api")]
    cfg = ArchiveConfig(bucket="example-archive", on_error="drop")

    def fail_one_partition(key: str) -> None:
        if "/Export/" in key:
            raise _S3Error("AccessDenied", 403)

    bucket.before_write = fail_one_partition
    with _state(tmp_path / "state.json") as state:

        async def loki_send(_batch: Batch) -> None:
            assert await state.load(_CURSOR) is None
            assert bucket.lines() == ["login"]

        loki = _LokiEdge(loki_send)
        await _run_pipeline(rows, bucket, loki, state, metrics, cfg=cfg)
        assert await state.load(_CURSOR) == "3"
    assert loki.payloads == [["login", "export", "api"]]
    assert len(bucket.requests) == 2
    assert metrics.registry.get_sample_value("sf2loki_archive_failing", {"lane": "streaming"}) == 1
    assert metrics.registry.get_sample_value("sf2loki_loki_push_total", {"outcome": "success"}) == 1
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_archive_entries_dropped_total", {"reason": "write_failed"}
        )
        == 2
    ), "count only entries without a confirmed archive object"


@pytest.mark.parametrize("checkpoint_only", [True, False], ids=["checkpoint-only", "budget-drop"])
async def test_archive_does_not_receive_non_admitted_entries(
    tmp_path: Path, checkpoint_only: bool
) -> None:
    bucket, loki, metrics = _Bucket(), _LokiEdge(), Metrics()
    row = _entry(1, "" if checkpoint_only else "too large", checkpoint_only=checkpoint_only)
    with _state(tmp_path / "state.json") as state:
        governor = (
            None
            if checkpoint_only
            else EgressGovernor(
                EgressConfig(daily_byte_budget=1, budget_action="drop"),
                state=state,
                metrics=metrics,
            )
        )
        await _run_pipeline([row], bucket, loki, state, metrics, governor=governor)
        assert await state.load(_CURSOR) == "1"
    assert bucket.opens == 0
    assert loki.payloads == []
    assert metrics.registry.sum_samples("sf2loki_archive_objects_total") == 0


@pytest.mark.parametrize("status", [204, 400], ids=["loki-cap", "loki-permanent-rejection"])
async def test_archive_keeps_full_line_even_when_loki_caps_or_rejects(
    tmp_path: Path, status: int
) -> None:
    bucket, metrics = _Bucket(), Metrics()
    original = "雪" * 100
    row = _entry(1, original)
    batch = LokiBatchConfig(max_entries=1, max_line_bytes=32)
    cfg = LokiConfig(
        url="https://loki.invalid/push", encoding="json", compression="none", batch=batch
    )
    lines: list[str] = []

    with _state(tmp_path / "state.json") as state:

        async def receive(request: httpx.Request) -> httpx.Response:
            assert await state.load(_CURSOR) is None
            assert bucket.lines() == [original], "archive must precede any Loki mutation"
            (stream,) = json.loads(request.content)["streams"]
            ((_, sent, metadata),) = stream["values"]
            assert metadata == {"field": "[redacted]"}
            lines.append(sent)
            return httpx.Response(status)

        async with httpx.AsyncClient(transport=httpx.MockTransport(receive)) as client:
            loki = LokiSink(cfg, client, metrics=metrics)
            await _run_pipeline([row], bucket, loki, state, metrics, batch=batch)
        assert await state.load(_CURSOR) == "1"
    (capped,) = lines
    assert len(capped.encode()) <= 32 and capped != original
    assert bucket.lines() == [original]
    assert metrics.registry.sum_samples("sf2loki_loki_entries_dropped_total") == (status == 400)


async def test_disabled_archive_is_inert(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def unexpected_archive(*_args: Any, **_kwargs: Any) -> None:
        pytest.fail("disabled archive must not be constructed")

    monkeypatch.setattr(app_module, "build_archive", unexpected_archive)
    cfg = Config.model_validate(
        {
            "salesforce": {
                "auth_mode": "client_credentials",
                "login_url": "https://salesforce.invalid",
                "client_id": "fixture-client",
                "client_secret": "fixture-secret",
            },
            "sink": {"loki": {"url": "https://loki.invalid/push"}},
            "state": {"file": {"path": str(tmp_path / "state.json")}},
        }
    )
    app = App.build(cfg)
    try:
        assert "archive" not in vars(app._metrics), "archive instruments must not be registered"
    finally:
        await app._shutdown()
        app._metrics.shutdown()


@pytest.mark.parametrize(
    ("mode", "lock", "status"),
    [
        ("none", {"ObjectLockEnabled": "Enabled"}, "WARN"),
        (
            "none",
            {
                "ObjectLockEnabled": "Enabled",
                "Rule": {
                    "DefaultRetention": {
                        "Mode": "GOVERNANCE",
                        "Days": 1,
                    }
                },
            },
            "PASS",
        ),
        ("compliance", _S3Error("ObjectLockConfigurationNotFoundError", 404), "FAIL"),
        ("none", _S3Error("AccessDenied", 403), "FAIL"),
    ],
    ids=["no-default", "bucket-default", "explicit-on-unlocked-bucket", "cannot-read-lock"],
)
async def test_doctor_archive_reports_retention_without_writing(
    mode: str, lock: dict[str, Any] | Exception, status: str
) -> None:
    bucket = _Bucket()
    bucket.lock = lock if isinstance(lock, Exception) else {"ObjectLockConfiguration": lock}
    cfg = ArchiveConfig.model_validate(
        {
            "bucket": "example-archive",
            "object_lock_mode": mode,
            "retain_for": "2d" if mode != "none" else None,
        }
    )
    result = await _check_archive(cfg, client_factory=bucket.open)
    assert result.status == status
    assert "write permission unverified" in result.detail
    assert "fixture-provider-only-detail" not in result.detail
    assert bucket.reads == [("head", "example-archive"), ("lock", "example-archive")]
    assert bucket.requests == []
