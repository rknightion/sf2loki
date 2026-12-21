"""Exercise the production trace call sites without network exporters."""

from __future__ import annotations

import asyncio
import io
import json
from contextlib import aclosing
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import httpx
import pytest
import respx
from opentelemetry.exporter.otlp.proto.http import metric_exporter, trace_exporter
from opentelemetry.sdk.metrics.export import ConsoleMetricExporter
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode, get_current_span, use_span

from sf2loki.app import App
from sf2loki.auth.jwt_auth import AuthError, TokenProvider
from sf2loki.config import Config, EventLogFileConfig
from sf2loki.coordinate.base import NoopCoordinator
from sf2loki.obs.tracing import Tracing
from sf2loki.salesforce.eventlogfile_client import EventLogFileClient
from sf2loki.sinks.loki import sink
from sf2loki.sources.eventlogfile_source import EventLogFileSource
from sf2loki.state.file_store import FileCheckpointStore

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable
    from pathlib import Path

    from opentelemetry.sdk.trace import ReadableSpan

    from sf2loki.model import LogEntry
    from sf2loki.state.base import CheckpointStore

_SALESFORCE = "https://salesforce.invalid"
_TOKEN = _SALESFORCE + "/services/oauth2/token"
_LOKI = "https://loki.invalid/loki/api/v1/push"
_METRICS = "https://collector.invalid/otlp/v1/metrics"
_TRACES = "https://collector.invalid/otlp/v1/traces"
_SENSITIVE_TYPE = "SensitiveTypeMarker"
_SENSITIVE_FILE = "0ATsensitive001"
_SENSITIVE_BODY = "sensitive-body-marker"
_LOGFILE = f"/sobjects/EventLogFile/{_SENSITIVE_FILE}/LogFile"
_SALESFORCE_CONFIG = {
    "client_id": "sensitive-client-marker",
    "auth_mode": "client_credentials",
    "login_url": _SALESFORCE,
    "client_secret": "sensitive-secret-marker",
    "org_id": "sensitive-org-marker",
}


class _Exporter(InMemorySpanExporter):
    def __init__(self) -> None:
        super().__init__()
        self.closes = 0

    def shutdown(self) -> None:
        self.closes += 1
        super().shutdown()


@pytest.fixture
def offline_exporters(monkeypatch: pytest.MonkeyPatch) -> tuple[_Exporter, list[str]]:
    exporter = _Exporter()
    created: list[str] = []

    def metrics(*, endpoint: str, headers: dict[str, str]) -> ConsoleMetricExporter:
        assert endpoint == _METRICS
        assert headers == {"x-test": "sensitive-header-marker"}
        return ConsoleMetricExporter(out=io.StringIO())

    def traces(*, endpoint: str, headers: dict[str, str]) -> _Exporter:
        assert headers == {"x-test": "sensitive-header-marker"}
        created.append(endpoint)
        return exporter

    monkeypatch.setattr(metric_exporter, "OTLPMetricExporter", metrics)
    monkeypatch.setattr(trace_exporter, "OTLPSpanExporter", traces)
    return exporter, created


def _config(path: Path, *, traces: bool = True) -> Config:
    return Config(
        salesforce=_SALESFORCE_CONFIG,
        sink={
            "loki": {
                "url": _LOKI,
                "encoding": "json",
                "compression": "none",
                "batch": {"max_entries": 1},
            }
        },
        sources={
            "pubsub": {"enabled": False},
            "eventlogfile": {"enabled": True, "event_types": ["*"], "settle_window": 0},
            "eventlog_objects": {
                "enabled": True,
                "objects": [
                    {"name": "SensitiveBigObject", "big_object": True, "settle_window": 0},
                ],
            },
        },
        state={"file": {"path": path}},
        service={
            "health_addr": "127.0.0.1:0",
            "telemetry": {
                "enabled": True,
                "endpoint": _METRICS,
                "auth": "none",
                "headers": {"x-test": "sensitive-header-marker"},
                "traces_enabled": traces,
            },
        },
    )


def _salesforce_fixtures() -> tuple[respx.Route, datetime]:
    respx.post(_TOKEN).mock(
        return_value=httpx.Response(
            200,
            json={
                "access_token": "sensitive-token-marker",
                "instance_url": _SALESFORCE,
            },
        )
    )
    stamp = datetime.now(UTC) - timedelta(minutes=15)
    date = stamp.isoformat(timespec="milliseconds")

    def query(request: httpx.Request) -> httpx.Response:
        statement = request.url.params["q"]
        if "GROUP BY EventType" in statement:
            records = [{"EventType": _SENSITIVE_TYPE}]
        elif "FROM EventLogFile" in statement:
            records = [{"EventType": _SENSITIVE_TYPE, "Id": _SENSITIVE_FILE, "CreatedDate": date}]
        else:
            assert "FROM SensitiveBigObject" in statement and "ORDER BY EventDate DESC" in statement
            records = [
                {
                    "EventIdentifier": "sensitive-big-id",
                    "EventDate": date,
                    "Detail": _SENSITIVE_BODY,
                }
            ]
        return httpx.Response(200, json={"done": True, "records": records})

    respx.get(host="salesforce.invalid", path__regex=r"/services/data/v[^/]+/query$").mock(
        side_effect=query
    )
    return respx.get(
        host="salesforce.invalid", path__regex=rf"/services/data/v[^/]+{_LOGFILE}$"
    ), stamp


def _csv(stamp: datetime, count: int = 1) -> str:
    return "TIMESTAMP,REQUEST_ID,QUERY\n" + "".join(
        f"{stamp:%Y%m%d%H%M%S}.000,sensitive-request-{index},{_SENSITIVE_BODY}\n"
        for index in range(count)
    )


def _assert_private(spans: tuple[ReadableSpan, ...]) -> None:
    for span in spans:
        encoded = span.to_json()
        for marker in (
            "sensitive-",
            _SENSITIVE_FILE,
            _SENSITIVE_TYPE,
            _SALESFORCE,
            _LOKI,
            _TRACES,
            "SensitiveBigObject",
        ):
            assert marker not in encoded
        assert not span.status.description


@pytest.mark.asyncio
@respx.mock
@pytest.mark.parametrize("download_status", [200, 404])
async def test_elf_trace_children_and_cleanup_when_consumer_stops(
    tmp_path: Path,
    download_status: int,
) -> None:
    route, stamp = _salesforce_fixtures()
    route.mock(return_value=httpx.Response(download_status, text=_csv(stamp, count=5)))
    cfg = _config(tmp_path / "state.json").resolved_orgs()[0]
    exporter = _Exporter()
    tracing = Tracing(enabled=True, exporter=exporter)
    state = FileCheckpointStore(tmp_path / "state.json")
    try:
        async with httpx.AsyncClient() as http:
            client = EventLogFileClient(
                cfg.salesforce,
                TokenProvider(cfg.salesforce, http),
                http,
                tracing=tracing,
            )
            source = EventLogFileSource(
                EventLogFileConfig(
                    enabled=True, event_types=[{"name": "*"}], settle_window=timedelta(0)
                ),
                client,
                sm_fields=[],
                poll_once=True,
                tracing=tracing,
            )
            with tracing.span("caller") as caller, use_span(caller, end_on_exit=False):
                async with aclosing(source.events(state, asyncio.Event())) as entries:
                    if download_status == 200:
                        row = await anext(entries)
                        assert _SENSITIVE_BODY in row.line
                        # Only the caller, not any open source span, may be current here.
                        assert get_current_span() is caller
                    else:
                        assert [row async for row in entries] == []
                assert get_current_span() is caller
    finally:
        state.close()
        tracing.shutdown()
    spans = exporter.get_finished_spans()
    _assert_private(spans)
    by_name = {span.name: span for span in spans}
    expected = {"caller", "elf.poll_cycle", "elf.event_type", "elf.download"}
    assert set(by_name) == expected | ({"elf.parse"} if download_status == 200 else set())
    cycle = by_name["elf.poll_cycle"]
    worker = by_name["elf.event_type"]
    assert cycle.parent is None
    assert worker.parent == cycle.context
    assert by_name["elf.download"].parent == worker.context
    if download_status == 200:
        assert by_name["elf.parse"].parent == worker.context
        assert by_name["elf.download"].attributes == {"byte_count": len(_csv(stamp, count=5))}
    else:
        assert worker.status.status_code is StatusCode.ERROR
        assert by_name["elf.download"].status.status_code is StatusCode.ERROR


@pytest.mark.asyncio
@respx.mock
@pytest.mark.parametrize("enabled", [True, False])
async def test_app_traces_real_push_retry_and_commit_after_push(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    offline_exporters: tuple[_Exporter, list[str]],
    enabled: bool,
) -> None:
    exporter, trace_urls = offline_exporters
    route, stamp = _salesforce_fixtures()
    route.mock(return_value=httpx.Response(200, text=_csv(stamp)))
    monkeypatch.setattr(sink, "_WAIT_MIN", 0.0)
    monkeypatch.setattr(sink, "_WAIT_MAX", 0.0)
    monkeypatch.setattr(asyncio.get_running_loop(), "add_signal_handler", lambda *_: None)
    pushes = 0
    accepted = 0
    committed: dict[str, str] = {}
    complete = asyncio.Event()

    def push(request: httpx.Request) -> httpx.Response:
        nonlocal pushes, accepted
        pushes += 1
        assert _SENSITIVE_BODY in request.content.decode()
        if pushes == 1:
            return httpx.Response(429, headers={"Retry-After": "0"}, text="sensitive-response")
        if pushes == 2:
            raise httpx.ConnectError("sensitive-transport-error")
        accepted += 1
        return httpx.Response(204)

    respx.post(_LOKI).mock(side_effect=push)
    commit_many = FileCheckpointStore.commit_many

    async def commit(self: FileCheckpointStore, items: dict[str, str]) -> None:
        assert accepted > len(committed), "a checkpoint became writable before a successful push"
        await commit_many(self, items)
        committed.update(items)
        if len(committed) == 2:
            complete.set()

    async def coordinator(
        self: NoopCoordinator,
        *,
        on_acquire: Callable[[], Awaitable[None]],
        on_lose: Callable[[], Awaitable[None]],
        stop: asyncio.Event,
    ) -> None:
        await on_acquire()
        await complete.wait()
        await on_lose()
        assert exporter.closes == 0  # Lease loss is not process shutdown.
        stop.set()

    monkeypatch.setattr(FileCheckpointStore, "commit_many", commit)
    monkeypatch.setattr(NoopCoordinator, "run", coordinator)
    path = tmp_path / "state.json"
    app = App.build(_config(path, traces=enabled))
    assert not trace_urls  # --check and doctor composition do not start tracing.
    await asyncio.wait_for(app.run(), timeout=5)
    assert pushes == 4 and accepted == 2
    assert set(committed) == {
        f"eventlogfile:{_SENSITIVE_TYPE}",
        "eventlog_objects:SensitiveBigObject",
    }
    assert _SENSITIVE_FILE in json.dumps(committed)
    assert path.exists()
    spans = exporter.get_finished_spans()
    if not enabled:
        assert not spans and not trace_urls and exporter.closes == 0
        return
    assert trace_urls == [_TRACES] and exporter.closes == 1
    _assert_private(spans)
    (drain,) = [span for span in spans if span.name == "eventlog_objects.drain_segment"]
    assert drain.attributes == {"record_count": 1}
    loki = sorted(
        (span for span in spans if span.name == "loki.push"), key=lambda s: s.start_time or 0
    )
    checkpoints = sorted(
        (span for span in spans if span.name == "checkpoint.commit_many"),
        key=lambda s: s.start_time or 0,
    )
    assert len(loki) == len(checkpoints) == 2
    assert [event.name for event in loki[0].events] == ["retry_attempt"] * 3
    assert [event.attributes for event in loki[0].events] == [
        {"attempt": 1, "status": 429, "retry_after_seconds": 0.0},
        {"attempt": 2, "outcome": "transport_error"},
        {"attempt": 3, "status": 204},
    ]
    for post, checkpoint in zip(loki, checkpoints, strict=True):
        assert post.parent is None and checkpoint.parent is None
        assert post.end_time is not None and checkpoint.start_time is not None
        assert post.end_time <= checkpoint.start_time
        assert checkpoint.attributes == {"key_count": 1}
    assert {span.name for span in spans} == {
        "elf.poll_cycle",
        "elf.event_type",
        "elf.download",
        "elf.parse",
        "eventlog_objects.drain_segment",
        "loki.push",
        "checkpoint.commit_many",
    }


@pytest.mark.asyncio
@respx.mock
async def test_auth_probe_failure_closes_the_activated_trace_exporter(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    offline_exporters: tuple[_Exporter, list[str]],
) -> None:
    exporter, trace_urls = offline_exporters
    respx.post(_TOKEN).mock(return_value=httpx.Response(400, json={"error": "invalid_client"}))
    monkeypatch.setattr(asyncio.get_running_loop(), "add_signal_handler", lambda *_: None)
    app = App.build(_config(tmp_path / "state.json"))
    with pytest.raises(AuthError):
        await asyncio.wait_for(app.run(), timeout=5)
    assert trace_urls == [_TRACES] and exporter.closes == 1
    assert not exporter.get_finished_spans()


@pytest.mark.asyncio
@respx.mock
async def test_app_cancellation_closes_backpressured_source_before_exporter(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    offline_exporters: tuple[_Exporter, list[str]],
) -> None:
    exporter, _ = offline_exporters
    route, stamp = _salesforce_fixtures()
    route.mock(return_value=httpx.Response(200, text=_csv(stamp, count=110)))
    monkeypatch.setattr(asyncio.get_running_loop(), "add_signal_handler", lambda *_: None)
    cfg = _config(tmp_path / "state.json")
    cfg.service.shutdown_grace = timedelta(0)
    cfg.sources.eventlog_objects.enabled = False
    cfg.sink.loki.batch.queue_maxsize = 100
    # Exercise the extra iterator boundary in multi-org mode as well.
    cfg = Config.model_validate(
        {
            **cfg.model_dump(exclude={"salesforce", "sources"}),
            "orgs": [
                {"name": "test-org", "salesforce": _SALESFORCE_CONFIG, "sources": cfg.sources}
            ],
        }
    )
    post_started = asyncio.Event()
    post_closed = asyncio.Event()
    queue_full = asyncio.Event()

    async def blocked_push(request: httpx.Request) -> httpx.Response:
        assert _SENSITIVE_BODY in request.content.decode()
        post_started.set()
        try:
            await asyncio.get_running_loop().create_future()  # Pending until cancellation.
        finally:
            post_closed.set()
        raise AssertionError("push must not complete")

    respx.post(_LOKI).mock(side_effect=blocked_push)
    original_events = EventLogFileSource.events
    observed: list[AsyncGenerator[LogEntry]] = []

    def observe(
        self: EventLogFileSource, state: CheckpointStore, stop: asyncio.Event
    ) -> AsyncGenerator[LogEntry]:
        async def rows() -> AsyncGenerator[LogEntry]:
            count = 0
            async with aclosing(inner):
                async for row in inner:
                    count += 1
                    if count == 102:
                        # One row in Loki, a hundred buffered, and one still to enqueue.
                        queue_full.set()
                    yield row

        inner = original_events(self, state, stop)
        iterator = rows()
        observed.append(iterator)  # Do not rely on generator GC during shutdown.
        return iterator

    monkeypatch.setattr(EventLogFileSource, "events", observe)
    app_task = asyncio.create_task(App.build(cfg).run())
    try:
        async with asyncio.timeout(5):
            await post_started.wait()
            await queue_full.wait()
    finally:
        app_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(app_task, timeout=5)
    try:
        assert exporter.closes == 1 and post_closed.is_set()
        spans = exporter.get_finished_spans()
        assert {span.name for span in spans} == {
            "elf.poll_cycle",
            "elf.event_type",
            "elf.download",
            "elf.parse",
            "loki.push",
        }
        _assert_private(spans)
        assert not cfg.state.file.path.exists()
    finally:
        for iterator in observed:
            await iterator.aclose()
