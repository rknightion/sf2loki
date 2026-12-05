"""Integration tests for App.build wiring (no network)."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import signal
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import aclosing
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar

import httpx
import pytest
import respx
import yaml
from structlog.testing import capture_logs

from sf2loki import app as app_module
from sf2loki.app import App, _drain_with_grace
from sf2loki.auth.jwt_auth import TokenProvider
from sf2loki.cli import main
from sf2loki.config import Config
from sf2loki.model import Batch, CheckpointToken, LogEntry
from sf2loki.obs.limits_poller import LimitsPoller
from sf2loki.salesforce.eventlogfile_client import EventLogFileClient, EventLogFileMeta
from sf2loki.salesforce.metadata_client import MetadataClient
from sf2loki.salesforce.pubsub_client import DecodedEvent, PubSubClient
from sf2loki.sinks.loki.labels import LabelGuardError
from sf2loki.sources.eventlog_objects_source import EventLogObjectsSource
from sf2loki.sources.eventlogfile_source import EventLogFileSource
from sf2loki.sources.overlap import OverlapError
from sf2loki.sources.pubsub_source import PubSubSource
from sf2loki.state.base import CheckpointStore
from sf2loki.state.file_store import FileCheckpointStore, StateFileCorruptError

if TYPE_CHECKING:
    from opentelemetry.context import Context


def _cfg(**over: Any) -> Config:
    base: dict[str, Any] = {
        "salesforce": {
            "client_id": "cid",
            "username": "svc@example.com",
            "private_key": "DUMMY",
        },
        "sink": {"loki": {"url": "http://loki:3100/loki/api/v1/push"}},
        "sources": {
            "pubsub": {"enabled": False},
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
        },
    }
    for k, v in over.items():
        base[k] = v
    return Config(**base)


def _source_types(appn: App) -> list[type]:
    return [type(s) for s in appn._pipeline._sources]


def test_build_pubsub_only() -> None:
    cfg = _cfg(sources={"pubsub": {"enabled": True, "topics": ["/event/LoginEventStream"]}})
    appn = App.build(cfg)
    assert _source_types(appn) == [PubSubSource]


def test_build_eventlog_objects_only() -> None:
    cfg = _cfg(
        sources={
            "pubsub": {"enabled": False},
            "eventlog_objects": {"enabled": True, "objects": [{"name": "LoginEvent"}]},
        }
    )
    appn = App.build(cfg)
    assert _source_types(appn) == [EventLogObjectsSource]


def test_build_all_sources() -> None:
    cfg = _cfg(
        sources={
            "pubsub": {"enabled": True, "topics": ["/event/X"]},
            "eventlog_objects": {"enabled": True, "objects": [{"name": "LoginEvent"}]},
            # Disjoint categories (x / login / report) so the overlap guard passes.
            "eventlogfile": {"enabled": True, "event_types": ["Report"]},
        }
    )
    appn = App.build(cfg)
    assert set(_source_types(appn)) == {
        PubSubSource,
        EventLogObjectsSource,
        EventLogFileSource,
    }


def test_build_no_sources() -> None:
    appn = App.build(_cfg())
    assert _source_types(appn) == []


def test_build_rejects_disallowed_label() -> None:
    cfg = _cfg(sink={"loki": {"url": "http://x/loki/api/v1/push", "labels": {"user_id": "bad"}}})
    with pytest.raises(LabelGuardError):
        App.build(cfg)


@pytest.mark.parametrize("key", ["source", "event_type"])
def test_build_rejects_reserved_static_label(key: str) -> None:
    """Static sink.loki.labels overriding per-entry identity labels would collapse
    all stream separation — must fail fast at startup."""
    cfg = _cfg(sink={"loki": {"url": "http://x/loki/api/v1/push", "labels": {key: "x"}}})
    with pytest.raises(LabelGuardError, match=key):
        App.build(cfg)


def test_build_sets_explicit_http_timeouts() -> None:
    """Both shared clients get explicit timeouts (not httpx's 5s-everywhere default)."""
    appn = App.build(_cfg())
    for client in (appn._pipeline._sink._client, appn._tokens._client):  # type: ignore[attr-defined]
        t = client.timeout
        assert t.connect == 10.0
        assert t.read == 30.0
        assert t.write == 30.0
        assert t.pool == 30.0


# ---------------------------------------------------------------------------
# Startup auth probe: bad credentials fail fast in every configuration
# ---------------------------------------------------------------------------


class _BadCredsTokens:
    """TokenProvider stand-in whose mint always fails (bad credentials)."""

    async def token(self) -> object:
        raise RuntimeError("bad credentials")

    async def org_id(self) -> str:
        raise AssertionError("org_id must not be needed when salesforce.org_id is set")


async def test_run_fails_fast_on_bad_credentials_even_with_org_id_configured() -> None:
    """With org_id configured, run() must still mint a token before set_ready so
    bad credentials exit nonzero at startup instead of retrying forever."""
    cfg = _cfg(
        salesforce={
            "client_id": "cid",
            "username": "svc@example.com",
            "private_key": "DUMMY",
            "org_id": "00D000000000001",
        },
        service={"health_addr": "127.0.0.1:0"},
    )
    appn = App.build(cfg)
    appn._tokens = _BadCredsTokens()  # type: ignore[assignment]
    try:
        with pytest.raises(RuntimeError, match="bad credentials"):
            await asyncio.wait_for(appn.run(), timeout=5)
        assert not appn._health.ready  # never went ready
    finally:
        await appn._health.stop()


def test_build_rejects_overlapping_category() -> None:
    # Streaming LoginEventStream AND polling LoginEvent = the same data twice.
    cfg = _cfg(
        sources={
            "pubsub": {"enabled": True, "topics": ["/event/LoginEventStream"]},
            "eventlog_objects": {"enabled": True, "objects": [{"name": "LoginEvent"}]},
        }
    )
    with pytest.raises(OverlapError):
        App.build(cfg)


_DUAL_WILDCARD = {
    "pubsub": {"enabled": True, "topics": ["*"], "rediscovery_interval": 0},
    "eventlogfile": {"enabled": True, "event_types": ["*"]},
}


@pytest.mark.parametrize("exclude", [[], ["Login"]], ids=["unfiltered", "elf-exclusion"])
async def test_build_rejects_dual_wildcard(exclude: list[str], tmp_path: Path) -> None:
    cfg = _cfg(
        state={"file": {"path": tmp_path / "state.json"}},
        sources={
            "pubsub": {"enabled": True, "topics": ["*"]},
            "eventlogfile": {"enabled": True, "event_types": ["*"], "exclude": exclude},
            "allow_overlap": False,
        },
    )
    with pytest.raises(OverlapError) as exc:
        appn = App.build(cfg)
        await appn._shutdown()
    for remedy in (
        "sources.pubsub.topics",
        "sources.eventlogfile.event_types",
        "sources.allow_overlap: true",
    ):
        assert remedy in str(exc.value)


@pytest.mark.parametrize("command", [["--check"], ["doctor", "--json"]], ids=["check", "doctor"])
def test_dual_wildcard_diagnostics_report_each_org(
    command: list[str],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unexpected_network(*args: object, **kwargs: object) -> None:
        pytest.fail("wildcard diagnostics must not probe remote services")

    monkeypatch.setattr(TokenProvider, "token", unexpected_network)
    monkeypatch.setattr(httpx.AsyncClient, "send", unexpected_network)
    salesforce = {"client_id": "synthetic", "username": "svc@example.test", "private_key": "DUMMY"}
    path = tmp_path / "overlap.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "orgs": [
                    {
                        "name": "fixture-conflict-a",
                        "salesforce": salesforce,
                        "sources": _DUAL_WILDCARD,
                    },
                    {"name": "fixture-clear", "salesforce": salesforce},
                    {
                        "name": "fixture-conflict-b",
                        "salesforce": salesforce,
                        "sources": _DUAL_WILDCARD,
                    },
                ],
                "sink": {"loki": {"url": "http://loki.example.test/loki/api/v1/push"}},
                "state": {"file": {"path": str(tmp_path / "state.json")}},
            }
        )
    )

    assert main(["--config", str(path), *command]) == 2
    output = capsys.readouterr()
    if command[0] == "doctor":
        report = json.loads(output.out)
        rows = {row["name"]: row for row in report["checks"]}
        assert rows["config"]["status"] == "FAIL"
        detail = rows["config"]["detail"]
    else:
        detail = output.err
        assert "config check FAILED" in detail
    assert "orgs 'fixture-conflict-a', 'fixture-conflict-b':" in detail
    assert "No dual-wildcard conflict in 'fixture-clear'" in detail
    assert "sources.allow_overlap: true" in detail


@pytest.mark.parametrize(
    ("topics", "event_types", "expected_topics", "expected_types"),
    [
        (["*"], ["Login"], ["/event/ReportEventStream"], ["Login"]),
        (["/event/LoginEventStream"], ["*"], ["/event/LoginEventStream"], ["Report"]),
    ],
    ids=["pubsub-only-wildcard", "elf-only-wildcard"],
)
async def test_single_wildcard_filters_explicitly_owned_categories(
    topics: list[str],
    event_types: list[str],
    expected_topics: list[str],
    expected_types: list[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    async def discover_topics(_client: MetadataClient) -> list[str]:
        return ["/event/LoginEventStream", "/event/ReportEventStream"]

    async def discover_types(_client: EventLogFileClient, _interval: str) -> list[str]:
        return ["Login", "Report"]

    monkeypatch.setattr(MetadataClient, "list_event_stream_topics", discover_topics)
    monkeypatch.setattr(EventLogFileClient, "list_event_types", discover_types)
    cfg = _cfg(
        state={"file": {"path": tmp_path / "state.json"}},
        sources={
            "pubsub": {"enabled": True, "topics": topics},
            "eventlogfile": {"enabled": True, "event_types": event_types},
        },
    )
    appn = App.build(cfg)
    try:
        pubsub, elf = appn._pipeline._sources
        assert isinstance(pubsub, PubSubSource) and isinstance(elf, EventLogFileSource)
        assert await pubsub._resolve_topics() == expected_topics
        assert [item.name for item in await elf._resolve_event_types()] == expected_types
    finally:
        await appn._shutdown()


async def test_allowed_dual_wildcard_produces_entries_from_both_channels(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    topic = "/event/LoginEventStream"
    now = datetime.now(UTC)

    async def discover_topics(_client: MetadataClient) -> list[str]:
        return [topic]

    async def subscribe(
        _client: PubSubClient, name: str, **kwargs: object
    ) -> AsyncIterator[DecodedEvent]:
        yield DecodedEvent(
            name, b"synthetic", "synthetic", {"EventDate": int(now.timestamp() * 1000)}
        )

    async def discover_types(_client: EventLogFileClient, _interval: str) -> list[str]:
        return ["Login"]

    async def list_files(
        _client: EventLogFileClient,
        event_type: str,
        interval: str,
        _since: str,
        _size: int,
    ) -> list[EventLogFileMeta]:
        date = now.strftime("%Y-%m-%dT%H:%M:%S.000+0000")
        return [EventLogFileMeta("fixture-file", event_type, interval, date, date, 0, 100)]

    async def download(
        _client: EventLogFileClient,
        _meta: EventLogFileMeta,
        *,
        trace_context: Context | None = None,
    ) -> AsyncIterator[dict[str, str]]:
        yield {"TIMESTAMP": now.strftime("%Y%m%d%H%M%S.000"), "EVENT_TYPE": "Login"}

    monkeypatch.setattr(MetadataClient, "list_event_stream_topics", discover_topics)
    monkeypatch.setattr(PubSubClient, "subscribe", subscribe)
    monkeypatch.setattr(EventLogFileClient, "list_event_types", discover_types)
    monkeypatch.setattr(EventLogFileClient, "list_files", list_files)
    monkeypatch.setattr(EventLogFileClient, "download", download)

    appn = App.build(
        _cfg(
            state={"file": {"path": tmp_path / "state.json"}},
            sources={
                **_DUAL_WILDCARD,
                "eventlogfile": {**_DUAL_WILDCARD["eventlogfile"], "settle_window": 0},
                "allow_overlap": True,
            },
        )
    )
    try:
        pubsub, elf = appn._pipeline._sources
        assert isinstance(pubsub, PubSubSource) and isinstance(elf, EventLogFileSource)
        # Neither discovery filter has explicit categories to use in this shape.
        assert pubsub._owned_categories == elf._exclude_categories == frozenset()
        entries = []
        for source in (pubsub, elf):
            async with aclosing(source.events(appn._pipeline._state, asyncio.Event())) as events:
                entries.append(await asyncio.wait_for(anext(events), timeout=3))
        assert [entry.labels["source"] for entry in entries] == ["pubsub", "eventlogfile"]
        assert [entry.labels["event_type"] for entry in entries] == ["LoginEventStream", "Login"]
    finally:
        await appn._shutdown()


@pytest.mark.parametrize(
    ("topic", "object_name"),
    [
        ("/data/AccountChangeEvent", "Account"),
        ("/data/MyThing__ChangeEvent", "MyThing__c"),
        ("/data/pkg__MyThing__ChangeEvent", "pkg__mything__c"),
    ],
)
def test_build_rejects_cdc_with_soql_polling_of_same_object(topic: str, object_name: str) -> None:
    cfg = _cfg(
        sources={
            "pubsub": {"enabled": True, "topics": [topic]},
            "eventlog_objects": {
                "enabled": True,
                "objects": [{"name": object_name, "timestamp_field": "LastModifiedDate"}],
            },
        }
    )
    with pytest.raises(OverlapError) as exc:
        App.build(cfg)
    assert f"pubsub={topic}" in str(exc.value)
    assert f"eventlog_objects={object_name}" in str(exc.value)


@pytest.mark.parametrize(
    ("topic", "object_name"),
    [
        ("/data/AccountChangeEvent", "AccountHistory"),
        ("/data/MyThing__ChangeEvent", "MyThing__History"),
        ("/data/OpportunityChangeEvent", "OpportunityFieldHistory"),
        ("/data/AccountChangeEvent", "Account__c"),
        ("/data/MyChannel__chn", "Account"),
        ("/data/ChangeEvents", "Account"),
    ],
)
def test_build_allows_cdc_with_distinct_or_unknown_object(topic: str, object_name: str) -> None:
    cfg = _cfg(
        sources={
            "pubsub": {"enabled": True, "topics": [topic]},
            "eventlog_objects": {
                "enabled": True,
                "objects": [{"name": object_name, "timestamp_field": "CreatedDate"}],
            },
        }
    )
    assert set(_source_types(App.build(cfg))) == {PubSubSource, EventLogObjectsSource}


def test_build_ignores_cdc_topic_excluded_by_pubsub_filter() -> None:
    topic = "/data/AccountChangeEvent"
    cfg = _cfg(
        sources={
            "pubsub": {"enabled": True, "topics": [topic], "exclude": ["/data/*"]},
            "eventlog_objects": {
                "enabled": True,
                "objects": [{"name": "Account", "timestamp_field": "LastModifiedDate"}],
            },
        }
    )
    assert set(_source_types(App.build(cfg))) == {PubSubSource, EventLogObjectsSource}


@pytest.mark.parametrize(
    ("topic", "object_name", "timestamp_field"),
    [
        ("/event/LoginEventStream", "LoginEvent", "EventDate"),
        ("/data/AccountChangeEvent", "Account", "LastModifiedDate"),
    ],
)
def test_build_allows_overlap_when_opted_in(
    topic: str, object_name: str, timestamp_field: str
) -> None:
    cfg = _cfg(
        sources={
            "allow_overlap": True,
            "pubsub": {"enabled": True, "topics": [topic]},
            "eventlog_objects": {
                "enabled": True,
                "objects": [{"name": object_name, "timestamp_field": timestamp_field}],
            },
        }
    )
    appn = App.build(cfg)
    assert {PubSubSource, EventLogObjectsSource} == set(_source_types(appn))


# ---------------------------------------------------------------------------
# Queue bounds wiring (issue #16)
# ---------------------------------------------------------------------------


def test_pipeline_queue_maxsize_wired_from_batch_config() -> None:
    cfg = _cfg(sink={"loki": {"url": "http://x/loki/api/v1/push", "batch": {"queue_maxsize": 250}}})
    appn = App.build(cfg)
    assert appn._pipeline._queue_maxsize == 250


# ---------------------------------------------------------------------------
# Readiness degradation wiring (issue #17)
# ---------------------------------------------------------------------------


async def test_readyz_degrades_after_prolonged_sink_failure_and_recovers() -> None:
    cfg = _cfg(service={"health_addr": "127.0.0.1:0", "unready_after_sink_failing": "10m"})
    appn = App.build(cfg)
    health = appn._health
    await health.start("127.0.0.1:0")
    try:
        health.set_ready()
        # failing-since is per-lane now (issue #53); drive it via one lane's field.
        # sink_failing_since aggregates as the earliest failing lane.
        lane = appn._pipeline._new_lane()
        async with httpx.AsyncClient() as client:
            base = f"http://127.0.0.1:{health.port}"
            r = await client.get(f"{base}/readyz")
            assert r.status_code == 200

            # Sink failing continuously for an hour (> 10m threshold).
            lane.failing_since = time.monotonic() - 3600
            r = await client.get(f"{base}/readyz")
            assert r.status_code == 503
            assert r.text.startswith("degraded: loki pushes failing for")
            # Liveness must NOT degrade for sink failures.
            r = await client.get(f"{base}/healthz")
            assert r.status_code == 200

            # Failing for less than the threshold: still ready.
            lane.failing_since = time.monotonic() - 60
            r = await client.get(f"{base}/readyz")
            assert r.status_code == 200

            # Next successful push clears the mark -> ready again.
            lane.failing_since = None
            r = await client.get(f"{base}/readyz")
            assert r.status_code == 200
    finally:
        await health.stop()


async def test_readyz_degradation_disabled_when_threshold_zero() -> None:
    cfg = _cfg(service={"health_addr": "127.0.0.1:0", "unready_after_sink_failing": 0})
    appn = App.build(cfg)
    health = appn._health
    await health.start("127.0.0.1:0")
    try:
        health.set_ready()
        appn._pipeline._new_lane().failing_since = time.monotonic() - 10**6
        async with httpx.AsyncClient() as client:
            r = await client.get(f"http://127.0.0.1:{health.port}/readyz")
        assert r.status_code == 200
    finally:
        await health.stop()


# ---------------------------------------------------------------------------
# owned_categories wiring into PubSubSource (mirror of the ELF exclusion)
# ---------------------------------------------------------------------------


class _RecordingPubSubSource:
    """Stands in for PubSubSource to capture App.build's constructor kwargs."""

    captured: ClassVar[dict[str, Any]] = {}

    def __init__(self, cfg: Any, client: Any, **kwargs: Any) -> None:
        type(self).captured = dict(kwargs)

    def resolve_topics(self) -> list[str]:
        return []


def test_build_passes_owned_categories_to_pubsub(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pub/Sub must be told which categories eventlog_objects + explicit ELF
    event types own, so its wildcard discovery can auto-exclude them."""
    monkeypatch.setattr(app_module, "PubSubSource", _RecordingPubSubSource)
    cfg = _cfg(
        sources={
            "pubsub": {"enabled": True, "topics": ["/event/ApiEventStream"]},
            "eventlog_objects": {"enabled": True, "objects": [{"name": "LoginEvent"}]},
            "eventlogfile": {"enabled": True, "event_types": ["Report"]},
        }
    )
    App.build(cfg)
    assert _RecordingPubSubSource.captured["owned_categories"] == frozenset({"login", "report"})


def test_build_passes_empty_owned_categories_when_overlap_allowed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(app_module, "PubSubSource", _RecordingPubSubSource)
    cfg = _cfg(
        sources={
            "allow_overlap": True,
            "pubsub": {"enabled": True, "topics": ["/event/LoginEventStream"]},
            "eventlog_objects": {"enabled": True, "objects": [{"name": "LoginEvent"}]},
        }
    )
    App.build(cfg)
    assert _RecordingPubSubSource.captured["owned_categories"] == frozenset()


# ---------------------------------------------------------------------------
# _drain_with_grace: bounds how long shutdown waits after `stop` fires
# ---------------------------------------------------------------------------


async def test_drain_with_grace_returns_once_coro_finishes_on_its_own() -> None:
    """A coroutine that finishes before stop is ever set returns immediately."""

    async def quick() -> None:
        return None

    stop = asyncio.Event()
    await asyncio.wait_for(_drain_with_grace(quick(), stop, grace=10.0), timeout=1.0)


async def test_drain_with_grace_lets_a_stop_aware_coro_finish_within_grace() -> None:
    """A coroutine that notices stop and exits quickly returns well before grace expires."""
    stop = asyncio.Event()
    # Signals that the drained coroutine has actually started (and is pending on
    # stop.wait()) before we set stop — guarantees this test exercises the
    # "task not yet done, wait for it within grace" branch of _drain_with_grace,
    # not the "already finished" branch covered by the sibling test above.
    started = asyncio.Event()

    async def stop_aware() -> None:
        started.set()
        await stop.wait()

    async def trigger_stop() -> None:
        await started.wait()
        stop.set()

    trigger_task = asyncio.create_task(trigger_stop())
    try:
        await asyncio.wait_for(_drain_with_grace(stop_aware(), stop, grace=10.0), timeout=1.0)
    finally:
        await trigger_task


async def test_drain_with_grace_force_cancels_after_grace_expires() -> None:
    """A coroutine that ignores stop is force-cancelled once grace elapses."""

    async def ignores_stop() -> None:
        await asyncio.sleep(1000)

    stop = asyncio.Event()
    stop.set()  # already "shutting down"

    # grace=0.1s: must return promptly (force-cancelled), not hang for 1000s.
    await asyncio.wait_for(_drain_with_grace(ignores_stop(), stop, grace=0.1), timeout=1.0)


async def test_drain_with_grace_propagates_exception_from_finished_task() -> None:
    """A real exception raised before stop fires propagates, not swallowed."""

    async def fails() -> None:
        raise ValueError("boom")

    stop = asyncio.Event()
    with pytest.raises(ValueError, match="boom"):
        await asyncio.wait_for(_drain_with_grace(fails(), stop, grace=10.0), timeout=1.0)


# ---------------------------------------------------------------------------
# Coordinator wiring + repeated leadership cycles (issue #29, file-lease HA)
# ---------------------------------------------------------------------------


from sf2loki.coordinate.base import NoopCoordinator  # noqa: E402
from sf2loki.coordinate.file_lease import FileLeaseCoordinator  # noqa: E402


def test_build_defaults_to_noop_coordinator_unfenced() -> None:
    """Default config: standalone NoopCoordinator, and the state store is NOT
    fenced (a single instance must never fence its own commits)."""
    appn = App.build(_cfg())
    assert isinstance(appn._coordinator, NoopCoordinator)
    assert appn._pipeline._state._fence is None  # type: ignore[attr-defined]


def test_build_file_lease_coordinator_wires_fence(tmp_path: Any) -> None:
    cfg = _cfg(
        coordinate={"type": "file_lease", "file_lease": {"path": str(tmp_path / "leader.lease")}},
    )
    appn = App.build(cfg)
    assert isinstance(appn._coordinator, FileLeaseCoordinator)
    # The state store's pre-commit fence is the coordinator's check_fence.
    assert appn._pipeline._state._fence == appn._coordinator.check_fence  # type: ignore[attr-defined]


def test_build_file_lease_holder_defaults_to_hostname_pid(tmp_path: Any) -> None:
    cfg = _cfg(
        coordinate={"type": "file_lease", "file_lease": {"path": str(tmp_path / "leader.lease")}},
    )
    appn = App.build(cfg)
    assert isinstance(appn._coordinator, FileLeaseCoordinator)
    assert "-" in appn._coordinator.holder  # hostname-pid


@pytest.mark.skipif(
    importlib.util.find_spec("kubernetes_asyncio") is not None, reason="k8s extra installed"
)
def test_build_k8s_lease_without_extra_raises_actionable_error() -> None:
    from sf2loki.config import ConfigError

    cfg = _cfg(coordinate={"type": "k8s_lease", "k8s_lease": {"name": "l", "namespace": "ns"}})
    with pytest.raises(ConfigError, match=r"uv sync --extra k8s"):
        App.build(cfg)


class _FakeTokens:
    async def token(self) -> object:
        return object()

    async def org_id(self) -> str:
        return "00Dxxx"


class _OneEventSource:
    name = "test"

    async def events(self, state: CheckpointStore, stop: asyncio.Event) -> AsyncIterator[LogEntry]:
        await state.load("cursor")
        yield LogEntry(
            timestamp=datetime.now(UTC),
            labels={"source": "test", "event_type": "test"},
            line="{}",
            structured_metadata={},
            checkpoint=CheckpointToken(key="cursor", value="next"),
        )


def _build_file_lease_app(tmp_path: Path) -> App:
    cfg = _cfg(
        service={"health_addr": "127.0.0.1:0"},
        state={"store": "file", "file": {"path": tmp_path / "state.json"}},
        coordinate={
            "type": "file_lease",
            "file_lease": {"path": tmp_path / "leader.lease", "holder_id": "standby"},
        },
    )
    appn = App.build(cfg)
    appn._tokens = _FakeTokens()  # type: ignore[assignment]
    appn._pipeline._sources = [_OneEventSource()]
    assert isinstance(appn._coordinator, FileLeaseCoordinator)

    # Skip the verify delay but park subsequent waits until the finite run stops.
    first_wait = True

    async def sleep(_seconds: float) -> None:
        nonlocal first_wait
        if first_wait:
            first_wait = False
        else:
            await asyncio.Event().wait()

    appn._coordinator._sleep = sleep
    appn._coordinator._utcnow = lambda: datetime(2026, 1, 1, tzinfo=UTC)
    return appn


@pytest.mark.parametrize(
    ("prior_lease", "checkpoint_epoch", "expected_epoch"),
    [(None, 7, 8), (b"not JSON", 7, 8), (b"\xff", 7, 8), (9, 3, 10)],
    ids=["missing-lease", "corrupt-json", "bad-encoding", "lease-ahead"],
)
async def test_file_lease_promotion_commits_past_both_epochs(
    tmp_path: Path, prior_lease: int | bytes | None, checkpoint_epoch: int, expected_epoch: int
) -> None:
    appn = _build_file_lease_app(tmp_path)
    path = tmp_path / "state.json"
    lease_path = tmp_path / "leader.lease"
    if isinstance(prior_lease, int):
        lease_path.write_text(
            json.dumps(
                {"holder": "old", "expires_at": "2025-12-31T00:00:00Z", "epoch": prior_lease}
            )
        )
    elif prior_lease is not None:
        lease_path.write_bytes(prior_lease)

    # The standby has an older cached document. A different process advances
    # the epoch on disk after the standby has already built and read state.
    writer = FileCheckpointStore(path, exclusive_lock=False)
    writer.set_epoch(lambda: 1)
    await writer.commit("cursor", "old cached cursor")
    assert await appn._pipeline._state.load("cursor") == "old cached cursor"
    writer.set_epoch(lambda: checkpoint_epoch)
    await writer.commit("cursor", "previous")

    def push_batch(_request: httpx.Request) -> httpx.Response:
        # No checkpoint or durable epoch advances until Loki accepts this batch.
        assert json.loads(path.read_text()) == {
            "cursor": "previous",
            "__fence_epoch__": str(checkpoint_epoch),
        }
        return httpx.Response(204)

    with respx.mock() as router, capture_logs() as logs:
        push = router.post("http://loki:3100/loki/api/v1/push").mock(side_effect=push_batch)
        await asyncio.wait_for(appn.run(), timeout=5)
        assert push.called

    assert json.loads(path.read_text()) == {
        "cursor": "next",
        "__fence_epoch__": str(expected_epoch),
    }
    assert json.loads(lease_path.read_text())["epoch"] == expected_epoch
    if not isinstance(prior_lease, int):
        assert any(
            event["log_level"] == "warning"
            and event.get("checkpoint_epoch") == checkpoint_epoch
            and event.get("lease_epoch") == 0
            for event in logs
        )


@pytest.mark.parametrize(
    ("state_contents", "error"),
    [
        (None, IsADirectoryError),
        ('{"cursor":"previous","__fence_epoch__":"bad"}', StateFileCorruptError),
    ],
    ids=["state-read-error", "invalid-epoch"],
)
async def test_file_lease_bad_floor_fails_before_claim_or_push(
    tmp_path: Path, state_contents: str | None, error: type[Exception]
) -> None:
    path = tmp_path / "state.json"
    if state_contents is None:
        path.mkdir()
    else:
        path.write_text(state_contents)
    appn = _build_file_lease_app(tmp_path)

    with respx.mock(assert_all_called=False) as router, capture_logs() as logs:
        push = router.post("http://loki:3100/loki/api/v1/push").respond(204)
        with pytest.raises(error):
            await asyncio.wait_for(appn.run(), timeout=5)
        assert not push.called

    assert not (tmp_path / "leader.lease").exists()
    assert any(
        event["log_level"] == "error" and event.get("error_type") == error.__name__
        for event in logs
    )


class _CountingPipeline:
    """Records how many times run() is invoked (one per leadership acquisition)."""

    def __init__(self) -> None:
        self.runs = 0

    def set_static_labels(self, labels: Any) -> None:
        pass

    def reset_state(self) -> None:
        # Invoked by on_lose to invalidate the checkpoint cache on demotion; the
        # counting double just needs the method to exist.
        pass

    async def run(self, stop: asyncio.Event) -> None:
        self.runs += 1
        await stop.wait()  # hold leadership until this acquisition's stop fires


class _CyclingCoordinator:
    """Drives on_acquire/on_lose for a fixed number of cycles, then stops."""

    def __init__(self, cycles: int) -> None:
        self._cycles = cycles

    async def run(self, *, on_acquire: Any, on_lose: Any, stop: asyncio.Event) -> None:
        for _ in range(self._cycles):
            await on_acquire()
            await asyncio.sleep(0)  # let the pipeline task start
            await on_lose()
        stop.set()


async def test_repeated_acquire_lose_cycles_run_the_pipeline_each_time() -> None:
    """The restructured lifecycle must start a fresh pipeline run per acquisition
    so a replica that loses and re-acquires leadership resumes streaming."""
    cfg = _cfg(
        salesforce={
            "client_id": "cid",
            "username": "svc@example.com",
            "private_key": "DUMMY",
            "org_id": "00D000000000001",
        },
        service={"health_addr": "127.0.0.1:0"},
    )
    appn = App.build(cfg)
    pipeline = _CountingPipeline()
    appn._pipeline = pipeline  # type: ignore[assignment]
    appn._tokens = _FakeTokens()  # type: ignore[assignment]
    appn._coordinator = _CyclingCoordinator(3)  # type: ignore[assignment]

    await asyncio.wait_for(appn.run(), timeout=5)

    assert pipeline.runs == 3
    # Leadership gauge is back to 0 after shutdown.
    assert appn._metrics.registry.get_sample_value("sf2loki_leader") == 0.0


async def test_pipeline_crash_propagates_and_exits_nonzero() -> None:
    """A pipeline crash (non-fence) surfaces out of run() so the process exits
    nonzero and is restarted, even though the pipeline runs as a task."""

    class _CrashingPipeline(_CountingPipeline):
        async def run(self, stop: asyncio.Event) -> None:
            self.runs += 1
            raise RuntimeError("checkpoint write failed")

    cfg = _cfg(
        salesforce={
            "client_id": "cid",
            "username": "svc@example.com",
            "private_key": "DUMMY",
            "org_id": "00D000000000001",
        },
        service={"health_addr": "127.0.0.1:0"},
    )
    appn = App.build(cfg)
    appn._pipeline = _CrashingPipeline()  # type: ignore[assignment]
    appn._tokens = _FakeTokens()  # type: ignore[assignment]
    appn._coordinator = NoopCoordinator()

    with pytest.raises(RuntimeError, match="checkpoint write failed"):
        await asyncio.wait_for(appn.run(), timeout=5)


class _LeaseRenewals:
    def __init__(self, renew_interval: timedelta) -> None:
        self.ticks: asyncio.Queue[asyncio.Event] = asyncio.Queue()
        self._renew = renew_interval.total_seconds()

    async def sleep(self, delay: float) -> None:
        if delay == self._renew:
            tick = asyncio.Event()
            self.ticks.put_nowait(tick)
            await tick.wait()
        # Acquisition's verification delay passes without advancing the clock.


class _FencedSource:
    def __init__(self, name: str, *, entries: int = 1) -> None:
        self.name = name
        self._entries = entries

    async def events(self, state: CheckpointStore, stop: asyncio.Event) -> AsyncIterator[LogEntry]:
        saved = await state.load("test-cursor")
        if self.name == "pubsub" and saved is not None:
            return
        value = saved or self.name
        for _ in range(self._entries):
            yield LogEntry(
                timestamp=datetime(2026, 1, 1, tzinfo=UTC),
                labels={},
                line=value,
                structured_metadata={},
                checkpoint=CheckpointToken(
                    key="test-cursor" if self.name == "apexlog" else "sibling-cursor",
                    value="resumed" if saved is not None else value,
                ),
            )
        if saved is None:
            await stop.wait()


class _GatedLoki:
    def __init__(self) -> None:
        self.pending: asyncio.Queue[str] = asyncio.Queue()
        self.deliver = {value: asyncio.Event() for value in ("apexlog", "pubsub", "foreign")}
        self.sibling_cancelled = asyncio.Event()

    async def push(self, batch: Batch) -> None:
        value = batch.entries[0].line
        self.pending.put_nowait(value)
        try:
            await self.deliver[value].wait()
        except asyncio.CancelledError:
            if value == "pubsub":
                self.sibling_cancelled.set()
            raise

    async def aclose(self) -> None:
        pass


class _BlockedLimitsFetcher:
    def __init__(self) -> None:
        self.polls: asyncio.Queue[asyncio.Event] = asyncio.Queue()

    async def fetch(self) -> dict[str, dict[str, int]]:
        stopped = asyncio.Event()
        self.polls.put_nowait(stopped)
        try:
            await asyncio.Future()
        finally:
            stopped.set()
        raise AssertionError("blocked limits request unexpectedly completed")


@pytest.mark.parametrize("renew_before_commit", [False, True], ids=["epoch", "boolean"])
async def test_file_lease_fence_demotes_in_place_and_reacquires(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    wait_until: Callable[..., Awaitable[None]],
    renew_before_commit: bool,
) -> None:
    """Exercise an epoch fence before on_lose and a boolean fence during on_lose."""
    state_path = tmp_path / "checkpoints.json"
    queue_size = 100
    cfg = _cfg(
        coordinate={
            "type": "file_lease",
            "file_lease": {"path": tmp_path / "lease.json", "holder_id": "primary"},
        },
        state={"store": "file", "file": {"path": state_path}},
        service={"health_addr": "127.0.0.1:0"},
        sink={
            "loki": {
                "url": "http://loki.invalid/loki/api/v1/push",
                "batch": {"max_entries": 1, "queue_maxsize": queue_size},
            }
        },
    )
    clock = datetime(2026, 1, 1, tzinfo=UTC)

    def utcnow() -> datetime:
        return clock

    lease_cfg = cfg.coordinate.file_lease
    primary = _LeaseRenewals(lease_cfg.renew_interval)
    monkeypatch.setattr(
        app_module,
        "FileLeaseCoordinator",
        partial(FileLeaseCoordinator, utcnow=utcnow, sleep=primary.sleep),
    )
    appn = App.build(cfg)
    coordinator = appn._coordinator
    assert isinstance(coordinator, FileLeaseCoordinator)
    appn._tokens = _FakeTokens()  # type: ignore[assignment]
    # Fill the sibling lane behind a blocked push. Aborting must not wait for
    # a cancelled producer to enqueue a sentinel in that full queue.
    appn._pipeline._sources = [
        _FencedSource("apexlog"),
        _FencedSource("pubsub", entries=queue_size + 1),
    ]
    loki = _GatedLoki()
    appn._pipeline._sink = loki
    limits = _BlockedLimitsFetcher()
    appn._limits_pollers = [LimitsPoller(limits, appn._metrics, timedelta(minutes=1))]
    signal_handlers: dict[signal.Signals, Callable[[], None]] = {}
    monkeypatch.setattr(
        asyncio.get_running_loop(), "add_signal_handler", signal_handlers.__setitem__
    )

    foreign_renewals = _LeaseRenewals(lease_cfg.renew_interval)
    foreign = FileLeaseCoordinator(
        lease_cfg, holder="foreign", utcnow=utcnow, sleep=foreign_renewals.sleep
    )
    foreign_store = FileCheckpointStore(state_path, exclusive_lock=False)
    foreign_store.set_fence(foreign.check_fence)
    foreign_store.set_epoch(lambda: foreign.epoch)
    foreign_stop = asyncio.Event()
    foreign_committed = asyncio.Event()

    async def foreign_acquired() -> None:
        await foreign_store.commit("test-cursor", "foreign")
        foreign_committed.set()

    async def foreign_lost() -> None:
        pass

    async def check_health(ready: tuple[int, str], leader: float) -> None:
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{appn._health.port}", trust_env=False
        ) as http:
            live = await http.get("/healthz")
            response = await http.get("/readyz")
        assert live.status_code == 200
        assert (response.status_code, response.text) == ready
        assert appn._metrics.registry.get_sample_value("sf2loki_leader") == leader

    app_task = asyncio.create_task(appn.run())
    foreign_task: asyncio.Task[None] | None = None
    try:
        async with asyncio.timeout(5):
            renew = await primary.ticks.get()
            first_poll_stopped = await limits.polls.get()
            assert {await loki.pending.get(), await loki.pending.get()} == {"apexlog", "pubsub"}
            await check_health((200, "ready"), 1.0)
            await wait_until(
                lambda: appn._metrics.registry.get_sample_value("sf2loki_queue_depth") == queue_size
            )
            first_epoch = coordinator.epoch

            # The old leader is paused before renewing, so a real contender can
            # take over on expiry and persist its newer epoch in the checkpoint file.
            clock += lease_cfg.ttl
            foreign_task = asyncio.create_task(
                foreign.run(on_acquire=foreign_acquired, on_lose=foreign_lost, stop=foreign_stop)
            )
            await foreign_committed.wait()
            assert foreign.epoch == first_epoch + 1
            assert coordinator.is_leader
            if renew_before_commit:
                renew.set()
                # Seeing the foreign holder makes the coordinator enter on_lose,
                # which drops the gauge and requests a pipeline drain in the same turn.
                await wait_until(lambda: not coordinator.is_leader)
            loki.deliver["apexlog"].set()
            await first_poll_stopped.wait()

            assert not app_task.done(), "checkpoint fencing must not shut down App.run()"
            assert coordinator.is_leader is (not renew_before_commit), (
                "the epoch fence must demote App without triggering coordinator loss"
            )
            await check_health((503, "standby"), 0.0)
            assert await appn._pipeline._state.load("test-cursor") == "foreign"
            assert loki.sibling_cancelled.is_set(), (
                "no push from the fenced acquisition may survive"
            )

            # The standby must wait for the foreign lease to expire, then take a
            # new lease before starting either ingestion or limits polling again.
            renew.set()
            standby_tick = await primary.ticks.get()
            assert not coordinator.is_leader
            assert loki.pending.empty() and limits.polls.empty()
            foreign_stop.set()
            await foreign_task
            clock += lease_cfg.ttl
            standby_tick.set()
            assert await loki.pending.get() == "foreign"  # resumed from the newer checkpoint
            last_poll_stopped = await limits.polls.get()
            assert coordinator.epoch == first_epoch + 2
            await check_health((200, "ready"), 1.0)

            # This time both sources exhaust naturally. A fence from an earlier
            # acquisition must not stop this clean completion from exiting.
            loki.deliver["foreign"].set()
            await asyncio.shield(app_task)
            assert last_poll_stopped.is_set()
            assert await appn._pipeline._state.load("test-cursor") == "resumed"
    finally:
        # Release stalled network calls even when testing the unfixed tree.
        for delivery in loki.deliver.values():
            delivery.set()
        foreign_stop.set()
        if signal.SIGTERM in signal_handlers:
            signal_handlers[signal.SIGTERM]()
        else:
            app_task.cancel()
        async with asyncio.timeout(5):
            await asyncio.gather(app_task, return_exceptions=True)
            if foreign_task is not None:
                await asyncio.gather(foreign_task, return_exceptions=True)
        foreign_store.close()
