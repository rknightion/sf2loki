"""Exercise the App-owned status route over the existing loopback listener."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import respx

from sf2loki import app as app_module
from sf2loki.app import App
from sf2loki.config import Config
from sf2loki.coordinate.base import StateFenceError
from sf2loki.model import CheckpointToken, LogEntry
from sf2loki.state.base import CheckpointStore


async def _get(port: int, path: str) -> tuple[int, bytes, bytes]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(f"GET {path} HTTP/1.0\r\n\r\n".encode())
        await writer.drain()
        headers, _, body = (await reader.read()).partition(b"\r\n\r\n")
        return int(headers.split(maxsplit=2)[1]), headers, body
    finally:
        writer.close()
        await writer.wait_closed()


@pytest.mark.asyncio
@pytest.mark.parametrize("disabled", [False, True], ids=["default", "disabled"])
@respx.mock
async def test_app_status_follows_leadership_and_hides_configuration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, disabled: bool
) -> None:
    service: dict[str, str | bool] = {"health_addr": "127.0.0.1:0"}
    if disabled:
        service["status_endpoint"] = False
    source_settings = {
        name: {"enabled": False}
        for name in ("pubsub", "eventlog_objects", "eventlogfile", "apexlog")
    }
    orgs = [
        {
            "name": name,
            "salesforce": {
                "login_url": f"https://{name}.invalid",
                "auth_mode": "client_credentials",
                "client_id": f"fixture-client-{name}",
                "client_secret": "fixture-salesforce-secret",
                "private_key": "fixture-unused-key",
                "org_id": f"fixture-id-{name}",
            },
            "sources": source_settings,
        }
        for name in ("fixture-first", "fixture-second")
    ]
    cfg = Config.model_validate(
        {
            "orgs": orgs,
            "service": service,
            "sink": {
                "loki": {"url": "http://loki.invalid/push", "auth_token": "fixture-loki-token"}
            },
            "state": {"file": {"path": tmp_path / "state.json"}},
        }
    )
    respx.post("https://fixture-first.invalid/services/oauth2/token").respond(
        json={
            "access_token": "fixture-minted-token",
            "instance_url": "https://fixture-first.invalid",
        }
    )
    respx.post("https://fixture-second.invalid/services/oauth2/token").respond(
        401, json={"error": "invalid_client", "error_description": "fixture-auth-rejected"}
    )
    monkeypatch.setattr(asyncio.get_running_loop(), "add_signal_handler", lambda *_args: None)
    app = App.build(cfg)

    async def check(leader: bool) -> None:
        port = app._health.port
        assert (await _get(port, "/healthz"))[0] == 200
        ready, _, _ = await _get(port, "/readyz")
        assert ready == 503  # second org is degraded when leading, standby otherwise
        status, headers, body = await _get(port, "/statusz")
        if disabled:
            assert status == 404
            return
        assert status == 200
        assert b"content-type: application/json" in headers.lower()
        payload = json.loads(body)
        assert payload["leader"] is leader
        assert payload["ready"] is False
        assert payload["orgs"] == [True, False]
        for marker in (
            b"fixture-",
            b"loki.invalid",
            b"token",
            b"secret",
            b"private_key",
            b"password",
        ):
            assert marker not in body

    class ProbeCoordinator:
        async def run(
            self,
            *,
            on_acquire: Callable[[], Awaitable[None]],
            on_lose: Callable[[], Awaitable[None]],
            stop: asyncio.Event,
        ) -> None:
            await on_acquire()
            try:
                await check(leader=True)
            finally:
                await on_lose()
            try:
                await check(leader=False)
            finally:
                stop.set()

    app._coordinator = ProbeCoordinator()
    await asyncio.wait_for(app.run(), timeout=5.0)


def _runtime_app(
    path: Path, monkeypatch: pytest.MonkeyPatch, *, max_entries: int, budget: int = 0
) -> App:
    monkeypatch.setattr(asyncio.get_running_loop(), "add_signal_handler", lambda *_args: None)
    respx.post("https://salesforce.invalid/services/oauth2/token").respond(
        json={"access_token": "fixture-minted-token", "instance_url": "https://salesforce.invalid"}
    )
    return App.build(
        Config.model_validate(
            {
                "salesforce": {
                    "login_url": "https://salesforce.invalid",
                    "auth_mode": "client_credentials",
                    "client_id": "fixture-client",
                    "client_secret": "fixture-salesforce-secret",
                    "org_id": "fixture-org-id",
                },
                "sources": {
                    name: {"enabled": False}
                    for name in ("pubsub", "eventlog_objects", "eventlogfile", "apexlog")
                },
                "service": {"health_addr": "127.0.0.1:0", "unready_after_sink_failing": "10s"},
                "sink": {
                    "loki": {
                        "url": "http://loki.invalid/push",
                        "batch": {"max_entries": max_entries},
                        "egress": {"daily_byte_budget": budget},
                    }
                },
                "state": {"file": {"path": path}},
            }
        )
    )


async def _while_leading(app: App, check: Callable[[int], Awaitable[None]]) -> None:
    class ProbeCoordinator:
        async def run(
            self,
            *,
            on_acquire: Callable[[], Awaitable[None]],
            on_lose: Callable[[], Awaitable[None]],
            stop: asyncio.Event,
        ) -> None:
            await on_acquire()
            try:
                await check(app._health.port)
            finally:
                stop.set()

    app._coordinator = ProbeCoordinator()
    await asyncio.wait_for(app.run(), timeout=5.0)


def _entry(key: str, *, line: str = "fixture-line") -> LogEntry:
    return LogEntry(
        timestamp=datetime.now(UTC),
        labels={"source": "fixture-source", "event_type": "fixture-event"},
        line=line,
        structured_metadata={"id": "fixture-metadata"},
        checkpoint=CheckpointToken(key=key, value="fixture-cursor"),
    )


@respx.mock
async def test_status_reports_queued_bytes_and_continuous_sink_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first_push = asyncio.Event()
    second_queued = asyncio.Event()
    now = 100.0
    monkeypatch.setattr(app_module, "time", SimpleNamespace(monotonic=lambda: now))
    queued_line = "fixture-queued-line-£"

    def unavailable(_request: httpx.Request) -> httpx.Response:
        first_push.set()
        return httpx.Response(401, text="fixture-sink-failure")

    respx.post("http://loki.invalid/push").mock(side_effect=unavailable)
    app = _runtime_app(tmp_path / "state.json", monkeypatch, max_entries=1, budget=1000)

    class Source:
        name = "eventlog_objects"

        async def events(
            self, state: CheckpointStore, stop: asyncio.Event
        ) -> AsyncIterator[LogEntry]:
            yield _entry("fixture-key")
            await first_push.wait()
            yield _entry("fixture-key", line=queued_line)
            second_queued.set()
            await stop.wait()
            # The coordinator returned without on_lose; the listener is still up
            # while this acquisition drains.
            status, _, body = await _get(app._health.port, "/statusz")
            assert status == 200
            assert json.loads(body)["leader"] is False

    app._pipeline._sources = [Source()]

    async def check(port: int) -> None:
        nonlocal now
        await second_queued.wait()
        for elapsed, expected_ready in ((5.0, True), (12.0, False)):
            now = 100.0 + elapsed
            ready, _, _ = await _get(port, "/readyz")
            status, _, body = await _get(port, "/statusz")
            assert status == 200
            payload = json.loads(body)
            assert payload["uptime_seconds"] == elapsed
            assert payload["leader"] is True
            assert payload["ready"] is expected_ready is (ready == 200)
            assert payload["lanes"]["streaming"] is None
            lane = payload["lanes"]["bulk"]
            assert lane is not None
            assert lane["queue_depth"] == 1
            assert lane["queued_bytes"] >= len(queued_line.encode())
            assert lane["n_producers"] == 1
            assert lane["failing_since_seconds"] == elapsed
            assert payload["egress"]["budget_bytes"] == 1000
            assert payload["egress"]["used_bytes"] == 0
            assert payload["egress"]["paused"] is False
            assert payload["checkpoints"] == []
            assert b"fixture-" not in body
            assert b"degraded" not in body

    await _while_leading(app, check)


@pytest.mark.parametrize("batched", [True, False], ids=["batched", "per-key"])
@respx.mock
async def test_status_only_reports_acknowledged_checkpoint_commits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, batched: bool
) -> None:
    app = _runtime_app(tmp_path / "state.json", monkeypatch, max_entries=2)
    push = respx.post("http://loki.invalid/push").respond(204)
    clock = datetime(2026, 1, 1, tzinfo=UTC)
    monkeypatch.setattr(app_module, "datetime", SimpleNamespace(now=lambda _tz: clock))
    commit_started = asyncio.Event()
    release_commit = asyncio.Event()
    after_ack = asyncio.Event()
    fence = asyncio.Event()
    demoted = asyncio.Event()
    acknowledged: dict[str, str] = {}

    class SingleStore:
        async def load(self, key: str) -> str | None:
            pytest.fail("status must not read the store")

        async def commit(self, key: str, value: str) -> None:
            if key == "fixture-a":
                commit_started.set()
                await release_commit.wait()
                acknowledged[key] = value
            else:
                after_ack.set()
                await fence.wait()
                raise StateFenceError("fixture-fence-error")

        def reset(self) -> None:
            demoted.set()

    class BatchStore(SingleStore):
        async def commit_many(self, entries: dict[str, str]) -> None:
            commit_started.set()
            await release_commit.wait()
            acknowledged.update(entries)
            after_ack.set()

    class Source:
        name = "pubsub"

        async def events(
            self, state: CheckpointStore, stop: asyncio.Event
        ) -> AsyncIterator[LogEntry]:
            for key in ("fixture-a", "fixture-b"):
                entry = _entry(key)
                entry.timestamp = clock
                yield entry
            await stop.wait()

    app._pipeline._sources = [Source()]
    app._pipeline._state = BatchStore() if batched else SingleStore()

    async def assert_ack(port: int) -> None:
        nonlocal clock
        await commit_started.wait()
        assert push.call_count == 1  # no checkpoint attempt before successful push
        assert not acknowledged
        status, _, body = await _get(port, "/statusz")
        assert status == 200
        assert json.loads(body)["checkpoints"] == []

        clock += timedelta(seconds=10)
        release_commit.set()
        await after_ack.wait()
        if not batched:
            # A real fence error stops this Pipeline before the coordinator's callback.
            fence.set()
            await demoted.wait()
        status, _, body = await _get(port, "/statusz")
        assert status == 200
        payload = json.loads(body)
        assert payload["leader"] is batched
        assert payload["ready"] is batched
        if batched:
            assert payload["lanes"]["streaming"] is not None
            assert acknowledged == {"fixture-a": "fixture-cursor", "fixture-b": "fixture-cursor"}
        else:
            assert payload["lanes"]["streaming"] is None
            assert (await _get(port, "/readyz"))[0] == 503
            assert acknowledged == {"fixture-a": "fixture-cursor"}
        assert payload["checkpoints"] == [{"committed_ts": clock.timestamp()}] * len(acknowledged)
        assert push.call_count == 1
        assert b"fixture-" not in body

    async def check(port: int) -> None:
        try:
            await assert_ack(port)
        finally:
            release_commit.set()
            fence.set()

    await _while_leading(app, check)


@respx.mock
async def test_status_keeps_only_the_most_recent_commit_per_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = _runtime_app(tmp_path / "state.json", monkeypatch, max_entries=1)
    all_acknowledged = asyncio.Event()
    start = datetime(2026, 1, 1, tzinfo=UTC)
    commits = 0
    monkeypatch.setattr(
        app_module, "datetime", SimpleNamespace(now=lambda _tz: start + timedelta(seconds=commits))
    )

    class Store:
        async def load(self, key: str) -> str | None:
            pytest.fail("status must not read the store")

        async def commit(self, key: str, value: str) -> None:
            nonlocal commits
            commits += 1
            if commits == 131:
                all_acknowledged.set()

    class Source:
        name = "pubsub"

        async def events(
            self, state: CheckpointStore, stop: asyncio.Event
        ) -> AsyncIterator[LogEntry]:
            for index in [*range(130), 64]:
                entry = _entry(f"fixture-{index}", line="")
                entry.checkpoint_only = True
                yield entry
            await stop.wait()

    app._pipeline._sources = [Source()]
    app._pipeline._state = Store()

    async def check(port: int) -> None:
        await all_acknowledged.wait()
        status, _, body = await _get(port, "/statusz")
        assert status == 200
        # The newest commit replaces the earlier one for key 64. The oldest
        # two observations are evicted, even though those commits succeeded.
        expected = [start.timestamp() + i for i in range(131, 2, -1) if i != 65]
        assert json.loads(body)["checkpoints"] == [{"committed_ts": ts} for ts in expected]

    await _while_leading(app, check)
