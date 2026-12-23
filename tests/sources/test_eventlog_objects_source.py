"""Tests for EventLogObjectsSource — SOQL-based polling source."""

from __future__ import annotations

import asyncio
import json
import logging
import re
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta, tzinfo
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
import respx

from sf2loki.auth.jwt_auth import AccessToken
from sf2loki.config import EventLogObjectConfig, EventLogObjectsConfig, SalesforceConfig
from sf2loki.obs.metrics import Metrics
from sf2loki.salesforce.soql_client import to_soql_datetime_literal
from sf2loki.sources import eventlog_objects_source
from sf2loki.sources.eventlog_objects_source import EventLogObjectsSource
from sf2loki.state.file_store import FileCheckpointStore

# The `wait_until` fixture (tests/conftest.py): bounded poll-for-condition,
# used below in place of a fixed `asyncio.sleep(N)` wherever the sleep was
# really "wait for the other task to reach some state" rather than an
# assertion about a real elapsed duration.
WaitUntil = Callable[..., Awaitable[None]]

# ---------------------------------------------------------------------------
# Shared fakes


class FakeTokenProvider:
    async def token(self) -> AccessToken:
        return AccessToken(
            value="tok",
            instance_url="https://x.my.salesforce.com",
            expires_at=datetime.now(UTC) + timedelta(hours=1),
        )

    async def org_id(self) -> str:
        return "00Dxx"

    def invalidate(self) -> None:
        pass


def make_sf_cfg(api_version: str = "60.0") -> SalesforceConfig:
    return SalesforceConfig(
        client_id="cid",
        username="svc@example.com",
        private_key="DUMMYKEY",
        api_version=api_version,
    )


def make_elo_cfg(
    name: str = "LoginEvent",
    lookback: timedelta = timedelta(hours=1),
    poll_interval: timedelta = timedelta(seconds=0),
) -> EventLogObjectsConfig:
    return EventLogObjectsConfig(
        enabled=True,
        objects=[
            EventLogObjectConfig(
                name=name,
                timestamp_field="EventDate",
                poll_interval=poll_interval,
                lookback=lookback,
            )
        ],
    )


def _query_url(instance: str = "https://x.my.salesforce.com", version: str = "60.0") -> str:
    return f"{instance}/services/data/v{version}/query"


def _mock_utc_clock(monkeypatch: pytest.MonkeyPatch, read_now: Callable[[], datetime]) -> None:
    class ClockDatetime(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None):
            return cls.fromtimestamp(read_now().timestamp(), tz)

    monkeypatch.setattr(eventlog_objects_source, "datetime", ClockDatetime)


# ---------------------------------------------------------------------------
# Tests


@pytest.mark.asyncio
@respx.mock
async def test_no_stored_watermark_yields_log_entries(tmp_path: pytest.TempPathFactory) -> None:
    """With no watermark, events() queries using now-lookback and yields LogEntry per record."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]

    event_date = "2026-06-30T10:00:00Z"
    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            200,
            json={
                "records": [
                    {"EventDate": event_date, "UserId": "005xx", "EventType": "Login"},
                    {"EventDate": "2026-06-30T10:01:00Z", "UserId": "005yy", "EventType": "Login"},
                ],
                "done": True,
            },
        )
    )

    cfg = make_elo_cfg()
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        stop = asyncio.Event()
        entries = [e async for e in source.events(store, stop)]

    assert len(entries) == 2
    for entry in entries:
        assert entry.labels["source"] == "eventlog_objects"
        assert entry.labels["event_type"] == "LoginEvent"
        assert entry.checkpoint.key == "eventlog_objects:LoginEvent"

    # Ascending timestamp order
    assert entries[0].timestamp <= entries[1].timestamp

    # Checkpoint values are JSON: the record's EventDate as watermark + id window.
    assert json.loads(entries[0].checkpoint.value)["last_ts"] == "2026-06-30T10:00:00Z"
    assert json.loads(entries[1].checkpoint.value)["last_ts"] == "2026-06-30T10:01:00Z"


@pytest.mark.asyncio
@respx.mock
async def test_entry_timestamp_uses_configured_timestamp_field(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """The LogEntry timestamp comes from the configured timestamp_field, not ingest time.

    Regression: a record whose time column is neither EventDate nor CreatedDate
    (e.g. LoginHistory.LoginTime) must still get its event time as the entry
    timestamp, not now().
    """
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]

    login_time = "2026-06-30T10:00:00Z"
    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            200,
            json={"records": [{"LoginTime": login_time, "UserId": "005xx"}], "done": True},
        )
    )

    cfg = make_elo_cfg(name="LoginHistory")
    cfg.objects[0].timestamp_field = "LoginTime"
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        stop = asyncio.Event()
        entries = [e async for e in source.events(store, stop)]

    assert len(entries) == 1
    assert entries[0].timestamp == datetime(2026, 6, 30, 10, 0, 0, tzinfo=UTC)


@pytest.mark.asyncio
@respx.mock
async def test_sm_fields_promoted_to_structured_metadata(tmp_path: pytest.TempPathFactory) -> None:
    """UserId in sm_fields appears in structured_metadata, not in labels."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]

    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            200,
            json={
                "records": [{"EventDate": "2026-06-30T10:00:00Z", "UserId": "005xx"}],
                "done": True,
            },
        )
    )

    cfg = make_elo_cfg()
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=["UserId"], poll_once=True)
        stop = asyncio.Event()
        entries = [e async for e in source.events(store, stop)]

    assert len(entries) == 1
    assert entries[0].structured_metadata.get("UserId") == "005xx"
    assert "UserId" not in entries[0].labels


@pytest.mark.asyncio
@respx.mock
async def test_watermark_resume_uses_stored_watermark(tmp_path: pytest.TempPathFactory) -> None:
    """When a watermark is stored, the SOQL WHERE clause uses that watermark."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    # Salesforce REST serializes EventDate with a no-colon offset; the stored
    # watermark is that raw value, which must be normalized to a SOQL-legal
    # literal before being interpolated into the WHERE clause.
    stored_wm = "2026-06-30T09:00:00.000+0000"
    await store.commit("eventlog_objects:LoginEvent", stored_wm)

    captured_q: list[str] = []

    def capture(request: httpx.Request) -> httpx.Response:
        qs = parse_qs(urlparse(str(request.url)).query)
        if "q" in qs:
            captured_q.append(qs["q"][0])
        return httpx.Response(200, json={"records": [], "done": True})

    respx.get(_query_url()).mock(side_effect=capture)

    cfg = make_elo_cfg()
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        stop = asyncio.Event()
        _ = [e async for e in source.events(store, stop)]

    assert len(captured_q) == 1
    # The raw +0000 watermark is normalized to a SOQL-legal Z literal in the query.
    assert "2026-06-30T09:00:00.000Z" in captured_q[0]
    assert "2026-06-30T09:00:00.000+0000" not in captured_q[0]
    # Verify it's in the WHERE clause; >= (not >) so a timestamp tie at a page
    # boundary can't be skipped (the id window dedups the boundary records).
    assert "WHERE EventDate >=" in captured_q[0]


@pytest.mark.asyncio
@respx.mock
async def test_stop_event_prevents_yield(tmp_path: pytest.TempPathFactory) -> None:
    """When stop is set before iteration, events() returns without yielding."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]

    # Mock in case a request sneaks through — but we don't expect any
    respx.get(_query_url()).mock(
        return_value=httpx.Response(200, json={"records": [], "done": True})
    )

    cfg = make_elo_cfg()
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        stop = asyncio.Event()
        stop.set()  # Signal stop BEFORE starting
        entries = [e async for e in source.events(store, stop)]

    assert entries == []


@pytest.mark.asyncio
@respx.mock
async def test_stop_during_inter_cycle_sleep_returns_promptly(
    tmp_path: pytest.TempPathFactory, wait_until: WaitUntil
) -> None:
    """Setting stop during the between-cycles sleep returns promptly, not after poll_interval."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    route = respx.get(_query_url()).mock(
        return_value=httpx.Response(200, json={"records": [], "done": True})
    )

    # poll_once=False with a long poll_interval: without stop-awareness in the
    # inter-cycle sleep, events() would block for the full interval.
    cfg = make_elo_cfg(poll_interval=timedelta(seconds=60))
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=False)
        stop = asyncio.Event()

        async def consume() -> None:
            async for _ in source.events(store, stop):
                pass

        task = asyncio.create_task(consume())
        # The query firing means the first empty cycle has finished and the
        # source is now in the 60s inter-cycle wait.
        await wait_until(lambda: route.call_count >= 1)
        stop.set()
        await asyncio.wait_for(task, timeout=1.0)  # << would be 60s without the fix


# ---------------------------------------------------------------------------
# Checkpoint poisoning (C3): null/garbage timestamps must never produce a
# broken watermark (empty WHERE literal -> MALFORMED_QUERY crash-loop).


@pytest.mark.asyncio
@respx.mock
async def test_null_timestamp_record_carries_previous_watermark(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """A record with a null/missing timestamp field is still shipped, but its
    checkpoint carries the PREVIOUS good watermark, never ''/'None'."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]

    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            200,
            json={
                "records": [
                    {"Id": "a", "EventDate": "2026-06-30T10:00:00Z"},
                    {"Id": "b", "EventDate": None},  # null timestamp
                    {"Id": "c", "EventDate": "2026-06-30T10:02:00Z"},
                ],
                "done": True,
            },
        )
    )

    cfg = make_elo_cfg()
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]

    assert len(entries) == 3  # all shipped, including the null-timestamp record
    wm_a = json.loads(entries[0].checkpoint.value)["last_ts"]
    wm_b = json.loads(entries[1].checkpoint.value)["last_ts"]
    wm_c = json.loads(entries[2].checkpoint.value)["last_ts"]
    assert wm_a == "2026-06-30T10:00:00Z"
    assert wm_b == "2026-06-30T10:00:00Z"  # carried, not "" / "None"
    assert wm_c == "2026-06-30T10:02:00Z"


@pytest.mark.asyncio
@respx.mock
async def test_garbage_stored_watermark_falls_back_to_lookback(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """A poisoned/legacy-corrupt stored watermark (empty, 'None', garbage) must
    not be interpolated into SOQL — fall back to now-lookback with a warning."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    await store.commit("eventlog_objects:LoginEvent", "None")

    captured_q: list[str] = []

    def capture(request: httpx.Request) -> httpx.Response:
        captured_q.append(parse_qs(urlparse(str(request.url)).query)["q"][0])
        return httpx.Response(200, json={"records": [], "done": True})

    respx.get(_query_url()).mock(side_effect=capture)

    cfg = make_elo_cfg(lookback=timedelta(hours=2))
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        _ = [e async for e in source.events(store, asyncio.Event())]

    assert len(captured_q) == 1
    q = captured_q[0]
    assert "None" not in q
    # The literal is ~now-2h, not garbage.
    wm = q.split(">= ")[1].split(" ")[0]
    # Retain the existing rejection of Z as a date/time separator.
    wm_dt = datetime.fromisoformat(wm.replace("Z", "+00:00"))  # noqa: FURB162
    expected = datetime.now(UTC) - timedelta(hours=2)
    assert abs((expected - wm_dt).total_seconds()) < 5


@pytest.mark.asyncio
@respx.mock
async def test_empty_stored_watermark_falls_back_to_lookback(
    tmp_path: pytest.TempPathFactory,
) -> None:
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    await store.commit("eventlog_objects:LoginEvent", "")

    captured_q: list[str] = []

    def capture(request: httpx.Request) -> httpx.Response:
        captured_q.append(parse_qs(urlparse(str(request.url)).query)["q"][0])
        return httpx.Response(200, json={"records": [], "done": True})

    respx.get(_query_url()).mock(side_effect=capture)

    cfg = make_elo_cfg()
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        _ = [e async for e in source.events(store, asyncio.Event())]  # must not raise

    assert len(captured_q) == 1
    # A well-formed datetime literal, not "WHERE EventDate >= " (empty).
    assert "WHERE EventDate >=  " not in captured_q[0]
    assert "WHERE EventDate >= 20" in captured_q[0]


# ---------------------------------------------------------------------------
# Tie-loss + throughput (C6): >= cursor with an id-dedup window, and a
# drain-until-short-page loop within each cycle.


@pytest.mark.asyncio
@respx.mock
async def test_boundary_tie_records_deduped_by_id(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """Records at the exact watermark timestamp are re-fetched by the >= query
    but deduped via the id window — no re-emit, and no tie loss."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    tie_ts = "2026-06-30T10:00:00Z"
    await store.commit(
        "eventlog_objects:LoginEvent",
        json.dumps({"last_ts": tie_ts, "ids": ["a"]}),
    )

    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            200,
            json={
                "records": [
                    {"Id": "a", "EventDate": tie_ts},  # already seen: deduped
                    {"Id": "b", "EventDate": tie_ts},  # same-ts sibling: MUST emit
                ],
                "done": True,
            },
        )
    )

    cfg = make_elo_cfg()
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]

    assert len(entries) == 1
    assert '"Id": "b"' in entries[0].line
    final = json.loads(entries[0].checkpoint.value)
    assert final["last_ts"] == tie_ts
    assert "a" in final["ids"] and "b" in final["ids"]


@pytest.mark.asyncio
@respx.mock
async def test_drain_until_short_page_catches_up_within_one_cycle(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """A full page (200 records) triggers a follow-up query in the SAME cycle,
    so throughput is not capped at 200 per poll interval."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]

    base = datetime(2026, 6, 30, 10, 0, 0, tzinfo=UTC)
    page1 = [
        {"Id": f"r{i}", "EventDate": (base + timedelta(seconds=i)).strftime("%Y-%m-%dT%H:%M:%SZ")}
        for i in range(200)
    ]
    page2 = [{"Id": "r200", "EventDate": "2026-06-30T11:00:00Z"}]

    captured_q: list[str] = []

    def side_effect(request: httpx.Request) -> httpx.Response:
        captured_q.append(parse_qs(urlparse(str(request.url)).query)["q"][0])
        records = page1 if len(captured_q) == 1 else page2
        return httpx.Response(200, json={"records": records, "done": True})

    respx.get(_query_url()).mock(side_effect=side_effect)

    cfg = make_elo_cfg()
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]

    assert len(entries) == 201
    assert len(captured_q) == 2
    # The follow-up query advances the cursor to the last record's timestamp.
    assert "2026-06-30T10:03:19" in captured_q[1]  # base + 199s


@pytest.mark.asyncio
@respx.mock
async def test_full_page_of_only_seen_ids_terminates_cycle(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """Pathological tie overflow (a full page of already-seen ids) must not
    loop forever within a cycle."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    tie_ts = "2026-06-30T10:00:00Z"
    ids = [f"r{i}" for i in range(200)]
    await store.commit(
        "eventlog_objects:LoginEvent",
        json.dumps({"last_ts": tie_ts, "ids": ids}),
    )

    call_count = 0

    def side_effect(request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        call_count += 1
        return httpx.Response(
            200,
            json={"records": [{"Id": i, "EventDate": tie_ts} for i in ids], "done": True},
        )

    respx.get(_query_url()).mock(side_effect=side_effect)

    cfg = make_elo_cfg()
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]

    assert entries == []
    assert call_count == 1  # terminated, no infinite drain loop


# ---------------------------------------------------------------------------
# Cycle-level resiliency (C2/C5): SOQL failures must not crash the process;
# REQUEST_LIMIT_EXCEEDED aborts the rest of the cycle.


@pytest.mark.asyncio
@respx.mock
async def test_soql_error_skips_cycle_without_raising(
    tmp_path: pytest.TempPathFactory,
) -> None:
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]

    calls = 0

    def side_effect(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(500, text="Internal Server Error")
        return httpx.Response(
            200,
            json={
                "records": [{"Id": "a", "EventDate": "2026-06-30T10:00:00Z"}],
                "done": True,
            },
        )

    respx.get(_query_url()).mock(side_effect=side_effect)

    cfg = make_elo_cfg()
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)

        # Cycle 1: the 500 is contained — no exception, no entries.
        entries = [e async for e in source.events(store, asyncio.Event())]
        assert entries == []

        # Cycle 2: proceeds normally.
        entries2 = [e async for e in source.events(store, asyncio.Event())]
        assert len(entries2) == 1


@pytest.mark.asyncio
@respx.mock
async def test_empty_poll_ends_a_run_of_failures(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    from sf2loki.salesforce.soql_client import SoqlClient

    failure = httpx.Response(500, text="Internal Server Error")
    empty = httpx.Response(200, json={"records": [], "done": True})
    respx.get(_query_url()).mock(side_effect=[failure, failure, empty, failure, failure])
    store = FileCheckpointStore(tmp_path / "state.json")

    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(make_elo_cfg(), soql, sm_fields=[], poll_once=True)
        with caplog.at_level(logging.WARNING, logger=eventlog_objects_source.__name__):
            for _ in range(5):
                assert [e async for e in source.events(store, asyncio.Event())] == []

    records = [r for r in caplog.records if r.name == eventlog_objects_source.__name__]
    assert [r.levelname for r in records] == ["WARNING"] * 4
    counts = [r.getMessage().split(" consecutive")[0][-1] for r in records]
    assert counts == ["1", "2", "1", "2"]


@pytest.mark.asyncio
@respx.mock
async def test_throttled_aborts_rest_of_cycle(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """REQUEST_LIMIT_EXCEEDED on the first object stops the remaining objects
    this cycle instead of burning more of the exhausted API budget."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]

    call_count = 0

    def side_effect(request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        call_count += 1
        return httpx.Response(
            403, json=[{"message": "limit", "errorCode": "REQUEST_LIMIT_EXCEEDED"}]
        )

    respx.get(_query_url()).mock(side_effect=side_effect)

    cfg = EventLogObjectsConfig(
        enabled=True,
        objects=[
            EventLogObjectConfig(name="LoginEvent", poll_interval=timedelta(seconds=0)),
            EventLogObjectConfig(name="ApiEvent", poll_interval=timedelta(seconds=0)),
        ],
    )
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]  # must not raise

    assert entries == []
    assert call_count == 1  # second object never queried this cycle


# ---------------------------------------------------------------------------
# Per-object poll_interval timers (issue #18): each object polls on ITS OWN
# interval, not the first object's.


@pytest.mark.asyncio
@respx.mock
async def test_per_object_poll_intervals_schedule_independently(
    tmp_path: pytest.TempPathFactory,
    wait_until: WaitUntil,
) -> None:
    """A fast-interval object polls many times while a slow-interval object in
    the same source polls only once (its next due time is far in the future).

    Condition-driven (wait for the fast object to reach N polls) rather than a
    fixed real sleep, so it is deterministic under a loaded event loop: the slow
    object (10s interval) is due only at startup, so it is 1 by the time the fast
    object (20ms interval) has polled several times — no wall-clock dependence.
    """
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    calls: dict[str, int] = {"LoginEvent": 0, "ApiEvent": 0}

    def side_effect(request: httpx.Request) -> httpx.Response:
        q = parse_qs(urlparse(str(request.url)).query)["q"][0]
        for name in calls:
            if f"FROM {name} " in q:
                calls[name] += 1
        return httpx.Response(200, json={"records": [], "done": True})

    respx.get(_query_url()).mock(side_effect=side_effect)

    cfg = EventLogObjectsConfig(
        enabled=True,
        objects=[
            EventLogObjectConfig(name="LoginEvent", poll_interval=timedelta(milliseconds=20)),
            EventLogObjectConfig(name="ApiEvent", poll_interval=timedelta(seconds=10)),
        ],
    )
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=False)
        stop = asyncio.Event()

        async def consume() -> None:
            async for _ in source.events(store, stop):
                pass

        task = asyncio.create_task(consume())
        # Wait until the fast object has polled several times (bounded, not a
        # fixed sleep); the slow object cannot come due again within the test.
        await wait_until(lambda: calls["LoginEvent"] >= 4)
        stop.set()
        await asyncio.wait_for(task, timeout=1.0)

    # The slow object is due only at startup; the fast one many times.
    assert calls["ApiEvent"] == 1
    assert calls["LoginEvent"] >= 4


# ---------------------------------------------------------------------------
# Poll-error counter (issue #19): contained cycle failures must be countable.


@pytest.mark.asyncio
@respx.mock
async def test_soql_error_increments_poll_error_counter(
    tmp_path: pytest.TempPathFactory,
) -> None:
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    respx.get(_query_url()).mock(return_value=httpx.Response(500, text="boom"))

    cfg = make_elo_cfg()
    metrics = Metrics()
    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True, metrics=metrics)
        entries = [e async for e in source.events(store, asyncio.Event())]

    assert entries == []
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_soql_poll_errors_total",
            {"io.m7kni.exporter.collector.name": "eventlog_objects", "object": "LoginEvent"},
        )
        == 1.0
    )


@pytest.mark.asyncio
@respx.mock
async def test_throttled_cycle_increments_poll_error_counter(
    tmp_path: pytest.TempPathFactory,
) -> None:
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            403, json=[{"message": "limit", "errorCode": "REQUEST_LIMIT_EXCEEDED"}]
        )
    )

    cfg = make_elo_cfg()
    metrics = Metrics()
    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client, metrics=metrics)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True, metrics=metrics)
        _ = [e async for e in source.events(store, asyncio.Event())]

    assert (
        metrics.registry.get_sample_value(
            "sf2loki_soql_poll_errors_total",
            {"io.m7kni.exporter.collector.name": "eventlog_objects", "object": "LoginEvent"},
        )
        == 1.0
    )


# ---------------------------------------------------------------------------
# Deterministic timestamp fallback (issue #20): a record with an unparseable
# timestamp gets the PREVIOUS watermark as its entry time (stable across
# replays), not now(UTC) — and the fallback is counted.


@pytest.mark.asyncio
@respx.mock
async def test_null_timestamp_uses_previous_watermark_and_counts_fallback(
    tmp_path: pytest.TempPathFactory,
) -> None:
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    # Watermark within 1h of now so the Loki OOO clamp does not kick in.
    wm_dt = (datetime.now(UTC) - timedelta(minutes=30)).replace(microsecond=0)
    wm = wm_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    await store.commit("eventlog_objects:LoginEvent", json.dumps({"last_ts": wm, "ids": []}))

    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            200,
            json={"records": [{"Id": "b", "EventDate": None}], "done": True},
        )
    )

    cfg = make_elo_cfg()
    metrics = Metrics()
    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True, metrics=metrics)
        entries = [e async for e in source.events(store, asyncio.Event())]

    assert len(entries) == 1
    # Stable fallback: the previous watermark, NOT ingest time.
    assert entries[0].timestamp == wm_dt
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_timestamp_fallbacks_total",
            {"io.m7kni.exporter.collector.name": "eventlog_objects"},
        )
        == 1.0
    )


@pytest.mark.asyncio
@respx.mock
async def test_parseable_timestamps_never_count_fallback(
    tmp_path: pytest.TempPathFactory,
) -> None:
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            200,
            json={
                "records": [{"Id": "a", "EventDate": "2026-06-30T10:00:00Z"}],
                "done": True,
            },
        )
    )

    cfg = make_elo_cfg()
    metrics = Metrics()
    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True, metrics=metrics)
        entries = [e async for e in source.events(store, asyncio.Event())]

    assert len(entries) == 1
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_timestamp_fallbacks_total",
            {"io.m7kni.exporter.collector.name": "eventlog_objects"},
        )
        is None
    )


# ---------------------------------------------------------------------------
# Transforms + deterministic sampling (issues #27 / #26)


from sf2loki.config import TransformRule  # noqa: E402
from sf2loki.shaping import should_keep  # noqa: E402


@pytest.mark.asyncio
@respx.mock
async def test_sampled_out_record_enters_id_window(tmp_path: pytest.TempPathFactory) -> None:
    """A sampled-out record emits no entry but its Id STILL enters the dedup id
    window (committed by a later kept record) so the next poll does not re-fetch
    and re-drop it forever."""
    rate = 0.5
    dropped_id = next(f"005A{i}" for i in range(1000) if not should_keep(f"005A{i}", rate))
    kept_id = next(f"005B{i}" for i in range(1000) if should_keep(f"005B{i}", rate))
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]

    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            200,
            json={
                "records": [
                    {"EventDate": "2026-06-30T10:00:00Z", "Id": dropped_id, "UserId": "u1"},
                    {"EventDate": "2026-06-30T10:01:00Z", "Id": kept_id, "UserId": "u2"},
                ],
                "done": True,
            },
        )
    )

    cfg = make_elo_cfg()
    cfg.objects[0].sample = rate
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()
    metrics = Metrics()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], metrics=metrics, poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]

    # Only the kept record is emitted...
    assert len(entries) == 1
    assert entries[0].line.find(kept_id) != -1
    # ...but its committed checkpoint window includes the sampled-out record's Id.
    window = json.loads(entries[0].checkpoint.value)["ids"]
    assert dropped_id in window
    assert kept_id in window
    sampled = metrics.registry.get_sample_value(
        "sf2loki_entries_sampled_out_total",
        {"io.m7kni.exporter.collector.name": "eventlog_objects", "event_type": "LoginEvent"},
    )
    assert sampled == 1.0


@pytest.mark.asyncio
@respx.mock
async def test_watermark_uses_original_timestamp_despite_redaction(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """A transform redacting the timestamp column must NOT corrupt the SOQL
    watermark cursor: the checkpoint keeps the real EventDate value."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            200,
            json={
                "records": [{"EventDate": "2026-06-30T10:00:00Z", "Id": "005x", "UserId": "u"}],
                "done": True,
            },
        )
    )

    cfg = make_elo_cfg()
    cfg.transforms.append(TransformRule(action="drop_field", fields=["EventDate"]))
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]

    assert len(entries) == 1
    # EventDate redacted from the emitted line...
    assert "EventDate" not in entries[0].line
    # ...but the checkpoint watermark keeps the real value (query cursor intact).
    assert json.loads(entries[0].checkpoint.value)["last_ts"] == "2026-06-30T10:00:00Z"


# ---------------------------------------------------------------------------
# Big-object DESC descending-drain mode (issue #34): Big Objects reject
# ORDER BY ASC and expose no nextRecordsUrl pagination — drain newest-first
# with a ratcheting <= upper bound, dedup, and re-sort ascending before emit.


def make_big_object_cfg(
    name: str = "LoginEvent",
    lookback: timedelta = timedelta(hours=1),
    poll_interval: timedelta = timedelta(seconds=0),
) -> EventLogObjectsConfig:
    return EventLogObjectsConfig(
        enabled=True,
        objects=[
            EventLogObjectConfig(
                name=name,
                timestamp_field="EventDate",
                poll_interval=poll_interval,
                lookback=lookback,
                big_object=True,
            )
        ],
    )


def _big_object_row(identifier: str, timestamp: str) -> dict[str, str]:
    return {
        "Id": "000000000000000AAA",
        "EventIdentifier": identifier,
        "EventDate": timestamp,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["LoginEvent", "ApiEvent"])
@respx.mock
async def test_big_object_placeholder_id_is_not_the_row_key(tmp_path: Path, name: str) -> None:
    """Equal placeholder IDs do not collapse rows, including on same-time restart."""
    from sf2loki.salesforce.soql_client import SoqlClient

    path = tmp_path / "state.json"
    store = FileCheckpointStore(path)
    key = f"eventlog_objects:{name}"
    timestamp = "2026-06-30T10:00:00.000+0000"
    placeholder = "000000000000000AAA"
    await store.commit(key, json.dumps({"last_ts": timestamp, "ids": [placeholder]}))
    records = [
        {
            "Id": placeholder,
            "EventDate": timestamp,
            "EventIdentifier": f"{i:08x}-0000-4000-8000-000000000000",
        }
        for i in range(3)
    ]
    respx.get(_query_url()).mock(
        return_value=httpx.Response(200, json={"records": records, "done": True})
    )

    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        cfg = make_big_object_cfg(name=name)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]
        identifiers = {r["EventIdentifier"] for r in records}
        assert {json.loads(e.line)["EventIdentifier"] for e in entries} == identifiers
        assert len(entries) == len(identifiers)

        # Crash part way through the batch: only the first entry was committed.
        await store.commit(key, entries[0].checkpoint.value)
        store.close()
        store = FileCheckpointStore(path)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        resumed = [e async for e in source.events(store, asyncio.Event())]
        known = json.loads(entries[0].line)["EventIdentifier"]
        assert {json.loads(e.line)["EventIdentifier"] for e in resumed} == identifiers - {known}
        assert len(resumed) == len(identifiers) - 1

        await store.commit(key, resumed[-1].checkpoint.value)
        store.close()
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        reopened = FileCheckpointStore(path)
        assert [e async for e in source.events(reopened, asyncio.Event())] == []
        reopened.close()


@pytest.mark.asyncio
@respx.mock
async def test_big_object_query_uses_desc_and_emits_ascending(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """A big_object drains DESC in one short page, then emits oldest-first."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    captured: list[str] = []

    def _capture(request: httpx.Request) -> httpx.Response:
        captured.append(parse_qs(urlparse(str(request.url)).query)["q"][0])
        return httpx.Response(
            200,
            json={
                "records": [
                    _big_object_row("b", "2026-06-30T10:02:00.000+0000"),
                    _big_object_row("a", "2026-06-30T10:01:00.000+0000"),
                ],
                "done": True,
            },
        )

    respx.get(_query_url()).mock(side_effect=_capture)

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(make_big_object_cfg(), soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]

    # DESC order in the query, no ASC anywhere
    assert "ORDER BY EventDate DESC" in captured[0]
    assert "ASC" not in captured[0]
    # Emitted oldest-first (a before b) despite the DESC fetch
    assert [json.loads(e.checkpoint.value)["last_ts"] for e in entries] == [
        "2026-06-30T10:01:00.000+0000",
        "2026-06-30T10:02:00.000+0000",
    ]
    # Final committed watermark is the NEWEST row's timestamp
    assert json.loads(entries[-1].checkpoint.value)["last_ts"] == "2026-06-30T10:02:00.000+0000"


@pytest.mark.asyncio
@respx.mock
async def test_big_object_ratchets_upper_bound_across_pages(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """A full page triggers a second query bounded by the oldest seen (<=), deduped."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    captured: list[str] = []

    # page 1: 200 rows newest->oldest (minute 200 down to 1), oldest = 10:01:00.
    # Built from a real datetime so every timestamp is valid and strictly descending.
    base = datetime(2026, 6, 30, 10, 0, 0, tzinfo=UTC)
    page1 = [
        _big_object_row(
            f"p1-{i}",
            (base + timedelta(minutes=200 - i)).strftime("%Y-%m-%dT%H:%M:%S.000+0000"),
        )
        for i in range(200)
    ]
    oldest1 = page1[-1]["EventDate"]  # 2026-06-30T10:01:00.000+0000
    # page 2: short page, older, PLUS a re-fetched boundary tie at oldest1 (deduped)
    page2 = [
        _big_object_row("p1-199", oldest1),  # boundary tie, already seen
        _big_object_row("p2-a", "2026-06-30T09:59:00.000+0000"),
    ]

    def _capture(request: httpx.Request) -> httpx.Response:
        q = parse_qs(urlparse(str(request.url)).query)["q"][0]
        captured.append(q)
        body = page1 if len(captured) == 1 else page2
        return httpx.Response(200, json={"records": body, "done": True})

    respx.get(_query_url()).mock(side_effect=_capture)

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(make_big_object_cfg(), soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]

    assert len(captured) == 2  # ratcheted to a second page
    # 2nd query re-bounds with <= the oldest of page 1 (tie-safe, not strict <)
    assert f"EventDate <= {to_soql_datetime_literal(oldest1)}" in captured[1]
    # 201 distinct keys emitted (200 from page1 + 1 new from page2; the tie deduped)
    ids = [json.loads(e.checkpoint.value)["event_identifiers"][-1] for e in entries]
    assert ids.count("p1-199") == 1
    assert "p2-a" in ids
    assert len(entries) == 201


@pytest.mark.asyncio
@respx.mock
async def test_big_object_transient_desc_error_is_isolated_and_retried(tmp_path: Path) -> None:
    """A 503 after a full DESC page cannot ship a partial sweep or block a sibling."""
    from contextlib import aclosing

    from sf2loki.salesforce.soql_client import SoqlClient

    store = FileCheckpointStore(tmp_path / "state.json")
    key = "eventlog_objects:LoginEvent"
    floor = "2026-06-30T09:00:00.000Z"
    await store.commit(key, floor)
    base = datetime(2026, 6, 30, 10, 0, tzinfo=UTC)
    newest_first = [
        _big_object_row(f"r{i}", (base + timedelta(seconds=i)).isoformat())
        for i in range(200, 0, -1)
    ]
    older = _big_object_row("older", base.isoformat())
    sibling = {"Id": "sibling", "EventDate": base.isoformat()}
    full_page = {"records": newest_first, "done": True}
    big_object_responses = iter(
        [
            httpx.Response(200, json=full_page),
            httpx.Response(503),
            httpx.Response(200, json=full_page),
            httpx.Response(200, json={"records": [older], "done": True}),
        ]
    )

    def query_page(request: httpx.Request) -> httpx.Response:
        query = request.url.params["q"]
        if "FROM LoginHistory " in query:
            return httpx.Response(200, json={"records": [sibling], "done": True})
        assert "FROM LoginEvent " in query and "ORDER BY EventDate DESC" in query
        assert f"EventDate >= {floor}" in query
        response = next(big_object_responses, None)
        assert response is not None, "unexpected Big Object poll after recovery"
        return response

    respx.get(_query_url()).mock(side_effect=query_page)
    cfg = make_big_object_cfg()
    cfg.objects.extend(make_elo_cfg(name="LoginHistory").objects)
    metrics = Metrics()
    labels = {"io.m7kni.exporter.collector.name": "eventlog_objects", "object": "LoginEvent"}
    stop = asyncio.Event()
    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client, metrics=metrics)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], metrics=metrics)
        async with aclosing(source.events(store, stop)) as events:
            first = await anext(events)
            assert json.loads(first.line) == sibling
            assert await store.load(key) == floor
            assert metrics.registry.get_sample_value("sf2loki_soql_poll_errors_total", labels) == 1

            expected = [older, *reversed(newest_first)]
            recovered = [await anext(events) for _ in expected]
            assert [json.loads(e.line) for e in recovered] == expected
            assert await store.load(key) == floor
            checkpoint = recovered[-1].checkpoint
            assert checkpoint.key == key
            await store.commit(checkpoint.key, checkpoint.value)  # Simulate the push ack.
            saved = await store.load(key)
            assert saved is not None
            assert json.loads(saved)["last_ts"] == newest_first[0]["EventDate"]
            stop.set()
            assert await anext(events, None) is None

    assert metrics.registry.get_sample_value("sf2loki_soql_poll_errors_total", labels) == 1


@pytest.mark.asyncio
@respx.mock
async def test_big_object_undrained_tie_does_not_emit_newer_records(tmp_path: Path) -> None:
    """If the tie query ignores the key range, neither newer rows nor ties may ship."""
    from sf2loki.salesforce.soql_client import SoqlClient

    store = FileCheckpointStore(tmp_path / "state.json")
    key = "eventlog_objects:LoginEvent"
    floor = "2026-06-30T09:00:00Z"
    await store.commit(key, floor)
    timestamp = "2026-06-30T10:00:00.000+0000"
    ties = [_big_object_row(f"{i:08x}-0000-4000-8000-000000000000", timestamp) for i in range(200)]
    newer = _big_object_row("newer", "2026-06-30T11:00:00.000+0000")
    calls = 0

    def _capture(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        # The first bounded range incorrectly gives back the entire seed page.
        page = [newer, *ties[:199]] if calls == 1 else ties
        return httpx.Response(200, json={"records": page, "done": True})

    respx.get(_query_url()).mock(side_effect=_capture)
    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(make_big_object_cfg(), soql, sm_fields=[], poll_once=True)
        assert [e async for e in source.events(store, asyncio.Event())] == []

    assert calls == 3
    assert await store.load(key) == floor


@pytest.mark.asyncio
@pytest.mark.parametrize("unusable", [{}, {"EventIdentifier": " "}, {"EventIdentifier": 123}])
@respx.mock
async def test_big_object_missing_key_does_not_advance(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, unusable: dict[str, object]
) -> None:
    """A newer valid row must not hide an unidentifiable older row in the window."""
    from sf2loki.salesforce.soql_client import SoqlClient

    store = FileCheckpointStore(tmp_path / "state.json")
    key = "eventlog_objects:LoginEvent"
    floor = "2026-06-30T09:00:00Z"
    await store.commit(key, floor)
    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            200,
            json={
                "records": [
                    _big_object_row("newer", "2026-06-30T11:00:00Z"),
                    {"Id": "000000000000000AAA", "EventDate": "2026-06-30T10:00:00Z", **unusable},
                ],
                "done": True,
            },
        )
    )
    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(make_big_object_cfg(), soql, sm_fields=[], poll_once=True)
        assert [e async for e in source.events(store, asyncio.Event())] == []

    assert await store.load(key) == floor
    assert "no usable EventIdentifier" in caplog.text


@pytest.mark.asyncio
@respx.mock
async def test_big_object_throttle_aborts_without_crashing(
    tmp_path: pytest.TempPathFactory,
) -> None:
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    respx.get(_query_url()).mock(return_value=httpx.Response(403, text="REQUEST_LIMIT_EXCEEDED"))
    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(make_big_object_cfg(), soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]
    assert entries == []  # throttle contained, no exception escapes


@pytest.mark.asyncio
@respx.mock
async def test_big_object_boundary_record_deduped_across_cycles(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """A committed identifier at the inclusive lower boundary does not ship again."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    boundary_ts = "2026-06-30T10:00:00.000+0000"
    boundary_id = "a"
    await store.commit(
        "eventlog_objects:LoginEvent",
        json.dumps({"last_ts": boundary_ts, "ids": [], "event_identifiers": [boundary_id]}),
    )

    # DESC drain: newest first. "b" is strictly newer than the committed
    # watermark; "a" is the already-committed boundary record re-fetched by
    # the inclusive >= cursor.
    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            200,
            json={
                "records": [
                    _big_object_row("b", "2026-06-30T10:01:00.000+0000"),
                    _big_object_row(boundary_id, boundary_ts),
                ],
                "done": True,
            },
        )
    )

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(make_big_object_cfg(), soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]

    assert len(entries) == 1
    assert json.loads(entries[0].line)["EventIdentifier"] == "b"
    final = json.loads(entries[0].checkpoint.value)
    assert final["event_identifiers"] == ["b"]  # older boundaries cannot be returned again


@pytest.mark.asyncio
@respx.mock
async def test_asc_big_object_error_logs_hint(
    tmp_path: pytest.TempPathFactory, caplog: pytest.LogCaptureFixture
) -> None:
    """An ASC query against a Big Object logs a hint to set big_object: true."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            400,
            json=[
                {
                    "message": (
                        "Unsupported order direction on filter column: EVENTDATE : ASCENDING"
                    ),
                    "errorCode": "BIG_OBJECT_UNSUPPORTED_OPERATION",
                }
            ],
        )
    )
    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(make_elo_cfg(), soql, sm_fields=[], poll_once=True)
        with caplog.at_level("WARNING"):
            entries = [e async for e in source.events(store, asyncio.Event())]

    assert entries == []
    assert "big_object: true" in caplog.text


@pytest.mark.asyncio
@respx.mock
async def test_big_object_drain_aborts_on_stop_without_committing(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """A stop set mid-drain abandons the whole window (emits nothing, no checkpoint).

    Emitting a partial newest slice would advance the watermark past the
    un-drained older records and lose them, so the drain returns empty on stop.
    """
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    stop = asyncio.Event()

    base = datetime(2026, 6, 30, 10, 0, 0, tzinfo=UTC)
    full_page = [
        _big_object_row(
            f"p-{i}",
            (base + timedelta(minutes=200 - i)).strftime("%Y-%m-%dT%H:%M:%S.000+0000"),
        )
        for i in range(200)  # a full page -> the drain would ratchet to page 2
    ]
    calls = {"n": 0}

    def _capture(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        stop.set()  # signal shutdown after the first page is fetched
        return httpx.Response(200, json={"records": full_page, "done": True})

    respx.get(_query_url()).mock(side_effect=_capture)

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(make_big_object_cfg(), soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, stop)]

    assert entries == []  # nothing emitted from an aborted drain
    assert calls["n"] == 1  # page 2 was never queried (stop caught at the loop top)
    assert await store.load("eventlog_objects:LoginEvent") is None  # watermark uncommitted


# ---------------------------------------------------------------------------
# Issue #38: a full page of >_PAGE_LIMIT records sharing ONE timestamp must
# drain COMPLETELY (not permanently stall) on both the ASC and DESC paths, and
# a stall that repeats at the SAME boundary across cycles must escalate.


@pytest.mark.asyncio
@pytest.mark.parametrize("seconds", [0, 3], ids=["disabled", "settled"])
@respx.mock
async def test_asc_settle_window_captures_late_rows_across_pages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, seconds: int
) -> None:
    """Previous timestamps and smaller IDs at the same timestamp can become visible later."""
    from sf2loki.salesforce.soql_client import SoqlClient

    now = datetime(2026, 6, 30, 10, 0, 4, 123900, tzinfo=UTC)
    _mock_utc_clock(monkeypatch, lambda: now)
    store = FileCheckpointStore(tmp_path / "state.json")
    key = "eventlog_objects:LoginEvent"
    floor = "2026-06-30T09:59:59.000Z"
    await store.commit(key, floor)
    tie_ts = "2026-06-30T10:00:01.123Z"
    next_cutoff = "2026-06-30T10:00:02.123Z"
    rows = [
        {"Id": "older", "EventDate": "2026-06-30T10:00:00.999Z"},
        *({"Id": f"tie{i:03d}", "EventDate": tie_ts} for i in range(201)),
    ]
    at_next_cutoff = {"Id": "newer", "EventDate": next_cutoff}
    visible = rows[-1:]
    queries: list[str] = []

    def query_page(request: httpx.Request) -> httpx.Response:
        nonlocal now
        query = request.url.params["q"]
        queries.append(query)
        if len(queries) == 2:
            # The first query in cycle two takes time. Its follow-up must use
            # the cycle's original cutoff, not admit the newly settled row.
            now += timedelta(seconds=1)
        since = re.search(r"EventDate >=? (\S+)", query)
        assert since is not None
        last_id = re.search(r"Id > '([^']+)'", query)
        bound = re.search(r"EventDate (<|<=) (\S+)", query)
        selected = [
            row
            for row in visible
            if (row["EventDate"], row["Id"]) > (since[1], last_id[1] if last_id else "")
            and (
                bound is None
                or row["EventDate"] < bound[2]
                or (bound[1] == "<=" and row["EventDate"] == bound[2])
            )
        ]
        return httpx.Response(200, json={"records": selected[:200], "done": True})

    respx.get(_query_url()).mock(side_effect=query_page)
    cfg = make_elo_cfg()
    # Trusted override keeps this runtime regression runnable on the test-only
    # head, before the user-facing setting is added to the config schema.
    cfg.objects[0] = cfg.objects[0].model_copy(update={"settle_window": timedelta(seconds=seconds)})
    metrics = Metrics()
    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], metrics=metrics, poll_once=True)
        first = [e async for e in source.events(store, asyncio.Event())]
        if seconds:
            assert first == []  # The only visible row is exactly at the exclusive cutoff.
            assert await store.load(key) == floor
            assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
            assert metrics.registry.get_sample_value(
                "sf2loki_watermark_stalls_total",
                {"io.m7kni.exporter.collector.name": "eventlog_objects", "object": "LoginEvent"},
            ) in (None, 0.0)
        else:
            assert [json.loads(e.line) for e in first] == rows[-1:]
            await store.commit(key, first[-1].checkpoint.value)

        now += timedelta(seconds=1)
        visible = [*rows, at_next_cutoff]
        second = [e async for e in source.events(store, asyncio.Event())]

    if seconds:
        assert [json.loads(e.line) for e in second] == rows
        assert len(queries) == 3
        assert f" AND EventDate < {tie_ts} " in queries[0]
        assert all(f" AND EventDate < {next_cutoff} " in q for q in queries[1:])
    else:
        assert [json.loads(e.line) for e in second] == [at_next_cutoff]
        order = "ORDER BY EventDate ASC, Id ASC LIMIT 200"
        first_where = f"EventDate >= {floor}"
        second_where = f"(EventDate > {tie_ts} OR (EventDate = {tie_ts} AND Id > 'tie200'))"
        assert queries == [
            f"SELECT FIELDS(ALL) FROM LoginEvent WHERE {where} {order}"
            for where in (first_where, second_where)
        ]


@pytest.mark.asyncio
@respx.mock
async def test_asc_more_than_page_limit_ties_drains_completely(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """>_PAGE_LIMIT records sharing one timestamp must drain COMPLETELY within
    a cycle via the ASC path's Id tiebreak, not stall after the first page."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    tie_ts = "2026-06-30T10:00:00Z"
    ids = [f"r{i:03d}" for i in range(250)]

    call_count = 0

    def side_effect(request: httpx.Request) -> httpx.Response:
        # Query-aware: WITHOUT the Id tiebreak fix, every query is identical
        # (plain ``>= wm``) and this always returns the same first 200 (the
        # real stall behaviour) -- the fixed code sends ``Id > 'rNNN'`` on the
        # follow-up query, which this mock honours to serve the NEXT slice.
        nonlocal call_count
        call_count += 1
        q = parse_qs(urlparse(str(request.url)).query)["q"][0]
        match = re.search(r"Id > '(\w+)'", q)
        page_ids = [i for i in ids if i > match.group(1)][:200] if match else ids[:200]
        return httpx.Response(
            200,
            json={"records": [{"Id": i, "EventDate": tie_ts} for i in page_ids], "done": True},
        )

    respx.get(_query_url()).mock(side_effect=side_effect)

    cfg = make_elo_cfg()
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]

    assert len(entries) == 250  # ALL 250 tied records emitted, not just the first page
    assert call_count == 2
    final = json.loads(entries[-1].checkpoint.value)
    assert final["last_ts"] == tie_ts
    assert "r249" in final["ids"]


def _mock_big_object_query(
    records: list[dict[str, str]], *, omit_in_ranges: str | None = None
) -> list[str]:
    """Serve timestamp-sorted rows under the actual SOQL window and key bounds."""
    range_queries: list[str] = []
    rows = [(to_soql_datetime_literal(row["EventDate"]), row) for row in records]

    def side_effect(request: httpx.Request) -> httpx.Response:
        query = request.url.params["q"]
        where = re.fullmatch(
            r"SELECT FIELDS\(ALL\) FROM LoginEvent WHERE (.+) ORDER BY EventDate DESC LIMIT 200",
            query,
        )
        assert where is not None
        clause = where[1]
        partition = re.fullmatch(
            r"EventDate = (\S+)(?: AND EventIdentifier >= '([^']+)')?"
            r"(?: AND EventIdentifier <= '([^']+)')?",
            clause,
        )
        if partition:
            range_queries.append(query)
            ts, lo, hi = partition.groups()
            selected = [
                r
                for row_ts, r in rows
                if row_ts == ts
                and r["EventIdentifier"] != omit_in_ranges
                and (lo is None or lo <= r["EventIdentifier"])
                and (hi is None or r["EventIdentifier"] <= hi)
            ]
        else:
            window = re.fullmatch(r"EventDate >= (\S+)(?: AND EventDate (<|<=) (\S+))?", clause)
            assert window is not None
            since, op, upper = window.groups()
            selected = []
            for ts, row in rows:
                if ts >= since and (upper is None or ts < upper or (op == "<=" and ts == upper)):
                    selected.append(row)
        return httpx.Response(200, json={"records": selected[:200], "done": True})

    respx.get(_query_url()).mock(side_effect=side_effect)
    return range_queries


def test_settle_window_defaults_for_big_objects_only_and_honours_explicit_zero() -> None:
    standard = EventLogObjectConfig(name="LoginHistory")
    big = EventLogObjectConfig(name="LoginEvent", big_object=True)
    explicit = EventLogObjectConfig.model_validate(
        {"name": "LoginEvent", "big_object": True, "settle_window": 0}
    )
    assert (
        standard.model_dump()["settle_window"]
        == explicit.model_dump()["settle_window"]
        == timedelta(0)
    )
    assert big.model_dump()["settle_window"] == timedelta(minutes=5)


@pytest.mark.asyncio
@respx.mock
async def test_big_object_settle_window_bounds_first_page_and_drains_ties(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A short lookback must not roll past a deferred boundary before the first commit."""
    from sf2loki.salesforce.soql_client import SoqlClient

    now = datetime(2026, 6, 30, 10, 5, 0, 123900, tzinfo=UTC)
    _mock_utc_clock(monkeypatch, lambda: now)
    store = FileCheckpointStore(tmp_path / "state.json")
    key = "eventlog_objects:LoginEvent"
    tie_ts = "2026-06-30T10:00:00.123Z"
    later_cutoff = "2026-06-30T10:00:01.123Z"
    ids = [f"tie{i:03d}" for i in range(201)]
    ranges = _mock_big_object_query(
        [
            _big_object_row("fresh", "2026-06-30T10:05:00.123Z"),
            _big_object_row("deferred", later_cutoff),
            _big_object_row("between", "2026-06-30T10:00:00.124Z"),
            *(_big_object_row(identifier, tie_ts) for identifier in reversed(ids)),
        ]
    )
    cfg = make_big_object_cfg(lookback=timedelta(milliseconds=100))
    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        assert [e async for e in source.events(store, asyncio.Event())] == []
        assert await store.load(key) is None
        assert len(respx.calls) == 1
        first_query = respx.calls.last.request.url.params["q"]
        assert f"EventDate >= 2026-06-30T10:00:00.023Z AND EventDate < {tie_ts} " in first_query

        now += timedelta(seconds=1)
        second = [e async for e in source.events(store, asyncio.Event())]
        emitted = [json.loads(e.line)["EventIdentifier"] for e in second]
        assert emitted[-1] == "between"
        assert sorted(emitted[:-1]) == ids
        assert ranges
        second_queries = [call.request.url.params["q"] for call in respx.calls][1:]
        assert (
            f"EventDate >= 2026-06-30T10:00:00.023Z AND EventDate < {later_cutoff} "
            in second_queries[0]
        )
        assert any(f" AND EventDate <= {tie_ts} " in q for q in second_queries)
        assert any(f" AND EventDate < {tie_ts} " in q for q in second_queries)
        await store.commit(key, second[-1].checkpoint.value)

        now += timedelta(seconds=1)
        third = [e async for e in source.events(store, asyncio.Event())]
        assert [json.loads(e.line)["EventIdentifier"] for e in third] == ["deferred"]


@pytest.mark.asyncio
@pytest.mark.parametrize(("tie_count", "cap"), [(250, 0), (425, 75)])
@respx.mock
async def test_big_object_more_than_page_limit_ties_drains_completely(
    tmp_path: Path, tie_count: int, cap: int
) -> None:
    """Fetch a crowded boundary before advancing, even when the buffer cuts through it."""
    from sf2loki.salesforce.soql_client import SoqlClient

    store = FileCheckpointStore(tmp_path / "state.json")
    key = "eventlog_objects:LoginEvent"
    await store.commit(key, "2026-06-30T08:00:00Z")
    tie_ts = "2026-06-30T10:00:00.000+0000"
    ids = [f"000-boundary-{i:04d}" for i in range(tie_count - 1)] + ["zzz-boundary"]
    records = [
        _big_object_row("newer", "2026-06-30T11:00:00.000+0000"),
        *(_big_object_row(identifier, tie_ts) for identifier in reversed(ids)),
        _big_object_row("older", "2026-06-30T09:00:00.000+0000"),
    ]
    range_queries = _mock_big_object_query(records)
    cfg = make_big_object_cfg()
    cfg.objects[0].max_catchup_records = cap
    emitted = []
    cycles = (len(records) + cap - 1) // cap if cap else 1
    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        for _ in range(cycles):
            source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
            entries = [e async for e in source.events(store, asyncio.Event())]
            assert entries
            if cap:
                assert len(entries) <= cap
            await store.commit(key, entries[-1].checkpoint.value)
            emitted.extend(json.loads(e.line)["EventIdentifier"] for e in entries)

        assert [e async for e in source.events(store, asyncio.Event())] == []

    assert range_queries
    assert emitted[0] == "older"
    assert emitted[-1] == "newer"
    assert sorted(emitted[1:-1]) == ids


@pytest.mark.asyncio
@respx.mock
async def test_big_object_bounded_ranges_omit_observed_key(tmp_path: Path) -> None:
    """Short, in-range pages still cannot prove a tie is drained if a known row is missing."""
    from sf2loki.salesforce.soql_client import SoqlClient

    store = FileCheckpointStore(tmp_path / "state.json")
    key = "eventlog_objects:LoginEvent"
    floor = "2026-06-30T09:00:00Z"
    await store.commit(key, floor)
    tie_ts = "2026-06-30T10:00:00Z"
    ties = [_big_object_row(f"tie{i:03d}", tie_ts) for i in range(200)]
    newer = _big_object_row("newer", "2026-06-30T11:00:00Z")
    # The last tie is visible in the full tie page, but not in its bounded ranges.
    ranges = _mock_big_object_query([newer, *ties], omit_in_ranges=ties[-1]["EventIdentifier"])
    metrics = Metrics()
    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client, metrics=metrics)
        source = EventLogObjectsSource(
            make_big_object_cfg(), soql, sm_fields=[], metrics=metrics, poll_once=True
        )
        assert [e async for e in source.events(store, asyncio.Event())] == []

    assert ranges
    assert await store.load(key) == floor
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_soql_poll_errors_total",
            {"io.m7kni.exporter.collector.name": "eventlog_objects", "object": "LoginEvent"},
        )
        == 1
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("committed_count", [0, 2048], ids=["fresh", "resumed"])
@respx.mock
async def test_big_object_large_tie_snapshot_bytes_are_linear(
    tmp_path: Path, committed_count: int
) -> None:
    """Even with a large committed prefix, a cycle retains only linear snapshot bytes."""
    from sf2loki.salesforce.soql_client import SoqlClient

    key = "eventlog_objects:LoginEvent"
    tie_ts = "2026-06-30T10:00:00.000+0000"
    ids = [f"long-opaque-event-key-without-uuid-{i:04d}" for i in range(2301)]
    committed = ids[:committed_count]
    path = tmp_path / "state.json"
    store = FileCheckpointStore(path)
    await store.commit(key, json.dumps({"last_ts": tie_ts, "event_identifiers": committed}))
    _mock_big_object_query([_big_object_row(identifier, tie_ts) for identifier in reversed(ids)])

    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(make_big_object_cfg(), soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]
        emitted = [json.loads(e.line)["EventIdentifier"] for e in entries]
        assert sorted(emitted) == ids[committed_count:]

        # Model a consumer holding the batch: repeated references cost only once,
        # but rebuilding equal strings would still allocate a snapshot per entry.
        snapshots = {id(e.checkpoint.value): e.checkpoint.value for e in entries}
        final = entries[-1].checkpoint.value
        assert sum(len(value.encode()) for value in snapshots.values()) <= 4 * len(final.encode())

        # At each possible FIFO commit point, only the emitted prefix may be
        # recorded. Previously committed keys may not be lost on a resumed tie.
        seen = set(committed)
        previous = None
        recorded = set(committed)
        for identifier, entry in zip(emitted, entries, strict=True):
            seen.add(identifier)
            value = entry.checkpoint.value
            if value is not previous:
                checkpoint = json.loads(value)
                assert checkpoint["last_ts"] == tie_ts
                advanced = set(checkpoint["event_identifiers"])
                assert recorded <= advanced <= seen
                recorded, previous = advanced, value
        assert recorded == set(ids)

        await store.commit(key, final)
        store.close()
        reopened = FileCheckpointStore(path)
        assert [e async for e in source.events(reopened, asyncio.Event())] == []
        reopened.close()


@pytest.mark.asyncio
@respx.mock
async def test_big_object_filtered_tail_is_checkpointed(tmp_path: Path) -> None:
    """A retained tie cut off by the cap can progress even when its tail is filtered."""
    from sf2loki.salesforce.soql_client import SoqlClient

    store = FileCheckpointStore(tmp_path / "state.json")
    key = "eventlog_objects:LoginEvent"
    tie_ts = "2026-06-30T10:00:00.000+0000"
    await store.commit(key, tie_ts)
    _mock_big_object_query([_big_object_row(i, tie_ts) for i in ("next-cycle", "kept", "filtered")])
    cfg = make_big_object_cfg()
    cfg.objects[0].max_catchup_records = 2
    cfg.transforms.append(TransformRule(action="drop_row", match={"EventIdentifier": "filtered"}))

    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]
        assert [
            json.loads(e.line)["EventIdentifier"] for e in entries if not e.checkpoint_only
        ] == ["kept"]
        # The final FIFO token may cover the filtered row, but never overflow.
        final = json.loads(entries[-1].checkpoint.value)
        assert final["last_ts"] == tie_ts
        assert set(final["event_identifiers"]) == {"kept", "filtered"}
        await store.commit(key, entries[-1].checkpoint.value)
        resumed = [e async for e in source.events(store, asyncio.Event())]
        assert [json.loads(e.line)["EventIdentifier"] for e in resumed] == ["next-cycle"]


@pytest.mark.asyncio
@respx.mock
async def test_asc_repeated_stall_at_same_boundary_escalates_to_error_and_counts(
    tmp_path: pytest.TempPathFactory, caplog: pytest.LogCaptureFixture
) -> None:
    """A stall that repeats at the SAME watermark boundary across cycles is a
    permanent halt, not a one-off busy poll -- escalate to ERROR and increment
    the watermark_stalls metric (only from the 2nd occurrence onward)."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    tie_ts = "2026-06-30T10:00:00Z"
    ids = [f"r{i:03d}" for i in range(200)]
    await store.commit(
        "eventlog_objects:LoginEvent",
        json.dumps({"last_ts": tie_ts, "ids": ids}),
    )

    # Every query returns the SAME already-seen full page: a genuine repeated
    # stall (every id truly already committed, tiebreak can't get past it).
    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            200,
            json={"records": [{"Id": i, "EventDate": tie_ts} for i in ids], "done": True},
        )
    )

    cfg = make_elo_cfg()
    metrics = Metrics()
    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True, metrics=metrics)

        with caplog.at_level("WARNING"):
            entries1 = [e async for e in source.events(store, asyncio.Event())]
        assert entries1 == []
        assert metrics.registry.get_sample_value(
            "sf2loki_watermark_stalls_total",
            {"io.m7kni.exporter.collector.name": "eventlog_objects", "object": "LoginEvent"},
        ) in (None, 0.0)

        caplog.clear()
        with caplog.at_level("WARNING"):
            entries2 = [e async for e in source.events(store, asyncio.Event())]
        assert entries2 == []

    assert any(r.levelname == "ERROR" for r in caplog.records)
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_watermark_stalls_total",
            {"io.m7kni.exporter.collector.name": "eventlog_objects", "object": "LoginEvent"},
        )
        == 1.0
    )


# ---------------------------------------------------------------------------
# Issue #46: bound the big_object DESC drain's memory via max_catchup_records.


@pytest.mark.asyncio
@respx.mock
async def test_big_object_catchup_bounded_by_max_catchup_records(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """A post-outage catch-up over a big backlog must not RETAIN the whole gap
    in memory. max_catchup_records bounds how much of the (fully-swept,
    newest-first) window is kept -- the newest overflow is evicted (not lost:
    the committed watermark stops at the retained boundary, so a later cycle's
    ordinary >= cursor re-discovers exactly that evicted newer slice)."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]

    base = datetime(2026, 6, 30, 0, 0, 0, tzinfo=UTC)

    def make_page(start_minute: int, count: int) -> list[dict[str, str]]:
        return [
            _big_object_row(
                f"p{start_minute + i:04d}",
                (base - timedelta(minutes=start_minute + i)).strftime("%Y-%m-%dT%H:%M:%S.000+0000"),
            )
            for i in range(count)
        ]

    page1 = make_page(0, 200)  # newest 200 minutes (0..199 minutes old)
    page2 = make_page(200, 200)  # next 200 (200..399 minutes old)
    page3 = make_page(400, 50)  # oldest 50 (400..449 minutes old) -- short page

    call_count = 0

    def side_effect(request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        call_count += 1
        page = {1: page1, 2: page2, 3: page3}.get(call_count, [])
        return httpx.Response(200, json={"records": page, "done": True})

    respx.get(_query_url()).mock(side_effect=side_effect)

    cfg = make_big_object_cfg(lookback=timedelta(days=2))
    cfg.objects[0].max_catchup_records = 250

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]

    # Bounded: not all 450 records are retained/emitted from one drain, even
    # though the full backlog was swept over the network to find the true tail.
    assert len(entries) == 250
    assert call_count == 3  # the full sweep still ran, all the way to a short page

    ids_kept = {json.loads(e.line)["EventIdentifier"] for e in entries}
    assert "p0000" not in ids_kept  # newest-overflow evicted (recoverable later)
    assert "p0199" not in ids_kept
    assert "p0200" in ids_kept  # boundary + everything older retained
    assert "p0449" in ids_kept  # oldest record retained

    committed_wm = json.loads(entries[-1].checkpoint.value)["last_ts"]
    assert committed_wm == page2[0]["EventDate"]  # boundary of the retained window


# ---------------------------------------------------------------------------
# Issue #64: a fully-filtered/sampled cycle must still durably advance the
# watermark via a checkpoint_only token, so the next cycle doesn't re-fetch
# and deterministically re-drop the identical window forever.


@pytest.mark.asyncio
@respx.mock
async def test_fully_sampled_out_cycle_emits_checkpoint_only_and_advances_watermark(
    tmp_path: pytest.TempPathFactory,
) -> None:
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]

    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            200,
            json={
                "records": [
                    {"EventDate": "2026-06-30T10:00:00Z", "Id": "005a", "UserId": "u1"},
                    {"EventDate": "2026-06-30T10:01:00Z", "Id": "005b", "UserId": "u2"},
                ],
                "done": True,
            },
        )
    )

    cfg = make_elo_cfg()
    cfg.objects[0].sample = 0.0  # deterministically drops every row
    sf_cfg = make_sf_cfg()
    tokens = FakeTokenProvider()

    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(sf_cfg, tokens, client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]

    # No real log entry (everything sampled out) but a checkpoint_only token
    # carrying the advanced watermark rides through so it durably commits.
    assert len(entries) == 1
    assert entries[0].checkpoint_only is True
    assert entries[0].line == ""
    final = json.loads(entries[0].checkpoint.value)
    assert final["last_ts"] == "2026-06-30T10:01:00Z"
    assert "005a" in final["ids"] and "005b" in final["ids"]


@pytest.mark.asyncio
@respx.mock
async def test_partially_filtered_cycle_does_not_emit_checkpoint_only(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """When at least one row IS emitted, no extra checkpoint_only token is
    needed -- the real entry's own checkpoint already carries the advance."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]

    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            200,
            json={
                "records": [{"EventDate": "2026-06-30T10:00:00Z", "Id": "005a"}],
                "done": True,
            },
        )
    )

    cfg = make_elo_cfg()
    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]

    assert len(entries) == 1
    assert entries[0].checkpoint_only is False


@pytest.mark.asyncio
@respx.mock
async def test_explicit_fields_builds_soql_with_deduplicated_key_timestamp_and_level(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """Explicit fields replace FIELDS(ALL) and auto-include Id/timestamp_field/level_field."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    captured_q: list[str] = []

    def capture(request: httpx.Request) -> httpx.Response:
        qs = parse_qs(urlparse(str(request.url)).query)
        if "q" in qs:
            captured_q.append(qs["q"][0])
        return httpx.Response(200, json={"records": [], "done": True})

    respx.get(_query_url()).mock(side_effect=capture)

    cfg = EventLogObjectsConfig(
        enabled=True,
        objects=[
            EventLogObjectConfig(
                name="LogEntry__c",
                timestamp_field="Timestamp__c",
                fields=["id", "Message__c", "Timestamp__c", "Log__r.Name"],
                level_field="LoggingLevel__c",
                poll_interval=timedelta(seconds=0),
            )
        ],
    )
    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        _ = [e async for e in source.events(store, asyncio.Event())]

    assert len(captured_q) == 1
    assert captured_q[0].startswith(
        "SELECT id, Message__c, Timestamp__c, Log__r.Name, LoggingLevel__c FROM LogEntry__c "
    )
    assert "FIELDS(ALL)" not in captured_q[0]


@pytest.mark.asyncio
@respx.mock
async def test_explicit_fields_big_object_includes_event_identifier_and_timestamp(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """Big Object explicit fields include EventIdentifier and timestamp_field without duplicates."""
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    captured_q: list[str] = []

    def capture(request: httpx.Request) -> httpx.Response:
        qs = parse_qs(urlparse(str(request.url)).query)
        if "q" in qs:
            captured_q.append(qs["q"][0])
        return httpx.Response(200, json={"records": [], "done": True})

    respx.get(_query_url()).mock(side_effect=capture)

    cfg = EventLogObjectsConfig(
        enabled=True,
        objects=[
            EventLogObjectConfig(
                name="LoginEvent",
                timestamp_field="EventDate",
                big_object=True,
                fields=["UserId", "eventidentifier"],
                poll_interval=timedelta(seconds=0),
            )
        ],
    )
    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        _ = [e async for e in source.events(store, asyncio.Event())]

    assert len(captured_q) == 1
    assert captured_q[0].startswith("SELECT UserId, eventidentifier, EventDate FROM LoginEvent ")
    assert "FIELDS(ALL)" not in captured_q[0]


@pytest.mark.asyncio
@respx.mock
async def test_empty_fields_preserves_fields_all(
    tmp_path: pytest.TempPathFactory,
) -> None:
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]
    captured_q: list[str] = []

    def capture(request: httpx.Request) -> httpx.Response:
        qs = parse_qs(urlparse(str(request.url)).query)
        if "q" in qs:
            captured_q.append(qs["q"][0])
        return httpx.Response(200, json={"records": [], "done": True})

    respx.get(_query_url()).mock(side_effect=capture)

    cfg = make_elo_cfg(name="LoginHistory")
    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], poll_once=True)
        _ = [e async for e in source.events(store, asyncio.Event())]

    assert len(captured_q) == 1
    assert captured_q[0].startswith("SELECT FIELDS(ALL) FROM LoginHistory ")


@pytest.mark.asyncio
@respx.mock
async def test_omit_nulls_and_level_field_applied_per_object(
    tmp_path: pytest.TempPathFactory,
) -> None:
    store = FileCheckpointStore(tmp_path / "state.json")  # type: ignore[arg-type]

    respx.get(_query_url()).mock(
        return_value=httpx.Response(
            200,
            json={
                "records": [
                    {
                        "Id": "a01xx",
                        "Timestamp__c": "2026-06-30T10:00:00Z",
                        "LoggingLevel__c": "ERROR",
                        "Message__c": "boom",
                        "UnusedField__c": None,
                    }
                ],
                "done": True,
            },
        )
    )

    cfg = EventLogObjectsConfig(
        enabled=True,
        objects=[
            EventLogObjectConfig(
                name="LogEntry__c",
                timestamp_field="Timestamp__c",
                fields=["Message__c"],
                omit_nulls=True,
                level_field="LoggingLevel__c",
                poll_interval=timedelta(seconds=0),
            )
        ],
    )
    async with httpx.AsyncClient() as client:
        from sf2loki.salesforce.soql_client import SoqlClient

        soql = SoqlClient(make_sf_cfg(), FakeTokenProvider(), client)
        source = EventLogObjectsSource(cfg, soql, sm_fields=["Message__c"], poll_once=True)
        entries = [e async for e in source.events(store, asyncio.Event())]

    assert len(entries) == 1
    body = json.loads(entries[0].line)
    assert "UnusedField__c" not in body
    assert body["Message__c"] == "boom"
    assert entries[0].structured_metadata["level"] == "error"
    assert entries[0].structured_metadata["Message__c"] == "boom"
