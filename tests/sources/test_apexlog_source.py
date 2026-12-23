"""Tests for ApexLogSource — Tooling API debug-log polling."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import httpx
import pytest
import pytest_asyncio
import respx

from sf2loki.auth.jwt_auth import AccessToken
from sf2loki.config import ApexLogConfig, SalesforceConfig, TransformRule
from sf2loki.obs.metrics import Metrics
from sf2loki.salesforce.apexlog_client import (
    ApexLogClient,
    ApexLogError,
    ApexLogMeta,
    ApexLogThrottledError,
)
from sf2loki.sources import apexlog_source
from sf2loki.sources.apexlog_source import ApexLogSource
from sf2loki.state.file_store import FileCheckpointStore

_PAGE_LIMIT = 200  # mirrors apexlog_source._PAGE_LIMIT
_INSTANCE = "https://salesforce.example.com"
_TOOLING = "/services/data/v60.0/tooling"
_POLL_ERROR_LABELS = {"io.m7kni.exporter.collector.name": "apexlog", "object": "apexlog"}


class StaticApexToken:
    async def token(self) -> AccessToken:
        return AccessToken(
            value="dummy-token",
            instance_url=_INSTANCE,
            expires_at=datetime(2026, 7, 2, 10, tzinfo=UTC),
        )

    async def org_id(self) -> str:
        return "dummy-org"

    def invalidate(self) -> None:
        pytest.fail("Unexpected token invalidation")


@pytest_asyncio.fixture(loop_scope="function")
async def apexlog_http():
    router = respx.Router(base_url=_INSTANCE)
    metrics = Metrics()
    sf = SalesforceConfig(
        client_id="dummy-client", username="test@example.com", private_key="K", api_version="60.0"
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(router.handler)) as http:
        yield ApexLogClient(sf, StaticApexToken(), http, metrics=metrics), router, metrics


def _listing(*logs: ApexLogMeta) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "records": [
                {"Id": log.id, "StartTime": log.start_time, "LogLength": log.log_length}
                for log in logs
            ],
            "done": True,
        },
    )


def _body_path(log: ApexLogMeta) -> str:
    return f"{_TOOLING}/sobjects/ApexLog/{log.id}/Body"


def _meta(
    log_id: str, length: int = 50, start: str = "2026-07-02T08:00:00.000+0000"
) -> ApexLogMeta:
    return ApexLogMeta(
        id=log_id,
        log_user_id="005u",
        log_length=length,
        operation="exec",
        request="Api",
        status="Success",
        start_time=start,
        application="App",
        duration_ms=10,
        location="Monitoring",
    )


class FakeApexClient:
    def __init__(
        self, pages: list[list[ApexLogMeta]], bodies: dict[str, str] | None = None
    ) -> None:
        self._pages = pages
        self._bodies = bodies or {}
        self.list_calls: list[tuple[str, tuple[str, ...]]] = []
        self.since_id_calls: list[str] = []

    async def list_logs(self, since, users, page_size, since_id=""):
        self.list_calls.append((since, tuple(users)))
        self.since_id_calls.append(since_id)
        return self._pages.pop(0) if self._pages else []

    async def download_body(self, log_id):
        return self._bodies.get(log_id, f"body-of-{log_id}")

    async def count_active_traceflags(self):
        return 1


class TieBoundaryClient(FakeApexClient):
    """Mimics the real backend's ``(StartTime, Id)`` compound-cursor filtering.

    Holds the full universe of logs and applies the same cursor predicate the
    real SOQL WHERE clause uses (see ``ApexLogClient.list_logs``), so this
    proves the SOURCE threads ``since_id`` correctly to drain a tied page
    across multiple listing calls.
    """

    def __init__(self, all_logs: list[ApexLogMeta]) -> None:
        super().__init__(pages=[])
        self._all = sorted(all_logs, key=lambda m: (m.start_time, m.id))

    async def list_logs(self, since, users, page_size, since_id=""):
        self.list_calls.append((since, tuple(users)))
        self.since_id_calls.append(since_id)
        if since_id:
            filtered = [m for m in self._all if (m.start_time, m.id) > (since, since_id)]
        else:
            filtered = [m for m in self._all if m.start_time >= since]
        return filtered[:page_size]


@pytest.mark.asyncio
async def test_emits_body_as_line_with_metadata_sm(tmp_path) -> None:
    state = FileCheckpointStore(tmp_path / "state.json")
    client = FakeApexClient(pages=[[_meta("07L1")]], bodies={"07L1": "DEBUG|hello world"})
    src = ApexLogSource(ApexLogConfig(enabled=True), client, sm_fields=[], poll_once=True)

    entries = [e async for e in src.events(state, asyncio.Event())]

    assert len(entries) == 1
    e = entries[0]
    assert e.line == "DEBUG|hello world"
    assert e.labels == {"source": "apexlog", "event_type": "apexlog"}
    assert e.structured_metadata["LogUserId"] == "005u"
    assert e.structured_metadata["Operation"] == "exec"
    assert e.structured_metadata["Status"] == "Success"
    assert "body_skipped" not in e.structured_metadata
    assert e.checkpoint.key == "apexlog"
    assert json.loads(e.checkpoint.value)["last_ts"] == "2026-07-02T08:00:00.000+0000"


@pytest.mark.asyncio
async def test_oversize_body_skipped_metadata_still_emitted(tmp_path) -> None:
    state = FileCheckpointStore(tmp_path / "state.json")
    client = FakeApexClient(pages=[[_meta("07L1", length=999_999)]])
    src = ApexLogSource(
        ApexLogConfig(enabled=True, max_body_bytes=1000), client, sm_fields=[], poll_once=True
    )
    entries = [e async for e in src.events(state, asyncio.Event())]

    assert len(entries) == 1
    assert entries[0].structured_metadata["body_skipped"] == "true"
    assert entries[0].structured_metadata["body_skip_reason"] == "size"
    assert "07L1" in entries[0].line  # metadata still queryable in the line


class FailingBodyClient(TieBoundaryClient):
    failing_id: str | None = "07L2"

    async def download_body(self, log_id):
        if log_id == self.failing_id:
            raise ApexLogError("offline")
        return await super().download_body(log_id)


@pytest.fixture
def fixed_apexlog_clock(monkeypatch: pytest.MonkeyPatch):
    now = datetime(2026, 7, 2, 9, tzinfo=UTC)

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz)

    def advance(delta: timedelta) -> None:
        nonlocal now
        now += delta

    monkeypatch.setattr(apexlog_source, "datetime", FixedDateTime)
    return advance


@pytest.mark.asyncio
@pytest.mark.usefixtures("fixed_apexlog_clock")
async def test_listing_errors_end_each_poll_and_escalate_then_recover(
    tmp_path, apexlog_http, caplog: pytest.LogCaptureFixture
) -> None:
    state = FileCheckpointStore(tmp_path / "state.json")
    client, router, metrics = apexlog_http
    log = _meta("07L000000000001")
    query = router.get(f"{_TOOLING}/query").mock(
        side_effect=[httpx.Response(500, text="unavailable") for _ in range(3)] + [_listing(log)]
    )
    router.get(_body_path(log)).mock(return_value=httpx.Response(200, text="recovered-body"))
    src = ApexLogSource(
        ApexLogConfig(enabled=True), client, sm_fields=[], metrics=metrics, poll_once=True
    )
    stop = asyncio.Event()
    poll_error_count = "sf2loki_soql_poll_errors_total"

    with caplog.at_level(logging.WARNING, logger=apexlog_source.__name__):
        for count in (1, 2, 3):
            assert [e async for e in src.events(state, stop)] == []
            assert query.call_count == count  # no extra listing attempts within the failed poll
            assert metrics.registry.get_sample_value(poll_error_count, _POLL_ERROR_LABELS) == count
            assert await state.load("apexlog") is None

    records = [r for r in caplog.records if r.name == apexlog_source.__name__]
    assert [r.levelname for r in records] == ["WARNING", "WARNING", "ERROR"]
    assert all(f"{i} consecutive" in r.getMessage() for i, r in enumerate(records, 1))
    assert [e.line async for e in src.events(state, stop)] == ["recovered-body"]
    assert metrics.registry.get_sample_value(poll_error_count, _POLL_ERROR_LABELS) == 3


@pytest.mark.asyncio
@pytest.mark.usefixtures("fixed_apexlog_clock")
async def test_empty_poll_ends_a_run_of_failures(
    tmp_path, apexlog_http, caplog: pytest.LogCaptureFixture
) -> None:
    client, router, metrics = apexlog_http
    failure = httpx.Response(500, text="unavailable")
    router.get(f"{_TOOLING}/query").mock(
        side_effect=[failure, failure, _listing(), failure, failure]
    )
    src = ApexLogSource(
        ApexLogConfig(enabled=True), client, sm_fields=[], metrics=metrics, poll_once=True
    )
    state = FileCheckpointStore(tmp_path / "state.json")

    with caplog.at_level(logging.WARNING, logger=apexlog_source.__name__):
        for _ in range(5):
            assert [e async for e in src.events(state, asyncio.Event())] == []

    records = [r for r in caplog.records if r.name == apexlog_source.__name__]
    assert [r.levelname for r in records] == ["WARNING"] * 4
    counts = [r.getMessage().split(" consecutive")[0][-1] for r in records]
    assert counts == ["1", "2", "1", "2"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("fixed_apexlog_clock")
async def test_body_throttle_aborts_page_and_resumes_from_last_delivered_log(
    tmp_path, apexlog_http
) -> None:
    state = FileCheckpointStore(tmp_path / "state.json")
    client, router, metrics = apexlog_http
    # Even a log outside the body retry window must not fall back on a throttle.
    first = _meta("07L000000000001", start="2026-07-02T06:30:00.000+0000")
    second = _meta("07L000000000002", start=first.start_time)
    third = _meta("07L000000000003", start="2026-07-02T06:30:01.000+0000")
    query = router.get(f"{_TOOLING}/query").mock(
        side_effect=[_listing(first, second, third), _listing(second, third)]
    )
    router.get(_body_path(first)).mock(return_value=httpx.Response(200, text="first-body"))
    second_body = router.get(_body_path(second)).mock(
        side_effect=[
            httpx.Response(403, text="REQUEST_LIMIT_EXCEEDED"),
            httpx.Response(200, text="second-body"),
        ]
    )
    third_body = router.get(_body_path(third)).mock(
        return_value=httpx.Response(200, text="third-body")
    )
    src = ApexLogSource(
        ApexLogConfig(
            enabled=True, lookback=timedelta(hours=3), download_max_age=timedelta(hours=2)
        ),
        client,
        sm_fields=[],
        metrics=metrics,
        poll_once=True,
    )
    stop = asyncio.Event()

    entries = [e async for e in src.events(state, stop)]

    assert [e.line for e in entries] == ["first-body"]
    assert query.call_count == second_body.call_count == 1
    assert not third_body.called
    assert "WHERE StartTime >= 2026-07-02T06:00:00.000Z " in query.calls[0].request.url.params["q"]
    assert (
        metrics.registry.get_sample_value("sf2loki_soql_poll_errors_total", _POLL_ERROR_LABELS)
        == 1.0
    )
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_salesforce_api_throttled_total", {"api": "apexlog_body"}
        )
        == 1.0
    )
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_apexlog_download_errors_total", {"reason": "HTTP 403"}
        )
        == 1.0
    )

    assert await state.load("apexlog") is None  # the source does not commit before delivery
    await state.commit(entries[0].checkpoint.key, entries[0].checkpoint.value)
    state.close()
    reloaded_state = FileCheckpointStore(tmp_path / "state.json")
    assert json.loads(await reloaded_state.load("apexlog")) == {
        "ids": [first.id],
        "last_ts": first.start_time,
    }

    recovered = [e async for e in src.events(reloaded_state, stop)]

    assert [e.line for e in recovered] == ["second-body", "third-body"]
    assert second_body.call_count == 2
    assert third_body.call_count == 1
    assert (
        "WHERE (StartTime > 2026-07-02T06:30:00.000Z "
        f"OR (StartTime = 2026-07-02T06:30:00.000Z AND Id > '{first.id}')) "
        in query.calls[1].request.url.params["q"]
    )


@pytest.mark.asyncio
@pytest.mark.usefixtures("fixed_apexlog_clock")
async def test_young_failed_body_defers_suffix_until_next_poll(
    tmp_path, apexlog_http, monkeypatch: pytest.MonkeyPatch
) -> None:
    state = FileCheckpointStore(tmp_path / "state.json")
    first = _meta("07L000000000001", start="2026-07-02T06:59:59.000+0000")
    second = _meta("07L000000000002", start="2026-07-02T07:00:00.000+0000")  # exactly at the cap
    third = _meta("07L000000000003", start="2026-07-02T07:00:01.000+0000")
    client, router, metrics = apexlog_http
    router.get(f"{_TOOLING}/query").mock(
        side_effect=[_listing(first, second, third), _listing(second, third)]
    )
    router.get(_body_path(first)).mock(return_value=httpx.Response(200, text=f"body-of-{first.id}"))
    second_body = router.get(_body_path(second)).mock(
        side_effect=[httpx.ConnectError("refused") for _ in range(3)]
        + [httpx.Response(200, text=f"body-of-{second.id}")]
    )
    third_body = router.get(_body_path(third)).mock(
        return_value=httpx.Response(200, text=f"body-of-{third.id}")
    )
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())  # no wall-clock waits for retry backoff
    src = ApexLogSource(
        ApexLogConfig(
            enabled=True, lookback=timedelta(hours=3), download_max_age=timedelta(hours=2)
        ),
        client,
        sm_fields=[],
        metrics=metrics,
        poll_once=True,
    )

    entries = [e async for e in src.events(state, asyncio.Event())]
    assert [e.line for e in entries] == [f"body-of-{first.id}"]
    token = entries[0].checkpoint
    assert json.loads(token.value) == {"ids": [first.id], "last_ts": first.start_time}
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_apexlog_bodies_skipped_total", {"reason": "download_error"}
        )
        is None
    )
    assert second_body.call_count == 3
    assert not third_body.called
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_apexlog_download_errors_total", {"reason": "transport"}
        )
        == 3.0
    )
    assert await state.load("apexlog") is None
    await state.commit(token.key, token.value)
    assert await state.load("apexlog") == token.value

    recovered = [e async for e in src.events(state, asyncio.Event())]
    assert [e.line for e in recovered] == [f"body-of-{second.id}", f"body-of-{third.id}"]
    assert json.loads(recovered[-1].checkpoint.value) == {
        "ids": [first.id, second.id, third.id],
        "last_ts": third.start_time,
    }


@pytest.mark.asyncio
async def test_deferral_before_first_entry_does_not_commit_or_slide_lookback(
    tmp_path, fixed_apexlog_clock
) -> None:
    state = FileCheckpointStore(tmp_path / "state.json")
    first = _meta("07L1", start="2026-07-02T08:00:01.000+0000")
    second = _meta("07L2", start="2026-07-02T08:00:02.000+0000")
    client = FailingBodyClient([first, second])
    src = ApexLogSource(
        ApexLogConfig(
            enabled=True,
            lookback=timedelta(hours=1),
            transforms=[TransformRule(action="drop_row", match={"Id": first.id})],
        ),
        client,
        sm_fields=[],
        poll_once=True,
    )

    assert [e async for e in src.events(state, asyncio.Event())] == []
    assert await state.load("apexlog") is None

    fixed_apexlog_clock(timedelta(minutes=1))
    client.failing_id = None
    entries = [e async for e in src.events(state, asyncio.Event())]
    assert [e.line for e in entries] == ["body-of-07L2"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("fixed_apexlog_clock")
async def test_aged_failed_body_emits_metadata_and_advances_checkpoint(
    tmp_path, apexlog_http
) -> None:
    state = FileCheckpointStore(tmp_path / "state.json")
    old = _meta("07L000000000002", start="2026-07-02T06:59:59.000+0000")
    later = _meta("07L000000000003")
    client, router, metrics = apexlog_http
    router.get(f"{_TOOLING}/query").mock(return_value=_listing(old, later))
    router.get(_body_path(old)).mock(return_value=httpx.Response(404, text="not found"))
    router.get(_body_path(later)).mock(
        return_value=httpx.Response(200, text="body-of-07L000000000003")
    )
    src = ApexLogSource(
        ApexLogConfig(
            enabled=True, lookback=timedelta(hours=3), download_max_age=timedelta(hours=2)
        ),
        client,
        sm_fields=[],
        metrics=metrics,
        poll_once=True,
    )

    entries = [e async for e in src.events(state, asyncio.Event())]
    fallback, body = entries
    assert json.loads(fallback.line)["Id"] == old.id
    assert fallback.structured_metadata["body_skipped"] == "true"
    assert fallback.structured_metadata["body_skip_reason"] == "download_error"
    assert json.loads(fallback.checkpoint.value) == {"ids": [old.id], "last_ts": old.start_time}
    assert body.line == "body-of-07L000000000003"
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_apexlog_bodies_skipped_total", {"reason": "download_error"}
        )
        == 1.0
    )
    await state.commit(body.checkpoint.key, body.checkpoint.value)
    assert json.loads(await state.load("apexlog")) == {
        "ids": [old.id, later.id],
        "last_ts": later.start_time,
    }


@pytest.mark.asyncio
async def test_user_filter_passed_through(tmp_path) -> None:
    state = FileCheckpointStore(tmp_path / "state.json")
    client = FakeApexClient(pages=[[]])
    src = ApexLogSource(
        ApexLogConfig(enabled=True, users=["a@x.com"]), client, sm_fields=[], poll_once=True
    )
    _ = [e async for e in src.events(state, asyncio.Event())]
    assert client.list_calls[0][1] == ("a@x.com",)


@pytest.mark.asyncio
async def test_boundary_id_deduped_via_stored_window(tmp_path) -> None:
    """A pre-committed checkpoint's id window dedups the re-fetched boundary log.

    The source yields checkpoints but the *pipeline* commits them, so cross-cycle
    dedup is tested by pre-seeding the store (mirroring the eventlog_objects
    tests) and running ONE poll whose page re-returns the boundary log + a new one.
    """
    state = FileCheckpointStore(tmp_path / "state.json")
    tie = "2026-07-02T08:00:00.000+0000"
    known_id = "07L000000000001"
    await state.commit("apexlog", json.dumps({"last_ts": tie, "ids": [known_id]}))
    client = FakeApexClient(
        pages=[[_meta(known_id, start=tie), _meta("07L2", start="2026-07-02T08:00:01.000+0000")]]
    )
    src = ApexLogSource(ApexLogConfig(enabled=True), client, sm_fields=[], poll_once=True)

    entries = [e async for e in src.events(state, asyncio.Event())]
    assert [e.structured_metadata["Id"] for e in entries] == ["07L2"]
    assert client.list_calls[0][0] == tie  # queried from the stored watermark
    assert client.since_id_calls == [known_id]


@pytest.mark.asyncio
async def test_invalid_checkpoint_cursor_replays_tie_without_losing_dedup(
    tmp_path, caplog: pytest.LogCaptureFixture
) -> None:
    state = FileCheckpointStore(tmp_path / "state.json")
    tie = "2026-07-02T08:00:00.000+0000"
    logs = [_meta(f"07L{i:012d}", start=tie) for i in range(_PAGE_LIMIT + 2)]
    logs.append(_meta(f"07L{_PAGE_LIMIT + 2:012d}EAA", start=tie))
    unseen = [logs[-3].id, logs[-1].id]
    known = [m.id for m in logs if m.id not in unseen]
    invalid_id = "07L0000000000000"  # 16 ASCII characters, not a Salesforce Id
    seed = json.dumps({"last_ts": tie, "ids": [*known, invalid_id]})
    await state.commit("apexlog", seed)
    client = TieBoundaryClient(logs)
    src = ApexLogSource(ApexLogConfig(enabled=True), client, sm_fields=[], poll_once=True)

    with caplog.at_level(logging.WARNING, logger="sf2loki.sources.apexlog_source"):
        entries = [e async for e in src.events(state, asyncio.Event())]

    assert client.list_calls[0][0] == tie
    assert client.since_id_calls == ["", logs[_PAGE_LIMIT - 1].id]
    assert [e.structured_metadata["Id"] for e in entries] == unseen
    assert any(record.levelno == logging.WARNING for record in caplog.records)
    assert invalid_id not in caplog.text
    assert await state.load("apexlog") == seed  # only the pipeline commits
    token = entries[-1].checkpoint
    assert json.loads(token.value) == {"last_ts": tie, "ids": [*known, *unseen]}
    await state.commit(token.key, token.value)

    newer = _meta("07L000000010000", start=tie)
    next_client = TieBoundaryClient([*logs, newer])
    restarted = ApexLogSource(
        ApexLogConfig(enabled=True), next_client, sm_fields=[], poll_once=True
    )
    recovered = [e async for e in restarted.events(state, asyncio.Event())]
    assert next_client.since_id_calls == [unseen[-1]]
    assert [e.structured_metadata["Id"] for e in recovered] == [newer.id]


@pytest.mark.asyncio
async def test_disabled_source_emits_nothing(tmp_path) -> None:
    state = FileCheckpointStore(tmp_path / "state.json")
    src = ApexLogSource(
        ApexLogConfig(enabled=False), FakeApexClient(pages=[]), sm_fields=[], poll_once=True
    )
    assert [e async for e in src.events(state, asyncio.Event())] == []


@pytest.mark.asyncio
async def test_throttle_backs_off_without_crashing(tmp_path) -> None:
    state = FileCheckpointStore(tmp_path / "state.json")

    class ThrottleClient(FakeApexClient):
        async def list_logs(self, since, users, page_size, since_id=""):
            raise ApexLogThrottledError("limit exceeded")

    src = ApexLogSource(
        ApexLogConfig(enabled=True), ThrottleClient(pages=[]), sm_fields=[], poll_once=True
    )
    assert [e async for e in src.events(state, asyncio.Event())] == []


# ---------------------------------------------------------------------------
# #39: (StartTime, Id) compound cursor — a full page tied at one StartTime
# must drain completely instead of pinning the watermark forever.


@pytest.mark.asyncio
async def test_full_page_tie_at_one_starttime_drains_completely(tmp_path) -> None:
    """>_PAGE_LIMIT logs sharing one StartTime all drain via the Id tiebreak.

    Before the #39 fix, a page this size at one StartTime would repeat forever
    (the watermark can only advance to a StartTime a full page doesn't exceed)
    and every log past the first _PAGE_LIMIT would be silently dropped forever.
    """
    state = FileCheckpointStore(tmp_path / "state.json")
    tie = "2026-07-02T08:00:00.000+0000"
    # A checkpoint watermark strictly before `tie` (rather than relying on the
    # now-lookback default) keeps this test independent of wall-clock time.
    seed = json.dumps({"last_ts": "2026-07-02T07:00:00.000+0000", "ids": []})
    await state.commit("apexlog", seed)

    total = _PAGE_LIMIT + 50  # spans two listing pages
    all_logs = [_meta(f"07L{i:04d}", start=tie) for i in range(total)]
    client = TieBoundaryClient(all_logs)
    src = ApexLogSource(ApexLogConfig(enabled=True), client, sm_fields=[], poll_once=True)

    entries = [e async for e in src.events(state, asyncio.Event())]

    assert len(entries) == total
    ids = [e.structured_metadata["Id"] for e in entries]
    assert ids == sorted(ids)  # drained in (StartTime, Id) order
    assert len(set(ids)) == total  # every log delivered exactly once, no gaps

    # The listing was continued via the Id tiebreak, not re-fetched blindly.
    assert client.since_id_calls[0] == ""
    assert client.since_id_calls[1] == f"07L{_PAGE_LIMIT - 1:04d}"

    final_ckpt = json.loads(entries[-1].checkpoint.value)
    assert final_ckpt["last_ts"] == tie


@pytest.mark.asyncio
async def test_repeated_full_page_stall_escalates_to_error_and_metric(
    tmp_path, caplog: pytest.LogCaptureFixture
) -> None:
    """A full page that is STILL all-already-seen (tiebreak not progressing)

    is a genuine stall: the first occurrence is a quiet WARNING, a repeat
    escalates to ERROR and increments ``metrics.watermark_stalls`` — this is
    the defense-in-depth alarm for the class of bug #39 fixes, exercised here
    via a backend that (unrealistically) ignores since_id entirely.
    """
    state = FileCheckpointStore(tmp_path / "state.json")
    tie = "2026-07-02T08:00:00.000+0000"
    seeded_ids = [f"07L{i:012d}" for i in range(_PAGE_LIMIT)]
    await state.commit("apexlog", json.dumps({"last_ts": tie, "ids": seeded_ids}))
    stuck_page = [_meta(sid, start=tie) for sid in seeded_ids]

    stop = asyncio.Event()

    class StuckClient(FakeApexClient):
        async def list_logs(self, since, users, page_size, since_id=""):
            self.list_calls.append((since, tuple(users)))
            if len(self.list_calls) >= 2:
                stop.set()
            return list(stuck_page)

    metrics = Metrics()
    cfg = ApexLogConfig(enabled=True, poll_interval=timedelta(seconds=0))
    client = StuckClient(pages=[])
    src = ApexLogSource(cfg, client, sm_fields=[], metrics=metrics, poll_once=False)

    with caplog.at_level(logging.WARNING, logger="sf2loki.sources.apexlog_source"):
        entries = [e async for e in src.events(state, stop)]

    assert entries == []
    levels = [r.levelname for r in caplog.records]
    assert levels.count("WARNING") == 1
    assert levels.count("ERROR") == 1
    assert "consecutive cycles" in caplog.text
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_watermark_stalls_total",
            {"io.m7kni.exporter.collector.name": "apexlog", "object": "apexlog"},
        )
        == 1.0
    )


# ---------------------------------------------------------------------------
# #64: a cycle whose rows are all filtered/sampled out must still commit its
# cursor advance, via a checkpoint_only entry, instead of silently churning.


@pytest.mark.asyncio
async def test_checkpoint_only_emitted_when_all_filtered_out(tmp_path) -> None:
    state = FileCheckpointStore(tmp_path / "state.json")
    client = FakeApexClient(
        pages=[[_meta("07L1"), _meta("07L2", start="2026-07-02T08:00:01.000+0000")]]
    )
    cfg = ApexLogConfig(
        enabled=True,
        transforms=[TransformRule(action="drop_row", match={"Status": "Success"})],
    )
    src = ApexLogSource(cfg, client, sm_fields=[], poll_once=True)

    entries = [e async for e in src.events(state, asyncio.Event())]

    assert len(entries) == 1
    only = entries[0]
    assert only.checkpoint_only is True
    assert only.line == ""
    assert only.checkpoint.key == "apexlog"
    payload = json.loads(only.checkpoint.value)
    assert payload["last_ts"] == "2026-07-02T08:00:01.000+0000"
    assert payload["ids"] == ["07L1", "07L2"]

    # Durable: committing the token advances the persisted watermark, so a
    # restart resumes past the fully-dropped window instead of re-fetching it.
    await state.commit("apexlog", only.checkpoint.value)
    stored = await state.load("apexlog")
    assert stored is not None
    assert json.loads(stored)["last_ts"] == "2026-07-02T08:00:01.000+0000"


@pytest.mark.asyncio
async def test_checkpoint_only_not_emitted_when_nothing_polled(tmp_path) -> None:
    """An empty page (nothing new) must NOT synthesize a spurious checkpoint_only
    entry — only genuine cursor progress with zero real entries does."""
    state = FileCheckpointStore(tmp_path / "state.json")
    client = FakeApexClient(pages=[[]])
    src = ApexLogSource(ApexLogConfig(enabled=True), client, sm_fields=[], poll_once=True)

    entries = [e async for e in src.events(state, asyncio.Event())]
    assert entries == []
