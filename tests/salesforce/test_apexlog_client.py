"""Tests for ApexLogClient — Tooling API ApexLog listing + body download."""

from __future__ import annotations

import asyncio
import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest
import respx

from sf2loki.auth.jwt_auth import AccessToken
from sf2loki.config import ApexLogConfig, SalesforceConfig
from sf2loki.obs.metrics import Metrics
from sf2loki.salesforce.apexlog_client import (
    ApexLogClient,
    ApexLogError,
    ApexLogThrottledError,
)
from sf2loki.sources.apexlog_source import ApexLogSource
from sf2loki.state.file_store import FileCheckpointStore

INSTANCE = "https://x.my.salesforce.com"
TOOLING_QUERY = f"{INSTANCE}/services/data/v60.0/tooling/query"


class FakeTokenProvider:
    def __init__(self) -> None:
        self._invalidated = False

    async def token(self) -> AccessToken:
        val = "tok-refreshed" if self._invalidated else "tok"
        return AccessToken(
            value=val, instance_url=INSTANCE, expires_at=datetime.now(UTC) + timedelta(hours=1)
        )

    async def org_id(self) -> str:
        return "00Dxx"

    def invalidate(self, failed: AccessToken | None = None) -> None:
        self._invalidated = True


def make_cfg() -> SalesforceConfig:
    return SalesforceConfig(
        client_id="cid", username="svc@example.com", private_key="K", api_version="60.0"
    )


def _log_record(log_id: str = "07L000000000001", length: int = 100) -> dict:
    return {
        "Id": log_id,
        "LogUserId": "005u",
        "LogLength": length,
        "Operation": "/services/data/v60.0/tooling/executeAnonymous",
        "Request": "Api",
        "Status": "Success",
        "StartTime": "2026-07-02T08:33:23.000+0000",
        "Application": "Unknown",
        "DurationMilliseconds": 100,
        "Location": "Monitoring",
    }


@pytest.mark.asyncio
@respx.mock
async def test_list_logs_maps_fields_and_no_user_filter() -> None:
    route = respx.get(TOOLING_QUERY).mock(
        return_value=httpx.Response(200, json={"records": [_log_record()], "done": True})
    )
    async with httpx.AsyncClient() as client:
        c = ApexLogClient(make_cfg(), FakeTokenProvider(), client)
        logs = await c.list_logs(since="2026-07-02T00:00:00Z", users=[], page_size=200)

    assert len(logs) == 1
    m = logs[0]
    assert (m.id, m.log_user_id, m.log_length, m.status) == (
        "07L000000000001",
        "005u",
        100,
        "Success",
    )
    assert m.start_time == "2026-07-02T08:33:23.000+0000"
    sent_q = route.calls[0].request.url.params["q"]
    assert "FROM ApexLog" in sent_q
    assert "LogUser.Username" not in sent_q  # empty users -> no filter
    assert "WHERE StartTime >= 2026-07-02T00:00:00.000Z ORDER BY StartTime ASC, Id ASC" in sent_q


@pytest.mark.asyncio
@respx.mock
async def test_list_logs_adds_username_filter() -> None:
    route = respx.get(TOOLING_QUERY).mock(
        return_value=httpx.Response(200, json={"records": [], "done": True})
    )
    async with httpx.AsyncClient() as client:
        c = ApexLogClient(make_cfg(), FakeTokenProvider(), client)
        await c.list_logs(since="2026-07-02T00:00:00Z", users=["a@x.com", "b@x.com"], page_size=200)

    q = route.calls[0].request.url.params["q"]
    assert "LogUser.Username IN ('a@x.com','b@x.com')" in q


@pytest.mark.asyncio
@pytest.mark.parametrize("cursor", ["07L0000000000000", "07L00000000000000", "07L00000000000_"])
@respx.mock
async def test_list_logs_rejects_invalid_cursor_before_request(cursor: str) -> None:
    route = respx.get(TOOLING_QUERY).mock(
        return_value=httpx.Response(200, json={"records": [], "done": True})
    )
    async with httpx.AsyncClient() as client:
        c = ApexLogClient(make_cfg(), FakeTokenProvider(), client)
        with pytest.raises(ApexLogError, match="invalid Id cursor"):
            await c.list_logs(
                since="2026-07-02T00:00:00Z", users=[], page_size=200, since_id=cursor
            )

    assert not route.called


@pytest.mark.asyncio
@pytest.mark.parametrize("cursor", ["07L00000000000A", "07L00000000000AEAQ"])
@respx.mock
async def test_list_logs_preserves_valid_cursor_and_order(cursor: str) -> None:
    route = respx.get(TOOLING_QUERY).mock(
        return_value=httpx.Response(200, json={"records": [], "done": True})
    )
    async with httpx.AsyncClient() as client:
        c = ApexLogClient(make_cfg(), FakeTokenProvider(), client)
        await c.list_logs(
            since="2026-07-02T00:00:00.000+0000", users=[], page_size=200, since_id=cursor
        )

    q = route.calls[0].request.url.params["q"]
    assert (
        f"WHERE (StartTime > 2026-07-02T00:00:00.000Z OR "
        f"(StartTime = 2026-07-02T00:00:00.000Z AND Id > '{cursor}')) "
        "ORDER BY StartTime ASC, Id ASC LIMIT 200"
    ) in q


@pytest.mark.asyncio
@respx.mock
async def test_list_logs_since_id_combines_with_username_filter() -> None:
    route = respx.get(TOOLING_QUERY).mock(
        return_value=httpx.Response(200, json={"records": [], "done": True})
    )
    cursor = "07L00000000000AEAQ"
    username = "reader@example.invalid"
    async with httpx.AsyncClient() as client:
        c = ApexLogClient(make_cfg(), FakeTokenProvider(), client)
        await c.list_logs(
            since="2026-07-02T00:00:00.000+0000", users=[username], page_size=200, since_id=cursor
        )

    q = route.calls[0].request.url.params["q"]
    literal = "2026-07-02T00:00:00.000Z"
    assert (
        f"WHERE (StartTime > {literal} OR (StartTime = {literal} AND Id > '{cursor}')) "
        f"AND LogUser.Username IN ('{username}') ORDER BY StartTime ASC, Id ASC LIMIT 200"
    ) in q


@pytest.mark.asyncio
@respx.mock
async def test_source_drains_tied_pages_through_tooling_api(tmp_path: Path) -> None:
    page_size = 200
    tie = "2026-07-02T08:33:23.000+0000"
    literal = "2026-07-02T08:33:23.000Z"
    ids = [f"07L{i:012d}" for i in range(page_size + 1)]
    state = FileCheckpointStore(tmp_path / "state.json")
    await state.commit("apexlog", json.dumps({"last_ts": tie, "ids": []}))
    ordered_limit = f"ORDER BY StartTime ASC, Id ASC LIMIT {page_size}"
    resume = re.compile(
        rf"\(StartTime > {re.escape(literal)} OR \(StartTime = {re.escape(literal)} "
        rf"AND Id > '([A-Za-z0-9]{{15}})'\)\) {ordered_limit}"
    )
    pages: list[int] = []

    def list_page(request: httpx.Request) -> httpx.Response:
        clause = request.url.params["q"].partition(" WHERE ")[2]
        if not pages:
            assert clause.startswith(f"StartTime >= {literal} ORDER BY ")
        match = resume.fullmatch(clause)
        # Only a strict, ordered cursor unlocks the next slice. Otherwise the
        # tied first page repeats and the source stops without draining it.
        page = ([log_id for log_id in ids if log_id > match[1]] if match else ids)[:page_size]
        pages.append(len(page))
        return httpx.Response(
            200,
            json={
                "records": [_log_record(log_id) | {"StartTime": tie} for log_id in page],
                "done": True,
            },
        )

    def download_body(request: httpx.Request) -> httpx.Response:
        log_id = request.url.path.split("/")[-2]
        assert log_id in ids
        return httpx.Response(200, text=f"DEBUG|{log_id}")

    respx.get(TOOLING_QUERY).mock(side_effect=list_page)
    body_url = re.escape(f"{INSTANCE}/services/data/v60.0/tooling/sobjects/ApexLog/")
    respx.get(url__regex=rf"^{body_url}[A-Za-z0-9]{{15}}/Body$").mock(side_effect=download_body)
    async with httpx.AsyncClient() as client:
        apexlog = ApexLogClient(make_cfg(), FakeTokenProvider(), client)
        source = ApexLogSource(ApexLogConfig(enabled=True), apexlog, sm_fields=[], poll_once=True)
        entries = [entry async for entry in source.events(state, asyncio.Event())]

    assert [entry.structured_metadata["Id"] for entry in entries] == ids
    assert [entry.line for entry in entries] == [f"DEBUG|{log_id}" for log_id in ids]
    assert pages == [page_size, 1]
    checkpoint = json.loads(entries[-1].checkpoint.value)
    assert checkpoint["last_ts"] == tie
    assert checkpoint["ids"][-1] == ids[-1]


@pytest.mark.asyncio
@respx.mock
async def test_list_logs_throttle_raises_apexlog_throttled() -> None:
    respx.get(TOOLING_QUERY).mock(return_value=httpx.Response(403, text="REQUEST_LIMIT_EXCEEDED"))
    async with httpx.AsyncClient() as client:
        c = ApexLogClient(make_cfg(), FakeTokenProvider(), client)
        with pytest.raises(ApexLogThrottledError):
            await c.list_logs(since="2026-07-02T00:00:00Z", users=[], page_size=200)


@pytest.mark.asyncio
@respx.mock
async def test_download_body_returns_text_and_counts_bytes() -> None:
    body = "60.0 APEX_CODE,FINEST\nUSER_DEBUG|hello"
    respx.get(f"{INSTANCE}/services/data/v60.0/tooling/sobjects/ApexLog/07L000000000001/Body").mock(
        return_value=httpx.Response(200, text=body, headers={"content-type": "text/plain"})
    )
    metrics = Metrics()
    async with httpx.AsyncClient() as client:
        c = ApexLogClient(make_cfg(), FakeTokenProvider(), client, metrics=metrics)
        got = await c.download_body("07L000000000001")
    assert got == body


@pytest.mark.asyncio
@respx.mock
async def test_download_body_401_retries_once() -> None:
    url = f"{INSTANCE}/services/data/v60.0/tooling/sobjects/ApexLog/07L000000000001/Body"
    respx.get(url).mock(side_effect=[httpx.Response(401), httpx.Response(200, text="body-ok")])
    async with httpx.AsyncClient() as client:
        c = ApexLogClient(make_cfg(), FakeTokenProvider(), client)
        assert await c.download_body("07L000000000001") == "body-ok"


@pytest.mark.asyncio
@respx.mock
async def test_download_body_retries_server_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    url = f"{INSTANCE}/services/data/v60.0/tooling/sobjects/ApexLog/07L000000000001/Body"
    route = respx.get(url).mock(
        side_effect=[httpx.Response(500), httpx.Response(500), httpx.Response(200, text="body-ok")]
    )
    metrics = Metrics()
    async with httpx.AsyncClient() as client:
        c = ApexLogClient(make_cfg(), FakeTokenProvider(), client, metrics=metrics)
        assert await c.download_body("07L000000000001") == "body-ok"
    assert route.call_count == 3
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_apexlog_download_errors_total", {"reason": "HTTP 500"}
        )
        == 2.0
    )


@pytest.mark.asyncio
@respx.mock
async def test_download_body_error_raises() -> None:
    route = respx.get(
        f"{INSTANCE}/services/data/v60.0/tooling/sobjects/ApexLog/07L000000000001/Body"
    ).mock(return_value=httpx.Response(404, text="not found"))
    async with httpx.AsyncClient() as client:
        c = ApexLogClient(make_cfg(), FakeTokenProvider(), client)
        with pytest.raises(ApexLogError, match="HTTP 404"):
            await c.download_body("07L000000000001")
    assert route.call_count == 1


@pytest.mark.asyncio
@respx.mock
async def test_download_body_retries_read_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    url = f"{INSTANCE}/services/data/v60.0/tooling/sobjects/ApexLog/07L000000000001/Body"
    route = respx.get(url).mock(
        side_effect=[httpx.ReadTimeout("slow"), httpx.Response(200, text="ok")]
    )
    async with httpx.AsyncClient() as client:
        c = ApexLogClient(make_cfg(), FakeTokenProvider(), client)
        assert await c.download_body("07L000000000001") == "ok"
    assert route.call_count == 2


@pytest.mark.asyncio
@respx.mock
async def test_download_body_throttle_raises_without_retry() -> None:
    url = f"{INSTANCE}/services/data/v60.0/tooling/sobjects/ApexLog/07L000000000001/Body"
    route = respx.get(url).mock(return_value=httpx.Response(403, text="REQUEST_LIMIT_EXCEEDED"))
    metrics = Metrics()
    async with httpx.AsyncClient() as client:
        c = ApexLogClient(make_cfg(), FakeTokenProvider(), client, metrics=metrics)
        with pytest.raises(ApexLogThrottledError):
            await c.download_body("07L000000000001")
    assert route.call_count == 1
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_salesforce_api_throttled_total", {"api": "apexlog_body"}
        )
        == 1.0
    )


@pytest.mark.asyncio
@respx.mock
async def test_download_body_transient_budget_is_bounded_and_separate_from_refresh(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    url = f"{INSTANCE}/services/data/v60.0/tooling/sobjects/ApexLog/07L000000000001/Body"
    route = respx.get(url).mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "3"}),
            httpx.Response(401),
            httpx.Response(500),
            httpx.Response(503),
        ]
    )
    async with httpx.AsyncClient() as client:
        c = ApexLogClient(make_cfg(), FakeTokenProvider(), client)
        with pytest.raises(ApexLogError, match="HTTP 503"):
            await c.download_body("07L000000000001")
    assert [call.request.headers["Authorization"] for call in route.calls] == [
        "Bearer tok",
        "Bearer tok",
        "Bearer tok-refreshed",
        "Bearer tok-refreshed",
    ]
    assert sleep.await_count == 2
    assert sleep.await_args_list[0].args == (3.0,)


@pytest.mark.asyncio
@respx.mock
async def test_count_active_traceflags() -> None:
    respx.get(TOOLING_QUERY).mock(
        return_value=httpx.Response(
            200, json={"records": [{"Id": "7tf1"}, {"Id": "7tf2"}], "done": True}
        )
    )
    async with httpx.AsyncClient() as client:
        c = ApexLogClient(make_cfg(), FakeTokenProvider(), client)
        assert await c.count_active_traceflags() == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("record_id", ["../Account", "07L000000000001?a=b", "07L1", ""])
@respx.mock
async def test_record_id_shape_is_required_for_listing_and_download(record_id: str) -> None:
    respx.get(TOOLING_QUERY).mock(
        return_value=httpx.Response(
            200, json={"records": [_log_record(log_id=record_id)], "done": True}
        )
    )
    download = respx.get(url__regex=r".*/Body.*|.*/sobjects/.*").respond(200, text="body")

    async with httpx.AsyncClient() as http:
        client = ApexLogClient(make_cfg(), FakeTokenProvider(), http)
        with pytest.raises(ApexLogError, match="invalid Id"):
            await client.list_logs("2026-07-01T00:00:00Z", [], 10)
        with pytest.raises(ApexLogError, match="invalid Id"):
            await client.download_body(record_id)

    assert not download.called
