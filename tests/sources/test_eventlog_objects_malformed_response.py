"""End-to-end poll recovery at the SOQL HTTP boundary."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest

from sf2loki.auth.jwt_auth import AccessToken
from sf2loki.config import EventLogObjectConfig, EventLogObjectsConfig, SalesforceConfig
from sf2loki.obs.metrics import Metrics
from sf2loki.salesforce.soql_client import SoqlClient
from sf2loki.sources.eventlog_objects_source import EventLogObjectsSource
from sf2loki.state.file_store import FileCheckpointStore


class FakeTokenProvider:
    async def token(self) -> AccessToken:
        return AccessToken(
            value="dummy-token",
            instance_url="https://salesforce.example.com",
            expires_at=datetime.now(UTC) + timedelta(hours=1),
        )

    async def org_id(self) -> str:
        return "dummy-org"

    def invalidate(self) -> None:
        pytest.fail("A malformed 200 must not trigger auth invalidation")


@pytest.mark.asyncio
async def test_malformed_soql_response_recovers_next_poll_from_same_checkpoint(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    key = "eventlog_objects:LoginHistory"
    now = datetime.now(UTC).replace(microsecond=0)
    watermark = (now - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    checkpoint = json.dumps({"last_ts": watermark, "ids": ["old"]})
    store = FileCheckpointStore(tmp_path / "state.json")
    await store.commit(key, checkpoint)

    record = {"Id": "new", "LoginTime": now.strftime("%Y-%m-%dT%H:%M:%SZ")}
    queries: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        queries.append(request.url.params["q"])
        if len(queries) == 1:
            return httpx.Response(
                200, headers={"content-type": "text/html"}, text="<html>synthetic-body-marker"
            )
        return httpx.Response(200, json={"records": [record], "done": True})

    sf_cfg = SalesforceConfig(
        client_id="dummy-client", username="test@example.com", private_key="DUMMYKEY"
    )
    cfg = EventLogObjectsConfig(
        enabled=True,
        objects=[
            EventLogObjectConfig(
                name="LoginHistory", timestamp_field="LoginTime", poll_interval=timedelta(0)
            )
        ],
    )
    metrics = Metrics()
    stop = asyncio.Event()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
        soql = SoqlClient(sf_cfg, FakeTokenProvider(), http, metrics=metrics)
        source = EventLogObjectsSource(cfg, soql, sm_fields=[], metrics=metrics)
        with caplog.at_level(logging.WARNING):
            async with asyncio.timeout(2):
                entries = source.events(store, stop)
                try:
                    entry = await anext(entries)
                finally:
                    stop.set()
                    await entries.aclose()

    assert len(queries) == 2
    assert queries[0] == queries[1]
    assert f"LoginTime > {watermark}" in queries[1]
    assert "Id > 'old'" in queries[1]
    assert json.loads(entry.line)["Id"] == "new"
    assert json.loads(entry.checkpoint.value)["last_ts"] == record["LoginTime"]
    assert await store.load(key) == checkpoint
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_soql_poll_errors_total",
            {"io.m7kni.exporter.collector.name": "eventlog_objects", "object": "LoginHistory"},
        )
        == 1.0
    )
    assert "not JSON" in caplog.text
    assert "synthetic-body-marker" not in caplog.text
