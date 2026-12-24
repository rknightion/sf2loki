"""Tests for `sf2loki backfill` (src/sf2loki/backfill.py).

Mocks both Salesforce (OAuth token mint, SOQL EventLogFile listing, LogFile
CSV download) and Loki (JSON push, for easy body introspection) via respx —
`run_backfill` takes only a `Config`, so it always builds its own real
TokenProvider/EventLogFileClient/LokiSink internally; there is no injection
seam to substitute fakes for.
"""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json
import re
import weakref
from collections.abc import AsyncIterator, Callable
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
import respx
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from pydantic import SecretStr

from sf2loki import backfill as backfill_module
from sf2loki.auth.jwt_auth import TokenProvider
from sf2loki.backfill import parse_backfill_date, run_backfill
from sf2loki.cli import main
from sf2loki.config import AzureStateConfig, Config, ConfigMapStateConfig, StateConfig
from sf2loki.deadletter import iter_dead_letters
from sf2loki.model import Batch
from sf2loki.obs.metrics import Metrics
from sf2loki.salesforce.eventlogfile_client import (
    EventLogFileClient,
    EventLogFileError,
    EventLogFileMeta,
)
from sf2loki.sinks.base import RetryableSinkError
from sf2loki.sinks.loki import sink as sink_module
from sf2loki.sources.eventlogfile_source import EventLogFileSource
from sf2loki.state.file_store import FileCheckpointStore
from sf2loki.state.gcs_store import GcsCheckpointStore
from sf2loki.state.s3_store import S3CheckpointStore

# ---------------------------------------------------------------------------
# Fixtures & constants
# ---------------------------------------------------------------------------

LOGIN_URL = "https://login.salesforce.com"
INSTANCE_URL = "https://myorg.my.salesforce.com"
TOKEN_ENDPOINT = f"{LOGIN_URL}/services/oauth2/token"
USERINFO_URL = f"{INSTANCE_URL}/services/oauth2/userinfo"
QUERY_URL = f"{INSTANCE_URL}/services/data/v60.0/query"
LOKI_URL = "http://loki:3100/loki/api/v1/push"


@pytest.fixture()
def rsa_private_key() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture()
def private_key_pem(rsa_private_key: rsa.RSAPrivateKey) -> str:
    return rsa_private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode()


def _deep_merge(base: dict[str, object], override: dict[str, object]) -> dict[str, object]:
    merged = dict(base)
    for key, value in override.items():
        existing = merged.get(key)
        if isinstance(value, dict) and isinstance(existing, dict):
            merged[key] = _deep_merge(existing, value)
        else:
            merged[key] = value
    return merged


def _make_cfg(tmp_path, private_key_pem: str, **overrides: object) -> Config:
    base: dict[str, object] = {
        "salesforce": {
            "login_url": LOGIN_URL,
            "client_id": "cid",
            "username": "svc@example.com",
            "private_key": SecretStr(private_key_pem),
            "api_version": "60.0",
        },
        "sink": {
            "loki": {
                "url": LOKI_URL,
                "encoding": "json",
                "compression": "none",
            }
        },
        "sources": {
            "eventlogfile": {
                "enabled": True,
                "event_types": ["Login"],
            }
        },
        "state": {"file": {"path": tmp_path / "state.json"}},
    }
    merged = _deep_merge(base, overrides)
    return Config(**merged)


def _mock_token() -> respx.Route:
    respx.post(TOKEN_ENDPOINT).mock(
        return_value=httpx.Response(200, json={"access_token": "tok", "instance_url": INSTANCE_URL})
    )
    return respx.get(USERINFO_URL).mock(
        return_value=httpx.Response(200, json={"organization_id": "synthetic-org-a"})
    )


def _created(days_ago: float, base: datetime | None = None) -> str:
    """A Salesforce-style CreatedDate literal `days_ago` before *base* (default: a
    fixed anchor so tests are deterministic)."""
    anchor = base or datetime(2026, 6, 15, tzinfo=UTC)
    dt = anchor - timedelta(days=days_ago)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.000+0000")


def _record_id(name: str) -> str:
    """A 15-character EventLogFile record Id carrying a readable *name*."""
    if len(name) == 15 and name.startswith("0AT"):
        return name
    return "0AT" + name.replace("-", "x").rjust(12, "0")


def _file(id: str, event_type: str, created_date: str) -> EventLogFileMeta:
    return EventLogFileMeta(
        id=_record_id(id),
        event_type=event_type,
        interval="Daily",
        log_date=created_date,
        created_date=created_date,
        sequence=1,
        length=100,
    )


def _parse_created_for_test(value: str) -> datetime:
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%f%z")


def _mock_list_files(
    files_by_type: dict[str, list[EventLogFileMeta]], *, max_calls: int | None = None
) -> list[httpx.Request]:
    """Register the SOQL listing responder; returns the list of captured requests."""
    captured: list[httpx.Request] = []

    def responder(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        assert max_calls is None or len(captured) <= max_calls, "listing failed to make progress"
        q = parse_qs(urlparse(str(request.url)).query)["q"][0]
        if "GROUP BY EventType" in q:
            types = sorted(files_by_type.keys())
            return httpx.Response(
                200, json={"records": [{"EventType": t} for t in types], "done": True}
            )
        et_match = re.search(r"EventType='([^']+)'", q)
        since_match = re.search(r"CreatedDate >= (\S+) ", q)
        limit_match = re.search(r"LIMIT (\d+)", q)
        event_type = et_match.group(1) if et_match else ""
        candidates = list(files_by_type.get(event_type, []))
        if since_match:
            # Retain the existing rejection of Z as a date/time separator.
            since_dt = datetime.fromisoformat(
                since_match.group(1).replace("Z", "+00:00")  # noqa: FURB162
            )
            candidates = [
                f for f in candidates if _parse_created_for_test(f.created_date) >= since_dt
            ]
        candidates.sort(key=lambda f: (_parse_created_for_test(f.created_date), f.id))
        if limit_match:
            candidates = candidates[: int(limit_match.group(1))]
        records = [
            {
                "Id": f.id,
                "EventType": f.event_type,
                "Interval": f.interval,
                "LogDate": f.log_date,
                "CreatedDate": f.created_date,
                "LogFileLength": f.length,
                "Sequence": f.sequence,
            }
            for f in candidates
        ]
        return httpx.Response(200, json={"records": records, "done": True})

    respx.get(QUERY_URL).mock(side_effect=responder)
    return captured


def _logfile_url(file_id: str) -> str:
    return f"{INSTANCE_URL}/services/data/v60.0/sobjects/EventLogFile/{file_id}/LogFile"


def _mock_downloads(csv_by_id: dict[str, str]) -> dict[str, int]:
    """Register a download route per file id; returns a live id->call-count dict."""
    call_counts: dict[str, int] = dict.fromkeys(csv_by_id, 0)

    def make_responder(file_id: str) -> Callable[[httpx.Request], httpx.Response]:
        def responder(request: httpx.Request) -> httpx.Response:
            call_counts[file_id] += 1
            return httpx.Response(200, text=csv_by_id[file_id])

        return responder

    for file_id in csv_by_id:
        respx.get(_logfile_url(_record_id(file_id))).mock(side_effect=make_responder(file_id))
    return call_counts


def _decode_pushes(route: respx.Route) -> list[dict[str, object]]:
    """Decode every JSON push body sent to the mocked Loki route, in call order."""
    return [json.loads(call.request.content) for call in route.calls]


def _all_values(bodies: list[dict[str, object]]) -> list[list[object]]:
    """Flatten every (stream, values) row across all push bodies, in order sent."""
    out: list[list[object]] = []
    for body in bodies:
        streams = body["streams"]
        assert isinstance(streams, list)
        for stream in streams:
            out.extend(stream["values"])
    return out


def _row_label(line: str) -> str:
    """route_fields() renders the log line as canonical JSON of the whole row;
    pull out the ``ROW`` test column for label assertions."""
    label = json.loads(line)["ROW"]
    assert isinstance(label, str)
    return label


CSV_HEADER = "TIMESTAMP_DERIVED,ROW\r\n"


def _csv(rows: list[tuple[str, str]]) -> str:
    """rows: list of (TIMESTAMP_DERIVED value, ROW label)."""
    body = CSV_HEADER
    for ts, label in rows:
        body += f"{ts},{label}\r\n"
    return body


# TIMESTAMP_DERIVED uses the ELF compact form (see shaping._parse_ts_value).
def _ts(days_ago: float, base: datetime | None = None) -> str:
    anchor = base or datetime(2026, 6, 15, tzinfo=UTC)
    dt = anchor - timedelta(days=days_ago)
    return dt.strftime("%Y%m%d%H%M%S.000")


# ---------------------------------------------------------------------------
# parse_backfill_date (unchanged skeleton behavior — smoke test only)
# ---------------------------------------------------------------------------


def test_parse_backfill_date_returns_utc_midnight() -> None:
    dt = parse_backfill_date("2026-06-01")
    assert dt == datetime(2026, 6, 1, tzinfo=UTC)


def test_parse_backfill_date_rejects_bad_format() -> None:
    with pytest.raises(ValueError, match="invalid date"):
        parse_backfill_date("06/01/2026")


# ---------------------------------------------------------------------------
# Ordering: oldest -> newest, within a file and across files
# ---------------------------------------------------------------------------


@respx.mock
async def test_rows_pushed_oldest_to_newest_within_a_file(tmp_path, private_key_pem: str) -> None:
    """CSV rows arrive out of order; the label-mode strategy sorts by true event time."""
    cfg = _make_cfg(tmp_path, private_key_pem)
    _mock_token()
    f1 = _file("f1", "Login", _created(1))
    _mock_list_files({"Login": [f1]})
    csv = _csv([(_ts(0.5), "third"), (_ts(0.9), "first"), (_ts(0.7), "second")])
    _mock_downloads({"f1": csv})
    route = respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=2,
    )

    assert code == 0
    values = _all_values(_decode_pushes(route))
    labels_in_order = [_row_label(v[1]) for v in values]  # type: ignore[arg-type]
    assert labels_in_order == ["first", "second", "third"]
    timestamps = [int(v[0]) for v in values]
    assert timestamps == sorted(timestamps)


@respx.mock
async def test_files_pushed_oldest_file_first(tmp_path, private_key_pem: str) -> None:
    """Files are listed oldest CreatedDate first, and pushed (as separate batches,
    one per file) in that order."""
    cfg = _make_cfg(tmp_path, private_key_pem)
    _mock_token()
    older = _file("older", "Login", _created(2))
    newer = _file("newer", "Login", _created(1))
    _mock_list_files({"Login": [newer, older]})  # deliberately out of order in the fixture
    _mock_downloads(
        {
            "older": _csv([(_ts(2), "old-row")]),
            "newer": _csv([(_ts(1), "new-row")]),
        }
    )
    route = respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=2,
    )

    assert code == 0
    bodies = _decode_pushes(route)
    assert len(bodies) == 2
    first_labels = [_row_label(v[1]) for v in bodies[0]["streams"][0]["values"]]  # type: ignore[index]
    second_labels = [_row_label(v[1]) for v in bodies[1]["streams"][0]["values"]]  # type: ignore[index]
    assert first_labels == ["old-row"]
    assert second_labels == ["new-row"]


class _TrackedRow(dict[str, str]):
    """A CSV row whose lifetime can be observed without retaining it."""


@pytest.mark.parametrize("concurrency", [1, 2])
@respx.mock
async def test_slow_push_bounds_download_lookahead_and_row_retention(
    tmp_path, private_key_pem: str, monkeypatch: pytest.MonkeyPatch, concurrency: int
) -> None:
    cfg = _make_cfg(
        tmp_path, private_key_pem, sink={"loki": {"batch": {"max_entries": 3, "max_bytes": 200}}}
    )
    _mock_token()
    files = [_file(f"f{i:02}", "Login", _created(1)) for i in range(12)]
    _mock_list_files({"Login": files})
    yielded: dict[str, list[weakref.ReferenceType[_TrackedRow]]] = {}
    oversized = "x" * 65_536
    first_packets = ["a", "b", "c", oversized, "x" * 120, "y" * 120, "d"]

    async def download(
        _client: EventLogFileClient, file_meta: EventLogFileMeta
    ) -> AsyncIterator[dict[str, str]]:
        refs = yielded[file_meta.id] = []
        packets = first_packets if file_meta == files[0] else [file_meta.id]
        for packet in packets:
            row = _TrackedRow(ROW=packet)
            refs.append(weakref.ref(row))
            yield row

    pushes: list[list[str]] = []
    before_first_push_finishes: tuple[int, int] | None = None
    live_rows_during_pushes: list[int] = []
    retained_first_file_rows: list[int] = []
    state_path = tmp_path / "state-backfill.json"

    async def push(_sink: sink_module.LokiSink, batch: Batch) -> None:
        nonlocal before_first_push_finishes
        packets = [_row_label(entry.line) for entry in batch.entries]
        if not pushes:
            # Suspend the sink while immediately runnable downloads get a turn.
            gate = asyncio.Event()
            asyncio.get_running_loop().call_soon(gate.set)
            await gate.wait()
            before_first_push_finishes = (len(yielded), len(yielded[files[0].id]))
        live_rows_during_pushes.append(
            sum(ref() is not None for refs in yielded.values() for ref in refs)
        )
        if packets == [files[1].id]:
            retained_first_file_rows.append(sum(ref() is not None for ref in yielded[files[0].id]))
            saved = json.loads(state_path.read_text())
            assert json.loads(saved["backfill:Daily:Login"])["done_ids"] == [files[0].id]
        elif not retained_first_file_rows:
            assert not state_path.exists()
        pushes.append(packets)
        assert len(batch.entries) <= 3
        assert sum(len(e.line.encode("utf-8")) for e in batch.entries) <= 200 or packets == [
            oversized
        ]

    monkeypatch.setattr(EventLogFileClient, "download", download)
    monkeypatch.setattr(sink_module.LokiSink, "push", push)
    assert (
        await run_backfill(
            cfg,
            since=datetime(2026, 6, 1, tzinfo=UTC),
            until=None,
            event_types=None,
            interval="Daily",
            ingest_timestamps=False,
            concurrency=concurrency,
        )
        == 0
    )

    assert before_first_push_finishes is not None
    files_ahead, rows_yielded = before_first_push_finishes
    assert files_ahead == concurrency
    assert 0 < rows_yielded < len(first_packets)
    assert max(live_rows_during_pushes) <= concurrency + 1
    assert retained_first_file_rows == [0]
    assert pushes == [
        ["a", "b", "c"],
        [oversized],
        first_packets[4:5],
        first_packets[5:7],
        *[[file.id] for file in files[1:]],
    ]


@pytest.mark.parametrize("interruption", ["retry_exhaustion", "cancel", "parse_error"])
@respx.mock
async def test_interrupted_file_closes_prefetch_without_committing(
    tmp_path, private_key_pem: str, monkeypatch: pytest.MonkeyPatch, interruption: str
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem, sink={"loki": {"batch": {"max_entries": 1}}})
    _mock_token()
    files = [_file(f"f{i}", "Login", _created(1)) for i in range(4)]
    _mock_list_files({"Login": files})
    streaming: set[str] = set()
    closed: set[str] = set()
    pending_fetch_started = asyncio.Event()

    async def download(
        _client: EventLogFileClient, file_meta: EventLogFileMeta
    ) -> AsyncIterator[dict[str, str]]:
        file_id = file_meta.id
        streaming.add(file_id)
        try:
            if file_id == _record_id("f2"):
                pending_fetch_started.set()
                await asyncio.Event().wait()
            yield {"ROW": file_id}
            if file_id == _record_id("f0") and interruption == "parse_error":
                raise EventLogFileError("synthetic late CSV parse failure")
            yield {"ROW": f"{file_id}-second"}
        finally:
            if file_id == _record_id("f2"):
                # Cancellation must settle the in-flight download, not merely signal it.
                gate = asyncio.Event()
                asyncio.get_running_loop().call_soon(gate.set)
                await gate.wait()
            closed.add(file_id)

    attempts: list[str] = []
    closed_during_push: list[set[str]] = []

    async def push(_sink: sink_module.LokiSink, batch: Batch) -> None:
        await pending_fetch_started.wait()
        attempts.extend(_row_label(entry.line) for entry in batch.entries)
        closed_during_push.append(closed.copy())
        if interruption == "retry_exhaustion":
            raise RetryableSinkError("synthetic outage")
        if interruption == "cancel":
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.Event().wait()

    monkeypatch.setattr(EventLogFileClient, "download", download)
    monkeypatch.setattr(sink_module.LokiSink, "push", push)
    monkeypatch.setattr(backfill_module, "_RETRY_BACKOFF_BASE", 0.0)
    run = asyncio.create_task(
        run_backfill(
            cfg,
            since=datetime(2026, 6, 1, tzinfo=UTC),
            until=None,
            event_types=None,
            interval="Daily",
            ingest_timestamps=False,
            concurrency=3,
        )
    )
    async with asyncio.timeout(5):
        if interruption == "cancel":
            with pytest.raises(asyncio.CancelledError):
                await run
        else:
            assert await run == (1 if interruption == "retry_exhaustion" else 0)

    expected_attempts = (
        backfill_module._MAX_CONSECUTIVE_PUSH_FAILURES if interruption == "retry_exhaustion" else 1
    )
    assert attempts == [_record_id("f0")] * expected_attempts
    assert not any(closed_during_push)
    assert streaming == closed == {_record_id("f0"), _record_id("f1"), _record_id("f2")}
    assert not (tmp_path / "state-backfill.json").exists()


@respx.mock
async def test_empty_and_filtered_files_do_not_advance_checkpoint(
    tmp_path, private_key_pem: str
) -> None:
    cfg = _make_cfg(
        tmp_path,
        private_key_pem,
        sources={
            "eventlogfile": {"transforms": [{"action": "drop_row", "match": {"ROW": "drop"}}]}
        },
    )
    _mock_token()
    files = [_file(file_id, "Login", _created(1)) for file_id in ["a", "b", "c", "d"]]
    _mock_list_files({"Login": files})
    _mock_downloads(
        {
            "a": CSV_HEADER,
            "b": _csv([(_ts(1), "drop")]),
            "c": _csv([(_ts(1), "keep")]),
            "d": CSV_HEADER,
        }
    )
    route = respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    assert (
        await run_backfill(
            cfg,
            since=datetime(2026, 6, 1, tzinfo=UTC),
            until=None,
            event_types=None,
            interval="Daily",
            ingest_timestamps=False,
            concurrency=2,
        )
        == 0
    )

    values = _all_values(_decode_pushes(route))
    assert [_row_label(value[1]) for value in values] == ["keep"]  # type: ignore[arg-type]
    saved = json.loads((tmp_path / "state-backfill.json").read_text())
    assert json.loads(saved["backfill:Daily:Login"]) == {
        "last_created": files[2].created_date,
        "done_ids": [_record_id("c")],
    }


# ---------------------------------------------------------------------------
# Backfill label vs --ingest-timestamps
# ---------------------------------------------------------------------------


@respx.mock
async def test_default_strategy_adds_backfill_label_and_true_timestamps(
    tmp_path, private_key_pem: str
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem, salesforce={"environment": "sandbox"})
    userinfo = _mock_token()
    f1 = _file("f1", "Login", _created(1))
    _mock_list_files({"Login": [f1]})
    row_ts = _ts(1)
    _mock_downloads({"f1": _csv([(row_ts, "row")])})
    route = respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )

    assert code == 0
    body = _decode_pushes(route)[0]
    stream = body["streams"][0]  # type: ignore[index]
    assert stream["stream"] == {  # type: ignore[index]
        "job": "sf2loki",
        "service_name": "sf2loki",
        "environment": "sandbox",
        "sf_org_id": "synthetic-org-a",
        "source": "eventlogfile",
        "event_type": "Login",
        "backfill": "true",
    }
    assert userinfo.call_count == 1
    pushed_ts_ns = int(stream["values"][0][0])  # type: ignore[index]
    expected = datetime.strptime(row_ts, "%Y%m%d%H%M%S.%f").replace(tzinfo=UTC)
    assert abs(pushed_ts_ns - int(expected.timestamp() * 1_000_000_000)) < 1_000_000_000


@respx.mock
async def test_ingest_timestamps_mode_preserves_event_time_no_backfill_label_monotonic(
    tmp_path, private_key_pem: str
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem, salesforce={"environment": "sandbox"})
    _mock_token()
    f1 = _file("f1", "Login", _created(1))
    _mock_list_files({"Login": [f1]})
    # Rows deliberately out of true-time order; ingest-timestamps mode ignores
    # that and just ticks forward in emission order.
    _mock_downloads({"f1": _csv([(_ts(0.9), "a"), (_ts(0.5), "b")])})
    route = respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    before = datetime.now(UTC)
    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=True,
        concurrency=1,
    )
    after = datetime.now(UTC)

    assert code == 0
    body = _decode_pushes(route)[0]
    stream = body["streams"][0]  # type: ignore[index]
    assert stream["stream"] == {  # type: ignore[index]
        "job": "sf2loki",
        "service_name": "sf2loki",
        "environment": "sandbox",
        "sf_org_id": "synthetic-org-a",
        "source": "eventlogfile",
        "event_type": "Login",
    }
    values = stream["values"]  # type: ignore[index]
    ts_values = [int(v[0]) for v in values]
    assert ts_values == sorted(ts_values)
    assert len(set(ts_values)) == len(ts_values)  # strictly increasing, no ties
    for ts_ns in ts_values:
        ts_dt = datetime.fromtimestamp(ts_ns / 1_000_000_000, tz=UTC)
        assert before - timedelta(seconds=5) <= ts_dt <= after + timedelta(seconds=5)
    event_times = [v[2]["event_time"] for v in values]
    assert event_times[0] != event_times[1]


@respx.mock
@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [100, 0], ids=["bounded", "disabled"])
async def test_promoted_column_overflow_keeps_first_values_across_backfill_files(
    tmp_path: Path, private_key_pem: str, limit: int
) -> None:
    cfg = _make_cfg(
        tmp_path,
        private_key_pem,
        sources={
            "label_value_limit": limit,
            "eventlogfile": {"event_types": [{"name": "Login", "labels": ["ROW"]}]},
        },
    )
    _mock_token()
    _mock_list_files(
        {"Login": [_file("first", "Login", _created(3)), _file("second", "Login", _created(2))]}
    )
    first_values = [f"value-{i}" for i in range(101)]
    _mock_downloads(
        {
            "first": _csv([(_ts(3), value) for value in first_values]),
            "second": _csv([(_ts(2), first_values[0])]),
        }
    )
    push = respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    code = await run_backfill(
        cfg,
        since=_parse_created_for_test(_created(4)),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=2,
    )

    assert code == 0
    promoted = []
    demoted = []
    for body in _decode_pushes(push):
        streams = body["streams"]
        assert isinstance(streams, list)
        for stream in streams:
            labels = stream["stream"]
            assert (labels["source"], labels["event_type"], labels["backfill"]) == (
                "eventlogfile",
                "Login",
                "true",
            )
            for _, line, metadata in stream["values"]:
                value = _row_label(line)
                if "ROW" in labels:
                    assert labels["ROW"] == value
                    promoted.append(value)
                else:
                    assert metadata["ROW"] == value
                    demoted.append(value)
    if limit:
        assert sorted(promoted) == sorted([*first_values[:-1], first_values[0]])
        assert demoted == [first_values[-1]]
    else:
        assert sorted(promoted) == sorted([*first_values, first_values[0]])
        assert demoted == []


# ---------------------------------------------------------------------------
# Static labels from cfg.sink.loki.labels
# ---------------------------------------------------------------------------


@respx.mock
async def test_static_sink_labels_are_merged_onto_every_stream(
    tmp_path, private_key_pem: str
) -> None:
    cfg = _make_cfg(
        tmp_path,
        private_key_pem,
        sink={"loki": {"labels": {"service_name": "salesforce", "environment": "bf-test"}}},
    )
    _mock_token()
    f1 = _file("f1", "Login", _created(1))
    _mock_list_files({"Login": [f1]})
    _mock_downloads({"f1": _csv([(_ts(1), "row")])})
    route = respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )

    assert code == 0
    body = _decode_pushes(route)[0]
    assert body["streams"][0]["stream"] == {  # type: ignore[index]
        "job": "sf2loki",
        "service_name": "salesforce",
        "environment": "bf-test",
        "sf_org_id": "synthetic-org-a",
        "source": "eventlogfile",
        "event_type": "Login",
        "backfill": "true",
    }


@respx.mock
async def test_named_orgs_push_to_distinct_streams(tmp_path, private_key_pem: str) -> None:
    cfg = _make_cfg(
        tmp_path, private_key_pem, sink={"loki": {"labels": {"service_name": "salesforce"}}}
    )
    userinfo = _mock_token()
    userinfo.side_effect = [
        httpx.Response(200, json={"organization_id": "synthetic-org-a"}),
        httpx.Response(200, json={"organization_id": "synthetic-org-b"}),
    ]
    _mock_list_files({"Login": [_file("f1", "Login", _created(1))]})
    _mock_downloads({"f1": _csv([(_ts(1), "row")])})
    route = respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    for name in ("a", "b"):
        assert (
            await run_backfill(
                cfg,
                since=datetime(2026, 6, 1, tzinfo=UTC),
                until=None,
                event_types=["Login"],
                interval="Daily",
                ingest_timestamps=False,
                concurrency=1,
                org_name=name,
            )
            == 0
        )

    assert [body["streams"][0]["stream"] for body in _decode_pushes(route)] == [  # type: ignore[index]
        {
            "job": "sf2loki",
            "service_name": "salesforce",
            "environment": "production",
            "sf_org_id": f"synthetic-org-{name}",
            "org": name,
            "source": "eventlogfile",
            "event_type": "Login",
            "backfill": "true",
        }
        for name in ("a", "b")
    ]
    assert userinfo.call_count == 2


@pytest.mark.parametrize(
    ("status", "body"),
    [(403, "synthetic response body"), (200, "{}"), (200, '{"organization_id": ""}')],
)
@respx.mock
async def test_failed_userinfo_aborts_before_listing_or_push(
    tmp_path, private_key_pem: str, capsys: pytest.CaptureFixture[str], status: int, body: str
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem)
    userinfo = _mock_token()
    userinfo.return_value = httpx.Response(status, text=body)
    listings = _mock_list_files({"Login": [_file("f1", "Login", _created(1))]})
    _mock_downloads({"f1": _csv([(_ts(1), "row")])})
    route = respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )

    assert code == 1
    err = capsys.readouterr().err
    assert "could not resolve the Salesforce org ID" in err
    assert body not in err
    assert userinfo.call_count == 1
    assert not listings
    assert not route.called


# ---------------------------------------------------------------------------
# Resume from checkpoint + separate state file
# ---------------------------------------------------------------------------


@respx.mock
async def test_resume_skips_already_done_files_and_uses_separate_state_file(
    tmp_path, private_key_pem: str
) -> None:
    state_path = tmp_path / "state.json"
    state_path.write_text('{"eventlogfile:Login": "sentinel-daemon-checkpoint"}')
    cfg = _make_cfg(tmp_path, private_key_pem)
    _mock_token()
    older = _file("older", "Login", _created(2))
    newer = _file("newer", "Login", _created(1))
    _mock_list_files({"Login": [older, newer]})
    download_calls = _mock_downloads(
        {
            "older": _csv([(_ts(2), "old-row")]),
            "newer": _csv([(_ts(1), "new-row")]),
        }
    )
    respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    since = datetime(2026, 6, 1, tzinfo=UTC)
    code1 = await run_backfill(
        cfg,
        since=since,
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=2,
    )
    assert code1 == 0
    assert download_calls == {"older": 1, "newer": 1}

    # A second run against the SAME config/state must not re-download either file.
    code2 = await run_backfill(
        cfg,
        since=since,
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=2,
    )
    assert code2 == 0
    assert download_calls == {"older": 1, "newer": 1}

    # The daemon's own state file (separate, sibling path) is completely untouched.
    assert state_path.read_text() == '{"eventlogfile:Login": "sentinel-daemon-checkpoint"}'
    backfill_state_path = tmp_path / "state-backfill.json"
    assert backfill_state_path.exists()
    saved = json.loads(json.loads(backfill_state_path.read_text())["backfill:Daily:Login"])
    assert saved["last_created"] == newer.created_date
    assert saved["done_ids"] == [_record_id("newer")]


@pytest.mark.parametrize(
    ("raw", "query_since", "rows"),
    [
        ("{not json", "2026-06-01T00:00:00.000Z", ["older", "newer"]),
        (
            '{"last_created": "invalid-watermark-marker", "done_ids": ["0AT0000000older"]}',
            "2026-06-01T00:00:00.000Z",
            ["older", "newer"],
        ),
        ("2026-06-14T00:00:00Z", "2026-06-14T00:00:00.000Z", ["newer"]),
    ],
    ids=["invalid-json", "invalid-watermark", "bare-timestamp"],
)
@respx.mock
async def test_backfill_guards_stored_checkpoint(
    tmp_path,
    private_key_pem: str,
    capsys: pytest.CaptureFixture[str],
    raw: str,
    query_since: str,
    rows: list[str],
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem)
    state_path = tmp_path / "state-backfill.json"
    store = FileCheckpointStore(state_path)
    key = "backfill:Daily:Login"
    await store.commit(key, raw)
    store.close()
    _mock_token()
    older = _file("older", "Login", _created(2))
    newer = _file("newer", "Login", _created(1))
    queries = _mock_list_files({"Login": [older, newer]})
    _mock_downloads({"older": _csv([(_ts(2), "older")]), "newer": _csv([(_ts(1), "newer")])})
    push = respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )

    assert code == 0
    (query,) = queries
    assert f"CreatedDate >= {query_since} " in query.url.params["q"]
    assert [_row_label(str(entry[1])) for entry in _all_values(_decode_pushes(push))] == rows
    saved = await FileCheckpointStore(state_path).load(key)
    assert saved is not None
    assert json.loads(saved) == {"last_created": newer.created_date, "done_ids": [newer.id]}
    warning = capsys.readouterr().err
    if len(rows) == 2:
        assert key in warning and "--since" in warning
    else:
        assert key not in warning
    assert raw not in warning
    assert "invalid-watermark-marker" not in warning


@respx.mock
async def test_resume_reprocesses_new_file_at_same_created_date_boundary(
    tmp_path, private_key_pem: str
) -> None:
    """A file id NOT in done_ids, even at the exact watermark CreatedDate, must
    still be processed (e.g. a late-arriving sibling file)."""
    cfg = _make_cfg(tmp_path, private_key_pem)
    _mock_token()
    boundary_created = _created(1)
    f1 = _file("f1", "Login", boundary_created)
    _mock_list_files({"Login": [f1]})
    download_calls = _mock_downloads({"f1": _csv([(_ts(1), "row1")])})
    respx.post(LOKI_URL).mock(return_value=httpx.Response(204))
    since = datetime(2026, 6, 1, tzinfo=UTC)
    await run_backfill(
        cfg,
        since=since,
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )
    assert download_calls == {"f1": 1}

    # A sibling file lands later at the SAME CreatedDate boundary.
    f2 = _file("f2", "Login", boundary_created)
    _mock_list_files({"Login": [f1, f2]})
    download_calls2 = _mock_downloads(
        {"f1": _csv([(_ts(1), "row1")]), "f2": _csv([(_ts(1), "row2")])}
    )

    await run_backfill(
        cfg,
        since=since,
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )
    assert download_calls2["f2"] == 1
    assert download_calls2["f1"] == 0  # f1 already in done_ids at this boundary


# ---------------------------------------------------------------------------
# Pagination: the backfill window can exceed one SOQL LIMIT page
# ---------------------------------------------------------------------------


@respx.mock
async def test_pages_through_multiple_listing_pages(tmp_path, private_key_pem: str) -> None:
    # page_size=1 is a genuinely unsolvable degenerate case for ANY inclusive
    # (>=) + client-side-dedup listing scheme: a single already-done file at
    # the boundary fills the whole page forever. page_size=2 (< the 3 total
    # files) still forces multiple listing pages without that pathology.
    cfg = _make_cfg(
        tmp_path,
        private_key_pem,
        sources={"eventlogfile": {"enabled": True, "event_types": ["Login"], "page_size": 2}},
    )
    _mock_token()
    f1 = _file("f1", "Login", _created(3))
    f2 = _file("f2", "Login", _created(2))
    f3 = _file("f3", "Login", _created(1))
    requests = _mock_list_files({"Login": [f1, f2, f3]})
    download_calls = _mock_downloads(
        {
            "f1": _csv([(_ts(3), "r1")]),
            "f2": _csv([(_ts(2), "r2")]),
            "f3": _csv([(_ts(1), "r3")]),
        }
    )
    respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )

    assert code == 0
    assert download_calls == {"f1": 1, "f2": 1, "f3": 1}
    # 3 files with page_size=1 needs at least 3 listing calls (one per page) plus
    # the final short/empty page that signals exhaustion.
    assert len(requests) >= 3


# ---------------------------------------------------------------------------
# --until cutoff
# ---------------------------------------------------------------------------


@respx.mock
async def test_until_excludes_files_created_on_or_after_cutoff(
    tmp_path, private_key_pem: str
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem)
    _mock_token()
    in_window = _file("in", "Login", _created(5))
    out_of_window = _file("out", "Login", _created(1))
    _mock_list_files({"Login": [in_window, out_of_window]})
    download_calls = _mock_downloads({"in": _csv([(_ts(5), "r")]), "out": _csv([(_ts(1), "r")])})
    respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=datetime(2026, 6, 15, tzinfo=UTC) - timedelta(days=3),
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )

    assert code == 0
    assert download_calls == {"in": 1, "out": 0}


# ---------------------------------------------------------------------------
# Retention / OOO guard warnings
# ---------------------------------------------------------------------------


@respx.mock
async def test_warns_when_since_beyond_elf_retention(
    tmp_path, private_key_pem: str, capsys: pytest.CaptureFixture[str]
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem)
    _mock_token()
    _mock_list_files({"Login": []})
    respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    code = await run_backfill(
        cfg,
        since=datetime.now(UTC) - timedelta(days=45),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=True,
        concurrency=1,
    )

    assert code == 0
    err = capsys.readouterr().err
    assert "beyond ELF retention" in err


@respx.mock
async def test_warns_about_loki_ooo_window_in_label_mode_only(
    tmp_path, private_key_pem: str, capsys: pytest.CaptureFixture[str]
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem)
    _mock_token()
    _mock_list_files({"Login": []})
    respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    since = datetime.now(UTC) - timedelta(days=10)

    code = await run_backfill(
        cfg,
        since=since,
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )
    assert code == 0
    err = capsys.readouterr().err
    assert "reject_old_samples_max_age" in err

    code = await run_backfill(
        cfg,
        since=since,
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=True,
        concurrency=1,
    )
    assert code == 0
    err = capsys.readouterr().err
    assert "reject_old_samples_max_age" not in err


# ---------------------------------------------------------------------------
# Permanent Loki errors: rows counted dropped, run continues
# ---------------------------------------------------------------------------


@respx.mock
async def test_permanent_sink_error_counts_rows_dropped_and_continues(
    tmp_path, private_key_pem: str, capsys: pytest.CaptureFixture[str]
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem)
    _mock_token()
    f1 = _file("f1", "Login", _created(1))
    _mock_list_files({"Login": [f1]})
    # Exactly one row -> one entry -> an unsplittable single-entry batch, so a
    # 400 propagates as PermanentSinkError straight to our layer.
    _mock_downloads({"f1": _csv([(_ts(1), "row")])})
    respx.post(LOKI_URL).mock(return_value=httpx.Response(400, text="bad request"))

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )

    assert code == 0
    out = capsys.readouterr().out
    assert "rows_dropped=1" in out
    assert "rows_pushed=0" in out


@pytest.mark.parametrize(
    ("max_line_bytes", "truncated"),
    [(262144, False), (32, True)],
    ids=["plain-400", "capped-line-400"],
)
@respx.mock
async def test_rejected_batch_is_captured_to_dead_letter_before_checkpoint_advances(
    tmp_path: Path,
    private_key_pem: str,
    monkeypatch: pytest.MonkeyPatch,
    max_line_bytes: int,
    truncated: bool,
) -> None:
    spool = tmp_path / "spool"
    cfg = _make_cfg(
        tmp_path,
        private_key_pem,
        sink={
            "loki": {
                "batch": {"max_line_bytes": max_line_bytes},
                "dead_letter": {"enabled": True, "path": spool},
            }
        },
    )
    _mock_token()
    f1 = _file("f1", "Login", _created(1))
    _mock_list_files({"Login": [f1]})
    # One row -> one entry -> an unsplittable single-entry batch, so the 400
    # reaches backfill as a PermanentSinkError (a CappedLokiEntryRejected when
    # the line was truncated by the cap).
    _mock_downloads({"f1": _csv([(_ts(1), "poison-row-" + "x" * 64)])})
    respx.post(LOKI_URL).mock(return_value=httpx.Response(400, text="bad request"))

    spooled_at_commit: list[int] = []
    commit = FileCheckpointStore.commit

    async def spy(self: FileCheckpointStore, key: str, value: str) -> None:
        spooled_at_commit.append(len(list(spool.glob("*.ndjson"))))
        await commit(self, key, value)

    monkeypatch.setattr(FileCheckpointStore, "commit", spy)

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )

    assert code == 0
    (segment,) = spool.glob("*.ndjson")
    (record,) = iter_dead_letters(segment)
    assert "poison-row-" in record.entry.line
    assert record.reason == "bad_request"
    assert record.truncated is truncated
    # The checkpoint advanced, and only after the rejected row was spooled.
    assert spooled_at_commit == [1]
    saved = json.loads((tmp_path / "state-backfill.json").read_text())
    assert json.loads(saved["backfill:Daily:Login"])["done_ids"] == [f1.id]


@respx.mock
async def test_backfill_sums_drops_across_event_types_after_split_retry(
    tmp_path,
    private_key_pem: str,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(backfill_module, "_RETRY_BACKOFF_BASE", 0.0)
    metrics = Metrics()
    monkeypatch.setattr(backfill_module, "Metrics", lambda: metrics)
    cfg = _make_cfg(tmp_path, private_key_pem)
    _mock_token()
    _mock_list_files(
        {"Login": [_file("f1", "Login", _created(1))], "API": [_file("f2", "API", _created(1))]}
    )
    _mock_downloads(
        {
            "f1": _csv([(_ts(1), "reject-login"), (_ts(0.9), "accept-login")]),
            "f2": _csv([(_ts(1), "reject-api")]),
        }
    )
    retried = False
    delivered: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        nonlocal retried
        rows = [json.loads(value[1])["ROW"] for value in _all_values([json.loads(request.content)])]
        if "reject-login" in rows:
            return httpx.Response(400)
        if "reject-api" in rows:
            return httpx.Response(413)
        # Retryable at the caller: the already-isolated Login row will replay too.
        if not retried:
            retried = True
            return httpx.Response(401)
        delivered.extend(rows)
        return httpx.Response(204)

    respx.post(LOKI_URL).mock(side_effect=respond)
    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=["Login", "API"],
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
        org_name="example-org",
    )

    assert code == 0
    assert delivered == ["accept-login"]
    summary = re.search(r"\brows_pushed=(\d+) rows_dropped=(\d+)\b", capsys.readouterr().out)
    assert summary is not None
    assert summary.groups() == ("1", "2")
    name = "sf2loki_loki_entries_dropped_total"
    for event_type, reason in (("Login", "bad_request"), ("API", "oversized_413")):
        assert (
            metrics.registry.get_sample_value(
                name,
                {
                    "io.m7kni.exporter.collector.name": "eventlogfile",
                    "event_type": event_type,
                    "reason": reason,
                    "org": "example-org",
                },
            )
            == 1.0
        )


# ---------------------------------------------------------------------------
# Retryable Loki errors: our own backoff loop, then success or abort
# ---------------------------------------------------------------------------


@respx.mock
async def test_retryable_error_then_success(
    tmp_path, private_key_pem: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sink_module, "_MAX_ATTEMPTS", 1)
    monkeypatch.setattr(sink_module, "_WAIT_MIN", 0.0)
    monkeypatch.setattr(sink_module, "_WAIT_MAX", 0.0)
    monkeypatch.setattr(backfill_module, "_RETRY_BACKOFF_BASE", 0.0)
    monkeypatch.setattr(backfill_module, "_RETRY_BACKOFF_MAX", 0.0)

    cfg = _make_cfg(tmp_path, private_key_pem)
    _mock_token()
    f1 = _file("f1", "Login", _created(1))
    _mock_list_files({"Login": [f1]})
    _mock_downloads({"f1": _csv([(_ts(1), "row1"), (_ts(1), "row2")])})
    route = respx.post(LOKI_URL).mock(
        side_effect=[httpx.Response(500, text="boom"), httpx.Response(204)]
    )

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )

    assert code == 0
    assert route.call_count == 2


@pytest.mark.parametrize("raw", [None, "{not json"], ids=["no-checkpoint", "poison-checkpoint"])
@respx.mock
async def test_exit_code_1_after_exhausting_consecutive_push_failures(
    tmp_path,
    private_key_pem: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    raw: str | None,
) -> None:
    monkeypatch.setattr(sink_module, "_MAX_ATTEMPTS", 1)
    monkeypatch.setattr(sink_module, "_WAIT_MIN", 0.0)
    monkeypatch.setattr(sink_module, "_WAIT_MAX", 0.0)
    monkeypatch.setattr(backfill_module, "_RETRY_BACKOFF_BASE", 0.0)
    monkeypatch.setattr(backfill_module, "_RETRY_BACKOFF_MAX", 0.0)
    monkeypatch.setattr(backfill_module, "_MAX_CONSECUTIVE_PUSH_FAILURES", 2)

    cfg = _make_cfg(tmp_path, private_key_pem)
    state_path = tmp_path / "state-backfill.json"
    key = "backfill:Daily:Login"
    if raw is not None:
        store = FileCheckpointStore(state_path)
        await store.commit(key, raw)
        store.close()
    _mock_token()
    f1 = _file("f1", "Login", _created(1))
    _mock_list_files({"Login": [f1]})
    _mock_downloads({"f1": _csv([(_ts(1), "row1"), (_ts(1), "row2")])})
    respx.post(LOKI_URL).mock(return_value=httpx.Response(500, text="boom"))

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )

    assert code == 1
    err = capsys.readouterr().err
    assert "aborting after 2 consecutive Loki push failures" in err
    assert await FileCheckpointStore(state_path).load(key) == raw


@respx.mock
async def test_failed_size_triggered_push_aborts_without_committing_the_file(
    tmp_path: Path,
    private_key_pem: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(sink_module, "_MAX_ATTEMPTS", 1)
    monkeypatch.setattr(backfill_module, "_RETRY_BACKOFF_BASE", 0.0)
    monkeypatch.setattr(backfill_module, "_MAX_CONSECUTIVE_PUSH_FAILURES", 2)
    cfg = _make_cfg(
        tmp_path,
        private_key_pem,
        sink={"loki": {"batch": {"max_bytes": 100, "max_entries": 1000}}},
    )
    _mock_token()
    f1 = _file("f1", "Login", _created(1))
    _mock_list_files({"Login": [f1]})
    # Equal-length rows: each line fits max_bytes alone, two together do not,
    # so the second row triggers the size-based mid-file push of the first.
    _mock_downloads({"f1": _csv([(_ts(1), "first"), (_ts(1), "other")])})

    def respond(request: httpx.Request) -> httpx.Response:
        rows = [_row_label(str(value[1])) for value in _all_values([json.loads(request.content)])]
        # Only the first chunk keeps failing; a later chunk would be accepted.
        return httpx.Response(500 if "first" in rows else 204)

    route = respx.post(LOKI_URL).mock(side_effect=respond)
    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )

    assert code == 1
    assert [
        [_row_label(str(value[1])) for value in _all_values([body])]
        for body in _decode_pushes(route)
    ] == [["first"], ["first"]]
    assert "aborting after 2 consecutive Loki push failures" in capsys.readouterr().err
    assert not (tmp_path / "state-backfill.json").exists()


@respx.mock
async def test_aborted_summary_excludes_unacknowledged_chunk(
    tmp_path: Path,
    private_key_pem: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(sink_module, "_MAX_ATTEMPTS", 1)
    monkeypatch.setattr(backfill_module, "_RETRY_BACKOFF_BASE", 0.0)
    monkeypatch.setattr(backfill_module, "_MAX_CONSECUTIVE_PUSH_FAILURES", 2)
    cfg = _make_cfg(tmp_path, private_key_pem, sink={"loki": {"batch": {"max_entries": 2}}})
    _mock_token()
    complete = _file("complete", "Login", _created(2))
    incomplete = _file("incomplete", "Login", _created(1))
    _mock_list_files({"Login": [complete, incomplete]})
    _mock_downloads(
        {
            "complete": _csv([(_ts(2), "prior"), (_ts(2), "rejected")]),
            "incomplete": _csv([(_ts(1), row) for row in ["first", "second", "third", "fourth"]]),
        }
    )

    def respond(request: httpx.Request) -> httpx.Response:
        rows = [_row_label(str(value[1])) for value in _all_values([json.loads(request.content)])]
        if "rejected" in rows:
            return httpx.Response(400)
        if "third" in rows:
            return httpx.Response(500)
        return httpx.Response(204)

    route = respx.post(LOKI_URL).mock(side_effect=respond)
    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )

    assert code == 1
    assert [
        [_row_label(str(value[1])) for value in _all_values([body])]
        for body in _decode_pushes(route)
    ] == [
        ["prior", "rejected"],
        ["prior"],
        ["rejected"],
        ["first", "second"],
        ["third", "fourth"],
        ["third", "fourth"],
    ]
    saved = json.loads((tmp_path / "state-backfill.json").read_text())
    assert json.loads(saved["backfill:Daily:Login"]) == {
        "last_created": complete.created_date,
        "done_ids": [complete.id],
    }
    out = capsys.readouterr().out
    totals = re.search(r"\brows_pushed=(\d+) rows_dropped=(\d+)\b", out)
    assert totals is not None
    assert totals.groups() == ("3", "1")
    assert re.search(r"\brows_attempted=6\b", out)
    assert re.search(r"\brows_delivery_unknown=2\b", out)
    accepted = sum(len(c.request.content) for c in route.calls if c.response.status_code == 204)
    assert f"bytes_pushed={accepted}" in out.split()
    # Count the original chunks once, not split requests or retries.
    attempted = sum(
        len(str(value[1]).encode())
        for i in (0, 3, 4)
        for value in _all_values([_decode_pushes(route)[i]])
    )
    assert f"bytes_attempted={attempted}" in out.split()


# ---------------------------------------------------------------------------
# Event type resolution
# ---------------------------------------------------------------------------


@respx.mock
async def test_explicit_event_types_override_config(tmp_path, private_key_pem: str) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem)
    _mock_token()
    f1 = _file("f1", "Report", _created(1))
    requests = _mock_list_files({"Report": [f1]})
    _mock_downloads({"f1": _csv([(_ts(1), "row")])})
    respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=["Report"],
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )

    assert code == 0
    assert any(
        "EventType='Report'" in parse_qs(urlparse(str(r.url)).query)["q"][0] for r in requests
    )


@respx.mock
async def test_wildcard_only_config_triggers_discovery(tmp_path, private_key_pem: str) -> None:
    cfg = _make_cfg(
        tmp_path, private_key_pem, sources={"eventlogfile": {"enabled": True, "event_types": ["*"]}}
    )
    _mock_token()
    f1 = _file("Login", "Login", _created(1))
    _mock_list_files({"Login": [f1]})
    _mock_downloads({"Login": _csv([(_ts(1), "row")])})
    respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )

    assert code == 0


@pytest.mark.parametrize(
    ("event_types", "expected_listings"),
    [("*", ["API"]), ("Login, API", ["Login", "API"]), (None, ["Report"])],
    ids=["force-discovery", "named-types", "use-config"],
)
@respx.mock
def test_cli_backfill_resolves_event_types_for_selected_interval(
    tmp_path,
    private_key_pem: str,
    monkeypatch: pytest.MonkeyPatch,
    event_types: str | None,
    expected_listings: list[str],
) -> None:
    cfg = _make_cfg(
        tmp_path, private_key_pem, sources={"eventlogfile": {"event_types": ["Report"]}}
    )
    monkeypatch.setattr("sf2loki.cli.load", lambda _path: cfg)
    _mock_token()
    requests = _mock_list_files({"API": []})
    argv = ["backfill", "--since", "2026-06-01", "--interval", "Hourly"]
    if event_types is not None:
        argv += ["--event-types", event_types]

    assert main(argv) == 0

    queries = [request.url.params["q"] for request in requests]
    assert all("Interval='Hourly'" in query for query in queries)
    discovery = [query for query in queries if "GROUP BY EventType" in query]
    assert len(discovery) == (1 if event_types == "*" else 0)
    listings = [query for query in queries if "GROUP BY EventType" not in query]
    assert len(listings) == len(expected_listings)
    for query, event_type in zip(listings, expected_listings, strict=True):
        assert f"WHERE EventType='{event_type}'" in query


# ---------------------------------------------------------------------------
# Summary output
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("types", "status", "exit_code", "reason"),
    [
        ("*", 400, 1, "discovery failed"),
        ("*", 200, 0, "no event types"),
        ("Login", 200, 0, "no remaining files"),
        ("Login", 400, 0, "partial"),
    ],
)
@respx.mock
def test_cli_backfill_zero_files(
    tmp_path: Path,
    private_key_pem: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    types: str,
    status: int,
    exit_code: int,
    reason: str,
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem)
    monkeypatch.setattr("sf2loki.cli.load", lambda _path: cfg)
    _mock_token()
    body = {"records": [], "done": True} if status == 200 else {"message": "private-detail"}
    respx.get(QUERY_URL).mock(return_value=httpx.Response(status, json=body))

    assert main(["backfill", "--since", "2026-06-01", "--event-types", types]) == exit_code
    out, err = capsys.readouterr()
    assert "files=0" in out and reason in out
    assert "private-detail" not in out + err
    assert not (tmp_path / "state-backfill.json").exists()


@respx.mock
def test_cli_backfill_partial_download_progress(
    tmp_path: Path,
    private_key_pem: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem)
    monkeypatch.setattr("sf2loki.cli.load", lambda _path: cfg)
    _mock_token()
    failed = _file("failed", "Login", _created(1))
    _mock_list_files({"Login": [failed], "API": [_file("good", "API", _created(1))]})
    respx.get(_logfile_url(failed.id)).mock(return_value=httpx.Response(400, text="private-detail"))
    _mock_downloads({"good": _csv([(_ts(1), "private-row")])})

    def accept(request: httpx.Request) -> httpx.Response:
        out, err = capsys.readouterr()
        assert "summary:" not in out and "type=2/2" in err
        assert "private-detail" not in out + err and failed.id not in out + err
        return httpx.Response(204)

    respx.post(LOKI_URL).mock(side_effect=accept)
    assert main(["backfill", "--since", "2026-06-01", "--event-types", "Login,API"]) == 0
    out, err = capsys.readouterr()
    assert "partial" in out and "files=1" in out
    assert "files=1" in err and "private-row" not in out + err
    assert set(json.loads((tmp_path / "state-backfill.json").read_text())) == {"backfill:Daily:API"}


@respx.mock
def test_cli_backfill_auth_error_during_listing(
    tmp_path: Path,
    private_key_pem: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem, salesforce={"org_id": "synthetic-org-a"})
    monkeypatch.setattr("sf2loki.cli.load", lambda _path: cfg)
    respx.post(TOKEN_ENDPOINT).mock(
        return_value=httpx.Response(
            400, json={"error": "invalid_grant", "error_description": "oauth-secret-marker"}
        )
    )

    assert main(["backfill", "--since", "2026-06-01", "--event-types", "Login"]) == 0
    out, err = capsys.readouterr()
    assert "partial" in out and "files=0" in out
    assert "listing stopped: Salesforce authentication failed" in err
    assert "oauth-secret-marker" not in out + err
    assert not (tmp_path / "state-backfill.json").exists()


@respx.mock
def test_cli_backfill_auth_error_during_download(
    tmp_path: Path,
    private_key_pem: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem, salesforce={"org_id": "synthetic-org-a"})
    monkeypatch.setattr("sf2loki.cli.load", lambda _path: cfg)
    respx.post(TOKEN_ENDPOINT).mock(
        side_effect=[
            httpx.Response(200, json={"access_token": "tok-1", "instance_url": INSTANCE_URL}),
            httpx.Response(
                400, json={"error": "invalid_grant", "error_description": "oauth-secret-marker"}
            ),
        ]
    )
    ok_file = _file("ok", "Login", _created(2))
    auth_fail = _file("authfail", "Login", _created(1))
    _mock_list_files({"Login": [ok_file, auth_fail]})
    _mock_downloads({"ok": _csv([(_ts(2), "row-1")])})
    respx.get(_logfile_url(auth_fail.id)).mock(return_value=httpx.Response(401, text="expired"))
    respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    assert (
        main(["backfill", "--since", "2026-06-01", "--event-types", "Login", "--concurrency", "1"])
        == 0
    )
    out, err = capsys.readouterr()
    assert "partial" in out and "files=1" in out
    assert "download failed: Salesforce authentication failed" in err
    assert "oauth-secret-marker" not in out + err
    assert auth_fail.id not in out + err
    saved = json.loads((tmp_path / "state-backfill.json").read_text())
    assert json.loads(saved["backfill:Daily:Login"]) == {
        "last_created": ok_file.created_date,
        "done_ids": [ok_file.id],
    }


@respx.mock
async def test_summary_reports_files_rows_bytes_api_calls(
    tmp_path, private_key_pem: str, capsys: pytest.CaptureFixture[str]
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem)
    _mock_token()
    f1 = _file("f1", "Login", _created(1))
    _mock_list_files({"Login": [f1]})
    _mock_downloads({"f1": _csv([(_ts(1), "row1"), (_ts(1), "row2")])})
    respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )

    assert code == 0
    out = capsys.readouterr().out
    assert "files=1" in out
    assert "rows_pushed=2" in out
    assert "rows_dropped=0" in out
    assert "api_calls=1" in out
    assert re.search(r"bytes_pushed=\d+", out)
    assert re.search(r"elapsed=\d+\.\d+s", out)


# ---------------------------------------------------------------------------
# Transforms wiring: backfill applies sources.eventlogfile.transforms
# ---------------------------------------------------------------------------


@respx.mock
async def test_backfill_applies_configured_transforms(tmp_path, private_key_pem: str) -> None:
    """The same redaction/filter rules the daemon applies also govern backfill:
    a drop_row rule removes matching rows, and a hash rule pseudonymises the
    ROW column in what gets pushed."""
    cfg = _make_cfg(
        tmp_path,
        private_key_pem,
        sources={
            "transform_salt": "pepper",
            "eventlogfile": {
                "transforms": [
                    {"action": "drop_row", "match": {"ROW": "secret-*"}},
                    {"action": "hash", "fields": ["ROW"]},
                ],
            },
        },
    )
    _mock_token()
    f1 = _file("f1", "Login", _created(1))
    _mock_list_files({"Login": [f1]})
    csv = _csv([(_ts(0.9), "keep-me"), (_ts(0.7), "secret-row")])
    _mock_downloads({"f1": csv})
    route = respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=2,
    )

    assert code == 0
    values = _all_values(_decode_pushes(route))
    rows = [_row_label(v[1]) for v in values]  # type: ignore[arg-type]
    assert len(rows) == 1  # secret-row dropped by drop_row
    hashed = hashlib.sha256(b"pepperkeep-me").hexdigest()[:16]
    assert rows == [hashed]


@pytest.mark.parametrize("offset", ["+0000", ""], ids=["offset", "naive"])
@respx.mock
async def test_backfill_and_live_shape_the_same_elf_row(
    tmp_path: Path, private_key_pem: str, offset: str
) -> None:
    cfg = _make_cfg(
        tmp_path,
        private_key_pem,
        salesforce={"environment": "sandbox"},
        sources={
            "eventlogfile": {
                "interval": "Daily",
                "settle_window": "1m",
                "event_types": [
                    {
                        "name": "Login",
                        "labels": ["CATEGORY"],
                        "structured_metadata_fields": ["CATEGORY", "TIMESTAMP_DERIVED"],
                    }
                ],
                "transforms": [
                    {"action": "drop_field", "fields": ["TIMESTAMP_DERIVED"]},
                    {"action": "mask", "fields": ["CATEGORY"]},
                ],
            }
        },
    )
    # Recent enough that the CreatedDate fallback is not clamped, but settled.
    created = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=15)
    file_id = _record_id("parity")
    record = {
        "Id": file_id,
        "EventType": "Login",
        "Interval": "Daily",
        "CreatedDate": created.strftime("%Y-%m-%dT%H:%M:%S.000") + offset,
    }
    _mock_token()
    respx.get(QUERY_URL).mock(
        return_value=httpx.Response(200, json={"records": [record], "done": True})
    )
    _mock_downloads(
        {file_id: "TIMESTAMP_DERIVED,CATEGORY,ROW\r\n20260630010000.000,raw,example\r\n"}
    )
    push = respx.post(LOKI_URL).mock(return_value=httpx.Response(204))

    code = await run_backfill(
        cfg,
        since=created - timedelta(hours=1),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )
    assert code == 0
    (body,) = _decode_pushes(push)
    streams = body["streams"]
    assert isinstance(streams, list)
    (stream,) = streams
    ([timestamp_ns, line, metadata],) = stream["values"]
    assert timestamp_ns == str(int(created.timestamp()) * 1_000_000_000)

    assert cfg.salesforce is not None
    async with httpx.AsyncClient() as http:
        client = EventLogFileClient(cfg.salesforce, TokenProvider(cfg.salesforce, http), http)
        source = EventLogFileSource(cfg.sources.eventlogfile, client, sm_fields=[], poll_once=True)
        with closing(FileCheckpointStore(tmp_path / "live.json")) as store:
            (live,) = [entry async for entry in source.events(store, asyncio.Event())]

    assert live.timestamp == created
    assert live.line == line == '{"CATEGORY": "***", "ROW": "example"}'
    assert live.structured_metadata == metadata == {"CATEGORY": "***", "level": "info"}
    assert live.labels == {"CATEGORY": "***", "source": "eventlogfile", "event_type": "Login"}
    assert stream["stream"] == {
        **live.labels,
        "backfill": "true",
        "environment": "sandbox",
        "job": "sf2loki",
        "service_name": "sf2loki",
        "sf_org_id": "synthetic-org-a",
    }


# ---------------------------------------------------------------------------
# Multi-org checkpoint namespacing (issue #40): the org must be part of the
# backfill checkpoint key, with a legacy-key fallback for the first org only.
# ---------------------------------------------------------------------------


@respx.mock
async def test_multi_org_checkpoint_keys_are_isolated(tmp_path, private_key_pem: str) -> None:
    """Two orgs backfilling the same interval/event_type over the same window,
    against the same backfill state file, must not share a watermark: org B
    must list from its OWN (empty) state, not inherit org A's already-advanced
    watermark and silently skip older files."""
    cfg_a = _make_cfg(tmp_path, private_key_pem)
    cfg_b = _make_cfg(tmp_path, private_key_pem)
    _mock_token()
    older = _file("older", "Login", _created(2))
    newer = _file("newer", "Login", _created(1))
    _mock_list_files({"Login": [older, newer]})
    download_calls = _mock_downloads(
        {
            "older": _csv([(_ts(2), "old-row")]),
            "newer": _csv([(_ts(1), "new-row")]),
        }
    )
    respx.post(LOKI_URL).mock(return_value=httpx.Response(204))
    since = datetime(2026, 6, 1, tzinfo=UTC)

    code_a = await run_backfill(
        cfg_a,
        since=since,
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=2,
        org_name="orgA",
        legacy_fallback=True,
    )
    assert code_a == 0
    assert download_calls == {"older": 1, "newer": 1}

    # Org B backfills the SAME window against the SAME state file. Before the
    # fix both orgs shared the unprefixed `backfill:Daily:Login` key, so org B
    # would inherit org A's watermark and silently skip both files.
    code_b = await run_backfill(
        cfg_b,
        since=since,
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=2,
        org_name="orgB",
        legacy_fallback=False,
    )
    assert code_b == 0
    assert download_calls == {"older": 2, "newer": 2}

    backfill_state_path = tmp_path / "state-backfill.json"
    saved = json.loads(backfill_state_path.read_text())
    assert "backfill:org=orgA:Daily:Login" in saved
    assert "backfill:org=orgB:Daily:Login" in saved


@pytest.mark.parametrize("stem", ["state", "custom.state"])
@respx.mock
async def test_first_org_resumes_from_legacy_unprefixed_key(
    tmp_path: Path, private_key_pem: str, stem: str
) -> None:
    """The first configured org falls back to a pre-existing UNPREFIXED legacy
    checkpoint key on a load miss for its prefixed key (mirrors the transparent
    migration in state/org_view.py), so a deployment upgraded from single-org to
    multi-org resumes without re-downloading already-processed files. The next
    commit migrates forward by writing the prefixed key."""
    backfill_state_path = tmp_path / f"{stem}-backfill.json"
    older = _file("older", "Login", _created(2))
    newer = _file("newer", "Login", _created(1))
    legacy_watermark = json.dumps(
        {"last_created": older.created_date, "done_ids": [_record_id("older")]}
    )
    backfill_state_path.write_text(json.dumps({"backfill:Daily:Login": legacy_watermark}))

    cfg = _make_cfg(tmp_path, private_key_pem, state={"file": {"path": tmp_path / f"{stem}.json"}})
    _mock_token()
    _mock_list_files({"Login": [older, newer]})
    download_calls = _mock_downloads(
        {
            "older": _csv([(_ts(2), "old-row")]),
            "newer": _csv([(_ts(1), "new-row")]),
        }
    )
    respx.post(LOKI_URL).mock(return_value=httpx.Response(204))
    since = datetime(2026, 6, 1, tzinfo=UTC)

    code = await run_backfill(
        cfg,
        since=since,
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=2,
        org_name="orgA",
        legacy_fallback=True,
    )
    assert code == 0
    # `older` already in the legacy watermark's done_ids -> not re-downloaded;
    # `newer` is genuinely new -> downloaded.
    assert download_calls == {"older": 0, "newer": 1}

    saved = json.loads(backfill_state_path.read_text())
    # The legacy key is left untouched...
    assert saved["backfill:Daily:Login"] == legacy_watermark
    # ...and the next commit writes the prefixed key, completing the migration.
    migrated = json.loads(saved["backfill:org=orgA:Daily:Login"])
    assert migrated["last_created"] == newer.created_date
    assert migrated["done_ids"] == [_record_id("newer")]


def test_azure_backfill_checkpoint_target_is_separate() -> None:
    forward = StateConfig(
        store="azure",
        azure=AzureStateConfig(
            account_url="https://storage.example",
            container="checkpoints",
            blob_name="prefix/state.json",
        ),
    )

    backfill = backfill_module._backfill_state_config(forward)

    assert backfill.azure.blob_name == "prefix/state.json-backfill"
    assert backfill.azure.container == forward.azure.container
    assert forward.azure.blob_name == "prefix/state.json"


def test_configmap_backfill_checkpoint_target_is_separate() -> None:
    forward = StateConfig(
        store="configmap",
        configmap=ConfigMapStateConfig(namespace="sf2loki", name="sf2loki-checkpoints"),
    )

    backfill = backfill_module._backfill_state_config(forward)

    assert backfill.configmap.name == "sf2loki-checkpoints-backfill"
    assert backfill.configmap.namespace == forward.configmap.namespace
    assert forward.configmap.name == "sf2loki-checkpoints"


async def test_configmap_backfill_missing_extra_names_k8s_extra(
    tmp_path: Path,
    private_key_pem: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr("sf2loki.state.importlib.util.find_spec", lambda _name: None)
    cfg = _make_cfg(
        tmp_path,
        private_key_pem,
        state={"store": "configmap", "configmap": {"namespace": "sf2loki", "name": "cm"}},
    )
    rc = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=["Login"],
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
    )
    assert rc == 2
    err = capsys.readouterr().err
    assert "sf2loki[k8s]" in err
    assert "sf2loki[configmap]" not in err


@pytest.mark.parametrize("json_output", [False, True], ids=["table", "json"])
@respx.mock
async def test_backfill_preview_reports_remaining_source_bytes_without_writes(
    tmp_path: Path,
    private_key_pem: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    json_output: bool,
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem, sources={"eventlogfile": {"page_size": 3}})
    userinfo = _mock_token()
    login = [
        replace(_file(f"f{i}", "Login", _created(age)), length=size)
        for i, (age, size) in enumerate([(4, 1000), (4, 11), (3, 22), (2, 33), (1, 1000)])
    ]
    exports = [replace(_file("export", "ReportExport", _created(5)), length=17)]
    queries = _mock_list_files({"Login": login, "ReportExport": exports})
    downloads = _mock_downloads(dict.fromkeys([f.id for f in login + exports], ""))
    push = respx.post(LOKI_URL).mock(return_value=httpx.Response(204))
    sink = AsyncMock(side_effect=AssertionError("preview constructed a sink"))
    monkeypatch.setattr(backfill_module, "LokiSink", sink)
    state = tmp_path / "state-backfill.json"
    saved = json.dumps(
        {
            "backfill:Daily:Login": json.dumps(
                {"last_created": login[0].created_date, "done_ids": [_record_id("f0")]}
            )
        }
    ).encode()
    state.write_bytes(saved)

    code = await run_backfill(
        cfg,
        since=datetime(2000, 1, 1, tzinfo=UTC),
        until=_parse_created_for_test(login[-1].created_date),
        event_types=["Login", "ReportExport"],
        interval="Daily",
        ingest_timestamps=False,
        concurrency=2,
        org_name="org-a",
        legacy_fallback=True,
        dry_run=True,
        json_output=json_output,
    )

    out, err = capsys.readouterr()
    assert code == 0
    assert len(queries) == 3
    assert not any(downloads.values())
    assert not push.called
    assert not userinfo.called
    sink.assert_not_called()
    assert state.read_bytes() == saved
    assert not (tmp_path / "state-backfill.json.lock").exists()
    assert "beyond ELF retention" in err
    assert "reject_old_samples_max_age" in err
    if json_output:
        report = json.loads(out)
        assert report["complete"] is True
        assert report["event_types"]["Login"] == {
            "files": 3,
            "source_csv_bytes": 66,
            "api_calls_if_run": 3,
            "earliest_created": "2026-06-11T00:00:00+00:00",
            "latest_created": "2026-06-13T00:00:00+00:00",
        }
        assert report["event_types"]["ReportExport"]["source_csv_bytes"] == 17
        assert report["total"] == {
            "files": 4,
            "source_csv_bytes": 83,
            "api_calls_if_run": 4,
            "earliest_created": "2026-06-10T00:00:00+00:00",
            "latest_created": "2026-06-13T00:00:00+00:00",
        }
        assert "sink.loki.egress" in " ".join(report["notes"])
    else:
        assert re.search(r"^Login\s+3\s+66\s+3\s", out, re.MULTILINE)
        assert re.search(r"^ReportExport\s+1\s+17\s+1\s", out, re.MULTILINE)
        assert re.search(r"^Total\s+4\s+83\s+4\s", out, re.MULTILINE)
        assert "source csv bytes" in out.lower()
        assert "sink.loki.egress" in out


@pytest.mark.parametrize("dry_run", [False, True], ids=["empty-csv", "preview"])
@respx.mock
async def test_backfill_stops_at_a_full_created_date_boundary_without_a_commit(
    tmp_path: Path, private_key_pem: str, capsys: pytest.CaptureFixture[str], dry_run: bool
) -> None:
    state_dir = tmp_path / "state"
    cfg = _make_cfg(
        tmp_path,
        private_key_pem,
        sources={"eventlogfile": {"page_size": 2}},
        state={"file": {"path": state_dir / "state.json"}},
    )
    _mock_token()
    files = [_file(f"f{i}", "Login", _created(1)) for i in range(3)]
    queries = _mock_list_files({"Login": files}, max_calls=2)
    downloads = _mock_downloads(dict.fromkeys([f.id for f in files], "TIMESTAMP,USER_ID\n"))
    kwargs = {"dry_run": True, "json_output": True} if dry_run else {}

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=True,
        concurrency=1,
        **kwargs,
    )

    out, err = capsys.readouterr()
    assert len(queries) == 2
    assert "CreatedDate boundary" in err
    assert "page_size" in err
    assert not (state_dir / "state-backfill.json").exists()
    if dry_run:
        assert code == 1
        report = json.loads(out)
        assert report["complete"] is False
        assert report["total"]["files"] == 2
        assert report["total"]["source_csv_bytes"] == 200
        assert downloads == {_record_id("f0"): 0, _record_id("f1"): 0, _record_id("f2"): 0}
        assert not state_dir.exists()
    else:
        assert code == 0
        assert downloads == {_record_id("f0"): 1, _record_id("f1"): 1, _record_id("f2"): 0}


@pytest.mark.parametrize("dry_run", [False, True], ids=["run", "preview"])
@respx.mock
async def test_backfill_honours_since_newer_than_checkpoint(
    tmp_path: Path, private_key_pem: str, capsys: pytest.CaptureFixture[str], dry_run: bool
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem)
    _mock_token()
    done = _file("done", "Login", _created(4))
    before = _file("before", "Login", _created(3))
    at_since = _file("at-since", "Login", _created(2))
    _mock_list_files({"Login": [done, before, at_since]})
    csv = _csv([(_ts(2), "row")])
    downloads = _mock_downloads({"before": csv, "at-since": csv})
    push = respx.post(LOKI_URL).mock(return_value=httpx.Response(204))
    (tmp_path / "state-backfill.json").write_text(
        json.dumps(
            {
                "backfill:Daily:Login": json.dumps(
                    {"last_created": done.created_date, "done_ids": [done.id]}
                )
            }
        )
    )
    kwargs = {"dry_run": True, "json_output": True} if dry_run else {}

    assert (
        await run_backfill(
            cfg,
            since=_parse_created_for_test(at_since.created_date),
            until=None,
            event_types=None,
            interval="Daily",
            ingest_timestamps=False,
            concurrency=1,
            **kwargs,
        )
        == 0
    )

    assert downloads == {"before": 0, "at-since": 0 if dry_run else 1}
    assert push.call_count == (0 if dry_run else 1)
    if dry_run:
        assert json.loads(capsys.readouterr().out)["total"]["files"] == 1


@pytest.mark.parametrize("event_types", [["Login"], ["*"]], ids=["listing", "discovery"])
@respx.mock
async def test_backfill_preview_marks_a_salesforce_query_failure_incomplete(
    tmp_path: Path, private_key_pem: str, capsys: pytest.CaptureFixture[str], event_types: list[str]
) -> None:
    cfg = _make_cfg(tmp_path, private_key_pem)
    _mock_token()
    respx.get(QUERY_URL).mock(return_value=httpx.Response(400, json=[]))

    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=event_types,
        interval="Daily",
        ingest_timestamps=True,
        concurrency=1,
        dry_run=True,
        json_output=True,
    )

    out, err = capsys.readouterr()
    assert code == 1
    assert json.loads(out)["complete"] is False
    assert "HTTP 400" in err
    assert not (tmp_path / "state-backfill.json").exists()
    assert not (tmp_path / "state-backfill.json.lock").exists()


@pytest.mark.parametrize("backend", ["s3", "gcs"])
@pytest.mark.parametrize("mode", ["success", "abort", "preview"])
@respx.mock
async def test_backfill_uses_remote_checkpoint_and_closes_client(
    tmp_path: Path,
    private_key_pem: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    backend: str,
    mode: str,
) -> None:
    abort = mode == "abort"
    preview = mode == "preview"
    local_dir = tmp_path / "unused-local-state"
    bucket = "test-bucket"
    forward_key = "prefix/state.json"
    backfill_key = f"{forward_key}-backfill"
    cfg = _make_cfg(
        tmp_path,
        private_key_pem,
        state={
            "store": backend,
            "file": {"path": local_dir / "state.json"},
            "s3": {"bucket": bucket, "key": forward_key},
            "gcs": {"bucket": bucket, "object_name": forward_key},
        },
    )
    _mock_token()
    older = _file("older", "Login", _created(2))
    newer = _file("newer", "Login", _created(1))
    _mock_list_files({"Login": [older, newer]})
    downloads = _mock_downloads(
        {"older": _csv([(_ts(2), "old-row")]), "newer": _csv([(_ts(1), "new-row")])}
    )
    push = respx.post(LOKI_URL).mock(return_value=httpx.Response(503 if abort else 204))
    monkeypatch.setattr(sink_module, "_MAX_ATTEMPTS", 1)
    monkeypatch.setattr(backfill_module, "_MAX_CONSECUTIVE_PUSH_FAILURES", 1)

    # Run the real store, stubbing only optional package discovery and the cloud SDK client.
    find_spec = importlib.util.find_spec
    monkeypatch.setattr(
        importlib.util,
        "find_spec",
        lambda name, *args: (
            object() if name in {"aiobotocore", "gcloud"} else find_spec(name, *args)
        ),
    )
    key = "backfill:Daily:Login"
    saved = json.dumps(
        {key: json.dumps({"last_created": older.created_date, "done_ids": [older.id]})}
    )
    sdk = AsyncMock()
    session = AsyncMock()
    session.__aenter__.return_value = sdk
    if backend == "s3":
        monkeypatch.setattr(S3CheckpointStore, "_default_client_factory", lambda _self: session)
        sdk.get_object.return_value = {
            "Body": AsyncMock(read=AsyncMock(return_value=saved.encode())),
            "ETag": "etag-1",
        }
        sdk.put_object.return_value = {"ETag": "etag-2"}
    else:
        monkeypatch.setattr(GcsCheckpointStore, "_default_client_factory", lambda _self: session)
        sdk.download_metadata.return_value = {"generation": 1}
        sdk.download.return_value = saved.encode()
        sdk.upload.return_value = {"generation": 2}

    kwargs = {"dry_run": True, "json_output": True} if preview else {}
    code = await run_backfill(
        cfg,
        since=datetime(2026, 6, 1, tzinfo=UTC),
        until=None,
        event_types=None,
        interval="Daily",
        ingest_timestamps=False,
        concurrency=1,
        **kwargs,
    )

    assert not local_dir.exists()
    assert code == (1 if abort else 0)
    assert downloads == {"older": 0, "newer": 0 if preview else 1}
    assert push.call_count == (0 if preview else 1)
    if preview:
        report = json.loads(capsys.readouterr().out)
        assert report["total"]["files"] == 1
        assert report["total"]["source_csv_bytes"] == newer.length
    session.__aexit__.assert_awaited_once()
    if backend == "s3":
        sdk.get_object.assert_awaited_once_with(Bucket=bucket, Key=backfill_key)
        if abort or preview:
            sdk.put_object.assert_not_awaited()
            return
        sdk.put_object.assert_awaited_once()
        kwargs = sdk.put_object.await_args.kwargs
        assert (kwargs["Bucket"], kwargs["Key"], kwargs["IfMatch"]) == (
            bucket,
            backfill_key,
            "etag-1",
        )
        written = kwargs["Body"]
    else:
        sdk.download_metadata.assert_awaited_once_with(bucket, backfill_key)
        sdk.download.assert_awaited_once_with(bucket, backfill_key)
        if abort or preview:
            sdk.upload.assert_not_awaited()
            return
        sdk.upload.assert_awaited_once()
        args, kwargs = sdk.upload.await_args
        assert args[:2] == (bucket, backfill_key)
        assert kwargs["parameters"] == {"ifGenerationMatch": "1"}
        written = args[2]
    assert json.loads(json.loads(written)[key]) == {
        "last_created": newer.created_date,
        "done_ids": [newer.id],
    }
