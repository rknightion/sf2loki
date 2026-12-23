"""Polling sources count an unreadable checkpoint once, not as a failed poll (#824, #825)."""

from __future__ import annotations

import asyncio
import pathlib
from collections.abc import Callable
from typing import Any

import pytest

from sf2loki.config import (
    ApexLogConfig,
    EventLogFileConfig,
    EventLogFileTypeConfig,
    EventLogObjectConfig,
    EventLogObjectsConfig,
)
from sf2loki.obs.metrics import Metrics
from sf2loki.sources.apexlog_source import ApexLogSource
from sf2loki.sources.base import Source
from sf2loki.sources.eventlog_objects_source import EventLogObjectsSource
from sf2loki.sources.eventlogfile_source import EventLogFileSource
from sf2loki.state.file_store import FileCheckpointStore

_BAD = '{"last_ts": "junk", "last_created": "junk"}'
_GOOD = '{"last_ts": "2026-07-01T00:00:00Z", "last_created": "2026-07-01T00:00:00Z", "ids": []}'


class _EmptySalesforce:
    """Every listing and query succeeds and returns nothing."""

    def clock_skew(self) -> None:
        return None

    async def list_logs(self, **_: Any) -> list[Any]:
        return []

    async def list_files(self, *_: Any, **__: Any) -> list[Any]:
        return []

    async def query(self, _: str) -> Any:
        for record in ():
            yield record


def _apexlog(metrics: Metrics) -> Source:
    return ApexLogSource(
        ApexLogConfig(enabled=True),
        _EmptySalesforce(),  # type: ignore[arg-type]
        sm_fields=[],
        metrics=metrics,
        poll_once=True,
    )


def _eventlog_objects(metrics: Metrics) -> Source:
    cfg = EventLogObjectsConfig(
        enabled=True,
        objects=[EventLogObjectConfig(name="LoginEvent", timestamp_field="EventDate")],
    )
    return EventLogObjectsSource(
        cfg,
        _EmptySalesforce(),  # type: ignore[arg-type]
        sm_fields=[],
        metrics=metrics,
        poll_once=True,
    )


def _eventlogfile(metrics: Metrics) -> Source:
    cfg = EventLogFileConfig(enabled=True, event_types=[EventLogFileTypeConfig(name="Login")])
    return EventLogFileSource(
        cfg,
        _EmptySalesforce(),  # type: ignore[arg-type]
        sm_fields=[],
        metrics=metrics,
        poll_once=True,
    )


@pytest.mark.parametrize(
    ("make", "collector", "key", "obj"),
    [
        (_apexlog, "apexlog", "apexlog", "apexlog"),
        (_eventlog_objects, "eventlog_objects", "eventlog_objects:LoginEvent", "LoginEvent"),
        (_eventlogfile, "eventlogfile", "eventlogfile:Login", "Login"),
    ],
    ids=["apexlog", "eventlog_objects", "eventlogfile"],
)
async def test_unreadable_checkpoint_counted_once_and_not_as_poll_error(
    tmp_path: pathlib.Path,
    make: Callable[[Metrics], Source],
    collector: str,
    key: str,
    obj: str,
) -> None:
    store = FileCheckpointStore(tmp_path / "state.json")
    metrics = Metrics()
    source = make(metrics)

    def loads() -> float | None:
        return metrics.registry.get_sample_value(
            "sf2loki_checkpoint_load_errors_total",
            {"io.m7kni.exporter.collector.name": collector},
        )

    async def cycle() -> None:
        assert [e async for e in source.events(store, asyncio.Event())] == []

    await cycle()  # no stored checkpoint is not a load error
    assert loads() is None

    await store.commit(key, _BAD)
    await cycle()
    await cycle()  # nothing rewrote the value, so it is still the same fault
    assert loads() == 1.0

    await store.commit(key, _GOOD)
    await cycle()
    await store.commit(key, _BAD)
    await cycle()
    assert loads() == 2.0  # a value that goes bad again is a new fault

    await store.delete(key)
    await cycle()
    assert loads() == 2.0  # the missing key is not a fault

    await store.commit(key, "")  # an empty stored value is corrupt, not missing
    await cycle()
    assert (
        metrics.registry.get_sample_value(
            "sf2loki_soql_poll_errors_total",
            {"io.m7kni.exporter.collector.name": collector, "object": obj},
        )
        is None
    )  # every Salesforce call succeeded
    assert loads() == 3.0  # corruption after absence is a new fault
    await cycle()
    assert loads() == 3.0  # consecutive corruption is still one fault


@pytest.mark.parametrize(
    ("make", "collector", "key"),
    [
        (_apexlog, "apexlog", "apexlog"),
        (_eventlog_objects, "eventlog_objects", "eventlog_objects:LoginEvent"),
    ],
    ids=["apexlog", "eventlog_objects"],
)
async def test_too_deeply_nested_checkpoint_falls_back(
    tmp_path: pathlib.Path, make: Callable[[Metrics], Source], collector: str, key: str
) -> None:
    store = FileCheckpointStore(tmp_path / "state.json")
    await store.commit(key, "[" * 200_000)  # the JSON parser raises RecursionError
    metrics = Metrics()

    assert [e async for e in make(metrics).events(store, asyncio.Event())] == []

    assert (
        metrics.registry.get_sample_value(
            "sf2loki_checkpoint_load_errors_total",
            {"io.m7kni.exporter.collector.name": collector},
        )
        == 1.0
    )
