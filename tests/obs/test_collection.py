"""The shared metrics about a collection: duration, errors and last success."""

from __future__ import annotations

import asyncio
from datetime import timedelta

from sf2loki.obs.collection import collect
from sf2loki.obs.limits_poller import LimitsPoller
from sf2loki.obs.metrics import Metrics

_NAME = "io.m7kni.exporter.collector.name"
_DURATION = "io.m7kni.exporter.collector.duration_count"
_ERRORS = "io.m7kni.exporter.collector.errors_total"
_LAST_SUCCESS = "io.m7kni.exporter.collector.last_success.timestamp"


class _Fetcher:
    def __init__(self, error: Exception | None = None) -> None:
        self._error = error

    async def fetch(self) -> dict[str, dict[str, int]]:
        if self._error:
            raise self._error
        return {}


async def _poll(metrics: Metrics, fetcher: _Fetcher) -> None:
    await LimitsPoller(fetcher, metrics, timedelta(seconds=1), poll_once=True).run(asyncio.Event())


async def test_last_success_is_absent_until_a_collection_succeeds() -> None:
    metrics = Metrics()
    labels = {_NAME: "limits"}

    await _poll(metrics, _Fetcher(TimeoutError()))

    failed = {**labels, "error.type": "TimeoutError"}
    assert metrics.registry.get_sample_value(_LAST_SUCCESS, labels) is None
    assert metrics.registry.get_sample_value(_ERRORS, failed) == 1
    assert metrics.registry.get_sample_value(_DURATION, failed) == 1

    await _poll(metrics, _Fetcher())

    assert metrics.registry.get_sample_value(_LAST_SUCCESS, labels) > 0
    assert metrics.registry.get_sample_value(_DURATION, labels) == 1


def test_an_error_that_does_not_fail_the_collection_keeps_its_success() -> None:
    metrics = Metrics()
    labels = {_NAME: "apexlog"}

    with collect(metrics, "apexlog", asyncio.Event()) as run:
        run.error("invalid_checkpoint", failed=False)

    assert metrics.registry.get_sample_value(_LAST_SUCCESS, labels) > 0
    assert (
        metrics.registry.get_sample_value(_ERRORS, {**labels, "error.type": "invalid_checkpoint"})
        == 1
    )


def test_a_collection_cut_short_by_shutdown_records_nothing() -> None:
    metrics = Metrics()
    stop = asyncio.Event()

    with collect(metrics, "apexlog", stop):
        stop.set()

    assert metrics.registry.get_sample_value(_DURATION, {_NAME: "apexlog"}) is None
    assert metrics.registry.get_sample_value(_LAST_SUCCESS, {_NAME: "apexlog"}) is None
