"""One collection by a collector: the shared duration, error and last success metrics."""

from __future__ import annotations

import contextlib
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import asyncio
    from collections.abc import Generator

    from sf2loki.obs.metrics import Metrics


class Collection:
    """Counts a collector's errors and, when finished, records how it went."""

    def __init__(self, metrics: Metrics, collector: str) -> None:
        self._metrics = metrics
        self._collector = collector
        self._started = time.monotonic()
        self._error_type = ""

    def error(self, error: BaseException | str, *, failed: bool = True) -> None:
        """Count one error. ``failed=False`` leaves the collection successful."""
        error_type = error if isinstance(error, str) else type(error).__name__
        self._metrics.collector_errors.labels(
            collector=self._collector, error_type=error_type
        ).inc()
        if failed and not self._error_type:
            self._error_type = error_type

    def finish(self) -> None:
        labels = {"collector": self._collector}
        if self._error_type:
            labels["error_type"] = self._error_type
        self._metrics.collector_duration.labels(**labels).observe(time.monotonic() - self._started)
        if not self._error_type:
            self._metrics.collector_last_success.labels(collector=self._collector).set(time.time())


@contextlib.contextmanager
def collect(metrics: Metrics, collector: str, stop: asyncio.Event) -> Generator[Collection]:
    """Time the block as one collection.

    A block cut short by shutdown records neither duration nor success.
    """
    run = Collection(metrics, collector)
    try:
        yield run
    except Exception as exc:
        run.error(exc)
        run.finish()
        raise
    if not stop.is_set():
        run.finish()
