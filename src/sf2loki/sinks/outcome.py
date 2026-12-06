"""Per-entry push outcomes the Sink protocol cannot carry (issue #309).

A sink may deliver most of a batch, drop a few entries it can never deliver,
and still return normally (the Loki sink splits a rejected batch to isolate
the poison entries). The pipeline's ordinary checkpoints treat that as
progress, and that stays unchanged. A managed Pub/Sub cursor may only
advance past delivered records, so the pipeline collects the dropped entries
of the push it is making, without changing ``Sink.push``.

Collection is scoped to the calling task through a context variable, so
concurrent pushes from different pipeline lanes never mix.
"""

from __future__ import annotations

from collections.abc import Generator, Iterable
from contextlib import contextmanager
from contextvars import ContextVar

from sf2loki.model import LogEntry

_DROPPED: ContextVar[list[LogEntry] | None] = ContextVar("sf2loki_sink_dropped", default=None)


@contextmanager
def collect_dropped() -> Generator[list[LogEntry]]:
    """Collect entries a sink drops while the block runs, for this task only."""
    dropped: list[LogEntry] = []
    token = _DROPPED.set(dropped)
    try:
        yield dropped
    finally:
        _DROPPED.reset(token)


def note_dropped(entries: Iterable[LogEntry]) -> None:
    """Report entries a push dropped while still returning normally."""
    dropped = _DROPPED.get()
    if dropped is not None:
        dropped.extend(entries)
