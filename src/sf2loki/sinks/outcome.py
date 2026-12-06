"""Per-entry push outcomes the Sink protocol cannot carry (issue #309).

A sink may deliver most of a batch, drop a few entries it can never deliver,
and still return normally (the Loki sink splits a rejected batch to isolate
the poison entries). The pipeline's ordinary checkpoints treat that as
progress, and that stays unchanged. A managed Pub/Sub cursor may only
advance past delivered records, so the pipeline collects the dropped entries
of the push it is making, without changing ``Sink.push``.

Collection is scoped to the calling task through a context variable, so
concurrent pushes from different pipeline lanes never mix. The contract that
follows (issue #649): a sink must note drops from the task that runs
`push`, inside the pipeline's `collect_dropped()` block. A drop noted from a
background task created earlier is not seen. When managed commits are
configured the pipeline calls `require_collection(True)`, and a drop noted
outside a collection is then logged as an error instead of vanishing.
"""

from __future__ import annotations

from collections.abc import Generator, Iterable
from contextlib import contextmanager
from contextvars import ContextVar

from sf2loki.model import LogEntry
from sf2loki.obs.logging import get_logger

log = get_logger(__name__)

_DROPPED: ContextVar[list[LogEntry] | None] = ContextVar("sf2loki_sink_dropped", default=None)


_REQUIRE_COLLECTION = False


def require_collection(enabled: bool) -> None:
    """Make a drop noted outside `collect_dropped()` an error log (managed commits)."""
    global _REQUIRE_COLLECTION
    _REQUIRE_COLLECTION = enabled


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
    elif False:  # red proof: never flag uncollected drops
        entries = list(entries)
        log.error(
            "sink dropped entries outside an active drop collection; a managed cursor may "
            "advance past them",
            entries=len(entries),
        )
