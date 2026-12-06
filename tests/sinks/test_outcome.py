"""Drop collection contract (#649): note_dropped is scoped to the calling task."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from datetime import UTC, datetime

import pytest
import structlog.testing

from sf2loki.model import CheckpointToken, LogEntry
from sf2loki.sinks import outcome


def _entry() -> LogEntry:
    return LogEntry(
        timestamp=datetime(2024, 1, 15, tzinfo=UTC),
        labels={"source": "pubsub", "event_type": "LoginEventStream"},
        line="line",
        structured_metadata={},
        checkpoint=CheckpointToken(key="pubsub:/event/Login", value="1"),
    )


@pytest.fixture(autouse=True)
def _reset_requirement() -> Iterator[None]:
    outcome.require_collection(False)
    yield
    outcome.require_collection(False)


def test_drop_inside_collection_is_collected() -> None:
    entry = _entry()
    with outcome.collect_dropped() as dropped:
        outcome.note_dropped([entry])
    assert dropped == [entry]


def test_drop_outside_collection_logs_error_when_required() -> None:
    outcome.require_collection(True)
    with structlog.testing.capture_logs() as logs:
        outcome.note_dropped([_entry()])
    errors = [e for e in logs if e["log_level"] == "error"]
    assert len(errors) == 1
    assert errors[0]["entries"] == 1


def test_drop_outside_collection_is_silent_when_not_required() -> None:
    with structlog.testing.capture_logs() as logs:
        outcome.note_dropped([_entry()])
    assert logs == []


def test_drop_inside_collection_does_not_log_when_required() -> None:
    outcome.require_collection(True)
    with structlog.testing.capture_logs() as logs, outcome.collect_dropped():
        outcome.note_dropped([_entry()])
    assert logs == []


async def test_background_task_started_outside_collection_is_flagged() -> None:
    """A long-lived task created before the collection does not see it."""
    outcome.require_collection(True)
    gate = asyncio.Event()

    async def background() -> None:
        await gate.wait()
        outcome.note_dropped([_entry()])

    task = asyncio.create_task(background())
    with structlog.testing.capture_logs() as logs, outcome.collect_dropped() as dropped:
        gate.set()
        await task
    assert dropped == []
    assert [e["log_level"] for e in logs] == ["error"]
