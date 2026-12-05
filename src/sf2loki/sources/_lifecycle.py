"""Close source generators before their owning pipeline or adapter shuts down."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator


@asynccontextmanager
async def closing_events[T](events: AsyncIterator[T]) -> AsyncGenerator[AsyncIterator[T]]:
    """Await generator cleanup even if the consumer stops in its loop body."""
    try:
        yield events
    finally:
        close = getattr(events, "aclose", None)
        if close is not None:
            await close()
