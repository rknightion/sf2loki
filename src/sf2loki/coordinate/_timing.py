"""Stop-aware timing for the file and Kubernetes leases."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable


async def pause_or_stop(
    seconds: float, stop: asyncio.Event, sleep: Callable[[float], Awaitable[None]]
) -> bool:
    """Sleep up to *seconds*, returning True if stop fired."""
    if stop.is_set():
        return True
    sleeper = asyncio.ensure_future(sleep(seconds))
    waiter = asyncio.ensure_future(stop.wait())
    try:
        await asyncio.wait({sleeper, waiter}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in (sleeper, waiter):
            if not task.done():
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
    return stop.is_set()
