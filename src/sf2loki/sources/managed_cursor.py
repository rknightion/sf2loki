"""Commit tracking for Pub/Sub managed subscriptions (issue #309).

A managed subscription keeps its replay cursor in Salesforce. sf2loki commits
that cursor on the subscription's own stream, never in the CheckpointStore, and
only for records that reached Loki (or the archive):

- Each stream connection gets a fresh :class:`ManagedCursor`. Records are
  registered in stream order and the cursor commits only the longest prefix
  in which every record was acknowledged as delivered, so an acknowledgement
  that arrives out of order never commits past an earlier unacknowledged one.
- A record that was dropped, could not be decoded or was filtered is never
  acknowledged. It holds the cursor for the rest of that connection; the
  source then ends the connection after a bounded wait, and Salesforce
  replays from the last commit (issue #648).
- A checkpoint-only token (a keepalive) carries no record to deliver, so it is
  acknowledged whatever happened to the batch it rode in (issue #652). The
  prefix rule still keeps it behind any earlier undelivered record.
- Closing a cursor (on any reconnect) discards its pending state, and later
  acknowledgements for its tokens are ignored, so a commit can never outlive
  the stream it was meant for.

The pipeline reaches a cursor through :class:`ManagedCommitRouter`, which
recognises managed checkpoint tokens by their value.
"""

from __future__ import annotations

import asyncio
import base64
import itertools
from collections import deque
from collections.abc import Callable, Collection, Iterable
from typing import Literal

from sf2loki.model import LogEntry
from sf2loki.obs.logging import get_logger
from sf2loki.obs.metrics import Metrics

log = get_logger(__name__)

# Checkpoint token values for managed records: "managed:<cursor>:<seq>:<replay b64>".
# Unmanaged Pub/Sub values are bare base64, which never contains ":".
_TOKEN_PREFIX = "managed:"

HoldReason = Literal["dropped", "undecodable", "filtered"]


def _parse_token(value: str) -> tuple[int, int] | None:
    """Return (cursor id, sequence) for a managed token value, else None."""
    if not value.startswith(_TOKEN_PREFIX):
        return None
    parts = value.removeprefix(_TOKEN_PREFIX).split(":", 2)
    if len(parts) < 2 or not parts[0].isdigit() or not parts[1].isdigit():
        return None
    return int(parts[0]), int(parts[1])


class ManagedCursor:
    """The commit state of one managed subscription stream connection."""

    def __init__(
        self,
        cursor_id: int,
        topic: str,
        metrics: Metrics,
        *,
        release: Callable[[int], object] | None = None,
    ) -> None:
        self.cursor_id = cursor_id
        self.topic = topic
        self._metrics = metrics
        self._release = release
        self._next_seq = 0
        # Registered records not yet committed, in stream order.
        self._pending: deque[tuple[int, bytes]] = deque()
        self._delivered: set[int] = set()
        self._ready_replay_id: bytes | None = None
        self._ready = asyncio.Event()
        self._held = asyncio.Event()
        self._advanced = False
        self._closed = False
        # Lowest held sequence: nothing at or after it can commit on this
        # connection, so it is no longer tracked (memory stays bounded).
        self._held_from: int | None = None

    def register(self, replay_id: bytes) -> int:
        """Record the next position received on the stream and return its sequence."""
        seq = self._next_seq
        self._next_seq += 1
        if not self._closed and self._held_from is None:
            self._pending.append((seq, replay_id))
        return seq

    def token_value(self, seq: int, replay_id: bytes) -> str:
        """The checkpoint token value the pipeline hands back for *seq*."""
        encoded = base64.b64encode(replay_id).decode("ascii")
        return f"{_TOKEN_PREFIX}{self.cursor_id}:{seq}:{encoded}"

    def acknowledge(self, seq: int) -> None:
        """Mark *seq* delivered and make the new contiguous commit position ready."""
        if self._closed or not self._pending:
            return
        limit = self._next_seq if self._held_from is None else self._held_from
        if seq < self._pending[0][0] or seq >= limit:
            return
        self._delivered.add(seq)
        advanced: bytes | None = None
        while self._pending and self._pending[0][0] in self._delivered:
            done, replay_id = self._pending.popleft()
            self._delivered.discard(done)
            advanced = replay_id
        if advanced is not None:
            self._advanced = True
            self._ready_replay_id = advanced
            self._ready.set()

    @property
    def advanced(self) -> bool:
        """True once any position on this connection became ready to commit."""
        return self._advanced

    async def wait_held(self) -> None:
        """Return once a record on this connection has held the cursor."""
        await self._held.wait()

    def hold(self, seq: int, reason: HoldReason) -> None:
        """Count a record that will never be acknowledged on this connection."""
        if self._closed:
            return
        self._metrics.pubsub_managed_held.labels(topic=self.topic, reason=reason).inc()
        first = self._held_from is None
        if self._held_from is None or seq < self._held_from:
            self._held_from = seq
            while self._pending and self._pending[-1][0] >= seq:
                self._pending.pop()
            self._delivered = {s for s in self._delivered if s < seq}
        if first:
            self._held.set()
            log.warning(
                "pubsub managed cursor held: a record was not delivered, so no later "
                "record commits on this connection; sf2loki reconnects after a bounded "
                "wait and Salesforce replays from the last commit",
                topic=self.topic,
                reason=reason,
            )

    async def next_commit(self) -> bytes | None:
        """Wait for a new commit position; None once the cursor is closed.

        Positions that become ready while the writer is busy coalesce into the
        latest one, since committing a replay id covers every earlier record.
        """
        while True:
            if self._closed:
                return None
            replay_id = self._ready_replay_id
            if replay_id is not None:
                self._ready_replay_id = None
                return replay_id
            self._ready.clear()
            await self._ready.wait()

    def close(self) -> None:
        """Discard all pending state; later acknowledgements are ignored."""
        if self._closed:
            return
        self._closed = True
        self._pending.clear()
        self._delivered.clear()
        self._ready_replay_id = None
        self._ready.set()
        if self._release is not None:
            self._release(self.cursor_id)


class ManagedCommitRouter:
    """Routes the pipeline's commit decisions for managed tokens to their cursor.

    One router is shared by the composition root between every Pub/Sub source
    and the pipeline. It exists only when a managed subscription is configured.
    """

    def __init__(self) -> None:
        self._ids = itertools.count(1)
        self._cursors: dict[int, ManagedCursor] = {}

    def open(self, topic: str, metrics: Metrics) -> ManagedCursor:
        """Start commit tracking for a new stream connection on *topic*."""
        cursor = ManagedCursor(
            next(self._ids), topic, metrics, release=lambda cid: self._cursors.pop(cid, None)
        )
        self._cursors[cursor.cursor_id] = cursor
        return cursor

    def settle(
        self,
        entries: Iterable[LogEntry],
        *,
        delivered: bool,
        held: Collection[str] = frozenset(),
    ) -> list[LogEntry]:
        """Acknowledge or hold every managed token; return the other entries.

        Managed tokens never reach the CheckpointStore. When *delivered*, a
        token whose value is in *held* (an entry the sink dropped inside an
        otherwise successful push) is held, not acknowledged. A
        checkpoint-only token is acknowledged whatever the outcome: it has no
        record of its own to lose, and the cursor's prefix rule keeps it from
        committing past an earlier record that was held. A token whose cursor
        has closed (its stream reconnected) is discarded.
        """
        rest: list[LogEntry] = []
        for entry in entries:
            parsed = _parse_token(entry.checkpoint.value)
            if parsed is None:
                rest.append(entry)
                continue
            cursor = self._cursors.get(parsed[0])
            if cursor is None:
                continue
            if entry.checkpoint_only or (delivered and entry.checkpoint.value not in held):
                cursor.acknowledge(parsed[1])
            else:
                cursor.hold(parsed[1], "dropped")
        return rest
