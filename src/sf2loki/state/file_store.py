"""FileCheckpointStore: durable state backed by a local JSON file."""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import json
import os
import tempfile
from collections.abc import Callable, Mapping
from pathlib import Path

from sf2loki.coordinate.base import StateFenceError

# Reserved doc key: the epoch of the leader that last wrote this file, used by
# the (file-store-only) set_epoch() fencing below. No source ever uses this
# key, so it never collides with a real checkpoint key.
_EPOCH_KEY = "__fence_epoch__"


class StateFileLockError(RuntimeError):
    """Another process holds the exclusive lock on the state file."""


class StateFileCorruptError(RuntimeError):
    """The state file exists but does not contain a valid JSON object."""


class FileCheckpointStore:
    """Checkpoint store that persists a flat {str: str} map to a local JSON file.

    File operations run off the event loop. The store serialises them through
    both fsyncs, even if the caller is cancelled.

    Multi-instance protection: an exclusive advisory lock (``flock``) is taken on
    a ``<state file>.lock`` sidecar at first use and held for the store's (i.e.
    the process's) lifetime. A second sf2loki instance pointed at the same state
    file would double-ingest every source and clobber the first instance's
    checkpoints — it fails fast with :class:`StateFileLockError` instead.

    Corruption safety: a corrupt/truncated state file raises
    :class:`StateFileCorruptError` with the path and the recovery step (move the
    file aside to reset every checkpoint to its lookback default). The corrupt
    file is never silently discarded — it may still be hand-recoverable.
    """

    def __init__(self, path: Path, *, exclusive_lock: bool = True) -> None:
        self._path = path
        self._lock = asyncio.Lock()
        self._generation = 0  # reset() can run while a worker is in flight
        self._cache: dict[str, str] | None = None  # None = not yet loaded
        self._lock_fd: int | None = None  # exclusive-instance flock, held once acquired
        # When False, skip the sidecar .lock flock entirely: a real coordinator
        # (e.g. the Kubernetes Lease / file-lease HA topology) is already the
        # exclusivity mechanism, and the flock doesn't fit that topology (see
        # StateFileLockError's docstring and issue #49) — cross-host flock
        # propagation is unreliable (NFS local_lock) and, worse, a demoted-but-
        # alive old leader holding the flock crash-loops the newly promoted one.
        self._exclusive_lock = exclusive_lock
        # Optional pre-commit fence (installed by the app when a leader-election
        # coordinator is configured). Called before every commit; it raises
        # StateFenceError when this instance is not the leader, so a stale
        # leader cannot advance checkpoints. None = unfenced (single instance).
        self._fence: Callable[[], None] | None = None
        # Optional epoch source (file-store-only CAS substitute, see
        # set_epoch()). None = unfenced by epoch (the set_fence() boolean is
        # the only protection, or none at all for standalone deployments).
        self._epoch_fn: Callable[[], int | None] | None = None

    def set_fence(self, fence: Callable[[], None]) -> None:
        """Install a pre-commit fence, evaluated before every :meth:`commit`.

        *fence* must raise (:class:`~sf2loki.coordinate.base.StateFenceError`)
        to veto a commit. A fenced commit raises **before** any state is
        mutated or written.
        """
        self._fence = fence

    def set_epoch(self, epoch_fn: Callable[[], int | None]) -> None:
        """Install an epoch source giving the file store a real CAS-like fence.

        ``set_fence``'s boolean is a *lagging local* signal (up to a
        ``renew_interval`` stale — see issue #47); the file store also has no
        object-store-style ETag/generation to catch a stale leader at write
        time. ``epoch_fn`` closes that gap: on every commit the file is
        re-read **fresh** (bypassing the cache) so a concurrently-advanced
        epoch written by a newer leader is always seen, and the commit is
        rejected with :class:`~sf2loki.coordinate.base.StateFenceError` if the
        file's persisted epoch is newer than ``epoch_fn()``'s. The merged
        document is written back with its epoch advanced to ``epoch_fn()``.

        ``epoch_fn`` returning ``None`` (no epoch assigned yet, e.g. a
        ``NoopCoordinator``) disables this check for that commit.
        """
        self._epoch_fn = epoch_fn

    def persisted_epoch(self) -> int | None:
        """Read the current fence epoch from disk, bypassing the checkpoint cache.

        Only a missing file or key means there is no floor. A failed read or
        invalid epoch must not be mistaken for an empty checkpoint store.
        """
        return self._parse_epoch(self._read_file_fresh())

    def _parse_epoch(self, doc: Mapping[str, str]) -> int | None:
        if _EPOCH_KEY not in doc:
            return None
        raw: object = doc[_EPOCH_KEY]
        epoch = -1
        if isinstance(raw, (str, int)) and not isinstance(raw, bool):
            with contextlib.suppress(ValueError):
                epoch = int(raw)
        if epoch < 0:
            raise StateFileCorruptError(
                f"state file {self._path} has an invalid fence epoch; expected a non-negative "
                "integer. Stop all replicas and restore a known-good epoch before restarting."
            )
        return epoch

    def close(self) -> None:
        """Release the exclusive instance lock (idempotent).

        Normally the lock lives for the process lifetime and the OS releases it
        at exit; ``close()`` exists for orderly handover (and tests).
        """
        if self._lock_fd is not None:
            fd, self._lock_fd = self._lock_fd, None
            os.close(fd)  # closing the fd releases the flock

    def __del__(self) -> None:
        # Raw os.open fds have no GC-managed wrapper: release the lock fd if a
        # store is garbage-collected without an explicit close() (tests, mainly).
        with contextlib.suppress(Exception):
            self.close()

    # ------------------------------------------------------------------
    # Internal helpers (called under the lock)

    def _acquire_instance_lock(self) -> None:
        """Take the exclusive per-state-file flock (no-op once held, or disabled)."""
        if not self._exclusive_lock:
            return
        if self._lock_fd is not None:
            return
        self._path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = self._path.with_name(self._path.name + ".lock")
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(fd)
            raise StateFileLockError(
                f"state file {self._path} is locked ({lock_path} is held) — is "
                "another sf2loki instance already running against the same state "
                "directory? Two instances sharing state would double-ingest and "
                "clobber each other's checkpoints."
            ) from exc
        self._lock_fd = fd

    def _read_file_fresh(self) -> dict[str, str]:
        """Read the state file from disk unconditionally, bypassing the cache."""
        try:
            data = json.loads(self._path.read_text())
        except FileNotFoundError:
            return {}
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise StateFileCorruptError(
                f"state file {self._path} is corrupt ({exc}); refusing to "
                "start rather than silently discarding checkpoints. Move the "
                "file aside to reset all sources to their lookback defaults "
                "(events within each lookback window will be re-ingested)."
            ) from exc
        if not isinstance(data, dict):
            raise StateFileCorruptError(
                f"state file {self._path} must contain a JSON object, got "
                f"{type(data).__name__}. Move the file aside to reset all "
                "sources to their lookback defaults."
            )
        return data

    async def _run_io(
        self, operation: Callable[[], dict[str, str]], generation: int
    ) -> dict[str, str]:
        """Drain the worker under the caller's lock, even on repeated cancellation."""
        worker = asyncio.get_running_loop().run_in_executor(None, operation)
        cancelled = None
        while not worker.done():
            try:
                await asyncio.shield(worker)
            except asyncio.CancelledError as exc:
                cancelled = exc
        doc = worker.result()
        self._check_generation(generation)
        self._cache = doc
        if cancelled is not None:
            raise cancelled
        return doc

    def _check_generation(self, generation: int) -> None:
        if generation != self._generation:
            raise StateFenceError("checkpoint store reset during file operation")

    def _load(self) -> dict[str, str]:
        self._acquire_instance_lock()
        return self._read_file_fresh()

    def _flush(self, doc: dict[str, str], generation: int, epoch: int | None) -> None:
        """Publish the staged document only if it still belongs to this leader."""
        self._path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_path = tempfile.mkstemp(dir=self._path.parent, suffix=".tmp")
        try:
            with os.fdopen(fd, "w") as fh:
                json.dump(doc, fh)
                fh.flush()
                os.fsync(fh.fileno())
            # Unlike the lifetime lock, this also applies to coordinated writers.
            # Keep a stable inode across replacements and lock only publication,
            # so a successor can still advance during a slow staging fsync.
            lock_path = self._path.with_name(self._path.name + ".commit-lock")
            with lock_path.open("ab") as lock:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
                if epoch is not None:
                    self._check_epoch(self.persisted_epoch(), epoch)
                self._check_generation(generation)
                os.replace(tmp_path, self._path)
        except Exception:
            os.unlink(tmp_path)
            raise
        # fsync the parent directory so the rename itself is durable — without
        # it a crash shortly after commit can leave the OLD file (or none).
        dir_fd = os.open(self._path.parent, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

    # ------------------------------------------------------------------
    # CheckpointStore protocol

    def reset(self) -> None:
        """Invalidate the in-memory cache so the next load/commit re-reads the file.

        Called on leadership loss (demote) so a later re-acquisition (promote)
        never serves the stale pre-demotion cache — see issue #48. The
        exclusive-instance lock (if held) is left alone. In-flight work from
        the old generation cannot repopulate the cache.
        """
        self._generation += 1
        self._cache = None

    async def load(self, key: str) -> str | None:
        async with self._lock:
            if self._cache is None or (self._exclusive_lock and self._lock_fd is None):
                doc = await self._run_io(self._load, self._generation)
            else:
                doc = self._cache
            return doc.get(key)

    async def commit(self, key: str, value: str) -> None:
        await self.commit_many({key: value})

    async def commit_many(self, items: Mapping[str, str]) -> None:
        """Merge *items* into the state document with exactly one flush.

        Replaces N per-key commits (N loads + N flushes, each fsyncing twice)
        with one load + one flush for the whole batch — see issue #54.
        """
        await self._update(items, delete=None)

    async def delete(self, key: str) -> None:
        """Remove *key* from the state document (issue #63: checkpoint repair).

        A missing key is a no-op, not an error. Mirrors :meth:`commit_many`'s
        fence-check + epoch-CAS discipline so a stale leader (or a
        lock-bypassing ``--force`` operator racing the real daemon) cannot
        silently corrupt state — deleting the wrong instance's view of it.
        """
        await self._update({}, delete=key)

    async def _update(self, items: Mapping[str, str], *, delete: str | None) -> None:
        generation = self._generation
        async with self._lock:
            self._check_generation(generation)
            # Sample leadership on the loop, never from a later term in the worker.
            if self._fence is not None:
                self._fence()
            epoch = self._epoch_fn() if self._epoch_fn is not None else None
            cached = self._cache if self._epoch_fn is None else None
            updates = dict(items)

            def write() -> dict[str, str]:
                self._acquire_instance_lock()
                doc = self._read_file_fresh() if cached is None else cached.copy()
                if epoch is not None:
                    self._check_epoch(self._parse_epoch(doc), epoch)
                if delete is not None:
                    if delete not in doc:
                        return doc
                    del doc[delete]
                else:
                    doc.update(updates)
                if epoch is not None:
                    doc[_EPOCH_KEY] = str(epoch)
                self._flush(doc, generation, epoch)
                return doc

            # A failed directory fsync may still have replaced the file.
            self._cache = None
            await self._run_io(write, generation)

    def _check_epoch(self, stored: int | None, mine: int) -> None:
        if stored is not None and stored > mine:
            raise StateFenceError(
                f"stale leader (epoch {mine}) rejected: state file {self._path} "
                f"was already advanced to epoch {stored} by a newer leader"
            )
