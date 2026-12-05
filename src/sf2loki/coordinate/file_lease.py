"""File-lease :class:`Coordinator`: active-passive failover on shared storage.

The leader owns a small JSON lease document — ``{"holder", "expires_at",
"epoch"}`` — on storage shared by every replica (NFS/EFS/a shared volume). It
renews the lease (rewrites ``expires_at``) faster than the ttl; a standby
takes over once the lease has gone stale. Expiry is **wall-clock** because it
must be compared across hosts, so the deployment must keep the replicas
NTP-synced and set the ttl comfortably above worst-case clock skew (see
:class:`FileLeaseConfig`).

Advisory ``flock`` is deliberately not used: it is unreliable over NFS and does
not survive the holder disappearing without a clean release. Lease-expiry with
an atomic tmp+rename write (the same durability pattern the file checkpoint
store uses) is robust to a leader that simply dies.

Races are resolved by "last writer wins on rename" plus a verification re-read:
two standbys can both rename their tmp file over an expired lease; whichever
landed last owns it, so after writing we pause briefly and re-read — if the
holder is no longer us, we lost the race and back off.

``_read`` distinguishes a genuinely absent/corrupt lease (``None``, safe to
contest) from a transient I/O error (``_LeaseReadError``). A standby backs off
in ``_acquire`` because it cannot know whether a live holder exists. A leader
may pause and verify in ``_hold`` to ride out a brief storage blip. If reads
are still failing, it may renew only before the last confirmed expiry and
less than one ttl since the last successful read. At either limit it
surrenders rather than guessing. An unverified write extends neither limit.
After a failed renewal write, retries stop at the confirmed expiry; a visible
rename is not proof that a write which raised an error was durable.

``epoch`` is a monotonically increasing integer fence token written into the
lease: each winning acquisition advances it past the previous lease epoch
and any supplied durable checkpoint epoch. Renewals in ``_hold`` preserve
it verbatim. The ``epoch`` property lets checkpoint stores reject a stale commit
even when the leader's local ``is_leader`` boolean hasn't yet noticed it lost
the lease (see ``base.StateFenceError`` / README HA section).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import tempfile
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from sf2loki.coordinate.base import StateFenceError
from sf2loki.obs.logging import get_logger

if TYPE_CHECKING:
    from pathlib import Path

    from sf2loki.config import FileLeaseConfig

log = get_logger(__name__)

# Fraction of the renew interval to wait between writing a contested lease and
# re-reading it to confirm we won the rename race. Short — just long enough for
# a competing rename to land — and only paid at takeover, never while holding.
_VERIFY_FRACTION = 0.1
_VERIFY_MIN = 0.05
_VERIFY_MAX = 1.0


def _default_utcnow() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True)
class _Lease:
    holder: str
    expires_at: datetime
    epoch: int = 0

    def expired(self, now: datetime) -> bool:
        return now >= self.expires_at


class _LeaseReadError(RuntimeError):
    """A transient (non-``FileNotFoundError``) ``OSError`` reading the lease.

    Raised by :meth:`FileLeaseCoordinator._read` instead of folding into
    ``None`` so callers can distinguish "genuinely absent, safe to claim"
    from "can't tell right now" (e.g. a flaky NFS mount) and avoid a false
    takeover of a lease that may still be live.
    """


class FileLeaseCoordinator:
    """Lease-based leader election over a shared file.

    ``utcnow`` supplies the wall clock written into / compared against the lease
    (injected in tests); ``sleep`` performs the interval waits (injected so
    tests never sleep for real). ``holder`` is the identity written into the
    lease — the app derives ``hostname-pid`` when config leaves it blank.
    ``epoch_floor``, when supplied, reads the current durable checkpoint epoch
    at each claim attempt. If it raises, acquisition fails before the lease is
    written or the pipeline can start with an unverified epoch.
    """

    def __init__(
        self,
        cfg: FileLeaseConfig,
        *,
        holder: str | None = None,
        utcnow: Callable[[], datetime] = _default_utcnow,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        epoch_floor: Callable[[], int | None] | None = None,
    ) -> None:
        self._epoch_floor = epoch_floor
        self._path: Path = cfg.path
        self._ttl: float = cfg.ttl.total_seconds()
        self._renew: float = cfg.renew_interval.total_seconds()
        self._holder: str = holder or cfg.holder_id or f"{os.uname().nodename}-{os.getpid()}"
        self._utcnow = utcnow
        self._sleep = sleep
        self._verify_delay: float = min(
            _VERIFY_MAX, max(_VERIFY_MIN, self._renew * _VERIFY_FRACTION)
        )
        self._is_leader: bool = False
        self._epoch: int = 0
        self._acquired_expires_at: datetime | None = None

    # ------------------------------------------------------------------
    # Fencing contract (consumed by the state store via set_fence)

    @property
    def is_leader(self) -> bool:
        return self._is_leader

    def check_fence(self) -> None:
        """Raise :class:`StateFenceError` unless this instance currently leads.

        Wired into the checkpoint store as a pre-commit fence so a stale leader
        cannot advance checkpoints after losing the lease.
        """
        if not self._is_leader:
            raise StateFenceError(
                f"refusing checkpoint commit: {self._holder} does not hold the "
                f"lease {self._path} (leadership lost) — the new leader owns the "
                "checkpoints now"
            )

    @property
    def holder(self) -> str:
        return self._holder

    @property
    def epoch(self) -> int:
        """The fence epoch of the lease currently held; 0 before the first
        acquisition. Bumped on every winning acquire/takeover, preserved
        across renewals — see the module docstring."""
        return self._epoch

    # ------------------------------------------------------------------
    # Coordinator protocol

    async def run(
        self,
        *,
        on_acquire: Callable[[], Awaitable[None]],
        on_lose: Callable[[], Awaitable[None]],
        stop: asyncio.Event,
    ) -> None:
        """Standby → acquire → on_acquire → hold → on_lose → standby, until stop.

        ``on_acquire`` and ``on_lose`` are awaited in strict alternation: every
        acquisition is paired with exactly one loss via ``try/finally``.
        """
        try:
            while not stop.is_set():
                won = await self._acquire(stop)
                if not won:
                    return  # stop fired while standing by
                self._is_leader = True
                log.info("acquired file lease", holder=self._holder, lease=str(self._path))
                await on_acquire()
                try:
                    await self._hold(stop)
                finally:
                    self._is_leader = False
                    log.info("released file lease", holder=self._holder, lease=str(self._path))
                    await on_lose()
        finally:
            self._is_leader = False

    # ------------------------------------------------------------------
    # Standby / acquire

    async def _acquire(self, stop: asyncio.Event) -> bool:
        """Block until this instance owns the lease; return False if stop fires."""
        while not stop.is_set():
            try:
                lease = self._read()
            except _LeaseReadError as exc:
                # Can't tell whether a holder is live right now -- a transient
                # read error is NOT "absent". Never guess: back off and
                # re-poll exactly like a live foreign holder, without
                # contesting anything.
                log.warning(
                    "cannot read file lease; backing off without contesting",
                    error=str(exc),
                )
                if await self._pause(self._renew, stop):
                    return False
                continue
            now = self._utcnow()
            if lease is None or lease.expired(now):
                # Reconcile with durable state before contesting the lease.
                # Guessing when the floor is unreadable could start a pipeline
                # that pushes to Loki before its first checkpoint is fenced.
                lease_epoch = lease.epoch if lease is not None else 0
                floor = None
                if self._epoch_floor is not None:
                    try:
                        floor = self._epoch_floor()
                    except Exception as exc:
                        log.error(
                            "cannot read checkpoint epoch floor; refusing to acquire file lease",
                            error_type=type(exc).__name__,
                        )
                        raise
                if floor is not None and floor > lease_epoch:
                    log.warning(
                        "checkpoint epoch floor exceeds file lease epoch; advancing past it",
                        lease_epoch=lease_epoch,
                        checkpoint_epoch=floor,
                    )
                    lease_epoch = floor
                new_epoch = lease_epoch + 1
                try:
                    self._write(now, new_epoch)
                except OSError as exc:
                    log.warning("cannot write file lease; retrying", error=str(exc))
                    if await self._pause(self._renew, stop):
                        return False
                    continue
                if await self._pause(self._verify_delay, stop):
                    return False
                try:
                    confirm = self._read()
                except _LeaseReadError:
                    confirm = None
                if (
                    confirm is not None
                    and confirm.holder == self._holder
                    and not confirm.expired(self._utcnow())
                ):
                    self._epoch = confirm.epoch
                    self._acquired_expires_at = confirm.expires_at
                    return True
                # Lost the race to another standby: back off and retry.
                log.info("lost file-lease race; backing off", holder=self._holder)
                if await self._pause(self._verify_delay, stop):
                    return False
            else:
                # A live foreign holder: poll at the renew interval until expiry.
                if await self._pause(self._renew, stop):
                    return False
        return False

    # ------------------------------------------------------------------
    # Hold / renew

    async def _hold(self, stop: asyncio.Event) -> None:
        """Renew the lease until leadership is lost or stop fires."""
        ttl = timedelta(seconds=self._ttl)
        last_confirmed = self._utcnow()
        # on_acquire may have taken up some or all of the original lifetime.
        durable_until = confirmed_until = self._acquired_expires_at

        def confirm_read(lease: _Lease | None) -> datetime:
            nonlocal last_confirmed, confirmed_until
            last_confirmed = self._utcnow()
            if lease is not None:
                # A rename can be visible even if syncing the directory failed.
                confirmed_until = lease.expires_at
                if durable_until is not None:
                    confirmed_until = min(confirmed_until, durable_until)
            return last_confirmed

        def confirmation_deadline() -> datetime:
            read_until = last_confirmed + ttl
            return min(read_until, confirmed_until) if confirmed_until is not None else read_until

        retry_until: datetime | None = None

        def retry_expired() -> bool:
            if retry_until is None or self._utcnow() < retry_until:
                return False
            log.warning(
                "file lease expired while retrying renewal; surrendering", holder=self._holder
            )
            return True

        async def pause_while_holding(seconds: float) -> bool:
            if retry_until is not None:
                remaining = (retry_until - self._utcnow()).total_seconds()
                seconds = min(seconds, max(0.0, remaining))
            return await self._pause(seconds, stop) or retry_expired()

        while not stop.is_set():
            if await pause_while_holding(self._renew):
                return
            # Pause and verify a missing or unreadable lease so that a
            # concurrent standby's claim is honoured rather than overwritten.
            try:
                lease = self._read()
            except _LeaseReadError as exc:
                if self._utcnow() >= confirmation_deadline():
                    log.warning(
                        "cannot read file lease before renew past confirmed validity; surrendering",
                        holder=self._holder,
                        error=str(exc),
                    )
                    return
                log.warning(
                    "cannot read file lease before renew; treating as contested",
                    holder=self._holder,
                    error=str(exc),
                )
                lease = None
            else:
                if lease is not None and lease.holder != self._holder:
                    log.warning(
                        "file lease taken over by another holder; surrendering",
                        holder=self._holder,
                        new_holder=lease.holder,
                    )
                    return
                confirm_read(lease)

            unverified = False
            now = last_confirmed
            if lease is None:
                if await pause_while_holding(self._verify_delay):
                    return
                try:
                    verify = self._read()
                except _LeaseReadError as exc:
                    now = self._utcnow()
                    if confirmed_until is None or now >= confirmation_deadline():
                        log.warning(
                            "cannot verify file lease past confirmed validity; surrendering",
                            holder=self._holder,
                            error=str(exc),
                        )
                        return
                    log.warning(
                        "renewing file lease without verification within confirmed validity",
                        holder=self._holder,
                        error=str(exc),
                    )
                    unverified = True
                else:
                    if verify is not None and verify.holder != self._holder:
                        log.warning(
                            "file lease taken over while unreadable/absent; surrendering",
                            holder=self._holder,
                            new_holder=verify.holder,
                        )
                        return
                    now = confirm_read(verify)
            if retry_expired():
                return
            try:
                self._write(now, self._epoch)
            except OSError as exc:
                retry_until = confirmation_deadline()
                if confirmed_until is None or self._utcnow() >= retry_until:
                    log.warning(
                        "cannot renew file lease past confirmed validity; surrendering",
                        holder=self._holder,
                        error=str(exc),
                    )
                    return
                log.warning("file lease renewal failed; will retry", error=str(exc))
            else:
                durable_until = now + ttl
                if not unverified:
                    confirmed_until = durable_until
                retry_until = None

    # ------------------------------------------------------------------
    # Timing helper

    async def _pause(self, seconds: float, stop: asyncio.Event) -> bool:
        """Sleep up to *seconds*, returning early once stop is set.

        Returns True if stop fired (caller should give up), else False.
        """
        if stop.is_set():
            return True
        sleeper = asyncio.ensure_future(self._sleep(seconds))
        waiter = asyncio.ensure_future(stop.wait())
        try:
            await asyncio.wait({sleeper, waiter}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (sleeper, waiter):
                if not task.done():
                    task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await task
        return stop.is_set()

    # ------------------------------------------------------------------
    # Lease file I/O

    def _read(self) -> _Lease | None:
        """Read + parse the lease.

        ``None`` means genuinely absent (``FileNotFoundError``) or corrupt/
        unparseable content — both are "no claim to honor", safe to treat as
        claimable. Any other ``OSError`` raises :class:`_LeaseReadError`
        instead, so callers never conflate "can't tell right now" with
        "absent". A lease document with no ``epoch`` field (written before
        this field existed) defaults to epoch 0.
        """
        try:
            raw = self._path.read_text(encoding="utf-8")
        except FileNotFoundError, UnicodeDecodeError:
            return None
        except OSError as exc:
            raise _LeaseReadError(str(exc)) from exc
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return None
        if not isinstance(data, dict):
            return None
        holder = data.get("holder")
        expires_raw = data.get("expires_at")
        if not isinstance(holder, str) or not isinstance(expires_raw, str):
            return None
        try:
            expires_at = datetime.fromisoformat(expires_raw)
        except ValueError:
            return None
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=UTC)
        epoch_raw = data.get("epoch", 0)
        epoch = epoch_raw if isinstance(epoch_raw, int) else 0
        return _Lease(holder=holder, expires_at=expires_at, epoch=epoch)

    def _write(self, now: datetime, epoch: int) -> None:
        """Atomically (tmp + rename) write our holder + ``now + ttl`` expiry + epoch."""
        expires_at = now + timedelta(seconds=self._ttl)
        payload = json.dumps(
            {"holder": self._holder, "expires_at": expires_at.isoformat(), "epoch": epoch}
        )
        self._path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_path = tempfile.mkstemp(dir=self._path.parent, suffix=".tmp")
        try:
            with os.fdopen(fd, "w") as fh:
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
        except Exception:
            with contextlib.suppress(OSError):
                os.unlink(tmp_path)
            raise
        os.replace(tmp_path, self._path)
        # Durable rename: fsync the parent directory so a crash right after the
        # rename can't lose the new lease.
        dir_fd = os.open(self._path.parent, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
