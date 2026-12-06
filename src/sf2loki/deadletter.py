"""Private local spool for shaped entries; no posting or checkpoint side effects."""

from __future__ import annotations

import asyncio
import fcntl
import json
import os
import re
import stat
import time
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING
from urllib.parse import urlsplit
from uuid import uuid4

from sf2loki.model import CheckpointToken, LogEntry
from sf2loki.obs.logging import get_logger

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator, Mapping

    from sf2loki.config import DeadLetterConfig, LokiConfig
    from sf2loki.obs.metrics import Metrics

log = get_logger(__name__)

_HEADER = b'{"sf2loki_dead_letter":1}\n'
_SEGMENT = re.compile(r"sf2loki-dlq-[0-9]{20}-[0-9a-f]{32}\.ndjson")
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_SAFE_OPEN = os.O_NOFOLLOW | os.O_NONBLOCK
_SPOOL_FILE = re.compile(_SEGMENT.pattern + r"(?:\.(?:failed|replayed))?")


class DeadLetterWriteError(RuntimeError):
    """Capture failed; callers decide how to count the failure and proceed."""


class DeadLetterReadError(RuntimeError):
    """The spool file could not be read safely or contains an invalid record."""


@dataclass(frozen=True, slots=True, repr=False)
class ReplayScope:
    """Exact configured Loki destination; credentials are never recorded."""

    push_url: str
    tenant_id: str | None

    def __post_init__(self) -> None:
        if self.tenant_id is not None and (
            not self.tenant_id or not all(33 <= ord(char) <= 126 for char in self.tenant_id)
        ):
            raise ValueError("invalid dead-letter tenant")
        if not _safe_push_url(self.push_url):
            raise ValueError("unsafe dead-letter push URL")

    @classmethod
    def from_loki(cls, cfg: LokiConfig) -> ReplayScope:
        if cfg.auth_token is not None and cfg.tenant_id is not None and ":" in cfg.tenant_id:
            raise ValueError("invalid dead-letter Basic auth tenant")
        return cls(cfg.url, cfg.tenant_id)


def _safe_push_url(url: str) -> bool:
    # Refuse all queries, including unrecognised parameter names: filtering
    # or stripping a query could hide credential use or change the route.
    if any(char in url for char in "?#\\") or any(
        not char.isprintable() or char.isspace() for char in url
    ):
        return False
    try:
        parsed = urlsplit(url)
        return (
            parsed.scheme in ("http", "https")
            and bool(parsed.hostname and parsed.path)
            and "%" not in parsed.netloc
            and "@" not in parsed.netloc
            and (parsed.port is None or parsed.port > 0)
        )
    except ValueError:
        return False


@dataclass(frozen=True, slots=True, repr=False)
class ReplayEntry:
    """Shaped payload cleared by preflight, without any checkpoint token."""

    timestamp: datetime
    labels: Mapping[str, str]
    line: str
    structured_metadata: Mapping[str, str]


@dataclass(frozen=True, slots=True, repr=False)
class DeadLetterRecord:
    """A stored entry and its capture information. Treat all contents as sensitive."""

    entry: LogEntry
    reason: str
    truncated: bool
    captured_at: datetime
    scope: ReplayScope


def _nanoseconds(delta: timedelta) -> int:
    return ((delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds) * 1000


def _encode(entry: LogEntry, reason: str, truncated: bool, scope: ReplayScope) -> bytes:
    if entry.checkpoint_only or entry.timestamp.utcoffset() is None:
        raise DeadLetterWriteError("dead-letter capture requires a timestamped log row")
    row = {
        "ts_unix_nano": _nanoseconds(entry.timestamp - _EPOCH),
        "labels": dict(entry.labels),
        "structured_metadata": dict(entry.structured_metadata),
        "line": entry.line,
        "reason": reason,
        "destination": {"url": scope.push_url, "tenant_id": scope.tenant_id},
        "checkpoint_key": entry.checkpoint.key,
        "checkpoint_value": entry.checkpoint.value,
        "truncated": truncated,
        "captured_at": datetime.now(UTC).isoformat(timespec="microseconds"),
    }
    return (json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")


@contextmanager
def _fd(path: Path | str, flags: int, *, dir_fd: int | None = None) -> Generator[int]:
    fd = os.open(path, flags, 0o600, dir_fd=dir_fd)
    try:
        yield fd
    finally:
        os.close(fd)


def _private_file(info: os.stat_result) -> bool:
    return (
        stat.S_ISREG(info.st_mode)
        and stat.S_IMODE(info.st_mode) == 0o600
        and info.st_uid == os.geteuid()
        and info.st_nlink == 1
    )


@dataclass(frozen=True, slots=True)
class _Segment:
    name: str
    size: int
    last_write: int


@contextmanager
def _private_directory(path: Path) -> Generator[int]:
    with _fd(path, os.O_RDONLY | os.O_DIRECTORY | _SAFE_OPEN) as fd:
        info = os.fstat(fd)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise OSError("dead-letter directory must be private and owned")
        yield fd


def _segments(directory: int) -> list[_Segment]:
    segments: list[_Segment] = []
    for name in os.listdir(directory):
        if not _SPOOL_FILE.fullmatch(name):
            continue
        if not _private_file(os.stat(name, dir_fd=directory, follow_symlinks=False)):
            continue
        with _fd(name, os.O_RDONLY | _SAFE_OPEN, dir_fd=directory) as fd:
            info = os.fstat(fd)
            if _private_file(info) and os.read(fd, len(_HEADER)) == _HEADER:
                segments.append(_Segment(name, info.st_size, info.st_mtime_ns))
    return sorted(segments, key=lambda segment: (segment.last_write, segment.name))


def _write_all(fd: int, data: bytes) -> None:
    remaining = memoryview(data)
    while remaining:
        count = os.write(fd, remaining)
        if count == 0:
            raise OSError("zero-byte spool write")
        remaining = remaining[count:]


class DeadLetterWriter:
    """Append to a private spool on a local POSIX filesystem.

    The parent must already exist and be trusted. The leaf is created on the
    first write, or checked without changing its permissions. Segment names
    matching the v1 spool namespace are reserved. Each row is bound to the
    resolved destination supplied at capture. The directory and its writers
    must be trusted; records are not signed.
    """

    def __init__(
        self, directory: Path, *, max_bytes: int, max_file_bytes: int, retention: timedelta
    ) -> None:
        if not len(_HEADER) < max_file_bytes <= max_bytes or retention <= timedelta(0):
            raise ValueError("invalid dead-letter spool limits")
        self._directory = directory
        self._max_bytes = max_bytes
        self._max_file_bytes = max_file_bytes
        self._retention_ns = _nanoseconds(retention)
        self._active: tuple[str, ReplayScope] | None = None
        self._capture_lock = asyncio.Lock()

    async def capture(
        self,
        entries: list[LogEntry],
        *,
        reason: str,
        metrics: Metrics,
        resolve_scope: Callable[[Mapping[str, str]], ReplayScope],
        truncated: set[int] | None = None,
    ) -> None:
        """Attempt each drop before checkpoint commit without making spool errors fatal."""

        def write_entries() -> tuple[int, int, int]:
            written = size = errors = 0
            for entry in entries:
                try:
                    size += self.write(
                        entry,
                        reason=reason,
                        scope=resolve_scope(entry.labels),
                        truncated=truncated is not None and id(entry) in truncated,
                    )
                    written += 1
                except Exception:  # noqa: BLE001 - drop-and-commit survives spool errors
                    errors += 1
            return written, size, errors

        async with self._capture_lock:
            written, size, errors = await asyncio.to_thread(write_entries)
        if written:
            metrics.deadletter_entries_written.labels(reason=reason).inc(written)
            metrics.deadletter_bytes_written.inc(size)
        if errors:
            metrics.deadletter_write_errors.inc(errors)
            log.error("could not capture dead-letter entries", entries=errors, reason=reason)

    def write(
        self, entry: LogEntry, *, reason: str, scope: ReplayScope, truncated: bool = False
    ) -> int:
        """Sync one complete row and return its encoded byte count, including LF.

        Run off the event loop. Oversized rows and I/O failures raise
        ``DeadLetterWriteError`` without exposing data or paths. There is no
        batch transaction; earlier successful calls are not rolled back. Pass
        the actual resolved route for this row, not a deployment-wide fallback.
        """
        try:
            data = _encode(entry, reason, truncated, scope)
            if len(_HEADER) + len(data) > self._max_file_bytes:
                raise DeadLetterWriteError("dead-letter record exceeds the file cap")
            self._directory.mkdir(mode=0o700, exist_ok=True)
            with _private_directory(self._directory) as directory:
                # Cooperating writers serialise discovery, pruning and append.
                fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
                self._append(directory, data, scope)
        except OSError, ValueError, TypeError, OverflowError:
            raise DeadLetterWriteError("could not write dead-letter record") from None
        return len(data)

    def _append(self, directory: int, data: bytes, scope: ReplayScope) -> None:
        now = time.time_ns()
        segments = _segments(directory)
        active = next(
            (segment for segment in segments if (segment.name, scope) == self._active), None
        )

        # A replayer holds a segment lock from validation through disposition.
        # New claims need the directory lock, which we hold throughout _append.
        def available(segment: _Segment) -> bool:
            with _fd(segment.name, os.O_RDONLY | _SAFE_OPEN, dir_fd=directory) as fd:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return False
                return True

        if (
            active is not None
            and active.last_write >= now - self._retention_ns
            and active.size + len(data) <= self._max_file_bytes
            and available(active)
        ):
            # If retaining the active file would require pruning itself, start
            # a new one instead. This also covers a reduced spool cap.
            pending = len(data)
        else:
            active = None
            pending = len(_HEADER) + len(data)
        total = sum(segment.size for segment in segments)
        prune: list[str] = []
        for segment in segments:
            if (
                segment.last_write >= now - self._retention_ns
                and total + pending <= self._max_bytes
            ):
                break
            if not available(segment):
                continue
            prune.append(segment.name)
            total -= segment.size
            if segment == active:
                active = None
                pending += len(_HEADER)

        if total + pending > self._max_bytes:
            raise DeadLetterWriteError("dead-letter spool capacity is locked by replay")
        for name in prune:
            os.unlink(name, dir_fd=directory)

        # Do not append to this segment again after an unsuccessful write.
        self._active = None
        if active is None:
            name = f"sf2loki-dlq-{now:020d}-{uuid4().hex}.ndjson"
            with _fd(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, dir_fd=directory) as fd:
                try:
                    os.fchmod(fd, 0o600)
                    _write_all(fd, _HEADER + data)
                    os.fsync(fd)
                    os.fsync(directory)
                except OSError:
                    with suppress(OSError):
                        os.unlink(name, dir_fd=directory)
                    raise
        else:
            name = active.name
            with _fd(name, os.O_WRONLY | os.O_APPEND | _SAFE_OPEN, dir_fd=directory) as fd:
                try:
                    _write_all(fd, data)
                    os.fsync(fd)
                    if prune:
                        os.fsync(directory)
                except OSError:
                    with suppress(OSError):
                        os.ftruncate(fd, active.size)
                    raise
        self._active = name, scope


def build_writer(config: DeadLetterConfig) -> DeadLetterWriter | None:
    if not config.enabled:
        return None
    return DeadLetterWriter(
        config.path,
        max_bytes=config.max_bytes,
        max_file_bytes=config.max_file_bytes,
        retention=config.retention,
    )


def check_spool(path: Path) -> str:
    """Check ownership and access without creating a directory or a probe file."""
    try:
        with _private_directory(path) as directory:
            if not os.access(".", os.R_OK | os.W_OK | os.X_OK, dir_fd=directory):
                raise OSError("dead-letter directory is not accessible")
    except FileNotFoundError:
        if not path.parent.is_dir() or not os.access(path.parent, os.W_OK | os.X_OK):
            raise OSError("dead-letter spool parent must exist and be writable") from None
        return "private spool will be created on capture; writes unverified"
    return "private spool is accessible; writes unverified"


def list_segments(path: Path) -> list[tuple[str, int]]:
    """List pending and retired segments without exposing event content or routes."""
    try:
        with _private_directory(path) as directory:
            fcntl.flock(directory, fcntl.LOCK_SH | fcntl.LOCK_NB)
            return [(segment.name, segment.size) for segment in _segments(directory)]
    except FileNotFoundError:
        return []
    except OSError:
        raise DeadLetterReadError("could not list dead-letter spool") from None


@dataclass(frozen=True, slots=True)
class ClaimedSegment:
    """A pending segment locked against other replayers and cooperating writers."""

    name: str
    directory: int
    fd: int

    def retire(self, *, failed: bool) -> None:
        """Mark the complete segment; a failed segment may contain acknowledged rows."""
        suffix = "failed" if failed else "replayed"
        # Use a separate open file description so unlocking this short critical
        # section is independent of the selection's open directory descriptor.
        with _fd(".", os.O_RDONLY | os.O_DIRECTORY, dir_fd=self.directory) as directory:
            fcntl.flock(directory, fcntl.LOCK_EX)
            current = os.stat(self.name, follow_symlinks=False, dir_fd=directory)
            if not os.path.samestat(current, os.fstat(self.fd)):
                raise DeadLetterReadError("dead-letter segment was replaced")
            _check_retirement_names(directory, self.name)
            os.rename(
                self.name, f"{self.name}.{suffix}", src_dir_fd=directory, dst_dir_fd=directory
            )
            os.fsync(directory)


def _check_retirement_names(directory: int, name: str) -> None:
    for suffix in ("failed", "replayed"):
        try:
            os.stat(f"{name}.{suffix}", follow_symlinks=False, dir_fd=directory)
        except FileNotFoundError:
            continue
        raise DeadLetterReadError("dead-letter segment already has a retirement marker")


@contextmanager
def claim_segments(path: Path, requested: list[Path]) -> Generator[list[ClaimedSegment]]:
    """Lock an entire pending selection before preflight or any network call."""
    with ExitStack() as stack:
        try:
            directory = stack.enter_context(_private_directory(path))
        except FileNotFoundError:
            if requested:
                raise DeadLetterReadError("dead-letter spool does not exist") from None
            yield []
            return
        fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            if requested:
                names: list[str] = []
                for file in requested:
                    if file.parent != Path(".") and (file.absolute().parent != path.absolute()):
                        raise DeadLetterReadError(
                            "choose files in the configured dead-letter spool"
                        )
                    if not _SEGMENT.fullmatch(file.name):
                        raise DeadLetterReadError("choose pending dead-letter .ndjson segments")
                    names.append(file.name)
                ordered = list(dict.fromkeys(names))
            else:
                ordered = sorted(name for name in os.listdir(directory) if _SEGMENT.fullmatch(name))
            claims = []
            for name in ordered:
                _check_retirement_names(directory, name)
                fd = stack.enter_context(_fd(name, os.O_RDONLY | _SAFE_OPEN, dir_fd=directory))
                if not _private_file(os.fstat(fd)):
                    raise DeadLetterReadError("not a private dead-letter file")
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                claims.append(ClaimedSegment(name, directory, fd))
        finally:
            fcntl.flock(directory, fcntl.LOCK_UN)
        yield claims


def _text(obj: object) -> str:
    if not isinstance(obj, str):
        raise TypeError
    obj.encode("utf-8")  # Reject lone surrogates in manually made JSON.
    return obj


def _string_map(obj: object) -> dict[str, str]:
    if not isinstance(obj, dict):
        raise TypeError
    return {_text(key): _text(value) for key, value in obj.items()}


def _decode(data: bytes) -> DeadLetterRecord:
    row = json.loads(data.decode("utf-8"))
    if not isinstance(row, dict):
        raise TypeError
    ns = row["ts_unix_nano"]
    truncated = row["truncated"]
    captured_at = datetime.fromisoformat(_text(row["captured_at"]))
    if type(ns) is not int or ns % 1000 or not isinstance(truncated, bool):
        raise ValueError
    destination = row["destination"]
    if captured_at.utcoffset() is None or not isinstance(destination, dict):
        raise ValueError
    tenant = destination["tenant_id"]
    scope = ReplayScope(_text(destination["url"]), None if tenant is None else _text(tenant))
    entry = LogEntry(
        timestamp=_EPOCH + timedelta(microseconds=ns // 1000),
        labels=_string_map(row["labels"]),
        line=_text(row["line"]),
        structured_metadata=_string_map(row["structured_metadata"]),
        checkpoint=CheckpointToken(_text(row["checkpoint_key"]), _text(row["checkpoint_value"])),
    )
    return DeadLetterRecord(
        entry, _text(row["reason"]), truncated, captured_at.astimezone(UTC), scope
    )


def iter_dead_letters(
    file: Path | ClaimedSegment, *, max_file_bytes: int | None = None
) -> Iterator[DeadLetterRecord]:
    """Inspect a quiescent file. Not a replay API: a valid prefix may be yielded on error."""
    try:
        with ExitStack() as stack:
            fd = (
                file.fd
                if isinstance(file, ClaimedSegment)
                else stack.enter_context(_fd(file, os.O_RDONLY | _SAFE_OPEN))
            )
            os.lseek(fd, 0, os.SEEK_SET)
            stream = stack.enter_context(os.fdopen(fd, "rb", closefd=False))
            info = os.fstat(fd)
            if not _private_file(info):
                raise DeadLetterReadError("not a private dead-letter file")
            remaining = None
            if max_file_bytes is not None:
                if max_file_bytes <= len(_HEADER) or info.st_size > max_file_bytes:
                    raise DeadLetterReadError("dead-letter segment exceeds the file cap")
                remaining = max_file_bytes - len(_HEADER)
            if stream.readline(len(_HEADER)) != _HEADER:
                raise DeadLetterReadError("not a dead-letter v1 file")
            while line := stream.readline(-1 if remaining is None else remaining + 1):
                if remaining is not None:
                    remaining -= len(line)
                    if remaining < 0:
                        raise DeadLetterReadError("dead-letter segment exceeds the file cap")
                if not line.endswith(b"\n"):
                    raise DeadLetterReadError("incomplete dead-letter record")
                yield _decode(line)
    except OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError:
        raise DeadLetterReadError("could not read dead-letter record") from None


def preflight_replay(
    file: Path | ClaimedSegment,
    resolve_scope: Callable[[Mapping[str, str]], ReplayScope | None],
    *,
    max_file_bytes: int,
) -> tuple[ReplayEntry, ...]:
    """Return no entries until the whole private segment and all routes pass.

    Supply a trusted byte cap including the header (normally the writer's
    file cap). Memory is bounded by the decoded form of that much data. The
    caller must keep the segment quiescent and protected from pruning or
    replacement through any later retirement. Preflight does not claim it.

    Resolve each row's labels against a fixed current route snapshot with a
    pure lookup: unknown/unverified routes must not fall back. A later send
    must use that same snapshot, not re-resolve against changed configuration.
    This function does not send, mark, re-shape or expose checkpoints.
    """
    if type(max_file_bytes) is not int:
        raise DeadLetterReadError("invalid dead-letter segment cap")
    entries: list[ReplayEntry] = []
    for record in iter_dead_letters(file, max_file_bytes=max_file_bytes):
        entry = record.entry
        labels = MappingProxyType(entry.labels)
        try:
            scope = resolve_scope(labels)
        except Exception:  # noqa: BLE001 - resolver diagnostics may contain secrets
            raise DeadLetterReadError("could not resolve dead-letter route") from None
        if scope != record.scope:
            raise DeadLetterReadError("dead-letter route does not match capture scope")
        entries.append(
            ReplayEntry(
                entry.timestamp,
                labels,
                entry.line,
                MappingProxyType(entry.structured_metadata),
            )
        )
    if not entries:
        raise DeadLetterReadError("dead-letter segment is empty")
    return tuple(entries)
