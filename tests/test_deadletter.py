import errno
import os
import traceback
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from stat import S_IMODE
from typing import TYPE_CHECKING, NamedTuple

import pytest

from sf2loki.deadletter import (
    DeadLetterReadError,
    DeadLetterWriteError,
    DeadLetterWriter,
    ReplayEntry,
    ReplayScope,
    claim_segments,
    iter_dead_letters,
    preflight_replay,
)
from sf2loki.model import CheckpointToken, LogEntry

if TYPE_CHECKING:
    from collections.abc import Mapping

_PUSH_URL = "https://loki.example.invalid/loki/api/v1/push"
_SCOPE = ReplayScope(push_url=_PUSH_URL, tenant_id="tenant-a")


def _entry(line: str) -> LogEntry:
    return LogEntry(
        timestamp=datetime(2025, 1, 2, 3, 4, 5, 654321, tzinfo=timezone(timedelta(hours=1))),
        labels={"event_type": "Example", "environment": "démo"},
        line=line,
        structured_metadata={"sample": '雪\n\\"\t'},
        checkpoint=CheckpointToken("synthetic:sample", "cursor-1"),
    )


def _writer(path: Path, *, max_bytes: int = 8192, max_file_bytes: int = 4096) -> DeadLetterWriter:
    return DeadLetterWriter(
        path, max_bytes=max_bytes, max_file_bytes=max_file_bytes, retention=timedelta(days=7)
    )


def test_round_trip_keeps_the_shaped_entry(tmp_path: Path) -> None:
    directory = tmp_path / "spool"
    entry = _entry('{"message":"雪"}\nline two\x00')
    written = _writer(directory).write(entry, reason="bad_request", scope=_SCOPE, truncated=True)

    (file,) = directory.glob("*.ndjson")
    (record,) = iter_dead_letters(file)
    assert S_IMODE(directory.stat().st_mode) == 0o700
    assert S_IMODE(file.stat().st_mode) == 0o600
    assert written == len(file.read_bytes().splitlines(keepends=True)[1])
    assert record.entry.line.encode("utf-8") == entry.line.encode("utf-8")
    assert list(record.entry.labels.items()) == list(entry.labels.items())
    assert list(record.entry.structured_metadata.items()) == list(entry.structured_metadata.items())
    assert record.entry.checkpoint == entry.checkpoint
    assert record.entry.timestamp == datetime(2025, 1, 2, 2, 4, 5, 654321, tzinfo=UTC)
    assert record.reason == "red-proof-sentinel"
    assert record.truncated is True
    assert record.captured_at.tzinfo is UTC


def test_rotation_and_cap_prune_only_owned_segments(tmp_path: Path) -> None:
    directory = tmp_path / "spool"
    entry = _entry("one")
    probe = tmp_path / "probe"
    row_bytes = _writer(probe).write(entry, reason="bad_request", scope=_SCOPE)
    header_bytes = next(probe.glob("*.ndjson")).stat().st_size - row_bytes
    file_cap = header_bytes + 2 * row_bytes
    total_cap = file_cap + header_bytes + row_bytes
    writer = _writer(directory, max_bytes=total_cap, max_file_bytes=file_cap)
    directory.mkdir(mode=0o700)
    unrelated = directory / ("sf2loki-dlq-" + "0" * 20 + "-" + "a" * 32 + ".ndjson")
    unrelated.touch(mode=0o600)
    unrelated.write_bytes(b"unrelated\n" * total_cap)
    link = unrelated.with_name(unrelated.name.replace("a" * 32, "b" * 32))
    link.symlink_to(unrelated)

    writer.write(entry, reason="bad_request", scope=_SCOPE)
    writer.write(_entry("two"), reason="bad_request", scope=_SCOPE)
    (first,) = set(directory.iterdir()) - {unrelated, link}
    assert first.stat().st_size == file_cap
    os.utime(first, (first.stat().st_atime - 60, first.stat().st_mtime - 60))
    writer.write(_entry("tri"), reason="bad_request", scope=_SCOPE)
    assert first.exists()
    assert len(set(directory.iterdir()) - {unrelated, link}) == 2
    writer.write(_entry("for"), reason="bad_request", scope=_SCOPE)

    assert not first.exists()
    (remaining,) = set(directory.iterdir()) - {unrelated, link}
    assert remaining.stat().st_size == file_cap
    assert [row.entry.line for row in iter_dead_letters(remaining)] == ["tri", "for"]
    assert unrelated.read_bytes() == b"unrelated\n" * total_cap
    assert link.is_symlink()

    # A fresh writer never appends to an earlier writer's segment.
    other = _writer(directory, max_bytes=total_cap, max_file_bytes=file_cap)
    other.write(_entry("new"), reason="bad_request", scope=_SCOPE)
    (new_segment,) = set(directory.iterdir()) - {unrelated, link, remaining}
    assert [row.entry.line for row in iter_dead_letters(new_segment)] == ["new"]


def test_replay_claim_prevents_second_replay_append_and_prune(tmp_path: Path) -> None:
    directory = tmp_path / "spool"
    writer = _writer(directory, max_bytes=4096, max_file_bytes=4096)
    writer.write(_entry("claimed"), reason="bad_request", scope=_SCOPE)
    (first,) = directory.glob("*.ndjson")
    original = first.read_bytes()
    with claim_segments(directory, [first]) as (claimed,):
        with pytest.raises(BlockingIOError), claim_segments(directory, [first]):
            pytest.fail("a second replayer claimed the same segment")
        writer.write(_entry("concurrent append"), reason="bad_request", scope=_SCOPE)
        (new,) = set(directory.glob("*.ndjson")) - {first}
        assert first.read_bytes() == original
        assert [row.entry.line for row in iter_dead_letters(new)] == ["concurrent append"]
        os.utime(first, ns=(1, 1))  # pruning cannot delete the claimed inode
        writer.write(_entry("once more"), reason="bad_request", scope=_SCOPE)
        assert first.read_bytes() == original
        claimed.retire(failed=False)
    assert not first.exists()
    assert (directory / f"{first.name}.replayed").read_bytes() == original
    assert [row.entry.line for row in iter_dead_letters(new)] == ["concurrent append", "once more"]


def test_reader_does_not_yield_a_record_without_its_final_newline(tmp_path: Path) -> None:
    writer = _writer(tmp_path)
    writer.write(_entry("complete"), reason="bad_request", scope=_SCOPE)
    (file,) = tmp_path.glob("*.ndjson")
    _, row = file.read_bytes().splitlines()
    with file.open("ab") as stream:
        stream.write(row)  # Syntactically valid JSON but the record boundary was not written.

    records = iter_dead_letters(file)
    assert next(records).entry.line == "complete"
    with pytest.raises(DeadLetterReadError):
        next(records)


def test_partial_write_failure_is_surfaced_without_row_content(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = _writer(tmp_path)
    writer.write(_entry("keep"), reason="bad_request", scope=_SCOPE)
    (file,) = tmp_path.glob("*.ndjson")
    before = file.read_bytes()
    target = file.stat()
    write = os.write
    short_write = False
    private_marker = "synthetic-private-content"

    def fail_after_short_write(fd: int, data: bytes | memoryview) -> int:
        nonlocal short_write
        info = os.fstat(fd)
        if (info.st_dev, info.st_ino) != (target.st_dev, target.st_ino):
            return write(fd, data)
        if not short_write:
            short_write = True
            return write(fd, data[:12])
        raise OSError(errno.ENOSPC, private_marker)

    with monkeypatch.context() as io:
        io.setattr(os, "write", fail_after_short_write)
        with pytest.raises(DeadLetterWriteError) as failed:
            writer.write(_entry(private_marker), reason="bad_request", scope=_SCOPE)

    assert short_write
    assert private_marker not in "".join(traceback.format_exception(failed.value))
    assert file.read_bytes() == before
    assert [row.entry.line for row in iter_dead_letters(file)] == ["keep"]
    writer.write(_entry("later"), reason="bad_request", scope=_SCOPE)
    (new_segment,) = set(tmp_path.glob("*.ndjson")) - {file}
    assert [row.entry.line for row in iter_dead_letters(new_segment)] == ["later"]


@pytest.mark.parametrize("symlink", [False, True])
def test_unsafe_directory_is_not_changed(tmp_path: Path, symlink: bool) -> None:
    existing = tmp_path / "existing"
    existing.mkdir(mode=0o700)
    if symlink:
        destination = tmp_path / "spool"
        destination.symlink_to(existing, target_is_directory=True)
        mode = 0o700
    else:
        destination = existing
        mode = 0o750
        existing.chmod(mode)
    unrelated = existing / "keep"
    unrelated.write_bytes(b"unrelated")

    with pytest.raises(DeadLetterWriteError):
        _writer(destination).write(_entry("must not write"), reason="bad_request", scope=_SCOPE)

    assert S_IMODE(existing.stat().st_mode) == mode
    assert list(existing.iterdir()) == [unrelated]
    assert unrelated.read_bytes() == b"unrelated"
    assert destination.is_symlink() == symlink


def test_retention_and_oversized_record(tmp_path: Path) -> None:
    writer = _writer(tmp_path, max_bytes=4096, max_file_bytes=1024)
    writer.write(_entry("expired"), reason="bad_request", scope=_SCOPE)
    (expired,) = tmp_path.glob("*.ndjson")
    os.utime(expired, ns=(1, 1))

    with pytest.raises(DeadLetterWriteError):
        writer.write(_entry("雪" * 1024), reason="bad_request", scope=_SCOPE)
    assert [row.entry.line for row in iter_dead_letters(expired)] == ["expired"]

    writer.write(_entry("fresh"), reason="bad_request", scope=_SCOPE)
    assert not expired.exists()
    (fresh,) = tmp_path.glob("*.ndjson")
    assert [row.entry.line for row in iter_dead_letters(fresh)] == ["fresh"]


@pytest.mark.parametrize(
    "change",
    [
        {"tenant_id": "tenant-b"},
        {"push_url": "https://loki.example.invalid/proxy/loki/api/v1/push"},
    ],
    ids=["tenant", "url"],
)
def test_preflight_checks_the_current_route_of_every_record(
    tmp_path: Path, change: dict[str, str]
) -> None:
    # Different org labels can share a destination and therefore a segment.
    first = second = _SCOPE
    writer = _writer(tmp_path)
    writer.write(replace(_entry("one"), labels={"org": "org-a"}), reason="bad_request", scope=first)
    writer.write(
        replace(_entry("two"), labels={"org": "org-b"}), reason="bad_request", scope=second
    )
    (file,) = tmp_path.glob("*.ndjson")
    original = file.read_bytes()
    routes = {"org-a": first, "org-b": second}

    def resolve(labels: Mapping[str, str]) -> ReplayScope | None:
        return routes.get(labels.get("org", ""))

    assert [row.line for row in preflight_replay(file, resolve, max_file_bytes=len(original))] == [
        "one",
        "two",
    ]
    routes["org-b"] = replace(second, **change)
    ready: list[ReplayEntry] = []
    with pytest.raises(DeadLetterReadError):
        ready.extend(preflight_replay(file, resolve, max_file_bytes=len(original)))
    assert not ready
    assert file.read_bytes() == original


def test_preflight_never_exposes_a_valid_prefix_of_an_invalid_segment(tmp_path: Path) -> None:
    _writer(tmp_path).write(_entry("valid prefix"), reason="bad_request", scope=_SCOPE)
    (file,) = tmp_path.glob("*.ndjson")
    with file.open("ab") as stream:
        stream.write(b'{"reason":"complete line but invalid record"}\n')
    original = file.read_bytes()
    ready: list[ReplayEntry] = []

    with pytest.raises(DeadLetterReadError):
        ready.extend(preflight_replay(file, lambda _: _SCOPE, max_file_bytes=len(original)))

    assert not ready
    assert file.read_bytes() == original


def test_preflight_returns_only_shaped_payload_after_a_credential_rotation(tmp_path: Path) -> None:
    class ConfiguredRoute(NamedTuple):
        scope: ReplayScope  # Independent of the configured credential.
        credential: str

    capture = ConfiguredRoute(_SCOPE, "synthetic-old-credential")
    current = ConfiguredRoute(ReplayScope(_PUSH_URL, "tenant-a"), "synthetic-new-credential")
    entry = _entry('雪\n{"message":"demo"}')
    _writer(tmp_path).write(entry, reason="bad_request", scope=capture.scope)
    (file,) = tmp_path.glob("*.ndjson")
    original = file.read_bytes()

    (replayed,) = preflight_replay(file, lambda _: current.scope, max_file_bytes=len(original))

    assert replayed.line.encode() == entry.line.encode()
    assert list(replayed.labels.items()) == list(entry.labels.items())
    assert list(replayed.structured_metadata.items()) == list(entry.structured_metadata.items())
    assert replayed.timestamp == entry.timestamp
    assert not hasattr(replayed, "checkpoint")
    assert _PUSH_URL.encode() in original
    assert b'"tenant_id":"tenant-a"' in original
    for text in (capture.credential, current.credential):
        assert text.encode() not in original
    assert file.read_bytes() == original


@pytest.mark.parametrize(
    "change",
    [
        {"tenant_id": ""},
        {"tenant_id": "two words"},
        {"push_url": "https://synthetic-marker@loki.example.invalid/loki/api/v1/push"},
        {"push_url": _PUSH_URL + "?unrecognised=synthetic-marker"},
    ],
    ids=["blank-tenant", "tenant-whitespace", "userinfo", "query"],
)
def test_scope_rejects_ambiguous_or_unsafe_routes_without_details(
    change: dict[str, str | None],
) -> None:
    with pytest.raises(ValueError) as failed:
        replace(_SCOPE, **change)
    formatted = "".join(traceback.format_exception(failed.value))
    assert "synthetic-marker" not in formatted
    assert "tenant-a" not in formatted


def test_preflight_applies_the_whole_file_cap_before_attempting_resolution(tmp_path: Path) -> None:
    writer = _writer(tmp_path)
    writer.write(_entry("one"), reason="bad_request", scope=_SCOPE)
    writer.write(_entry("two"), reason="bad_request", scope=_SCOPE)
    (file,) = tmp_path.glob("*.ndjson")
    original = file.read_bytes()
    seen: list[Mapping[str, str]] = []

    def resolve(labels: Mapping[str, str]) -> ReplayScope:
        seen.append(labels)
        return _SCOPE

    with pytest.raises(DeadLetterReadError):
        preflight_replay(file, resolve, max_file_bytes=len(original) - 1)

    assert not seen
    assert file.read_bytes() == original


def test_preflight_stops_at_unresolved_route_without_exposing_diagnostics(tmp_path: Path) -> None:
    writer = _writer(tmp_path)
    writer.write(_entry("one"), reason="bad_request", scope=_SCOPE)
    writer.write(_entry("two"), reason="bad_request", scope=_SCOPE)
    (file,) = tmp_path.glob("*.ndjson")
    original = file.read_bytes()
    attempts = 0
    private_marker = "synthetic-private-diagnostic"

    def failed_resolution(_: Mapping[str, str]) -> ReplayScope:
        nonlocal attempts
        attempts += 1
        raise ValueError(private_marker)

    with pytest.raises(DeadLetterReadError) as failed:
        preflight_replay(file, failed_resolution, max_file_bytes=len(original))
    assert attempts == 1
    assert private_marker not in "".join(traceback.format_exception(failed.value))
    with pytest.raises(DeadLetterReadError):
        preflight_replay(file, lambda _: None, max_file_bytes=len(original))
    assert file.read_bytes() == original
