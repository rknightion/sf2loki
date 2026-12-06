"""Dead-letter CLI. Deliberately does not build a checkpoint store or the app."""

from __future__ import annotations

import os
import sys
from collections import defaultdict
from contextlib import AsyncExitStack
from typing import TYPE_CHECKING

import httpx
import yaml

from sf2loki.config import ConfigError, load, resolve_loki_routes
from sf2loki.deadletter import (
    DeadLetterReadError,
    ReplayScope,
    claim_segments,
    list_segments,
    preflight_replay,
)
from sf2loki.model import Batch, CheckpointToken, LogEntry
from sf2loki.sinks.base import RetryableSinkError
from sf2loki.sinks.loki.fanout import route_key
from sf2loki.sinks.loki.labels import guard_static_labels
from sf2loki.sinks.loki.sink import LokiSink

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping
    from pathlib import Path

    from sf2loki.config import LokiBatchConfig, LokiConfig


_NO_CHECKPOINT = CheckpointToken("", "")
_HTTP_TIMEOUT = 30.0


def _batches(entries: list[LogEntry], limits: LokiBatchConfig) -> Iterator[Batch]:
    pending: list[LogEntry] = []
    size = 0
    for entry in entries:
        if pending and (
            len(pending) >= limits.max_entries or size + entry.line_nbytes() > limits.max_bytes
        ):
            yield Batch(pending)
            pending = []
            size = 0
        pending.append(entry)
        size += entry.line_nbytes()
    if pending:
        yield Batch(pending)


async def run_deadletter(
    config_path: Path | None, *, command: str, files: list[Path], dry_run: bool
) -> int:
    try:
        cfg = load(config_path)
        default = cfg.sink.loki
        routes = resolve_loki_routes(cfg)
        destinations = {org.name: routes.get(org.name, default) for org in cfg.orgs}
        guard_static_labels(default.labels)
    except ConfigError, ValueError, OSError, yaml.YAMLError:
        print("sf2loki: invalid dead-letter configuration; run --check", file=sys.stderr)
        return 2

    spool = default.dead_letter
    if command == "list":
        try:
            for name, size in list_segments(spool.path):
                print(f"{name}\t{size} bytes")
        except DeadLetterReadError as exc:
            print(f"sf2loki: {exc}", file=sys.stderr)
            return 1
        return 0

    def alias(labels: Mapping[str, str]) -> str | None:
        # Single-org configs can carry a static `org` label without routing.
        return route_key(labels) if destinations else None

    def route_scope(labels: Mapping[str, str]) -> ReplayScope | None:
        # The private spool holds already-shaped entries, including per-source
        # labels (e.g. backfill). The static-label allowlist does not apply here.
        key = alias(labels)
        route = default if key is None else destinations.get(key)
        return None if route is None else ReplayScope.from_loki(route)

    try:
        with claim_segments(spool.path, files) as segments:
            if sum(os.fstat(segment.fd).st_size for segment in segments) > spool.max_bytes:
                raise DeadLetterReadError("selection exceeds spool budget; select fewer files")
            # Preflight the whole selection before building any HTTP clients.
            ready = [
                preflight_replay(segment, route_scope, max_file_bytes=spool.max_file_bytes)
                for segment in segments
            ]
            if dry_run:
                print(f"Dry run: {sum(map(len, ready))} rows in {len(ready)} segments; no sends")
                return 0
            accepted = rejected = 0
            configs: dict[str | None, LokiConfig] = {None: default, **destinations}
            async with AsyncExitStack() as stack:
                sinks: dict[str | None, LokiSink] = {}
                for segment, rows in zip(segments, ready, strict=True):
                    groups: dict[str | None, list[LogEntry]] = defaultdict(list)
                    for row in rows:
                        groups[alias(row.labels)].append(
                            LogEntry(
                                row.timestamp,
                                row.labels,
                                row.line,
                                row.structured_metadata,
                                _NO_CHECKPOINT,
                            )
                        )
                    failed = 0
                    for key, entries in groups.items():
                        if key not in sinks:
                            route = configs[key]
                            client = await stack.enter_async_context(
                                httpx.AsyncClient(timeout=_HTTP_TIMEOUT)
                            )
                            sinks[key] = LokiSink(route, client, org=key)
                        for batch in _batches(entries, configs[key].batch):
                            failed += len(await sinks[key].replay(batch))
                    segment.retire(failed=bool(failed))
                    rejected += failed
                    accepted += len(rows) - failed
        print(f"Acknowledged: {accepted}; permanently rejected: {rejected}")
        return 1 if rejected else 0
    except DeadLetterReadError as exc:
        print(f"sf2loki: {exc}", file=sys.stderr)
    except RetryableSinkError:
        print("sf2loki: Loki did not acknowledge replay; pending segment retained", file=sys.stderr)
    except OSError, ValueError, httpx.HTTPError, httpx.InvalidURL:
        print("sf2loki: could not complete dead-letter replay", file=sys.stderr)
    return 1
