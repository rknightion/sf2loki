"""Route batches to per-org Loki destinations without changing the Sink seam."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING

import httpx

from sf2loki.config import LokiConfig
from sf2loki.model import Batch, LogEntry
from sf2loki.obs.logging import get_logger
from sf2loki.obs.metrics import Metrics
from sf2loki.obs.tracing import Tracing
from sf2loki.sinks.base import PermanentSinkError, RetryableSinkError
from sf2loki.sinks.loki.labels import LabelGuardError, guard_static_labels
from sf2loki.sinks.loki.sink import LokiSink

if TYPE_CHECKING:
    from sf2loki.deadletter import DeadLetterWriter

log = get_logger(__name__)


def route_key(labels: Mapping[str, str]) -> str | None:
    """The unlabelled default is distinct from an invalid empty alias."""
    return (labels["org"] or "") if "org" in labels else None


class FanOutSink:
    """Own a Loki sink and client per configured alias, plus an unlabelled default.

    Supply every configured alias, including orgs that inherit the default
    destination. The factory must return a fresh client per call, even for a
    shared URL: HTTPX's cookie jar is mutable tenant-specific state.
    """

    def __init__(
        self,
        default: LokiConfig,
        routes: Mapping[str, LokiConfig],
        *,
        client_factory: Callable[[str], httpx.AsyncClient],
        metrics: Metrics | None = None,
        tracing: Tracing | None = None,
        dead_letter: DeadLetterWriter | None = None,
    ) -> None:
        if "" in routes:
            raise ValueError("Loki fan-out org aliases must not be empty")
        for cfg in (default, *routes.values()):
            guard_static_labels(cfg.labels)
            if "org" in cfg.labels:
                raise LabelGuardError("Static Loki label 'org' would override per-entry routing")

        metrics = metrics if metrics is not None else Metrics()
        self._clients: list[httpx.AsyncClient] = []

        def build(cfg: LokiConfig, org: str | None = None) -> LokiSink:
            client = client_factory(cfg.url)
            if any(client is existing for existing in self._clients):
                raise ValueError("Loki fan-out requires a fresh HTTP client for each route")
            self._clients.append(client)
            return LokiSink(
                cfg, client, metrics=metrics, tracing=tracing, org=org, dead_letter=dead_letter
            )

        self._default = build(default)
        self._routes = {alias: build(cfg, alias) for alias, cfg in routes.items()}

    async def push(self, batch: Batch) -> None:
        """Try every route before requesting replay of the original batch."""
        groups: dict[str | None, list[LogEntry]] = {}
        for entry in batch.entries:
            groups.setdefault(route_key(entry.labels), []).append(entry)

        unroutable = 0
        retryable: RetryableSinkError | None = None
        pending: list[tuple[LokiSink, dict[str, list[LogEntry]], set[int]]] = []
        for alias, entries in groups.items():
            sink = self._default if alias is None else self._routes.get(alias)
            if sink is None:
                unroutable += len(entries)
                continue
            dropped: dict[str, list[LogEntry]] = {}
            truncated: set[int] = set()
            try:
                truncated = await sink._push(Batch(entries), dropped)
            except PermanentSinkError as exc:
                dropped.setdefault(exc.reason, []).extend(entries)
            except RetryableSinkError as exc:
                if retryable is None:
                    retryable = exc
            if dropped:
                pending.append((sink, dropped, truncated))

        if unroutable:
            message = "Loki fan-out found an unknown or empty org alias; holding for replay"
            log.error(message, entries=unroutable)
            raise RetryableSinkError(message)
        if retryable is not None:
            raise retryable

        # The pipeline replays the entire batch on retry, including successful
        # sub-batches. Only attribute a drop once this attempt needs no replay.
        for sink, dropped, truncated in pending:
            await sink._record_drops(dropped, truncated=truncated)

    async def aclose(self) -> None:
        """Close all owned clients, even if one fails to close."""
        clients, self._clients = self._clients, []
        results = await asyncio.gather(
            *(client.aclose() for client in clients), return_exceptions=True
        )
        for result in results:
            if isinstance(result, BaseException):
                raise result
