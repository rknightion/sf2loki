"""Asyncio HTTP health server for sf2loki.

Probe endpoints:
  GET /healthz  — liveness:  always 200 "ok" (never degrades for sink outages —
                  data is safe and retried; a restart would not help)
  GET /readyz   — readiness: 200 "ready" | 503 "not ready" | 503 "<degraded reason>"
  GET /statusz  - optional runtime snapshot on the same probe listener

Readiness degradation is pluggable: the app installs a predicate via
:meth:`Health.set_degraded_check` (e.g. "Loki pushes failing for > N minutes")
which is evaluated per /readyz request, so readiness recovers on its own as
soon as the condition clears — no state transitions to manage here.

Design is split into a pure routing helper (decide) and a server class (Health)
so unit tests can exercise routing without touching sockets.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from datetime import date
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, NonNegativeInt

from sf2loki import __version__

_NonNegativeSeconds = Annotated[float, Field(ge=0, allow_inf_nan=False)]


class _StatusModel(BaseModel):
    model_config = ConfigDict(
        extra="forbid", strict=True, frozen=True, revalidate_instances="always"
    )


class StatusLane(_StatusModel):
    """Queue and failure counters for one fixed pipeline lane."""

    queue_depth: NonNegativeInt
    queued_bytes: NonNegativeInt
    n_producers: NonNegativeInt
    failing_since_seconds: _NonNegativeSeconds | None


class StatusLanes(_StatusModel):
    """The supported pipeline lanes; null means that lane is absent."""

    streaming: StatusLane | None = None
    bulk: StatusLane | None = None


class StatusCheckpoint(_StatusModel):
    """The last successful commit time (Unix seconds), or null if not observed."""

    committed_ts: _NonNegativeSeconds | None


class StatusEgress(_StatusModel):
    """Cached daily egress usage and policy, without destinations or credentials."""

    budget_bytes: NonNegativeInt
    used_bytes: NonNegativeInt
    paused: bool
    action: Literal["pause", "drop"]
    day: date


class StatusSnapshot(_StatusModel):
    """Allowlisted, in-memory data for /statusz. No free-form strings or keys.

    ``orgs`` is a tuple of auth health flags in configured org order.
    ``checkpoints`` is a tuple of anonymous slots in stable order chosen by the
    caller, without keys, replay IDs or watermark values. Use null commit times
    for slots with no observed commit. ``egress`` is null without a governor.
    """

    uptime_seconds: _NonNegativeSeconds
    leader: bool
    ready: bool
    orgs: tuple[bool, ...]
    lanes: StatusLanes
    checkpoints: tuple[StatusCheckpoint, ...]
    egress: StatusEgress | None


def decide(
    path: str,
    *,
    ready: bool,
    degraded_reason: str | None = None,
    not_ready_reason: str = "not ready",
    status_body: str | None = None,
) -> tuple[int, str]:
    """Return (status_code, body) for the given request path and readiness state.

    ``degraded_reason`` only affects /readyz, and only once the service went
    ready at all (startup "not ready" wins over degradation). ``not_ready_reason``
    is the /readyz body while not ready (e.g. "standby" for a passive replica).
    ``status_body`` enables /statusz only when a rendered snapshot is supplied.
    """
    if path == "/healthz":
        return 200, "ok"
    if path == "/readyz":
        if not ready:
            return 503, not_ready_reason
        if degraded_reason:
            return 503, degraded_reason
        return 200, "ready"
    if path == "/statusz" and status_body is not None:
        return 200, status_body
    return 404, "not found"


_REASON_PHRASES: dict[int, str] = {
    200: "OK",
    404: "Not Found",
    503: "Service Unavailable",
}


class Health:
    """Minimal asyncio HTTP health server.

    ``read_timeout`` bounds how long a connected client may take to send its
    request; a client that connects and never sends would otherwise hold a
    coroutine + fd forever.
    """

    def __init__(self, *, read_timeout: float = 5.0) -> None:
        self._ready: bool = False
        self._not_ready_reason: str = "not ready"
        self._server: asyncio.Server | None = None
        self._read_timeout: float = read_timeout
        self._degraded_check: Callable[[], str | None] | None = None
        self._status_provider: Callable[[], StatusSnapshot] | None = None
        self.port: int = 0  # set after start(); reflects actual bound port

    @property
    def ready(self) -> bool:
        return self._ready

    def set_degraded_check(self, check: Callable[[], str | None]) -> None:
        """Install a readiness-degradation predicate, evaluated per /readyz request.

        Returning a reason string makes /readyz report 503 with that body;
        returning None means healthy. /healthz is never affected.
        """
        self._degraded_check = check

    def set_status_provider(self, provider: Callable[[], StatusSnapshot]) -> None:
        """Enable GET /statusz on this probe listener, with no added access controls.

        App installs this by default on the existing probe listener, intended for
        trusted networks. The provider must only read bounded, in-memory state
        on the event loop: no I/O, awaits, store reads or metric collection.
        Never copy config, credentials, identifiers, endpoints, path or reason
        text, checkpoint cursors or arbitrary metadata.
        """
        self._status_provider = provider

    def effectively_ready(self) -> bool:
        """Return the /readyz decision without exposing the reason text."""
        return self._probe_response("/readyz")[0] == 200

    def set_ready(self) -> None:
        self._ready = True

    def set_not_ready(self, reason: str = "not ready") -> None:
        """Mark not ready; *reason* becomes the /readyz body (e.g. "standby")."""
        self._ready = False
        self._not_ready_reason = reason

    async def start(self, addr: str) -> None:
        """Start listening on *addr* (e.g. ':8080' or '0.0.0.0:8080').

        Use ':0' to let the OS assign an ephemeral port; read it back from self.port.
        """
        host, _, port_str = addr.rpartition(":")
        host = host or "0.0.0.0"  # bind all interfaces so container health probes can reach it
        port = int(port_str)

        self._server = await asyncio.start_server(
            self._handle,
            host=host,
            port=port,
        )
        # Discover the actual bound port (important when port=0)
        sock = self._server.sockets[0]
        self.port = sock.getsockname()[1]
        await self._server.start_serving()

    async def stop(self) -> None:
        """Stop the server and wait for all connections to close."""
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            try:
                async with asyncio.timeout(self._read_timeout):
                    request_line = await reader.readline()
                    # Drain remaining headers until blank line
                    while True:
                        line = await reader.readline()
                        if line in (b"\r\n", b"\n", b""):
                            break
            except TimeoutError:
                # Slow/silent client: drop the connection, free the coroutine/fd.
                return

            # Parse: b"GET /path HTTP/1.1\r\n"
            parts = request_line.split()
            path = parts[1].decode("utf-8", errors="replace") if len(parts) >= 2 else "/"

            status, body = self._route(path, is_get=bool(parts) and parts[0] == b"GET")
            reason = _REASON_PHRASES.get(status, "")
            headers = ""
            if path == "/statusz" and status != 404:
                headers = "Cache-Control: no-store\r\n"
                if status == 200:
                    headers += "Content-Type: application/json\r\n"
            body_bytes = body.encode()
            response = (
                f"HTTP/1.1 {status} {reason}\r\n"
                f"Content-Length: {len(body_bytes)}\r\n"
                f"Connection: close\r\n"
                f"{headers}\r\n"
            ).encode() + body_bytes
            writer.write(response)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    def _route(self, path: str, *, is_get: bool) -> tuple[int, str]:
        if path == "/statusz":
            status_body = None
            if is_get and self._status_provider is not None:
                try:
                    snapshot = StatusSnapshot.model_validate(self._status_provider())
                    status_body = json.dumps(
                        {"version": __version__, **snapshot.model_dump(mode="json")}
                    )
                except Exception:  # noqa: BLE001 - provider failures must not leak or break the probe listener
                    return 503, "status unavailable"
            return decide(path, ready=self._ready, status_body=status_body)

        return self._probe_response(path)

    def _probe_response(self, path: str) -> tuple[int, str]:
        degraded = self._degraded_check() if self._degraded_check is not None else None
        return decide(
            path,
            ready=self._ready,
            degraded_reason=degraded,
            not_ready_reason=self._not_ready_reason,
        )
