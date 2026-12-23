"""Org-scoping adapter: wraps a Source so its entries and checkpoints carry an org.

Multi-org deployments run one :class:`~sf2loki.sources.base.Source` per org per
category. :class:`OrgSource` wraps each inner source to:

1. merge the ``org`` stream label (plus the org's own ``sf_org_id`` and
   ``environment``) into every real entry — ``sf_org_id``/``environment`` move
   from deployment-wide static labels to per-entry here, since they differ per
   org (see :func:`sf2loki.sinks.loki.labels.build_static_labels`, single-org path, unchanged);
2. rewrite each entry's checkpoint key to the ``org=<name>:`` prefix so the
   shared state store namespaces cleanly; and
3. hand the inner source an :class:`~sf2loki.state.org_view.OrgCheckpointView`
   so its own ``state.load()`` reads the prefixed key (with a first-org legacy
   fallback for transparent migration).

Single-org (legacy) deployments never construct an ``OrgSource`` — the App uses
sources raw, keeping keys unprefixed and no ``org`` label (bit-identical to
pre-multi-org behaviour).

The inner source's ``name`` is preserved verbatim (e.g. ``"pubsub"``), NOT
prefixed with the org: ``org`` is its own label dimension, so keeping ``source``
clean lets dashboards aggregate a category across orgs and slice by ``org`` when
wanted.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
from collections.abc import AsyncIterator, Awaitable, Callable
from time import monotonic
from typing import TYPE_CHECKING

from sf2loki.auth.jwt_auth import AuthError
from sf2loki.model import CheckpointToken, LogEntry
from sf2loki.obs.logging import get_logger
from sf2loki.sources._lifecycle import closing_events
from sf2loki.state.org_view import OrgCheckpointView, org_prefix

if TYPE_CHECKING:
    from sf2loki.sources.base import Source
    from sf2loki.state.base import CheckpointStore

log = get_logger(__name__)

# Resolves this org's Salesforce org id (usually ``TokenProvider.org_id``); may
# raise if auth is currently failing, in which case sf_org_id is simply omitted
# until it resolves (the entry still carries org + environment).
OrgIdProvider = Callable[[], Awaitable[str]]

# Backoff bounds for the per-org auth-failure supervisor (seconds).
_RETRY_BACKOFF_BASE = 1.0
_RETRY_BACKOFF_MAX = 30.0

# Optional enrichment must not inherit the token provider's entire HTTP retry budget.
_ORG_ID_LOOKUP_TIMEOUT = 5.0
_ORG_ID_RETRY_INTERVAL = 300.0
_USERINFO_HTTP_ERROR = re.compile(r"^userinfo endpoint HTTP [1-5][0-9]{2}\b")


def _org_id_error(exc: Exception) -> str:
    # Do not log raw exception text: older userinfo errors include the response
    # body, token mint errors still can, and JSON errors can quote input data.
    if isinstance(exc, AuthError):
        message = str(exc)
        match = _USERINFO_HTTP_ERROR.match(message)
        if match:
            return match[0]
        if message.partition(":")[0] == "userinfo endpoint unreachable after retries":
            return "userinfo endpoint unreachable after retries"
    if isinstance(exc, TimeoutError):
        return "org ID lookup timed out"
    return type(exc).__name__


class OrgIdentity:
    """Best-effort label lookup and cooldown shared by an org's probe and sources."""

    def __init__(
        self,
        provider: OrgIdProvider,
        *,
        org: str,
        org_id: str | None = None,
        now: Callable[[], float] = monotonic,
    ) -> None:
        self._provider = provider
        self._org = org
        self._org_id = org_id or ""
        self._now = now
        self._retry_at: float | None = None
        self._resolving = False

    async def resolve(self, *, source: str | None = None) -> str:
        """Return the ID, or an empty string without waiting on a sibling lookup.

        The startup probe calls without a source. After a failure, the next
        eligible entry drives recovery; there are no background tasks to drain.
        """
        if self._org_id:
            return self._org_id
        if self._resolving or (self._retry_at is not None and self._now() < self._retry_at):
            return ""
        self._resolving = True
        try:
            async with asyncio.timeout(_ORG_ID_LOOKUP_TIMEOUT):
                org_id = await self._provider()
            if not isinstance(org_id, str) or not org_id.strip():
                raise ValueError("missing or invalid organisation ID")
        # Optional identity must not block delivery even for malformed responses.
        except Exception as exc:  # noqa: BLE001
            self._retry_at = self._now() + _ORG_ID_RETRY_INTERVAL
            if source is None:
                log.error(
                    "Salesforce org ID lookup failed at startup; userinfo requires the "
                    "openid scope, or set orgs[].salesforce.org_id; "
                    "continuing without the sf_org_id label until resolved",
                    org=self._org,
                    error=_org_id_error(exc),
                )
            else:
                log.warning(
                    "Salesforce org ID lookup failed; omitting sf_org_id until resolved",
                    org=self._org,
                    source=source,
                    error=_org_id_error(exc),
                )
            return ""
        finally:
            self._resolving = False
        self._org_id = org_id
        if self._retry_at is not None:
            self._retry_at = None
            log.info("Salesforce org ID lookup recovered", org=self._org, source=source)
        return self._org_id


class OrgSource:
    """Wrap *inner* so its entries/checkpoints are scoped to one org."""

    def __init__(
        self,
        inner: Source,
        *,
        org: str,
        environment: str,
        org_id_provider: OrgIdProvider | None = None,
        identity: OrgIdentity | None = None,
        legacy_fallback: bool = False,
        now: Callable[[], float] | None = None,
    ) -> None:
        self._inner = inner
        # Preserve the inner source's identity (see module docstring).
        self.name = inner.name
        self._org = org
        self._environment = environment
        self._identity = identity
        if self._identity is None and org_id_provider is not None:
            self._identity = OrgIdentity(
                org_id_provider, org=org, now=monotonic if now is None else now
            )
        self._prefix = org_prefix(org)
        self._legacy_fallback = legacy_fallback

    async def _resolve_org_id(self) -> str:
        if self._identity is None:
            return ""
        return await self._identity.resolve(source=self.name)

    async def events(self, state: CheckpointStore, stop: asyncio.Event) -> AsyncIterator[LogEntry]:
        """Yield the inner source's entries, org-scoped, with per-org auth isolation.

        The polling clients (soql/eventlogfile) let an ``AuthError`` from token
        minting ESCAPE their generators — in single-org that crashes the pipeline
        and the process restarts (fine). In multi-org that would take healthy orgs
        down with the failing one, so here it is contained: log, back off (honouring
        ``stop``), and restart the inner generator. The source resumes from its last
        committed checkpoint (at-least-once, same as a process restart), so the
        failing org retries auth reactively while the others keep streaming.
        """
        view = OrgCheckpointView(state, prefix=self._prefix, legacy_fallback=self._legacy_fallback)
        backoff = _RETRY_BACKOFF_BASE
        while not stop.is_set():
            try:
                async with closing_events(self._inner.events(view, stop)) as events:
                    async for entry in events:
                        if not entry.checkpoint_only:
                            extra = {"org": self._org, "environment": self._environment}
                            org_id = await self._resolve_org_id()
                            if org_id:
                                extra["sf_org_id"] = org_id
                            entry.labels = {**entry.labels, **extra}
                        entry.checkpoint = CheckpointToken(
                            key=self._prefix + entry.checkpoint.key, value=entry.checkpoint.value
                        )
                        yield entry
                return  # inner source exhausted normally (finite run)
            except AuthError as exc:
                log.error(
                    "org source auth failing; retrying (other orgs unaffected)",
                    org=self._org,
                    source=self.name,
                    error=str(exc),
                )
                # Wait out the backoff, but wake immediately on shutdown.
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), timeout=backoff)
                    return
                backoff = min(backoff * 2, _RETRY_BACKOFF_MAX)
