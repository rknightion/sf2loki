"""ApexLog Tooling-API client: lists debug-log metadata via SOQL, downloads bodies.

Ref: issue #33. ApexLog + TraceFlag are Tooling-API sObjects, so listing goes
through an internal tooling-mode :class:`~sf2loki.salesforce.soql_client.SoqlClient`
(reusing its pagination / 401-retry / throttle handling). Bodies are downloaded
one REST call at a time from ``/tooling/sobjects/ApexLog/<id>/Body``.

All failures surface as the :class:`ApexLogError` family; a 403
``REQUEST_LIMIT_EXCEEDED`` raises :class:`ApexLogThrottledError` so callers back
off until the next poll instead of hammering an exhausted API budget.
"""

from __future__ import annotations

import asyncio
import random
from collections.abc import Buffer, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import SupportsFloat, SupportsIndex, cast

import httpx

from sf2loki.auth.jwt_auth import TokenProvider
from sf2loki.config import SalesforceConfig
from sf2loki.obs.metrics import Metrics
from sf2loki.salesforce.soql_client import (
    SoqlClient,
    SoqlError,
    SoqlThrottledError,
    escape_soql_string,
    is_salesforce_id,
    to_soql_datetime_literal,
)

_REQUEST_LIMIT_ERROR_CODE = "REQUEST_LIMIT_EXCEEDED"
_BODY_RETRY_DELAYS = (0.5, 1.5)  # two retries, plus at most one auth refresh
_BODY_RETRY_AFTER_CAP = 10.0


async def _wait_before_body_retry(delay: float, retry_after: str = "") -> None:
    delay *= random.uniform(0.8, 1.2)  # jitter, not cryptographic
    with suppress(ValueError):
        delay = min(max(delay, float(retry_after)), _BODY_RETRY_AFTER_CAP)
    await asyncio.sleep(delay)


# Fields selected for each ApexLog row (metadata only — the body is a separate
# blob download).
_APEXLOG_FIELDS = (
    "Id, LogUserId, LogLength, Operation, Request, Status, StartTime, "
    "Application, DurationMilliseconds, Location"
)


class ApexLogError(Exception):
    """Raised when an ApexLog listing or body download fails (HTTP/SOQL/transport)."""


class ApexLogThrottledError(ApexLogError):
    """Raised on a 403 REQUEST_LIMIT_EXCEEDED — back off until the next poll."""


def _as_int(value: object) -> int:
    """Coerce a Salesforce numeric field to int, tolerating floats / None."""
    if value is None:
        return 0
    try:
        # Attempt the conversion without changing which types float() accepts at runtime.
        return int(float(cast("str | Buffer | SupportsFloat | SupportsIndex", value)))
    except TypeError, ValueError:
        return 0


@dataclass(frozen=True, slots=True)
class ApexLogMeta:
    """Metadata for one ApexLog row (body fetched separately by id)."""

    id: str
    log_user_id: str
    log_length: int
    operation: str
    request: str
    status: str
    start_time: str
    application: str
    duration_ms: int
    location: str


class ApexLogClient:
    """Lists ApexLog metadata via the Tooling API and downloads log bodies."""

    def __init__(
        self,
        sf_cfg: SalesforceConfig,
        tokens: TokenProvider,
        client: httpx.AsyncClient,
        *,
        metrics: Metrics | None = None,
    ) -> None:
        self._cfg = sf_cfg
        self._tokens = tokens
        self._client = client
        self._metrics = metrics if metrics is not None else Metrics()
        self._soql = SoqlClient(sf_cfg, tokens, client, metrics=self._metrics, tooling=True)

    async def list_logs(
        self, since: str, users: Sequence[str], page_size: int, since_id: str = ""
    ) -> list[ApexLogMeta]:
        """List ApexLog rows ordered by ``(StartTime, Id)`` ascending.

        *since* is passed through :func:`to_soql_datetime_literal` (a raw
        Salesforce ``…+0000`` value echoed from a checkpoint is not a legal SOQL
        literal). When *users* is non-empty a ``LogUser.Username IN (...)`` filter
        is added (usernames are validated by config to a safe charset).

        *since_id* is the compound-cursor tiebreak: when supplied, the cursor
        predicate is ``StartTime > since OR (StartTime = since AND Id >
        since_id)`` instead of the plain ``StartTime >= since`` used on the
        first-ever poll (no prior Id to resume from). Without the Id tiebreak, a
        page of >``page_size`` rows sharing one ``StartTime`` would return the
        identical page forever — the watermark can only advance to a StartTime
        that a full page doesn't exceed. ``ORDER BY StartTime ASC, Id ASC`` makes
        the (StartTime, Id) pair a total order so repeated calls with an
        advancing since_id always make forward progress within a tied StartTime.
        A non-empty *since_id* that is not a Salesforce Id raises :class:`ApexLogError`.
        """
        ts_literal = to_soql_datetime_literal(since)
        if since_id:
            if not is_salesforce_id(since_id):
                raise ApexLogError("ApexLog listing: invalid Id cursor")
            escaped_id = escape_soql_string(since_id)
            where = [
                f"(StartTime > {ts_literal} OR (StartTime = {ts_literal} AND Id > '{escaped_id}'))"
            ]
        else:
            where = [f"StartTime >= {ts_literal}"]
        if users:
            joined = ",".join(f"'{u}'" for u in users)
            where.append(f"LogUser.Username IN ({joined})")
        soql = (
            f"SELECT {_APEXLOG_FIELDS} FROM ApexLog "
            f"WHERE {' AND '.join(where)} "
            f"ORDER BY StartTime ASC, Id ASC LIMIT {page_size}"
        )
        logs: list[ApexLogMeta] = []
        try:
            async for r in self._soql.query(soql):
                log_id = str(r.get("Id", ""))
                if not is_salesforce_id(log_id):
                    # Fail the whole page so the checkpoint cannot advance past the row.
                    raise ApexLogError("ApexLog listing: missing or invalid Id")
                logs.append(
                    ApexLogMeta(
                        id=log_id,
                        log_user_id=str(r.get("LogUserId", "")),
                        log_length=_as_int(r.get("LogLength")),
                        operation=str(r.get("Operation", "")),
                        request=str(r.get("Request", "")),
                        status=str(r.get("Status", "")),
                        start_time=str(r.get("StartTime", "")),
                        application=str(r.get("Application", "")),
                        duration_ms=_as_int(r.get("DurationMilliseconds")),
                        location=str(r.get("Location", "")),
                    )
                )
        except SoqlThrottledError as exc:
            raise ApexLogThrottledError(f"ApexLog listing throttled: {exc}") from exc
        except SoqlError as exc:
            raise ApexLogError(f"ApexLog listing failed: {exc}") from exc
        return logs

    async def count_active_traceflags(self) -> int:
        """Number of currently-active TraceFlags (ExpirationDate in the future).

        Used by ``doctor`` to warn when apexlog is enabled but nothing is
        generating logs. Counts up to one page (200) — enough for a boolean-ish
        health signal.
        """
        now_literal = to_soql_datetime_literal(datetime.now(UTC).isoformat())
        soql = f"SELECT Id FROM TraceFlag WHERE ExpirationDate > {now_literal} LIMIT 200"
        count = 0
        try:
            async for _ in self._soql.query(soql):
                count += 1
        except SoqlThrottledError as exc:
            raise ApexLogThrottledError(f"TraceFlag count throttled: {exc}") from exc
        except SoqlError as exc:
            raise ApexLogError(f"TraceFlag count failed: {exc}") from exc
        return count

    async def download_body(self, log_id: str) -> str:
        """Download a body within ``max_body_bytes`` with bounded transient retries.

        Transport errors, 429 and 5xx share a two-retry budget. One 401 refresh
        is independent of it; an exhausted Salesforce API budget aborts immediately.
        """
        if not is_salesforce_id(log_id):
            raise ApexLogError("ApexLog body download: invalid Id")
        tok = await self._tokens.token()
        delays = iter(_BODY_RETRY_DELAYS)
        refreshed = False
        while True:
            url = (
                f"{tok.instance_url}/services/data/v{self._cfg.api_version}"
                f"/tooling/sobjects/ApexLog/{log_id}/Body"
            )
            headers = {"Authorization": f"Bearer {tok.value}"}
            try:
                resp = await self._client.get(url, headers=headers)
            except httpx.HTTPError as exc:
                self._metrics.apexlog_download_errors.labels(reason="transport").inc()
                if (delay := next(delays, None)) is None:
                    raise ApexLogError(
                        f"ApexLog body download failed for {log_id}: {type(exc).__name__}: {exc}"
                    ) from exc
                await _wait_before_body_retry(delay)
                continue

            if resp.is_success:
                self._metrics.apexlog_download_bytes.inc(len(resp.content))
                return resp.text

            self._metrics.apexlog_download_errors.labels(reason=f"HTTP {resp.status_code}").inc()
            if resp.status_code == 401 and not refreshed:
                refreshed = True
                self._tokens.invalidate(tok)
                tok = await self._tokens.token()
                continue
            if resp.status_code == 403 and _REQUEST_LIMIT_ERROR_CODE in resp.text:
                self._metrics.salesforce_api_throttled.labels(api="apexlog_body").inc()
                raise ApexLogThrottledError(
                    f"ApexLog body download throttled for {log_id}: "
                    f"HTTP 403 {_REQUEST_LIMIT_ERROR_CODE}"
                )
            if (resp.status_code == 429 or resp.is_server_error) and (
                delay := next(delays, None)
            ) is not None:
                await _wait_before_body_retry(delay, resp.headers.get("Retry-After", ""))
                continue
            raise ApexLogError(
                f"ApexLog body download failed for {log_id}: HTTP {resp.status_code} — {resp.text}"
            )
