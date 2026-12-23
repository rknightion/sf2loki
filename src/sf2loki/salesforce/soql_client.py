"""SOQL REST API client with pagination and 401-retry logic.

Ref: docs/sources/eventlog-objects.md.
"""

from __future__ import annotations

import re
from collections.abc import AsyncIterator, Buffer
from datetime import UTC, datetime
from typing import SupportsFloat, SupportsIndex, cast

import httpx

from sf2loki.auth.jwt_auth import TokenProvider
from sf2loki.config import SalesforceConfig
from sf2loki.obs.metrics import Metrics

# Salesforce REST errorCode signalling the org's rolling 24h API request limit
# was exhausted (HTTP 403). There is no Retry-After header on SF responses.
_REQUEST_LIMIT_ERROR_CODE = "REQUEST_LIMIT_EXCEEDED"


class SoqlError(Exception):
    """Raised on a failed SOQL request or a malformed successful response."""


class SoqlThrottledError(SoqlError):
    """Raised on a 403 REQUEST_LIMIT_EXCEEDED — the org's API request limit is exhausted.

    Callers should back off (skip to the next poll interval) rather than retry
    immediately; Salesforce sends no Retry-After.
    """


def _malformed_response(response: httpx.Response, reason: str) -> SoqlError:
    # Gateway responses may carry private data in the body or header parameters.
    # Report only known media types and the size, never a body prefix or an arbitrary header.
    media_type = response.headers.get("content-type", "").partition(";")[0].strip().lower()
    if not media_type:
        media_type = "missing"
    elif media_type not in {
        "application/json",
        "application/octet-stream",
        "text/html",
        "text/plain",
    }:
        media_type = "other"
    return SoqlError(
        f"SOQL response {reason} "
        f"(HTTP {response.status_code}, content-type {media_type}, {len(response.content)} bytes)"
    )


def escape_soql_string(value: str) -> str:
    """Escape the contents of a single-quoted SOQL string literal."""
    return value.replace("\\", "\\\\").replace("'", "\\'")


def is_salesforce_id(value: str) -> bool:
    """Check the ASCII shape of a 15- or 18-character Salesforce record Id."""
    return re.fullmatch(r"[A-Za-z0-9]{15}(?:[A-Za-z0-9]{3})?", value) is not None


def as_int(value: object) -> int:
    """Coerce a Salesforce numeric field to int, tolerating floats / float-strings.

    Salesforce serialises ``Sequence``/``LogFileLength`` as JSON numbers that decode
    to floats (e.g. ``12899.0``), so a naive ``int(str(v))`` raises on the ``.0``.
    Missing/unparseable values map to 0.
    """
    if value is None:
        return 0
    try:
        # Attempt the conversion without changing which types float() accepts at runtime.
        return int(float(cast("str | Buffer | SupportsFloat | SupportsIndex", value)))
    except TypeError, ValueError:
        return 0


def to_soql_datetime_literal(value: str) -> str:
    """Normalize a datetime string into a SOQL-legal dateTime literal (UTC, ms, ``Z``).

    Salesforce REST serializes datetimes as e.g. ``2026-06-30T01:00:00.000+0000``
    (no colon in the offset). That is **not** a legal SOQL dateTime literal — SOQL
    requires a colon offset (``+hh:mm``) or a bare ``Z``. Echoing the raw REST value
    straight back into a ``WHERE`` clause therefore yields ``MALFORMED_QUERY``, so any
    persisted watermark/CreatedDate must be reformatted before it is reused in SOQL.

    Unparseable input is returned unchanged (best effort — better a possibly-bad
    literal than a crash on an unexpected format).
    """
    try:
        # Do not widen parsing to accept Z as a date/time separator.
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))  # noqa: FURB162
    except ValueError:
        return value
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class SoqlClient:
    """Thin async wrapper around the Salesforce REST query endpoint.

    Handles:
    - Authorization header injection via :class:`~sf2loki.auth.jwt_auth.TokenProvider`.
    - Automatic pagination via ``nextRecordsUrl``.
    - One transparent retry on 401 (token invalidation + re-mint).
    - :class:`SoqlThrottledError` on 403 ``REQUEST_LIMIT_EXCEEDED`` (plus the
      ``salesforce_api_throttled`` metric).
    - :class:`SoqlError` on other non-2xx responses, transport failures or
      malformed 2xx bodies (including invalid JSON and non-object JSON).
    """

    def __init__(
        self,
        cfg: SalesforceConfig,
        tokens: TokenProvider,
        client: httpx.AsyncClient,
        *,
        metrics: Metrics | None = None,
        tooling: bool = False,
    ) -> None:
        self._cfg = cfg
        self._tokens = tokens
        self._client = client
        self._metrics = metrics if metrics is not None else Metrics()
        # tooling=True targets the Tooling API query endpoint (/tooling/query),
        # used by sources that read Tooling-only sObjects such as ApexLog/TraceFlag.
        self._tooling = tooling

    async def query(self, soql: str) -> AsyncIterator[dict[str, object]]:
        """Execute *soql* and yield each record, following pagination.

        Yields records as-is (Salesforce ``attributes`` key included if present).
        Raises :class:`SoqlError` (or :class:`SoqlThrottledError`) on failures
        other than 401 (which triggers a single retry with a fresh token).
        """
        tok = await self._tokens.token()
        base_url = tok.instance_url
        query_path = "tooling/query" if self._tooling else "query"
        url: str | None = f"{base_url}/services/data/v{self._cfg.api_version}/{query_path}"
        params: dict[str, str] | None = {"q": soql}

        while url is not None:
            headers = {"Authorization": f"Bearer {tok.value}"}
            try:
                response = await self._client.get(url, params=params, headers=headers)

                if response.status_code == 401:
                    # Retry once without discarding another caller's replacement token.
                    self._tokens.invalidate(tok)
                    tok = await self._tokens.token()
                    headers = {"Authorization": f"Bearer {tok.value}"}
                    response = await self._client.get(url, params=params, headers=headers)
            except httpx.HTTPError as exc:
                # Normalize transport errors (connect/read/timeout/...) into the
                # SoqlError family so callers have ONE exception type to handle.
                raise SoqlError(f"SOQL query failed: {type(exc).__name__}: {exc}") from exc

            if not response.is_success:
                if response.status_code == 403 and _REQUEST_LIMIT_ERROR_CODE in response.text:
                    self._metrics.salesforce_api_throttled.labels(api="soql").inc()
                    raise SoqlThrottledError(
                        f"Salesforce API request limit exceeded (HTTP 403 "
                        f"{_REQUEST_LIMIT_ERROR_CODE}) — {response.text}"
                    )
                raise SoqlError(f"SOQL query failed: HTTP {response.status_code} — {response.text}")

            try:
                body = response.json()
            except ValueError, RecursionError:
                # Avoid including decoder diagnostics that can contain response bytes.
                raise _malformed_response(
                    response, "was not JSON or could not be decoded"
                ) from None
            if not isinstance(body, dict):
                raise _malformed_response(response, "JSON had an invalid shape: expected an object")

            records = body.get("records", [])
            if not isinstance(records, list):
                raise _malformed_response(response, "records must be an array")
            if not all(isinstance(record, dict) for record in records):
                raise _malformed_response(response, "each record must be an object")
            for record in records:
                yield record

            # Pagination: nextRecordsUrl is an absolute path (e.g. /services/data/...)
            if body.get("done") is False and (next_path := body.get("nextRecordsUrl")):
                # It is appended to the origin, so it must be a path on that origin.
                if not isinstance(next_path, str) or not next_path.startswith("/services/data/"):
                    raise _malformed_response(response, "nextRecordsUrl must be a data API path")
                url = f"{base_url}{next_path}"
                params = None  # Query string is embedded in the URL for page 2+
            else:
                url = None
