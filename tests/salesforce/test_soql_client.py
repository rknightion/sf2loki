"""Tests for SoqlClient — SOQL REST API query execution."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import httpx
import pytest
import respx

from sf2loki.auth.jwt_auth import AccessToken
from sf2loki.config import SalesforceConfig
from sf2loki.obs.metrics import Metrics
from sf2loki.salesforce.soql_client import SoqlClient, SoqlError, SoqlThrottledError

# ---------------------------------------------------------------------------
# Fake TokenProvider (no real JWT machinery needed in tests)


class FakeTokenProvider:
    """Minimal token provider for unit tests."""

    def __init__(
        self, token_value: str = "tok", instance_url: str = "https://x.my.salesforce.com"
    ) -> None:
        self._token_value = token_value
        self._invalidated = False
        self._token_call_count = 0

    async def token(self) -> AccessToken:
        self._token_call_count += 1
        # Return different token after invalidation to let tests verify retry
        value = f"{self._token_value}-refreshed" if self._invalidated else self._token_value
        return AccessToken(
            value=value,
            instance_url="https://x.my.salesforce.com",
            expires_at=datetime.now(UTC) + timedelta(hours=1),
        )

    async def org_id(self) -> str:
        return "00Dxx"

    def invalidate(self, failed: AccessToken | None = None) -> None:
        self._invalidated = True


def make_cfg(api_version: str = "60.0") -> SalesforceConfig:
    return SalesforceConfig(
        client_id="cid",
        username="svc@example.com",
        private_key="DUMMYKEY",
        api_version=api_version,
    )


# ---------------------------------------------------------------------------
# Tests


@pytest.mark.asyncio
@respx.mock
async def test_query_paginates_and_yields_all_records() -> None:
    """Yields records across a paginated response (done=false -> nextRecordsUrl)."""
    instance_url = "https://x.my.salesforce.com"
    first_url = f"{instance_url}/services/data/v60.0/query"
    next_path = "/services/data/v60.0/query/01gxx000000001"
    next_url = f"{instance_url}{next_path}"

    respx.get(first_url).mock(
        return_value=httpx.Response(
            200,
            json={
                "records": [{"Id": "a1"}, {"Id": "a2"}],
                "done": False,
                "nextRecordsUrl": next_path,
            },
        )
    )
    respx.get(next_url).mock(
        return_value=httpx.Response(
            200,
            json={
                "records": [{"Id": "a3"}],
                "done": True,
            },
        )
    )

    tokens = FakeTokenProvider()
    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_cfg(), tokens, client)
        records = [r async for r in soql.query("SELECT Id FROM Account")]

    assert [r["Id"] for r in records] == ["a1", "a2", "a3"]
    assert respx.calls.call_count == 2


@pytest.mark.asyncio
@respx.mock
async def test_401_invalidates_and_retries_with_fresh_token() -> None:
    """On a 401, invalidate() is called and the request retried once with a fresh token."""
    instance_url = "https://x.my.salesforce.com"
    query_url = f"{instance_url}/services/data/v60.0/query"

    call_count = 0

    def side_effect(request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        call_count += 1
        auth = request.headers.get("Authorization", "")
        if "refreshed" in auth:
            # Second call with refreshed token — succeed
            return httpx.Response(200, json={"records": [{"Id": "ok"}], "done": True})
        # First call — 401
        return httpx.Response(401, text="Unauthorized")

    respx.get(query_url).mock(side_effect=side_effect)

    tokens = FakeTokenProvider()
    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_cfg(), tokens, client)
        records = [r async for r in soql.query("SELECT Id FROM Account")]

    assert [r["Id"] for r in records] == ["ok"]
    assert tokens._invalidated is True
    assert call_count == 2


@pytest.mark.asyncio
@respx.mock
async def test_query_reports_second_401_as_soql_error() -> None:
    url = "https://x.my.salesforce.com/services/data/v60.0/query"
    query = "SELECT Id FROM Account"
    route = respx.get(url, params={"q": query}).mock(
        side_effect=[httpx.Response(401), httpx.Response(401, text="replacement rejected")]
    )

    async with httpx.AsyncClient() as http:
        client = SoqlClient(make_cfg(), FakeTokenProvider(), http)
        with pytest.raises(SoqlError, match="HTTP 401 — replacement rejected"):
            await anext(client.query(query))

    assert [call.request.headers["Authorization"] for call in route.calls] == [
        "Bearer tok",
        "Bearer tok-refreshed",
    ]


@pytest.mark.asyncio
@respx.mock
async def test_500_raises_soql_error() -> None:
    """A 500 response raises SoqlError with status and body info."""
    instance_url = "https://x.my.salesforce.com"
    query_url = f"{instance_url}/services/data/v60.0/query"

    respx.get(query_url).mock(return_value=httpx.Response(500, text="Internal Server Error"))

    tokens = FakeTokenProvider()
    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_cfg(), tokens, client)
        with pytest.raises(SoqlError) as exc_info:
            async for _ in soql.query("SELECT Id FROM Account"):
                pass

    assert "500" in str(exc_info.value)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("content", "content_type", "reported_type"),
    [
        pytest.param(
            b"<html>synthetic-body-marker" * 1000,
            "text/html; detail=" + "synthetic-header-marker" * 1000,
            "text/html",
            id="html",
        ),
        pytest.param(b"", None, "missing", id="empty"),
        pytest.param(b"\xff", "application/json", "application/json", id="invalid-encoding"),
    ],
)
async def test_malformed_json_is_a_soql_error_without_payload(
    content: bytes, content_type: str | None, reported_type: str
) -> None:
    headers = {} if content_type is None else {"content-type": content_type}

    def handle(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers=headers, content=content)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        soql = SoqlClient(make_cfg(), FakeTokenProvider(), client)
        with pytest.raises(SoqlError, match="not JSON") as exc_info:
            await anext(soql.query("SELECT Id FROM Account"))

    message = str(exc_info.value)
    assert "HTTP 200" in message
    assert f"content-type {reported_type}" in message
    assert f"{len(content)} bytes" in message
    assert "synthetic-body-marker" not in message
    assert "synthetic-header-marker" not in message
    assert len(message) <= 200


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("content", "expected_error"),
    [
        pytest.param(b"[]", "expected an object", id="array"),
        pytest.param(b'"synthetic-body-marker"', "expected an object", id="scalar"),
        pytest.param(b"null", "expected an object", id="null"),
        pytest.param(b'{"records":null}', "records must be an array", id="invalid-records"),
        pytest.param(
            b'{"records":[{"Id":"ok"},null]}', "record must be an object", id="invalid-row"
        ),
    ],
)
async def test_invalid_json_shape_is_a_soql_error(content: bytes, expected_error: str) -> None:
    def handle(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"content-type": "application/json"}, content=content)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        soql = SoqlClient(make_cfg(), FakeTokenProvider(), client)
        with pytest.raises(SoqlError, match=expected_error) as exc_info:
            await anext(soql.query("SELECT Id FROM Account"))

    assert "HTTP 200" in str(exc_info.value)
    assert "synthetic-body-marker" not in str(exc_info.value)


@pytest.mark.asyncio
@respx.mock
async def test_transport_error_wrapped_in_soql_error() -> None:
    """A raw httpx transport error (connect/timeout) is normalized to SoqlError."""
    query_url = "https://x.my.salesforce.com/services/data/v60.0/query"
    respx.get(query_url).mock(side_effect=httpx.ConnectError("connection refused"))

    tokens = FakeTokenProvider()
    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_cfg(), tokens, client)
        with pytest.raises(SoqlError) as exc_info:
            async for _ in soql.query("SELECT Id FROM Account"):
                pass

    assert "connection refused" in str(exc_info.value)
    assert isinstance(exc_info.value.__cause__, httpx.ConnectError)


@pytest.mark.asyncio
@respx.mock
async def test_timeout_error_wrapped_in_soql_error() -> None:
    query_url = "https://x.my.salesforce.com/services/data/v60.0/query"
    respx.get(query_url).mock(side_effect=httpx.ReadTimeout("read timed out"))

    tokens = FakeTokenProvider()
    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_cfg(), tokens, client)
        with pytest.raises(SoqlError):
            async for _ in soql.query("SELECT Id FROM Account"):
                pass


@pytest.mark.asyncio
@respx.mock
async def test_403_request_limit_exceeded_raises_throttled_and_increments_metric() -> None:
    """A 403 REQUEST_LIMIT_EXCEEDED raises SoqlThrottledError (a SoqlError subclass)
    and increments the salesforce_api_throttled counter with api=soql."""
    query_url = "https://x.my.salesforce.com/services/data/v60.0/query"
    respx.get(query_url).mock(
        return_value=httpx.Response(
            403,
            json=[
                {
                    "message": "TotalRequests Limit exceeded.",
                    "errorCode": "REQUEST_LIMIT_EXCEEDED",
                }
            ],
        )
    )

    tokens = FakeTokenProvider()
    metrics = Metrics()
    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_cfg(), tokens, client, metrics=metrics)
        with pytest.raises(SoqlThrottledError):
            async for _ in soql.query("SELECT Id FROM Account"):
                pass

    throttled = metrics.registry.get_sample_value(
        "sf2loki_salesforce_api_throttled_total", {"api": "soql"}
    )
    assert throttled == 1.0


@pytest.mark.asyncio
@respx.mock
async def test_plain_403_is_soql_error_not_throttled() -> None:
    """A 403 without REQUEST_LIMIT_EXCEEDED is a plain SoqlError."""
    query_url = "https://x.my.salesforce.com/services/data/v60.0/query"
    respx.get(query_url).mock(
        return_value=httpx.Response(
            403, json=[{"message": "no access", "errorCode": "INSUFFICIENT_ACCESS"}]
        )
    )

    tokens = FakeTokenProvider()
    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_cfg(), tokens, client)
        with pytest.raises(SoqlError) as exc_info:
            async for _ in soql.query("SELECT Id FROM Account"):
                pass

    assert not isinstance(exc_info.value, SoqlThrottledError)


# ---------------------------------------------------------------------------
# to_soql_datetime_literal: Salesforce REST returns +0000 offsets, which are
# NOT legal SOQL dateTime literals (SOQL needs +hh:mm or Z).


def test_to_soql_datetime_literal_fixes_nocolon_offset() -> None:
    from sf2loki.salesforce.soql_client import to_soql_datetime_literal

    # The exact format Salesforce REST serializes CreatedDate/EventDate in.
    assert to_soql_datetime_literal("2026-06-30T01:00:00.000+0000") == "2026-06-30T01:00:00.000Z"


def test_to_soql_datetime_literal_normalizes_offset_to_utc() -> None:
    from sf2loki.salesforce.soql_client import to_soql_datetime_literal

    assert to_soql_datetime_literal("2026-06-30T03:30:00.000+02:00") == "2026-06-30T01:30:00.000Z"


def test_to_soql_datetime_literal_passes_through_z_form() -> None:
    from sf2loki.salesforce.soql_client import to_soql_datetime_literal

    assert to_soql_datetime_literal("2026-06-30T01:00:00Z") == "2026-06-30T01:00:00.000Z"


def test_to_soql_datetime_literal_unparseable_returned_unchanged() -> None:
    from sf2loki.salesforce.soql_client import to_soql_datetime_literal

    assert to_soql_datetime_literal("not-a-date") == "not-a-date"


@pytest.mark.asyncio
@respx.mock
async def test_query_uses_tooling_path_when_tooling_true() -> None:
    """tooling=True routes the query to /tooling/query, not /query."""
    instance_url = "https://x.my.salesforce.com"
    tooling_url = f"{instance_url}/services/data/v60.0/tooling/query"
    route = respx.get(tooling_url).mock(
        return_value=httpx.Response(200, json={"records": [{"Id": "t1"}], "done": True})
    )

    tokens = FakeTokenProvider()
    async with httpx.AsyncClient() as client:
        soql = SoqlClient(make_cfg(), tokens, client, tooling=True)
        got = [r async for r in soql.query("SELECT Id FROM ApexLog")]

    assert route.called
    assert got == [{"Id": "t1"}]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "next_url",
    [
        ".example.com/services/data/v60.0/query/01g",
        "@example.com/services/data/v60.0/query/01g",
        "https://example.com/services/data/v60.0/query/01g",
        "//example.com/services/data/v60.0/query/01g",
        "/services/oauth2/userinfo",
        123,
    ],
)
async def test_pagination_requires_a_data_api_path(next_url: object) -> None:
    requested: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requested.append(str(request.url))
        if len(requested) > 1:
            return httpx.Response(200, json={"records": [], "done": True})
        return httpx.Response(200, json={"records": [], "done": False, "nextRecordsUrl": next_url})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        soql = SoqlClient(make_cfg(), FakeTokenProvider(), client)
        with pytest.raises(SoqlError, match="nextRecordsUrl"):
            async for _ in soql.query("SELECT Id FROM Account"):
                pass

    assert len(requested) == 1
