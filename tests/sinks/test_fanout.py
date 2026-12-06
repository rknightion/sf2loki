"""Exercise fan-out through real Loki sinks and an in-memory HTTP transport."""

from __future__ import annotations

import base64
import json
from collections.abc import Callable
from datetime import UTC, datetime

import httpx
import pytest
import structlog.testing
from pydantic import SecretStr

from sf2loki.config import LokiConfig
from sf2loki.model import Batch, CheckpointToken, LogEntry
from sf2loki.obs.metrics import Metrics
from sf2loki.sinks.base import RetryableSinkError
from sf2loki.sinks.loki import sink as sink_module
from sf2loki.sinks.loki.fanout import FanOutSink
from sf2loki.sinks.loki.labels import LabelGuardError

PUSH_URL = "https://loki.example.test/loki/api/v1/push"
OTHER_URL = "https://other.example.test/loki/api/v1/push"


def _cfg(tenant: str, *, url: str = PUSH_URL, token: SecretStr | None = None) -> LokiConfig:
    return LokiConfig(
        url=url, tenant_id=tenant, auth_token=token, encoding="json", compression="none"
    )


def _entry(line: str, org: str | None, *, event_type: str = "LoginEvent") -> LogEntry:
    labels = {"source": "eventlog_objects", "event_type": event_type}
    key = f"eventlog_objects:{event_type}"
    if org is not None:
        labels["org"] = org
        key = f"org={org}:{key}"
    return LogEntry(
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        labels=labels,
        line=line,
        structured_metadata={},
        checkpoint=CheckpointToken(key=key, value=line),
    )


def _lines(request: httpx.Request) -> list[str]:
    return [
        line[1] for stream in json.loads(request.content)["streams"] for line in stream["values"]
    ]


class _CountingClient(httpx.AsyncClient):
    closes = 0

    async def aclose(self) -> None:
        self.closes += 1
        await super().aclose()


class _Clients:
    def __init__(self, handler: Callable[[httpx.Request], httpx.Response]) -> None:
        self.handler = handler
        self.by_url: dict[str, list[_CountingClient]] = {}

    def build(self, url: str) -> httpx.AsyncClient:
        client = _CountingClient(transport=httpx.MockTransport(self.handler))
        self.by_url.setdefault(url, []).append(client)
        return client


async def test_routes_disjoint_payloads_and_credentials_then_closes_all_clients() -> None:
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.headers.get("X-Scope-OrgID") == "tenant-a":
            return httpx.Response(204, headers={"Set-Cookie": "session=mock-a; Path=/"})
        return httpx.Response(204)

    clients = _Clients(respond)
    fanout = FanOutSink(
        _cfg("shared", url=OTHER_URL),
        {"a": _cfg("tenant-a"), "b": _cfg("tenant-b", token=SecretStr("mock-token"))},
        client_factory=clients.build,
    )
    try:
        await fanout.push(
            Batch([_entry("a1", "a"), _entry("b1", "b"), _entry("a2", "a"), _entry("any", None)])
        )
    finally:
        await fanout.aclose()
        await fanout.aclose()

    assert [(str(r.url), _lines(r)) for r in requests] == [
        (PUSH_URL, ["a1", "a2"]),
        (PUSH_URL, ["b1"]),
        (OTHER_URL, ["any"]),
    ]
    a, b, default = requests
    assert a.headers["X-Scope-OrgID"] == "tenant-a"
    assert "Authorization" not in a.headers
    assert "X-Scope-OrgID" not in b.headers
    assert base64.b64decode(b.headers["Authorization"].removeprefix("Basic ")) == (
        b"tenant-b:mock-token"
    )
    assert "Cookie" not in b.headers
    assert default.headers["X-Scope-OrgID"] == "shared"
    assert [(url, len(group)) for url, group in sorted(clients.by_url.items())] == [
        (PUSH_URL, 2),
        (OTHER_URL, 1),
    ]
    assert all(c.is_closed and c.closes == 1 for group in clients.by_url.values() for c in group)


async def test_unconfigured_label_never_falls_back_or_blocks_other_attempts() -> None:
    delivered: dict[str, list[str]] = {}

    def respond(request: httpx.Request) -> httpx.Response:
        delivered.setdefault(request.headers["X-Scope-OrgID"], []).extend(_lines(request))
        return httpx.Response(204)

    fanout = FanOutSink(
        _cfg("shared"), {"a": _cfg("tenant-a")}, client_factory=_Clients(respond).build
    )
    try:
        with pytest.raises(RetryableSinkError) as exc:
            await fanout.push(
                Batch(
                    [
                        _entry("unknown", "unmapped-alias"),
                        _entry("explicitly empty", ""),
                        _entry("unlabeled", None),
                        _entry("known", "a"),
                    ]
                )
            )
    finally:
        await fanout.aclose()

    assert delivered == {"shared": ["unlabeled"], "tenant-a": ["known"]}
    assert "unmapped-alias" not in str(exc.value)


async def test_retry_attempts_all_orgs_and_defers_nested_and_singleton_drop_counts() -> None:
    delivered: list[str] = []
    retry_recovered = False

    def respond(request: httpx.Request) -> httpx.Response:
        lines = _lines(request)
        if "a-rejected" in lines:
            return httpx.Response(400)
        if "b-rejected" in lines:
            return httpx.Response(413)
        if "c-retry" in lines and not retry_recovered:
            return httpx.Response(403)
        delivered.extend(lines)
        return httpx.Response(204)

    metrics = Metrics()
    a_rejected = _entry("a-rejected", "a", event_type="ApiEvent")
    a_rejected.labels = {**a_rejected.labels, "sf_org_id": "mock-salesforce-id"}
    batch = Batch(
        [
            a_rejected,
            _entry("a-ok", "a"),
            _entry("b-rejected", "b"),
            _entry("c-retry", "c"),
            _entry("d-ok", "d"),
        ]
    )
    name = "sf2loki_loki_entries_dropped_total"
    with structlog.testing.capture_logs() as logs:
        fanout = FanOutSink(
            _cfg("shared"),
            {
                "a": _cfg("tenant-a"),
                "b": _cfg("tenant-b"),
                "c": _cfg("tenant-c", token=SecretStr("mock-private-token")),
                "d": _cfg("tenant-d"),
            },
            client_factory=_Clients(respond).build,
            metrics=metrics,
        )
        try:
            with pytest.raises(RetryableSinkError, match="HTTP 403"):
                await fanout.push(batch)
            assert delivered == ["a-ok", "d-ok"]
            assert metrics.registry.sum_samples(name) == 0
            retry_recovered = True
            await fanout.push(batch)
        finally:
            await fanout.aclose()

    assert delivered == ["a-ok", "d-ok", "a-ok", "c-retry", "d-ok"]
    assert metrics.registry.sum_samples(name) == 2
    assert (
        metrics.registry.get_sample_value(
            name,
            {
                "reason": "bad_request",
                "source": "eventlog_objects",
                "event_type": "ApiEvent",
                "org": "a",
            },
        )
        == 1
    )
    assert (
        metrics.registry.get_sample_value(
            name,
            {
                "reason": "oversized_413",
                "source": "eventlog_objects",
                "event_type": "LoginEvent",
                "org": "b",
            },
        )
        == 1
    )
    assert [event.get("org") for event in logs if event.get("status") == 403] == ["c"]
    assert {event.get("org") for event in logs if event.get("reason")} == {"a", "b"}
    for sensitive in (
        "mock-salesforce-id",
        "tenant-a",
        "tenant-b",
        "tenant-c",
        "mock-private-token",
    ):
        assert sensitive not in repr(logs)


async def test_redirect_never_makes_a_second_request_even_if_client_follows_redirects() -> None:
    visited: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        visited.append(str(request.url))
        if request.url == PUSH_URL:
            return httpx.Response(307, headers={"Location": OTHER_URL})
        return httpx.Response(204)

    fanout = FanOutSink(
        _cfg("shared"),
        {"a": _cfg("tenant-a", token=SecretStr("mock-token"))},
        client_factory=lambda _: httpx.AsyncClient(
            transport=httpx.MockTransport(respond), follow_redirects=True
        ),
    )
    try:
        with pytest.raises(RetryableSinkError, match="HTTP 307"):
            await fanout.push(Batch([_entry("a1", "a")]))
    finally:
        await fanout.aclose()
    assert visited == [PUSH_URL]


async def test_transport_failure_does_not_echo_untrusted_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(sink_module, "_MAX_ATTEMPTS", 1)

    def respond(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("request contained fixture-auth-text", request=request)

    fanout = FanOutSink(
        _cfg("shared"), {"a": _cfg("tenant-a")}, client_factory=_Clients(respond).build
    )
    try:
        with pytest.raises(RetryableSinkError, match="ConnectError") as exc:
            await fanout.push(Batch([_entry("a1", "a")]))
    finally:
        await fanout.aclose()
    assert "fixture-auth-text" not in str(exc.value)


@pytest.mark.parametrize("static_location", ["default", "route"])
def test_static_org_cannot_replace_the_routing_label(static_location: str) -> None:
    default = _cfg("shared")
    route = _cfg("tenant-a")
    cfg = default if static_location == "default" else route
    cfg.labels = {"org": "a"}
    clients = _Clients(lambda _: httpx.Response(204))

    with pytest.raises(LabelGuardError, match="org"):
        FanOutSink(default, {"a": route}, client_factory=clients.build)

    assert not clients.by_url


async def test_close_attempts_other_clients_even_if_one_raises() -> None:
    class _FailingCloseClient(_CountingClient):
        async def aclose(self) -> None:
            await super().aclose()
            raise RuntimeError("mock close failure")

    clients = [
        client_type(transport=httpx.MockTransport(lambda _: httpx.Response(204)))
        for client_type in (_FailingCloseClient, _CountingClient)
    ]
    fresh = iter(clients)
    fanout = FanOutSink(
        _cfg("shared"), {"a": _cfg("tenant-a", url=OTHER_URL)}, client_factory=lambda _: next(fresh)
    )

    with pytest.raises(RuntimeError, match="mock close failure"):
        await fanout.aclose()
    await fanout.aclose()
    assert all(client.is_closed and client.closes == 1 for client in clients)
