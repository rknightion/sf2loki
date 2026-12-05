"""Multi-org App.build wiring + startup-auth semantics (no network)."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

from sf2loki.app import App, _org_auth_degraded_check, _OrgAuth
from sf2loki.auth.jwt_auth import AuthError
from sf2loki.config import Config, load
from sf2loki.model import CheckpointToken, LogEntry
from sf2loki.sources.eventlog_objects_source import EventLogObjectsSource
from sf2loki.sources.org_adapter import OrgSource
from sf2loki.sources.pubsub_source import PubSubSource


def _sf(**over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {"client_id": "cid", "username": "svc@example.com", "private_key": "PK"}
    base.update(over)
    return base


def _sink() -> dict[str, Any]:
    return {"loki": {"url": "http://loki:3100/loki/api/v1/push"}}


def _multi_cfg(**over: Any) -> Config:
    base: dict[str, Any] = {
        "orgs": [
            {
                "name": "prod",
                "salesforce": _sf(),
                "sources": {"pubsub": {"enabled": True, "topics": ["/event/LoginEventStream"]}},
            },
            {
                "name": "emea",
                "salesforce": _sf(client_id="emea"),
                "sources": {
                    "pubsub": {"enabled": False},
                    "eventlog_objects": {"enabled": True, "objects": [{"name": "ApiEvent"}]},
                },
            },
        ],
        "sink": _sink(),
    }
    base.update(over)
    return Config(**base)


def _source_types(appn: App) -> list[type]:
    return [type(s) for s in appn._pipeline._sources]


# --- build wiring -----------------------------------------------------------


def test_two_orgs_produce_wrapped_sources_from_both() -> None:
    appn = App.build(_multi_cfg())
    assert _source_types(appn) == [OrgSource, OrgSource]
    # Both orgs share ONE pipeline and ONE sink.
    assert appn._pipeline is not None
    assert len(appn._orgs) == 2
    assert {o.name for o in appn._orgs} == {"prod", "emea"}
    # The wrapped inner source names are preserved (source label stays clean).
    assert {s.name for s in appn._pipeline._sources} == {"pubsub", "eventlog_objects"}


def test_multi_org_flag_set() -> None:
    assert App.build(_multi_cfg())._multi_org is True


def test_per_org_limits_pollers() -> None:
    cfg = _multi_cfg(
        orgs=[
            {"name": "prod", "salesforce": _sf(limits={"enabled": True})},
            {"name": "emea", "salesforce": _sf(client_id="e", limits={"enabled": True})},
        ]
    )
    appn = App.build(cfg)
    assert len(appn._limits_pollers) == 2


def test_org_label_in_allowed_labels_lets_build_succeed() -> None:
    # Build wires the sink label guard; org must be an allowed label or this raises.
    App.build(_multi_cfg())


# --- single-org (legacy) path is bit-identical ------------------------------


def _single_cfg(**over: Any) -> Config:
    base: dict[str, Any] = {
        "salesforce": _sf(),
        "sink": _sink(),
        "sources": {"pubsub": {"enabled": True, "topics": ["/event/LoginEventStream"]}},
    }
    base.update(over)
    return Config(**base)


def test_single_org_uses_raw_sources_no_orgsource() -> None:
    appn = App.build(_single_cfg())
    # No OrgSource wrapper: raw PubSubSource, no org label, unprefixed checkpoints.
    assert _source_types(appn) == [PubSubSource]
    assert appn._multi_org is False
    assert len(appn._orgs) == 1
    assert appn._orgs[0].name == ""


def test_single_org_eventlog_objects_raw() -> None:
    cfg = _single_cfg(
        sources={
            "pubsub": {"enabled": False},
            "eventlog_objects": {"enabled": True, "objects": [{"name": "LoginEvent"}]},
        }
    )
    assert _source_types(App.build(cfg)) == [EventLogObjectsSource]


# --- observable stream labels through the running app -----------------------


@pytest.mark.parametrize("multi_org", [False, True], ids=["single-org", "multi-org"])
async def test_app_pushes_labels_for_configured_topology(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, multi_org: bool
) -> None:
    def salesforce(environment: str, org_id: str | None) -> dict[str, Any]:
        return {
            "auth_mode": "client_credentials",
            "client_id": "test-client",
            "client_secret": "test-secret",
            "login_url": f"https://{environment}.example.invalid",
            "environment": environment,
            "org_id": org_id,
        }

    sources = {"pubsub": {"enabled": True, "topics": ["/event/Test__e"]}}
    operator_labels = {"service_name": "test-service"}
    production = {"salesforce": salesforce("production", "test-prod-id"), "sources": sources}
    if multi_org:
        topology = {
            "orgs": [
                {"name": "test-prod", **production},
                {
                    "name": "test-sandbox",
                    "salesforce": salesforce("sandbox", None),
                    "sources": sources,
                },
            ]
        }
    else:
        topology = production
        operator_labels.update(environment="test-override", sf_org_id="test-override-id")

    path = tmp_path / "config.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                **topology,
                "sink": {
                    "loki": {
                        "url": "http://loki.example.invalid/loki/api/v1/push",
                        "labels": operator_labels,
                        "encoding": "json",
                        "compression": "none",
                    }
                },
                "state": {"file": {"path": str(tmp_path / "state.json")}},
                "service": {"health_addr": "127.0.0.1:0"},
            }
        )
    )
    streams: list[dict[str, str]] = []

    async def send(
        _client: httpx.AsyncClient, request: httpx.Request, **_kwargs: object
    ) -> httpx.Response:
        if request.url.path == "/services/oauth2/token":
            return httpx.Response(
                200,
                json={
                    "access_token": "test-token",
                    "instance_url": f"https://{request.url.host}",
                },
            )
        if request.url.path == "/services/oauth2/userinfo":
            assert request.url.host == "sandbox.example.invalid"
            return httpx.Response(200, json={"organization_id": "test-sandbox-id"})
        assert request.url.host == "loki.example.invalid"
        assert request.url.path == "/loki/api/v1/push"
        streams.extend(stream["stream"] for stream in json.loads(request.content)["streams"])
        return httpx.Response(204)

    async def pubsub_events(
        _source: PubSubSource, _state: object, _stop: asyncio.Event
    ) -> AsyncIterator[LogEntry]:
        yield LogEntry(
            timestamp=datetime(2026, 1, 1, tzinfo=UTC),
            labels={"source": "pubsub", "event_type": "Test__e"},
            line="{}",
            structured_metadata={},
            checkpoint=CheckpointToken(key="sample-topic", value="sample-cursor"),
        )

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    monkeypatch.setattr(PubSubSource, "events", pubsub_events)
    monkeypatch.setattr(asyncio.get_running_loop(), "add_signal_handler", lambda *_args: None)
    await asyncio.wait_for(App.build(load(path)).run(), timeout=5)

    common = {
        "job": "sf2loki",
        "service_name": "test-service",
        "source": "pubsub",
        "event_type": "Test__e",
    }
    if multi_org:
        assert sorted(streams, key=lambda labels: labels["org"]) == [
            {
                **common,
                "org": "test-prod",
                "environment": "production",
                "sf_org_id": "test-prod-id",
            },
            {
                **common,
                "org": "test-sandbox",
                "environment": "sandbox",
                "sf_org_id": "test-sandbox-id",
            },
        ]
    else:
        assert streams == [
            {**common, "environment": "test-override", "sf_org_id": "test-override-id"}
        ]


# --- startup auth semantics -------------------------------------------------


class _OkTokens:
    def __init__(self) -> None:
        self._has = False

    async def token(self) -> object:
        self._has = True
        return object()

    def has_token(self) -> bool:
        return self._has


class _FailTokens:
    async def token(self) -> object:
        raise AuthError("bad credentials")

    def has_token(self) -> bool:
        return False


async def test_partial_org_auth_failure_degrades_but_runs() -> None:
    appn = App.build(_multi_cfg())
    fail = _FailTokens()
    appn._orgs = [
        _OrgAuth("prod", _OkTokens(), "production"),  # type: ignore[arg-type]
        _OrgAuth("emea", fail, "production"),  # type: ignore[arg-type]
    ]
    # Does NOT raise — the healthy org keeps running.
    await appn._probe_orgs()
    assert "emea" in appn._degraded_orgs  # failing org recorded for the readiness reason
    assert "prod" not in appn._degraded_orgs


async def test_all_orgs_auth_failing_fails_fast() -> None:
    appn = App.build(_multi_cfg())
    appn._orgs = [
        _OrgAuth("prod", _FailTokens(), "production"),  # type: ignore[arg-type]
        _OrgAuth("emea", _FailTokens(), "production"),  # type: ignore[arg-type]
    ]
    with pytest.raises(AuthError):
        await appn._probe_orgs()


async def test_org_degraded_check_reports_and_recovers() -> None:
    fail = _FailTokens()
    check = _org_auth_degraded_check({"emea": fail})  # type: ignore[dict-item]
    assert check() == "degraded: org emea auth failing"

    ok = _OkTokens()
    await ok.token()  # org recovered (has a valid token now)
    recovered = _org_auth_degraded_check({"emea": ok})  # type: ignore[dict-item]
    assert recovered() is None
