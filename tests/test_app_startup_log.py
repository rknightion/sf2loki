"""Startup logging: the app should announce what it is running on launch."""

from __future__ import annotations

from typing import Any

import pytest
import structlog.testing

from sf2loki.app import App
from sf2loki.config import Config


def _cfg(**over: Any) -> Config:
    base: dict[str, Any] = {
        "salesforce": {
            "client_id": "cid",
            "username": "svc@example.com",
            "private_key": "DUMMY",
        },
        "sink": {"loki": {"url": "http://loki:3100/loki/api/v1/push"}},
        "sources": {
            "pubsub": {"enabled": False},
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
        },
    }
    for k, v in over.items():
        base[k] = v
    return Config(**base)


def test_startup_log_lists_enabled_sources() -> None:
    cfg = _cfg(
        sources={
            "pubsub": {"enabled": True, "topics": ["/event/LoginEventStream"]},
            "eventlogfile": {"enabled": True, "event_types": ["Report"]},
            "apexlog": {"enabled": True},
        }
    )
    app = App.build(cfg)

    with structlog.testing.capture_logs() as captured:
        app._emit_startup_log()

    starting = [e for e in captured if e["event"] == "sf2loki starting"]
    assert starting, f"no 'sf2loki starting' log emitted; got {[e['event'] for e in captured]}"
    entry = starting[0]
    assert entry["pubsub_topics"] == ["/event/LoginEventStream"]
    assert entry["eventlogfile_event_types"] == ["Report"]
    assert entry["apexlog"] is True
    assert "loki:3100" in entry["sink"]


@pytest.mark.parametrize(
    ("authority", "display_url"),
    [
        ("loki.example:3100", "https://loki.example:3100/loki/api/v1/push"),
        ("loki.example:invalid", "<unparseable url>"),
    ],
)
async def test_startup_log_redacts_url_userinfo(
    authority: str, display_url: str, capsys: pytest.CaptureFixture[str]
) -> None:
    user, password = "sample-loki-user", "sample-loki-pass"
    url = f"https://{user}:{password}@{authority}/loki/api/v1/push"
    app = App.build(_cfg(sink={"loki": {"url": url}}))
    try:
        app._emit_startup_log()
    finally:
        await app._shutdown()

    captured = capsys.readouterr()
    assert "sf2loki starting" in captured.out
    assert display_url in captured.out
    assert user not in captured.out + captured.err
    assert password not in captured.out + captured.err


@pytest.mark.parametrize("inline", [True, False], ids=["inline", "split"])
async def test_startup_url_userinfo_warnings(inline: bool) -> None:
    userinfo = "sample-url-user:sample-url-pass@" if inline else ""
    app = App.build(
        _cfg(
            sink={
                "loki": {
                    "url": f"https://{userinfo}loki.example/loki/api/v1/push",
                    "tenant_id": "sample-tenant",
                    "auth_token": "sample-loki-token",
                }
            },
            service={
                "telemetry": {
                    "enabled": False,
                    "endpoint": f"https://{userinfo}otlp.example/v1/metrics",
                    "basic_auth_user": "sample-otlp-account",
                    "basic_auth_token": "sample-otlp-token",
                }
            },
        )
    )
    try:
        with structlog.testing.capture_logs() as captured:
            app._emit_startup_log()
    finally:
        await app._shutdown()

    warnings = [entry for entry in captured if entry["log_level"] == "warning"]
    fields = [entry["event"].split()[0] for entry in warnings]
    assert fields == (["sink.loki.url", "service.telemetry.endpoint"] if inline else [])
    for value in ("loki.example", "otlp.example", "sample-url-user", "sample-url-pass"):
        assert value not in repr(warnings)
    assert all("auth_token(_file)" in entry["event"] for entry in warnings)


def test_startup_log_reports_no_sources() -> None:
    app = App.build(_cfg())

    with structlog.testing.capture_logs() as captured:
        app._emit_startup_log()

    starting = [e for e in captured if e["event"] == "sf2loki starting"]
    assert starting
    assert starting[0]["pubsub_topics"] == []
    assert starting[0]["eventlog_objects"] == []
    assert starting[0]["eventlogfile_event_types"] == []
    assert starting[0]["apexlog"] is False
