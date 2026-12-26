"""Tests for `sf2loki doctor` (doctor.py).

Boundary mocking: respx for every real HTTP call (token endpoint, EventLogFile
describe, SOQL query, org limits, Loki push); a fake PubSubClient class
(monkeypatched into sf2loki.doctor's namespace) for the gRPC pubsub check —
see tests/salesforce/test_pubsub_client.py for get_topic's own unit tests
against a real in-process gRPC servicer.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import errno
import fcntl
import io
import json
import os
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any, get_args

import cramjam
import httpx
import pytest
import respx
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter

from sf2loki import doctor as doctor_module
from sf2loki.cli import main
from sf2loki.config import Config, FileLeaseConfig, FileStateConfig
from sf2loki.doctor import _auth_failure_hint, run_doctor
from sf2loki.salesforce._generated import pubsub_api_pb2 as pb
from sf2loki.sinks.loki._generated import loki_push_pb2
from sf2loki.state.file_store import FileCheckpointStore

INSTANCE_URL = "https://inst.my.salesforce.com"
LOGIN_URL = "https://myorg.my.salesforce.com"
TOKEN_URL = f"{LOGIN_URL}/services/oauth2/token"
API_VERSION = "60.0"
DESCRIBE_URL = f"{INSTANCE_URL}/services/data/v{API_VERSION}/sobjects/EventLogFile/describe"
GLOBAL_DESCRIBE_URL = f"{INSTANCE_URL}/services/data/v{API_VERSION}/sobjects/"
QUERY_URL = f"{INSTANCE_URL}/services/data/v{API_VERSION}/query"
LIMITS_URL = f"{INSTANCE_URL}/services/data/v{API_VERSION}/limits"
LOKI_PUSH_URL = "http://loki.example/loki/api/v1/push"

_SAMPLE_LIMITS = {
    "DailyApiRequests": {"Max": 15000, "Remaining": 14000},
}


# ---------------------------------------------------------------------------
# Config builder
# ---------------------------------------------------------------------------


@pytest.fixture
def base_config(tmp_path: Path) -> Callable[..., Config]:
    """Factory for a Config using client_credentials (no JWT signing needed)
    against a mocked My Domain token endpoint, with org_id preset so org_id()
    never touches the network."""

    def _make(**overrides: Any) -> Config:
        base: dict[str, Any] = {
            "salesforce": {
                "client_id": "cid",
                "auth_mode": "client_credentials",
                "client_secret": "shh",
                "login_url": LOGIN_URL,
                "org_id": "00Dtest0000000",
                "api_version": API_VERSION,
            },
            "sources": {
                "pubsub": {"enabled": False},
                "eventlog_objects": {"enabled": False},
                "eventlogfile": {"enabled": False},
            },
            "sink": {"loki": {"url": "http://loki.example/loki/api/v1/push"}},
            "state": {"file": {"path": str(tmp_path / "state" / "state.json")}},
        }
        base.update(overrides)
        return Config(**base)

    return _make


def _mock_token_ok() -> None:
    respx.post(TOKEN_URL).mock(
        return_value=httpx.Response(200, json={"access_token": "tok", "instance_url": INSTANCE_URL})
    )


def _mock_describe_ok() -> None:
    respx.get(DESCRIBE_URL).mock(return_value=httpx.Response(200, json={"name": "EventLogFile"}))


def _mock_limits_ok() -> None:
    respx.get(LIMITS_URL).mock(return_value=httpx.Response(200, json=_SAMPLE_LIMITS))


def _mock_loki_ok() -> respx.Route:
    return respx.post(LOKI_PUSH_URL).mock(return_value=httpx.Response(204))


def _decode_loki_probe(request: httpx.Request) -> tuple[str, dict[str, str]]:
    assert request.headers["Content-Type"] == "application/x-protobuf"
    body = bytes(cramjam.snappy.decompress_raw(request.content))
    push = loki_push_pb2.PushRequest()
    push.ParseFromString(body)
    (stream,) = push.streams
    (entry,) = stream.entries
    return stream.labels, {pair.name: pair.value for pair in entry.structuredMetadata}


def _soql_responder(request: httpx.Request) -> httpx.Response:
    q = request.url.params.get("q", "")
    if "GROUP BY EventType" in q:
        return httpx.Response(200, json={"records": [{"EventType": "Login"}], "done": True})
    return httpx.Response(200, json={"records": [{"Id": "1"}], "done": True})


def _mock_soql_default() -> None:
    respx.get(QUERY_URL).mock(side_effect=_soql_responder)


# ---------------------------------------------------------------------------
# Fake PubSubClient (gRPC boundary)
# ---------------------------------------------------------------------------


class _FakePubSubClient:
    """Drop-in for PubSubClient.get_topic() with missing and non-subscribable topics."""

    def __init__(self, cfg: Any, tokens: Any, *, metrics: Any = None) -> None:
        self.closed = False
        self.requested_topics: list[str] = []

    async def get_topic(self, topic: str) -> pb.TopicInfo:
        self.requested_topics.append(topic)
        if "bad" in topic.lower():
            raise RuntimeError("NOT_FOUND: no RTEM entitlement for this channel")
        return pb.TopicInfo(
            topic_name=topic,
            can_subscribe=topic != "/event/NoSubscribeEvent",
            tenant_guid="synthetic-response-tenant",
        )

    async def aclose(self) -> None:
        self.closed = True


@pytest.fixture(autouse=True)
def _fake_pubsub_client(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every test gets the fake PubSubClient unless it monkeypatches its own."""
    monkeypatch.setattr(doctor_module, "PubSubClient", _FakePubSubClient)


# ---------------------------------------------------------------------------
# Happy path: everything PASSes
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_all_checks_pass_returns_0(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    cfg = base_config(
        sources={
            "pubsub": {"enabled": True, "topics": ["/event/ApexCalloutEventStream"]},
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
        }
    )

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out

    assert rc == 0
    assert "FAIL" not in out
    assert "config" in out and "PASS" in out
    assert "pubsub:/event/ApexCalloutEventStream" in out
    assert "passed" in out.splitlines()[-1]


# ---------------------------------------------------------------------------
# Helper: doctor loads config from a path, so tests write one out
# ---------------------------------------------------------------------------


def _write_yaml(cfg: Config) -> Path:
    """Dump the already-built Config back out to a temp YAML file.

    Simplest way to hand run_doctor() a path while building the Config value
    via the pydantic model (validation, defaults, coercions already applied).
    """
    import tempfile

    import yaml

    data = json.loads(cfg.model_dump_json())
    # Secrets round-trip as their plaintext value via model_dump_json's
    # SecretStr serializer set to expose value for this test-only dump.
    fd, path = tempfile.mkstemp(suffix=".yaml")
    with open(fd, "w") as fh:
        yaml.safe_dump(data, fh)
    return Path(path)


# ---------------------------------------------------------------------------
# Config check
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_config_load_error_short_circuits_and_returns_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # Syntactically valid YAML, but missing the required salesforce.client_id
    # -> pydantic ValidationError -> ConfigError at load() (check #1's FAIL).
    bad = tmp_path / "bad.yaml"
    bad.write_text(
        """
salesforce:
  username: svc@example.com
sink:
  loki:
    url: http://x/loki/api/v1/push
""".lstrip()
    )

    rc = await run_doctor(bad)
    out = capsys.readouterr().out

    # A config that can't even load returns the shared config-error code (2),
    # matching cli.py's --check/run/backfill (#71 item 4).
    assert rc == 2
    lines = {line.split()[0]: line for line in out.splitlines() if line.split()}
    assert "config" in lines and "FAIL" in lines["config"]
    for name in (
        "auth",
        "permissions",
        "pubsub",
        "entitlement",
        "loki",
        "transforms",
        "telemetry",
        "traces",
        "state",
        "coordinator",
        "limits",
    ):
        assert name in lines, f"{name} row missing"
        assert "SKIP" in lines[name]


@pytest.mark.asyncio
async def test_config_wiring_error_fails_config_check(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    """An App.build() wiring error (e.g. reserved static label) fails check #1."""
    cfg = base_config(
        sink={"loki": {"url": "http://x/loki/api/v1/push", "labels": {"source": "x"}}}
    )

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out

    # An App.build() wiring error is the same "bad config" class → exit 2.
    assert rc == 2
    assert "config" in out
    config_line = next(line for line in out.splitlines() if line.startswith("config"))
    assert "FAIL" in config_line


# ---------------------------------------------------------------------------
# Auth check
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("org_id", [None, "example-org"])
@respx.mock
async def test_auth_failure_skips_sf_dependents_but_runs_loki_and_state(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str], org_id: str | None
) -> None:
    respx.post(TOKEN_URL).mock(return_value=httpx.Response(400, json={"error": "invalid_client"}))
    loki = _mock_loki_ok()
    cfg = base_config()
    cfg.salesforce.org_id = org_id

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    lines = {line.split()[0]: line for line in out.splitlines() if line.split()}

    assert rc == 1
    assert "FAIL" in lines["auth"]
    for name in ("permissions", "pubsub", "entitlement", "limits"):
        assert "SKIP" in lines[name], f"{name} should be skipped: {lines[name]}"
    # Independent of Salesforce auth — still run.
    assert "PASS" in lines["loki"]
    (call,) = loki.calls
    labels, _ = _decode_loki_probe(call.request)
    assert 'source="sf2loki-doctor"' in labels
    if org_id is None:
        assert "sf_org_id=" not in labels
    else:
        assert f'sf_org_id="{org_id}"' in labels
    assert "PASS" in lines["state"]
    assert "SKIP" in lines["transforms"]  # no hash rules configured
    assert "SKIP" in lines["telemetry"]  # telemetry disabled by default
    assert "SKIP" in lines["traces"]
    assert "SKIP" in lines["coordinator"]  # coordinate.type is 'noop' by default


def test_auth_failure_hint_client_credentials_generic_host() -> None:
    hint = _auth_failure_hint("client_credentials", "https://login.salesforce.com", "bad")
    assert "My Domain" in hint


def test_auth_failure_hint_jwt_invalid_grant() -> None:
    hint = _auth_failure_hint("jwt_bearer", "https://x.my.salesforce.com", "invalid_grant: x")
    assert "pre-authorised" in hint or "cert" in hint


def test_auth_failure_hint_empty_when_no_match() -> None:
    assert _auth_failure_hint("jwt_bearer", "https://x.my.salesforce.com", "some other error") == ""


# ---------------------------------------------------------------------------
# Permissions check
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_permissions_403_fails(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    respx.get(DESCRIBE_URL).mock(return_value=httpx.Response(403, text="INSUFFICIENT_ACCESS"))
    _mock_soql_default()  # Entitlement discovery also runs with EventLogFile enabled.
    cfg = base_config(
        sources={
            "pubsub": {"enabled": False},
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": True, "event_types": [{"name": "Login"}]},
        }
    )

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("permissions"))

    assert rc == 1
    assert "FAIL" in line
    assert "View Event Log Files" in line


@pytest.mark.parametrize(
    ("soql_status", "expected_exit", "expected_status"),
    [(200, 0, "PASS"), (403, 1, "FAIL")],
    ids=["allowed", "denied"],
)
@respx.mock
def test_permissions_probes_configured_eventlog_object(
    base_config: Callable[..., Config],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    soql_status: int,
    expected_exit: int,
    expected_status: str,
) -> None:
    _mock_token_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    describe = respx.get(DESCRIBE_URL).respond(403, text="INSUFFICIENT_ACCESS")
    query = respx.get(QUERY_URL).mock(
        return_value=(
            httpx.Response(200, json={"records": [], "done": True})
            if soql_status == 200
            else httpx.Response(403, json=[{"errorCode": "INSUFFICIENT_ACCESS"}])
        )
    )
    cfg = base_config(
        sources={
            "pubsub": {"enabled": False},
            "eventlog_objects": {"enabled": True, "objects": [{"name": "LoginEvent"}]},
            "eventlogfile": {"enabled": False},
        }
    )

    path = tmp_path / "config.yaml"
    path.write_text(cfg.model_dump_json())
    rc = main(["--config", str(path), "doctor", "--json"])
    payload = json.loads(capsys.readouterr().out)
    (permissions,) = [row for row in payload["checks"] if row["name"] == "permissions"]

    assert not describe.called, "EventLogFile describe ran while disabled"
    (call,) = query.calls
    assert call.request.url.params["q"] == "SELECT Id FROM LoginEvent LIMIT 1"
    assert rc == payload["exit_code"] == expected_exit
    assert permissions["status"] == expected_status
    assert "LoginEvent" in permissions["detail"]


@pytest.mark.asyncio
@respx.mock
async def test_permissions_probes_configured_fields_and_level_field(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    seen_queries: list[str] = []

    def _capture_soql(request: httpx.Request) -> httpx.Response:
        seen_queries.append(request.url.params.get("q", ""))
        return httpx.Response(200, json={"records": [], "done": True})

    respx.get(QUERY_URL).mock(side_effect=_capture_soql)
    cfg = base_config(
        sources={
            "pubsub": {"enabled": False},
            "eventlog_objects": {
                "enabled": True,
                "objects": [
                    {"name": "LoginEvent"},
                    {
                        "name": "LogEntry__c",
                        "timestamp_field": "Timestamp__c",
                        "fields": ["Message__c", "Log__r.Name"],
                        "level_field": "LoggingLevel__c",
                    },
                ],
            },
            "eventlogfile": {"enabled": False},
        }
    )

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("permissions"))

    assert rc == 0
    assert "PASS" in line
    assert seen_queries == [
        "SELECT Id FROM LoginEvent LIMIT 1",
        (
            "SELECT Message__c, Log__r.Name, Id, Timestamp__c, LoggingLevel__c "
            "FROM LogEntry__c LIMIT 1"
        ),
    ]


@pytest.mark.asyncio
@respx.mock
async def test_permissions_fails_when_configured_field_probe_fails(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    respx.get(QUERY_URL).mock(
        return_value=httpx.Response(
            400,
            json=[{"message": "No such column 'Missing__c'", "errorCode": "INVALID_FIELD"}],
        )
    )
    cfg = base_config(
        sources={
            "pubsub": {"enabled": False},
            "eventlog_objects": {
                "enabled": True,
                "objects": [
                    {
                        "name": "LogEntry__c",
                        "timestamp_field": "Timestamp__c",
                        "fields": ["Missing__c"],
                    }
                ],
            },
            "eventlogfile": {"enabled": False},
        }
    )

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("permissions"))

    assert rc == 1
    assert "FAIL" in line
    assert "LogEntry__c" in line


# ---------------------------------------------------------------------------
# Pubsub check
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_pubsub_disabled_is_skipped(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    cfg = base_config()  # pubsub disabled by default

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("pubsub"))

    assert rc == 0
    assert "SKIP" in line


@pytest.mark.asyncio
@respx.mock
async def test_pubsub_wildcard_warns_without_probing(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    respx.get(GLOBAL_DESCRIBE_URL).mock(return_value=httpx.Response(200, json={"sobjects": []}))
    cfg = base_config(
        sources={
            "pubsub": {"enabled": True, "topics": ["*"]},
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
        }
    )

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("pubsub"))

    assert rc == 0
    assert "WARN" in line
    assert "wildcard" in line


@pytest.mark.asyncio
@pytest.mark.parametrize("describe_status", [200, 503])
@respx.mock(assert_all_called=False)
async def test_pubsub_wildcard_reports_event_store_twins_filtered_by_globs(
    base_config: Callable[..., Config],
    capsys: pytest.CaptureFixture[str],
    respx_mock: respx.MockRouter,
    describe_status: int,
) -> None:
    respx_mock.post(TOKEN_URL).mock(
        return_value=httpx.Response(200, json={"access_token": "tok", "instance_url": INSTANCE_URL})
    )
    respx_mock.get(DESCRIBE_URL).mock(
        return_value=httpx.Response(200, json={"name": "EventLogFile"})
    )
    respx_mock.get(LIMITS_URL).mock(return_value=httpx.Response(200, json=_SAMPLE_LIMITS))
    respx_mock.post(LOKI_PUSH_URL).mock(return_value=httpx.Response(204))
    names = [
        "SessionHijackingEventStore",
        "SessionHijackingEvent",
        "ApiAnomalyEventStore",
        "ApiAnomalyEvent",
        "FileEventStore",
        "FileEvent",
        "IdentityProviderEventStore",
        "LoginEventStream",
    ]
    respx_mock.get(GLOBAL_DESCRIBE_URL).mock(
        return_value=httpx.Response(
            describe_status, json={"sobjects": [{"name": n} for n in names]}
        )
    )
    explicit = "/event/GoodEventStream"
    cfg = base_config(
        sources={
            "pubsub": {
                "enabled": True,
                "topics": ["*", explicit],
                "include": [explicit, "/event/Api*", "/event/File*"],
                "exclude": ["*/ApiAnomalyEvent"],
            },
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
        }
    )

    rc = await run_doctor(_write_yaml(cfg), json_output=True)
    rows = {row["name"]: row for row in json.loads(capsys.readouterr().out)["checks"]}

    assert rc == 0
    assert {name for name in rows if name.startswith("pubsub")} == {"pubsub", f"pubsub:{explicit}"}
    assert rows[f"pubsub:{explicit}"]["status"] == "PASS"
    assert rows["pubsub"]["status"] == "WARN"
    assert "per-topic reachability not probed" in rows["pubsub"]["detail"]
    expected_note = (
        "EventStore twins excluded by include/exclude: "
        "ApiAnomalyEventStore, SessionHijackingEventStore"
        if describe_status == 200
        else "describeGlobal discovery failed (HTTP 503)"
    )
    assert rows["pubsub"]["detail"].endswith(expected_note)


@pytest.mark.asyncio
@respx.mock
async def test_pubsub_per_topic_grpc_error_fails_only_that_topic(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    cfg = base_config(
        sources={
            "pubsub": {
                "enabled": True,
                "topics": ["/event/GoodEventStream", "/event/BadEventStream"],
            },
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
        }
    )

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    good_line = next(
        ln for ln in out.splitlines() if ln.startswith("pubsub:/event/GoodEventStream")
    )
    bad_line = next(ln for ln in out.splitlines() if ln.startswith("pubsub:/event/BadEventStream"))

    assert rc == 1
    assert "PASS" in good_line
    assert "FAIL" in bad_line
    assert "NOT_FOUND" in bad_line


@pytest.mark.asyncio
@respx.mock
async def test_pubsub_subscription_denied_in_successful_response_fails_doctor_json(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    denied = "/event/NoSubscribeEvent"
    allowed = "/event/GoodEventStream"
    cfg = base_config(
        sources={
            "pubsub": {"enabled": True, "topics": [denied, allowed]},
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
        }
    )

    rc = await run_doctor(_write_yaml(cfg), json_output=True)
    output = capsys.readouterr().out
    payload = json.loads(output)
    rows = {row["name"]: row for row in payload["checks"]}

    denied_row = rows[f"pubsub:{denied}"]
    assert denied_row["status"] == "FAIL"
    assert "subscribe permissions" in denied_row["detail"]
    assert "integration user" in denied_row["detail"]
    assert rows[f"pubsub:{allowed}"] == {
        "name": f"pubsub:{allowed}",
        "status": "PASS",
        "detail": "topic reachable",
        "org": "",
    }
    assert payload["exit_code"] == rc == 1
    assert "synthetic-response-tenant" not in output


# ---------------------------------------------------------------------------
# Entitlement check
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_entitlement_disabled_is_skipped(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    cfg = base_config()

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("entitlement"))

    assert rc == 0
    assert "SKIP" in line


@pytest.mark.asyncio
@respx.mock
async def test_entitlement_warns_for_type_with_no_files(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    # _soql_responder's GROUP BY branch returns only "Login" as produced.
    respx.get(QUERY_URL).mock(side_effect=_soql_responder)
    cfg = base_config(
        sources={
            "pubsub": {"enabled": False},
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": True, "event_types": ["Login", "ReportExport"]},
        }
    )

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("entitlement"))

    assert rc == 0  # WARN, not FAIL
    assert "WARN" in line
    assert "ReportExport" in line


@pytest.mark.parametrize(
    ("interval", "records", "status"),
    [
        pytest.param("Hourly", [], "WARN", id="empty-hourly"),
        pytest.param("Daily", [], "WARN", id="empty-daily"),
        pytest.param("Hourly", [{"EventType": "Login"}], "PASS", id="populated"),
    ],
)
@pytest.mark.asyncio
@respx.mock
async def test_entitlement_wildcard_reports_discovery(
    base_config: Callable[..., Config],
    capsys: pytest.CaptureFixture[str],
    interval: str,
    records: list[dict[str, str]],
    status: str,
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    respx.get(QUERY_URL).mock(
        return_value=httpx.Response(200, json={"records": records, "done": True})
    )
    cfg = base_config(
        sources={
            "pubsub": {"enabled": False},
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": True, "interval": interval, "event_types": ["*"]},
        }
    )

    rc = await run_doctor(_write_yaml(cfg))
    line = next(ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("entitlement"))

    assert rc == 0
    assert line.split()[1] == status
    assert f"{len(records)} {interval} EventType(s)" in line
    if not records:
        assert "check Event Monitoring entitlement" in line
        if interval == "Hourly":
            assert "hourly opt-in" in line
            assert "Daily files" in line


# ---------------------------------------------------------------------------
# Loki check
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_loki_push_pass_reports_latency_and_sends_deployment_labels_without_metadata(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    respx.get(f"{INSTANCE_URL}/services/oauth2/userinfo").mock(
        return_value=httpx.Response(200, json={"organization_id": "example-org"})
    )
    loki = _mock_loki_ok()
    cfg = base_config(
        sink={
            "loki": {"url": LOKI_PUSH_URL, "labels": {"environment": "staging", "org": "example"}}
        }
    )
    cfg.salesforce.org_id = None

    rc = await run_doctor(_write_yaml(cfg))
    line = next(ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("loki"))

    assert rc == 0
    assert "PASS" in line
    assert "ms" in line
    (call,) = loki.calls
    labels, metadata = _decode_loki_probe(call.request)
    assert labels == (
        '{environment="staging",job="sf2loki",org="example",service_name="sf2loki",'
        'sf_org_id="example-org",source="sf2loki-doctor"}'
    )
    assert metadata == {}


@pytest.mark.asyncio
@respx.mock
async def test_loki_rejected_metadata_fails_when_bare_probe_passes(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()

    def respond(request: httpx.Request) -> httpx.Response:
        _, metadata = _decode_loki_probe(request)
        return httpx.Response(400 if metadata else 204)

    route = respx.post(LOKI_PUSH_URL).mock(side_effect=respond)
    cfg = base_config(
        sink={"loki": {"url": LOKI_PUSH_URL, "structured_metadata_fields": ["user_id"]}}
    )

    rc = await run_doctor(_write_yaml(cfg))
    line = next(ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("loki"))

    assert rc == 1
    assert "FAIL" in line
    assert "allow_structured_metadata" in line and "schema v13" in line and "TSDB" in line
    probes = [_decode_loki_probe(call.request) for call in route.calls]
    assert [metadata for _, metadata in probes] == [{"sf2loki_doctor": "1"}, {}]
    assert probes[0][0] == probes[1][0]


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["eventlogfile", "eventlog_objects", "apexlog"])
@respx.mock
async def test_loki_probe_includes_metadata_when_only_a_source_supplies_it(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str], source: str
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    sources: dict[str, Any] = {
        "pubsub": {"enabled": False},
        "eventlog_objects": {"enabled": False},
        "eventlogfile": {"enabled": False},
    }
    if source == "eventlogfile":
        sources[source] = {
            "enabled": True,
            "event_types": [{"name": "Login", "structured_metadata_fields": ["USER_ID"]}],
        }
        _mock_soql_default()
    elif source == "eventlog_objects":
        sources[source] = {"enabled": True, "objects": [{"name": "LoginHistory"}]}
        _mock_soql_default()
    else:
        sources[source] = {"enabled": True}
        respx.get(TOOLING_QUERY_URL).mock(
            return_value=httpx.Response(200, json={"totalSize": 1, "records": []})
        )
    loki = _mock_loki_ok()

    rc = await run_doctor(_write_yaml(base_config(sources=sources)))
    line = next(ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("loki"))

    assert rc == 0
    assert "PASS" in line
    (call,) = loki.calls
    _, metadata = _decode_loki_probe(call.request)
    assert metadata == {"sf2loki_doctor": "1"}


@pytest.mark.asyncio
@pytest.mark.parametrize("statuses", [(400, 400), (400, 403), (413,)])
@respx.mock
async def test_loki_keeps_original_rejection_if_metadata_is_not_isolated(
    base_config: Callable[..., Config],
    capsys: pytest.CaptureFixture[str],
    statuses: tuple[int, ...],
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    route = respx.post(LOKI_PUSH_URL).mock(side_effect=[httpx.Response(s) for s in statuses])
    cfg = base_config(
        sink={"loki": {"url": LOKI_PUSH_URL, "structured_metadata_fields": ["user_id"]}}
    )

    rc = await run_doctor(_write_yaml(cfg))
    line = next(ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("loki"))

    assert rc == 1
    assert "FAIL" in line
    assert line.endswith(f"unsplittable {statuses[0]}: single-entry batch rejected")
    probes = [_decode_loki_probe(call.request) for call in route.calls]
    expected_metadata = [{"sf2loki_doctor": "1"}]
    if len(statuses) == 2:
        expected_metadata.append({})
    assert [metadata for _, metadata in probes] == expected_metadata


@pytest.mark.asyncio
@respx.mock
async def test_loki_401_fails_with_tenant_hint(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    loki = respx.post(LOKI_PUSH_URL).mock(return_value=httpx.Response(401, text="unauthorized"))
    cfg = base_config(
        sink={"loki": {"url": LOKI_PUSH_URL, "structured_metadata_fields": ["user_id"]}}
    )

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("loki"))

    assert rc == 1
    assert "FAIL" in line
    assert "tenant_id" in line
    (call,) = loki.calls
    _, metadata = _decode_loki_probe(call.request)
    assert metadata == {"sf2loki_doctor": "1"}


# ---------------------------------------------------------------------------
# State check
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_state_file_absent_still_passes(
    base_config: Callable[..., Config], tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    state_dir = tmp_path / "state"
    cfg = base_config(state={"file": {"path": str(state_dir / "state.json")}})

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("state"))

    assert rc == 0
    assert "PASS" in line
    assert f"{cfg.state.file.path} does not exist yet" in line
    assert f"{cfg.state.file.path}.lock does not exist yet" in line
    assert f"{cfg.state.file.path}.commit-lock does not exist yet" in line
    assert not list(state_dir.iterdir())


@pytest.mark.asyncio
@respx.mock
async def test_state_dir_permission_denied_fails(
    base_config: Callable[..., Config], tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    state_dir = tmp_path / "locked"
    state_dir.mkdir()
    state_dir.chmod(0o000)
    cfg = base_config(state={"file": {"path": str(state_dir / "state.json")}})

    try:
        rc = await run_doctor(_write_yaml(cfg))
    finally:
        state_dir.chmod(0o700)  # restore so tmp_path cleanup can remove it
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("state"))

    assert rc == 1
    assert "FAIL" in line
    assert "uid 10001" in line


def _deny_file_open(
    monkeypatch: pytest.MonkeyPatch, path: Path, *, write_only: bool = False
) -> None:
    """Enforce the test file's mode even if the process can bypass permissions."""
    real_open = os.open
    real_io_open = io.open

    def denied(file: Any, *, writing: bool) -> bool:
        return (
            (not write_only or writing)
            and not isinstance(file, int)
            and os.fsdecode(file) == os.fspath(path)
        )

    def os_open(file: Any, flags: int, *args: Any, **kwargs: Any) -> int:
        if denied(file, writing=flags & os.O_ACCMODE != os.O_RDONLY):
            raise PermissionError(errno.EACCES, "Permission denied", path)
        return real_open(file, flags, *args, **kwargs)

    def io_open(file: Any, mode: str = "r", *args: Any, **kwargs: Any) -> Any:
        if denied(file, writing=any(flag in mode for flag in "+wax")):
            raise PermissionError(errno.EACCES, "Permission denied", path)
        return real_io_open(file, mode, *args, **kwargs)

    monkeypatch.setattr(os, "open", os_open)
    monkeypatch.setattr(io, "open", io_open)


@pytest.mark.asyncio
@respx.mock
async def test_state_file_unreadable_fails(
    base_config: Callable[..., Config],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    cfg = base_config()
    path = cfg.state.file.path
    config_path = path.parent.parent / "config.yaml"
    config_path.write_text(cfg.model_dump_json())
    writer = FileCheckpointStore(path)
    try:
        await writer.commit("stream", "checkpoint")
    finally:
        writer.close()
    path.chmod(0o000)
    _deny_file_open(monkeypatch, path)
    reader = FileCheckpointStore(path)

    try:
        with pytest.raises(PermissionError) as error:
            await reader.load("stream")
        rc = await run_doctor(config_path, json_output=True)
    finally:
        reader.close()
        path.chmod(0o600)

    assert error.value.filename == path
    assert rc == 1
    result = next(
        row for row in json.loads(capsys.readouterr().out)["checks"] if row["name"] == "state"
    )
    assert result["status"] == "FAIL"
    assert str(path) in result["detail"]
    assert all(hint in result["detail"] for hint in ("uid 10001", "chmod", "chown"))


def test_state_lock_sidecar_unreadable_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = FileStateConfig(path=tmp_path / "checkpoints.json")
    cfg.path.write_text("{}")
    lock_path = tmp_path / "checkpoints.json.lock"
    lock_path.touch()
    # A read-only open would succeed. The daemon needs both read and write access.
    lock_path.chmod(0o444)
    _deny_file_open(monkeypatch, lock_path, write_only=True)
    try:
        result = doctor_module._check_state_file(cfg)
    finally:
        lock_path.chmod(0o600)

    assert result.status == "FAIL"
    assert str(lock_path) in result.detail
    assert "reading and writing" in result.detail


def test_state_file_not_a_regular_file_fails(tmp_path: Path) -> None:
    cfg = FileStateConfig(path=tmp_path / "checkpoints.json")
    cfg.path.mkdir()

    result = doctor_module._check_state_file(cfg)

    assert result.status == "FAIL"
    assert str(cfg.path) in result.detail
    assert "not a regular file" in result.detail


def test_state_file_read_only_passes_with_daemon_lock_held(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Even a configured path that used to be the scratch probe name is safe.
    cfg = FileStateConfig(path=tmp_path / ".sf2loki-doctor-probe")
    lock_path = tmp_path / ".sf2loki-doctor-probe.lock"
    data = b'{"stream": "checkpoint"}'
    cfg.path.write_bytes(data)
    cfg.path.chmod(0o444)
    _deny_file_open(monkeypatch, cfg.path, write_only=True)
    lock_path.write_bytes(b"sidecar")
    real_flock = fcntl.flock
    live_inode = lock_path.stat().st_ino

    def flock(fd: int, operation: int) -> None:
        assert os.fstat(fd).st_ino != live_inode, "doctor must not flock the real sidecar"
        real_flock(fd, operation)

    with lock_path.open("r+") as holder:
        fcntl.flock(holder, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with monkeypatch.context() as patch:
            patch.setattr(fcntl, "flock", flock)
            result = doctor_module._check_state_file(cfg)
        with lock_path.open("r+") as contender, pytest.raises(BlockingIOError):
            fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)

    assert result.status == "PASS"
    assert f"{cfg.path} is readable;" in result.detail
    assert f"{lock_path} is readable and writable" in result.detail
    assert cfg.path.read_bytes() == data
    assert lock_path.read_bytes() == b"sidecar"
    assert set(tmp_path.iterdir()) == {cfg.path, lock_path}


@pytest.mark.asyncio
async def test_coordinated_state_does_not_require_the_unused_lock(
    base_config: Callable[..., Config], monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = base_config(coordinate={"type": "file_lease"})
    path = cfg.state.file.path
    path.parent.mkdir()
    path.write_text("{}")
    lock_path = path.with_name(path.name + ".lock")
    lock_path.touch()
    _deny_file_open(monkeypatch, lock_path)

    result = await doctor_module._check_state(cfg)

    assert result.status == "PASS"
    assert f"{path} is readable" in result.detail
    assert str(lock_path) not in result.detail


@pytest.mark.parametrize("coordinate_type", ["noop", "file_lease"])
@respx.mock
def test_cli_doctor_unwritable_commit_lock_fails(
    base_config: Callable[..., Config],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    coordinate_type: str,
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    coordinate: dict[str, Any] = {"type": coordinate_type}
    if coordinate_type == "file_lease":
        coordinate["file_lease"] = {"path": str(tmp_path / "lease" / "leader.lease")}
    cfg = base_config(coordinate=coordinate)
    path = cfg.state.file.path
    commit_lock_path = path.with_name(path.name + ".commit-lock")
    config_path = tmp_path / "config.yaml"
    config_path.write_text(cfg.model_dump_json())

    exclusive_lock = coordinate_type == "noop"
    writer = FileCheckpointStore(path, exclusive_lock=exclusive_lock)
    try:
        asyncio.run(writer.commit("stream", "checkpoint"))
    finally:
        writer.close()
    expected_files = set(path.parent.iterdir())

    commit_lock_path.chmod(0o444)
    _deny_file_open(monkeypatch, commit_lock_path, write_only=True)
    failing_writer = FileCheckpointStore(path, exclusive_lock=exclusive_lock)
    try:
        with pytest.raises(PermissionError) as error:
            asyncio.run(failing_writer.commit("stream", "next"))
        rc = main(["--config", str(config_path), "doctor", "--json"])
    finally:
        failing_writer.close()
        commit_lock_path.chmod(0o600)

    assert Path(error.value.filename) == commit_lock_path
    assert rc == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["exit_code"] == 1
    result = next(row for row in payload["checks"] if row["name"] == "state")
    assert result["status"] == "FAIL"
    assert str(commit_lock_path) in result["detail"]
    assert all(hint in result["detail"] for hint in ("uid 10001", "chmod", "chown"))
    assert set(path.parent.iterdir()) == expected_files


def test_state_commit_lock_non_regular_file_fails(tmp_path: Path) -> None:
    cfg = FileStateConfig(path=tmp_path / "checkpoints.json")
    cfg.path.write_text("{}")
    commit_lock_path = tmp_path / "checkpoints.json.commit-lock"
    commit_lock_path.mkdir()

    result = doctor_module._check_state_file(cfg)

    assert result.status == "FAIL"
    assert str(commit_lock_path) in result.detail
    assert "not a regular file" in result.detail


@pytest.mark.parametrize("exclusive_lock", [True, False], ids=["standalone", "coordinated"])
def test_state_commit_lock_write_only_passes_while_locked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, exclusive_lock: bool
) -> None:
    cfg = FileStateConfig(path=tmp_path / "checkpoints.json")
    cfg.path.write_text("{}")
    expected_files = {cfg.path}
    if exclusive_lock:
        lock_path = tmp_path / "checkpoints.json.lock"
        lock_path.write_bytes(b"sidecar")
        expected_files.add(lock_path)
    commit_lock_path = tmp_path / "checkpoints.json.commit-lock"
    commit_lock_path.write_bytes(b"pub-lock")
    expected_files.add(commit_lock_path)

    commit_lock_path.chmod(0o200)
    real_flock = fcntl.flock
    live_inode = commit_lock_path.stat().st_ino

    def flock(fd: int, operation: int) -> None:
        assert os.fstat(fd).st_ino != live_inode, "doctor must not flock the real publication lock"
        real_flock(fd, operation)

    try:
        with commit_lock_path.open("ab") as holder:
            fcntl.flock(holder, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with monkeypatch.context() as patch:
                patch.setattr(fcntl, "flock", flock)
                result = doctor_module._check_state_file(cfg, exclusive_lock=exclusive_lock)
            with commit_lock_path.open("ab") as contender, pytest.raises(BlockingIOError):
                fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        commit_lock_path.chmod(0o600)

    assert result.status == "PASS"
    assert f"{commit_lock_path} is writable" in result.detail
    assert commit_lock_path.read_bytes() == b"pub-lock"
    assert set(tmp_path.iterdir()) == expected_files


# ---------------------------------------------------------------------------
# State check — s3/gcs backends (issue #59)
# ---------------------------------------------------------------------------


class _FakeCheckpointStore:
    """Drop-in for CheckpointStore.load/commit (+ optional close) — lets the
    s3/gcs state probe be tested without aiobotocore/gcloud-aio-storage
    installed (mirrors the "fake PubSubClient" boundary-mocking approach used
    for the gRPC pubsub check elsewhere in this file)."""

    def __init__(
        self, *, existing: dict[str, str] | None = None, commit_error: Exception | None = None
    ) -> None:
        self.data = dict(existing or {})
        self.commit_error = commit_error
        self.closed = False
        self.loaded_keys: list[str] = []
        self.committed: list[tuple[str, str]] = []

    async def load(self, key: str) -> str | None:
        self.loaded_keys.append(key)
        return self.data.get(key)

    async def commit(self, key: str, value: str) -> None:
        if self.commit_error is not None:
            raise self.commit_error
        self.committed.append((key, value))
        self.data[key] = value

    async def close(self) -> None:
        self.closed = True


def test_probe_state_config_suffixes_s3_key_not_real_key() -> None:
    from sf2loki.config import S3StateConfig, StateConfig

    state = StateConfig(store="s3", s3=S3StateConfig(bucket="b", key="sf2loki/state.json"))
    probe = doctor_module._probe_state_config(state)

    assert probe.s3.key != state.s3.key
    assert probe.s3.bucket == state.s3.bucket


def test_probe_state_config_suffixes_gcs_object_not_real_object() -> None:
    from sf2loki.config import GcsStateConfig, StateConfig

    state = StateConfig(
        store="gcs", gcs=GcsStateConfig(bucket="b", object_name="sf2loki/state.json")
    )
    probe = doctor_module._probe_state_config(state)

    assert probe.gcs.object_name != state.gcs.object_name
    assert probe.gcs.bucket == state.gcs.bucket


@pytest.mark.asyncio
async def test_store_without_a_probe_is_reported_and_never_written(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from sf2loki.config import StateConfig

    # model_copy skips validation, so this is a store that config gained and doctor did not.
    state = StateConfig().model_copy(update={"store": "future-store"})
    fake_store = _FakeCheckpointStore()
    monkeypatch.setattr(doctor_module, "build_store", lambda cfg: fake_store)

    result = await doctor_module._check_state_object(state)

    assert fake_store.committed == []
    assert result.status == "FAIL"
    assert "future-store" in result.detail


def test_every_state_store_has_a_probe_that_spares_the_real_document() -> None:
    """Fails when config gains a store that doctor has no safe probe for."""
    from sf2loki.config import StateConfig

    checked_without_a_write = {"file", "configmap"}  # own checks, never _check_state_object
    stores = get_args(StateConfig.model_fields["store"].annotation)
    assert {"file", "s3"} <= set(stores)
    for store in stores:
        state = StateConfig().model_copy(update={"store": store})
        probe = doctor_module._probe_state_config(state)
        assert (probe == state) is (store in checked_without_a_write), store


def test_probe_state_config_leaves_file_backend_unchanged() -> None:
    from sf2loki.config import StateConfig

    state = StateConfig(store="file")
    probe = doctor_module._probe_state_config(state)

    assert probe.file.path == state.file.path


@pytest.mark.asyncio
async def test_check_state_object_s3_passes_and_probes_doctor_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from sf2loki.config import S3StateConfig, StateConfig

    state = StateConfig(store="s3", s3=S3StateConfig(bucket="b", key="sf2loki/state.json"))
    fake_store = _FakeCheckpointStore()
    seen_cfgs: list[StateConfig] = []

    def fake_build_store(cfg: StateConfig) -> _FakeCheckpointStore:
        seen_cfgs.append(cfg)
        return fake_store

    monkeypatch.setattr(doctor_module, "build_store", fake_build_store)

    result = await doctor_module._check_state_object(state)

    assert result.name == "state"
    assert result.status == "PASS"
    assert seen_cfgs[0].s3.key != state.s3.key  # never the real key
    assert fake_store.loaded_keys == ["doctor"]
    assert fake_store.committed[0][0] == "doctor"
    assert fake_store.closed is True
    assert "s3://b/" in result.detail


@pytest.mark.asyncio
async def test_check_state_object_gcs_passes(monkeypatch: pytest.MonkeyPatch) -> None:
    from sf2loki.config import GcsStateConfig, StateConfig

    state = StateConfig(
        store="gcs", gcs=GcsStateConfig(bucket="b", object_name="sf2loki/state.json")
    )
    fake_store = _FakeCheckpointStore()
    monkeypatch.setattr(doctor_module, "build_store", lambda cfg: fake_store)

    result = await doctor_module._check_state_object(state)

    assert result.status == "PASS"
    assert "gs://b/" in result.detail


@pytest.mark.asyncio
async def test_check_state_object_azure_only_probes_separate_blob(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from sf2loki.config import StateConfig

    state = StateConfig(
        store="azure", azure={"container": "checkpoints", "connection_string_file": "/mount/secret"}
    )
    fake_store = _FakeCheckpointStore()
    seen: list[StateConfig] = []

    def fake_build_store(cfg: StateConfig) -> _FakeCheckpointStore:
        seen.append(cfg)
        return fake_store

    monkeypatch.setattr(doctor_module, "build_store", fake_build_store)
    result = await doctor_module._check_state_object(state)

    assert result.status == "PASS"
    probe = seen[0].azure
    assert probe.blob_name.startswith(state.azure.blob_name + ".")
    assert probe.connection_string_file == state.azure.connection_string_file
    assert f"azure://checkpoints/{probe.blob_name}" in result.detail
    assert fake_store.loaded_keys == ["doctor"]
    assert fake_store.committed[0][0] == "doctor"
    assert fake_store.closed


@pytest.mark.asyncio
async def test_check_state_object_missing_extra_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    from sf2loki.config import ConfigError, S3StateConfig, StateConfig

    state = StateConfig(store="s3", s3=S3StateConfig(bucket="b"))

    def fake_build_store(cfg: StateConfig) -> Any:
        raise ConfigError("state.store is 's3' ... install the extra: uv sync --extra s3")

    monkeypatch.setattr(doctor_module, "build_store", fake_build_store)

    result = await doctor_module._check_state_object(state)

    assert result.status == "FAIL"
    assert "uv sync --extra s3" in result.detail


class _FakeK8sError(Exception):
    def __init__(self, status: int) -> None:
        super().__init__(f"HTTP {status}")
        self.status = status


class _FakeCoreV1Api:
    def __init__(
        self,
        *,
        existing: Any = None,
        read_error: Exception | None = None,
        create_error: Exception | None = None,
        replace_error: Exception | None = None,
    ) -> None:
        self.existing = existing
        self.read_error = read_error
        self.create_error = create_error
        self.replace_error = replace_error
        self.calls: list[tuple[str, dict[str, Any]]] = []

    @contextlib.asynccontextmanager
    async def connect(self):
        yield self

    async def read_namespaced_config_map(self, *, name: str, namespace: str) -> Any:
        self.calls.append(("read", {"name": name, "namespace": namespace}))
        if self.read_error is not None:
            raise self.read_error
        if self.existing is None:
            raise _FakeK8sError(404)
        return self.existing

    async def create_namespaced_config_map(
        self, *, namespace: str, body: dict[str, Any], dry_run: str | None = None
    ) -> Any:
        self.calls.append(("create", {"namespace": namespace, "body": body, "dry_run": dry_run}))
        if self.create_error is not None:
            raise self.create_error
        # Kubernetes checks RBAC before storage, then DryRunnableStorage.Create returns 409.
        if self.existing is not None:
            raise _FakeK8sError(409)
        return body

    async def replace_namespaced_config_map(
        self, *, name: str, namespace: str, body: Any, dry_run: str | None = None
    ) -> Any:
        self.calls.append(
            ("replace", {"name": name, "namespace": namespace, "body": body, "dry_run": dry_run})
        )
        if self.replace_error is not None:
            raise self.replace_error
        # ConfigMap AllowCreateOnUpdate() is false, so an authorised replace on absent returns 404.
        if self.existing is None:
            raise _FakeK8sError(404)
        return body


@pytest.mark.asyncio
async def test_check_state_configmap_missing_extra_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from sf2loki.config import ConfigMapStateConfig

    monkeypatch.setattr("sf2loki.doctor.importlib.util.find_spec", lambda _name: None)
    result = await doctor_module._check_state_configmap(ConfigMapStateConfig())
    assert result.status == "FAIL"
    assert "uv sync --extra k8s" in result.detail


@pytest.mark.asyncio
async def test_check_state_configmap_absent_uses_dry_run_create() -> None:
    from sf2loki.config import ConfigMapStateConfig

    api = _FakeCoreV1Api()
    cfg = ConfigMapStateConfig(namespace="sf2loki", name="sf2loki-checkpoints")
    result = await doctor_module._check_state_configmap(cfg, api_factory=api.connect)

    assert result.status == "PASS"
    assert "dry-run create/update OK" in result.detail
    assert [op for op, _ in api.calls] == ["read", "create", "replace"]
    assert api.calls[1][1]["dry_run"] == "All"
    assert api.calls[1][1]["body"]["data"] == {"state.json": "{}"}
    assert api.calls[2][1]["dry_run"] == "All"
    assert api.calls[2][1]["name"] == "sf2loki-checkpoints"


@pytest.mark.asyncio
async def test_check_state_configmap_existing_uses_dry_run_replace() -> None:
    from sf2loki.config import ConfigMapStateConfig

    existing = SimpleNamespace(
        metadata=SimpleNamespace(
            resource_version="12",
            labels={"app": "sf2loki"},
            annotations={"operator.example/keep": "yes"},
        ),
        data={"state.json": '{"a":"1"}'},
        binary_data=None,
        immutable=False,
    )
    api = _FakeCoreV1Api(existing=existing)
    cfg = ConfigMapStateConfig(namespace="sf2loki", name="sf2loki-checkpoints")
    result = await doctor_module._check_state_configmap(cfg, api_factory=api.connect)

    assert result.status == "PASS"
    assert "get/create/update dry-run OK" in result.detail
    assert [op for op, _ in api.calls] == ["read", "replace", "create"]
    replace_call = api.calls[1][1]
    assert replace_call["dry_run"] == "All"
    body = replace_call["body"]
    # Dry-run update must send a real data mutation so immutable ConfigMaps or webhooks reject it.
    assert body["data"]["state.json"] != existing.data["state.json"]
    assert json.loads(body["data"]["state.json"])["a"] == "1"
    assert body["metadata"]["resourceVersion"] == "12"
    assert body["metadata"]["labels"] == {"app": "sf2loki"}
    assert body["metadata"]["annotations"]["operator.example/keep"] == "yes"
    assert body["metadata"]["annotations"]["sf2loki.io/write-id"] == "sf2loki-doctor-dry-run"
    # Existing object must not be mutated in place.
    assert existing.data == {"state.json": '{"a":"1"}'}
    assert api.calls[2][1]["dry_run"] == "All"


@pytest.mark.asyncio
async def test_check_state_configmap_rejects_immutable_configmap() -> None:
    from sf2loki.config import ConfigMapStateConfig

    immutable = SimpleNamespace(data={"state.json": '{"a":"1"}'}, binary_data=None, immutable=True)
    api = _FakeCoreV1Api(existing=immutable)
    cfg = ConfigMapStateConfig(namespace="sf2loki", name="sf2loki-checkpoints")
    result = await doctor_module._check_state_configmap(cfg, api_factory=api.connect)

    assert result.status == "FAIL"
    assert "immutable" in result.detail
    assert [op for op, _ in api.calls] == ["read"]


@pytest.mark.asyncio
async def test_check_state_configmap_rejects_foreign_or_forbidden() -> None:
    from sf2loki.config import ConfigMapStateConfig

    cfg = ConfigMapStateConfig(namespace="sf2loki", name="sf2loki-checkpoints")

    foreign = SimpleNamespace(data={"config.yaml": "sink: {}"}, binary_data=None)
    api_foreign = _FakeCoreV1Api(existing=foreign)
    res_foreign = await doctor_module._check_state_configmap(cfg, api_factory=api_foreign.connect)
    assert res_foreign.status == "FAIL"
    assert "unexpected data keys" in res_foreign.detail
    assert [op for op, _ in api_foreign.calls] == ["read"]

    api_403 = _FakeCoreV1Api(read_error=_FakeK8sError(403))
    res_403 = await doctor_module._check_state_configmap(cfg, api_factory=api_403.connect)
    assert res_403.status == "FAIL"
    assert "cannot read ConfigMap" in res_403.detail

    api_create_fail = _FakeCoreV1Api(create_error=_FakeK8sError(403))
    res_create = await doctor_module._check_state_configmap(
        cfg, api_factory=api_create_fail.connect
    )
    assert res_create.status == "FAIL"
    assert "dry-run create failed" in res_create.detail

    valid = SimpleNamespace(data={"state.json": "{}"}, binary_data=None)
    api_replace_fail = _FakeCoreV1Api(existing=valid, replace_error=_FakeK8sError(403))
    res_replace = await doctor_module._check_state_configmap(
        cfg, api_factory=api_replace_fail.connect
    )
    assert res_replace.status == "FAIL"
    assert "dry-run update failed" in res_replace.detail


@pytest.mark.asyncio
async def test_check_state_dispatches_configmap_backend(
    base_config: Callable[..., Config], monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[str] = []

    async def fake_check(cfg: Any) -> doctor_module.CheckResult:
        seen.append(f"{cfg.namespace}/{cfg.name}")
        return doctor_module.CheckResult("state", "PASS", "ok")

    monkeypatch.setattr(doctor_module, "_check_state_configmap", fake_check)
    cfg = base_config(
        state={"store": "configmap", "configmap": {"namespace": "prod", "name": "cm-state"}}
    )
    result = await doctor_module._check_state(cfg)
    assert result.status == "PASS"
    assert seen == ["prod/cm-state"]


@pytest.mark.asyncio
async def test_check_state_object_commit_failure_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    from sf2loki.config import S3StateConfig, StateConfig

    state = StateConfig(store="s3", s3=S3StateConfig(bucket="b"))
    fake_store = _FakeCheckpointStore(commit_error=RuntimeError("access denied"))
    monkeypatch.setattr(doctor_module, "build_store", lambda cfg: fake_store)

    result = await doctor_module._check_state_object(state)

    assert result.status == "FAIL"
    assert "access denied" in result.detail
    assert fake_store.closed is True  # cleanup still runs on failure


@pytest.mark.asyncio
async def test_check_state_dispatches_to_object_for_s3(
    base_config: Callable[..., Config], monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_store = _FakeCheckpointStore()
    monkeypatch.setattr(doctor_module, "build_store", lambda cfg: fake_store)
    cfg = base_config(state={"store": "s3", "s3": {"bucket": "b"}})

    result = await doctor_module._check_state(cfg)

    assert result.name == "state"
    assert result.status == "PASS"


@pytest.mark.asyncio
@respx.mock
async def test_state_check_wired_for_s3_via_run_doctor(
    base_config: Callable[..., Config],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """End-to-end: run_doctor's state row actually probes the configured s3
    backend rather than the (unused) default local state directory."""
    from sf2loki import app as app_module

    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    fake_store = _FakeCheckpointStore()
    monkeypatch.setattr(doctor_module, "build_store", lambda cfg: fake_store)
    # App.build() (called by check #1) also constructs the real store to
    # validate wiring — patch its reference too so this test doesn't need the
    # sf2loki[s3] extra installed.
    monkeypatch.setattr(app_module, "build_store", lambda cfg, **kw: fake_store)
    cfg = base_config(state={"store": "s3", "s3": {"bucket": "b"}})

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("state"))

    assert rc == 0
    assert "PASS" in line
    assert "s3://b/" in line


# ---------------------------------------------------------------------------
# Transforms check (issue #67)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("labels", "expected"), [(["USER_ID"], "WARN"), ([], "PASS")], ids=["unsafe", "empty"]
)
@respx.mock
async def test_eventlogfile_label_preflight_reports_promotion_risk(
    base_config: Callable[..., Config],
    capsys: pytest.CaptureFixture[str],
    labels: list[str],
    expected: str,
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    _mock_soql_default()
    cfg = base_config()
    sources = cfg.sources.model_dump()
    sources["eventlogfile"] = {
        "enabled": True,
        "event_types": [{"name": "Login", "labels": labels}],
    }
    config_path = _write_yaml(base_config(sources=sources))

    assert await run_doctor(config_path, json_output=True) == 0
    checks = json.loads(capsys.readouterr().out)["checks"]
    (row,) = [row for row in checks if row["name"] == "labels"]
    assert row["status"] == expected
    if labels:
        assert "USER_ID" in row["detail"] and "100" in row["detail"]


@pytest.mark.asyncio
async def test_transforms_check_skips_when_no_hash_rules(
    base_config: Callable[..., Config],
) -> None:
    cfg = base_config()
    result = doctor_module._check_transforms(cfg)
    assert result.status == "SKIP"


@pytest.mark.asyncio
async def test_transforms_check_warns_on_unsalted_hash_rule(
    base_config: Callable[..., Config],
) -> None:
    cfg = base_config(
        sources={
            "pubsub": {
                "enabled": True,
                "topics": ["/event/LoginEventStream"],
                "transforms": [{"action": "hash", "fields": ["SOURCE_IP"]}],
            },
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
        }
    )
    result = doctor_module._check_transforms(cfg)
    assert result.status == "WARN"
    assert "SOURCE_IP" in result.detail


@pytest.mark.asyncio
async def test_transforms_check_passes_when_hash_rule_salted(
    base_config: Callable[..., Config],
) -> None:
    cfg = base_config(
        sources={
            "pubsub": {
                "enabled": True,
                "topics": ["/event/LoginEventStream"],
                "transforms": [{"action": "hash", "fields": ["SOURCE_IP"]}],
            },
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
            "transform_salt": "s3cret",
        }
    )
    result = doctor_module._check_transforms(cfg)
    assert result.status == "PASS"


# ---------------------------------------------------------------------------
# Telemetry check (issue #59)
# ---------------------------------------------------------------------------

OTLP_URL = "http://otlp.example/v1/metrics"


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [200, 401, 403, 500, None])
@respx.mock
async def test_trace_probe_uses_safe_details_and_the_selected_route(
    base_config: Callable[..., Config], status: int | None
) -> None:
    explicit = "https://trace.invalid/private-route?marker=endpoint-value"
    cfg = base_config(
        service={
            "telemetry": {
                "enabled": True,
                "endpoint": OTLP_URL,
                "auth": "basic",
                "traces_enabled": True,
                "traces_endpoint": explicit if status in (401, 403) else "",
                "basic_auth_user": "test-user",
                "basic_auth_token": "test-token",
            }
        }
    )
    endpoint = explicit if status in (401, 403) else "http://otlp.example/v1/traces"
    probe = respx.post(endpoint)
    if status is None:
        probe.mock(side_effect=httpx.ConnectError("private-exception-marker"))
    else:
        probe.mock(return_value=httpx.Response(status, text="private-response-marker"))
    result = await doctor_module._check_traces(cfg)
    assert result.status == ("PASS" if status == 200 else "FAIL")
    (call,) = probe.calls
    assert call.request.content == b""
    assert call.request.headers["Content-Type"] == "application/x-protobuf"
    assert call.request.headers["Authorization"] == "Basic dGVzdC11c2VyOnRlc3QtdG9rZW4="
    if status in (401, 403):
        assert str(status) in result.detail and "permission" in result.detail
    assert not any(
        forbidden in result.detail
        for forbidden in (endpoint, "private-", "test-token", "test-user")
    )


@pytest.mark.asyncio
async def test_telemetry_disabled_is_skipped(base_config: Callable[..., Config]) -> None:
    cfg = base_config()
    result = await doctor_module._check_telemetry(cfg)
    assert result.status == "SKIP"


@pytest.mark.asyncio
async def test_telemetry_enabled_without_endpoint_fails(
    base_config: Callable[..., Config],
) -> None:
    cfg = base_config(service={"telemetry": {"enabled": True, "endpoint": ""}})
    result = await doctor_module._check_telemetry(cfg)
    assert result.status == "FAIL"


@pytest.mark.asyncio
@respx.mock
async def test_telemetry_pass_when_endpoint_reachable(
    base_config: Callable[..., Config],
) -> None:
    respx.post(OTLP_URL).mock(return_value=httpx.Response(200))
    cfg = base_config(
        service={"telemetry": {"enabled": True, "endpoint": OTLP_URL, "auth": "none"}}
    )
    result = await doctor_module._check_telemetry(cfg)
    assert result.status == "PASS"


@pytest.mark.asyncio
@respx.mock
async def test_telemetry_401_fails_with_hint(base_config: Callable[..., Config]) -> None:
    respx.post(OTLP_URL).mock(return_value=httpx.Response(401, text="denied"))
    cfg = base_config(
        service={"telemetry": {"enabled": True, "endpoint": OTLP_URL, "auth": "none"}}
    )
    result = await doctor_module._check_telemetry(cfg)
    assert result.status == "FAIL"
    assert "tenant" in result.detail or "instance id" in result.detail


@pytest.mark.asyncio
@respx.mock
async def test_telemetry_non_success_fails(base_config: Callable[..., Config]) -> None:
    respx.post(OTLP_URL).mock(return_value=httpx.Response(500, text="oops"))
    cfg = base_config(
        service={"telemetry": {"enabled": True, "endpoint": OTLP_URL, "auth": "none"}}
    )
    result = await doctor_module._check_telemetry(cfg)
    assert result.status == "FAIL"


@pytest.mark.asyncio
@respx.mock
async def test_telemetry_unreachable_fails(base_config: Callable[..., Config]) -> None:
    respx.post(OTLP_URL).mock(side_effect=httpx.ConnectError("boom"))
    cfg = base_config(
        service={"telemetry": {"enabled": True, "endpoint": OTLP_URL, "auth": "none"}}
    )
    result = await doctor_module._check_telemetry(cfg)
    assert result.status == "FAIL"
    assert "unreachable" in result.detail


@pytest.mark.parametrize(
    ("http_status", "expected_detail"),
    [
        (None, "unreachable"),
        (401, "HTTP 401"),
        (500, "HTTP 500"),
        (200, "reachable and authorized"),
    ],
)
@respx.mock
async def test_doctor_redacts_telemetry_url_userinfo(
    base_config: Callable[..., Config],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    http_status: int | None,
    expected_detail: str,
) -> None:
    from sf2loki.obs import metrics as metrics_module

    # The doctor config check constructs an App. Keep its background OTel reader offline;
    # the HTTPX requests made by the actual doctor checks are all handled by respx.
    monkeypatch.setattr(
        metrics_module,
        "PeriodicExportingMetricReader",
        lambda *_args, **_kwargs: metrics_module.InMemoryMetricReader(),
    )
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    endpoint = str(
        httpx.URL(OTLP_URL).copy_with(username="sample-otlp-user", password="sample-otlp-pass")
    )

    def respond(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == OTLP_URL
        auth = base64.b64encode(b"sample-otlp-user:sample-otlp-pass").decode("ascii")
        assert request.headers["Authorization"] == f"Basic {auth}"
        message = f"diagnostic at {endpoint}"
        if http_status is None:
            raise httpx.ConnectError(message, request=request)
        return httpx.Response(http_status, text=message)

    respx.post(endpoint).mock(side_effect=respond)
    cfg = base_config(
        service={"telemetry": {"enabled": True, "endpoint": endpoint, "auth": "none"}}
    )
    path = tmp_path / "config.yaml"
    path.write_text(cfg.model_dump_json())

    rc = await run_doctor(path)
    captured = capsys.readouterr()

    assert rc == (0 if http_status == 200 else 1)
    row = next(line for line in captured.out.splitlines() if line.startswith("telemetry "))
    assert row.split()[1] == ("PASS" if http_status == 200 else "FAIL")
    assert OTLP_URL in row and expected_detail in row
    assert "sample-otlp-user" not in captured.out + captured.err
    assert "sample-otlp-pass" not in captured.out + captured.err


# ---------------------------------------------------------------------------
# Inline URL credential warnings
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("inline", [True, False], ids=["inline", "split"])
@respx.mock
async def test_doctor_url_userinfo_warnings(
    base_config: Callable[..., Config],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    inline: bool,
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    userinfo = "sample-url-user:sample-url-pass@" if inline else ""
    loki_url = f"http://{userinfo}loki.example/loki/api/v1/push"
    respx.post(loki_url).mock(return_value=httpx.Response(204))
    cfg = base_config(
        sink={"loki": {"url": loki_url, "tenant_id": "sample-tenant", "auth_token": "stub"}},
        service={
            "telemetry": {
                "enabled": False,
                "endpoint": f"https://{userinfo}otlp.example/v1/metrics",
                "basic_auth_user": "sample-otlp-account",
                "basic_auth_token": "stub",
            }
        },
    )
    path = tmp_path / "config.yaml"
    path.write_text(cfg.model_dump_json())

    rc = await run_doctor(path, json_output=True)
    payload = json.loads(capsys.readouterr().out)

    assert rc == payload["exit_code"] == 0
    warnings = [row for row in payload["checks"] if row["status"] == "WARN"]
    fields = [row["detail"].split()[0] for row in warnings]
    assert fields == (["sink.loki.url", "service.telemetry.endpoint"] if inline else [])
    for value in ("loki.example", "otlp.example", "sample-url-user", "sample-url-pass"):
        assert value not in repr(warnings)
    assert all("auth_token(_file)" in row["detail"] for row in warnings)


# ---------------------------------------------------------------------------
# Coordinator check (issue #59)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_coordinator_noop_is_skipped(base_config: Callable[..., Config]) -> None:
    cfg = base_config()  # coordinate.type defaults to "noop"
    result = await doctor_module._check_coordinator(cfg)
    assert result.status == "SKIP"


def test_coordinator_file_lease_dir_writable_passes_and_cleans_up(tmp_path: Path) -> None:
    lease_dir = tmp_path / "lease"
    cfg = FileLeaseConfig(path=lease_dir / "leader.lease")

    result = doctor_module._check_coordinator_file_lease(cfg)

    assert result.status == "PASS"
    assert f"{cfg.path} does not exist yet" in result.detail
    assert not list(lease_dir.iterdir())


def test_coordinator_file_lease_dir_permission_denied_fails(tmp_path: Path) -> None:
    lease_dir = tmp_path / "locked"
    lease_dir.mkdir()
    lease_dir.chmod(0o000)
    cfg = FileLeaseConfig(path=lease_dir / "leader.lease")

    try:
        result = doctor_module._check_coordinator_file_lease(cfg)
    finally:
        lease_dir.chmod(0o700)  # restore so tmp_path cleanup can remove it

    assert result.status == "FAIL"
    assert "shared, writable storage" in result.detail


def test_coordinator_lease_file_unreadable_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = FileLeaseConfig(path=tmp_path / "leader.lease")
    cfg.path.touch()
    cfg.path.chmod(0o000)
    _deny_file_open(monkeypatch, cfg.path)

    try:
        result = doctor_module._check_coordinator_file_lease(cfg)
    finally:
        cfg.path.chmod(0o600)

    assert result.status == "FAIL"
    assert str(cfg.path) in result.detail
    assert "no replica can become leader" in result.detail


def test_coordinator_readable_lease_is_not_changed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Using the former probe name also catches accidental writes and unlinks.
    cfg = FileLeaseConfig(path=tmp_path / ".sf2loki-doctor-coordinator-probe")
    data = b'{"holder": "replica", "expires_at": "2030-01-01T00:00:00Z", "epoch": 1}'
    cfg.path.write_bytes(data)
    cfg.path.chmod(0o444)
    _deny_file_open(monkeypatch, cfg.path, write_only=True)
    before = cfg.path.stat()

    result = doctor_module._check_coordinator_file_lease(cfg)

    assert result.status == "PASS"
    assert f"{cfg.path} is readable" in result.detail
    assert cfg.path.read_bytes() == data
    assert cfg.path.stat().st_mtime_ns == before.st_mtime_ns
    assert list(tmp_path.iterdir()) == [cfg.path]


@pytest.mark.asyncio
async def test_coordinator_dispatches_to_file_lease(
    base_config: Callable[..., Config], tmp_path: Path
) -> None:
    lease_path = tmp_path / "lease" / "leader.lease"
    cfg = base_config(coordinate={"type": "file_lease", "file_lease": {"path": str(lease_path)}})

    result = await doctor_module._check_coordinator(cfg)

    assert result.status == "PASS"


class _FakeK8sApiException(Exception):
    """Duck-typed like kubernetes_asyncio's ApiException: exposes .status."""

    def __init__(self, status: int) -> None:
        self.status = status
        super().__init__(f"HTTP {status}")


class _FakeK8sApi:
    """Fake CoordinationV1Api: records dry_run/body on create/replace calls."""

    def __init__(
        self,
        *,
        existing_lease: Any = "SENTINEL_LEASE",
        read_error: Exception | None = None,
        create_error: Exception | None = None,
        replace_error: Exception | None = None,
    ) -> None:
        self.existing_lease = existing_lease
        self.read_error = read_error
        self.create_error = create_error
        self.replace_error = replace_error
        self.create_calls: list[dict[str, Any]] = []
        self.replace_calls: list[dict[str, Any]] = []

    async def read_namespaced_lease(self, *, name: str, namespace: str) -> Any:
        if self.read_error is not None:
            raise self.read_error
        return self.existing_lease

    async def create_namespaced_lease(self, *, namespace: str, body: Any, dry_run: str) -> Any:
        self.create_calls.append({"namespace": namespace, "body": body, "dry_run": dry_run})
        if self.create_error is not None:
            raise self.create_error
        # Kubernetes checks RBAC before storage, then DryRunnableStorage.Create returns 409.
        if self.read_error is None:
            raise _FakeK8sApiException(409)
        return body

    async def replace_namespaced_lease(
        self, *, name: str, namespace: str, body: Any, dry_run: str
    ) -> Any:
        self.replace_calls.append(
            {"name": name, "namespace": namespace, "body": body, "dry_run": dry_run}
        )
        if self.replace_error is not None:
            raise self.replace_error
        # Lease AllowCreateOnUpdate() is true, so an authorised replace succeeds even when absent.
        return body


def _fake_k8s_api_factory(api: _FakeK8sApi) -> Callable[[], Any]:
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def _cm() -> Any:
        yield api

    return lambda: _cm()


@pytest.mark.asyncio
async def test_coordinator_k8s_lease_missing_extra_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    from sf2loki.config import K8sLeaseConfig

    monkeypatch.setattr(doctor_module.importlib.util, "find_spec", lambda name: None)
    cfg = K8sLeaseConfig()

    result = await doctor_module._check_coordinator_k8s_lease(cfg)

    assert result.status == "FAIL"
    assert "uv sync --extra k8s" in result.detail


@pytest.mark.asyncio
async def test_coordinator_k8s_lease_exists_dry_run_update_passes() -> None:
    from sf2loki.config import K8sLeaseConfig

    api = _FakeK8sApi()
    cfg = K8sLeaseConfig(namespace="ns", name="sf2loki-leader")

    result = await doctor_module._check_coordinator_k8s_lease(
        cfg, api_factory=_fake_k8s_api_factory(api)
    )

    assert result.status == "PASS"
    assert api.replace_calls
    assert api.replace_calls[0]["dry_run"] == "All"
    assert api.replace_calls[0]["body"] == "SENTINEL_LEASE"  # replays the exact lease read back
    assert api.create_calls
    assert api.create_calls[0]["dry_run"] == "All"


@pytest.mark.asyncio
async def test_coordinator_k8s_lease_missing_dry_run_create_passes() -> None:
    from sf2loki.config import K8sLeaseConfig

    api = _FakeK8sApi(read_error=_FakeK8sApiException(404))
    cfg = K8sLeaseConfig(namespace="ns", name="sf2loki-leader")

    result = await doctor_module._check_coordinator_k8s_lease(
        cfg, api_factory=_fake_k8s_api_factory(api)
    )

    assert result.status == "PASS"
    assert api.create_calls
    assert api.create_calls[0]["dry_run"] == "All"
    assert api.create_calls[0]["body"]["metadata"]["name"] == "sf2loki-leader"
    assert api.replace_calls
    assert api.replace_calls[0]["dry_run"] == "All"
    assert api.replace_calls[0]["name"] == "sf2loki-leader"
    assert "does not exist yet" in result.detail


@pytest.mark.asyncio
async def test_coordinator_k8s_lease_read_403_fails() -> None:
    from sf2loki.config import K8sLeaseConfig

    api = _FakeK8sApi(read_error=_FakeK8sApiException(403))
    cfg = K8sLeaseConfig(namespace="ns", name="sf2loki-leader")

    result = await doctor_module._check_coordinator_k8s_lease(
        cfg, api_factory=_fake_k8s_api_factory(api)
    )

    assert result.status == "FAIL"
    assert "get/create/update" in result.detail


@pytest.mark.asyncio
async def test_coordinator_k8s_lease_dry_run_create_failure_fails() -> None:
    from sf2loki.config import K8sLeaseConfig

    api = _FakeK8sApi(read_error=_FakeK8sApiException(404), create_error=_FakeK8sApiException(403))
    cfg = K8sLeaseConfig(namespace="ns", name="sf2loki-leader")

    result = await doctor_module._check_coordinator_k8s_lease(
        cfg, api_factory=_fake_k8s_api_factory(api)
    )

    assert result.status == "FAIL"


@pytest.mark.asyncio
async def test_coordinator_k8s_lease_dry_run_update_failure_fails() -> None:
    from sf2loki.config import K8sLeaseConfig

    api = _FakeK8sApi(replace_error=_FakeK8sApiException(403))
    cfg = K8sLeaseConfig(namespace="ns", name="sf2loki-leader")

    result = await doctor_module._check_coordinator_k8s_lease(
        cfg, api_factory=_fake_k8s_api_factory(api)
    )

    assert result.status == "FAIL"


@pytest.mark.asyncio
async def test_coordinator_k8s_lease_dispatches_from_check_coordinator(
    base_config: Callable[..., Config],
) -> None:
    api = _FakeK8sApi()
    cfg = base_config(coordinate={"type": "k8s_lease", "k8s_lease": {"namespace": "ns"}})

    result = await doctor_module._check_coordinator_k8s_lease(
        cfg.coordinate.k8s_lease, api_factory=_fake_k8s_api_factory(api)
    )

    assert result.status == "PASS"


@pytest.mark.parametrize("missing", [False, True], ids=["existing", "missing"])
async def test_doctor_names_k8s_shared_file_topology_and_requires_a_lease(
    base_config: Callable[..., Config], monkeypatch: pytest.MonkeyPatch, missing: bool
) -> None:
    cfg = base_config(state={"store": "file"}, coordinate={"type": "k8s_lease"})
    api = _FakeK8sApi(read_error=_FakeK8sApiException(404) if missing else None)
    monkeypatch.setattr(doctor_module.importlib.util, "find_spec", lambda name: object())
    monkeypatch.setattr(
        doctor_module, "open_k8s_api", lambda api_name, kubeconfig: _fake_k8s_api_factory(api)()
    )

    result = await doctor_module._check_coordinator(cfg)

    assert result.status == ("FAIL" if missing else "WARN")
    assert "k8s_lease" in result.detail and "state.store=file" in result.detail
    assert not api.create_calls
    if not missing:
        assert api.replace_calls[0]["dry_run"] == "All"


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["configmap", "lease"])
async def test_k8s_doctor_probes_fail_when_missing_object_lacks_update(kind: str) -> None:
    from sf2loki.config import ConfigMapStateConfig, K8sLeaseConfig

    if kind == "configmap":
        api = _FakeCoreV1Api(replace_error=_FakeK8sError(403))
        result = await doctor_module._check_state_configmap(
            ConfigMapStateConfig(namespace="sf2loki", name="sf2loki-checkpoints"),
            api_factory=api.connect,
        )
    else:
        api = _FakeK8sApi(
            read_error=_FakeK8sApiException(404), replace_error=_FakeK8sApiException(403)
        )
        result = await doctor_module._check_coordinator_k8s_lease(
            K8sLeaseConfig(namespace="ns", name="sf2loki-leader"),
            api_factory=_fake_k8s_api_factory(api),
        )

    assert result.status == "FAIL"
    assert "update" in result.detail.lower()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["configmap", "lease"])
async def test_k8s_doctor_probes_warn_when_existing_object_lacks_create(kind: str) -> None:
    from sf2loki.config import ConfigMapStateConfig, K8sLeaseConfig

    if kind == "configmap":
        existing = SimpleNamespace(data={"state.json": "{}"}, binary_data=None, immutable=False)
        api = _FakeCoreV1Api(existing=existing, create_error=_FakeK8sError(403))
        result = await doctor_module._check_state_configmap(
            ConfigMapStateConfig(namespace="sf2loki", name="sf2loki-checkpoints"),
            api_factory=api.connect,
        )
    else:
        api = _FakeK8sApi(create_error=_FakeK8sApiException(403))
        result = await doctor_module._check_coordinator_k8s_lease(
            K8sLeaseConfig(namespace="ns", name="sf2loki-leader"),
            api_factory=_fake_k8s_api_factory(api),
        )

    assert result.status == "WARN"
    assert "create" in result.detail.lower()


# ---------------------------------------------------------------------------
# Limits check
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_limits_warns_when_remaining_low(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_loki_ok()
    respx.get(LIMITS_URL).mock(
        return_value=httpx.Response(
            200, json={"DailyApiRequests": {"Max": 15000, "Remaining": 100}}
        )
    )
    cfg = base_config()

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("limits"))

    assert rc == 0  # WARN, not FAIL
    assert "WARN" in line


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer",
    [
        pytest.param(httpx.ConnectError("no route"), id="cannot-connect"),
        pytest.param(httpx.ConnectTimeout(""), id="timeout-without-message"),
        pytest.param(httpx.Response(200, text="<html>maintenance</html>"), id="not-json"),
        pytest.param(httpx.Response(200, json=["unexpected"]), id="json-of-another-shape"),
        pytest.param(httpx.Response(401), id="token-refresh-refused"),
    ],
)
@respx.mock
async def test_limits_failure_keeps_the_rest_of_the_report(
    base_config: Callable[..., Config],
    capsys: pytest.CaptureFixture[str],
    answer: httpx.Response | Exception,
) -> None:
    token = httpx.Response(200, json={"access_token": "tok", "instance_url": INSTANCE_URL})
    respx.post(TOKEN_URL).mock(side_effect=[token, httpx.Response(400, json={"error": "denied"})])
    _mock_describe_ok()
    _mock_loki_ok()
    respx.get(LIMITS_URL).mock(side_effect=[answer])

    rc = await run_doctor(_write_yaml(base_config()), json_output=True)

    assert rc == 1
    rows = {row["name"]: row for row in json.loads(capsys.readouterr().out)["checks"]}
    assert rows["limits"]["status"] == "FAIL"
    assert rows["limits"]["detail"].removeprefix("org limits fetch failed: ")
    assert rows["loki"]["status"] == "PASS"


@pytest.mark.asyncio
@respx.mock
async def test_limits_pass_when_remaining_healthy(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_loki_ok()
    _mock_limits_ok()
    cfg = base_config()

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("limits"))

    assert rc == 0
    assert "PASS" in line


@pytest.mark.asyncio
@respx.mock
async def test_limits_reports_pubsub_delivery_limits_when_pubsub_enabled(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_loki_ok()
    respx.get(LIMITS_URL).mock(
        return_value=httpx.Response(
            200,
            json={
                "DailyApiRequests": {"Max": 15000, "Remaining": 14000},
                "DailyDeliveredPlatformEvents": {"Max": 50000, "Remaining": 45000},
                "MonthlyPlatformEventsUsageEntitlement": {"Max": 1000000, "Remaining": 900000},
            },
        )
    )
    cfg = base_config(
        sources={
            "pubsub": {"enabled": True, "topics": ["/event/ApexCalloutEventStream"]},
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
        }
    )

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("limits"))

    assert rc == 0
    assert "PASS" in line
    assert "DailyApiRequests 14000/15000 remaining" in line
    assert "DailyDeliveredPlatformEvents 45000/50000 remaining" in line
    assert "MonthlyPlatformEventsUsageEntitlement 900000/1000000 remaining" in line


@pytest.mark.asyncio
@respx.mock
@pytest.mark.parametrize(
    ("limits_payload", "expected_limit"),
    [
        (
            {
                "DailyApiRequests": {"Max": 15000, "Remaining": 14000},
                "DailyDeliveredPlatformEvents": {"Max": 50000, "Remaining": 5000},
            },
            "DailyDeliveredPlatformEvents 5000/50000 remaining (< 20% remaining)",
        ),
        (
            {
                "DailyApiRequests": {"Max": 15000, "Remaining": 14000},
                "DailyDeliveredPlatformEvents": {"Max": 50000, "Remaining": 0},
            },
            "DailyDeliveredPlatformEvents 0/50000 remaining (< 20% remaining)",
        ),
        (
            {
                "DailyApiRequests": {"Max": 15000, "Remaining": 14000},
                "DailyDeliveredPlatformEvents": {"Max": 50000, "Remaining": 45000},
                "MonthlyPlatformEventsUsageEntitlement": {"Max": 1000000, "Remaining": 100000},
            },
            "MonthlyPlatformEventsUsageEntitlement 100000/1000000 remaining (< 20% remaining)",
        ),
    ],
    ids=["daily-low", "daily-exhausted", "monthly-entitlement-low"],
)
async def test_limits_warns_when_pubsub_delivery_limit_low(
    base_config: Callable[..., Config],
    capsys: pytest.CaptureFixture[str],
    limits_payload: dict[str, dict[str, int]],
    expected_limit: str,
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_loki_ok()
    respx.get(LIMITS_URL).mock(return_value=httpx.Response(200, json=limits_payload))
    cfg = base_config(
        sources={
            "pubsub": {"enabled": True, "topics": ["/event/ApexCalloutEventStream"]},
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
        }
    )

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("limits"))

    assert rc == 0  # WARN, not FAIL
    assert "WARN" in line
    assert expected_limit in line


@pytest.mark.asyncio
@respx.mock
async def test_limits_ignores_pubsub_delivery_limits_when_pubsub_disabled(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_loki_ok()
    respx.get(LIMITS_URL).mock(
        return_value=httpx.Response(
            200,
            json={
                "DailyApiRequests": {"Max": 15000, "Remaining": 14000},
                "DailyDeliveredPlatformEvents": {"Max": 50000, "Remaining": 0},
                "MonthlyPlatformEventsUsageEntitlement": {"Max": 1000000, "Remaining": 0},
            },
        )
    )
    cfg = base_config()  # pubsub disabled by default

    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if ln.startswith("limits"))

    assert rc == 0
    assert "PASS" in line
    assert "DailyDeliveredPlatformEvents" not in line
    assert "MonthlyPlatformEventsUsageEntitlement" not in line


# ---------------------------------------------------------------------------
# --json output
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_json_output_shape(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    cfg = base_config()

    rc = await run_doctor(_write_yaml(cfg), json_output=True)
    out = capsys.readouterr().out
    payload = json.loads(out)

    assert rc == 0
    assert payload["exit_code"] == 0
    names = [c["name"] for c in payload["checks"]]
    assert "config" in names
    assert "auth" in names
    assert all({"name", "status", "detail"} <= set(c) for c in payload["checks"])


@pytest.mark.parametrize("all_orgs", [False, True])
def test_json_output_on_config_failure(
    capsys: pytest.CaptureFixture[str], *, all_orgs: bool
) -> None:
    args = ["--config", "/does/not/exist.yaml", "doctor", "--json"]
    if all_orgs:
        args.append("--all-orgs")
    rc = main(args)
    out = capsys.readouterr().out
    payload = json.loads(out)

    # config-load failure → shared config-error code (2), and the JSON payload's
    # embedded exit_code matches the process exit (#71 item 4).
    assert rc == 2
    assert payload["exit_code"] == 2
    config_check = next(c for c in payload["checks"] if c["name"] == "config")
    assert config_check["status"] == "FAIL"


@pytest.mark.parametrize("auth_fails", [False, True])
@respx.mock
def test_all_orgs_runs_per_org_checks_and_one_deployment_probe(
    base_config: Callable[..., Config],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    *,
    auth_fails: bool,
) -> None:
    def reject_periodic_exporter(*args: Any, **kwargs: Any) -> None:
        pytest.fail("doctor must not start a background exporter for its wiring check")

    monkeypatch.setattr(OTLPMetricExporter, "__init__", reject_periodic_exporter)
    data = json.loads(base_config().model_dump_json())
    salesforce = data.pop("salesforce")
    sources = data.pop("sources")
    endpoint = "https://telemetry.example/v1/metrics"
    data["service"] = {
        "telemetry": {
            "enabled": True,
            "endpoint": endpoint,
            "auth": "none",
            "traces_enabled": True,
        }
    }
    otlp = respx.post(endpoint).mock(return_value=httpx.Response(200))
    traces = respx.post("https://telemetry.example/v1/traces").mock(
        return_value=httpx.Response(200)
    )
    loki = _mock_loki_ok()
    data["orgs"] = []
    for name in ("a", "b", "c"):
        login = f"https://login-{name}.example"
        instance = f"https://instance-{name}.my.salesforce.com"
        sf = {
            **salesforce,
            "login_url": login,
            "client_id": f"client-{name}",
            "client_secret": f"secret-{name}",
            "org_id": f"example-{name}",
        }
        org_sources = sources
        if name == "a":
            org_sources = {
                **sources,
                "pubsub": {
                    "enabled": False,
                    "transforms": [{"fields": ["UserId"], "action": "hash"}],
                },
            }
        if name == "b":
            org_sources = {
                **sources,
                "pubsub": {"enabled": True, "topics": ["/event/Example__e"]},
                "eventlogfile": {"enabled": True, "event_types": [{"name": "Login"}]},
                "apexlog": {"enabled": True},
            }
        data["orgs"].append({"name": name, "salesforce": sf, "sources": org_sources})
        failed = auth_fails and name == "a"
        form = {
            "grant_type": ["client_credentials"],
            "client_id": [f"client-{name}"],
            "client_secret": [f"secret-{name}"],
        }
        respx.post(
            f"{login}/services/oauth2/token",
            data=form,
        ).mock(
            return_value=httpx.Response(400, json={"error": "invalid_client"})
            if failed
            else httpx.Response(
                200, json={"access_token": f"token-{name}", "instance_url": instance}
            )
        )
        if not failed:
            api = f"{instance}/services/data/v{API_VERSION}"
            headers = {"Authorization": f"Bearer token-{name}"}
            respx.get(f"{api}/sobjects/EventLogFile/describe", headers=headers).mock(
                return_value=httpx.Response(200, json={"name": "EventLogFile"})
            )
            respx.get(f"{api}/limits", headers=headers).mock(
                return_value=httpx.Response(200, json=_SAMPLE_LIMITS)
            )
            if name == "b":
                respx.get(f"{api}/query", headers=headers).mock(side_effect=_soql_responder)
                respx.get(f"{api}/tooling/query", headers=headers).mock(
                    return_value=httpx.Response(
                        200, json={"records": [{"Id": "tf-b"}], "done": True}
                    )
                )

    path = tmp_path / "config.yaml"
    path.write_text(json.dumps(data))
    rc = main(["--config", str(path), "doctor", "--all-orgs", "--json"])
    payload = json.loads(capsys.readouterr().out)

    assert rc == payload["exit_code"] == int(auth_fails), payload["checks"]
    expected = [("config", "PASS", "")]
    for name in ("a", "b", "c"):
        failed = auth_fails and name == "a"
        active = name == "b"
        statuses = {
            "auth": "FAIL" if failed else "PASS",
            "permissions": "SKIP" if failed else "PASS",
            "pubsub:/event/Example__e" if active else "pubsub": "PASS" if active else "SKIP",
            "entitlement": "PASS" if active else "SKIP",
            "traceflags": "PASS" if active else "SKIP",
            "transforms": "WARN" if name == "a" else "SKIP",
            "labels": "PASS" if active else "SKIP",
            "limits": "SKIP" if failed else "PASS",
        }
        expected.extend((f"org={name}:{check}", status, name) for check, status in statuses.items())
    expected.extend(
        (check, status, "")
        for check, status in [
            ("loki", "PASS"),
            ("telemetry", "PASS"),
            ("traces", "PASS"),
            ("state", "PASS"),
            ("coordinator", "SKIP"),
        ]
    )
    assert [(row["name"], row["status"], row["org"]) for row in payload["checks"]] == expected
    (call,) = loki.calls
    labels, metadata = _decode_loki_probe(call.request)
    assert labels == '{job="sf2loki",service_name="sf2loki",source="sf2loki-doctor"}'
    assert metadata == {"sf2loki_doctor": "1"}
    assert otlp.call_count == traces.call_count == 1


@respx.mock
def test_all_orgs_on_single_org_config_matches_default_output(
    base_config: Callable[..., Config], tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    loki = _mock_loki_ok()
    path = tmp_path / "config.yaml"
    path.write_text(base_config().model_dump_json())
    args = ["--config", str(path), "doctor", "--json"]

    assert main(args) == 0
    default = json.loads(capsys.readouterr().out)
    assert main([*args, "--all-orgs"]) == 0
    all_orgs = json.loads(capsys.readouterr().out)

    default_rows = [(r["name"], r["status"], r["org"]) for r in default["checks"]]
    assert all(not org and not name.startswith("org=") for name, _, org in default_rows)
    assert [(r["name"], r["status"], r["org"]) for r in all_orgs["checks"]] == default_rows
    first, second = loki.calls
    assert _decode_loki_probe(first.request) == _decode_loki_probe(second.request)


@pytest.mark.parametrize("selected", [None, "b", "unknown"])
@respx.mock
def test_doctor_keeps_single_selection_for_named_orgs(
    base_config: Callable[..., Config],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    selected: str | None,
) -> None:
    data = json.loads(base_config().model_dump_json())
    salesforce = data.pop("salesforce")
    sources = data.pop("sources")
    data["orgs"] = [
        {
            "name": name,
            "salesforce": {**salesforce, "login_url": f"https://{name}.example"},
            "sources": sources,
        }
        for name in ("a", "b")
    ]
    path = tmp_path / "config.yaml"
    path.write_text(json.dumps(data))
    args = ["--config", str(path), "doctor", "--json"]
    if selected is not None:
        args.extend(["--org", selected])
    chosen = selected or "a"
    if selected != "unknown":
        respx.post(f"https://{chosen}.example/services/oauth2/token").mock(
            return_value=httpx.Response(
                200, json={"access_token": "tok", "instance_url": INSTANCE_URL}
            )
        )
        _mock_describe_ok()
        _mock_limits_ok()
        _mock_loki_ok()

    rc = main(args)
    payload = json.loads(capsys.readouterr().out)

    rows = {row["name"]: row for row in payload["checks"]}
    assert all(row["org"] == "" for row in rows.values())
    if selected == "unknown":
        assert rc == payload["exit_code"] == 2
        assert rows["org"]["status"] == "FAIL"
        assert rows["auth"]["status"] == rows["loki"]["status"] == "SKIP"
    else:
        assert rc == payload["exit_code"] == 0
        assert rows["org"]["status"] == "WARN"
        assert f"operates on org '{chosen}' only" in rows["org"]["detail"]
        assert rows["auth"]["status"] == "PASS"


# ---------------------------------------------------------------------------
# TraceFlags check (apexlog)
# ---------------------------------------------------------------------------

TOOLING_QUERY_URL = f"{INSTANCE_URL}/services/data/v{API_VERSION}/tooling/query"


@pytest.mark.asyncio
@respx.mock
async def test_traceflags_skipped_when_apexlog_disabled(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    rc = await run_doctor(_write_yaml(base_config()))
    out = capsys.readouterr().out
    assert "traceflags" in out
    assert "apexlog source disabled" in out
    assert rc == 0


@pytest.mark.asyncio
@respx.mock
async def test_traceflags_warns_when_none_active(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    respx.get(TOOLING_QUERY_URL).mock(
        return_value=httpx.Response(200, json={"records": [], "done": True})
    )
    cfg = base_config(
        sources={
            "pubsub": {"enabled": False},
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
            "apexlog": {"enabled": True},
        }
    )
    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    assert "traceflags" in out
    assert "WARN" in out
    assert "TraceFlag" in out
    assert rc == 0  # WARN never fails the run


@pytest.mark.asyncio
@respx.mock
async def test_traceflags_pass_when_active(
    base_config: Callable[..., Config], capsys: pytest.CaptureFixture[str]
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    respx.get(TOOLING_QUERY_URL).mock(
        return_value=httpx.Response(200, json={"records": [{"Id": "7tf1"}], "done": True})
    )
    cfg = base_config(
        sources={
            "pubsub": {"enabled": False},
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
            "apexlog": {"enabled": True},
        }
    )
    rc = await run_doctor(_write_yaml(cfg))
    out = capsys.readouterr().out
    assert "traceflags" in out
    assert "1 active" in out
    assert rc == 0


# ---------------------------------------------------------------------------
# Managed Pub/Sub subscriptions (#309)
# ---------------------------------------------------------------------------

_MANAGED_TOPIC = "/event/ApexCalloutEventStream"


def _managed_config(base_config: Callable[..., Config]) -> Config:
    return base_config(
        sources={
            "pubsub": {
                "enabled": True,
                "topics": [_MANAGED_TOPIC],
                "managed_subscriptions": [
                    {"topic": _MANAGED_TOPIC, "developer_name": "sf2loki_callouts"}
                ],
            },
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
        }
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("response", "status", "detail"),
    [
        (
            httpx.Response(
                200,
                json={
                    "records": [
                        {"Metadata": {"topicName": _MANAGED_TOPIC, "state": "RUN"}},
                    ],
                    "done": True,
                },
            ),
            "PASS",
            "is running",
        ),
        (httpx.Response(200, json={"records": [], "done": True}), "FAIL", "not found"),
        (
            httpx.Response(
                200,
                json={
                    "records": [{"Metadata": {"topicName": _MANAGED_TOPIC, "state": "STOP"}}],
                    "done": True,
                },
            ),
            "FAIL",
            "state STOP",
        ),
        (
            httpx.Response(
                200,
                json={
                    "records": [{"Metadata": {"topicName": "/event/Other__e", "state": "RUN"}}],
                    "done": True,
                },
            ),
            "FAIL",
            "/event/Other__e",
        ),
        (
            httpx.Response(400, json=[{"errorCode": "INVALID_TYPE", "message": "no access"}]),
            "WARN",
            "View Setup and Configuration",
        ),
    ],
    ids=["running", "missing", "stopped", "wrong-topic", "unreadable"],
)
@respx.mock
async def test_pubsub_managed_subscription_is_checked(
    base_config: Callable[..., Config],
    capsys: pytest.CaptureFixture[str],
    response: httpx.Response,
    status: str,
    detail: str,
) -> None:
    _mock_token_ok()
    _mock_describe_ok()
    _mock_limits_ok()
    _mock_loki_ok()
    tooling = respx.get(TOOLING_QUERY_URL).mock(return_value=response)

    rc = await run_doctor(_write_yaml(_managed_config(base_config)), json_output=True)
    payload = json.loads(capsys.readouterr().out)
    (row,) = [r for r in payload["checks"] if r["name"] == f"pubsub-managed:{_MANAGED_TOPIC}"]

    assert row["status"] == status
    assert detail in row["detail"]
    assert rc == (1 if status == "FAIL" else 0)
    soql = tooling.calls.last.request.url.params["q"]
    assert soql.endswith(
        "FROM ManagedEventSubscription WHERE DeveloperName = 'sf2loki_callouts' LIMIT 1"
    )
