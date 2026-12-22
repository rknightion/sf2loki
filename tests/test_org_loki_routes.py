"""Per-org Loki configuration at the CLI boundary, with inert destinations."""

from __future__ import annotations

import asyncio
import base64
import json
from collections.abc import AsyncIterator, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
import yaml
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from sf2loki import app as app_module
from sf2loki.cli import main
from sf2loki.config import OrgConfig, load
from sf2loki.deadletter import ReplayScope, iter_dead_letters
from sf2loki.model import CheckpointToken, LogEntry
from sf2loki.state.base import CheckpointStore
from sf2loki.state.file_store import FileCheckpointStore


@pytest.mark.parametrize(
    ("url", "own_credentials", "expected"),
    [
        (None, False, 0),
        ("https://LOKI.invalid:443/other-push", False, 0),
        ("https://separate.invalid/push", True, 0),
        ("https://separate.invalid/push", False, 2),
        ("https://loki.invalid:9443/push", False, 2),
    ],
    ids=["tenant-only", "same-origin", "separate-credentials", "changed-host", "changed-port"],
)
def test_org_loki_route_does_not_inherit_credentials_across_origins(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    url: str | None,
    own_credentials: bool,
    expected: int,
) -> None:
    override = {"tenant_id": "fixture-org-tenant"}
    if url is not None:
        override["url"] = url
    if own_credentials:
        override["auth_token"] = "fixture-org-token"
    path = tmp_path / "deployment.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "sink": {
                    "loki": {
                        "url": "https://loki.invalid/push",
                        "tenant_id": "fixture-shared-tenant",
                        "auth_token": "fixture-shared-token",
                    }
                },
                "state": {"file": {"path": str(tmp_path / "state.json")}},
                "orgs": [
                    {
                        "name": "fixture-org",
                        "salesforce": {
                            "auth_mode": "client_credentials",
                            "login_url": "https://salesforce.invalid",
                            "client_id": "fixture-client",
                            "client_secret": "fixture-client-secret",
                        },
                        "sources": {"pubsub": {"enabled": False}},
                        "sink": override,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    result = main(["--config", str(path), "--check"])
    captured = capsys.readouterr()
    output = captured.out + captured.err
    assert "fixture-shared-token" not in output
    assert "fixture-org-token" not in output
    assert result == expected, output
    if expected:
        assert "origin" in output.lower()


_DEFAULT_PUSH = "https://loki.invalid/push"
_OTHER_PUSH = "https://alternate.invalid/push"
_METRICS = "https://telemetry.invalid/v1/metrics"
_DEFAULT_AUTH = "Basic " + base64.b64encode(b"shared-tenant:fixture-shared-token").decode()


def _org(name: str, **settings: Any) -> dict[str, Any]:
    return {
        "name": name,
        "salesforce": {
            "auth_mode": "client_credentials",
            "login_url": f"https://sf-{name}.invalid",
            "client_id": "fixture-client",
            "client_secret": "fixture-sf-secret",
            "org_id": f"synthetic-{name}",
            "api_version": "60.0",
        },
        "sources": {"pubsub": {"enabled": False}},
        **settings,
    }


def _deployment(tmp_path: Path, *orgs: dict[str, Any]) -> dict[str, Any]:
    return {
        "sink": {
            "loki": {
                "url": _DEFAULT_PUSH,
                "tenant_id": "shared-tenant",
                "auth_token": "fixture-shared-token",
                "encoding": "json",
                "compression": "none",
            }
        },
        "orgs": orgs,
        "state": {"file": {"path": str(tmp_path / "state.json")}},
    }


def _save(tmp_path: Path, data: dict[str, Any]) -> Path:
    path = tmp_path / "deployment.yaml"
    path.write_text(json.dumps(data))
    return path


@pytest.mark.parametrize(
    ("override", "error_key"),
    [
        ({"url": "http://loki.invalid:443/push", "tenant_id": "fixture"}, "origin"),
        ({"url": _OTHER_PUSH, "auth_token": "fixture-route-secret"}, "tenant_id"),
        (
            {"url": "https://fixture-route-secret@loki.invalid/push"},
            "userinfo",
        ),
        ({"url": "https://@loki.invalid/push"}, "userinfo"),
        ({"url": "https://[fixture-route-secret]/push"}, "absolute HTTP(S)"),
        (
            {"auth_token": "fixture-route-secret", "auth_token_file": "fixture-other-secret"},
            "only one",
        ),
        ({"auth_token_file": "fixture-route-secret"}, "readable, non-empty"),
        ({"auth_token": "  "}, "non-blank"),
        ({"tenant_id": "fixture-route-secret\n"}, "ASCII"),
        ({"tenant_id": "fixture-route-secret:ambiguous"}, "colon"),
    ],
)
def test_invalid_route_fails_the_cli_check_without_echoing_credentials(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], override: dict[str, Any], error_key: str
) -> None:
    data = _deployment(tmp_path, _org("first"), _org("second", sink=override))
    assert main(["--config", str(_save(tmp_path, data)), "--check"]) == 2
    stderr = capsys.readouterr().err
    assert "second" in stderr and error_key in stderr
    for value in ("fixture-route-secret", "fixture-other-secret", "fixture-shared-token"):
        assert value not in stderr


@pytest.mark.parametrize("problem", ["default-userinfo", "default-both-auth-keys", "default-blank"])
def test_routed_default_cannot_supply_ambiguous_auth(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], problem: str
) -> None:
    data = _deployment(tmp_path, _org("first", sink={"tenant_id": "fixture"}))
    loki = data["sink"]["loki"]
    if problem == "default-userinfo":
        loki["url"] = "https://fixture-default-secret@loki.invalid/push"
        error = "userinfo"
    elif problem == "default-both-auth-keys":
        loki["auth_token_file"] = "fixture-default-secret"
        error = "only one"
    else:
        loki["auth_token"] = "  "
        error = "non-blank"
    assert main(["--config", str(_save(tmp_path, data)), "--check"]) == 2
    stderr = capsys.readouterr().err
    assert error in stderr
    assert "fixture-default-secret" not in stderr
    assert "fixture-shared-token" not in stderr


def _mock_salesforce(router: respx.MockRouter, name: str) -> str:
    url = f"https://sf-{name}.invalid"
    router.post(f"{url}/services/oauth2/token").respond(
        200, json={"access_token": "fixture-sf-token", "instance_url": url}
    )
    return f"{url}/services/data/v60.0"


def _assert_loki_identity(request: httpx.Request, *, auth: str | None, tenant: str | None) -> None:
    assert request.headers.get("Authorization") == auth
    assert request.headers.get("X-Scope-OrgID") == tenant
    assert "Cookie" not in request.headers
    assert "Proxy-Authorization" not in request.headers


@pytest.mark.parametrize("all_orgs", [False, True])
@respx.mock(assert_all_called=False)
def test_doctor_routes_org_probes_without_repointing_telemetry(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    respx_mock: respx.MockRouter,
    *,
    all_orgs: bool,
) -> None:
    data = _deployment(
        tmp_path,
        _org("first"),
        _org("second", sink={"url": _OTHER_PUSH, "tenant_id": "second-tenant", "auth_token": None}),
    )
    data["service"] = {"telemetry": {"enabled": True, "endpoint": _METRICS, "auth": "basic"}}
    spool = tmp_path / "spool"
    data["sink"]["loki"]["dead_letter"] = {"enabled": True, "path": str(spool)}
    args = ["--all-orgs"] if all_orgs else ["--org", "second"]
    for name in ("first", "second") if all_orgs else ("second",):
        api = _mock_salesforce(respx_mock, name)
        respx_mock.get(f"{api}/sobjects/EventLogFile/describe").respond(200, json={})
        respx_mock.get(f"{api}/limits").respond(200, json={})
    default_push = respx_mock.post(_DEFAULT_PUSH).respond(204)
    other_push = respx_mock.post(_OTHER_PUSH).respond(204)
    telemetry = respx_mock.post(_METRICS).respond(200)

    assert main(["--config", str(_save(tmp_path, data)), "doctor", "--json", *args]) == 0
    checks = json.loads(capsys.readouterr().out)["checks"]
    names = ["first", "second"] if all_orgs else ["second"]
    assert [c["status"] for c in checks if c["name"] == "deadletter"] == ["PASS"]
    assert not spool.exists()
    assert [(c["org"], c["status"]) for c in checks if c["name"].split(":")[-1] == "loki"] == [
        (name, "PASS") for name in names
    ]
    assert default_push.call_count == int(all_orgs)
    if all_orgs:
        _assert_loki_identity(default_push.calls[0].request, auth=_DEFAULT_AUTH, tenant=None)
    (other,) = other_push.calls
    _assert_loki_identity(other.request, auth=None, tenant="second-tenant")
    assert json.loads(other.request.content)["streams"][0]["stream"]["org"] == "second"
    (otlp,) = telemetry.calls
    _assert_loki_identity(otlp.request, auth=_DEFAULT_AUTH, tenant=None)


@respx.mock
def test_doctor_does_not_probe_with_an_unresolved_route_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data = _deployment(
        tmp_path,
        _org("first"),
        _org("second", sink={"tenant_id": "isolated", "auth_token_file": str(tmp_path / "absent")}),
    )
    assert (
        main(
            [
                "--config",
                str(_save(tmp_path, data)),
                "doctor",
                "--org",
                "first",
                "--json",
            ]
        )
        == 2
    )
    checks = json.loads(capsys.readouterr().out)["checks"]
    assert checks[0]["name"] == "config" and checks[0]["status"] == "FAIL"
    assert checks[0]["detail"].startswith("org 'second' sink.auth_token_file:")
    assert not respx.calls


@pytest.mark.parametrize("rejected", [False, True])
@respx.mock(assert_all_called=False)
def test_named_backfill_pushes_only_to_selected_route_and_commits_its_cursor(
    tmp_path: Path, respx_mock: respx.MockRouter, rejected: bool
) -> None:
    token_file = tmp_path / "route-token"
    token_file.write_text("fixture-backfill-token\n")
    data = _deployment(
        tmp_path,
        _org("first"),
        _org(
            "second",
            sink={
                "url": _OTHER_PUSH,
                "tenant_id": "second-tenant",
                "auth_token_file": str(token_file),
            },
        ),
    )
    spool = tmp_path / "spool"
    data["sink"]["loki"]["dead_letter"] = {"enabled": True, "path": str(spool)}
    api = _mock_salesforce(respx_mock, "second")
    respx_mock.get(f"{api}/query").mock(
        side_effect=[
            httpx.Response(
                200,
                json={
                    "done": True,
                    "records": [
                        {
                            "Id": "0ATxx000000000a",
                            "EventType": "Login",
                            "Interval": "Daily",
                            "CreatedDate": "2026-06-14T00:00:00.000+0000",
                            "LogDate": "2026-06-14T00:00:00.000+0000",
                            "LogFileLength": 100,
                            "Sequence": 1,
                        }
                    ],
                },
            ),
            httpx.Response(200, json={"done": True, "records": []}),
        ]
    )
    respx_mock.get(f"{api}/sobjects/EventLogFile/0ATxx000000000a/LogFile").respond(
        200, text="TIMESTAMP,EVENT_TYPE,USER_ID\n20260614000000.000,Login,fixture-user\n"
    )
    state = tmp_path / "state-backfill.json"
    default_push = respx_mock.post(_DEFAULT_PUSH).respond(204)

    def accept(request: httpx.Request) -> httpx.Response:
        assert not state.exists()
        auth = "Basic " + base64.b64encode(b"second-tenant:fixture-backfill-token").decode()
        _assert_loki_identity(request, auth=auth, tenant=None)
        (stream,) = json.loads(request.content)["streams"]
        assert stream["stream"]["org"] == "second"
        return httpx.Response(400 if rejected else 204)

    other_push = respx_mock.post(_OTHER_PUSH).mock(side_effect=accept)
    config = _save(tmp_path, data)
    assert (
        main(
            [
                "--config",
                str(config),
                "backfill",
                "--org",
                "second",
                "--since",
                "2026-06-01",
                "--until",
                "2026-06-30",
                "--event-types",
                "Login",
            ]
        )
        == 0
    )
    assert other_push.call_count == 1
    assert not default_push.called
    assert set(json.loads(state.read_text())) == {"backfill:org=second:Daily:Login"}
    if rejected:
        (segment,) = spool.glob("*.ndjson")
        (record,) = iter_dead_letters(segment)
        assert record.scope == ReplayScope(_OTHER_PUSH, "second-tenant")
        assert record.reason == "bad_request"
        assert record.entry.labels["org"] == "second"
        assert json.loads(record.entry.line)["USER_ID"] == "fixture-user"
        state_before, original = state.read_bytes(), segment.read_bytes()
        captured_request = other_push.calls[0].request
        token_file.write_text("fixture-new-backfill-token\n")

        def acknowledge(request: httpx.Request) -> httpx.Response:
            assert request.content == captured_request.content
            assert request.headers["Authorization"] != captured_request.headers["Authorization"]
            assert segment.read_bytes() == original
            return httpx.Response(204)

        other_push.mock(side_effect=acknowledge)
        assert main(["deadletter", "replay", segment.name, "--config", str(config)]) == 0
        assert other_push.call_count == 2
        assert not default_push.called
        assert not segment.exists()
        assert segment.with_suffix(".ndjson.replayed").read_bytes() == original
        assert state.read_bytes() == state_before
        assert not (tmp_path / "state.json").exists()
    else:
        assert not spool.exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("capture", [False, True], ids=["default", "deadletter"])
@respx.mock(assert_all_called=False)
async def test_app_retries_mixed_routes_before_committing_a_flush(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, respx_mock: respx.MockRouter, capture: bool
) -> None:
    healthy_url = "https://loki.invalid/healthy"
    loki_url = "https://LOKI.invalid:443/healthy"
    data = _deployment(
        tmp_path,
        _org("blocked", sink={"url": _OTHER_PUSH, "tenant_id": None, "auth_token": None}),
        _org("healthy", sink={"url": loki_url, "tenant_id": "own-tenant"}),
    )
    data["service"] = {"health_addr": "127.0.0.1:0"}
    loki = data["sink"]["loki"]
    deployment_token = tmp_path / "default-token"
    deployment_token.write_text(loki.pop("auth_token") + "\n")
    loki["auth_token_file"] = str(deployment_token)
    loki["batch"] = {"max_entries": 3, "flush_interval": "1h"}
    loki["labels"] = {"service_name": "test-service"}
    spool = tmp_path / "spool"
    loki["dead_letter"] = {"path": str(spool)}
    if capture:
        loki["dead_letter"]["enabled"] = True
    ready = asyncio.Event()

    class FixtureSource:
        name = "eventlogfile"

        def __init__(self, org: str) -> None:
            self.org = org

        async def events(
            self, state: CheckpointStore, stop: asyncio.Event
        ) -> AsyncIterator[LogEntry]:
            if self.org == "healthy":
                await ready.wait()
            lines = ("reject", "accept") if self.org == "healthy" else ("retry",)
            for line in lines:
                yield LogEntry(
                    timestamp=datetime(2026, 6, 14, tzinfo=UTC),
                    labels={"org": "untrusted", "source": self.name, "event_type": "Login"},
                    line=line,
                    structured_metadata={},
                    checkpoint=CheckpointToken(key="cursor", value=line),
                )
            if self.org == "blocked":
                ready.set()

    def sources(org: OrgConfig, **_: Any) -> app_module._OrgSources:
        return app_module._OrgSources([FixtureSource(org.name)], [], [], [], [])

    monkeypatch.setattr(app_module, "_build_org_sources", sources)
    monkeypatch.setattr(app_module, "_RETRY_BACKOFF_BASE", 0.0)
    for name in ("blocked", "healthy"):
        _mock_salesforce(respx_mock, name)
    app = app_module.App.build(load(_save(tmp_path, data)))
    exporter = InMemorySpanExporter()
    app._tracing.start(exporter=exporter)
    state = tmp_path / "state.json"
    auth = "Basic " + base64.b64encode(b"own-tenant:fixture-shared-token").decode()
    drops = "sf2loki_loki_entries_dropped_total"
    seen: list[tuple[str, list[str], int]] = []

    def push(request: httpx.Request) -> httpx.Response:
        assert not state.exists(), "checkpoint moved before the entire flush completed"
        assert app._metrics.registry.sum_samples(drops) == 0
        assert not spool.exists(), "capture happened before the routed flush settled"
        (stream,) = json.loads(request.content)["streams"]
        alias = "healthy" if str(request.url) == healthy_url else "blocked"
        _assert_loki_identity(request, auth=auth if alias == "healthy" else None, tenant=None)
        assert stream["stream"]["org"] == alias
        assert stream["stream"]["service_name"] == "test-service"
        lines = [entry[1] for entry in stream["values"]]
        status = (
            (204 if seen else 403) if alias == "blocked" else (400 if "reject" in lines else 204)
        )
        seen.append((alias, lines, status))
        return httpx.Response(status)

    respx_mock.post(healthy_url).mock(side_effect=push)
    respx_mock.post(_OTHER_PUSH).mock(side_effect=push)
    default_push = respx_mock.post(_DEFAULT_PUSH).respond(204)
    persisted: list[dict[str, str]] = []
    commit_many = FileCheckpointStore.commit_many

    async def commit(store: FileCheckpointStore, values: Mapping[str, str]) -> None:
        assert seen and seen[-1] == ("healthy", ["accept"], 204), "commit bypassed routed delivery"
        if capture:
            (segment,) = spool.glob("*.ndjson")
            (record,) = iter_dead_letters(segment)
            assert record.scope == ReplayScope(loki_url, "own-tenant")
            assert record.reason == "bad_request"
            assert record.entry.line == "reject" and record.entry.labels["org"] == "healthy"
        else:
            assert not spool.exists()
        await commit_many(store, values)
        persisted.append(json.loads(state.read_text()))

    monkeypatch.setattr(FileCheckpointStore, "commit_many", commit)
    await asyncio.wait_for(app.run(), timeout=5)

    assert not default_push.called
    assert seen == [
        ("blocked", ["retry"], 403),
        ("healthy", ["reject", "accept"], 400),
        ("healthy", ["reject"], 400),
        ("healthy", ["accept"], 204),
        ("blocked", ["retry"], 204),
        ("healthy", ["reject", "accept"], 400),
        ("healthy", ["reject"], 400),
        ("healthy", ["accept"], 204),
    ]
    assert persisted == [{"org=blocked:cursor": "retry", "org=healthy:cursor": "accept"}]
    assert app._metrics.registry.sum_samples(drops) == 1
    assert (
        app._metrics.registry.get_sample_value(
            drops,
            {
                "org": "healthy",
                "reason": "bad_request",
                "io.m7kni.exporter.collector.name": "eventlogfile",
                "event_type": "Login",
            },
        )
        == 1
    )
    push_spans = [span for span in exporter.get_finished_spans() if span.name == "loki.push"]
    assert [
        dict(event.attributes or {}).get("status") for span in push_spans for event in span.events
    ] == [status for _, _, status in seen]
