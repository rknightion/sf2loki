"""Run the real CLI against private segments and a fake Loki HTTP receiver."""

from __future__ import annotations

import base64
import json
from typing import TYPE_CHECKING

import httpx
import pytest
import respx

from sf2loki.cli import main

if TYPE_CHECKING:
    from pathlib import Path

_DEFAULT = "https://loki.example.invalid/push"
_ROUTED = "https://routed.example.invalid/push"
_FIRST = "sf2loki-dlq-00000000000000000001-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.ndjson"
_SECOND = "sf2loki-dlq-00000000000000000002-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.ndjson"
_HEADER = b'{"sf2loki_dead_letter":1}\n'
_LINE = '雪\n{"demo":"row"}'
_LABELS = {"source": "eventlogfile", "event_type": "Example", "org": "isolated"}
_METADATA = {"sample": 'é\n\\"'}


def _write_segment(
    directory: Path, name: str, *lines: str, url: str = _ROUTED, tenant: str = "route-tenant"
) -> Path:
    file = directory / name
    with file.open("xb") as stream:
        file.chmod(0o600)
        stream.write(_HEADER)
        for line in lines:
            row = {
                "ts_unix_nano": 1_750_000_000_000_000_000,
                "labels": _LABELS,
                "structured_metadata": _METADATA,
                "line": line,
                "reason": "bad_request",
                "destination": {"url": url, "tenant_id": tenant},
                "checkpoint_key": "synthetic:sample",
                "checkpoint_value": "not-a-replay-cursor",
                "truncated": False,
                "captured_at": "2026-06-14T00:00:00+00:00",
            }
            stream.write((json.dumps(row, ensure_ascii=False) + "\n").encode())
    return file


@pytest.fixture
def deployment(tmp_path: Path) -> tuple[Path, Path, Path]:
    directory = tmp_path / "spool"
    directory.mkdir(mode=0o700)
    state = tmp_path / "state.json"
    state.write_bytes(b'{"synthetic:sample":"original"}\n')
    config = tmp_path / "sf2loki.json"
    config.write_text(
        json.dumps(
            {
                "sink": {
                    "loki": {
                        "url": _DEFAULT,
                        "tenant_id": "default-tenant",
                        "encoding": "json",
                        "compression": "none",
                        "batch": {"max_line_bytes": 1},
                        "dead_letter": {"enabled": True, "path": str(directory)},
                    }
                },
                "orgs": [
                    {
                        "name": "isolated",
                        "salesforce": {
                            "auth_mode": "client_credentials",
                            "login_url": "https://sf.example.invalid",
                            "client_id": "fake-client",
                            "client_secret": "fake-client-secret",
                        },
                        "sources": {"pubsub": {"enabled": False}},
                        "sink": {
                            "url": _ROUTED,
                            "tenant_id": "route-tenant",
                            "auth_token": "new-token",
                        },
                    }
                ],
                "state": {"file": {"path": str(state)}},
            }
        )
    )
    return config, directory, state


def _request_lines(request: httpx.Request) -> list[str]:
    (stream,) = json.loads(request.content)["streams"]
    assert stream["stream"] == _LABELS
    assert all(value[2] == _METADATA for value in stream["values"])
    assert all(value[0] == "1750000000000000000" for value in stream["values"])
    assert (
        request.headers["Authorization"]
        == "Basic " + base64.b64encode(b"route-tenant:new-token").decode()
    )
    assert "X-Scope-OrgID" not in request.headers
    return [value[1] for value in stream["values"]]


@respx.mock(assert_all_called=False)
def test_deadletter_cli_dry_run_then_basic_replay_checks_ack_and_preserves_state(
    deployment: tuple[Path, Path, Path],
    respx_mock: respx.MockRouter,
    capsys: pytest.CaptureFixture[str],
) -> None:
    config, directory, state = deployment
    segment = _write_segment(directory, _FIRST, _LINE)
    original = segment.read_bytes()
    before = state.read_bytes()
    captured: list[str] = []

    def receive(request: httpx.Request) -> httpx.Response:
        assert segment.read_bytes() == original  # no retirement before acknowledgement
        captured.extend(_request_lines(request))
        return httpx.Response(204)

    respx_mock.post(_ROUTED).mock(side_effect=receive)
    assert main(["deadletter", "list", "--config", str(config)]) == 0
    listing = capsys.readouterr().out
    assert _FIRST in listing
    assert "route-tenant" not in listing
    assert main(["--config", str(config), "deadletter", "replay", "--dry-run"]) == 0
    assert not respx_mock.calls
    assert segment.read_bytes() == original
    assert main(["deadletter", "replay", _FIRST, "--config", str(config)]) == 0
    assert captured == [_LINE]
    assert "Acknowledged: 1; permanently rejected: 0" in capsys.readouterr().out
    assert not segment.exists()
    assert (directory / f"{_FIRST}.replayed").read_bytes() == original
    assert state.read_bytes() == before
    assert not state.with_suffix(".json.lock").exists()


@pytest.mark.parametrize("change", ["url", "tenant", "corrupt"])
@respx.mock
def test_deadletter_cli_preflights_all_segments_before_sending_or_retiring(
    deployment: tuple[Path, Path, Path], respx_mock: respx.MockRouter, change: str
) -> None:
    config, directory, state = deployment
    first = _write_segment(directory, _FIRST, _LINE)
    second = _write_segment(
        directory,
        _SECOND,
        _LINE,
        url=_DEFAULT if change == "url" else _ROUTED,
        tenant="wrong-tenant" if change == "tenant" else "route-tenant",
    )
    if change == "corrupt":
        with second.open("ab") as stream:
            stream.write(b'{"incomplete":true}\n')
    original = {file.name: file.read_bytes() for file in directory.iterdir()}
    before = state.read_bytes()
    assert main(["--config", str(config), "deadletter", "replay", first.name, second.name]) == 1
    assert not respx_mock.calls
    assert {file.name: file.read_bytes() for file in directory.iterdir()} == original
    assert state.read_bytes() == before


@pytest.mark.parametrize("reject_status", [400, 260, 200, 403])
@respx.mock(assert_all_called=False)
def test_deadletter_cli_never_passes_a_split_drop_off_as_delivery(
    deployment: tuple[Path, Path, Path],
    respx_mock: respx.MockRouter,
    capsys: pytest.CaptureFixture[str],
    reject_status: int,
) -> None:
    config, directory, state = deployment
    segment = _write_segment(directory, _FIRST, _LINE, "reject")
    original = segment.read_bytes()
    before = state.read_bytes()
    received: list[list[str]] = []

    def receive(request: httpx.Request) -> httpx.Response:
        lines = _request_lines(request)
        received.append(lines)
        if len(lines) > 1:
            return httpx.Response(400)  # force the normal bisection path
        return httpx.Response(reject_status if lines == ["reject"] else 204)

    respx_mock.post(_ROUTED).mock(side_effect=receive)
    assert main(["--config", str(config), "deadletter", "replay"]) == 1
    assert received == [[_LINE, "reject"], [_LINE], ["reject"]]
    assert not (directory / f"{_FIRST}.replayed").exists()
    if reject_status == 400:
        assert not segment.exists()
        assert (directory / f"{_FIRST}.failed").read_bytes() == original
        assert "Acknowledged: 1; permanently rejected: 1" in capsys.readouterr().out
    else:
        assert segment.read_bytes() == original
        assert not (directory / f"{_FIRST}.failed").exists()
    assert state.read_bytes() == before
