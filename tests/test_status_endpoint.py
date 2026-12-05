"""Exercise the App-owned status route over the existing loopback listener."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest
import respx

from sf2loki.app import App
from sf2loki.config import Config


async def _get(port: int, path: str) -> tuple[int, bytes, bytes]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(f"GET {path} HTTP/1.0\r\n\r\n".encode())
        await writer.drain()
        headers, _, body = (await reader.read()).partition(b"\r\n\r\n")
        return int(headers.split(maxsplit=2)[1]), headers, body
    finally:
        writer.close()
        await writer.wait_closed()


@pytest.mark.asyncio
@pytest.mark.parametrize("disabled", [False, True], ids=["default", "disabled"])
@respx.mock
async def test_app_status_follows_leadership_and_hides_configuration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, disabled: bool
) -> None:
    service: dict[str, str | bool] = {"health_addr": "127.0.0.1:0"}
    if disabled:
        service["status_endpoint"] = False
    source_settings = {
        name: {"enabled": False}
        for name in ("pubsub", "eventlog_objects", "eventlogfile", "apexlog")
    }
    orgs = [
        {
            "name": name,
            "salesforce": {
                "login_url": f"https://{name}.invalid",
                "auth_mode": "client_credentials",
                "client_id": f"fixture-client-{name}",
                "client_secret": "fixture-salesforce-secret",
                "private_key": "fixture-unused-key",
                "org_id": f"fixture-id-{name}",
            },
            "sources": source_settings,
        }
        for name in ("fixture-first", "fixture-second")
    ]
    cfg = Config.model_validate(
        {
            "orgs": orgs,
            "service": service,
            "sink": {
                "loki": {"url": "http://loki.invalid/push", "auth_token": "fixture-loki-token"}
            },
            "state": {"file": {"path": tmp_path / "state.json"}},
        }
    )
    respx.post("https://fixture-first.invalid/services/oauth2/token").respond(
        json={
            "access_token": "fixture-minted-token",
            "instance_url": "https://fixture-first.invalid",
        }
    )
    respx.post("https://fixture-second.invalid/services/oauth2/token").respond(
        401, json={"error": "invalid_client", "error_description": "fixture-auth-rejected"}
    )
    monkeypatch.setattr(asyncio.get_running_loop(), "add_signal_handler", lambda *_args: None)
    app = App.build(cfg)

    async def check(leader: bool) -> None:
        port = app._health.port
        assert (await _get(port, "/healthz"))[0] == 200
        ready, _, _ = await _get(port, "/readyz")
        assert ready == 503  # second org is degraded when leading, standby otherwise
        status, headers, body = await _get(port, "/statusz")
        if disabled:
            assert status == 404
            return
        assert status == 200
        assert b"content-type: application/json" in headers.lower()
        payload = json.loads(body)
        assert payload["leader"] is leader
        assert payload["ready"] is False
        assert payload["orgs"] == [True, False]
        for marker in (
            b"fixture-",
            b"loki.invalid",
            b"token",
            b"secret",
            b"private_key",
            b"password",
        ):
            assert marker not in body

    class ProbeCoordinator:
        async def run(
            self,
            *,
            on_acquire: Callable[[], Awaitable[None]],
            on_lose: Callable[[], Awaitable[None]],
            stop: asyncio.Event,
        ) -> None:
            await on_acquire()
            try:
                await check(leader=True)
            finally:
                await on_lose()
            try:
                await check(leader=False)
            finally:
                stop.set()

    app._coordinator = ProbeCoordinator()
    await asyncio.wait_for(app.run(), timeout=5.0)
