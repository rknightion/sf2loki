"""App.build wiring tests for the egress governor + composite readiness degradation."""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime
from typing import Any, Literal

import httpx

from sf2loki.app import App
from sf2loki.config import Config
from sf2loki.egress import EgressGovernor
from sf2loki.sinks import outcome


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


# ---------------------------------------------------------------------------
# Governor construction / wiring


def test_no_governor_when_egress_unconfigured() -> None:
    appn = App.build(_cfg())
    assert appn._pipeline._governor is None


def test_governor_wired_when_rate_cap_set() -> None:
    appn = App.build(
        _cfg(sink={"loki": {"url": "http://x/push", "egress": {"max_lines_per_second": 100}}})
    )
    assert isinstance(appn._pipeline._governor, EgressGovernor)


def test_governor_wired_when_budget_set() -> None:
    appn = App.build(
        _cfg(sink={"loki": {"url": "http://x/push", "egress": {"daily_byte_budget": 1000}}})
    )
    assert isinstance(appn._pipeline._governor, EgressGovernor)


# ---------------------------------------------------------------------------
# Composite readiness degradation


async def test_no_governor_preserves_sink_only_degradation() -> None:
    cfg = _cfg(service={"health_addr": "127.0.0.1:0", "unready_after_sink_failing": "10m"})
    appn = App.build(cfg)
    assert appn._pipeline._governor is None
    health = appn._health
    await health.start("127.0.0.1:0")
    try:
        health.set_ready()
        lane = appn._pipeline._new_lane()  # failing-since is per-lane now (issue #53)
        async with httpx.AsyncClient() as client:
            base = f"http://127.0.0.1:{health.port}"
            # Sink failing beyond threshold -> degraded (unchanged behaviour).
            lane.failing_since = time.monotonic() - 3600
            r = await client.get(f"{base}/readyz")
            assert r.status_code == 503
            assert r.text.startswith("degraded: loki pushes failing for")
            # Recovers when the mark clears.
            lane.failing_since = None
            r = await client.get(f"{base}/readyz")
            assert r.status_code == 200
    finally:
        await health.stop()


async def test_paused_budget_reason_wins_over_sink_failing() -> None:
    cfg = _cfg(
        service={"health_addr": "127.0.0.1:0", "unready_after_sink_failing": "10m"},
        sink={
            "loki": {
                "url": "http://x/push",
                "egress": {"daily_byte_budget": 100, "budget_action": "pause"},
            }
        },
    )
    appn = App.build(cfg)
    gov = appn._pipeline._governor
    assert isinstance(gov, EgressGovernor)
    health = appn._health
    await health.start("127.0.0.1:0")
    try:
        health.set_ready()
        lane = appn._pipeline._new_lane()  # failing-since is per-lane now (issue #53)
        async with httpx.AsyncClient() as client:
            base = f"http://127.0.0.1:{health.port}"
            # Sink also failing beyond threshold...
            lane.failing_since = time.monotonic() - 3600
            # ...but an actual paused batch takes precedence in readiness.
            gov._utcnow = lambda: datetime(2026, 7, 1, tzinfo=UTC)
            parked = asyncio.Event()

            class Stop(asyncio.Event):
                async def wait(self) -> Literal[True]:
                    parked.set()
                    return await super().wait()

            stop = Stop()
            async with asyncio.timeout(5), asyncio.TaskGroup() as group:
                group.create_task(gov.admit(1, 101, stop))
                try:
                    await parked.wait()
                    r = await client.get(f"{base}/readyz")
                    assert r.status_code == 503
                    assert "daily byte budget exhausted" in r.text
                    assert "2026-07-02" in r.text
                finally:
                    stop.set()
            # Not paused -> falls through to the sink-failing reason.
            r = await client.get(f"{base}/readyz")
            assert r.status_code == 503
            assert r.text.startswith("degraded: loki pushes failing for")
    finally:
        await health.stop()


async def test_drop_mode_budget_does_not_degrade_readiness() -> None:
    cfg = _cfg(
        service={"health_addr": "127.0.0.1:0", "unready_after_sink_failing": 0},
        sink={
            "loki": {
                "url": "http://x/push",
                "egress": {"daily_byte_budget": 100, "budget_action": "drop"},
            }
        },
    )
    appn = App.build(cfg)
    gov = appn._pipeline._governor
    assert isinstance(gov, EgressGovernor)
    health = appn._health
    await health.start("127.0.0.1:0")
    try:
        health.set_ready()
        assert not await gov.admit(1, 101, asyncio.Event())  # drops do not pause readiness
        async with httpx.AsyncClient() as client:
            r = await client.get(f"http://127.0.0.1:{health.port}/readyz")
        assert r.status_code == 200
    finally:
        await health.stop()


def test_apexlog_source_built_when_enabled() -> None:
    from sf2loki.sources.apexlog_source import ApexLogSource

    appn = App.build(
        _cfg(
            sources={
                "pubsub": {"enabled": False},
                "eventlog_objects": {"enabled": False},
                "eventlogfile": {"enabled": False},
                "apexlog": {"enabled": True},
            }
        )
    )
    assert any(isinstance(s, ApexLogSource) for s in appn._pipeline._sources)


def test_apexlog_source_absent_when_disabled() -> None:
    from sf2loki.sources.apexlog_source import ApexLogSource

    appn = App.build(_cfg())
    assert not any(isinstance(s, ApexLogSource) for s in appn._pipeline._sources)


# ---------------------------------------------------------------------------
# Managed Pub/Sub subscriptions (#309): one commit router, shared by source and pipeline


def _pubsub_cfg(managed: bool) -> Config:
    pubsub: dict[str, Any] = {"enabled": True, "topics": ["/event/Order__e"]}
    if managed:
        pubsub["managed_subscriptions"] = [
            {"topic": "/event/Order__e", "developer_name": "sf2loki_orders"}
        ]
    return _cfg(
        sources={
            "pubsub": pubsub,
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
        }
    )


def test_managed_subscription_shares_one_commit_router() -> None:
    appn = App.build(_pubsub_cfg(managed=True))
    (source,) = appn._pipeline._sources
    router = appn._pipeline._managed_commits
    assert router is not None
    assert source._managed_commits is router
    assert outcome._REQUIRE_COLLECTION is True


def test_no_commit_router_without_managed_subscriptions() -> None:
    appn = App.build(_pubsub_cfg(managed=False))
    assert appn._pipeline._managed_commits is None
    assert outcome._REQUIRE_COLLECTION is False
