"""Offline checks for the structured metadata selected by shipped examples."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import aclosing
from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml

from sf2loki.config import PubSubConfig, TransformRule
from sf2loki.model import LogEntry
from sf2loki.salesforce.pubsub_client import DecodedEvent, PubSubClient
from sf2loki.sources.pubsub_source import PubSubSource
from sf2loki.state.file_store import FileCheckpointStore

_REPO = Path(__file__).resolve().parents[2]
_TOPIC = "/event/LoginEventStream"
_REPLAY_BYTES = b"\xfb\xff"
_REPLAY_TOKEN = "+/8="


def _metadata_fields(path: str) -> list[str]:
    return yaml.safe_load((_REPO / path).read_text())["sink"]["loki"]["structured_metadata_fields"]


async def _stream_entry(
    tmp_path: Path, cfg: PubSubConfig, fields: list[str], event: DecodedEvent
) -> LogEntry:
    async def subscribe(*args: object, **kwargs: object) -> AsyncIterator[DecodedEvent]:
        yield event

    client = Mock(spec=PubSubClient)
    client.subscribe.side_effect = subscribe
    source = PubSubSource(cfg, client, sm_fields=fields)
    store = FileCheckpointStore(tmp_path / "state.json")
    try:
        async with aclosing(source.events(store, asyncio.Event())) as entries:
            return await asyncio.wait_for(anext(entries), timeout=5)
    finally:
        store.close()


@pytest.mark.asyncio
async def test_docker_config_routes_rtem_fields_and_replay_token(tmp_path: Path) -> None:
    fields = _metadata_fields("config.docker.yaml")
    payload = {
        "EventDate": 1_767_225_600_000,
        "UserId": "005000000000001",
        "Username": "operator@example.com",
        "SourceIp": "192.0.2.42",
        "SessionKey": "synthetic-session",
        "Status": "Success",
    }
    event = DecodedEvent(
        topic=_TOPIC, replay_id=_REPLAY_BYTES, schema_id="synthetic-schema", payload=payload
    )
    entry = await _stream_entry(tmp_path, PubSubConfig(topics=[_TOPIC]), fields, event)

    assert entry.structured_metadata == {
        "UserId": "005000000000001",
        "Username": "operator@example.com",
        "SourceIp": "192.0.2.42",
        "SessionKey": "synthetic-session",
        "replay_id": _REPLAY_TOKEN,
        "level": "info",
    }
    assert entry.labels == {"source": "pubsub", "event_type": "LoginEventStream"}
    assert json.loads(entry.line) == payload
    assert entry.checkpoint.value == _REPLAY_TOKEN


@pytest.mark.asyncio
async def test_pubsub_replay_metadata_is_opt_in_and_does_not_replace_payload(
    tmp_path: Path,
) -> None:
    cfg = PubSubConfig(
        topics=[_TOPIC],
        transforms=[
            TransformRule(action="mask", fields=["SourceIp", "replay_id"]),
            TransformRule(action="drop_field", fields=["Username"]),
        ],
    )

    def event() -> DecodedEvent:
        return DecodedEvent(
            topic=_TOPIC,
            replay_id=_REPLAY_BYTES,
            schema_id="synthetic-schema",
            payload={
                "EventDate": 1_767_225_600_000,
                "SourceIp": "192.0.2.42",
                "Username": "operator@example.com",
                "replay_id": "payload-value",
            },
        )

    fields = ["SourceIp", "Username", "source_ip", "Replay_Id"]
    without_replay = await _stream_entry(tmp_path, cfg, fields, event())
    with_replay = await _stream_entry(tmp_path, cfg, [*fields, "replay_id"], event())

    assert without_replay.structured_metadata == {"SourceIp": "192.0.2.x", "level": "info"}
    assert with_replay.structured_metadata == {
        **without_replay.structured_metadata,
        "replay_id": _REPLAY_TOKEN,
    }
    assert (
        with_replay.labels
        == without_replay.labels
        == {"source": "pubsub", "event_type": "LoginEventStream"}
    )
    assert with_replay.line == without_replay.line
    assert json.loads(with_replay.line) == {
        "EventDate": 1_767_225_600_000,
        "SourceIp": "192.0.2.x",
        "replay_id": "***",
    }
    assert with_replay.checkpoint == without_replay.checkpoint


@pytest.mark.parametrize(
    ("preset", "object_fields"),
    [
        ("login-history", {"LoginHistory": {"UserId", "SourceIp"}}),
        ("setup-audit-trail", {"SetupAuditTrail": {"CreatedById"}}),
        (
            "event-log-objects",
            {
                "LoginEvent": {"UserId", "Username", "SourceIp"},
                "ApiEvent": {"UserId", "Username", "SourceIp"},
            },
        ),
        (
            "custom-object-polling",
            {
                "MyAudit__c": {"CreatedById"},
                "MyAudit__History": {"CreatedById"},
                "OpportunityFieldHistory": {"CreatedById"},
            },
        ),
    ],
)
def test_polling_preset_selects_real_fields_for_each_object(
    preset: str, object_fields: dict[str, set[str]]
) -> None:
    path = _REPO / "examples" / "presets" / f"{preset}.yaml"
    fragment = yaml.safe_load(path.read_text())
    objects = fragment["sources"]["eventlog_objects"]["objects"]
    selected = set(fragment["sink"]["loki"]["structured_metadata_fields"])

    assert {obj["name"] for obj in objects} == object_fields.keys()
    for name, expected_fields in object_fields.items():
        assert selected == expected_fields, name
