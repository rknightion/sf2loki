"""The shipped deployment limits leave room beyond the configured queue budgets."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml
from pydantic import TypeAdapter

from sf2loki.config import LokiBatchConfig, PubSubConfig, SourcesConfig

ROOT = Path(__file__).resolve().parents[1]
MIB = 1024**2
BULK_SOURCES = ("eventlog_objects", "eventlogfile", "apexlog")


def _queue_budget(config: dict[str, Any]) -> int:
    batch = LokiBatchConfig.model_validate(config["sink"]["loki"].get("batch", {}))
    assert batch.queue_max_bytes > 0, "Loki lane byte accounting disabled"
    lanes: set[str] = set()
    bridges = 0
    defaults = SourcesConfig()
    enabled = TypeAdapter(bool)
    for org in config.get("orgs") or [config]:
        sources = org.get("sources", {})
        # Validate just the sizing inputs, not the chart's example selectors
        # or transform rules, which are placeholders for operator settings.
        pubsub = PubSubConfig.model_validate(
            {
                key: value
                for key, value in sources.get("pubsub", {}).items()
                if key in {"enabled", "bridge_max_bytes"}
            }
        )
        # Match app.py: lanes are shared across orgs, but every enabled Pub/Sub
        # source has a bridge. All non-Pub/Sub sources go to the same bulk lane.
        if pubsub.enabled:
            lanes.add("streaming")
            assert pubsub.bridge_max_bytes > 0, "Pub/Sub bridge byte accounting disabled"
            bridges += pubsub.bridge_max_bytes
        if any(
            enabled.validate_python(
                sources.get(name, {}).get("enabled", getattr(defaults, name).enabled)
            )
            for name in BULK_SOURCES
        ):
            lanes.add("bulk")
    return len(lanes) * batch.queue_max_bytes + bridges


def test_compose_leaves_headroom_above_queue_budget() -> None:
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    limit = compose["services"]["sf2loki"]["mem_limit"]
    assert limit.endswith("m"), "expected Compose memory limit in binary megabytes"
    limit_bytes = int(limit.removesuffix("m")) * MIB
    queue_bytes = _queue_budget(yaml.safe_load((ROOT / "config.docker.yaml").read_text()))
    assert limit_bytes > queue_bytes, (
        f"Compose limit {limit_bytes / MIB:g} MiB leaves no headroom above "
        f"the {queue_bytes / MIB:g} MiB queue budget"
    )


def test_helm_leaves_headroom_above_queue_budget() -> None:
    values = yaml.safe_load((ROOT / "deploy/helm/values.yaml").read_text())
    limit = values["resources"]["limits"]["memory"]
    assert limit.endswith("Mi"), "expected Helm memory limit in MiB"
    limit_bytes = int(limit.removesuffix("Mi")) * MIB
    queue_bytes = _queue_budget(values["config"])
    assert limit_bytes > queue_bytes, (
        f"Helm limit {limit_bytes / MIB:g} MiB leaves no headroom above "
        f"the {queue_bytes / MIB:g} MiB queue budget"
    )
