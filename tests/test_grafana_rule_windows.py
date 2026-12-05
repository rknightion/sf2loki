"""Check that shipped EventLogFile rule windows cover Hourly delivery lag."""

from __future__ import annotations

import re
from pathlib import Path

import yaml

_RULES = Path(__file__).resolve().parents[1] / "deploy" / "grafana" / "rules"
_ELF_SOURCE = re.compile(r'\bsource\s*=\s*"eventlogfile"')
_RANGE = re.compile(r"\[\s*([0-9]+[smhd])\s*\]")
_UNIT_SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86_400}


def _seconds(duration: str) -> int:
    return int(duration[:-1]) * _UNIT_SECONDS[duration[-1]]


def test_eventlogfile_rule_windows_cover_delivery_lag() -> None:
    invalid = []
    for directory in ("recording", "alerting"):
        for path in sorted((_RULES / directory).glob("*.yaml")):
            rule = yaml.safe_load(path.read_text())
            for name, query in rule["spec"]["expressions"].items():
                model = query["model"]
                if model.get("datasource", {}).get("type") != "loki":
                    continue
                scoped = _ELF_SOURCE.search(model["expr"])
                all_sources = rule["metadata"]["name"] == "sf2loki-rec-events-5m"
                if not (scoped or all_sources):
                    continue
                windows = _RANGE.findall(model["expr"])
                seconds = _seconds(query["relativeTimeRange"]["from"])
                if (
                    not windows
                    or seconds < _seconds("6h")
                    or any(_seconds(w) != seconds for w in windows)
                ):
                    invalid.append(f"{path.name}:{name}: {windows}, window {seconds}s")
    assert not invalid, f"Loki EventLogFile queries need matching windows of at least 6h: {invalid}"
