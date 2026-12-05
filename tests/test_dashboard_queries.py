"""Check event-type-specific fields in the shipped Loki dashboard queries."""

from __future__ import annotations

import json
import re
from pathlib import Path

_DASHBOARDS = Path(__file__).resolve().parents[1] / "deploy" / "grafana" / "dashboards"
_CALLOUT_OR_TRIGGER = re.compile(r'\bevent_type\s*=\s*"(?:ApexCallout|ApexTrigger)"')
_TIME_EXTRACT = re.compile(r'\|\s*json\s+(\w+)\s*=\s*"TIME"')


def _dashboard(path: Path) -> dict:
    return json.loads(path.read_text())["spec"]["elements"]


def _logql(panel: dict) -> list[dict]:
    queries = panel.get("spec", {}).get("data", {}).get("spec", {}).get("queries", [])
    return [
        query["spec"]["query"]["spec"]
        for query in queries
        if query["spec"]["query"]["group"] == "loki"
    ]


def test_callout_and_trigger_do_not_query_run_time() -> None:
    wrong_fields = []
    for path in sorted(_DASHBOARDS.glob("*.json")):
        for name, panel in _dashboard(path).items():
            for query in _logql(panel):
                expr = query["expr"]
                if _CALLOUT_OR_TRIGGER.search(expr) and re.search(r"\bRUN_TIME\b", expr):
                    wrong_fields.append(f"{path.name}:{name}")
    assert not wrong_fields, (
        f"RUN_TIME does not measure ApexCallout/ApexTrigger duration: {wrong_fields}"
    )


def test_apex_callout_latency_unwraps_time_in_milliseconds() -> None:
    panels = _dashboard(_DASHBOARDS / "sf2loki-apex-performance.json")
    for panel_name, expected_legends in (
        ("apx-callout-p95", {""}),
        ("apx-callout-lat", {"p50", "p95", "p99"}),
    ):
        panel = panels[panel_name]
        assert panel["spec"]["vizConfig"]["spec"]["fieldConfig"]["defaults"]["unit"] == "ms"
        queries = _logql(panel)
        assert {query["legendFormat"] for query in queries} == expected_legends
        for query in queries:
            assert 'event_type="ApexCallout"' in query["expr"]
            match = _TIME_EXTRACT.search(query["expr"])
            assert match is not None, f"{panel_name}: select TIME from ApexCallout"
            assert re.search(rf"\|\s*unwrap\s+{re.escape(match[1])}\b", query["expr"])
