"""The telemetry registry and the instruments sf2loki registers must agree, both ways.

``semconv.METRICS`` is generated from ``telemetry/registry``, and ``just semconv-check`` keeps
them equal.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
from opentelemetry.sdk.metrics import Meter

from sf2loki.obs._generated import semconv
from sf2loki.obs.metrics import Metrics

_SRC = Path(__file__).resolve().parents[2] / "src" / "sf2loki"
_ORG = semconv.ATTR_ORG
_KEYWORDS = {
    "collector": semconv.ATTR_IO_M7KNI_EXPORTER_COLLECTOR_NAME,
    "error_type": semconv.ATTR_ERROR_TYPE,
}
# Attributes passed as a ``**mapping``, which the source scan below cannot read.
_SPLATTED = {
    "loki_entries_dropped": {"collector", "event_type", _ORG},
    "collector_duration": {"collector", "error_type"},
}


# Recorded on top of the shared definition: Pub/Sub's last success is per topic.
_BEYOND_SHARED = {"collector_last_success": {semconv.ATTR_TOPIC}}


def test_instruments_match_the_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    registered: dict[str, tuple[str, str, str]] = {}
    for kind in ("counter", "gauge", "histogram"):
        create = getattr(Meter, f"create_{kind}")

        def spy(self, name, unit="", description="", *, _create=create, _kind=kind, **kwargs):
            registered[name] = (_kind, unit, description)
            return _create(self, name, unit, description, **kwargs)

        monkeypatch.setattr(Meter, f"create_{kind}", spy)

    metrics = Metrics()
    _ = metrics.archive

    assert registered == {m.name: (m.instrument, m.unit, m.description) for m in semconv.METRICS}


def test_recorded_attributes_match_the_registry() -> None:
    metrics = Metrics()
    holders = {**vars(metrics), **vars(metrics.archive)}
    names = {
        attr: wrapper._instr.name for attr, wrapper in holders.items() if hasattr(wrapper, "_instr")
    }
    recorded: dict[str, set[str]] = {name: set() for name in names}
    for path in _SRC.rglob("*.py"):
        tree = ast.parse(path.read_text())
        # A bound series kept in a local, as in ``up = metrics.x.labels(...)``, is a
        # ``labels`` call too, so this sees it.
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "labels"
                and isinstance(node.func.value, ast.Attribute)
                and node.func.value.attr in names
            ):
                recorded[node.func.value.attr].update(kw.arg for kw in node.keywords if kw.arg)
    for attr, keys in _SPLATTED.items():
        recorded[attr] |= keys

    allowed = {m.name: set(m.attributes) for m in semconv.METRICS}
    for attr, keys in recorded.items():
        used = {_KEYWORDS.get(key, key) for key in keys} - _BEYOND_SHARED.get(attr, set())
        # ``org`` is stamped by ``Metrics.for_org`` rather than named at the call site.
        assert used - {_ORG} == allowed[names[attr]] - {_ORG}, names[attr]
        assert used <= allowed[names[attr]], names[attr]
