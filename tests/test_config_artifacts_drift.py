"""Drift gate: committed config artifacts must match the generator, and every
hand-authored config (docker + presets) must parse against the ``Config`` schema.

Note: the Grafana dashboards (``deploy/grafana/dashboards/*.json``) and rule pack
(``deploy/grafana/rules/**``) are hand-authored v2-schema / Grafana-managed
resources, not generated — there is no drift gate for them (see
``deploy/grafana/README.md``).
"""

from __future__ import annotations

import glob
from pathlib import Path
from typing import Any

import pytest
import yaml

from sf2loki import configdoc
from sf2loki.config import Config, _interpolate_env

ROOT = Path(__file__).resolve().parents[1]


def test_example_yaml_matches_generator():
    assert (ROOT / "config.example.yaml").read_text() == configdoc.example_yaml()


def test_reference_md_matches_generator():
    assert (ROOT / "docs/config-reference.md").read_text() == configdoc.reference_markdown()


def test_helm_values_config_matches_generator():
    # The generated `config:` region in the Helm values.yaml (the inclusive
    # [BEGIN..END] marker block) must match the generator — run `just gen-helm-values`.
    values = (ROOT / "deploy/helm/values.yaml").read_text()
    begin = configdoc._HELM_VALUES_BEGIN
    end = configdoc._HELM_VALUES_END
    assert begin in values and end in values, "generated-config markers missing from values.yaml"
    start = values.index(begin)
    stop = values.index(end) + len(end) + 1  # include the marker's trailing newline
    assert values[start:stop] == configdoc.helm_values_config()


def test_helm_values_ship_hardened_security_contexts():
    values = yaml.safe_load((ROOT / "deploy/helm/values.yaml").read_text())
    pod = values["podSecurityContext"]
    assert pod["runAsNonRoot"] is True
    assert pod["runAsUser"] == 10001
    assert pod["runAsGroup"] == 10001
    assert pod["fsGroup"] == 10001
    assert pod["seccompProfile"]["type"] == "RuntimeDefault"

    container = values["securityContext"]
    assert container["readOnlyRootFilesystem"] is True
    assert container["allowPrivilegeEscalation"] is False
    assert container.get("privileged", False) is False
    assert container["capabilities"]["drop"] == ["ALL"]


# Pre-existing generator flaw, tracked as a follow-up: every list-of-model field
# without a doc_list_example_commented flag renders one ACTIVE placeholder item,
# and these placeholders do not validate, so they break the default chart config
# on their own. The test below drops each one (falling back to the schema
# default) before loading, and fails once a path stops rendering a placeholder,
# so this tuple can only shrink.
_KNOWN_ACTIVE_PLACEHOLDER_LISTS: tuple[tuple[str, ...], ...] = (
    ("sources", "pubsub", "transforms"),
    ("sources", "eventlog_objects", "objects"),
    ("sources", "eventlog_objects", "transforms"),
    ("sources", "eventlogfile", "event_types"),
    ("sources", "eventlogfile", "transforms"),
    ("sources", "apexlog", "transforms"),
)


def test_helm_default_config_loads_through_config(monkeypatch: pytest.MonkeyPatch):
    # templates/configmap.yaml writes `.Values.config | toYaml` as config.yaml, so
    # the parsed `config:` map is what a default install (and an upgrade that
    # inherits the chart defaults) loads at startup.
    config = yaml.safe_load((ROOT / "deploy/helm/values.yaml").read_text())["config"]
    # The chart's default ${VAR} refs, which the pod gets from its env ConfigMap.
    for key, value in {
        "SF_CLIENT_ID": "3MVG9test-client-id",
        "GC_LOKI": "https://logs-prod-999.grafana.net/loki/api/v1/push",
        "GC_TENANT_ID": "123456",
    }.items():
        monkeypatch.setenv(key, value)
    for path in _KNOWN_ACTIVE_PLACEHOLDER_LISTS:
        parent = config
        for key in path[:-1]:
            parent = parent[key]
        assert parent.get(path[-1]), (
            f"{'.'.join(path)} no longer renders a placeholder item: "
            "remove it from _KNOWN_ACTIVE_PLACEHOLDER_LISTS"
        )
        del parent[path[-1]]

    cfg = Config(**_interpolate_env(config))  # what config.load() does before resolve_secrets

    # Opt-in lists render empty, with their example only as a comment.
    assert cfg.sources.pubsub.managed_subscriptions == []


def _known_keys(model: type[Any]) -> set[str]:
    return set(model.model_fields)


def _assert_known_keys(data: dict[str, Any], model: type[Any], where: str) -> None:
    """Assert every key in ``data`` is a known field of ``model`` (recursing one
    level into nested mapping/list-of-mapping fields so a misspelled nested key
    is also caught).
    """
    known = _known_keys(model)
    unknown = set(data) - known
    assert not unknown, f"{where}: unknown key(s) {sorted(unknown)} (known: {sorted(known)})"
    for name, value in data.items():
        field = model.model_fields[name]
        annotation = configdoc._unwrap_optional(field.annotation)
        if configdoc._is_model_type(field.annotation) and isinstance(value, dict):
            _assert_known_keys(value, annotation, f"{where}.{name}")
        item_model = configdoc._list_item_model_type(field.annotation)
        if item_model is not None and isinstance(value, list):
            for i, item in enumerate(value):
                if isinstance(item, dict):
                    _assert_known_keys(item, item_model, f"{where}.{name}[{i}]")


@pytest.mark.parametrize(
    "path",
    sorted(map(Path, glob.glob(str(ROOT / "examples/presets/*.yaml")))),
)
def test_preset_configs_have_known_keys(path: Path):
    # Presets are fragments (not a full Config), so validate structurally:
    # every top-level and nested key must be a known field on the schema.
    data = yaml.safe_load(path.read_text())
    assert isinstance(data, dict)
    _assert_known_keys(data, Config, path.name)


def test_docker_config_constructs_against_schema(monkeypatch: pytest.MonkeyPatch):
    # config.docker.yaml is a full config (references ${VAR}s + *_file secrets).
    # Stub the env vars it interpolates and construct a real Config, but skip
    # resolve_secrets() so the (non-existent, in CI) mounted secret files don't
    # need to exist.
    env = {
        "SF_LOGIN_URL": "https://example-dev-ed.my.salesforce.com",
        "SF_CLIENT_ID": "3MVG9test-client-id",
        "SF_USERNAME": "svc@example.com",
        "GC_LOKI": "https://logs-prod-999.grafana.net/loki/api/v1/push",
        "GC_LOKI_USER": "123456",
        "GC_OTLP_ENDPOINT": "https://otlp-gateway-prod-999.grafana.net/otlp",
        "GC_OTLP_USER": "654321",
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    raw = yaml.safe_load((ROOT / "config.docker.yaml").read_text())
    assert isinstance(raw, dict)
    _assert_known_keys(raw, Config, "config.docker.yaml")

    data = _interpolate_env(raw)
    cfg = Config(**data)  # deliberately not resolve_secrets(cfg) — no secret files here.

    assert cfg.salesforce.login_url == env["SF_LOGIN_URL"]
    assert cfg.sink.loki.url == env["GC_LOKI"]
