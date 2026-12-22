"""Guard the shipped Grafana rules' missing-telemetry policy."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
import yaml

_GRAFANA = Path(__file__).resolve().parents[1] / "deploy" / "grafana"
_ALERTS = _GRAFANA / "rules" / "alerting"


def test_each_alert_file_is_one_grafana_alert() -> None:
    files = sorted(_ALERTS.glob("*.yaml"))
    assert files
    for path in files:
        rule = yaml.safe_load(path.read_text())
        assert rule["kind"] == "AlertRule", path.name
        assert rule["metadata"]["name"] == path.stem


def test_each_alert_fires_on_its_threshold_expression() -> None:
    # `source: true` marks the expression Grafana evaluates as the condition.
    # On the query itself the threshold is ignored and any non-zero value fires.
    for path in sorted(_ALERTS.glob("*.yaml")):
        expressions = yaml.safe_load(path.read_text())["spec"]["expressions"]
        conditions = [ref for ref, expression in expressions.items() if expression.get("source")]
        assert len(conditions) == 1, path.name
        model = expressions[conditions[0]]["model"]
        assert model["type"] == "threshold", path.name
        assert model["conditions"][0]["evaluator"]["params"], path.name


@pytest.mark.parametrize(
    ("rule_name", "metric", "lookback", "range_function"),
    [
        ("no-recent-push", "sf2loki_last_push_success_timestamp_seconds", "30m", "max_over_time"),
        ("leader-anomaly", "sf2loki_leader", "5m", "last_over_time"),
    ],
)
def test_missing_health_telemetry_alerts(
    rule_name: str, metric: str, lookback: str, range_function: str
) -> None:
    as_yaml = (_ALERTS / f"sf2loki-{rule_name}.yaml").read_text()
    rule = yaml.safe_load(as_yaml)["spec"]
    assert rule["noDataState"] == "Alerting"

    query = rule["expressions"]["A"]
    assert query["relativeTimeRange"]["from"] == lookback
    expr = query["model"]["expr"]
    selector = rf"\b{metric}\{{[^}}]+\}}"
    assert re.findall(selector, expr) == re.findall(
        rf"{range_function}\(({selector})\[{lookback}\]\)", expr
    )
    assert re.search(selector, expr)


def test_last_push_panel_uses_the_alerts_lookback() -> None:
    dashboard = json.loads((_GRAFANA / "dashboards" / "sf2loki-connector-health.json").read_text())
    panel = dashboard["spec"]["elements"]["hlth-lastpush"]["spec"]
    (query,) = panel["data"]["spec"]["queries"]
    panel_expr = query["spec"]["query"]["spec"]["expr"]
    rule = yaml.safe_load((_ALERTS / "sf2loki-no-recent-push.yaml").read_text())
    alert_expr = rule["spec"]["expressions"]["A"]["model"]["expr"]
    assert panel_expr.replace('job="$job"', 'job="sf2loki"') == alert_expr
    assert "max_over_time(" in panel_expr


def _group_labels(expr: str, op: str) -> set[str]:
    match = re.search(rf"\b{op}\s+by\s*\(([^)]+)\)", expr)
    assert match is not None, f"expected '{op} by (...)' in: {expr}"
    return {label.strip() for label in match.group(1).split(",")}


def test_api_limit_low_preserves_labels_and_filters_zero_max() -> None:
    rule = yaml.safe_load((_ALERTS / "sf2loki-api-limit-low.yaml").read_text())["spec"]
    expr = rule["expressions"]["A"]["model"]["expr"]
    grouped = _group_labels(expr, "min")
    assert {"limit_name", "org", "instance"} <= grouped
    assert re.search(r"sf2loki_salesforce_limit_max\{[^}]*\}\s*>\s*0", expr)
    assert "limit_name=~" in expr
    annotations_text = " ".join(rule["annotations"].values())
    assert "$labels.limit_name" in annotations_text
    assert "$labels.org" in annotations_text
    assert "$labels.instance" in annotations_text


@pytest.mark.parametrize(
    ("rule_name", "op"),
    [
        ("sf2loki-no-recent-push", "max"),
        ("sf2loki-loki-push-failing", "sum"),
    ],
)
def test_push_alerts_group_by_instance_and_deployment(rule_name: str, op: str) -> None:
    rule = yaml.safe_load((_ALERTS / f"{rule_name}.yaml").read_text())["spec"]
    expr = rule["expressions"]["A"]["model"]["expr"]
    grouped = _group_labels(expr, op)
    assert {"job", "instance", "deployment_environment_name", "k8s_cluster_name"} <= grouped


def test_no_recent_push_filters_to_active_leaders() -> None:
    rule = yaml.safe_load((_ALERTS / "sf2loki-no-recent-push.yaml").read_text())["spec"]
    expr = rule["expressions"]["A"]["model"]["expr"]
    assert re.search(r'last_over_time\(sf2loki_leader\{job="sf2loki"\}\[30m\]\)\s*==\s*1', expr)


def test_leader_anomaly_groups_by_deployment_without_instance() -> None:
    rule = yaml.safe_load((_ALERTS / "sf2loki-leader-anomaly.yaml").read_text())["spec"]
    expr = rule["expressions"]["A"]["model"]["expr"]
    grouped = _group_labels(expr, "sum")
    assert {
        "job",
        "deployment_environment_name",
        "k8s_cluster_name",
        "service_namespace",
    } <= grouped
    # Grouping by instance would split an active-passive pair and false-alert on standby.
    assert "instance" not in grouped


@pytest.mark.parametrize(
    ("rule_name", "metric", "required_labels"),
    [
        (
            "sf2loki-soql-poll-errors",
            "sf2loki_soql_poll_errors_total",
            {"org", "io_m7kni_exporter_collector_name", "object", "instance"},
        ),
        (
            "sf2loki-limits-poll-errors",
            "sf2loki_salesforce_limits_poll_errors_total",
            {"org", "instance"},
        ),
        (
            "sf2loki-watermark-stalls",
            "sf2loki_watermark_stalls_total",
            {"org", "io_m7kni_exporter_collector_name", "object", "instance"},
        ),
    ],
)
def test_poller_and_watermark_stall_alerts_exist(
    rule_name: str, metric: str, required_labels: set[str]
) -> None:
    path = _ALERTS / f"{rule_name}.yaml"
    assert path.is_file(), f"missing alert rule {path.name}"
    rule = yaml.safe_load(path.read_text())["spec"]
    expr = rule["expressions"]["A"]["model"]["expr"]
    assert metric in expr
    grouped = _group_labels(expr, "sum")
    assert required_labels <= grouped
    description = rule["annotations"]["description"]
    for label in required_labels:
        assert f"$labels.{label}" in description


@pytest.mark.parametrize("rule_name", ["sf2loki-ingest-lag-high", "sf2loki-ingest-lag-high-bulk"])
def test_ingest_lag_alerts_preserve_org_and_deployment(rule_name: str) -> None:
    rule = yaml.safe_load((_ALERTS / f"{rule_name}.yaml").read_text())["spec"]
    expr = rule["expressions"]["A"]["model"]["expr"]
    grouped = _group_labels(expr, "sum")
    assert {
        "le",
        "io_m7kni_exporter_collector_name",
        "org",
        "deployment_environment_name",
        "k8s_cluster_name",
    } <= grouped


def test_connector_health_dashboard_includes_poller_and_stall_panels() -> None:
    dashboard = json.loads((_GRAFANA / "dashboards" / "sf2loki-connector-health.json").read_text())
    elements = dashboard["spec"]["elements"]
    exprs = [
        query["spec"]["query"]["spec"]["expr"]
        for element in elements.values()
        for query in element["spec"]["data"]["spec"]["queries"]
    ]
    joined = "\n".join(exprs)
    assert "sf2loki_soql_poll_errors_total" in joined
    assert "sf2loki_watermark_stalls_total" in joined
    assert "sf2loki_salesforce_limits_poll_errors_total" in joined


def _duration_seconds(value: str) -> int:
    match = re.fullmatch(r"(\d+)([smh])", value)
    assert match is not None, f"unexpected duration format: {value!r}"
    unit = {"s": 1, "m": 60, "h": 3600}[match.group(2)]
    return int(match.group(1)) * unit


@pytest.mark.parametrize(
    ("rule_name", "metric", "op", "required_labels", "min_for_seconds"),
    [
        (
            "sf2loki-pubsub-topic-stale",
            "io_m7kni_exporter_collector_last_success_timestamp_seconds",
            "max",
            {
                "job",
                "org",
                "io_m7kni_exporter_collector_name",
                "topic",
                "deployment_environment_name",
                "deployment_environment",
                "k8s_cluster_name",
                "k8s_namespace_name",
                "service_namespace",
            },
            600,
        ),
        (
            "sf2loki-pubsub-stream-down",
            "sf2loki_pubsub_stream_up",
            "max",
            {
                "job",
                "org",
                "topic",
                "deployment_environment_name",
                "deployment_environment",
                "k8s_cluster_name",
                "k8s_namespace_name",
                "service_namespace",
            },
            600,
        ),
        (
            "sf2loki-pubsub-delivery-limit",
            "sf2loki_pubsub_stream_errors_total",
            "sum",
            {
                "job",
                "org",
                "topic",
                "deployment_environment_name",
                "deployment_environment",
                "k8s_cluster_name",
                "k8s_namespace_name",
                "service_namespace",
            },
            300,
        ),
    ],
)
def test_pubsub_health_alerts_are_ha_safe_and_preserve_topic_org(
    rule_name: str,
    metric: str,
    op: str,
    required_labels: set[str],
    min_for_seconds: int,
) -> None:
    path = _ALERTS / f"{rule_name}.yaml"
    assert path.is_file(), f"missing alert rule {path.name}"
    rule = yaml.safe_load(path.read_text())["spec"]
    assert rule["noDataState"] == "Ok"
    assert _duration_seconds(rule["for"]) >= min_for_seconds
    expr = rule["expressions"]["A"]["model"]["expr"]
    assert metric in expr
    grouped = _group_labels(expr, op)
    assert required_labels <= grouped
    # Grouping by instance would false-alert on a demoted HA standby whose OTel
    # gauges stay frozen at 0 or its pre-failover timestamp.
    assert "instance" not in grouped
    annotations_text = " ".join(rule["annotations"].values())
    assert "$labels.topic" in annotations_text
    assert "$labels.org" in annotations_text


def test_pubsub_delivery_limit_alert_filters_reason_and_clears_when_up() -> None:
    rule = yaml.safe_load((_ALERTS / "sf2loki-pubsub-delivery-limit.yaml").read_text())["spec"]
    expr = rule["expressions"]["A"]["model"]["expr"]
    assert 'reason="delivery_limit_exceeded"' in expr
    assert "unless on (" in expr
    assert "sf2loki_pubsub_stream_up" in expr


def test_connector_health_dashboard_includes_pubsub_health_panels() -> None:
    dashboard = json.loads((_GRAFANA / "dashboards" / "sf2loki-connector-health.json").read_text())
    elements = dashboard["spec"]["elements"]
    panel_ids = [element["spec"]["id"] for element in elements.values()]
    assert len(panel_ids) == len(set(panel_ids)), "duplicate panel IDs in connector-health"
    layout_names = {
        item["spec"]["element"]["name"] for item in dashboard["spec"]["layout"]["spec"]["items"]
    }
    assert layout_names == set(elements), "layout items must match elements 1:1"
    exprs = [
        query["spec"]["query"]["spec"]["expr"]
        for element in elements.values()
        for query in element["spec"]["data"]["spec"]["queries"]
    ]
    joined = "\n".join(exprs)
    for metric in (
        "sf2loki_pubsub_stream_up",
        "io_m7kni_exporter_collector_last_success_timestamp_seconds",
        "sf2loki_pubsub_stream_errors_total",
        "sf2loki_pubsub_reconnects_total",
        "sf2loki_pubsub_stream_stalls_total",
        "sf2loki_pubsub_decode_stalls_total",
    ):
        assert metric in joined, f"{metric} missing from sf2loki-connector-health.json"


def test_api_integration_limits_panels_preserve_org_and_filter_zero_max() -> None:
    dashboard = json.loads((_GRAFANA / "dashboards" / "sf2loki-api-integration.json").read_text())
    panels_by_id = {
        element["spec"]["id"]: element["spec"] for element in dashboard["spec"]["elements"].values()
    }
    min_expr = panels_by_id[304]["data"]["spec"]["queries"][0]["spec"]["query"]["spec"]["expr"]
    table_expr = panels_by_id[311]["data"]["spec"]["queries"][0]["spec"]["query"]["spec"]["expr"]

    assert "org" in _group_labels(min_expr, "min")
    assert {"limit_name", "org"} <= _group_labels(table_expr, "max")
    for expr in (min_expr, table_expr):
        assert re.search(r"sf2loki_salesforce_limit_max\{[^}]*\}\s*>\s*0", expr)
