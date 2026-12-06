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
