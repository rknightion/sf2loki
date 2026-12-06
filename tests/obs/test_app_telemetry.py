"""Regression tests for OTLP metrics exported by the app."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest
from requests import PreparedRequest, Response, Session

from sf2loki import __version__
from sf2loki.app import App
from sf2loki.config import Config


async def test_app_exports_package_version(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, config_with: Callable[..., Config]
) -> None:
    exports: list[ExportMetricsServiceRequest] = []

    def capture(_session: Session, request: PreparedRequest, **_kwargs: object) -> Response:
        assert isinstance(request.body, bytes)
        exports.append(ExportMetricsServiceRequest.FromString(request.body))
        response = Response()
        response.status_code = 200
        return response

    monkeypatch.setattr(Session, "send", capture)
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_METRICS_COMPRESSION", "none")
    cfg = config_with(
        state={"file": {"path": tmp_path / "state.json"}},
        sources={
            "pubsub": {"enabled": False},
            "eventlog_objects": {"enabled": False},
            "eventlogfile": {"enabled": False},
        },
        service={
            "telemetry": {
                "enabled": True,
                "endpoint": "http://collector.example/v1/metrics",
                "auth": "none",
                "export_interval": "1h",
            },
        },
    )
    app = App.build(cfg)
    try:
        app._metrics.force_flush()
        resource_attrs_list = [
            {attr.key: attr.value.string_value for attr in resource.resource.attributes}
            for payload in exports
            for resource in payload.resource_metrics
        ]
        assert resource_attrs_list
        for attrs in resource_attrs_list:
            assert attrs.get("service.name") == "sf2loki"
            assert "service.version" not in attrs

        build_info_versions = [
            {attr.key: attr.value.string_value for attr in point.attributes}.get("version")
            for payload in exports
            for resource in payload.resource_metrics
            for scope in resource.scope_metrics
            for metric in scope.metrics
            if metric.name == "sf2loki_build_info"
            for point in metric.gauge.data_points
        ]
        assert build_info_versions == [__version__]
    finally:
        app._metrics.shutdown()
        await app._shutdown()
