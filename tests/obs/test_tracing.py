"""OTel tracing contracts without a network exporter."""

from collections.abc import AsyncGenerator
from threading import enumerate as active_threads

import pytest
from opentelemetry.sdk.trace.export import SpanExportResult
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import (
    StatusCode,
    get_current_span,
    get_tracer_provider,
    set_span_in_context,
)

from sf2loki.config import TelemetryConfig
from sf2loki.obs.metrics import Metrics
from sf2loki.obs.tracing import Tracing, resolve_traces_endpoint


@pytest.mark.parametrize(
    ("metrics_endpoint", "traces_endpoint", "expected"),
    [
        (
            "https://collector.example/otlp/v1/metrics",
            "",
            "https://collector.example/otlp/v1/traces",
        ),
        ("http://collector.example:4318/v1/metrics", "", "http://collector.example:4318/v1/traces"),
        (
            "https://collector.example/otlp/v1/metrics",
            "https://collector.example/custom-traces",
            "https://collector.example/custom-traces",
        ),
        ("https://collector.example/metrics", "", None),
        ("", "", None),
        ("https://collector.example/?next=/v1/metrics", "", None),
        ("https://collector.example/v1/metrics?option=on", "", None),
        ("", "https://synthetic-user@collector.example/v1/traces", None),
    ],
)
def test_resolve_traces_endpoint(
    metrics_endpoint: str, traces_endpoint: str, expected: str | None
) -> None:
    if expected is None:
        with pytest.raises(ValueError, match="traces_endpoint") as caught:
            resolve_traces_endpoint(metrics_endpoint, traces_endpoint)
        assert "collector.example" not in str(caught.value)
    else:
        assert resolve_traces_endpoint(metrics_endpoint, traces_endpoint) == expected


def test_tracing_exports_with_the_metrics_resource() -> None:
    global_provider = get_tracer_provider()
    resource_attrs = {"deployment.environment.name": "test", "service.name": "test-connector"}
    metrics = Metrics(
        version="test-version", telemetry=TelemetryConfig(resource_attributes=resource_attrs)
    )
    exporter = InMemorySpanExporter()
    tracing = Tracing(
        enabled=True, version="test-version", resource_attributes=resource_attrs, exporter=exporter
    )
    try:
        span = tracing.tracer().start_span("elf.poll_cycle", attributes={"event_type_count": 2})
        span.end()
        assert tracing.force_flush()
        (finished,) = exporter.get_finished_spans()
        assert finished.name == "elf.poll_cycle"
        assert finished.attributes == {"event_type_count": 2}
        assert finished.resource.attributes["service.version"] == "test-version"
        assert finished.resource.attributes["service.name"] == "test-connector"
        metrics_data = metrics._in_memory.get_metrics_data()
        assert metrics_data is not None
        (resource_metrics,) = metrics_data.resource_metrics
        assert "service.version" not in resource_metrics.resource.attributes
        trace_attrs_without_version = {
            k: v for k, v in finished.resource.attributes.items() if k != "service.version"
        }
        assert trace_attrs_without_version == dict(resource_metrics.resource.attributes)
        assert get_tracer_provider() is global_provider
        tracing.tracer().start_span("loki.push").end()
        tracing.shutdown()
        assert [span.name for span in exporter.get_finished_spans()] == [
            "elf.poll_cycle",
            "loki.push",
        ]
        assert exporter.export((finished,)) is SpanExportResult.FAILURE
    finally:
        tracing.shutdown()
        metrics.shutdown()


def test_metrics_resource_strips_service_version_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OTEL_RESOURCE_ATTRIBUTES", "service.version=env-version,custom.env=1")
    resource_attrs = {"service.version": "override-version", "deployment.environment.name": "test"}
    metrics = Metrics(
        version="test-version", telemetry=TelemetryConfig(resource_attributes=resource_attrs)
    )
    exporter = InMemorySpanExporter()
    tracing = Tracing(
        enabled=True, version="test-version", resource_attributes=resource_attrs, exporter=exporter
    )
    try:
        tracing.tracer().start_span("loki.push").end()
        assert tracing.force_flush()
        (finished,) = exporter.get_finished_spans()
        assert finished.resource.attributes["service.version"] == "override-version"
        assert finished.resource.attributes["custom.env"] == "1"

        metrics_data = metrics._in_memory.get_metrics_data()
        assert metrics_data is not None
        (resource_metrics,) = metrics_data.resource_metrics
        assert "service.version" not in resource_metrics.resource.attributes
        assert resource_metrics.resource.attributes["custom.env"] == "1"
        assert resource_metrics.resource.attributes["deployment.environment.name"] == "test"
    finally:
        tracing.shutdown()
        metrics.shutdown()


async def test_source_span_does_not_leak_context_or_exception_details() -> None:
    exporter = InMemorySpanExporter()
    tracing = Tracing(enabled=True, exporter=exporter)
    ambient = get_current_span()
    private_details = "synthetic-record synthetic-user https://collector.example synthetic-token"

    async def poll() -> AsyncGenerator[str]:
        with tracing.span("elf.poll_cycle") as cycle:
            parent = set_span_in_context(cycle)
            with tracing.span("elf.download", context=parent):
                yield private_details
            with tracing.span("elf.parse", context=parent):
                raise RuntimeError(private_details)

    iterator = poll()
    try:
        assert await anext(iterator) == private_details
        assert get_current_span() is ambient
        with pytest.raises(RuntimeError, match="synthetic-record"):
            await anext(iterator)
        assert get_current_span() is ambient
        assert tracing.force_flush()
        spans = {span.name: span for span in exporter.get_finished_spans()}
        assert set(spans) == {"elf.poll_cycle", "elf.download", "elf.parse"}
        for name in ("elf.download", "elf.parse"):
            assert spans[name].parent == spans["elf.poll_cycle"].context
        assert spans["elf.download"].status.status_code is StatusCode.UNSET
        for name in ("elf.poll_cycle", "elf.parse"):
            assert spans[name].status.status_code is StatusCode.ERROR
            assert spans[name].status.description is None
        for span in spans.values():
            assert not span.events  # No exception message, traceback or record data.
            assert not span.attributes
    finally:
        await iterator.aclose()
        tracing.shutdown()


def test_disabled_tracing_is_inert() -> None:
    existing_threads = set(active_threads())
    exporter = InMemorySpanExporter()
    default = Tracing()
    disabled = Tracing(enabled=False, exporter=exporter)
    try:
        for tracing in (default, disabled):
            span = tracing.tracer().start_span("elf.poll_cycle")
            assert not span.is_recording()
            span.end()
            assert tracing.force_flush()
        assert not exporter.get_finished_spans()
        assert set(active_threads()) <= existing_threads
    finally:
        disabled.shutdown()
        default.shutdown()


def test_zero_sample_ratio_drops_the_trace() -> None:
    exporter = InMemorySpanExporter()
    tracing = Tracing(enabled=True, sample_ratio=0, exporter=exporter)
    try:
        with (
            tracing.span("elf.poll_cycle") as root,
            tracing.span("elf.download", context=set_span_in_context(root)),
        ):
            pass
        assert tracing.force_flush()
        assert not exporter.get_finished_spans()
    finally:
        tracing.shutdown()
