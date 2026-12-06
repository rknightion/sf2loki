"""Opt-in OpenTelemetry tracing for coarse sf2loki operations.

Instrument cycles, stages and batches, not individual events. Source spans
may outlive a ``yield``, but never attach their context to the task: the
consumer runs in that same task while the generator is suspended. Use
explicit context for children and close the source iterator when stopping
early so that its open spans end. A queue separates source and sink traces;
correlate by resource and safe metadata rather than carrying context on rows.
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from opentelemetry.context import Context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import ParentBased, TraceIdRatioBased
from opentelemetry.trace import NoOpTracer, StatusCode, set_span_in_context

from sf2loki import __version__
from sf2loki.obs.resource import build_resource

if TYPE_CHECKING:
    from collections.abc import Generator, Mapping

    from opentelemetry.sdk.trace.export import SpanExporter
    from opentelemetry.trace import Span, Tracer
    from opentelemetry.util.types import Attributes

_NOOP_TRACER = NoOpTracer()
_ROOT_CONTEXT = Context()


def child_context(span: Span) -> Context | None:
    """Carry just a valid local parent (including a sampled-out parent)."""
    if span.get_span_context().is_valid:
        return set_span_in_context(span, _ROOT_CONTEXT)
    return None


def resolve_traces_endpoint(metrics_endpoint: str, traces_endpoint: str = "") -> str:
    """Return an explicit traces URL or derive its path from an exact metrics suffix.

    Call only when exporting traces. Fail rather than rely on SDK environment
    defaults or guess a route. Validation errors never include endpoint values.
    """
    endpoint = traces_endpoint or metrics_endpoint
    suffix = "/v1/metrics"
    try:
        parsed = urlsplit(endpoint)
        valid = (
            parsed.scheme in {"http", "https"}
            and bool(parsed.hostname)
            and parsed.username is None
            and not any(char.isspace() for char in endpoint)
            and "#" not in endpoint
            and (parsed.port is None or parsed.port > 0)
        )
        if valid:
            if traces_endpoint:
                return traces_endpoint
            if parsed.path.endswith(suffix) and "?" not in endpoint:
                return endpoint.removesuffix(suffix) + "/v1/traces"
    except ValueError:
        pass  # Do not expose URL parser errors, which can include the input.
    msg = (
        "set traces_endpoint to a full HTTP(S) URL without userinfo, "
        "or use an endpoint ending in /v1/metrics"
    )
    raise ValueError(msg)


class Tracing:
    """Own a private trace provider and its exporter; disabled by default.

    Pass a resolved full OTLP/HTTP endpoint and headers in production. An
    injected exporter replaces the HTTP exporter for offline use. Disabled
    instances do not build a resource, provider, exporter or background worker.
    """

    def __init__(
        self,
        *,
        enabled: bool = False,
        endpoint: str = "",
        headers: Mapping[str, str] | None = None,
        sample_ratio: float = 1.0,
        resource_attributes: Mapping[str, str] | None = None,
        version: str = __version__,
        exporter: SpanExporter | None = None,
    ) -> None:
        self._provider: TracerProvider | None = None
        if enabled:
            self.start(
                endpoint=endpoint,
                headers=headers,
                sample_ratio=sample_ratio,
                resource_attributes=resource_attributes,
                version=version,
                exporter=exporter,
            )

    def start(
        self,
        *,
        endpoint: str = "",
        headers: Mapping[str, str] | None = None,
        sample_ratio: float = 1.0,
        resource_attributes: Mapping[str, str] | None = None,
        version: str = __version__,
        exporter: SpanExporter | None = None,
    ) -> None:
        """Activate the shared handle once the application is ready to own it."""
        if self._provider is not None:
            raise RuntimeError("trace provider is already running")
        if not 0 <= sample_ratio <= 1:
            msg = "trace_sample_ratio must be between 0 and 1 inclusive"
            raise ValueError(msg)
        sampler = ParentBased(TraceIdRatioBased(sample_ratio))
        resource = build_resource(version, resource_attributes, include_service_version=True)
        if exporter is None:
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

            exporter = OTLPSpanExporter(
                endpoint=resolve_traces_endpoint("", endpoint), headers=headers
            )
        try:
            provider = TracerProvider(sampler=sampler, resource=resource, shutdown_on_exit=False)
            provider.add_span_processor(BatchSpanProcessor(exporter))
        except Exception:
            exporter.shutdown()
            raise
        self._provider = provider

    @property
    def active(self) -> bool:
        """Whether the handle owns an active SDK provider."""
        return self._provider is not None

    def tracer(self, name: str = "sf2loki") -> Tracer:
        """Get the raw SDK tracer without looking up or setting a global provider.

        Prefer :meth:`span` for instrumentation; the SDK's current-span
        helper attaches context and records exception details by default.
        """
        if self._provider is None:
            return _NOOP_TRACER
        return self._provider.get_tracer(name)

    @contextmanager
    def span(
        self, name: str, *, context: Context | None = None, attributes: Attributes = None
    ) -> Generator[Span]:
        """Time an operation without attaching context or recording raw exceptions.

        Supply only a fixed name and explicitly chosen metadata such as counts
        and status codes. Never use record data, user identities, URLs, or
        credentials in names, attributes, or events. An escaping exception
        sets a bare error status and propagates unchanged.

        Safe across an async generator's ``yield``: the span ends when its
        block exits, including on generator close, but is never made current.
        Pass ``set_span_in_context(parent)`` explicitly for each child span.
        Asynchronous queue hand-off starts a new trace; do not pass span
        context with the queued entries.
        """
        span = self.tracer().start_span(
            name,
            context=context if context is not None else _ROOT_CONTEXT,
            attributes=attributes,
            record_exception=False,
            set_status_on_exception=False,
        )
        try:
            yield span
        except Exception:
            span.set_status(StatusCode.ERROR)
            raise
        finally:
            span.end()

    def force_flush(self) -> bool:
        """Ask the SDK to flush ended spans; success is not a delivery receipt."""
        return self._provider is None or self._provider.force_flush()

    def shutdown(self) -> None:
        """Drain and close the provider after producers stop. Safe to call twice."""
        provider, self._provider = self._provider, None
        if provider is not None:
            provider.shutdown()
