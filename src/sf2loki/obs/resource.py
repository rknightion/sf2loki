"""Resource identity shared by the OpenTelemetry signals."""

from __future__ import annotations

from typing import TYPE_CHECKING

from opentelemetry.sdk.resources import Resource

if TYPE_CHECKING:
    from collections.abc import Mapping


def build_resource(
    version: str,
    resource_attributes: Mapping[str, str] | None = None,
    *,
    include_service_version: bool = True,
) -> Resource:
    """Build the service identity, allowing the same operator overrides for both signals.

    Metrics pass ``include_service_version=False`` so OTLP-to-Prometheus gateways
    cannot promote ``service.version`` to a per-series ``service_version`` label on
    every metric, which would mint a new series set on each upgrade. Build version
    remains queryable on ``sf2loki_build_info``. Traces keep ``service.version`` for
    per-span build attribution.
    """
    attrs = {"service.name": "sf2loki"}
    if include_service_version and version:
        attrs["service.version"] = version
    if resource_attributes is not None:
        attrs.update(resource_attributes)
    resource = Resource.create(attrs)
    if not include_service_version and "service.version" in resource.attributes:
        return Resource(
            {k: v for k, v in resource.attributes.items() if k != "service.version"},
            schema_url=resource.schema_url,
        )
    return resource
