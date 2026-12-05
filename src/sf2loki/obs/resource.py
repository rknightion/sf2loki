"""Resource identity shared by the OpenTelemetry signals."""

from __future__ import annotations

from typing import TYPE_CHECKING

from opentelemetry.sdk.resources import Resource

if TYPE_CHECKING:
    from collections.abc import Mapping


def build_resource(version: str, resource_attributes: Mapping[str, str] | None = None) -> Resource:
    """Build the service identity, allowing the same operator overrides for both signals."""
    attrs = {"service.name": "sf2loki", "service.version": version}
    if resource_attributes is not None:
        attrs.update(resource_attributes)
    return Resource.create(attrs)
