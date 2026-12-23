"""Label validation and rendering for Loki LogQL label sets."""

from __future__ import annotations

from collections.abc import Mapping

ALLOWED_LABELS: frozenset[str] = frozenset(
    {"job", "service_name", "source", "event_type", "sf_org_id", "environment", "org"}
)

# Per-entry identity labels set by the sources; a static operator override
# (sink.loki.labels) would be merged over every entry and collapse all stream
# separation, so these may never appear in the static label set.
RESERVED_STATIC_LABELS: frozenset[str] = frozenset({"source", "event_type"})

# OrgSource sets these additional identity labels per entry in multi-org mode.
MULTI_ORG_RESERVED_STATIC_LABELS: frozenset[str] = RESERVED_STATIC_LABELS | {
    "org",
    "sf_org_id",
    "environment",
}


class LabelGuardError(ValueError):
    """Raised when a label key is not in the allowed set."""


def guard_labels(
    labels: Mapping[str, str],
    allowed: frozenset[str] = ALLOWED_LABELS,
) -> None:
    """Fail fast if any key in *labels* is not in *allowed*.

    Raises :class:`LabelGuardError` listing all offending keys.
    """
    bad = sorted(k for k in labels if k not in allowed)
    if bad:
        raise LabelGuardError(f"Disallowed label keys: {', '.join(bad)}")


def guard_static_labels(
    labels: Mapping[str, str],
    allowed: frozenset[str] = ALLOWED_LABELS,
    reserved: frozenset[str] = RESERVED_STATIC_LABELS,
) -> None:
    """Validate operator-supplied static labels (``sink.loki.labels``).

    On top of :func:`guard_labels`, rejects the given per-entry identity keys:
    merged as static labels they would override every entry's own value and
    collapse stream separation.
    """
    guard_labels(labels, allowed)
    bad = sorted(k for k in labels if k in reserved)
    if bad:
        raise LabelGuardError(
            f"Reserved per-entry label keys cannot be set as static sink.loki.labels "
            f"(they would clobber every entry's own value): {', '.join(bad)}"
        )


def build_static_labels(
    *, environment: str, org_id: str, operator_labels: Mapping[str, str]
) -> dict[str, str]:
    """Deployment-wide stream labels applied to every emitted entry.

    Always sets ``job`` + ``service_name`` (so these streams surface under the
    sf2loki exporter in Grafana rather than as ``unknown_service``) and derives
    ``environment`` from the Salesforce ``environment`` toggle. Operator-supplied
    ``sink.loki.labels`` are merged last, so they win over these defaults (e.g. to
    point ``service_name`` at the monitored system or override ``environment``).
    All keys must be in :data:`ALLOWED_LABELS`; the per-entry identity keys in
    :data:`RESERVED_STATIC_LABELS` (``source``, ``event_type``) are rejected at
    startup by the sink's label guard.
    """
    return {
        "job": "sf2loki",
        "service_name": "sf2loki",
        "environment": environment,
        "sf_org_id": org_id,
        **operator_labels,
    }


def deployment_static_labels(operator_labels: Mapping[str, str]) -> dict[str, str]:
    """Deployment-wide labels for MULTI-org mode (``sf_org_id``/``environment`` are per-org).

    In multi-org mode each org's :class:`~sf2loki.sources.org_adapter.OrgSource`
    injects ``org`` + ``sf_org_id`` + ``environment`` per entry (they differ per
    org), so the shared pipeline sets only ``job``/``service_name`` plus the
    operator's ``sink.loki.labels``. (Single-org keeps :func:`build_static_labels`
    unchanged.)
    """
    return {"job": "sf2loki", "service_name": "sf2loki", **operator_labels}


def _escape_value(value: str) -> str:
    """Escape special characters in a Loki label value."""
    # Order matters: escape backslashes first, then quotes, then newlines.
    value = value.replace("\\", "\\\\")
    value = value.replace('"', '\\"')
    value = value.replace("\n", "\\n")
    return value


def render_labels(labels: Mapping[str, str]) -> str:
    """Render *labels* as a LogQL label set string.

    Keys are sorted ascending; values are escaped (backslash, double-quote,
    newline). An empty mapping renders as ``"{}"``.
    """
    if not labels:
        return "{}"
    pairs = ",".join(f'{k}="{_escape_value(v)}"' for k, v in sorted(labels.items()))
    return "{" + pairs + "}"
