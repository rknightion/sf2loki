"""`sf2loki doctor`: live end-to-end preflight diagnostics.

Runs a sequenced preflight with a Loki test write and a conditional bare probe:
config, auth, Salesforce permissions/entitlements, Pub/Sub reachability, the
Loki write path, and the state directory — and prints a PASS/WARN/FAIL table
so first-run problems surface in one command instead of one at a time at
runtime.

All checks need valid config. An auth failure skips only that org's
Salesforce probes; independent local and deployment checks still run.
"""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import importlib.util
import json
import os
import stat
import sys
import tempfile
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import httpx

from sf2loki._kubernetes import k8s_status, open_k8s_api
from sf2loki.app import App, without_telemetry
from sf2loki.auth.jwt_auth import AccessToken, AuthError, TokenProvider
from sf2loki.config import (
    EVENT_TYPE_WILDCARD,
    LEASE_PROBE_PREFIX,
    STATE_PROBE_SUFFIX,
    ArchiveConfig,
    Config,
    ConfigError,
    ConfigMapStateConfig,
    EventLogObjectConfig,
    FileLeaseConfig,
    FileStateConfig,
    K8sLeaseConfig,
    LokiConfig,
    OrgConfig,
    PubSubConfig,
    PubSubManagedSubscription,
    SalesforceConfig,
    SourcesConfig,
    StateConfig,
    TransformRule,
    as_single_org_view,
    load,
    resolve_loki_routes,
    select_org,
    telemetry_headers,
)
from sf2loki.coordinate._object_lease import _AccessDenied, _Adapter, _Conflict
from sf2loki.coordinate.gcs_lease import _gcs_client, _GcsAdapter
from sf2loki.coordinate.s3_lease import _s3_client, _S3Adapter
from sf2loki.deadletter import ReplayScope, check_spool
from sf2loki.http_timeout import HTTP_TIMEOUT
from sf2loki.model import Batch, CheckpointToken, LogEntry
from sf2loki.obs.logging import redact_url_userinfo, url_userinfo_warnings
from sf2loki.obs.metrics import Metrics
from sf2loki.salesforce.apexlog_client import ApexLogClient, ApexLogError
from sf2loki.salesforce.eventlogfile_client import EventLogFileClient, EventLogFileError
from sf2loki.salesforce.limits_client import LimitsClient, LimitsError
from sf2loki.salesforce.metadata_client import MetadataClient
from sf2loki.salesforce.pubsub_client import PubSubClient
from sf2loki.salesforce.soql_client import SoqlClient, SoqlError, escape_soql_string
from sf2loki.sinks.archive import build_archive
from sf2loki.sinks.base import PermanentSinkError, RetryableSinkError
from sf2loki.sinks.loki.labels import build_static_labels, deployment_static_labels
from sf2loki.sinks.loki.sink import LokiSink
from sf2loki.sources.eventlog_objects_source import select_clause
from sf2loki.sources.pubsub_source import TOPIC_WILDCARD, filter_topics
from sf2loki.state import build_store
from sf2loki.state._object_store import StateObjectCorruptError
from sf2loki.state.configmap_store import _DATA_KEY as _CONFIGMAP_DATA_KEY
from sf2loki.state.configmap_store import _WRITE_ID_ANNOTATION as _CONFIGMAP_WRITE_ID_ANNOTATION
from sf2loki.state.configmap_store import _decode_config_map_data, _encode_document
from sf2loki.transforms import unsalted_hash_warnings

if TYPE_CHECKING:
    from sf2loki.sinks.archive.s3_archive import ClientFactory

_STATE_OBJECT_PROBE_KEY = "doctor"

# WARN threshold for the "limits" check: DailyApiRequests remaining/max ratio.
_LOW_LIMIT_RATIO = 0.2

CheckStatus = Literal["PASS", "WARN", "FAIL", "SKIP"]


@dataclass(frozen=True, slots=True)
class CheckResult:
    """One row of the doctor table."""

    name: str
    status: CheckStatus
    detail: str
    org: str = ""


# ---------------------------------------------------------------------------
# Check 1: config
# ---------------------------------------------------------------------------


async def _check_config(config_path: Path | None) -> tuple[Config | None, CheckResult]:
    """Load the config and validate wiring via ``App.build`` (no network calls).

    Returns ``(None, FAIL result)`` on any problem — callers must then SKIP
    every remaining check (they all need a valid ``Config``).
    """
    try:
        cfg = load(config_path)
    except ConfigError as exc:
        return None, CheckResult("config", "FAIL", str(exc))

    # The original config stays intact for the explicit metrics and traces probes.
    try:
        app = App.build(without_telemetry(cfg))
    # Wiring failures belong to the config report, not an escaped exception.
    except Exception as exc:  # noqa: BLE001
        return None, CheckResult("config", "FAIL", str(exc))
    # App.build() only constructs objects (httpx clients, a lazily-connected
    # PubSubClient, ...) to validate wiring — close what it opened immediately
    # since this App instance is never run.
    await app._shutdown()
    return cfg, CheckResult("config", "PASS", "configuration and wiring valid")


# ---------------------------------------------------------------------------
# Check 2: auth
# ---------------------------------------------------------------------------


def _auth_failure_hint(auth_mode: str, login_url: str, message: str) -> str:
    """Best-effort likely-cause hint appended to an auth FAIL detail."""
    if auth_mode == "client_credentials" and login_url in (
        "https://login.salesforce.com",
        "https://test.salesforce.com",
    ):
        return (
            "client_credentials requires the org's My Domain token endpoint; set "
            "salesforce.login_url to e.g. https://yourorg.my.salesforce.com"
        )
    if auth_mode == "jwt_bearer" and "invalid_grant" in message:
        return (
            "invalid_grant usually means the integration user is not pre-authorised "
            "on the External Client App's Policies tab, or the certificate does not "
            "match the private key"
        )
    return ""


async def _check_auth(
    sf: SalesforceConfig, tokens: TokenProvider
) -> tuple[AccessToken | None, str | None, CheckResult]:
    """Mint a token and resolve the org id; report the flow, instance, and org."""
    try:
        tok = await tokens.token()
        org_id = sf.org_id or await tokens.org_id()
    except AuthError as exc:
        hint = _auth_failure_hint(sf.auth_mode, sf.login_url, str(exc))
        detail = f"{exc} — {hint}" if hint else str(exc)
        return None, None, CheckResult("auth", "FAIL", detail)

    detail = f"flow={sf.auth_mode} instance_url={tok.instance_url} org_id={org_id}"
    return tok, org_id, CheckResult("auth", "PASS", detail)


# ---------------------------------------------------------------------------
# Check 3: permissions
# ---------------------------------------------------------------------------


def _eventlog_object_probe_query(obj: EventLogObjectConfig) -> str:
    """Build a 1-row SOQL probe covering configured ``fields`` and ``level_field``."""
    if obj.fields:
        return f"SELECT {select_clause(obj)} FROM {obj.name} LIMIT 1"
    if obj.level_field is not None:
        key_field = "EventIdentifier" if obj.big_object else "Id"
        fields = (
            key_field
            if obj.level_field.lower() == key_field.lower()
            else f"{key_field}, {obj.level_field}"
        )
        return f"SELECT {fields} FROM {obj.name} LIMIT 1"
    return f"SELECT Id FROM {obj.name} LIMIT 1"


async def _check_permissions(
    cfg: Config,
    sf: SalesforceConfig,
    tok: AccessToken,
    http_client: httpx.AsyncClient,
    tokens: TokenProvider,
    metrics: Metrics,
) -> CheckResult:
    """Check EventLogFile and stored object access when their sources are enabled."""
    detail = "EventLogFile source disabled"
    if cfg.sources.eventlogfile.enabled:
        url = f"{tok.instance_url}/services/data/v{sf.api_version}/sobjects/EventLogFile/describe"
        try:
            resp = await http_client.get(url, headers={"Authorization": f"Bearer {tok.value}"})
        except httpx.HTTPError as exc:
            return CheckResult(
                "permissions", "FAIL", f"EventLogFile describe request failed: {exc}"
            )

        if resp.status_code == 403:
            return CheckResult(
                "permissions",
                "FAIL",
                "HTTP 403 describing EventLogFile — the integration user likely lacks the "
                f"'View Event Log Files' permission: {resp.text}",
            )
        if not resp.is_success:
            return CheckResult(
                "permissions",
                "FAIL",
                f"EventLogFile describe failed: HTTP {resp.status_code} — {resp.text}",
            )

        detail = "EventLogFile describe OK (View Event Log Files granted)"
    eventlog_objects = cfg.sources.eventlog_objects
    if eventlog_objects.enabled and eventlog_objects.objects:
        probe_objects = [
            eventlog_objects.objects[0],
            *(o for o in eventlog_objects.objects[1:] if o.fields or o.level_field),
        ]
        soql = SoqlClient(sf, tokens, http_client, metrics=metrics)
        for obj in probe_objects:
            try:
                async for _ in soql.query(_eventlog_object_probe_query(obj)):
                    pass
            except SoqlError as exc:
                return CheckResult("permissions", "FAIL", f"SOQL probe of {obj.name} failed: {exc}")
        probed = ", ".join(obj.name for obj in probe_objects)
        detail += f"; SOQL probe of {probed} OK"
    return CheckResult("permissions", "PASS", detail)


# ---------------------------------------------------------------------------
# Check 4: pubsub
# ---------------------------------------------------------------------------


async def _check_pubsub_wildcard(cfg: PubSubConfig, metadata: MetadataClient) -> CheckResult:
    """Report metadata candidates filtered by globs, not subscription capability."""
    detail = "wildcard - topics resolved at runtime, per-topic reachability not probed"
    try:
        discovered = await metadata.list_event_stream_topics()
    except httpx.HTTPStatusError as exc:
        detail += f"; describeGlobal discovery failed (HTTP {exc.response.status_code})"
    except Exception as exc:  # noqa: BLE001  # Advisory; keep later probes running.
        detail += f"; describeGlobal discovery failed ({type(exc).__name__})"
    else:
        kept = set(filter_topics(cfg, discovered))
        excluded = [
            f"{topic.removeprefix('/event/')}Store"
            for topic in discovered
            if topic.endswith("Event") and topic not in kept
        ]
        if excluded:
            detail += f"; EventStore twins excluded by include/exclude: {', '.join(excluded)}"
    return CheckResult("pubsub", "WARN", detail)


def _format_topic_error(exc: Exception) -> str:
    """Render a gRPC error's code+details when available, else str(exc)."""
    code = getattr(exc, "code", None)
    details = getattr(exc, "details", None)
    if callable(code) and callable(details):
        return f"{code()}: {details()}"
    return str(exc)


async def _check_pubsub_managed(sub: PubSubManagedSubscription, tooling: SoqlClient) -> CheckResult:
    """Check that a configured managed subscription exists, runs and names its topic.

    Reading ManagedEventSubscription needs View Setup and Configuration, which
    the integration user may lack; that is reported as WARN (unverified), not
    FAIL. A missing record, a state other than RUN or a different topicName
    is a FAIL, because the stream cannot deliver the configured topic.
    """
    name = f"pubsub-managed:{sub.topic}"
    where = (
        f"DeveloperName = '{escape_soql_string(sub.developer_name)}'"
        if sub.developer_name is not None
        else f"Id = '{escape_soql_string(sub.subscription_id or '')}'"
    )
    # Selecting Metadata on a Tooling object is only allowed for a single row.
    soql = f"SELECT Id, DeveloperName, Metadata FROM ManagedEventSubscription WHERE {where} LIMIT 1"
    try:
        records = [record async for record in tooling.query(soql)]
    except SoqlError as exc:
        return CheckResult(
            name,
            "WARN",
            f"could not read managed subscription {sub.name} ({exc}); querying "
            "ManagedEventSubscription needs View Setup and Configuration",
        )
    create = (
        f"create a ManagedEventSubscription {sub.name} with topicName {sub.topic} and "
        "state RUN (Tooling or Metadata API, Customize Application)"
    )
    if not records:
        return CheckResult(name, "FAIL", f"managed subscription {sub.name} not found; {create}")
    meta = records[0].get("Metadata")
    if not isinstance(meta, dict):
        return CheckResult(
            name, "WARN", f"managed subscription {sub.name} found but its Metadata was not returned"
        )
    state = meta.get("state")
    topic = meta.get("topicName")
    if topic != sub.topic:
        return CheckResult(
            name,
            "FAIL",
            f"managed subscription {sub.name} delivers topicName {topic}, not {sub.topic}",
        )
    if state != "RUN":
        return CheckResult(
            name,
            "FAIL",
            f"managed subscription {sub.name} is in state {state}; set it to RUN "
            "(STOP also clears its committed replay ids)",
        )
    return CheckResult(name, "PASS", f"managed subscription {sub.name} is running")


async def _check_pubsub(
    cfg: PubSubConfig,
    tokens: TokenProvider,
    metrics: Metrics,
    metadata: MetadataClient,
    tooling: SoqlClient | None = None,
) -> list[CheckResult]:
    """Probe explicit topics via GetTopic and report wildcard candidates separately.

    With *tooling*, each managed subscription's record is checked as well.
    """
    if not cfg.enabled:
        return [CheckResult("pubsub", "SKIP", "pubsub source disabled")]
    if not cfg.topics:
        return [CheckResult("pubsub", "SKIP", "no topics configured")]

    results: list[CheckResult] = []
    if TOPIC_WILDCARD in cfg.topics:
        results.append(await _check_pubsub_wildcard(cfg, metadata))
    topics = filter_topics(cfg, cfg.topics)
    if not topics:
        return results or [
            CheckResult("pubsub", "WARN", "no topics survived the include/exclude filters")
        ]

    client = PubSubClient(cfg, tokens, metrics=metrics)
    try:
        for topic in topics:
            try:
                probe = await client.get_topic(topic)
            # One failed topic must not prevent diagnostics for the remaining topics.
            except Exception as exc:  # noqa: BLE001
                results.append(CheckResult(f"pubsub:{topic}", "FAIL", _format_topic_error(exc)))
                continue
            if probe.can_subscribe:
                results.append(CheckResult(f"pubsub:{topic}", "PASS", "topic reachable"))
            else:
                results.append(
                    CheckResult(
                        f"pubsub:{topic}",
                        "FAIL",
                        "topic exists but can_subscribe=false; check the integration user's "
                        "subscribe permissions, including Read access for platform events",
                    )
                )
    finally:
        await client.aclose()
    if tooling is not None:
        for sub in cfg.managed_subscriptions:
            results.append(await _check_pubsub_managed(sub, tooling))
    return results


# ---------------------------------------------------------------------------
# Check 5: entitlement
# ---------------------------------------------------------------------------


async def _check_entitlement(
    cfg: Config,
    sf: SalesforceConfig,
    tokens: TokenProvider,
    http_client: httpx.AsyncClient,
    metrics: Metrics,
) -> CheckResult:
    """Warn about missing explicit EventTypes or an empty wildcard discovery."""
    elf_cfg = cfg.sources.eventlogfile
    if not elf_cfg.enabled:
        return CheckResult("entitlement", "SKIP", "eventlogfile source disabled")

    client = EventLogFileClient(sf, tokens, http_client, metrics=metrics)
    try:
        produced = await client.list_event_types(elf_cfg.interval)
    except EventLogFileError as exc:
        return CheckResult("entitlement", "FAIL", f"EventType discovery failed: {exc}")

    explicit = [t.name for t in elf_cfg.event_types if t.name != EVENT_TYPE_WILDCARD]
    missing = [name for name in explicit if name not in produced]
    detail = f"org produces {len(produced)} {elf_cfg.interval} EventType(s) total"
    if missing:
        detail += (
            f"; no {elf_cfg.interval} files found for {', '.join(missing)} — check Event "
            "Monitoring entitlement or the type name"
        )
    if not produced and any(t.name == EVENT_TYPE_WILDCARD for t in elf_cfg.event_types):
        detail += "; files may not have arrived yet; check Event Monitoring entitlement"
        if elf_cfg.interval == "Hourly":
            detail += (
                "; check the hourly opt-in in Salesforce Setup or set interval: Daily "
                "if the org only produces Daily files"
            )
        return CheckResult("entitlement", "WARN", detail)
    return CheckResult("entitlement", "WARN" if missing else "PASS", detail)


# ---------------------------------------------------------------------------
# Check 5b: traceflags (apexlog prerequisite)
# ---------------------------------------------------------------------------


async def _check_traceflags(
    cfg: Config,
    sf: SalesforceConfig,
    tokens: TokenProvider,
    http_client: httpx.AsyncClient,
    metrics: Metrics,
) -> CheckResult:
    """Warn when apexlog is enabled but no active TraceFlags exist (no logs will flow)."""
    if not cfg.sources.apexlog.enabled:
        return CheckResult("traceflags", "SKIP", "apexlog source disabled")
    client = ApexLogClient(sf, tokens, http_client, metrics=metrics)
    try:
        active = await client.count_active_traceflags()
    except ApexLogError as exc:
        return CheckResult("traceflags", "WARN", f"could not query TraceFlags: {exc}")
    if active == 0:
        return CheckResult(
            "traceflags",
            "WARN",
            "apexlog enabled but no active TraceFlags — no ApexLog rows will be generated. "
            "Enable debug logging for the target user(s) via `sf debug` or Setup -> Debug Logs.",
        )
    return CheckResult("traceflags", "PASS", f"{active} active TraceFlag(s)")


# ---------------------------------------------------------------------------
# Check 6: loki
# ---------------------------------------------------------------------------


def _sources_emit_structured_metadata(sources: SourcesConfig) -> bool:
    """Whether these source settings can send entries with structured metadata."""
    return (
        any(t.structured_metadata_fields for t in sources.eventlogfile.event_types)
        # The shared shaper always adds level. ApexLog adds its own metadata too.
        or sources.pubsub.enabled
        or sources.eventlog_objects.enabled
        or sources.eventlogfile.enabled
        or sources.apexlog.enabled
    )


async def _loki_rejection(sink: LokiSink, entry: LogEntry, exc: PermanentSinkError) -> CheckResult:
    if exc.reason != "bad_request" or not entry.structured_metadata:
        return CheckResult("loki", "FAIL", str(exc))

    try:
        await sink.push(Batch(entries=[replace(entry, structured_metadata={})]))
    except PermanentSinkError, RetryableSinkError:
        # The bare probe failed too, so we cannot isolate structured metadata.
        return CheckResult("loki", "FAIL", str(exc))

    return CheckResult(
        "loki",
        "FAIL",
        "Loki accepted a bare line but rejected structured metadata (HTTP 400). "
        "Check that the backend uses schema v13 with TSDB and allows structured metadata "
        "(allow_structured_metadata: true). Enabled sources can send built-in metadata "
        "even when structured_metadata_fields is empty.",
    )


async def _check_loki(
    cfg: LokiConfig, labels: dict[str, str], *, include_metadata: bool, org: str | None = None
) -> CheckResult:
    """Push a synthetic line using the resolved Loki destination and credentials."""
    loki_http = httpx.AsyncClient(timeout=HTTP_TIMEOUT)
    try:
        sink = LokiSink(cfg, loki_http, metrics=Metrics(), org=org)
        now = datetime.now(UTC)
        entry = LogEntry(
            timestamp=now,
            labels={**labels, "source": "sf2loki-doctor"},
            line=json.dumps({"msg": "sf2loki doctor test write", "ts": now.isoformat()}),
            structured_metadata={"sf2loki_doctor": "1"} if include_metadata else {},
            checkpoint=CheckpointToken(key="doctor", value="doctor"),
        )
        batch = Batch(entries=[entry])
        t0 = time.monotonic()
        try:
            await sink.push(batch)
        except RetryableSinkError as exc:
            hint = ""
            if "401" in str(exc) or "403" in str(exc):
                tenant_field = "the resolved tenant_id" if org else "sink.loki.tenant_id"
                hint = (
                    f" — check that {tenant_field} (the numeric Loki 'User' id from "
                    "Cloud Portal → your stack → Loki → Details) matches the stack the "
                    "auth_token was issued for, and that the token has the logs:write scope"
                )
            return CheckResult("loki", "FAIL", f"{exc}{hint}")
        except PermanentSinkError as exc:
            return await _loki_rejection(sink, entry, exc)
        latency_ms = (time.monotonic() - t0) * 1000
        return CheckResult("loki", "PASS", f"pushed 1 test line in {latency_ms:.0f}ms")
    finally:
        await loki_http.aclose()


# ---------------------------------------------------------------------------
# Check 6b: transforms (issue #67)
# ---------------------------------------------------------------------------


def _check_labels(cfg: Config) -> CheckResult:
    """Check the selected org's EventLogFile label config without reading any rows."""
    elf = cfg.sources.eventlogfile
    if not elf.enabled:
        return CheckResult("labels", "SKIP", "EventLogFile source disabled")
    columns = {column for event in elf.event_types for column in event.labels}
    if not columns:
        return CheckResult("labels", "PASS", "no EventLogFile columns promoted")
    limit = cfg.sources.label_value_limit
    hints = {"ID", "USER", "SESSION", "IP", "URI", "URL", "UUID", "GUID"}
    risky = sorted(column for column in columns if hints.intersection(column.upper().split("_")))
    cap = f"sources.label_value_limit: {limit}"
    if risky:
        return CheckResult(
            "labels",
            "WARN",
            f"likely high-cardinality columns: {', '.join(risky)}; {cap}. "
            "Prefer structured metadata.",
        )
    if limit == 0:
        return CheckResult("labels", "WARN", f"{cap}; the cardinality safeguard is disabled")
    return CheckResult("labels", "PASS", f"no suspicious promoted EventLogFile columns; {cap}")


def _check_transforms(cfg: Config) -> CheckResult:
    """Warn when any configured ``hash`` transform rule would run unsalted.

    Gathers every source's ``transforms`` list (each source config carries
    its own) and checks them against the org's
    ``sources.transform_salt`` via :func:`sf2loki.transforms.unsalted_hash_warnings`
    — the same helper ``app.py``'s startup/``--check`` path calls.
    """
    salt = cfg.sources.transform_salt.get_secret_value() if cfg.sources.transform_salt else ""
    rules: list[TransformRule] = [
        *cfg.sources.pubsub.transforms,
        *cfg.sources.eventlog_objects.transforms,
        *cfg.sources.eventlogfile.transforms,
        *cfg.sources.apexlog.transforms,
    ]
    warnings = unsalted_hash_warnings(rules, salt)
    if warnings:
        return CheckResult("transforms", "WARN", "; ".join(warnings))
    if not any(rule.action == "hash" for rule in rules):
        return CheckResult("transforms", "SKIP", "no hash transform rules configured")
    return CheckResult("transforms", "PASS", "all configured hash transform rules are salted")


# ---------------------------------------------------------------------------
# Check 6c: telemetry
# ---------------------------------------------------------------------------


async def _check_telemetry(cfg: Config) -> CheckResult:
    """No-op OTLP/HTTP metrics POST when telemetry is enabled.

    An empty ``ExportMetricsServiceRequest`` protobuf message serializes to
    zero bytes, so POSTing an empty body with the OTLP content-type exercises
    endpoint reachability and auth — without emitting any real metric data or
    needing the protobuf/OTel SDK on this path. Mirrors the Loki test-write
    check's shape; the "write" here is a valid empty export every OTLP/HTTP
    receiver accepts as a no-op.
    """
    telemetry = cfg.service.telemetry
    if not telemetry.enabled:
        return CheckResult("telemetry", "SKIP", "service.telemetry.enabled is false")
    if not telemetry.endpoint:
        return CheckResult(
            "telemetry", "FAIL", "service.telemetry.enabled is true but endpoint is empty"
        )

    endpoint = redact_url_userinfo(telemetry.endpoint)
    # Transport errors and response bodies can echo credentials. Only include
    # their raw text when the configured endpoint did not need redacting.
    show_raw_detail = endpoint == telemetry.endpoint
    headers = telemetry_headers(telemetry, cfg.sink.loki)
    headers.setdefault("Content-Type", "application/x-protobuf")
    otlp_http = httpx.AsyncClient(timeout=HTTP_TIMEOUT)
    try:
        try:
            resp = await otlp_http.post(telemetry.endpoint, content=b"", headers=headers)
        except httpx.HTTPError as exc:
            detail = str(exc) if show_raw_detail else type(exc).__name__
            return CheckResult(
                "telemetry", "FAIL", f"OTLP endpoint {endpoint} unreachable: {detail}"
            )
    finally:
        await otlp_http.aclose()

    if resp.status_code in (401, 403):
        response_detail = f": {resp.text}" if show_raw_detail else ""
        return CheckResult(
            "telemetry",
            "FAIL",
            f"OTLP endpoint {endpoint} returned HTTP {resp.status_code} — check "
            "service.telemetry.basic_auth_user/basic_auth_token (defaults to the Loki "
            "sink's tenant_id/auth_token — a common mistake is the OTLP instance id vs "
            f"the Loki tenant id){response_detail}",
        )
    if not resp.is_success:
        response_detail = f" — {resp.text}" if show_raw_detail else ""
        return CheckResult(
            "telemetry",
            "FAIL",
            f"OTLP endpoint {endpoint} rejected an empty test export: "
            f"HTTP {resp.status_code}{response_detail}",
        )
    return CheckResult("telemetry", "PASS", f"OTLP endpoint {endpoint} reachable and authorized")


async def _check_traces(cfg: Config) -> CheckResult:
    """Probe the OTLP trace route without sending spans or printing request details."""
    telemetry = cfg.service.telemetry
    try:
        endpoint = telemetry.resolved_traces_endpoint()
    except ConfigError as exc:
        return CheckResult("traces", "FAIL", str(exc))
    if not endpoint:
        return CheckResult("traces", "SKIP", "service.telemetry.traces_enabled is false")

    headers = {
        key.lower(): value for key, value in telemetry_headers(telemetry, cfg.sink.loki).items()
    }
    headers["content-type"] = "application/x-protobuf"
    try:
        async with httpx.AsyncClient(timeout=HTTP_TIMEOUT) as client:
            response = await client.post(endpoint, content=b"", headers=headers)
    except httpx.HTTPError, httpx.InvalidURL:
        return CheckResult("traces", "FAIL", "OTLP traces endpoint unreachable")

    status = response.status_code
    if status in (401, 403):
        return CheckResult(
            "traces",
            "FAIL",
            f"OTLP traces auth rejected (HTTP {status}); check service.telemetry credentials "
            "and the credential's permission to write traces",
        )
    if not response.is_success:
        return CheckResult("traces", "FAIL", f"OTLP traces endpoint returned HTTP {status}")
    return CheckResult("traces", "PASS", "OTLP traces endpoint reachable and authorised")


# ---------------------------------------------------------------------------
# Check 7: state
# ---------------------------------------------------------------------------


async def _check_state(cfg: Config) -> CheckResult:
    """Dispatch on ``state.store``: probe whichever backend is actually configured.

    Fixes the "doctor validates a state dir the deployment doesn't use" gap
    (issue #59) — the file-backend check ran unconditionally even for s3/gcs
    deployments, which never touch that local directory.
    """
    if cfg.state.store == "file":
        return _check_state_file(cfg.state.file, exclusive_lock=cfg.coordinate.type == "noop")
    if cfg.state.store == "configmap":
        return await _check_state_configmap(cfg.state.configmap)
    return await _check_state_object(cfg.state)


def _probe_local_directory(directory: Path, *, lock: bool = False) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    # Create a fresh file atomically. A fixed name might be a configured path
    # or already in use by another doctor run.
    fd, probe_path = tempfile.mkstemp(prefix=".sf2loki-doctor-probe-", dir=directory)
    try:
        os.write(fd, b"sf2loki doctor probe")
        os.fsync(fd)
        if lock:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        try:
            os.close(fd)  # releases the probe lock, if taken
        finally:
            with contextlib.suppress(OSError):
                Path(probe_path).unlink()


_FILE_PROBE_ACCESS: dict[Literal["read", "write", "read_write"], tuple[int, str]] = {
    "read": (os.O_RDONLY, "readable"),
    "write": (os.O_WRONLY | os.O_APPEND, "writable"),
    "read_write": (os.O_RDWR, "readable and writable"),
}


def _probe_existing_file(
    path: Path, *, access: Literal["read", "write", "read_write"] = "read"
) -> str:
    """Check access to a regular file without reading, writing or locking it."""
    flags, mode = _FILE_PROBE_ACCESS[access]
    try:
        if not stat.S_ISREG(path.stat().st_mode):
            raise OSError("not a regular file")
        # Do not block opening a FIFO if the path changed after stat().
        fd = os.open(path, flags | os.O_NONBLOCK)
    except FileNotFoundError:
        return f"{path} does not exist yet"
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError("not a regular file")
    finally:
        os.close(fd)
    return f"{path} is {mode}"


def _check_state_file(file_cfg: FileStateConfig, *, exclusive_lock: bool = True) -> CheckResult:
    """Probe the directory, then check access to the files the store opens."""
    state_path = file_cfg.path
    state_dir = state_path.parent
    try:
        # Both standalone (.lock, .commit-lock) and coordinated (.commit-lock)
        # stores take an exclusive flock inside state_dir.
        _probe_local_directory(state_dir, lock=True)
    except PermissionError as exc:
        return CheckResult(
            "state",
            "FAIL",
            f"cannot write to state directory {state_dir}: permission denied ({exc}). The "
            "service runs as uid 10001 in the container, so the state directory must be "
            "writable by it — e.g. `chmod 770` + `chown` it to a group the container user "
            "is in, or mount it group-writable (a root-owned 0700 directory crash-loops "
            "the container).",
        )
    except OSError as exc:
        return CheckResult("state", "FAIL", f"state directory {state_dir} is not usable: {exc}")

    detail = f"state directory {state_dir} is writable and lockable"
    try:
        detail += f"; {_probe_existing_file(state_path)}"
    except PermissionError as exc:
        return CheckResult(
            "state",
            "FAIL",
            f"cannot read state file {state_path}: {exc}. The container service runs as uid "
            "10001; use `chown 10001` and `chmod 640` on the file. Running `sf2loki state set` "
            "or `sf2loki state delete` as another user can rewrite it with that user's ownership.",
        )
    except OSError as exc:
        return CheckResult("state", "FAIL", f"state file {state_path} is not usable: {exc}")

    if exclusive_lock:
        lock_path = state_path.with_name(state_path.name + ".lock")
        try:
            detail += f"; {_probe_existing_file(lock_path, access='read_write')}"
        except PermissionError as exc:
            return CheckResult(
                "state",
                "FAIL",
                f"cannot open state lock file {lock_path} for reading and writing: {exc}. "
                "The container service runs as uid 10001; use `chown 10001` and `chmod 640` "
                "on the lock file.",
            )
        except OSError as exc:
            return CheckResult("state", "FAIL", f"state lock file {lock_path} is not usable: {exc}")

    commit_lock_path = state_path.with_name(state_path.name + ".commit-lock")
    try:
        detail += f"; {_probe_existing_file(commit_lock_path, access='write')}"
    except PermissionError as exc:
        return CheckResult(
            "state",
            "FAIL",
            f"cannot open state publication lock file {commit_lock_path} for writing: {exc}. "
            "The container service runs as uid 10001; use `chown 10001` and `chmod 640` "
            "on the publication lock file.",
        )
    except OSError as exc:
        return CheckResult(
            "state",
            "FAIL",
            f"state publication lock file {commit_lock_path} is not usable: {exc}",
        )
    return CheckResult("state", "PASS", detail)


def _probe_state_config(state: StateConfig) -> StateConfig:
    """A copy of *state* pointed at a doctor-namespaced probe key/object.

    Same storage and credentials as *state*, but a different object name,
    so the probe never reads or writes the real checkpoint document.
    """
    if state.store == "s3":
        probe_key = f"{state.s3.key}{STATE_PROBE_SUFFIX}"
        probe_s3 = state.s3.model_copy(update={"key": probe_key})
        return state.model_copy(update={"s3": probe_s3})
    if state.store == "gcs":
        probe_gcs = state.gcs.model_copy(
            update={"object_name": f"{state.gcs.object_name}{STATE_PROBE_SUFFIX}"}
        )
        return state.model_copy(update={"gcs": probe_gcs})
    if state.store == "azure":
        probe_azure = state.azure.model_copy(
            update={"blob_name": f"{state.azure.blob_name}{STATE_PROBE_SUFFIX}"}
        )
        return state.model_copy(update={"azure": probe_azure})
    if state.store in {"file", "configmap"}:
        return state  # checked by their own functions, which never write the document
    raise ConfigError(f"doctor has no safe probe for state.store {state.store!r}")


def _state_object_target(probe: StateConfig) -> str:
    if probe.store == "s3":
        return f"s3://{probe.s3.bucket}/{probe.s3.key}"
    if probe.store == "azure":
        return f"azure://{probe.azure.container}/{probe.azure.blob_name}"
    return f"gs://{probe.gcs.bucket}/{probe.gcs.object_name}"


async def _check_state_object(state: StateConfig) -> CheckResult:
    """Round-trip load+commit through a doctor-namespaced probe object.

    Proves auth, bucket/object reachability, and write permission against the
    ACTUAL configured backend — never the real checkpoint key. Reuses
    ``build_store`` (including its friendly missing-extra error) pointed at a
    probe-suffixed config via :func:`_probe_state_config`. The
    ``CheckpointStore`` seam has no delete, so the probe object persists
    across runs — cheap (a few bytes) and harmless since it never shares a
    key with real checkpoint data; ``commit`` reuses/updates it idempotently.
    """
    try:
        probe_cfg = _probe_state_config(state)
        target = _state_object_target(probe_cfg)
        store = build_store(probe_cfg)
    except ConfigError as exc:
        return CheckResult("state", "FAIL", str(exc))
    try:
        await store.load(_STATE_OBJECT_PROBE_KEY)
        await store.commit(
            _STATE_OBJECT_PROBE_KEY, f"sf2loki doctor probe {datetime.now(UTC).isoformat()}"
        )
    # Each store SDK can fail differently; all probe failures belong to the state report.
    except Exception as exc:  # noqa: BLE001
        return CheckResult("state", "FAIL", f"probe read/write to {target} failed: {exc}")
    finally:
        close = getattr(store, "close", None)
        if close is not None:
            with contextlib.suppress(Exception):
                await close()
    return CheckResult("state", "PASS", f"{target} is reachable and writable (doctor probe object)")


def _k8s_configmap_probe_body(cfg: ConfigMapStateConfig) -> dict[str, Any]:
    """Plain-dict ConfigMap manifest for the dry-run create path (no SDK import)."""
    return {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": cfg.name},
        "data": {_CONFIGMAP_DATA_KEY: "{}"},
    }


def _k8s_configmap_replace_probe_body(
    cfg: ConfigMapStateConfig, cm: Any, decoded: Mapping[str, str]
) -> dict[str, Any]:
    """Build a modified copy of *cm* for dry-run replace so data updates are validated."""
    probe_key = "__sf2loki_doctor_dry_run__"
    probe_val = "2" if decoded.get(probe_key) == "1" else "1"
    probe_doc = {**decoded, probe_key: probe_val}

    meta = getattr(cm, "metadata", None)
    probe_meta: dict[str, Any] = {"name": cfg.name}
    rv = getattr(meta, "resource_version", None) if meta is not None else None
    if isinstance(rv, str) and rv:
        probe_meta["resourceVersion"] = rv
    labels = getattr(meta, "labels", None) if meta is not None else None
    if labels:
        probe_meta["labels"] = dict(labels)
    annotations = dict(getattr(meta, "annotations", None) or {}) if meta is not None else {}
    annotations[_CONFIGMAP_WRITE_ID_ANNOTATION] = "sf2loki-doctor-dry-run"
    probe_meta["annotations"] = annotations

    return {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": probe_meta,
        "data": {_CONFIGMAP_DATA_KEY: _encode_document(probe_doc)},
    }


async def _check_state_configmap(
    cfg: ConfigMapStateConfig,
    *,
    api_factory: Callable[[], AbstractAsyncContextManager[Any]] | None = None,
) -> CheckResult:
    """Prove get/create/update RBAC on the configured ConfigMap via dry-run calls.

    Matches :func:`_check_coordinator_k8s_lease`: uses ``dry_run="All"`` against
    the configured ConfigMap so it works under least-privilege ``resourceNames``
    RBAC without mutating live checkpoints or leaving stray ConfigMaps behind.
    """
    if api_factory is None and importlib.util.find_spec("kubernetes_asyncio") is None:
        return CheckResult(
            "state",
            "FAIL",
            "state.store is 'configmap' but the Kubernetes dependencies are not "
            "installed; install the extra: uv sync --extra k8s",
        )

    cm_ref = f"{cfg.namespace}/{cfg.name}"
    try:
        async with (
            api_factory() if api_factory is not None else open_k8s_api("CoreV1Api", cfg.kubeconfig)
        ) as api:
            try:
                cm = await api.read_namespaced_config_map(name=cfg.name, namespace=cfg.namespace)
            # Classify SDK and fake-adapter errors by status without importing SDK error types.
            except Exception as exc:  # noqa: BLE001
                if k8s_status(exc) != 404:
                    return CheckResult(
                        "state",
                        "FAIL",
                        f"cannot read ConfigMap {cm_ref}: {exc}. The pod's ServiceAccount "
                        "needs get/create/update on this ConfigMap in this namespace.",
                    )
                probe_body = _k8s_configmap_probe_body(cfg)
                try:
                    await api.create_namespaced_config_map(
                        namespace=cfg.namespace,
                        body=probe_body,
                        dry_run="All",
                    )
                # A failed dry-run is a failed capability check, whatever the adapter raises.
                except Exception as create_exc:  # noqa: BLE001
                    if k8s_status(create_exc) != 409:
                        return CheckResult(
                            "state",
                            "FAIL",
                            f"ConfigMap {cm_ref} does not exist yet and a dry-run create "
                            f"failed: {create_exc}. The pod's ServiceAccount needs "
                            "get/create/update on this ConfigMap in this namespace.",
                        )
                try:
                    await api.replace_namespaced_config_map(
                        name=cfg.name,
                        namespace=cfg.namespace,
                        body=probe_body,
                        dry_run="All",
                    )
                # ConfigMap AllowCreateOnUpdate() is false: 404 after RBAC proves update is allowed.
                except Exception as update_exc:  # noqa: BLE001
                    if k8s_status(update_exc) != 404:
                        return CheckResult(
                            "state",
                            "FAIL",
                            f"ConfigMap {cm_ref} does not exist yet; dry-run create OK, but a "
                            f"dry-run update failed: {update_exc}. The pod's ServiceAccount needs "
                            "get/create/update on this ConfigMap in this namespace.",
                        )
                return CheckResult(
                    "state",
                    "PASS",
                    f"ConfigMap {cm_ref} does not exist yet; dry-run create/update OK "
                    "(created on first commit)",
                )
            if getattr(cm, "immutable", False):
                return CheckResult(
                    "state",
                    "FAIL",
                    f"ConfigMap {cm_ref} is marked immutable (immutable: true) and cannot "
                    "store advancing checkpoints; recreate it without immutable: true.",
                )
            try:
                decoded = _decode_config_map_data(
                    dict(getattr(cm, "data", None) or {}),
                    has_binary_data=bool(getattr(cm, "binary_data", None)),
                    target=f"configmap://{cm_ref}",
                )
            except StateObjectCorruptError as exc:
                return CheckResult("state", "FAIL", str(exc))
            probe_body = _k8s_configmap_replace_probe_body(cfg, cm, decoded)
            try:
                await api.replace_namespaced_config_map(
                    name=cfg.name, namespace=cfg.namespace, body=probe_body, dry_run="All"
                )
            # Preserve the distinction between successful get and failed dry-run update.
            except Exception as exc:  # noqa: BLE001
                return CheckResult(
                    "state",
                    "FAIL",
                    f"ConfigMap {cm_ref} is readable but a dry-run update failed: {exc}. "
                    "The pod's ServiceAccount needs update on this ConfigMap in this namespace.",
                )
            try:
                await api.create_namespaced_config_map(
                    namespace=cfg.namespace,
                    body=_k8s_configmap_probe_body(cfg),
                    dry_run="All",
                )
            # DryRunnableStorage.Create returns 409 after RBAC; 403 means create is missing.
            except Exception as create_exc:  # noqa: BLE001
                status = k8s_status(create_exc)
                if status == 403:
                    return CheckResult(
                        "state",
                        "WARN",
                        f"ConfigMap {cm_ref} is reachable (get/update dry-run OK), but a "
                        f"dry-run create was forbidden: {create_exc}. The pod's ServiceAccount "
                        "needs create on configmaps in this namespace if the ConfigMap is ever "
                        "recreated.",
                    )
                if status != 409:
                    return CheckResult(
                        "state",
                        "FAIL",
                        f"ConfigMap {cm_ref} is reachable (get/update dry-run OK), but a "
                        f"dry-run create failed: {create_exc}.",
                    )
            return CheckResult(
                "state",
                "PASS",
                f"ConfigMap {cm_ref} is reachable; get/create/update dry-run OK",
            )
    # Factory and context failures belong to the state report.
    except Exception as exc:  # noqa: BLE001
        return CheckResult("state", "FAIL", f"cannot reach the Kubernetes API: {exc}")


# ---------------------------------------------------------------------------
# Check 7b: coordinator
# ---------------------------------------------------------------------------


async def _check_coordinator(cfg: Config) -> CheckResult:
    """Dispatch on ``coordinate.type``: probe whichever HA coordinator is configured."""
    coord = cfg.coordinate
    if coord.type == "noop":
        return CheckResult(
            "coordinator",
            "SKIP",
            "coordinate.type is 'noop' (single instance, no HA coordinator configured)",
        )
    if coord.type == "file_lease":
        return _check_coordinator_file_lease(coord.file_lease)
    if coord.type in {"s3_lease", "gcs_lease"}:
        return await _check_coordinator_object_lease(cfg)
    shared_file = cfg.state.store == "file"
    result = await _check_coordinator_k8s_lease(coord.k8s_lease, shared_file=shared_file)
    if not shared_file:
        return result
    return replace(
        result,
        status="WARN" if result.status == "PASS" else result.status,
        detail=f"k8s_lease with state.store=file needs the same shared checkpoint file "
        f"on every replica; this probe cannot verify the mount. {result.detail}",
    )


async def _check_coordinator_object_lease(cfg: Config) -> CheckResult:
    """Use the runtime transport, but never open the live lease or checkpoint."""
    key = f"{LEASE_PROBE_PREFIX}{uuid.uuid4().hex}"
    try:
        async with asyncio.timeout(30):
            if cfg.coordinate.type == "s3_lease":
                s3 = cfg.coordinate.s3_lease.model_copy(update={"key": key})
                async with _s3_client(s3) as client:

                    async def remove_s3(version: str) -> None:
                        await client.delete_object(Bucket=s3.bucket, Key=key, IfMatch=version)

                    return await _probe_object_lease(_S3Adapter(client, s3), remove_s3)
            gcs = cfg.coordinate.gcs_lease.model_copy(update={"object_name": key})
            async with _gcs_client(gcs) as client:

                async def remove_gcs(version: str) -> None:
                    await client.delete(gcs.bucket, key, params={"ifGenerationMatch": version})

                return await _probe_object_lease(_GcsAdapter(client, gcs), remove_gcs)
    # SDK setup and shutdown failures belong to this row. Raw errors may contain secrets.
    except Exception as exc:  # noqa: BLE001
        return CheckResult(
            "coordinator",
            "FAIL",
            f"cannot open or close the object lease probe ({type(exc).__name__})",
        )


async def _probe_object_lease(
    adapter: _Adapter, remove: Callable[[str], Awaitable[None]]
) -> CheckResult:
    created, updated = b'{"probe":1}', b'{"probe":2}'
    version: str | None = None
    stage = "create-only write"
    access_denied = False

    async def expect_rejection(body: bytes, expected: str | None) -> None:
        nonlocal version
        try:
            version = await adapter.write(body, expected=expected)
        except _Conflict as exc:
            if exc.status != 412:
                raise
        else:
            msg = "the endpoint accepted a write with an unmet precondition"
            raise ValueError(msg)

    try:
        async with asyncio.timeout(15):
            version = await adapter.write(created, expected=None)
            stage = "read back bytes and version"
            observed = await adapter.read()
            if observed is None or observed.body != created or observed.version != version:
                msg = "the probe read did not match the acknowledged write"
                raise ValueError(msg)
            stage = "duplicate create rejection"
            await expect_rejection(updated, None)
            stage = "exact-version update"
            version = await adapter.write(updated, expected=observed.version)
            if version == observed.version:
                msg = "the probe update did not return a new version"
                raise ValueError(msg)
            stage = "stale-version rejection"
            await expect_rejection(created, observed.version)
    except _AccessDenied as exc:
        access_denied = True
        result = CheckResult("coordinator", "FAIL", f"{stage}: {exc}")
    # No raw SDK messages here (request URLs or auth errors can contain secrets).
    except Exception as exc:  # noqa: BLE001
        result = CheckResult(
            "coordinator",
            "FAIL",
            f"object lease probe failed at {stage} ({type(exc).__name__}); "
            "check permissions and conditional-write support",
        )
    else:
        result = CheckResult(
            "coordinator",
            "PASS",
            "create-only write, versioned read/update and stale-version rejection OK",
        )
    if version is not None and not access_denied:
        try:
            async with asyncio.timeout(5):
                await remove(version)
        # Cleanup is version-conditional and cannot guess past an ambiguous acknowledgement.
        except Exception:  # noqa: BLE001
            return replace(
                result,
                status="FAIL",
                detail=f"{result.detail}; probe cleanup failed; "
                "check delete permissions and lifecycle for the doctor probe prefix",
            )
    return result


def _check_coordinator_file_lease(cfg: FileLeaseConfig) -> CheckResult:
    """Check directory writes and lease readability without contesting the lease."""
    lease_dir = cfg.path.parent
    try:
        _probe_local_directory(lease_dir)
    except PermissionError as exc:
        return CheckResult(
            "coordinator",
            "FAIL",
            f"cannot write to lease directory {lease_dir}: permission denied ({exc}). "
            "file_lease requires this directory to be shared, writable storage "
            "(NFS/EFS) accessible to every replica.",
        )
    except OSError as exc:
        return CheckResult(
            "coordinator", "FAIL", f"lease directory {lease_dir} is not usable: {exc}"
        )

    try:
        detail = _probe_existing_file(cfg.path)
    except OSError as exc:
        return CheckResult(
            "coordinator",
            "FAIL",
            f"cannot read lease file {cfg.path}: {exc}. Replicas that cannot read the lease "
            "keep backing off without contesting it; if all are affected, no replica can "
            "become leader and ingestion stalls. In the container the service runs as uid "
            "10001; make the file readable by every replica (check `chown` and `chmod`).",
        )
    return CheckResult("coordinator", "PASS", f"lease directory {lease_dir} is writable; {detail}")


def _k8s_lease_probe_body(cfg: K8sLeaseConfig) -> dict[str, Any]:
    """A plain-dict Lease manifest for the dry-run create path.

    The Kubernetes python client's serializer accepts plain dicts (recursed
    via ``sanitize_for_serialization``) as well as generated model objects, so
    this keeps the SDK import in the shared Kubernetes factory and the probe
    testable with an injected fake and no ``k8s`` extra installed.
    """
    return {
        "apiVersion": "coordination.k8s.io/v1",
        "kind": "Lease",
        "metadata": {"name": cfg.name},
        "spec": {
            "holderIdentity": "sf2loki-doctor-dry-run",
            "leaseDurationSeconds": int(cfg.lease_duration.total_seconds()),
        },
    }


async def _check_coordinator_k8s_lease(
    cfg: K8sLeaseConfig,
    *,
    shared_file: bool = False,
    api_factory: Callable[[], AbstractAsyncContextManager[Any]] | None = None,
) -> CheckResult:
    """Prove get/create/update RBAC on the configured Lease without ever taking
    leadership: a plain read (get) plus server-side ``dry_run="All"`` create and
    update calls (validated by the API server but never persisted), so this never
    risks creating a stray Lease or clobbering a live leader's lease. With
    ``shared_file=True``, sf2loki refuses to create a missing Lease so ``create``
    is skipped.
    """
    if api_factory is None and importlib.util.find_spec("kubernetes_asyncio") is None:
        return CheckResult(
            "coordinator",
            "FAIL",
            "coordinate.type is 'k8s_lease' but the k8s dependencies are not "
            "installed; install the extra: uv sync --extra k8s",
        )

    lease_ref = f"{cfg.namespace}/{cfg.name}"
    try:
        async with (
            api_factory()
            if api_factory is not None
            else open_k8s_api("CoordinationV1Api", cfg.kubeconfig)
        ) as api:
            try:
                lease = await api.read_namespaced_lease(name=cfg.name, namespace=cfg.namespace)
            # Treat SDK and fake-adapter errors by status without importing SDK error classes.
            except Exception as exc:  # noqa: BLE001
                if k8s_status(exc) != 404:
                    return CheckResult(
                        "coordinator",
                        "FAIL",
                        f"cannot read Lease {lease_ref}: {exc}. The pod's ServiceAccount "
                        "needs get/create/update on leases in this namespace.",
                    )
                if shared_file:
                    return CheckResult(
                        "coordinator",
                        "FAIL",
                        f"Lease {lease_ref} is missing. Stop all replicas and provision or "
                        "restore the Lease using the high availability recovery steps.",
                    )
                probe_body = _k8s_lease_probe_body(cfg)
                try:
                    await api.create_namespaced_lease(
                        namespace=cfg.namespace,
                        body=probe_body,
                        dry_run="All",
                    )
                # A failed dry-run is a failed capability check, whatever the adapter raises.
                except Exception as create_exc:  # noqa: BLE001
                    if k8s_status(create_exc) != 409:
                        return CheckResult(
                            "coordinator",
                            "FAIL",
                            f"Lease {lease_ref} does not exist yet and a dry-run create "
                            f"failed: {create_exc}. The pod's ServiceAccount needs "
                            "get/create/update on leases in this namespace.",
                        )
                try:
                    await api.replace_namespaced_lease(
                        name=cfg.name,
                        namespace=cfg.namespace,
                        body=probe_body,
                        dry_run="All",
                    )
                # Lease AllowCreateOnUpdate() is true, so an authorised replace succeeds (201/200).
                except Exception as update_exc:  # noqa: BLE001
                    return CheckResult(
                        "coordinator",
                        "FAIL",
                        f"Lease {lease_ref} does not exist yet; dry-run create OK, but a "
                        f"dry-run update failed: {update_exc}. The pod's ServiceAccount needs "
                        "get/create/update on leases in this namespace.",
                    )
                return CheckResult(
                    "coordinator",
                    "PASS",
                    f"Lease {lease_ref} does not exist yet; dry-run create/update OK "
                    "(created on first leader election)",
                )
            try:
                await api.replace_namespaced_lease(
                    name=cfg.name, namespace=cfg.namespace, body=lease, dry_run="All"
                )
            # Preserve the distinction between successful get and failed dry-run update.
            except Exception as exc:  # noqa: BLE001
                return CheckResult(
                    "coordinator",
                    "FAIL",
                    f"Lease {lease_ref} is readable but a dry-run update failed: {exc}. "
                    "The pod's ServiceAccount needs update on leases in this namespace.",
                )
            if shared_file:
                return CheckResult(
                    "coordinator", "PASS", f"Lease {lease_ref} is reachable; get/update dry-run OK"
                )
            try:
                await api.create_namespaced_lease(
                    namespace=cfg.namespace,
                    body=_k8s_lease_probe_body(cfg),
                    dry_run="All",
                )
            # DryRunnableStorage.Create returns 409 after RBAC; 403 means create is missing.
            except Exception as create_exc:  # noqa: BLE001
                status = k8s_status(create_exc)
                if status == 403:
                    return CheckResult(
                        "coordinator",
                        "WARN",
                        f"Lease {lease_ref} is reachable (get/update dry-run OK), but a "
                        f"dry-run create was forbidden: {create_exc}. The pod's ServiceAccount "
                        "needs create on leases in this namespace if the Lease is ever recreated.",
                    )
                if status != 409:
                    return CheckResult(
                        "coordinator",
                        "FAIL",
                        f"Lease {lease_ref} is reachable (get/update dry-run OK), but a "
                        f"dry-run create failed: {create_exc}.",
                    )
            return CheckResult(
                "coordinator",
                "PASS",
                f"Lease {lease_ref} is reachable; get/create/update dry-run OK",
            )
    # Factory and context failures are reported alongside the other doctor checks.
    except Exception as exc:  # noqa: BLE001
        return CheckResult("coordinator", "FAIL", f"cannot reach the Kubernetes API: {exc}")


# ---------------------------------------------------------------------------
# Check 8: limits
# ---------------------------------------------------------------------------


_PUBSUB_LIMIT_NAMES: tuple[str, ...] = (
    "DailyDeliveredPlatformEvents",
    "MonthlyPlatformEventsUsageEntitlement",
)


def _format_limit_headroom(name: str, info: Mapping[str, int]) -> tuple[str, bool]:
    """Format one org limit as ``<name> <rem>/<max> remaining`` and flag low headroom."""
    max_val = info["Max"]
    remaining = info["Remaining"]
    ratio = remaining / max_val if max_val else 1.0
    detail = f"{name} {remaining}/{max_val} remaining"
    if ratio < _LOW_LIMIT_RATIO:
        return f"{detail} (< {_LOW_LIMIT_RATIO:.0%} remaining)", True
    return detail, False


async def _check_limits(
    sf: SalesforceConfig,
    tokens: TokenProvider,
    http_client: httpx.AsyncClient,
    *,
    pubsub_enabled: bool = False,
) -> CheckResult:
    """Report org limit headroom; WARN below 20% remaining.

    Always checks ``DailyApiRequests``. When Pub/Sub is enabled, also reports
    ``DailyDeliveredPlatformEvents`` and (when present in the org's ``/limits``
    response, for add-on licence orgs) ``MonthlyPlatformEventsUsageEntitlement``.
    """
    client = LimitsClient(sf, tokens, http_client)
    try:
        limits = await client.fetch()
    # The client lets transport errors, bad JSON (a ValueError) and a refused token refresh through.
    except (LimitsError, AuthError, httpx.HTTPError, ValueError) as exc:
        reason = str(exc) or type(exc).__name__
        return CheckResult("limits", "FAIL", f"org limits fetch failed: {reason}")

    parts: list[str] = []
    warn = False

    api_info = limits.get("DailyApiRequests")
    if api_info is None:
        parts.append("DailyApiRequests not reported by the org limits endpoint")
        warn = True
    else:
        detail, is_low = _format_limit_headroom("DailyApiRequests", api_info)
        parts.append(detail)
        warn = warn or is_low

    if pubsub_enabled:
        for name in _PUBSUB_LIMIT_NAMES:
            info = limits.get(name)
            if info is None:
                continue
            detail, is_low = _format_limit_headroom(name, info)
            parts.append(detail)
            warn = warn or is_low

    return CheckResult("limits", "WARN" if warn else "PASS", "; ".join(parts))


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------


def _format_table(results: list[CheckResult]) -> str:
    name_w = max([len("name"), *(len(r.name) for r in results)])
    status_w = max([len("status"), *(len(r.status) for r in results)])
    lines = [f"{'name':<{name_w}}  {'status':<{status_w}}  detail"]
    for r in results:
        lines.append(f"{r.name:<{name_w}}  {r.status:<{status_w}}  {r.detail}")
    passed = sum(1 for r in results if r.status == "PASS")
    warned = sum(1 for r in results if r.status == "WARN")
    failed = sum(1 for r in results if r.status == "FAIL")
    skipped = sum(1 for r in results if r.status == "SKIP")
    lines.append("")
    lines.append(f"{passed} passed, {warned} warnings, {failed} failed, {skipped} skipped")
    return "\n".join(lines)


# Config-error exit code, matching cli.py's `--check`/`run`/`backfill` so the
# SAME bad config yields the SAME exit code across every subcommand (#71 item 4).
# Doctor still exits 1 for a check FAIL on a loadable config (its health-verdict
# contract); this code is used only when the config itself can't be loaded.
_CONFIG_ERROR_EXIT_CODE = 2


def _finish(results: list[CheckResult], json_output: bool, *, exit_code: int | None = None) -> int:
    if exit_code is None:
        exit_code = 1 if any(r.status == "FAIL" for r in results) else 0
    if json_output:
        payload = {"checks": [asdict(r) for r in results], "exit_code": exit_code}
        print(json.dumps(payload))
    else:
        print(_format_table(results))
    return exit_code


def _skip_remaining(results: list[CheckResult], names: Sequence[str], reason: str) -> None:
    for name in names:
        results.append(CheckResult(name, "SKIP", f"skipped: {reason}"))


# Checks 2-8, in sequence order, for the config-FAIL short-circuit.
_CHECKS_AFTER_CONFIG: tuple[str, ...] = (
    "auth",
    "permissions",
    "pubsub",
    "entitlement",
    "traceflags",
    "loki",
    "transforms",
    "labels",
    "telemetry",
    "traces",
    "state",
    "coordinator",
    "limits",
)


@dataclass(frozen=True, slots=True)
class _OrgChecks:
    org_id: str | None
    salesforce: list[CheckResult]
    local: list[CheckResult]
    limits: CheckResult


async def _check_org(cfg: Config, org: OrgConfig) -> _OrgChecks:
    view = as_single_org_view(cfg, org)
    sf = org.salesforce
    metrics = Metrics()
    async with httpx.AsyncClient(timeout=HTTP_TIMEOUT) as sf_http:
        tokens = TokenProvider(sf, sf_http, metrics=metrics)
        tok, org_id, auth_result = await _check_auth(sf, tokens)
        salesforce = [auth_result]
        if tok is None:
            _skip_remaining(
                salesforce, ("permissions", "pubsub", "entitlement", "traceflags"), "auth failed"
            )
            limits = CheckResult("limits", "SKIP", "skipped: auth failed")
        else:
            salesforce.append(await _check_permissions(view, sf, tok, sf_http, tokens, metrics))
            salesforce.extend(
                await _check_pubsub(
                    view.sources.pubsub,
                    tokens,
                    metrics,
                    MetadataClient(sf, tokens, sf_http),
                    SoqlClient(sf, tokens, sf_http, metrics=metrics, tooling=True),
                )
            )
            salesforce.append(await _check_entitlement(view, sf, tokens, sf_http, metrics))
            salesforce.append(await _check_traceflags(view, sf, tokens, sf_http, metrics))
            limits = await _check_limits(
                sf, tokens, sf_http, pubsub_enabled=view.sources.pubsub.enabled
            )
    return _OrgChecks(org_id, salesforce, [_check_transforms(view), _check_labels(view)], limits)


async def _check_org_loki(loki: LokiConfig, org: OrgConfig, checks: _OrgChecks) -> CheckResult:
    labels = {
        **deployment_static_labels(loki.labels),
        "org": org.name,
        "environment": org.salesforce.environment,
    }
    org_id = checks.org_id or org.salesforce.org_id
    if org_id:
        labels["sf_org_id"] = org_id
    return await _check_loki(
        loki,
        labels,
        include_metadata=bool(loki.structured_metadata_fields)
        or _sources_emit_structured_metadata(org.sources),
        org=org.name,
    )


def _check_dead_letter(default: LokiConfig, routes: dict[str, LokiConfig]) -> CheckResult:
    try:
        for route in (default, *routes.values()):
            ReplayScope.from_loki(route)
    except ValueError:
        return CheckResult(
            "deadletter",
            "FAIL",
            "use an absolute Loki push URL without userinfo, query or fragment"
            " and a valid tenant on each route",
        )
    try:
        return CheckResult("deadletter", "PASS", check_spool(default.dead_letter.path))
    except OSError:
        return CheckResult(
            "deadletter",
            "FAIL",
            "spool needs a trusted writable parent and a private owned directory",
        )


async def _check_archive(
    cfg: ArchiveConfig, *, client_factory: ClientFactory | None = None
) -> CheckResult:
    """Read bucket metadata only; an archive probe must never create an object."""
    permission = "; write permission unverified"
    archive = build_archive(cfg, client_factory=client_factory)
    try:
        lock = await archive.inspect_bucket()
    except Exception:  # noqa: BLE001 - SDK failures may contain sensitive endpoint details
        return CheckResult(
            "archive", "FAIL", "could not read bucket or Object Lock configuration" + permission
        )
    if cfg.object_lock_mode != "none" and not lock.enabled:
        return CheckResult(
            "archive", "FAIL", "explicit retention requires Object Lock on the bucket" + permission
        )
    if cfg.object_lock_mode == "none" and not lock.default_retention:
        return CheckResult(
            "archive",
            "WARN",
            "no per-object or bucket default retention; new objects will not be locked"
            + permission,
        )
    return CheckResult("archive", "PASS", "bucket reachable and retention configured" + permission)


async def run_doctor(
    config_path: Path | None,
    *,
    json_output: bool = False,
    org_name: str | None = None,
    all_orgs: bool = False,
) -> int:
    """Check one org by default, or all configured orgs in order with ``all_orgs``.

    Validate the whole deployment before probing and run shared checks once.
    With route overrides, Loki is checked once per selected org.
    Return 0 for PASS/WARN/SKIP, 1 for any check failure, or 2 for invalid config
    or org selection.
    """
    # App.build and the clients can log while probing. Keep stdout machine-readable.
    with contextlib.redirect_stdout(sys.stderr) if json_output else contextlib.nullcontext():
        results, exit_code = await _run_checks(config_path, org_name=org_name, all_orgs=all_orgs)
    return _finish(results, json_output, exit_code=exit_code)


async def _run_checks(
    config_path: Path | None, *, org_name: str | None, all_orgs: bool
) -> tuple[list[CheckResult], int | None]:
    cfg, config_result = await _check_config(config_path)
    results = [config_result]
    if cfg is None:
        _skip_remaining(results, _CHECKS_AFTER_CONFIG, "config failed")
        return results, _CONFIG_ERROR_EXIT_CODE

    try:
        routes = resolve_loki_routes(cfg)
    except ConfigError as exc:
        # A route file may have changed since the wiring check. Fail closed
        # before any probe and do not retain any previously resolved identity.
        results = [CheckResult("config", "FAIL", str(exc))]
        _skip_remaining(results, _CHECKS_AFTER_CONFIG, "config failed")
        return results, _CONFIG_ERROR_EXIT_CODE

    for warning in url_userinfo_warnings(cfg):
        field, _, _ = warning.partition(" ")
        results.append(CheckResult(f"url-userinfo:{field}", "WARN", warning))

    if all_orgs and cfg.orgs:
        orgs = cfg.resolved_orgs()
        legacy = None
        for org in orgs:
            checks = await _check_org(cfg, org)
            rows = [*checks.salesforce, *checks.local, checks.limits]
            if routes:
                rows.append(await _check_org_loki(routes[org.name], org, checks))
            results.extend(
                replace(row, name=f"org={org.name}:{row.name}", org=org.name) for row in rows
            )
        labels = deployment_static_labels(cfg.sink.loki.labels)
    else:
        try:
            org, note = select_org(cfg, org_name)
        except ConfigError as exc:
            results.append(CheckResult("org", "FAIL", str(exc)))
            _skip_remaining(results, _CHECKS_AFTER_CONFIG, "org selection failed")
            return results, _CONFIG_ERROR_EXIT_CODE
        if note:
            results.append(CheckResult("org", "WARN", note))
        orgs = [org]
        legacy = await _check_org(cfg, org)
        results.extend(legacy.salesforce)
        labels = build_static_labels(
            environment=org.salesforce.environment,
            org_id=legacy.org_id or org.salesforce.org_id or "",
            operator_labels=cfg.sink.loki.labels,
        )
        if not labels.get("sf_org_id"):
            labels.pop("sf_org_id", None)

    if not routes:
        include_metadata = bool(cfg.sink.loki.structured_metadata_fields) or any(
            _sources_emit_structured_metadata(item.sources) for item in orgs
        )
        results.append(await _check_loki(cfg.sink.loki, labels, include_metadata=include_metadata))
    elif legacy is not None:
        selected = orgs[0]
        loki_result = await _check_org_loki(routes[selected.name], selected, legacy)
        results.append(replace(loki_result, org=selected.name))
    # Keep the result order of the existing single-org and --org paths.
    if legacy is not None:
        results.extend(legacy.local)
    results.append(await _check_telemetry(cfg))
    results.append(await _check_traces(cfg))
    results.append(await _check_state(cfg))
    if cfg.sink.archive is not None:
        results.append(await _check_archive(cfg.sink.archive))
    if cfg.sink.loki.dead_letter.enabled:
        results.append(await asyncio.to_thread(_check_dead_letter, cfg.sink.loki, routes))
    results.append(await _check_coordinator(cfg))
    if legacy is not None:
        results.append(legacy.limits)

    return results, None
