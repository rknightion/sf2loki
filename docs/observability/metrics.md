---
kind: reference
reader: operator
---

# Metrics Reference

sf2loki emits its own operational metrics via **OTLP** — there is no
Prometheus `/metrics` scrape endpoint, the connector is OTLP-native and
pushes on an interval. This page is the canonical reference for every
instrument. The names, units and descriptions are defined in
[`telemetry/registry`](https://github.com/rknightion/sf2loki/tree/main/telemetry/registry) and
generated into the code with `just semconv`.

With multi-org ingestion, per-org metrics carry an `org` label set to the
configured org name. Deployment-wide metrics and single-org deployments omit
it. Names below are exactly as created in code - **unsuffixed**. See
[Metric-name suffixes](#metric-name-suffixes) before wiring dashboards or
alerts against them.

## Enabling metrics

Set `service.telemetry.enabled: true` and `service.telemetry.endpoint`:

```yaml
service:
  telemetry:
    enabled: true
    endpoint: https://otlp-gateway-<zone>.grafana.net/otlp/v1/metrics
    # endpoint: http://alloy:4318/v1/metrics   # local Alloy instead of Grafana Cloud
```

- **Grafana Cloud** — basic auth defaults to the Loki sink's `tenant_id` /
  `auth_token` (one stack credential covers both Loki and OTLP).
- **Local/in-cluster Alloy** — set `service.telemetry.auth: none` for an
  unauthenticated collector.
- Enable Salesforce org-limit gauges (API usage, storage, streaming events)
  with `salesforce.limits.enabled: true`.

When metrics export is enabled, `service.telemetry.export_interval` must be at least `1ms`.
If your configuration sets a smaller interval, change it before starting sf2loki; otherwise
configuration validation fails.

See [Configuration](../configuration/index.md) for the full `service.telemetry` field
reference.

## Metric-name suffixes

!!! warning "Keep `add_metric_suffixes` on, or dashboards/alerts go blank"
    Instruments are created **unsuffixed** in code (e.g. `sf2loki_events_ingested`),
    but the OpenTelemetry→Prometheus bridge appends `_total` (counters),
    `_bucket`/`_count`/`_sum` (histograms) on export — e.g.
    `sf2loki_events_ingested_total`, `sf2loki_ingest_lag_seconds_bucket`.
    Grafana Cloud's OTLP endpoint adds these suffixes by default. If you route
    metrics through your own OpenTelemetry Collector or Grafana Alloy instead,
    keep `add_metric_suffixes` (a.k.a. `AddMetricSuffixes`) enabled on the
    Prometheus exporter — with it off, the
    [connector-health dashboard](dashboards.md) and every
    [connector metric alert](alerts.md) query the suffixed names and return
    nothing.

Gauges take no suffix for their type. A unit does add one: the shared metrics below are in seconds, so
Prometheus shows `_seconds` on them.

## Querying the build version

In OpenTelemetry-to-Prometheus translation, `service.name` (plus
`service.namespace`) maps to `job` and `service.instance.id` maps to
`instance`. Grafana Cloud's OTLP gateway also promotes selected low-cardinality
resource attributes (such as `deployment_environment_name`,
`deployment_environment`, `k8s_cluster_name`, `k8s_namespace_name`, and
`service_namespace`) onto series, while other resource attributes belong on an
info metric (`target_info` or `sf2loki_build_info`).

Because some OTLP receivers (including Grafana Cloud) promote `service.version`
from the metrics resource onto every series as `service_version` - minting a
fresh series set on each upgrade and causing transient double-counting on
`sum` panels - the connector omits `service.version` from its **metrics** OTLP
resource. [Stage traces](traces.md) keep `service.version` on their OTLP
resource for per-span build attribution.

Use `sf2loki_build_info` for a panel that needs the connector version. If each
`(job, instance)` has one active build-info series, join it without changing
the rate:

```promql
rate(sf2loki_loki_push_total[5m])
  * on (job, instance) group_left (version) sf2loki_build_info
```

Scope the join to one active build per instance if old and new versions overlap.
See the [OpenTelemetry Prometheus conventions](https://opentelemetry.io/docs/specs/otel/compatibility/prometheus_and_openmetrics/).

## Shared collector metrics

Every exporter built on the shared registry reports these, so one query covers all of them. A collector
is a source (`pubsub`, `eventlog_objects`, `eventlogfile`, `apexlog`) or `limits`, the org limits poll.
A collection is one poll cycle. Pub/Sub is a stream, so it has a last success and no collections.

| Metric name | Prometheus name | Type | Labels | Meaning |
|---|---|---|---|---|
| `io.m7kni.exporter.collector.last_success.timestamp` | `io_m7kni_exporter_collector_last_success_timestamp_seconds` | Gauge | `io.m7kni.exporter.collector.name`, `topic` (Pub/Sub only), `org` | When a collection last finished without failing. For Pub/Sub, the last event or keepalive on a topic. Absent until the first success. |
| `io.m7kni.exporter.collector.duration` | `io_m7kni_exporter_collector_duration_seconds` | Histogram | `io.m7kni.exporter.collector.name`, `error.type` (failed only), `org` | How long a poll cycle took, including time blocked on a full pipeline. |
| `io.m7kni.exporter.collector.errors` | `io_m7kni_exporter_collector_errors_total` | Counter | `io.m7kni.exporter.collector.name`, `error.type`, `org` | Errors met by a polled collector, including those that did not fail the collection. |

A cycle fails when a limits poll fails, or an object or event type cannot be listed or downloaded and
will be retried. An EventLogFile abandoned as too old, an ApexLog body abandoned after a download
error and an invalid EventLogFile checkpoint are counted as errors without failing the cycle. A cycle
cut short by shutdown records no duration or success, but errors already counted remain. For a failed
cycle, the duration carries the first failure's `error.type`; Prometheus exposes it as `error_type`.

## Upgrading from earlier names

| Old OTLP name | New OTLP name | Old Prometheus name | New Prometheus name |
|---|---|---|---|
| `sf2loki_source_last_healthy_timestamp_seconds` | `io.m7kni.exporter.collector.last_success.timestamp` | `sf2loki_source_last_healthy_timestamp_seconds` | `io_m7kni_exporter_collector_last_success_timestamp_seconds` |
| attribute `source` | attribute `io.m7kni.exporter.collector.name` | label `source` | label `io_m7kni_exporter_collector_name` |

Both old names stop at once: update your own dashboards, rules and silences when you upgrade, and apply
the current bundled dashboard and alert rules. Queries using the old names no longer match new samples,
so panels can go blank and alerts can miss failures. The Loki
stream label `source` does not change, so LogQL queries stay as they are. Checkpoints and the daily
egress budget are unchanged. The last success is absent until the first one, where the old gauge read
`0`.

## Instruments

The connector's gauges keep exporting the last written value at each collection.
A gauge not yet written has no sample: for example, the last-push timestamp is
absent until Loki accepts a batch. A fresh scrape of a repeated value is not
proof that the underlying operation ran again. See [Alerts](alerts.md#alert-rules)
for how the health rules handle missing telemetry.

| Metric name | Type | Labels | Meaning |
|---|---|---|---|
| `sf2loki_events_ingested` | Counter | `io.m7kni.exporter.collector.name`, `event_type`, `org` (multi-org only) | Total events ingested from Salesforce sources |
| `sf2loki_decode_errors` | Counter | `reason`, `topic` | Total Avro/payload decode errors |
| `sf2loki_loki_push` | Counter | `outcome` | Total Loki push attempts (`success` or `retried`) |
| `sf2loki_loki_entries_dropped` | Counter | `reason`, `io.m7kni.exporter.collector.name`, `event_type`, `org` (when configured) | Entries discarded after permanent Loki rejection (`bad_request` or `oversized_413`) or when the egress budget is exhausted in drop mode (`budget`). The `org` label is the configured name, not the Salesforce org ID. |
| `sf2loki_deadletter_entries_written` | Counter | `reason` | Dropped entries written to the [dead-letter spool](../deployment/dead-letter.md). |
| `sf2loki_deadletter_bytes_written` | Counter | (none) | NDJSON row bytes written to the spool, excluding segment headers. |
| `sf2loki_deadletter_write_errors` | Counter | (none) | Dropped entries that capture failed to write. |
| `sf2loki_archive_objects` | Counter | `outcome` | Archive object write attempts, `success` for confirmed and `unconfirmed` otherwise (registered only when `sink.archive` is configured). |
| `sf2loki_archive_bytes` | Counter | (none) | Stored bytes of confirmed archive objects, after compression if enabled (registered only when `sink.archive` is configured). |
| `sf2loki_archive_write_duration` | Histogram | (none) | Archive object write attempt duration in seconds (registered only when `sink.archive` is configured). |
| `sf2loki_archive_entries_dropped` | Counter | `reason` | Entries leaving the archive step without a confirmed write in `on_error: drop` mode (`write_failed`; registered only when `sink.archive` is configured). |
| `sf2loki_archive_failing` | Gauge | `lane` | 1 after an unconfirmed archive write in the lane, 0 after success; independent of Loki readiness (registered only when `sink.archive` is configured). |
| `sf2loki_pipeline_entries_abandoned` | Counter | `reason` | Log entries left for replay when shutdown abandons a retryable push (`reason="shutdown"`). The affected checkpoint keys do not advance until the next run. |
| `sf2loki_loki_push_duration_seconds` | Histogram | (none) | Duration of Loki push requests in seconds |
| `sf2loki_loki_bytes_pushed` | Counter | (none) | Total bytes pushed to Loki |
| `sf2loki_last_push_success_timestamp_seconds` | Gauge | (none) | Unix ts of the last successful Loki push |
| `sf2loki_ingest_lag_seconds` | Histogram | `io.m7kni.exporter.collector.name`, `event_type`, `org` (multi-org only) | `now - event timestamp` (the ingest-lag SLI). Buckets reach 24h because EventLogFile can arrive hours late. Use the `io.m7kni.exporter.collector.name` label to keep scheduled delivery separate from realtime lag. |
| `sf2loki_last_replay_commit_timestamp_seconds` | Gauge | `topic`, `org` (multi-org only) | Unix ts of the last committed replay_id |
| `sf2loki_pubsub_pending_credits` | Gauge | per topic | Pending Pub/Sub flow-control credits |
| `sf2loki_pubsub_reconnects` | Counter | per topic | Total Pub/Sub stream reconnects |
| `sf2loki_pubsub_replay_fallbacks` | Counter | per topic | Subscriptions restarted with a fallback replay preset after an invalid/expired replay id |
| `sf2loki_pubsub_stream_stalls` | Counter | per topic | Pub/Sub streams force-reconnected by the keepalive watchdog |
| `sf2loki_salesforce_api_throttled` | Counter | per api | Salesforce REST calls rejected with `REQUEST_LIMIT_EXCEEDED` |
| `sf2loki_pubsub_stream_up` | Gauge | per topic | 1 while a topic's subscribe stream is connected and healthy, 0 while erroring/reconnecting (initialized to 0 on topic start) |
| `sf2loki_pubsub_stream_errors` | Counter | `topic`, `reason`, `org` (multi-org only) | Pub/Sub subscribe stream errors by bounded reason (`delivery_limit_exceeded`, `invalid_replay_id`, `invalid_argument`, `managed_config_error`, `unauthenticated`, `stream_stalled`, `grpc_error`, `stream_error`). Exported with `_total` suffix. |
| `sf2loki_watermark_timestamp_seconds` | Gauge | `io.m7kni.exporter.collector.name`, `object`, `org` (multi-org only) | Unix ts of the current polling watermark. A timestamp without an offset is read as UTC. |
| `sf2loki_watermark_stalls` | Counter | per collector/object | Poll cycles that made no progress because a full page shared one timestamp boundary (a compound-cursor stall would silently drop newer data) |
| `sf2loki_pubsub_managed_commits` | Counter | `topic`, `outcome` | Managed-subscription replay commits: `sent` (written to the stream), `confirmed` or `failed` (Salesforce's commit response) |
| `sf2loki_pubsub_managed_held` | Counter | `topic`, `reason` | Records on a managed subscription that were not delivered (`dropped`, `undecodable` or `filtered`) and so hold its server-side cursor until the next reconnect, which sf2loki forces (see [Alerts](alerts.md#managed-subscription-cursor-held)) |
| `sf2loki_pubsub_decode_stalls` | Counter | per topic | Topics stuck making zero progress — consecutive batches at 100% decode failure, or repeated schema-fetch failures |
| `sf2loki_checkpoint_load_errors` | Counter | per collector | Unreadable stored checkpoints that fell back to a replay preset (Pub/Sub) or the lookback window (SOQL-polled objects, EventLogFile, ApexLog). Polling sources count an unreadable checkpoint once per key until the source restarts or a read returns a valid value or reports the key missing. A missing checkpoint does not count. The fallback alone does not increment `sf2loki_soql_poll_errors`. |
| `sf2loki_auth_refreshes` | Counter | (none) | Total Salesforce OAuth token refreshes |
| `sf2loki_auth_errors` | Counter | (none) | Total Salesforce auth errors |
| `sf2loki_schema_cache_size` | Gauge | (none) | Avro schemas in the codec cache |
| `sf2loki_queue_depth` | Gauge | (none) | Depth of the internal event queue |
| `sf2loki_eventlogfile_files_processed` | Counter | per event type | EventLogFile records downloaded and parsed |
| `sf2loki_eventlogfile_rows_ingested` | Counter | per event type | CSV rows ingested from EventLogFiles |
| `sf2loki_label_cardinality_exceeded` | Counter | `event_type`, `label` | First overflow of a promoted EventLogFile column; new values route to metadata. Increments once per type and column per source instance. |
| `sf2loki_eventlogfile_download_bytes` | Counter | `event_type` | Bytes downloaded from EventLogFile LogFile endpoints |
| `sf2loki_eventlogfile_download_errors` | Counter | `reason` | EventLogFile listing/download errors |
| `sf2loki_soql_poll_errors` | Counter | `io.m7kni.exporter.collector.name`, `object` | Failed SOQL poll cycles |
| `sf2loki_apexlog_logs_ingested` | Counter | (none) | ApexLog debug logs ingested |
| `sf2loki_apexlog_download_bytes` | Counter | (none) | Bytes downloaded from ApexLog Body endpoints |
| `sf2loki_apexlog_bodies_skipped` | Counter | per reason | ApexLog bodies not shipped (over `max_body_bytes` or download error) |
| `sf2loki_apexlog_download_errors` | Counter | per reason | ApexLog body download errors |
| `sf2loki_timestamp_fallbacks` | Counter | per collector | Entries whose event timestamp was missing/unparseable and a fallback was used |
| `sf2loki_lines_truncated` | Counter | per collector | Log lines truncated to `max_line_bytes` |
| `sf2loki_entries_sampled_out` | Counter | per collector and event type | Rows/events dropped by deterministic per-type sampling |
| `sf2loki_rows_filtered` | Counter | per collector and rule | Rows dropped by transform `drop_row` rules |
| `sf2loki_egress_budget_used_bytes` | Gauge | (none) | Pre-compression bytes counted against the daily egress budget (current UTC day) |
| `sf2loki_egress_paused` | Gauge | (none) | 1 while pushes are paused by the daily byte budget, else 0 |
| `sf2loki_eventlogfile_cycle_seconds` | Gauge | (none) | Wall-clock duration of the last EventLogFile poll cycle |
| `sf2loki_leader` | Gauge | (none) | 1 while this instance holds leadership (or runs standalone), else 0 |
| `sf2loki_salesforce_limit_max` | Gauge | per limit_name | Salesforce org limit maximum (requires `salesforce.limits.enabled: true`) |
| `sf2loki_salesforce_limit_remaining` | Gauge | per limit_name | Salesforce org limit remaining (requires `salesforce.limits.enabled: true`) |
| `sf2loki_salesforce_limits_poll_errors` | Counter | (none) | Total Salesforce `/limits` poll errors |
| `sf2loki_build_info` | Gauge | `version` | Build metadata; value is always 1 |

Per-org instruments may also carry `org` in multi-org deployments even where
it is not listed above. "(none)" means no labels other than a possible `org`.

## Where these are used

- [Dashboards](dashboards.md) — the bundled `sf2loki-connector-health`
  dashboard graphs these metrics (suffixed) from a Prometheus datasource.
- [Alerts](alerts.md) — the Grafana-managed alert pack thresholds several of
  these (ingest lag, Loki push failure rate, org-limit headroom).
- [State & checkpoints](../deployment/state.md) — `sf2loki_watermark_timestamp_seconds`,
  `sf2loki_last_replay_commit_timestamp_seconds`, and `sf2loki_checkpoint_load_errors`
  are the checkpoint-health signals.
- [High availability](../deployment/high-availability.md) — `sf2loki_leader`
  reflects lease ownership under the active-passive coordinator.
