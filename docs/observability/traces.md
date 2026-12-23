---
kind: guide
reader: operator
---

# Stage traces

Enable traces when metrics show slow or failing ingestion but do not show which stage is waiting.
Traces are off by default. They time work for the connector, not individual Salesforce events.

## Send traces to an OTLP HTTP receiver

Use the same collector and authentication as for [metrics](metrics.md) unless your deployment
routes the two signals separately:

```yaml
service:
  telemetry:
    enabled: true
    endpoint: http://alloy:4318/v1/metrics
    auth: none  # Only for an unauthenticated receiver on a trusted network.
    traces_enabled: true
    trace_sample_ratio: 0.1
```

With this config, traces go to `http://alloy:4318/v1/traces` (`traces_enabled: true`
requires `service.telemetry.enabled: true`). The same rule preserves a path
prefix, so `https://collector.example/otlp/v1/metrics` becomes
`https://collector.example/otlp/v1/traces`. Derivation requires the metrics URL to end in
`/v1/metrics` with no query, fragment or whitespace. Set `traces_endpoint` to a full OTLP/HTTP URL when the metrics URL
does not match or the traces receiver is elsewhere. Both routes receive the configured
telemetry headers, so send them only to receivers you trust. Do not put credentials in either
URL. See the [config reference](../config-reference.md) for header and authentication settings.

Run `sf2loki --config config.yaml doctor` from the connector's network to check the traces
route. The `traces` row checks reachability and authorisation with an empty protobuf request.
A pass does not prove that the collector stores or forwards spans. To confirm that, look for
`elf.poll_cycle` or `loki.push` in the trace backend after sampled ingestion work runs.

## Read the stages

An EventLogFile poll span covers discovery and the concurrent per-type workers. The download
child measures fetching one file. The parse child measures the streaming parser's lifetime,
which can include waiting for downstream capacity. A Big Object span covers a whole drain
segment, not each SOQL page or row. Loki records one event per push attempt, including the
successful attempt and any parsed retry delay. A separate checkpoint span times the store's
batch write. No tracing context crosses the queue: push and checkpoint spans start their own
traces, not child spans of a Salesforce poll. Use their times and shared service resource (`service.name` and any configured
`resource_attributes`) to compare them, not trace IDs to follow a particular record.
Traces keep `service.version` on their OTLP resource for per-span build attribution,
whereas metrics omit it from the metrics resource and expose version via
`sf2loki_build_info` (see [Querying the build version](metrics.md#querying-the-build-version)).

Stage names are fixed: `elf.poll_cycle`, `elf.event_type`, `elf.download`, `elf.parse`,
`eventlog_objects.drain_segment`, `loki.push` (with `retry_attempt` span events), and
`checkpoint.commit_many`. Span metadata contains operational counts, attempt numbers and status,
not event fields, record IDs, checkpoint values, URLs, credentials or exception messages. Keep
custom resource attributes free of private values too. For consistent authentication between
the exporter and `doctor`, configure headers in `service.telemetry` rather than with SDK
environment overrides that `doctor` does not read.

Sampling applies to root traces; children follow the root decision. `trace_sample_ratio`
defaults to `1.0` (sample all roots when enabled); `0.0` samples none. Sampling does not change which events are sent to Loki or
when their checkpoints advance. Start low for busy deployments: volume depends on files,
drain segments and batches, and collector ingest or trace retention can add cost. Shutdown
drains pending spans on a best-effort basis; spans are not durable and should not be used as
an audit log.
