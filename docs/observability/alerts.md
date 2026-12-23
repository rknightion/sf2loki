---
kind: reference
reader: operator
---

# Alerts

sf2loki ships a hand-authored **Grafana-managed** alert + recording rule
pack under
[`deploy/grafana/rules/`](https://github.com/rknightion/sf2loki/blob/main/deploy/grafana/rules/)
(`rules.alerting.grafana.app/v0alpha1`) — `recording/` and `alerting/`, one
resource per file. There is no generator; edit the YAML directly.

Only `severity` and `service` labels are set on every rule — routing to a
contact point is left to your notification policy.

## Recording rules

These evaluate a LogQL query against Loki every 60s and record the result as
a Prometheus series (via `targetDatasourceUID: grafanacloud-prom`), so
dashboards and alerts can read a cheap metric instead of re-scanning logs.

!!! warning "Use a window wider than EventLogFile delivery lag"
    The rules query event time, not ingestion time. The twelve-hour window is for Hourly files.
    For Daily files or longer delays, widen the LogQL range and Grafana relative time range
    together and adjust the thresholds. See [Metrics](metrics.md) for the lag signal.

Replace references to these four `:count5m` metrics with `:count12h` and retune count-based
thresholds for twelve hours. Rule `metadata.name` UIDs stay `sf2loki-rec-*-5m`, so applying the
updated files replaces existing rules rather than installing duplicate evaluations.

| Rule file | Recorded metric | Source query |
|---|---|---|
| `sf2loki-rec-login-failures-12h.yaml` | `sf2loki_login_failures:count12h` | Failed `Login` events (`LOGIN_STATUS` ≠ `LOGIN_NO_ERROR`), 12h |
| `sf2loki-rec-apex-callout-errors-12h.yaml` | `sf2loki_apex_callout_errors:count12h` | `ApexCallout` events with `SUCCESS="0"`, 12h |
| `sf2loki-rec-events-12h.yaml` | `sf2loki_events:count12h` | All events, `by (source, event_type)`, 12h |
| `sf2loki-rec-api-usage-12h.yaml` | `sf2loki_api_usage:count12h` | `ApiTotalUsage` events, `by (API_FAMILY)`, 12h |

## Alert rules

| Rule | Severity | Signal | Datasource |
|---|---|---|---|
| `sf2loki-login-failure-spike` | warning | More than 720 EventLogFile login failures over twelve hours | Loki (`grafanacloud-logs`) |
| `sf2loki-apex-callout-error-rate` | warning | EventLogFile `ApexCallout` error rate above 10% over twelve hours, with at least 20 callouts | Loki (`grafanacloud-logs`) |
| `sf2loki-api-limit-low` | critical | Operational Salesforce org-limit headroom below 10% per `(instance, org, limit_name)`, ignoring `Max == 0` (`sf2loki_salesforce_limit_remaining` / `sf2loki_salesforce_limit_max`) | Prometheus/OTLP (`grafanacloud-prom`) |
| `sf2loki-ingest-lag-high` | warning | Per-deployment `(io_m7kni_exporter_collector_name, org)` Pub/Sub or ApexLog p95 ingest lag above 15m, sustained 10m | Prometheus/OTLP (`grafanacloud-prom`) |
| `sf2loki-ingest-lag-high-bulk` | warning | Per-deployment `(io_m7kni_exporter_collector_name, org)` EventLogFile or Event Log Objects p95 ingest lag above 12h, sustained 10m | Prometheus/OTLP (`grafanacloud-prom`) |
| `sf2loki-loki-push-failing` | critical | Per-instance Loki push failure rate above 5% over 5m (`sf2loki_loki_push_total`) | Prometheus/OTLP (`grafanacloud-prom`) |
| `sf2loki-managed-cursor-held` | warning | A managed subscription's cursor (`topic`, `org`) has been held with no confirmed commit for an hour (30m pending) | Prometheus/OTLP (`grafanacloud-prom`) |
| `sf2loki-no-recent-push` | critical | Per-instance last successful Loki push is more than 10m old, or no push gauge is available in the 30m lookback | Prometheus/OTLP (`grafanacloud-prom`) |
| `sf2loki-leader-anomaly` | critical | Latest states in the last 5m per deployment show other than one active leader, or no leader gauge is available | Prometheus/OTLP (`grafanacloud-prom`) |
| `sf2loki-soql-poll-errors` | warning | SOQL poll errors in 15m per `(instance, org, io_m7kni_exporter_collector_name, object)` (`sf2loki_soql_poll_errors_total`) | Prometheus/OTLP (`grafanacloud-prom`) |
| `sf2loki-limits-poll-errors` | warning | Salesforce `/limits` poll errors in 15m per `(instance, org)` (`sf2loki_salesforce_limits_poll_errors_total`) | Prometheus/OTLP (`grafanacloud-prom`) |
| `sf2loki-watermark-stalls` | warning | Polling watermark stalled in 15m per `(instance, org, io_m7kni_exporter_collector_name, object)` (`sf2loki_watermark_stalls_total`) | Prometheus/OTLP (`grafanacloud-prom`) |
| `sf2loki-pubsub-topic-stale` | warning | No Pub/Sub event or keepalive on `(org, io_m7kni_exporter_collector_name, topic)` for over 10m, sustained 10m (`io_m7kni_exporter_collector_last_success_timestamp_seconds`) | Prometheus/OTLP (`grafanacloud-prom`) |
| `sf2loki-pubsub-stream-down` | critical | Pub/Sub stream down (`sf2loki_pubsub_stream_up < 1`) per `(org, topic)` for 10m | Prometheus/OTLP (`grafanacloud-prom`) |
| `sf2loki-pubsub-delivery-limit` | critical | Salesforce rejected Pub/Sub delivery with `delivery_limit_exceeded` in 1h while the stream stays down (`sf2loki_pubsub_stream_errors_total`) | Prometheus/OTLP (`grafanacloud-prom`) |

`sf2loki-login-failure-spike` and `sf2loki-apex-callout-error-rate` query
Loki directly; the other connector-health alerts read the metrics
documented in [Metrics](metrics.md), via the companion
[`sf2loki-connector-health.json`](dashboards.md#the-dashboard-suite)
dashboard.

Bulk-source lag of several hours is normal. The bulk threshold fits Hourly
EventLogFile delivery. For Daily files, disable the bulk rule or extend the
[histogram buckets](metrics.md) past 24h and set a threshold above the expected
delivery delay. Raising the threshold alone does not extend the histogram.

The push and leader alerts use `NoData: Alerting`: losing all matching health
telemetry is not evidence of a healthy connector. The push alert also covers
a connector that has never pushed successfully; intentionally idle deployments
may need to tune or silence it. The leader query uses the latest state per
replica so a recorded demotion replaces an earlier `1`, rather than carrying
that `1` forward as a range maximum. Missing telemetry for just one replica is
not an all-series No Data event. Traffic-based alerts keep their own No Data policy.

!!! warning "Counter and histogram alerts need suffixed names + `add_metric_suffixes`"
    Both ingest-lag alerts (`sf2loki-ingest-lag-high`, `sf2loki-ingest-lag-high-bulk`),
    `sf2loki-loki-push-failing`, `sf2loki-managed-cursor-held`, `sf2loki-soql-poll-errors`,
    `sf2loki-limits-poll-errors`, `sf2loki-watermark-stalls`, and `sf2loki-pubsub-delivery-limit`
    query the OpenTelemetry-to-Prometheus **suffixed** metric names (`sf2loki_loki_push_total`,
    `sf2loki_ingest_lag_seconds_bucket`, `sf2loki_pubsub_managed_held_total`,
    `sf2loki_soql_poll_errors_total`, `sf2loki_salesforce_limits_poll_errors_total`,
    `sf2loki_watermark_stalls_total`, `sf2loki_pubsub_stream_errors_total`).
    If you route metrics through your own Collector or Grafana Alloy instead of
    Grafana Cloud's OTLP endpoint, `add_metric_suffixes` must stay enabled or
    those queries have no matching series and remain quiet. Gauge-based alerts
    (`sf2loki-api-limit-low`, `sf2loki-no-recent-push`, `sf2loki-leader-anomaly`,
    `sf2loki-pubsub-topic-stale`, `sf2loki-pubsub-stream-down`)
    query gauge names, including the `_seconds` unit suffix on the shared last-success metric. See
    [Metric-name suffixes](metrics.md#metric-name-suffixes).

## Grouping and limit scoping

- **Multi-deployment and multi-org isolation**: connector-health alerts preserve `org`
  (when configured) and OTel-promoted deployment labels (`job`, `instance`,
  `deployment_environment_name`, `deployment_environment`, `k8s_cluster_name`,
  `k8s_namespace_name`, `service_namespace`) so independent deployments do not mask
  stalls or dilute failure rates. PromQL silently omits grouping labels that are not
  present on a series, so single-deployment and single-org setups still match.
- **HA leadership (`sf2loki-leader-anomaly` and `sf2loki-no-recent-push`)**:
  `sf2loki-leader-anomaly` groups by deployment labels
  (`job`, `deployment_environment_name`, `deployment_environment`, `k8s_cluster_name`,
  `k8s_namespace_name`, `service_namespace`) and intentionally omits `instance` so
  an active-passive HA pair sums to `1` while separate deployments stay isolated. Set
  `service.telemetry.resource_attributes` (for example `deployment.environment.name` or
  `service.namespace`) if multiple independent deployments share one Grafana stack.
  `sf2loki-no-recent-push` restricts evaluation to active leaders
  (`last_over_time(sf2loki_leader[30m]) == 1`) so a demoted HA standby whose push
  gauge stays static after failover does not false-alert.
- **Pub/Sub topic health (`sf2loki-pubsub-topic-stale`, `sf2loki-pubsub-stream-down`, and
  `sf2loki-pubsub-delivery-limit`)**: these rules group by deployment labels plus `org` and
  `topic` (and `io_m7kni_exporter_collector_name` on `sf2loki-pubsub-topic-stale`) and intentionally omit `instance`.
  Because OpenTelemetry synchronous gauges keep exporting their last written value on a demoted HA
  standby, taking `max by (...)` across replicas lets the active leader's healthy stream override
  a standby's frozen old value after failover. Both `sf2loki-pubsub-topic-stale` and
  `sf2loki-pubsub-stream-down` use `for: 10m`, clearing Salesforce's 270s keepalive interval
  during startup and routine session refreshes. `sf2loki_pubsub_stream_up` initialises to `0` at
  task start, so the stream-down rule covers a topic that never connects. The stale-topic rule has
  no last-success series for that topic.
- **Operational limits filter (`sf2loki-api-limit-low`)**: Salesforce `/limits` returns
  40 to 60 quotas, many of which are unused or have `Max == 0`. The rule filters
  `sf2loki_salesforce_limit_max > 0` and scopes `limit_name` to operational quotas
  (`DailyApiRequests`, `DailyDeliveredPlatformEvents`,
  `MonthlyPlatformEventsUsageEntitlement`, `DailyStreamingApiEvents`,
  `DailyGenericStreamingApiEvents`, `DailyAsyncApexExecutions`, `DataStorageMB`,
  `FileStorageMB`) while keeping `(instance, org, limit_name)` in the result so
  notifications name the breaching org and limit. Pair this with
  `sf2loki-limits-poll-errors`, because OTel keeps exporting the last cached limit
  gauges if `/limits` polling starts failing.

## Managed subscription cursor held

`sf2loki-managed-cursor-held` covers [managed subscriptions](../sources/pubsub.md#managed-subscriptions-beta).
It fires when records keep holding a subscription's cursor and no commit has been confirmed for an hour,
which is what a record that fails on every replay looks like. A single held record clears on the forced
reconnect and commits again, so it does not fire. With no managed subscription configured the query
returns nothing and the rule stays `Ok`.

```promql
sum by (topic, org, job, deployment_environment_name, deployment_environment, k8s_cluster_name, k8s_namespace_name, service_namespace) (increase(sf2loki_pubsub_managed_held_total{job="sf2loki"}[1h])) > 0
unless on (topic, org, job, deployment_environment_name, deployment_environment, k8s_cluster_name, k8s_namespace_name, service_namespace)
  (time() - max by (topic, org, job, deployment_environment_name, deployment_environment, k8s_cluster_name, k8s_namespace_name, service_namespace) (sf2loki_last_replay_commit_timestamp_seconds{job="sf2loki"})) < 3600
```

The rule has a 30 minute pending period. The `reason` label on `sf2loki_pubsub_managed_held_total` says
why records were held: `dropped` (the daily egress budget, or a record Loki rejected), `undecodable` or
`filtered`. Fix the cause before the last commit leaves the replay retention window, roughly 72 hours.

## Datasource UIDs

Grafana-managed rules can't template datasources, so every rule embeds a
UID directly: `grafanacloud-logs` for Loki, `grafanacloud-prom` for
Prometheus — the Grafana Cloud defaults. On self-hosted Grafana, replace
both UIDs in each YAML file with your own before pushing.

## Applying with gcx

```bash
gcx resources validate -p deploy/grafana/rules/
gcx resources push     -p deploy/grafana/rules/
```

## Editing

Copy an existing file, change `metadata.name` and `spec.title`, and adjust
the `expressions` map - the alerting condition is the leaf `threshold`
expression (`C`) evaluated against the query result (`A`, or the intermediate
`math` expression `B` in `sf2loki-leader-anomaly`). `source: true` marks the
condition and belongs on `C`: on `A`, Grafana ignores the threshold and fires on any non-zero value. Keep the
datasource-UID and metric-suffix caveats above in mind. Re-validate and push
after any change.

## When an alert fires

For `sf2loki-loki-push-failing` or `sf2loki-no-recent-push`, check the Loki drop counter separately.
A permanent rejection can discard rows even when the connector is still pushing. If local capture
is enabled, follow [Recover dropped Loki entries](../deployment/dead-letter.md) rather than
rewinding a checkpoint to recover the rejected rows.

If a checkpoint is the poison record blocking the pipeline queue (a likely
cause behind `sf2loki-no-recent-push` or either ingest-lag alert), see
[State & checkpoints](../deployment/state.md) for how to inspect and advance
it with `sf2loki state`. For active-passive deployments, `sf2loki_leader`
(see [Metrics](metrics.md)) shows which instance currently holds the lease —
check [High availability](../deployment/high-availability.md) if pushes stop
after a failover.

For `sf2loki-pubsub-delivery-limit`, `sf2loki-pubsub-topic-stale`, or `sf2loki-pubsub-stream-down`,
check `sf2loki_pubsub_stream_errors_total` by `reason` and see
[Pub/Sub delivery limit exceeded](../troubleshooting.md#pubsub-stops-delivering-with-resource_exhausted-delivery-limit-exceeded)
for headroom checks and mitigations.
