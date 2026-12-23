---
kind: guide
reader: operator
---

# Troubleshooting

Common operational issues and their fixes. Start with [`sf2loki doctor`](reference/cli.md#sf2loki-doctor)
for anything that smells like an auth, permissions, or connectivity problem — it isolates which
layer is failing before you go digging.

## Dashboards are dark but the daemon is running

From the daemon's network, start with `curl --fail http://127.0.0.1:8080/statusz` on your
configured probe port. The snapshot separates standby, Salesforce auth trouble, a backed-up
ingestion lane and an egress pause without needing a working collector or a checkpoint-store
connection. Org flags report cached authentication in configuration order. Missing lanes are
`null`, and failure time is elapsed seconds, not a timestamp. Queued bytes are approximate;
they are zero when queue byte accounting is disabled. Checkpoint times are the most recent
acknowledged commits per key (up to 128, newest first), without the keys, cursors or source
watermarks. They are held in memory and start empty after a restart.

Use `/healthz` for liveness and `/readyz` for readiness. A status response can be useful even
when the daemon is not ready; do not use it as a probe or publish the listener outside its
[trusted network](security.md#health-endpoints).

## Authentication fails with "instance_url is not an HTTPS origin"

sf2loki sends the access token to the `instance_url` named in the token response only if that is a
plain `https://` origin on a Salesforce domain (`salesforce.com`, `salesforce.mil`,
`sfcrmproducts.cn`, `force.com`, `cloudforce.com`, `database.com`) or on the same host and port as
`salesforce.login_url`. If you reach Salesforce through a gateway, set `login_url` to the gateway
and have it return that same origin as `instance_url`.

## Pub/Sub subscription permissions

If `doctor` reports `FAIL` for a `pubsub:<topic>` row with `can_subscribe=false`, Salesforce
found the topic but the integration user cannot subscribe. Check that user's subscribe
permissions for the channel. For platform events, check Read access to the event. Rerun
`doctor` to verify that the row reports `PASS`.

## Polling failure logs

For ApexLog listing and standard SOQL object polling, the first two consecutive listing or query
failures are logged at `WARNING`; the third and later failures are logged at `ERROR`. A successful
listing or query resets the count, even when it returns no rows. Salesforce API request-limit
errors are logged separately at `ERROR` and the source waits for the next poll. Check the error
detail, Salesforce permissions and API headroom, then run `doctor` to check the connection.

## Why do I see periodic Pub/Sub reconnects every N minutes?

A sawtooth on `sf2loki_pubsub_reconnects` / `sf2loki_auth_refreshes` at a regular interval is
almost always your org's **session timeout**, not a fault.

!!! tip "This is expected — tune the session timeout, don't chase it as a bug"
    Neither Salesforce OAuth flow (`jwt_bearer` or `client_credentials`) returns `expires_in` or a
    refresh token — the access token's real lifetime is the org's session timeout (Setup →
    Session Settings), which can be as short as 15 minutes. sf2loki handles expiry reactively: it
    re-mints the token on a 401/`UNAUTHENTICATED` and resubscribes from the stored `replay_id`, so
    there's no data loss, just reconnect churn. To reduce the churn, raise the integration user's
    session timeout (a profile-level Session Settings override works) and set
    `salesforce.token_ttl` to match, so sf2loki proactively re-mints before Salesforce kills the
    session.

## Pub/Sub stops delivering with `RESOURCE_EXHAUSTED` (delivery limit exceeded)

When Salesforce rejects a subscription with gRPC `RESOURCE_EXHAUSTED` and trailer
`sfdc.platform.eventbus.grpc.subscription.limit.exceeded` (`You have exceeded the event delivery
limit for your org`), sf2loki logs at `ERROR`, increments
`sf2loki_pubsub_stream_errors{reason="delivery_limit_exceeded"}`, and backs off in minutes (5m up
to 15m, plus jitter) until the rolling 24-hour quota clears.

`DailyDeliveredPlatformEvents` counts **external API deliveries per subscriber** across Pub/Sub
API, CometD and EmpApi clients - internal Apex triggers do not count against delivery limits. Each
external subscriber listening to the same event counts separately against the rolling 24-hour
allocation (or `MonthlyPlatformEventsUsageEntitlement` on orgs with the Platform Events add-on
licence).

Check current headroom with `sf2loki --config config.yaml doctor` (the `limits` row reports
`DailyDeliveredPlatformEvents` and, when present, `MonthlyPlatformEventsUsageEntitlement` whenever
Pub/Sub is enabled) or inspect `sf2loki_salesforce_limit_remaining` and
`sf2loki_salesforce_limit_max` when `salesforce.limits.enabled: true`.

Mitigations:

- **Switch to SOQL polling for stored event objects:** high-volume Event Monitoring channels that
  have a backing object can be polled via `sources.eventlog_objects` instead of Pub/Sub, moving
  consumption from event delivery quota to standard REST API requests.
- **Filter server-side with Salesforce Filtered Custom Event Channels:** Salesforce evaluates
  channel filters before delivery, so filtered-out events do not count against
  `DailyDeliveredPlatformEvents`.
- **Reduce duplicate external subscribers:** each external subscriber on a topic multiplies
  delivery consumption.
- **Platform Events add-on licence:** increases delivery capacity and adds
  `MonthlyPlatformEventsUsageEntitlement`.
- **Prevent post-outage replay storms on quota-constrained topics:** if a delivery-limit outage
  lasts beyond Salesforce's roughly 72-hour replay window, the default `EARLIEST` fallback requests
  up to 72 hours of backlog at once and can immediately re-exhaust the rolling 24-hour quota. Set
  `sources.pubsub.expired_replay_fallback` to `LATEST` for custom platform event or CDC topic globs
  (for example `{"/data/*": LATEST, "/event/*__e": LATEST}`) while keeping `EARLIEST` for RTEM
  streams. See [Expired replay id fallback](sources/pubsub.md#expired-replay-id-fallback).

!!! note "Salesforce Known Issue `W-15085889`"
    The Salesforce Pub/Sub API has a known issue (`W-15085889`) where
    `DailyDeliveredPlatformEvents` can be over-counted relative to actual delivered events. If
    `sf2loki doctor` or `/limits` shows consumption well above event volume multiplied by
    subscriber count, check Salesforce's Known Issues portal for `W-15085889`.

## The container crash-loops with a permission error on startup

This is almost always a secret file uid mismatch.

!!! tip "Secret files must be readable by uid 10001"
    The container runs as a non-root user, uid `10001`. Files under `salesforce.private_key_file`,
    `salesforce.client_secret_file`, `sink.loki.auth_token_file`, and similar `*_file` paths must
    be *readable* by that uid or the service fails fast at startup with an actionable "permission
    denied" error. A root-owned `chmod 0600` key file — the natural way to store a private key —
    is exactly the trap. Fix with:

    ```bash
    chmod 640 secrets/*        # or: chown the files to uid 10001
    ```

    The same applies to the checkpoint state directory, but in the other direction — it must be
    *writable* by uid 10001: `mkdir -p state && chmod 770 state && chown 10001 state` (not a
    permissive `777`).

## My load balancer / orchestrator keeps restarting a healthy standby

You've pointed a liveness/restart check at `/readyz` instead of `/healthz`.

!!! tip "`/readyz` is readiness, not liveness — never wire it to a restart policy"
    `/healthz` is liveness: 200 whenever the process is up, even mid-startup or while standing by
    as an HA standby. `/readyz` is readiness: 200 only once auth has resolved and the pipeline is
    actively running, and it degrades to 503 if Loki pushes have failed continuously past
    `service.unready_after_sink_failing`, when the daily egress byte budget is paused, or when a
    multi-org auth loop fails. On an active-passive HA pair the standby's `/readyz` is
    **503 forever, by design** — it never becomes the leader until the active instance fails. A
    Kubernetes `livenessProbe`, an ECS task-level `healthCheck`, or a Docker `HEALTHCHECK` pointed
    at `/readyz` restart-loops the standby continuously and defeats failover. Use `/readyz` only
    for routing decisions (a Kubernetes `readinessProbe`, an ECS target-group health check) and
    `/healthz` for anything that can restart the process. See
    [High Availability](deployment/high-availability.md) for the full readiness-vs-liveness split.

## A dashboard panel is empty even though sf2loki is running

This is almost always the OpenTelemetry→Prometheus metric-name suffix, not a broken connector.

!!! tip "Check `add_metric_suffixes` before assuming metrics aren't flowing"
    Instruments are created **unsuffixed** in code (e.g. `sf2loki_events_ingested`), but appear in
    Prometheus/Grafana with the standard OTel→Prometheus suffixes — `_total`, `_bucket`, `_count`,
    `_sum` (e.g. `sf2loki_events_ingested_total`). Grafana Cloud's OTLP endpoint adds these by
    default. If you route metrics through your own OpenTelemetry Collector or Grafana Alloy
    instead, keep `add_metric_suffixes` (a.k.a. `AddMetricSuffixes`) enabled on the Prometheus
    exporter — with it off, every panel and alert rule that queries the suffixed name goes
    silently blank. See [Metrics Reference](observability/metrics.md) for the full instrument
    list and which name each expects.

## `sf2loki doctor` says Loki rejected structured metadata

The probe uses the deployment's labels and a sample metadata field, not real event fields. If
Loki rejects it with HTTP 400, `doctor` tries once more without the metadata. A successful bare
probe means Loki accepted the line without metadata, but `doctor` still reports FAIL because the
configured sources may send it. If both probes fail, `doctor` reports the first rejection instead
of guessing which part of the payload Loki rejected.

Check for Loki schema v13 with TSDB and `allow_structured_metadata: true`. Removing configured
field routing does not remove built-in metadata such as log level. Use a backend that accepts
structured metadata. See the [probe limits](reference/cli.md#sf2loki-doctor).

## `sf2loki doctor` reports a short EventLogFile menu / no Hourly files

Expected on an org without the Shield/Event Monitoring add-on.

!!! tip "Free and dev orgs get a fixed EventLogFile subset"
    Without the Shield Event Monitoring add-on, an org produces only the free EventLogFile
    subset — Login, Logout, API Total Usage, Apex Unexpected Exception, and the CORS/CSP-violation
    and hostname-redirect types — at **Daily interval only, 1-day retention**. An
    `event_types: ["*"]` wildcard on such an org silently yields just those types; that's
    discovery working correctly, not a bug. `interval: Hourly` additionally needs the add-on's
    hourly opt-in — expect `doctor`'s `entitlement` check to WARN (not FAIL) when a configured
    type or interval isn't available yet, since it may simply not have produced a file recently.
    The full ~70-type catalogue and RTEM streaming channels require the add-on.

## sf2loki refuses to start with an `OverlapError`

You've enabled the same event category on more than one source.

!!! tip "Fix the overlap, or opt into it deliberately"
    Salesforce exposes the same underlying activity through multiple channels — for example
    `/event/LoginEventStream` (Pub/Sub), `LoginEvent` (SOQL-polled), and `Login` (EventLogFile) are
    the *same records* in three costumes. Ingesting one event category from more than one source
    double-counts it in Loki, so sf2loki's startup overlap guard (`src/sf2loki/sources/overlap.py`)
    refuses to start and lists every colliding category. Either disable all but one source for the
    affected category, or set `sources.allow_overlap: true` if the duplication is deliberate (for
    example, relying on Loki to drop byte-identical entries, or intentionally running both a lean
    real-time stream and a richer batch source side by side).

## Permanently dropped Loki entries and dead-letter replay

When Loki permanently rejects a batch (HTTP 400 or 413), sf2loki drops the affected entries,
increments `sf2loki_loki_entries_dropped`, and advances checkpoints on standard sources so the
pipeline does not stall. If `sink.loki.dead_letter.enabled: true` is configured, dropped entries
are written to local spool segments for offline recovery:

```bash
sf2loki --config config.yaml deadletter list
sf2loki --config config.yaml deadletter replay --dry-run
sf2loki --config config.yaml deadletter replay
```

Segments that fail validation or permanent replay are renamed `.ndjson.failed` so they are not
retried indefinitely; see [Recover Loki Drops](deployment/dead-letter.md) for permissions,
spool budget limits, and route-scope checks.

## Managed Pub/Sub cursor is held (`sf2loki-managed-cursor-held`)

On a [managed subscription](sources/pubsub.md#managed-subscriptions-beta), sf2loki only commits
the server-side cursor after records are delivered (and archived, when enabled). A record that
fails decoding, is rejected by Loki, or hits an egress budget drop holds the cursor and triggers
a forced reconnect. Check `sf2loki_pubsub_managed_held_total` by `topic` and `reason`
(`dropped`, `undecodable`, `filtered`), and resolve the cause before the last confirmed commit
leaves Salesforce's ~72-hour replay retention window. See
[Managed subscription cursor held](observability/alerts.md#managed-subscription-cursor-held).

## `sf2loki state` refuses to run or fails with a lock or conflict error

- **HA coordinator refusal:** `sf2loki state` refuses by default whenever an active-passive
  coordinator (`file_lease`, `k8s_lease`, `s3_lease`, `gcs_lease`) is configured. Stop the leader
  and every standby first, then pass `--force`. See
  [Repairing checkpoints in an HA pair](deployment/state.md#repairing-checkpoints-in-an-ha-pair).
- **Exclusive file lock (`StateFileLockError`):** in standalone mode, stop the daemon before
  editing `state.file.path`, or use `--force` only after confirming no daemon holds the file.
- **Object-store CAS conflict:** another writer updated the S3, GCS or Azure checkpoint object
  concurrently; confirm all writers are stopped and retry.
- **Reserved `__fence_epoch__` key:** `state delete __fence_epoch__` is always rejected. Only
  `sf2loki --config config.yaml state set __fence_epoch__ <N> --force` on a file store is allowed
  for verified epoch repair.

## HA lease, fencing or split-brain errors

- **`stale leader (epoch N) rejected` (`StateFenceError`):** a demoted replica attempted to commit
  checkpoints after losing leadership, or the lease file was lost while the checkpoint file kept a
  higher epoch. Replicas move to standby without exiting; if the lease file was damaged on a file
  store, follow [Recovering a file lease or fence epoch](deployment/high-availability.md#recovering-a-file-lease-or-fence-epoch).
- **`k8s_lease` with `state.store: file` refuses startup:** sf2loki refuses to create a missing
  Kubernetes `Lease` when paired with file checkpoints. Pre-provision an unheld Lease with
  `spec.leaseTransitions` at or above `__fence_epoch__`; see
  [Kubernetes Lease recovery with file checkpoints](deployment/high-availability.md#kubernetes-lease-recovery-with-file-checkpoints).
- **Object-lease (`s3_lease` / `gcs_lease`) errors:** check IAM permissions (`s3:ListBucket` +
  `s3:GetObject`/`s3:PutObject`, or GCS `storage.objects.get`/`create`/`delete`), confirm the
  endpoint enforces conditional writes (`If-None-Match`/`If-Match` or `ifGenerationMatch`) using
  `sf2loki doctor`, and keep replicas from suspending their elapsed clocks.
- **`sf2loki-leader-anomaly` alert:** `sum(sf2loki_leader)` diverged from `1` (0 = leaderless,
  2 = split-brain) or leader telemetry went missing. Check `/statusz` on each replica and verify
  both point at the exact same lease and state store.

## S3 Object Lock archive failures

`sf2loki_archive_failing{lane=...}` switches to `1` after an unconfirmed archive write,
independently of `/readyz`. With `sink.archive.on_error: retry` (default), the affected lane
backs off and blocks Loki delivery until the archive write succeeds; with `on_error: drop`,
entries increment `sf2loki_archive_entries_dropped{reason="write_failed"}` and continue to Loki.
Run `sf2loki --config config.yaml doctor` to verify bucket reachability and permissions; see
[S3 Object Lock Archive](deployment/s3-archive.md).

## Interpreting CLI exit codes

| Exit code | Meaning | Where to look |
|---|---|---|
| `0` | Command succeeded (`doctor` had no FAIL; WARNs are allowed). | Normal completion. |
| `1` | Runtime or preflight failure (`doctor` FAIL, `backfill` push/preview/org-ID failure, `deadletter` failure or rejected rows, `state` lock/HA-refusal/conflict/store error). | Read stderr or the `doctor` FAIL row; see [CLI exit codes](reference/cli.md#exit-codes). |
| `2` | Config, wiring or CLI-input error (invalid YAML, missing secret, `OverlapError`, bad flags, `--config` placed after a non-deadletter subcommand, missing optional backend extra, invalid `state import` JSON). | Run `sf2loki --config config.yaml --check` to isolate config/wiring errors offline. |
