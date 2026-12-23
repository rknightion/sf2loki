---
kind: reference
reader: operator
---

# Pub/Sub streaming

`sources.pubsub` subscribes to the Salesforce Pub/Sub API — a gRPC bidirectional stream carrying
Avro-encoded events — for low-latency, real-time ingestion. Each configured topic runs its own
subscription task.

```yaml
sources:
  pubsub:
    enabled: true
    topics:
      - /event/LoginEventStream
    replay_preset: CUSTOM
```

## How it works

- **One task per topic.** Each topic in `topics` (or discovered via `"*"`) gets its own gRPC
  subscription that decodes Avro payloads against schemas fetched via `GetSchema` on cache miss
  and cached in memory.
- **Checkpointing.** Progress is tracked by `replay_id`, the opaque cursor the Pub/Sub API hands
  back per event. On restart, the source resumes from the last committed `replay_id` per topic —
  never a timestamp — so resumption is exact regardless of clock skew.
- **Flow control.** `default_num_requested` (1–100, default `100`) sets the credit batch size
  requested from the API; Salesforce clamps at 100 and rejects a higher ask. When the internal
  bridge queue backs up (sink outage, slow downstream), the source stops requesting new credits
  — backpressure propagates all the way to the gRPC stream rather than buffering unbounded
  events in memory. `bridge_max_bytes` (default 128 MiB) is the byte budget for that internal
  topic→pipeline bridge queue; `0` disables byte accounting.

## Wildcard discovery

`topics: ["*"]` uses the org's global sObject metadata to find Real-Time Event Monitoring
(RTEM) topics. It finds `*EventStream` channels such as `LoginEventStream`, and `*Event`
channels that appear alongside a matching `*EventStore`. The second rule covers Threat
Detection channels such as `ApiAnomalyEvent` and `SessionHijackingEvent`. The store itself is
never a topic, and a store without a visible streaming twin does not add a topic.

Each discovery pass logs both groups of candidates at INFO before topic filters and
[category ownership](index.md#one-category-one-source) are applied. Being listed in metadata
does not prove the integration user can subscribe. `sf2loki doctor` lists matched stores
whose topics were filtered out by `include` or `exclude`. It checks reachability only for
explicitly configured topics.

## Config keys (`PubSubConfig`)

| Key | Default | Notes |
|---|---|---|
| `enabled` | `true` | Enable the source. |
| `endpoint` | `api.pubsub.salesforce.com:7443` | Pub/Sub API gRPC endpoint. |
| `topics` | `[]` | Explicit topics, or `["*"]` for [wildcard discovery](#wildcard-discovery). |
| `include` / `exclude` | `["*"]` / `[]` | Operator glob filters applied to discovered/explicit topics. |
| `replay_preset` | `CUSTOM` | `LATEST` \| `EARLIEST` \| `CUSTOM`; falls back to `LATEST` when no stored `replay_id` exists. |
| `expired_replay_fallback` | `{}` | Topic glob -> `EARLIEST` \| `LATEST` (most specific matching glob wins, unmatched defaults to `EARLIEST`) when Salesforce rejects a stored `replay_id` as expired or corrupt. See [Expired replay id fallback](#expired-replay-id-fallback). |
| `rediscovery_interval` | `1h` | How often wildcard discovery re-runs while the process is up; `0` discovers only at startup. |
| `default_num_requested` | `100` | Flow-control credit batch size (1–100). |
| `bridge_max_bytes` | `134217728` (128 MiB) | Byte budget for the internal topic→pipeline bridge queue; `0` disables. |
| `sample` | `{}` | Topic glob → keep-fraction map (most specific matching glob wins, unmatched defaults to `1.0`), deterministic by `replay_id`. See [PII Redaction & Sampling](pii-and-sampling.md). |
| `transforms` | `[]` | Redaction/filter rules. See [PII Redaction & Sampling](pii-and-sampling.md). |
| `omit_nulls` | `false` | Strip top-level keys whose value is `null` from the emitted JSON log line before serialisation, without affecting `structured_metadata` or `level` derivation. |
| `level_field` | `null` | Bare field name used to derive the Loki `level` structured metadata value (case-insensitive: `DEBUG`/`FINE`/`FINER`/`FINEST` -> `debug`, `INFO` -> `info`, `WARN`/`WARNING` -> `warn`, `ERROR`/`FATAL`/`CRITICAL`/`SEVERE` -> `error`). Falls back to standard status fields if missing, `null`, or unrecognised. |
| `managed_subscriptions` | `[]` | Opt-in: read listed topics through existing managed subscriptions. See [Managed subscriptions](#managed-subscriptions-beta). |

`replay_preset: EARLIEST` is a one-time catch-up tool (Salesforce retains roughly 72h of replay
history for standard streams) — leave deployments on `LATEST`/`CUSTOM` day to day.

For a malformed or empty locally stored replay id, the source uses `replay_preset` instead of
`expired_replay_fallback`. See [checkpoint value shapes](../deployment/state.md#checkpoint-value-shapes).

## Expired replay id fallback

When Salesforce rejects a stored `replay_id` as expired (older than the roughly 72-hour retention
window) or corrupt (`INVALID_ARGUMENT` with `replayid.corrupted`), sf2loki discards the dead cursor,
logs at `ERROR`, increments `sf2loki_pubsub_replay_fallbacks`, and resubscribes using the topic's
configured `expired_replay_fallback` preset.

By default (`expired_replay_fallback: {}`), every topic falls back to `EARLIEST`. That is safe for
RTEM monitoring streams because they do not consume `DailyDeliveredPlatformEvents` and Loki's
deduplication collapses re-delivered events. For custom platform events and Change Data Capture
topics subject to a tight rolling 24-hour delivery allocation, falling back to `EARLIEST` after a
long outage requests up to 72 hours of backlog at once and can immediately re-exhaust the quota.

Configure `expired_replay_fallback` as a topic-glob map (`fnmatch` case-sensitive, unmatched topics
stay on `EARLIEST`) to opt quota-constrained topics into `LATEST`. Precedence is by specificity
rather than key order: exact topic matches beat wildcards, and among wildcards more literal
characters beat broader globs such as `*` (with pattern length, then map order, breaking ties).
That keeps specific rules intact even when Helm renders `values.yaml` via `toYaml` and sorts map
keys alphabetically (putting `*` before `/`). Quote YAML keys starting with `*` so YAML does not
parse `*` as an alias:

```yaml
sources:
  pubsub:
    topics:
      - "*"
      - /event/Order_Shipped__e
      - /data/AccountChangeEvent
    expired_replay_fallback:
      "/data/*": LATEST
      "/event/*__e": LATEST
```

To use `LATEST` for all topics except specific RTEM streams:

```yaml
sources:
  pubsub:
    expired_replay_fallback:
      "/event/LoginEventStream": EARLIEST
      "*": LATEST
```

Trade-off: `LATEST` prevents a post-outage replay storm at the cost of a deliberate data gap for
events published between the expired cursor and reconnect. Both `EARLIEST` and `LATEST` fallbacks
log at `ERROR` (including `fallback=<preset>`) and increment `sf2loki_pubsub_replay_fallbacks`.
`expired_replay_fallback` applies only to unmanaged `Subscribe` topics; managed subscriptions use
Salesforce's own `errorRecoveryReplay` setting.

## Managed subscriptions (Beta)

By default sf2loki keeps each topic's replay cursor itself, in the
[checkpoint store](../deployment/state.md). A managed event subscription moves that cursor into
Salesforce: the org holds a `ManagedEventSubscription` record for the topic, sf2loki reads it
with the `ManagedSubscribe` RPC, and Salesforce resumes a reconnecting client from the last
replay id sf2loki committed. Salesforce still labels the feature Beta, so it is opt-in and off
by default.

sf2loki never creates, changes or deletes a subscription. Create the record yourself (Tooling or
Metadata API, which needs Customize Application) with `state: RUN`, then name it in config,
by developer name or by record id:

```yaml
sources:
  pubsub:
    topics:
      - /event/Order_Shipped__e
    managed_subscriptions:
      - topic: /event/Order_Shipped__e
        developer_name: sf2loki_orders
```

A managed topic must also be listed in `topics`, and must not be excluded by `include` or
`exclude`: `topics` stays the one list of what is ingested, so the
[overlap guard](index.md#one-category-one-source) and wildcard discovery treat it like any
explicit topic. Topics not named under `managed_subscriptions` keep the ordinary `Subscribe`
path unchanged.

### What advances the cursor

Only a record that reached Loki, or whose [archive](../deployment/s3-archive.md) write was
confirmed, advances a managed cursor. sf2loki commits the highest replay id it can without
passing any earlier record it has not yet delivered, so an earlier record still in flight
always holds the commit back.

A record that is not delivered holds the cursor instead of being skipped. That covers a batch
dropped by the daily [egress budget](cost-controls.md), a record Loki permanently rejects
without a confirmed archive write (including one rejected record inside a batch whose other
records were delivered), and an event whose payload cannot be decoded. Nothing after it commits
on that stream.

A held cursor clears on the next reconnect, when Salesforce replays from the last commit, and
sf2loki forces that reconnect. It keeps a held stream open for 60 seconds after the first held
record, so records ahead of it can still commit, then ends the stream and reconnects. When a
replay holds again before anything commits, as a record that fails every time does, the wait
doubles on each such reconnect up to 30 minutes. It drops back to 60 seconds once a connection
has a position ready to commit, meaning every record up to it was delivered, whether or not
Salesforce has confirmed that commit yet. Records sent again this way are duplicates Loki collapses when they are byte-identical.

A record that fails on every replay stops the cursor for good. Once the last commit is older
than the subscription's replay retention, a reconnect starts from its `errorRecoveryReplay`
instead and can skip events. Watch the `sf2loki_pubsub_managed_held` counter, which shows each
held record and its reason, and alert on a cursor that stays held with the
[held cursor query](../observability/alerts.md#managed-subscription-cursor-held).

For the same reason, configuration that drops records on purpose is rejected at load time for
managed topics: a `sample` rate below 1, or any `drop_row` transform in `sources.pubsub`.
A keepalive's `latest_replay_id` is committed only once every earlier record on the stream has
been delivered, which keeps a quiet subscription's cursor inside the replay retention window.
A keepalive carries no record of its own, so a batch that fails because of another topic's record
does not hold it.

Each stream connection keeps its own commit state. A reconnect discards anything not yet
committed, so a commit never outlives the stream it was meant for. A graceful stop closes the
streams first, so records the pipeline still pushes while it drains are delivered but not
committed. Salesforce sends them again after the restart: delivery is at-least-once.

### What changes and what does not

- The start position comes from the subscription's `defaultReplay`, and an expired cursor from
  its `errorRecoveryReplay`. `replay_preset`, `expired_replay_fallback` and the checkpoint store
  play no part for a managed topic, and no `pubsub:<topic>` checkpoint is written for it.
- A managed subscription belongs to one client: Salesforce does not share it between clients
  for the same org, so it is not a consumer group. Run one active instance per subscription;
  [high availability](../deployment/high-availability.md) stays active-passive. Fencing covers
  the checkpoint store only, but a managed commit only ever covers records the committing
  instance delivered.
- Setting a subscription's state to `STOP` halts delivery and clears its committed replay ids.
- Salesforce allows 200 managed subscriptions per org, and the usual Pub/Sub allocations and
  the 100-event request cap still apply.
- Salesforce documents managed subscriptions for platform events, change events and channels.
  Confirm that your topic delivers through one in your own org before relying on it.

### Checks and metrics

`sf2loki doctor` adds a `pubsub-managed:<topic>` row per subscription. It fails when the record
is missing, is not in state `RUN`, or delivers a different `topicName`. Reading the record
needs View Setup and Configuration; without it the row is a `WARN` that it could not verify.
At runtime a rejected subscribe logs at ERROR and retries with backoff.

`sf2loki_pubsub_managed_commits` counts commits written to the stream (`outcome="sent"`) and
Salesforce's answers (`confirmed` or `failed`); a failed commit also logs at ERROR.
`sf2loki_last_replay_commit_timestamp_seconds` moves on each confirmed commit.

## Custom platform events and Change Data Capture

The Pub/Sub source subscribes to **any explicit topic**, not only the RTEM monitoring streams —
your own custom platform events and Change Data Capture (CDC) channels stream to Loki with no
engine change. See
[`examples/presets/custom-platform-events.yaml`](https://github.com/rknightion/sf2loki/blob/main/examples/presets/custom-platform-events.yaml).

| Shape | Example | What it is |
|---|---|---|
| `/event/<Name>__e` | `/event/Order_Shipped__e` | a custom platform event (your app's own event) |
| `/data/<Object>ChangeEvent` | `/data/AccountChangeEvent` | CDC on a standard object |
| `/data/<Object>__ChangeEvent` | `/data/Employee__ChangeEvent` | CDC on a custom object (`__c` → `__ChangeEvent`) |
| `/data/<Name>__chn` | `/data/MyChannel__chn` | a custom channel (a curated CDC/platform-event bundle) |

```yaml
sources:
  pubsub:
    enabled: true
    replay_preset: LATEST
    topics:
      - /event/Order_Shipped__e
      - /data/AccountChangeEvent
    # do NOT use "*" here — that discovers RTEM streams, not your custom/CDC channels
```

!!! warning "Allocations"
    Unlike the RTEM monitoring streams, custom platform events and CDC events count against your
    org's event-delivery / event-publishing allocations. A busy CDC object (every `Account`
    write, for example) can dwarf RTEM volume — subscribe to the specific channels you need
    rather than `"*"`, use `sources.pubsub.sample` if one channel is still too hot, and consider
    `sources.pubsub.expired_replay_fallback` set to `LATEST` for those channels so a long outage
    does not trigger a 72-hour replay storm. See [Cost Controls](cost-controls.md) for the
    sink-side ceiling.

!!! note "CDC bitmap fields ship unexpanded"
    `/data/…ChangeEvent` payloads carry `ChangeEventHeader.changedFields` / `nulledFields` as
    their raw encoded bitmap strings — sf2loki does not expand them into field-name lists. The
    rest of the change event (changed field values, `ChangeEventHeader.entityName`, `changeType`,
    `commitTimestamp`, …) ships as-is. Event time comes from `ChangeEventHeader.commitTimestamp`
    when there's no `EventDate`/`CreatedDate`.

Custom platform events and CDC do not overlap with Real-Time Event Monitoring or EventLogFile
categories. The [startup overlap guard](index.md#one-category-one-source) does reject an
explicit single-object CDC topic, such as `/data/AccountChangeEvent`, alongside SOQL polling
of the same object. It does not infer membership of bundled channels such as
`/data/ChangeEvents` or `/data/MyChannel__chn`. See
[Polling or Change Data Capture](eventlog-objects.md#polling-or-change-data-capture).
