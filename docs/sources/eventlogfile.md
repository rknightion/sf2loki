---
kind: reference
reader: operator
---

# EventLogFile

`sources.eventlogfile` ingests Salesforce's `EventLogFile` CSV exports — the workhorse source:
most Event Monitoring activity (~70 `EventType` values) surfaces only here, not as a stream or a
stored object.

```yaml
sources:
  eventlogfile:
    enabled: true
    interval: Hourly
    event_types:
      - Login
      - API
```

## How it works

1. **List.** A SOQL query pages `EventLogFile` rows (`page_size`, default `1000`) for the
   configured `interval`.
2. **Download.** Each listed `LogFile` blob is downloaded via REST.
3. **Parse - schema-agnostic.** The CSV is parsed from its own header row
   rather than a hardcoded per-`EventType` schema. There is no static
   ~70-type schema table to keep in sync when Salesforce adds or changes EventLogFile columns.
4. **Emit.** One Loki entry per CSV row (`LogEntry`), timestamped from `timestamp_column`
   (default `TIMESTAMP_DERIVED`).

Live ingestion and backfill use the same timestamp selection. If the configured column cannot be
parsed, they try `TIMESTAMP`, then the file's `CreatedDate`. A `CreatedDate` without an offset is
read as UTC. If that fallback is more than `1h` old, the timestamp is set to `5m` before the
current time; if `CreatedDate` cannot be parsed, the current time is used. These time-based
fallbacks can give replayed rows different timestamps, so Loki may not deduplicate them. Check
the CSV timestamp fields and any transforms that change them if you need the original event time.

If Salesforce reports `REQUEST_LIMIT_EXCEEDED` during EventType discovery, the poll skips all
types. If a type is throttled while listing or downloading, types waiting for a concurrency slot
or checkpoint skip listing until the next poll. Types already listing or downloading can finish
unless they also encounter a throttle.

Checkpointing is per file: `{last_created, ids}`. Non-last rows carry the pre-file
checkpoint and only the file's final row carries the advanced checkpoint, so a crash
mid-file re-processes that file from the start (relying on Loki's byte-identical dedup
rather than risking lost tail rows) and a crash mid-download re-lists from the last
committed file.

A bare timestamp is also a valid checkpoint, but has no completed-file IDs. If a checkpoint
cannot be decoded, the daemon warns and resumes from the configured `lookback`; backfill uses
its `--since` boundary instead. Files in that window can be replayed. A failed push still
leaves the stored checkpoint untouched. For a recurring warning, inspect the checkpoint with
[`sf2loki state show`](../deployment/state.md) before attempting a repair.

## Pick one interval

Ingest exactly **one** of `Hourly` or `Daily` — they're redundant copies of the same events, so
ingesting both double-counts. `Daily` is settled (~1 day lag) and works for every org; `Hourly` is
fresher but needs the Event Monitoring hourly opt-in in Setup, and some orgs generate *only*
`Daily` files. Check which your org produces before choosing `Hourly`.

`settle_window` guards against ingesting a half-written blob: files whose `CreatedDate` is newer
than `now - settle_window` are skipped until the next poll. It defaults to `5m` for `Hourly`
(hourly blobs can be listed while Salesforce is still writing them) and `0` for `Daily` (files
land long after the day closes); set it explicitly to override either.

## Wildcard discovery

Use `event_types: ["*"]` to discover and ingest every `EventType` the org produces for the
configured interval, re-checked each poll so newly enabled types appear with no restart. Use
`exclude` to drop categories owned by another source or high-volume types you don't want:

```yaml
sources:
  eventlogfile:
    enabled: true
    interval: Hourly
    event_types: ["*"]
    exclude: [Login]   # owned by eventlog_objects / pubsub instead
```

Explicit entries always win over discovered ones. Discovered types whose category another
enabled source already owns are skipped automatically, with one INFO log per type naming the
category — see
[the overlap guard's wildcard caveat](index.md#one-category-one-source).

## Per-type routing

Each item in `event_types` is either a bare string (uses the global
`sink.loki.structured_metadata_fields`, promotes no labels, `sample: 1.0`) or a per-type object
overriding `structured_metadata_fields`, `labels` and/or `sample` for just that type:

```yaml
sources:
  eventlogfile:
    enabled: true
    event_types:
      - Login                       # bare string: inherits the global structured_metadata_fields
      - name: RestApi
        structured_metadata_fields: [REQUEST_ID, USER_ID]
        labels: [STATUS_CODE]       # only promote low-cardinality columns
```

`structured_metadata_fields` on a per-type entry can inherit (omit / `null`), suppress (`[]`), or
replace the global list for that type only. `labels` is the narrow escape hatch to promote a
genuinely low-cardinality ELF column to a real Loki stream label — config validation rejects
reserved label names and non-identifier names. The daemon and backfill each allow up to
100 distinct values per event type and promoted column by default. New values beyond
`sources.label_value_limit` go to structured metadata and remain in the JSON line.
Previously admitted values stay labelled so a retry uses the same Loki stream within
the same process. The guard resets on daemon restart or a new backfill invocation.
Set the limit to zero only if you deliberately want unbounded promotion.
See [the label-cardinality discipline](index.md#label-cardinality-discipline) before opting in.

!!! warning "Label safety"
    `drop_field` of a column promoted via `labels` is rejected at config load — it would silently
    drop the label. Use `hash`/`mask` instead if you need to redact a promoted column; a
    pseudonymised label is fine. See [PII Redaction & Sampling](pii-and-sampling.md).

## Config keys (`EventLogFileConfig`)

| Key | Default | Notes |
|---|---|---|
| `enabled` | `false` | Enable the source. |
| `interval` | `Hourly` | `Hourly` \| `Daily` — pick one. |
| `event_types` | `[]` | Required when enabled — no sensible "all" default given ~70 types and the either/or model. |
| `exclude` | `[]` | EventTypes to skip when `event_types: ["*"]`; ignored otherwise. |
| `poll_interval` | `1h` | How often to list new files. |
| `lookback` | `24h` | Initial window on first run (no checkpoint). |
| `timestamp_column` | `TIMESTAMP_DERIVED` | Per-row event time column. |
| `page_size` | `1000` | SOQL `LIMIT` for the file-listing query. |
| `settle_window` | `5m` (Hourly) / `0` (Daily) | Skip files newer than `now - settle_window`. |
| `download_max_age` | `24h` | A file whose body keeps failing to download and is older than this is abandoned (checkpoint advances past it) so a permanently-missing file can't wedge the watermark. |
| `concurrency` | `4` | EventTypes processed concurrently per poll cycle; peak memory is roughly `concurrency x 8 MiB` of download spool. |
| `transforms` | `[]` | Redaction/filter rules. See [PII Redaction & Sampling](pii-and-sampling.md). |

## Login/audit categories via this source

The `Login` EventType CSV covers the same `login` category as `LoginEvent` /
`/event/LoginEventStream` (and `LoginHistory`), and `Logout` covers the same
`logout` category as `LogoutEvent` / `/event/LogoutEventStream` - enable exactly
one channel per category under the
[either/or overlap guard](index.md#one-category-one-source).
