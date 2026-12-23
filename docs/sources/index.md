# Sources

`sf2loki` ships four pluggable sources under `sources:` in `config.yaml`. Three of them cover the
same underlying Salesforce activity through different channels; the fourth is a standalone
opt-in.

| Source | Config key | Mechanism |
|---|---|---|
| Pub/Sub streaming | `sources.pubsub` | gRPC + Avro, real-time event stream (e.g. `/event/LoginEventStream`) |
| SOQL-polled objects | `sources.eventlog_objects` | SOQL polling of any queryable sObject on a timestamp watermark |
| EventLogFile (CSV) | `sources.eventlogfile` | lists + downloads `EventLogFile` CSV blobs, one row per `LogEntry` |
| ApexLog | `sources.apexlog` | Tooling API polling of Apex debug logs (opt-in, own category) |

The `sf2loki starting` log includes an `apexlog` boolean. In a multi-org deployment it is
`true` when ApexLog is enabled for any configured org.

See [Pub/Sub Streaming](pubsub.md), [SOQL-Polled Objects](eventlog-objects.md),
[EventLogFile](eventlogfile.md), and [ApexLog](apexlog.md) for per-source detail, plus
[PII Redaction & Sampling](pii-and-sampling.md) and [Cost Controls](cost-controls.md) for
cross-cutting controls every source shares.

## One category, one source

Salesforce frequently exposes the same underlying events through more than one channel —
`/event/LoginEventStream` (streamed), `LoginEvent` (stored, pollable), and the `Login`
EventLogFile are the *same records* in three different costumes. Ingesting one event category
from more than one source double-counts it in Loki.

!!! warning "Double-counting"
    Enabling `LoginEvent` under `eventlog_objects` *and* `Login` under `eventlogfile` ingests the
    same login activity twice. `sf2loki` refuses to start rather than silently double-count.

`sf2loki` enforces **one source per event category** with a fail-fast startup guard
(`src/sf2loki/sources/overlap.py`). It normalises monitoring identifiers (Pub/Sub topic
basenames, stored object names and ELF `EventType`s) to a canonical category by
stripping the `EventStream`/`EventStore`/`Event` suffix and lowercasing (`LoginEvent` and
`/event/LoginEventStream` both normalize to `login`). A small alias table
(`_CATEGORY_ALIASES`) covers stems that don't already match their category, e.g. `LoginHistory`
→ `login`. Startup fails with an `OverlapError` listing every colliding category if more than
one source feeds it.

Bypass the guard when the duplication is deliberate (for example, relying on Loki to drop
byte-identical entries, or intentionally running both a lean real-time stream and a richer
EventLogFile feed for the same category — they aren't byte-identical, so both flow):

```yaml
sources:
  allow_overlap: true
```

**Use at most one discovery wildcard per org.** A wildcard source filters its discoveries
against only the categories explicitly configured on the other enabled sources. For example,
Pub/Sub discovery skips the Login stream if EventLogFile explicitly lists `Login`. EventLogFile
also skips discovered types whose categories another source explicitly owns. These filters run
on every discovery pass; they do not remove explicit entries. Startup checks explicit entries
for collisions, and `sources.allow_overlap: true` turns off both the guard and the automatic
category filters.

If enabled Pub/Sub and EventLogFile both contain `"*"` in `sources.pubsub.topics` and
`sources.eventlogfile.event_types`, neither discovery filter knows what the other source will
find. Startup refuses this configuration unless `sources.allow_overlap: true` explicitly
accepts duplicate ingestion. `exclude` lists do not bypass the guard: they cannot prove that
future discoveries will be disjoint.

**Upgrading a dual-wildcard configuration:** Replace either wildcard with an explicit list, or
disable a source you do not need. Keep both wildcards only if you intend to ingest shared
categories twice and set `sources.allow_overlap: true`. Run `sf2loki --check` before restarting
to see the remedies and any affected configuration aliases without connecting to Salesforce.

Custom platform events (`/event/*__e`) and Change Data Capture (`/data/*ChangeEvent`) are
separate from RTEM and EventLogFile categories. Single-object CDC topics are checked against
SOQL polling by object name; see
[Polling or Change Data Capture](eventlog-objects.md#polling-or-change-data-capture).

**Picking a source per category:**

- Use `pubsub` for low-latency, real-time categories that have a streaming topic.
- Use `eventlog_objects` for categories you'd rather poll than stream, or that have no streaming
  channel — including your own custom objects and field history. Each object is listed by name;
  see [Custom objects and field history](eventlog-objects.md#custom-objects-and-field-history).
- Use `eventlogfile` for the ~70 EventType CSVs that aren't exposed as either a stream or a
  stored object (most Event Monitoring data).

## Label cardinality discipline

A startup guard restricts static Loki stream labels to a fixed allowlist:

```text
job, service_name, source, event_type, sf_org_id, environment, org
```

To filter by user, IP or session without creating more streams, select fields in
`sink.loki.structured_metadata_fields`. This copies selected non-null, top-level fields
from the transformed payload into structured metadata and leaves them in the JSON line.
Names match exactly and are case-sensitive: use `UserId`, `Username`, `SourceIp` and
`SessionKey` on RTEM topics that supply them, `CreatedById` for `SetupAuditTrail`, and
CSV column names like `USER_ID`, `SOURCE_IP` and `SESSION_KEY` for EventLogFile. Missing
fields are ignored, so a shared list can cover several source shapes.

For Pub/Sub only, selecting `replay_id` attaches the source's opaque replay cursor as
base64, in the same format as the checkpoint. This is a position for the org and topic,
not a unique event ID. If the payload also has a key named `replay_id`, the source cursor
wins in structured metadata only; the JSON line still contains the transformed payload.
Payload transforms do not edit the cursor. Omit `replay_id` from the list to keep the
cursor out of Loki; checkpointing is unchanged. `schema_id` and `event_uuid` are not
added automatically.

[EventLogFile per-type routing](eventlogfile.md#per-type-routing) can override the global
metadata list. It also lets you opt into a stream label for a genuinely low-cardinality
column. A runtime guard routes new values to structured metadata once the column's
budget is full. It keeps earlier values labelled within the process to preserve stream
identity on retries. This does not remove existing streams or bound all combinations
of promoted values. Keep per-user, per-IP and per-session fields in metadata from the start.
