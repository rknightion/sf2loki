# SOQL-polled objects

`sources.eventlog_objects` polls **any queryable sObject** via SOQL on a timestamp watermark —
standard EventLog objects (`LoginEvent`, `ApiEvent`), standard security objects (`LoginHistory`,
`SetupAuditTrail`), or your own custom objects (e.g. `MyAudit__c`). Point it at an object plus a
datetime field that only ever increases, and it becomes a watermarked log feed.

```yaml
sources:
  eventlog_objects:
    enabled: true
    objects:
      - name: LoginHistory
        timestamp_field: LoginTime
        poll_interval: 5m
        lookback: 1h
```

## How it works

Each configured object is queried every `poll_interval` as:

```sql
SELECT FIELDS(ALL) FROM <name>
WHERE <timestamp_field> >= <watermark>
ORDER BY <timestamp_field> ASC, Id ASC
LIMIT 200
```

Once a prior `Id` is recorded, follow-up pages use the tiebreak predicate
`(<timestamp_field> > <watermark> OR (<timestamp_field> = <watermark> AND Id > <last_id>))`.

`FIELDS(ALL)` selects every field without hand-listing columns, but Salesforce requires
`LIMIT <= 200` with it — hardcoded by the source, not configurable. When `fields` is
non-empty, the query selects only those listed columns plus the object's dedup key (`Id` on the
ASC path or `EventIdentifier` when `big_object: true`), `timestamp_field`, and `level_field`
(if set), deduplicated case-insensitively. Throughput isn't capped at
200/interval, though: a full page triggers follow-up queries within the same cycle
(drain-until-short-page), so backlogs catch up in one poll.

For standard and custom objects on the ASC path, the `Id` tiebreak lets a poll page through
rows that share a timestamp. State is stored per object under `eventlog_objects:<name>` as
`{"last_ts": ..., "ids": [...]}`. A restart resumes from the last committed checkpoint. On
the ASC path a record with a missing or unparseable timestamp ships without advancing the
watermark. An invalid stored watermark falls back to `lookback` with a warning.

### Late-arriving rows

Salesforce can make a newer row queryable before an older one. Once the saved watermark passes
the older timestamp, later polls cannot see that row. On the ASC path, this can also happen at the
same timestamp if the late row's `Id` sorts before the last recorded `Id`.

`settle_window` gives rows time to become queryable. Both query modes read only timestamps strictly
before local UTC now minus the window, using one millisecond cutoff per poll of an object. Rows
at or above that cutoff wait for a later poll. Keep the connector's host clock synchronised (for
example, with NTP). A clock that runs fast shortens the effective wait.

Use a window long enough for the delay you observe between the configured timestamp and query
visibility, with room for clock skew. A longer window increases ingest lag. Big Objects default
to `5m` because stored RTEM rows are written asynchronously; standard and custom objects default
to `0`. Explicit `0` keeps the unbounded query. The window cannot guarantee completeness:
rows delayed longer than it can still be missed, and it does not rewind a stored watermark.

`lookback` is the initial history depth, not a visibility delay or a repeated scan behind the
watermark. With settling enabled and no usable checkpoint, the first poll starts `lookback`
before its cutoff. Empty polls keep that starting point in memory until a checkpoint is loaded,
so a short lookback does not slide past deferred rows during startup. A restart without a
checkpoint calculates a new starting point.

## Config keys (`EventLogObjectConfig`, per object)

| Key | Default | Notes |
|---|---|---|
| `name` | _required_ | The sObject API name — standard or custom (e.g. `MyAudit__c`). Must be a bare identifier. |
| `timestamp_field` | `EventDate` | Must be set to a real field on a custom object; `EventDate` only exists on EventLog objects. |
| `poll_interval` | `5m` | Duration shorthand (`5m`, `1h30m`), ISO-8601 (`PT5M`), or plain seconds. |
| `lookback` | `1h` | Initial history without a checkpoint, measured back from the first poll's cutoff when settling is enabled. |
| `settle_window` | `5m` for Big Objects, `0` otherwise | Wait before polling rows near the watermark. See [Late-arriving rows](#late-arriving-rows). |
| `big_object` | `false` | See [Big Objects](#big-objects-descending-drain) below. |
| `max_catchup_records` | `200000` | Cap on records buffered per `big_object` DESC drain cycle; `0` = unbounded. Ignored on the `ASC` path. |
| `sample` | `1.0` | Keep-fraction, deterministic by `Id` on the ASC path or `EventIdentifier` on the Big Object path. See [PII Redaction & Sampling](pii-and-sampling.md). |
| `fields` | `[]` | Explicit SOQL field names (or dot-separated relationship paths such as `Log__r.Name`) to select instead of `FIELDS(ALL)`. `Id` (or `EventIdentifier` for `big_object: true`), `timestamp_field`, and `level_field` (if set) are added automatically without case-insensitive duplicates. |
| `omit_nulls` | `false` | Strip top-level keys whose value is `null` from the emitted JSON log line before serialisation, without affecting `structured_metadata` or `level` derivation. |
| `level_field` | `null` | Bare field name used to derive the Loki `level` structured metadata value (case-insensitive: `DEBUG`/`FINE`/`FINER`/`FINEST` -> `debug`, `INFO` -> `info`, `WARN`/`WARNING` -> `warn`, `ERROR`/`FATAL`/`CRITICAL`/`SEVERE` -> `error`). Falls back to standard status fields if missing, `null`, or unrecognised. |

At the source level, `sources.eventlog_objects.transforms` (default `[]`) applies
declarative redaction and filter rules across all polled objects - see
[PII Redaction & Sampling](pii-and-sampling.md).

Requirements: the object must be API-queryable via SOQL, and the integration user (the one
authenticated via JWT bearer / client_credentials) needs read access to it and to
`timestamp_field`.

`eventlog_objects` has no per-object structured-metadata override — it always routes fields via
the global `sink.loki.structured_metadata_fields` list, so add a custom object's high-cardinality
fields there if you want them filterable rather than buried only in the JSON line.

## Custom objects and field history

Polling a custom object, or the change history of any object, works like any other entry here,
but a few things decide whether you get the data you expect.

**Every object is listed by name.** There is no wildcard and no discovery for this source.
Nothing is collected from an object until it has its own entry under `objects`.

**A record and its history are two objects.** `MyAudit__c` holds the records themselves.
`MyAudit__History` holds one row per change to a tracked field, with `Field`, `OldValue` and
`NewValue`. Poll one, the other or both, each as its own entry. Standard objects follow the same
split, but their history object names are not uniform (`AccountHistory` and `CampaignHistory`,
but `OpportunityFieldHistory`), so check the name in Setup's Object Manager or with a describe
call before you add it.

**Salesforce only records history you switch on.** A history object exists only once field
history tracking is enabled on its parent object, and it gets rows only for the fields marked
"Track History". A change to an untracked field leaves no history row, so sf2loki has nothing to
collect. Enabling tracking is not retroactive.

**Pick the timestamp field for what you want to see.**

| Entry | `timestamp_field` | You get |
|---|---|---|
| History object (`*History`, `*FieldHistory`) | `CreatedDate` | One line per tracked field change. History rows are never edited, so `CreatedDate` is the only sensible watermark. |
| Record object, `LastModifiedDate` | `LastModifiedDate` | A full snapshot of the record each time it is created or edited. |
| Record object, `CreatedDate` | `CreatedDate` | Each record once, when it is created. Later edits are not shipped. |

**Polling never sees deletes.** A deleted record drops out of SOQL results, and field history
does not record deletion. If you need creates, updates, deletes and undeletes, use Change Data
Capture instead (below).

**The integration user needs read access.** That means read on the object and field-level read
on every field you want shipped; history objects follow the access of their parent object.
`FIELDS(ALL)` returns only the fields the user can see, so a missing field in Loki is usually a
field-level security gap, not a sync problem.

**Structured metadata names are Salesforce field names.** `sink.loki.structured_metadata_fields`
matches payload keys exactly and case-sensitively, so list `CreatedById`, not `created_by_id`.

### Polling or Change Data Capture

Change Data Capture streams each create, update, delete and undelete of an object over Pub/Sub
(`/data/MyAudit__ChangeEvent` for a custom object), as it happens, with the changed field values.
It needs the object selected under Setup > Change Data Capture, and its events count against the
org's event-delivery allocation; see
[Pub/Sub Streaming](pubsub.md#custom-platform-events-and-change-data-capture).

| | SOQL polling (`eventlog_objects`) | Change Data Capture (`pubsub`) |
|---|---|---|
| Latency | Poll interval plus any configured `settle_window` | Seconds |
| Deletes and undeletes | Not seen | Seen |
| Old values | Only through the history object | Not included, only the new values |
| Allocation cost | API calls only | Counts against event delivery |
| Catch-up after an outage | From the watermark, any distance back | Within the Pub/Sub retention window |

Choose one per object. The [startup overlap guard](index.md#one-category-one-source) rejects
an explicit single-object CDC topic paired with SOQL polling of that object, such as
`/data/MyAudit__ChangeEvent` with `MyAudit__c`. Polling `MyAudit__History` alongside CDC is
allowed: the history rows carry old field values that CDC does not. The guard cannot check
which objects a bundled CDC channel contains. If you deliberately want both feeds for the same
object, `sources.allow_overlap: true` bypasses the guard for all sources in that org.

See [`examples/presets/custom-object-polling.yaml`](https://github.com/rknightion/sf2loki/blob/main/examples/presets/custom-object-polling.yaml)
for a record object, its history object and a standard history object side by side.

## Nebula Logger

Nebula Logger stores application logs in `LogEntry__c` (or `Nebula__LogEntry__c` for the managed
package) after publishing `LogEntryEvent__e` asynchronously via the event bus.

**SOQL polling is the recommended default.** Poll `LogEntry__c` on `CreatedDate` with
`settle_window: 2m`, explicit `fields`, `omit_nulls: true`, and `level_field: LoggingLevel__c`
(see [`examples/presets/nebula-logger.yaml`](https://github.com/rknightion/sf2loki/blob/main/examples/presets/nebula-logger.yaml)
for the validated field list and metadata routing):

- **Payload size:** `LogEntry__c` carries 240 fields (229 custom). `SELECT FIELDS(ALL)` works
  without error, but ~135 fields are populated even on a bare `DEBUG` entry (governor-limit
  snapshots, `Has*__c` flags, and HTML link formulas), so `FIELDS(ALL)` emits ~9.3 KB/line
  (~5.9 KB/line with `omit_nulls: true`). Selecting ~20 core fields with `omit_nulls: true`
  reduces lines to ~720 B (a 92% reduction) and keeps Loki ingestion lean.
- **Level derivation:** `level_field: LoggingLevel__c` maps `DEBUG`/`FINE`/`FINER`/`FINEST` to
  `debug`, `INFO` to `info`, `WARN` to `warn`, and `ERROR` to `error` in Loki structured metadata.
- **EventBus lag:** Nebula Logger's async trigger persists `LogEntry__c` several seconds after
  `Timestamp__c`. Polling on `CreatedDate` with `settle_window: 2m` avoids advancing the watermark
  past late-committing rows.
- **Permissions and user attribution:** Assign Nebula Logger's `LoggerLogViewer` permission set to
  the integration user; `View All Data` alone grants object read without field-level security on
  custom fields. On EventBus-persisted rows, `CreatedById` is Automated Process rather than the
  logging user - add `LoggedByUsernameText__c` or `Log__r.LoggedBy__c` to `fields` if you need user
  attribution.
- **Loki structured metadata keys:** Configure `sink.loki.structured_metadata_fields` with exact
  Salesforce API names (`LoggingLevel__c`, `LogTransactionId__c`). Grafana Cloud Loki normalises
  consecutive underscores to a single underscore when querying (`| LoggingLevel_c="ERROR"`), while
  `level` is queryable directly (`| level="error"`).

### SOQL polling vs filtered Custom Event Channel

If you need sub-minute alerting on `WARN` / `ERROR` entries, create a server-side filtered Custom
Event Channel over `LogEntryEvent__e` (`PlatformEventChannel` with `channelType: "event"`, plus a
`PlatformEventChannelMember` with `selectedEntity: "LogEntryEvent__e"` and
`filterExpression: "LoggingLevel__c = 'ERROR' OR LoggingLevel__c = 'WARN'"` via Tooling API) and
subscribe `sources.pubsub` to `/event/<channel>__chn`. Filtered-out `DEBUG`/`INFO` events are
dropped server-side and do not consume `DailyDeliveredPlatformEvents`.

| | SOQL polling (`LogEntry__c`) | Filtered Custom Event Channel (`/event/<channel>__chn`) |
|---|---|---|
| Latency | `poll_interval` + `settle_window` (minutes) | Seconds |
| Allocation cost | `DailyApiRequests` only (0 event deliveries) | Matched events count against `DailyDeliveredPlatformEvents` |
| Typical line size | ~720 B (explicit `fields` + `omit_nulls: true`) | Full non-null `LogEntryEvent__e` Avro payload with `omit_nulls: true` (~6.5 KB with all ~184 keys) |
| Loki `level` metadata | Mapped from `LoggingLevel__c` via `level_field` | Mapped from `LoggingLevel__c` via `level_field: LoggingLevel__c` |
| Timestamp precision | 1-second (`CreatedDate`) | Millisecond (epoch-ms `CreatedDate`) |
| Correlation field names | `LogTransactionId__c`, `EntryScenarioText__c` | `TransactionId__c`, `EntryScenario__c` |

## Big Objects: descending drain

Stored Real-Time Event Monitoring (RTEM) objects, such as `LoginEvent` and `ApiEvent`, are
Salesforce Big Objects. Set `big_object: true` for stored RTEM objects. Leave it unset for
standard and custom objects such as `LoginHistory`, `SetupAuditTrail` and `MyAudit__c`.

Salesforce REST can return the same placeholder `Id` for every RTEM row. The dedup key is
**`EventIdentifier`**, not `Id`. The integration user needs read access to `EventIdentifier`
and the timestamp field. The checkpoint adds `event_identifiers`, which holds all committed
keys at `last_ts`, including when many rows share that timestamp. The next poll includes that
boundary but does not ship recorded keys again.

Big Objects reject ascending or compound ordering and have no query locator. The source pages
newest-first by timestamp, including the last timestamp of each full page in the next query.
If an entire page shares that timestamp, the source uses `EventIdentifier` ranges at that
timestamp to finish the boundary without an ever-growing exclusion list. It takes the range
bounds from returned keys and does not assume a fixed identifier format. If a returned row
has no usable key or timestamp, or a range query cannot drain the boundary,
the poll fails and retains the stored checkpoint. Check the per-object SOQL warnings for the cause.

The source sweeps the window before shipping, then buffers at most `max_catchup_records`
of the oldest uncommitted rows to ship oldest-first. A later cycle refetches newer overflow.
The cap does not limit the number of committed keys kept at the current watermark.

Rows sharing a timestamp reuse checkpoint snapshots between advances. This keeps the total
snapshot size in a poll proportional to the size of its timestamp groups, including any
previously committed keys in the starting group. The first shipped row at a timestamp can
advance the checkpoint, and a completed retained slice records its final boundary even when the
last rows were filtered or sampled out. A snapshot covers no real rows later in the queue.
A restart can replay rows shipped after the last committed snapshot. If a poll resumes a large
boundary with few new rows, most of that poll's slice can be replayed before the final commit.

On upgrade, an old Big Object checkpoint keeps its timestamp but cannot identify previously
shipped rows from placeholder IDs. Rows still at the boundary can ship once again. The upgrade
cannot recover missed rows older than the stored watermark. If needed, plan a separate backfill
from data that Salesforce still retains, allowing for overlap with data already sent.

```yaml
sources:
  eventlog_objects:
    enabled: true
    objects:
      - name: LoginEvent
        timestamp_field: EventDate
        poll_interval: 5m
        lookback: 1h
        big_object: true
```

See [`examples/presets/event-log-objects.yaml`](https://github.com/rknightion/sf2loki/blob/main/examples/presets/event-log-objects.yaml).

## Login/audit categories via this source

`LoginEvent`, `LoginHistory`, and the ELF `Login` type all cover the same login activity — enable
exactly one per the [either/or overlap guard](index.md#one-category-one-source). `LoginHistory`
and `SetupAuditTrail` are standard objects, available without a Shield / Event Monitoring
entitlement; `LoginEvent` is a Big Object that typically requires one.
