---
description: Ingest Nebula Logger entries into Loki with SOQL polling or a filtered Custom Event Channel.
kind: guide
reader: operator
---

# Nebula Logger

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

## SOQL polling vs filtered Custom Event Channel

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
