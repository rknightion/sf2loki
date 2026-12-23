---
kind: reference
reader: operator
---

# sf2loki configuration reference

## Config

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `salesforce` | `SalesforceConfig` |  | no | Single-org Salesforce connection and authentication. Set this OR `orgs` (exactly one). Omit when using the multi-org `orgs` list. |
| `orgs` | `list[OrgConfig]` |  | no | Multi-org list: ingest several Salesforce orgs from one process. Set this OR top-level `salesforce` (exactly one). Each entry carries its own salesforce + sources and an optional sink destination; delivery, state, coordinate and service stay shared. |
| `sources` | `SourcesConfig` |  | no | Single-org event source selection and settings. Ignored (and rejected if customized) when `orgs` is used — put per-org sources under each org. |
| `sink` | `SinkConfig` |  | yes | Log sink settings. |
| `state` | `StateConfig` |  | no | Checkpoint/state store settings. |
| `coordinate` | `CoordinateConfig` |  | no | Leadership coordination for active-passive HA. |
| `service` | `ServiceConfig` |  | no | Application-level service settings. |

## SalesforceConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `login_url` | `str` | "" | no | Optional: derived from `environment` when omitted; set to a custom My Domain URL to override. An explicit value always takes precedence over the environment-derived default. |
| `environment` | `Literal['production', 'sandbox']` | production | no | production \| sandbox — derives login_url when login_url is unset; an explicit login_url takes precedence. |
| `auth_mode` | `Literal['jwt_bearer', 'client_credentials']` | jwt_bearer | no | jwt_bearer (private key + cert) \| client_credentials (consumer key + secret). |
| `client_id` | `str` |  | yes | External Client App consumer key. |
| `client_secret` | `SecretStr` | *(secret)* | no | client_credentials flow secret (injectable from file/env like the key). Required when auth_mode is client_credentials; unused for jwt_bearer. |
| `client_secret_file` | `Path` | *(secret)* | no | File path to the client_credentials secret (alternative to client_secret; one of the two is required when auth_mode: client_credentials). |
| `username` | `str` | "" | no | Integration user (pre-authorised on the app's Policies tab). Required for jwt_bearer (the JWT `sub` claim); not needed when auth_mode: client_credentials. |
| `private_key_file` | `Path` | *(secret)* | no | File path to the jwt_bearer private key; not needed when auth_mode: client_credentials. |
| `private_key` | `SecretStr` | *(secret)* | no | jwt_bearer private key, inline (alternative to private_key_file). |
| `api_version` | `str` | "60.0" | no | Salesforce REST/SOAP API version to target. |
| `org_id` | `str` | null | no | Set this to keep the app on the `api` scope alone; left null it is auto-resolved via /services/oauth2/userinfo (which then needs the `openid` scope). |
| `token_ttl` | `Duration` | 1h | no | Assumed access-token lifetime (Salesforce returns no expires_in for these flows; the real lifetime is the org's session timeout, which can be as short as 15m). Refresh is also reactive on 401, so this only tunes proactive re-mint cadence. Minimum: 2m. |
| `limits` | `SalesforceLimitsConfig` |  | no | Org-limits metric poller settings. |

## SalesforceLimitsConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `enabled` | `bool` | false | no | Poll /services/data/vXX.0/limits for org-limit gauges (API usage, storage, platform-event delivery limits, ...). Left unset it defaults to true when Pub/Sub is enabled with at least one topic configured (including "*"), and false otherwise. Set explicitly to false or true to override. |
| `poll_interval` | `Duration` | 5m | no | How often to poll the limits endpoint. |

## OrgConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `name` | `str` |  | yes | Org identifier: becomes the `org` stream label and the checkpoint key prefix. Letters, digits, underscore, hyphen only; must be unique. |
| `salesforce` | `SalesforceConfig` |  | yes | This org's Salesforce connection and authentication. |
| `sources` | `SourcesConfig` |  | no | This org's event source selection and settings. |
| `sink` | `OrgLokiConfig` |  | no | Optional Loki destination and auth override; omit for the deployment route. |

## SourcesConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `pubsub` | `PubSubConfig` |  | no | Pub/Sub API streaming source. |
| `eventlog_objects` | `EventLogObjectsConfig` |  | no | Event-object SOQL polling source. |
| `eventlogfile` | `EventLogFileConfig` |  | no | EventLogFile (CSV) ingestion source. |
| `apexlog` | `ApexLogConfig` |  | no | ApexLog (Tooling API debug log) polling source. |
| `allow_overlap` | `bool` | false | no | Bypass the fail-fast overlap guard that refuses to start when one event category is enabled on more than one source. |
| `label_value_limit` | `int` | 100 | no | Maximum distinct promoted values per EventLogFile event type and column. New values past the limit move the column to structured metadata until restart. Set 0 to disable this safeguard. |
| `transform_salt` | `SecretStr` | *(secret)* | no | Salt for `hash` transform rules (stable pseudonyms across sources and restarts; per-org when configured under orgs[]). Strongly recommended whenever a hash rule is configured - unsalted hashes of low-entropy values (IPs, usernames) are trivially reversible by table lookup. |
| `transform_salt_file` | `Path` | *(secret)* | no | File path to the transform hash salt (alternative to transform_salt). |

## PubSubConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `enabled` | `bool` | true | no | Enable the Pub/Sub streaming source. |
| `endpoint` | `str` | api.pubsub.salesforce.com:7443 | no | Pub/Sub API gRPC endpoint. |
| `default_num_requested` | `int` | 100 | no | Flow-control batch size (1-100; Salesforce clamps at 100 and returns INVALID_ARGUMENT when over-asked). |
| `replay_preset` | `Literal['LATEST', 'EARLIEST', 'CUSTOM']` | CUSTOM | no | Replay position; falls back to LATEST when no stored replay_id. |
| `expired_replay_fallback` | `dict[str, Literal['EARLIEST', 'LATEST']]` | {} | no | Fallback replay preset when Salesforce rejects a stored replay_id as expired or corrupt: topic glob -> EARLIEST \| LATEST, most specific matching glob wins (exact matches beat wildcards, longer literal patterns beat '*'; safe under Helm toYaml key sorting). Unmatched topics default to EARLIEST (safe for RTEM streams, which do not consume DailyDeliveredPlatformEvents). Set LATEST for custom platform event or CDC topics (e.g. {"/data/*": LATEST, "/event/*__e": LATEST} or {"*": LATEST}) to skip past an aged-out cursor rather than replaying up to 72h of backlog. Ignored for managed_subscriptions (Salesforce uses errorRecoveryReplay). |
| `topics` | `list[str]` | [] | no | Explicit topics, or "*" to discover RTEM *EventStream channels and *Event channels with a matching *EventStore. Include/exclude filters apply. |
| `include` | `list[str]` | ["*"] | no | Operator inclusion globs applied to discovered/explicit topics. |
| `exclude` | `list[str]` | [] | no | Operator exclusion globs applied to discovered/explicit topics. |
| `rediscovery_interval` | `Duration` | 1h | no | How often to re-run wildcard ("*") topic discovery while running, so channels enabled after startup are picked up without a restart. 0 disables (discovery then runs only at startup). |
| `sample` | `dict[str, float]` | {} | no | Opt-in lossy volume control: topic glob -> keep fraction (0-1], most specific matching glob wins (exact matches beat wildcards, longer literal patterns beat '*'; safe under Helm toYaml key sorting). Sampling is deterministic by replay_id hash, so a replay keeps exactly the same rows (Loki dedup stays intact). Sampled-out events still advance checkpoints. |
| `transforms` | `list[TransformRule]` |  | no | Redaction/filter rules applied to each decoded event payload before shaping (see TransformRule). |
| `omit_nulls` | `bool` | false | no | Strip top-level fields with null values from the emitted JSON log line without affecting structured_metadata or level derivation. |
| `level_field` | `str` | null | no | Optional field name used to derive the Loki level structured metadata (case-insensitive: DEBUG/FINE/FINER/FINEST -> debug, INFO -> info, WARN/WARNING -> warn, ERROR/FATAL/CRITICAL/SEVERE -> error; falls back to standard status fields if missing or unrecognised). |
| `bridge_max_bytes` | `int` | 134217728 | no | Approximate byte budget for the Pub/Sub source's internal topic->events bridge queue, which sits UPSTREAM of the pipeline's sink.loki.batch.queue_max_bytes. Topic tasks block (structural backpressure, propagated to flow-control credits) once the bridged-but-undrained bytes exceed this, so a sink outage can't balloon per-org buffering past the count bound. Default 128 MiB; 0 disables byte accounting on the bridge. |
| `managed_subscriptions` | `list[PubSubManagedSubscription]` |  | no | Opt-in, Salesforce Beta: topics read through an existing managed event subscription (ManagedSubscribe) instead of Subscribe. Salesforce keeps the replay cursor; sf2loki commits it only after a record is delivered to Loki or the archive, and keeps no local checkpoint for these topics. sf2loki never creates the subscription. Empty (the default) keeps every topic unmanaged. |

## TransformRule

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `action` | `Literal['hash', 'mask', 'drop_field', 'drop_row', 'regex_replace']` |  | yes | hash (salted SHA-256 -> stable pseudonym) \| mask (format-aware: emails keep the domain, IPv4 truncates to /24, else '***') \| drop_field \| drop_row (row filter via `match`) \| regex_replace (pattern -> replacement). |
| `fields` | `list[str]` | [] | no | Payload field names the action applies to (required for hash/mask/drop_field/regex_replace; not used by drop_row). |
| `match` | `dict[str, str]` | {} | no | drop_row only: drop rows where EVERY field equals (or glob-matches) its value, e.g. {EVENT_TYPE: Sites}. |
| `pattern` | `str` | null | no | regex_replace only: the regular expression to replace (must compile). |
| `replacement` | `str` | "" | no | regex_replace only: the replacement text (backrefs allowed). |
| `name` | `str` | "" | no | Optional stable rule name used as the `rule` metric label for drop_row counts; defaults to "<action>-<index>". |

## PubSubManagedSubscription

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `topic` | `str` |  | yes | The topic the subscription delivers (its topicName). Must also be listed in pubsub.topics; it names the stream for labels, filters and doctor. |
| `developer_name` | `str` | null | no | The subscription's DeveloperName. Set this or subscription_id, not both. |
| `subscription_id` | `str` | null | no | The subscription's record Id. Set this or developer_name, not both. |

## EventLogObjectsConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `enabled` | `bool` | false | no | Enable the event-object polling source. |
| `objects` | `list[EventLogObjectConfig]` |  | no | Event objects to poll. |
| `transforms` | `list[TransformRule]` |  | no | Redaction/filter rules applied to each polled record before shaping (see TransformRule). |

## EventLogObjectConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `name` | `str` |  | yes | The event object API name to poll (e.g. LoginEvent). |
| `timestamp_field` | `str` | EventDate | no | The field used as the per-row event time for polling/checkpointing. |
| `poll_interval` | `Duration` | 5m | no | How often to poll this object. |
| `lookback` | `Duration` | 1h | no | Initial history to fetch without a checkpoint, measured back from the cutoff. |
| `settle_window` | `Duration` | 0s | no | Poll only timestamps strictly before local UTC now minus this duration. Adds ingest delay to reduce the risk of missing late-visible rows. Defaults to 5m for big_object: true and 0 for standard and custom objects. Set explicitly to 0 to disable. |
| `sample` | `float` | 1.0 | no | Opt-in lossy volume control: keep fraction (0-1] of rows, deterministic by record Id (ASC path) or EventIdentifier (big_object path). 1.0 keeps everything. |
| `big_object` | `bool` | false | no | Set true for Salesforce Big Objects (the stored RTEM event family: LoginEvent, ApiEvent, FileEventStore, *EventStore, ...). Big Objects reject ORDER BY ASC, so the source drains them newest-first (ORDER BY timestamp_field DESC) with a ratcheting upper bound and re-sorts each cycle's window ascending before emitting. Leave false for standard and custom objects (LoginHistory, MyAudit__c), which use the ASC path. |
| `max_catchup_records` | `int` | 200000 | no | Cap on records collected into memory per big_object DESC drain cycle. The drain buffers a cycle's window in memory to re-sort it ascending; a post-outage catch-up over a large gap would otherwise be unbounded and can OOM. When the cap is hit the drain keeps the oldest max_catchup_records uncommitted rows in memory (evicting newer ones from the buffer) so catch-up proceeds oldest-first in bounded chunks across cycles. 0 = unbounded (pre-cap behaviour). Ignored on the ASC path (streamed page-by-page, already bounded). |
| `fields` | `list[str]` | [] | no | Explicit SOQL fields (or dot-separated relationship paths) to select instead of FIELDS(ALL). Empty selects all accessible fields via FIELDS(ALL). Id (or EventIdentifier for big_object), timestamp_field, and level_field are included automatically. |
| `omit_nulls` | `bool` | false | no | Strip top-level fields with null values from the emitted JSON log line without affecting structured_metadata or level derivation. |
| `level_field` | `str` | null | no | Optional field name used to derive the Loki level structured metadata (case-insensitive: DEBUG/FINE/FINER/FINEST -> debug, INFO -> info, WARN/WARNING -> warn, ERROR/FATAL/CRITICAL/SEVERE -> error; falls back to standard status fields if missing or unrecognised). |

## EventLogFileConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `enabled` | `bool` | false | no | Enable the EventLogFile ingestion source. |
| `interval` | `Literal['Hourly', 'Daily']` | Hourly | no | Daily (settled, ~1d lag) \| Hourly (fresher, needs the Event Monitoring hourly opt-in in Setup) — pick ONE. Many orgs generate ONLY Daily files; check before Hourly. |
| `event_types` | `list[EventLogFileTypeConfig]` |  | no | ELF EventTypes to ingest (required when enabled — there is no sensible "all" default given ~70 types and the either/or-per-category model). Each item is a bare string (e.g. "Login") or a per-type object (name + optional structured_metadata_fields/labels/sample). Use "*" to discover and ingest every EventType the org produces for this interval. |
| `exclude` | `list[str]` | [] | no | EventTypes to skip when the wildcard "*" is used (e.g. a category served by another source, or a high-volume type you don't want). Ignored otherwise. |
| `poll_interval` | `Duration` | 1h | no | How often to list new EventLogFile blobs (Hourly or Daily). |
| `lookback` | `Duration` | 1d | no | Initial window on first run (no checkpoint); reach back far enough to cover recent settled EventLogFile blobs. |
| `timestamp_column` | `str` | TIMESTAMP_DERIVED | no | Per-row event time column. |
| `page_size` | `int` | 1000 | no | SOQL LIMIT for the file-listing query. |
| `settle_window` | `Duration` | 0s | no | Skip files whose CreatedDate is newer than now-settle_window, so we don't pull a half-written hourly CSV whose tail rows would then be skipped when the watermark passes it. Left unset it defaults to 5m for interval: Hourly (Hourly blobs can be listed while server-side incomplete) and 0 for Daily (files land long after the day closes). Set explicitly to override either. |
| `download_max_age` | `Duration` | 1d | no | A file whose body keeps failing to download and is older than this is abandoned (checkpoint advances past it) so a permanently-missing file can't wedge the watermark forever. Files younger than this are retried. |
| `transforms` | `list[TransformRule]` |  | no | Redaction/filter rules applied to each CSV row before shaping (see TransformRule). |
| `concurrency` | `int` | 4 | no | Event types processed concurrently per poll cycle (per-type ordering and checkpoints are unaffected — types are independent). Peak memory is roughly concurrency x 8 MiB of download spool. |

## EventLogFileTypeConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `name` | `str` |  | yes | The ELF EventType this override applies to (e.g. ReportExport), or "*" to discover all types. |
| `structured_metadata_fields` | `list[str]` | null | no | Per-type override of the global sink.loki.structured_metadata_fields; omit (None) to inherit the global list, or set to [] to suppress it. |
| `labels` | `list[str]` | [] | no | Columns promoted to Loki stream labels for this event type. Keep these LOW cardinality — each distinct value is a new Loki stream. |
| `sample` | `float` | 1.0 | no | Opt-in lossy volume control: keep fraction (0-1] of this type's rows, deterministic by row key hash (replay-stable, Loki-dedup-safe). 1.0 keeps everything. |

## ApexLogConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `enabled` | `bool` | false | no | Enable the ApexLog polling source. |
| `poll_interval` | `Duration` | 1m | no | How often to poll for new ApexLog rows. |
| `lookback` | `Duration` | 1h | no | Initial window to fetch on first run (no checkpoint). |
| `users` | `list[str]` | [] | no | Salesforce usernames whose logs to ingest (matched via LogUser.Username). Empty = every ApexLog visible to the integration user. |
| `max_body_bytes` | `int` | 5242880 | no | Skip the body download for logs whose LogLength exceeds this (the metadata line is still shipped, flagged body_skipped); the per-line cap (sink.loki.batch.max_line_bytes) truncates whatever is shipped. |
| `download_max_age` | `Duration` | 2h | no | Defer a failed body download until the next poll while the log is at most this old. Older logs ship metadata only and let the checkpoint advance. |
| `sample` | `float` | 1.0 | no | Opt-in lossy volume control: keep fraction (0-1] of logs, deterministic by log Id hash (replay-stable). 1.0 keeps everything. |
| `transforms` | `list[TransformRule]` |  | no | Redaction/filter rules applied to each log's metadata before shaping. |

## OrgLokiConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `url` | `str` | null | no | Push URL; omit to use sink.loki.url. |
| `tenant_id` | `str` | null | no | Loki tenant, or null to use no tenant identity. |
| `auth_token_file` | `Path` | *(secret)* | no | Path to this route's token; omit when using auth_token. |
| `auth_token` | `SecretStr` | *(secret)* | no | Route token, or null to use no Basic auth. |

## SinkConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `loki` | `LokiConfig` |  | yes | Loki sink settings. |
| `archive` | `ArchiveConfig` |  | no | S3 Object Lock archive for daemon ingestion. Disabled when omitted. |

## LokiConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `url` | `str` |  | yes | Loki push API URL. |
| `tenant_id` | `str` | null | no | Loki tenant (X-Scope-OrgID); required for Grafana Cloud and multi-tenant Loki. |
| `auth_token_file` | `Path` | *(secret)* | no | File path to the Loki auth token. |
| `auth_token` | `SecretStr` | *(secret)* | no | Loki auth token, inline (alternative to auth_token_file). |
| `encoding` | `Literal['protobuf', 'json']` | protobuf | no | Wire encoding for the push request. |
| `compression` | `Literal['snappy', 'gzip', 'none']` | snappy | no | Compression: snappy (always used for protobuf) \| gzip (json) \| none (json only). |
| `batch` | `LokiBatchConfig` |  | no | Push batching settings. |
| `egress` | `EgressConfig` |  | no | Egress guardrails: rate caps + daily byte budget (all off by default). |
| `dead_letter` | `DeadLetterConfig` |  | no | Local dead-letter capture and replay. |
| `labels` | `dict[str, str]` | {} | no | Static stream labels merged onto every push. With `orgs`, only `job` and `service_name` may be set here; `org`, `environment` and `sf_org_id` belong to each org. Single-org overrides are unchanged. |
| `structured_metadata_fields` | `list[str]` | [] | no | Exact, case-sensitive payload field names to copy to Loki structured metadata (not stream labels). For Pub/Sub, selecting replay_id copies the base64 replay cursor instead of any payload field of the same name. |

## LokiBatchConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `max_entries` | `int` | 1000 | no | Flush the batch after this many log entries. |
| `max_bytes` | `int` | 1048576 | no | Flush the batch after this many bytes. |
| `flush_interval` | `Duration` | 1s | no | Flush the batch after this much time, regardless of size. |
| `max_line_bytes` | `int` | 262144 | no | Per-line UTF-8 byte cap; lines longer than this are truncated (with a marker) before push so one oversized row can't 400 its whole batch. Mirrors Loki's server-side `max_line_size` default (256 KiB). 0 disables. |
| `queue_maxsize` | `int` | 10000 | no | Entry-count bound of each internal source->sink lane queue. Producers block (structural backpressure) when full. Applied PER LANE (streaming vs bulk), so the worst-case entry count is queue_maxsize x number-of-lanes (<= 2). |
| `queue_max_bytes` | `int` | 268435456 | no | Approximate byte budget for queued entries, applied PER LANE (streaming vs bulk). Producers on a lane block when its budget is exceeded, even if the entry-count bound is not reached. Worst-case buffered memory during a sink outage is therefore queue_max_bytes x number-of-lanes (<= 2x). Default 256 MiB; 0 disables accounting. |

## EgressConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `max_lines_per_second` | `float` | 0 | no | Token-bucket cap on pushed lines/second; 0 disables. |
| `max_bytes_per_second` | `float` | 0 | no | Token-bucket cap on pushed (pre-compression) bytes/second; 0 disables. |
| `daily_byte_budget` | `int` | 0 | no | Maximum pre-compression bytes pushed per UTC day; 0 disables. The used counter persists in the state store, so restarts don't reset it. WARN at 80%, ERROR + budget_action at 100%. |
| `budget_action` | `Literal['pause', 'drop']` | pause | no | What to do when the daily budget is exhausted: pause (hold pushes + checkpoints until the next UTC day; data delayed, never lost, readiness reports degraded) \| drop (keep running, discard over-budget entries). |

## DeadLetterConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `enabled` | `bool` | false | no | Capture permanently dropped entries. |
| `path` | `Path` | /var/lib/sf2loki/deadletter | no | Private spool directory under a trusted, existing parent. |
| `max_bytes` | `int` | 67108864 | no | Total spool bytes; prune oldest segments first. |
| `max_file_bytes` | `int` | 8388608 | no | Rotate at this byte limit. |
| `retention` | `Duration` | 1w | no | Prune older segments on capture. |
| `include_budget_drops` | `bool` | false | no | Also capture entries discarded by the egress budget. |

## ArchiveConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `bucket` | `str` |  | yes | S3 bucket name (required to enable). |
| `prefix` | `str` | sf2loki/ | no | Prefix for archived objects. |
| `region` | `str` | null | no | AWS region; omit for the SDK default. |
| `endpoint_url` | `str` | null | no | Optional S3-compatible endpoint. |
| `compression` | `Literal['gzip', 'none']` | gzip | no | Compression of archived NDJSON objects. |
| `object_lock_mode` | `Literal['none', 'governance', 'compliance']` | none | no | Per-object lock mode; none uses any bucket default. |
| `retain_for` | `Duration` | null | no | Required with governance or compliance. |
| `on_error` | `Literal['retry', 'drop']` | retry | no | Retry and hold the lane, or count the gap and send to Loki. |

## StateConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `store` | `Literal['file', 's3', 'gcs', 'azure', 'configmap']` | file | no | State backend: file (local JSON, needs a persistent volume) \| s3 (S3-compatible object storage, for stateless deployments; needs the sf2loki[s3] extra) \| gcs (Google Cloud Storage, for stateless deployments; needs the sf2loki[gcs] extra) \| azure (Azure Blob Storage, for stateless deployments; needs the sf2loki[azure] extra) \| configmap (Kubernetes ConfigMap with batched writes; needs the sf2loki[k8s] extra). |
| `file` | `FileStateConfig` |  | no | File-backed state store settings. |
| `s3` | `S3StateConfig` |  | no | S3-backed state store settings. |
| `gcs` | `GcsStateConfig` |  | no | GCS-backed state store settings. |
| `azure` | `AzureStateConfig` |  | no | Azure Blob state store settings. |
| `configmap` | `ConfigMapStateConfig` |  | no | Kubernetes ConfigMap state store settings. |

## FileStateConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `path` | `Path` | /var/lib/sf2loki/state.json | no | Checkpoint file path; persist on a mounted volume for durable resume. |

## S3StateConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `bucket` | `str` | "" | no | Bucket name (required when state.store is s3). |
| `key` | `str` | sf2loki/state.json | no | Object key holding the checkpoint document. |
| `region` | `str` | null | no | AWS region; omit to use the default-chain region. |
| `endpoint_url` | `str` | null | no | Custom S3 endpoint for MinIO/R2/Ceph; omit for AWS S3. |

## GcsStateConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `bucket` | `str` | "" | no | Bucket name (required when state.store is gcs). |
| `object_name` | `str` | sf2loki/state.json | no | Object name holding the checkpoint document. |
| `service_file` | `Path` | null | no | Path to a service-account JSON key; omit to use Application Default Credentials. |

## AzureStateConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `account_url` | `str` | "" | no | HTTPS storage account URL without credentials or a SAS query; required unless connection_string_file is set. |
| `container` | `str` | "" | no | Existing container name (required when state.store is azure). |
| `blob_name` | `str` | sf2loki/state.json | no | Blob name holding the checkpoint document. |
| `connection_string_file` | `Path` | null | no | Path to a mounted connection string; omit to use DefaultAzureCredential. |

## ConfigMapStateConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `namespace` | `str` | default | no | Namespace holding the checkpoint ConfigMap. |
| `name` | `str` | sf2loki-checkpoints | no | ConfigMap name holding the checkpoint document. |
| `batch_interval` | `Duration` | 750ms | no | Wait from the first pending commit to group concurrent writes into one ConfigMap update; every caller waits for API acknowledgement. Set 0s for immediate writes. |
| `kubeconfig` | `Path` | null | no | Path to a kubeconfig for out-of-cluster use; omit to use in-cluster config. |

## CoordinateConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `type` | `Literal['noop', 'file_lease', 'k8s_lease', 's3_lease', 'gcs_lease']` | noop | no | noop (single instance) \| file_lease (shared lease file) \| k8s_lease (Kubernetes Lease; needs sf2loki[k8s]) \| s3_lease (S3 object; needs sf2loki[s3]) \| gcs_lease (GCS object; needs sf2loki[gcs]). |
| `file_lease` | `FileLeaseConfig` |  | no | File-lease coordinator settings. |
| `k8s_lease` | `K8sLeaseConfig` |  | no | Kubernetes-Lease coordinator settings. |
| `s3_lease` | `S3LeaseConfig` |  | no | S3 object-lease coordinator settings. |
| `gcs_lease` | `GcsLeaseConfig` |  | no | GCS object-lease coordinator settings. |

## FileLeaseConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `path` | `Path` | /var/lib/sf2loki/leader.lease | no | Lease file path on storage shared by all replicas. |
| `ttl` | `Duration` | 30s | no | Lease lifetime: a standby takes over once the lease is this stale. Failover time is bounded by ttl; must exceed inter-host clock skew. |
| `renew_interval` | `Duration` | 10s | no | How often the leader re-writes the lease (must be < ttl/2). |
| `holder_id` | `str` | "" | no | Stable identity written into the lease; defaults to hostname-pid at startup. Set explicitly when hostnames aren't unique. |

## K8sLeaseConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `namespace` | `str` | default | no | Namespace holding the Lease object. |
| `name` | `str` | sf2loki-leader | no | Lease object name (shared by all replicas). |
| `identity` | `str` | "" | no | holderIdentity written into the Lease; defaults to the pod name ($HOSTNAME) at startup. |
| `lease_duration` | `Duration` | 30s | no | Lease lifetime: a standby takes over once the lease is this stale. Failover time is bounded by this. |
| `renew_interval` | `Duration` | 10s | no | How often the leader renews the Lease (must be < lease_duration/2). |
| `kubeconfig` | `Path` | null | no | Path to a kubeconfig for out-of-cluster dev; omit to use in-cluster config. |

## S3LeaseConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `bucket` | `str` | "" | no | Lease bucket; required when selected. |
| `ttl` | `Duration` | 30s | no | How long a standby must observe an unchanged lease before takeover. |
| `renew_interval` | `Duration` | 5s | no | Renewal and polling interval; positive and less than half the ttl. |
| `holder_id` | `str` | "" | no | Diagnostic holder identity; omit to use hostname-pid. |
| `key` | `str` | sf2loki/leader.lease | no | Lease key shared by all replicas, distinct from the checkpoint key. |
| `region` | `str` | null | no | AWS region; omit for the default. |
| `endpoint_url` | `str` | null | no | Custom S3 endpoint; it must enforce conditional PUTs and strong consistency. |

## GcsLeaseConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `bucket` | `str` | "" | no | Lease bucket; required when selected. |
| `ttl` | `Duration` | 30s | no | How long a standby must observe an unchanged lease before takeover. |
| `renew_interval` | `Duration` | 5s | no | Renewal and polling interval; positive and less than half the ttl. |
| `holder_id` | `str` | "" | no | Diagnostic holder identity; omit to use hostname-pid. |
| `object_name` | `str` | sf2loki/leader.lease | no | Lease object shared by all replicas, distinct from the checkpoint object. |
| `service_file` | `Path` | null | no | Path to a service-account JSON key; omit for Application Default Credentials. |

## ServiceConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `log_level` | `Literal['debug', 'info', 'warning', 'warn', 'error', 'critical']` | info | no | Application log level: debug \| info \| warning \| error \| critical (case-insensitive). |
| `log_format` | `Literal['json', 'logfmt']` | json | no | Application log output format. |
| `health_addr` | `str` | ":8080" | no | Address to bind the health-check HTTP server. |
| `status_endpoint` | `bool` | true | no | Serve the runtime summary at /statusz on the existing health listener. Set false to disable it without changing the health probes. |
| `shutdown_grace` | `Duration` | 25s | no | Grace period allowed for in-flight work to finish on shutdown. |
| `unready_after_sink_failing` | `Duration` | 15m | no | /readyz reports 503 when Loki pushes have been failing continuously for this long (data is retried and safe, but the instance is degraded and an orchestrator should surface it). 0 disables the readiness degradation. |
| `telemetry` | `TelemetryConfig` |  | no | OTLP metrics and optional stage traces. |

## TelemetryConfig

| Field | Type | Default | Required | Description |
| --- | --- | --- | --- | --- |
| `enabled` | `bool` | false | no | Push all metrics via OTLP/HTTP. |
| `endpoint` | `str` | "" | no | Full OTLP/HTTP metrics URL. For Grafana Cloud this is the stack OTLP gateway, e.g. https://otlp-gateway-<zone>.grafana.net/otlp/v1/metrics; for a local Alloy otelcol.receiver.otlp, e.g. http://alloy:4318/v1/metrics. |
| `traces_enabled` | `bool` | false | no | Export stage traces via OTLP/HTTP; requires enabled. |
| `traces_endpoint` | `str` | "" | no | Full OTLP/HTTP traces URL. If blank, derive it by replacing the terminal /v1/metrics path with /v1/traces (no query on the metrics URL). |
| `trace_sample_ratio` | `float` | 1.0 | no | Fraction of root stage traces to sample when enabled (0 to 1 inclusive). |
| `auth` | `Literal['basic', 'none']` | basic | no | Auth for the OTLP endpoint. "basic" sends Authorization: Basic base64(user:token); "none" sends none (e.g. in-cluster Alloy). For basic, the credentials default to the Loki sink's tenant_id/auth_token when left blank — Grafana Cloud uses one stack credential for both Loki and OTLP. |
| `basic_auth_user` | `str` | "" | no | Basic-auth username; defaults to the Loki sink's tenant_id when blank. |
| `basic_auth_token` | `SecretStr` | *(secret)* | no | Basic-auth token, inline; defaults to the Loki sink's auth_token when blank. |
| `basic_auth_token_file` | `Path` | *(secret)* | no | File path to the basic-auth token (alternative to basic_auth_token). |
| `headers` | `dict[str, str]` | {} | no | Explicit headers, merged on top of any computed Authorization header. Values support ${ENV} interpolation at config load. |
| `export_interval` | `Duration` | 1m | no | How often to export accumulated metrics via OTLP. |
| `resource_attributes` | `dict[str, str]` | {} | no | Extra OTel resource attributes merged onto the defaults (service.name, etc.). |
