---
kind: guide
reader: operator
---

# State & Checkpoints

sf2loki resumes rather than replays from the beginning: per-topic `replay_id` and
per-object watermarks are durably checkpointed to the configured `state.store` backend
(`file`, `s3`, `gcs`, `azure`, or `configmap`; see [Configuration](../configuration/index.md)
and the [`StateConfig` reference](../config-reference.md#stateconfig)). `sf2loki state`
gives operators a supported way to inspect and repair those checkpoints instead of
hand-editing the file store's JSON (undocumented, risky, and racing the daemon's
`flock`) or editing the checkpoint object directly in cloud storage.

It's the tool of last resort for a stuck source once logs and permissions have been
ruled out and a checkpoint genuinely needs to be moved past a poison record - see
[Alerts](../observability/alerts.md) for the signals (`sf2loki realtime ingest lag high`,
`sf2loki bulk ingest lag high` and `sf2loki no recent Loki push` are the ones most
likely to point you here) that a checkpoint is stuck.

## Command surface

```bash
sf2loki --config config.yaml state show [--key GLOB] [--force]  # pretty-print checkpoints
sf2loki --config config.yaml state set [--force] KEY VALUE      # write one key
sf2loki --config config.yaml state delete [--force] KEY         # remove a key
sf2loki --config config.yaml state export [--force]             # write JSON to stdout
sf2loki --config config.yaml state import [--force] [--if-empty] # read JSON from stdin
```

The commands use the same configured store as the daemon. `--key` on `show` is an
`fnmatch` glob (default `*`, every key). Checkpoint values are not redacted.

## Migrating state backends

Move the checkpoints when switching between `file`, `s3`, `gcs`, `azure` and `configmap`. Starting the
new store empty can replay a lookback window or leave a Pub/Sub ingestion gap.

1. Stop all writers on both stores, including any HA standbys, and prevent automatic
   restarts during the cutover. If either config selects an HA coordinator, add
   `--force` to the corresponding `state` commands only after every replica is offline.
2. Export from the old backend. Keep the dump separate from the state file and
   restrict access to it: the JSON contains plaintext checkpoint keys and values,
   not the deployment config. The internal `__fence_epoch__` is not exported, and
   import rejects it rather than carrying a fence from another backend.

   ```bash
   umask 077
   sf2loki --config old.yaml state export > state-dump.json
   ```

3. Point a copy of the config at the new backend. Leave the configured org names
   unchanged: `org=<name>:` key prefixes are copied verbatim. Use the service user
   for file targets so the daemon can read the imported state.
4. Import and verify the target before restarting the daemon with the new config.

   ```bash
   sf2loki --config new.yaml state import --if-empty < state-dump.json
   sf2loki --config new.yaml state show
   ```

   `--if-empty` refuses a target that already contains checkpoints. Omit it only
   for an intentional merge: imported keys replace matching keys, and other keys
   stay in place. Built-in backends write the entire import in one batch.
   A store without batch writes falls back to one write per key. If that fails,
   the command reports how many writes were acknowledged; the target may be
   partially imported. Keep all writers stopped until you verify the target and
   complete the import.

An in-progress [backfill](#backfill-checkpoints) has its own document. Migrate it
separately with configs that point directly to the old and new backfill targets.

## Checkpoint value shapes

`state set KEY VALUE` stores VALUE as an opaque string, and `state show` prints it unchanged.
The command does not validate it. A Pub/Sub value that is not valid base64 or decodes to an empty
replay id logs an error and falls back to the configured `replay_preset`, or to `LATEST` if the
preset is `CUSTOM`. Before upgrading, check stored Pub/Sub values for invalid base64 or empty replay
ids and restore valid checkpoints. Otherwise the fallback can change where ingestion
resumes. `LATEST` skips events between the saved position and the new subscription; `EARLIEST` can
replay retained events. The polling sources accept a bare timestamp with an empty id window. An
invalid polling watermark logs a warning and falls back to the lookback window, which can replay
records. See the
[checkpoint load error counter](../observability/metrics.md#instruments) for how these fallbacks
are counted.
Timestamps are ISO 8601 in UTC, such as `2026-05-01T12:00:00Z`. All ids below are synthetic.

| Key family | Key | Value |
| --- | --- | --- |
| Pub/Sub | `pubsub:<topic path>` | The replay id as a base64 string. It is not JSON. |
| SOQL-polled | `eventlog_objects:<Object>` | JSON with `last_ts` and `ids`. |
| EventLogFile | `eventlogfile:<EventType>` | JSON with `last_created` and `ids`. |
| ApexLog | `apexlog` | JSON with `last_ts` and `ids`. |
| Backfill | `backfill:<interval>:<EventType>` | JSON with `last_created` and `done_ids`. |

```bash
# Pub/Sub: base64 of the replay id bytes (here the bytes 00 00 00 00 00 00 00 2a).
sf2loki --config config.yaml state set 'pubsub:/event/LoginEventStream' 'AAAAAAAAACo='

# SOQL-polled object: the watermark and the record ids already seen at that instant.
sf2loki --config config.yaml state set 'eventlog_objects:LoginEvent' \
  '{"last_ts": "2026-05-01T12:00:00Z", "ids": ["000000000000001AAA"]}'

# EventLogFile: ids are [file id, CreatedDate] pairs.
sf2loki --config config.yaml state set 'eventlogfile:ApiTotalUsage' \
  '{"last_created": "2026-05-01T12:00:00.000Z", "ids": [["0AT000000000001AAA", "2026-05-01T12:00:00.000Z"]]}'

# ApexLog: the watermark and the log ids already seen at that instant.
sf2loki --config config.yaml state set apexlog \
  '{"last_ts": "2026-05-01T12:00:00Z", "ids": ["07L000000000001AAA"]}'
```

For SOQL-polled objects, `ids` is a rolling window of record ids at or just before `last_ts`. The
next poll re-reads from `last_ts` and skips those ids, so records sharing the boundary instant are
not pushed twice. A Big Object (one with an `EventIdentifier` field) keeps that window in
`event_identifiers` instead and writes `ids` as an empty list. Set `ids` to `[]` to accept
re-ingesting records at the boundary.

`ids` and `done_ids` are different on purpose:

- **`ids`** is used by the live daemon, whose polling loop never ends. It is a bounded rolling
  window, trimmed as the watermark advances. EventLogFile entries are `[id, CreatedDate]` pairs so a
  re-issued daily file is processed again when its CreatedDate is newer. A bare id string is also
  accepted and matches any CreatedDate.
- **`done_ids`** is used by `sf2loki backfill`, which processes a bounded window once. It is every
  file id already pushed at exactly `last_created`, as plain strings. A file newer than
  `last_created` is always new, and one at the boundary is skipped only if its id is listed.

Do not copy one into the other. `ids` in a backfill key is ignored, and `done_ids` in a live key is
ignored, so the window is silently empty.

## Backend behavior

The sf2loki container image includes the dependencies for all checkpoint backends.

| Backend | Concurrency control | Failure mode |
| --- | --- | --- |
| `file` | Lifetime `flock` in standalone mode; publication `flock` for every write | In standalone mode, a `state` command refuses while another process holds the lifetime lock. In HA, the CLI refuses based on the configured coordinator instead. |
| `s3` | Conditional write (`If-Match` ETag, or `If-None-Match: *` for the first write) | No lock file to hold — a concurrent writer (the live daemon, or a second operator) racing the CLI gets a clear "another writer raced; retry" error instead of silently losing data. |
| `gcs` | Conditional write via generation precondition (`ifGenerationMatch`) | Same fail-fast shape as `s3`, using GCS's generation number instead of an ETag. |
| `azure` | Conditional block blob write (`If-None-Match: *` on create, `If-Match` with the current ETag on update) | A conflicting writer cannot overwrite the blob with stale checkpoints. |
| `configmap` | Conditional ConfigMap write (`create` on first write, `replace` with `metadata.resourceVersion` on update) with write batching | A conflicting writer gets `StateStoreConflictError` rather than clobbering checkpoints. Concurrent commits coalesce over `batch_interval` (default `750ms`); document size is capped at 900 KiB. |

File checkpoint loads and writes run off the event loop. Each store serialises writes until the
file and its parent directory have been synced, even if the caller is cancelled.
Every file write takes an exclusive `flock` on the sibling `<state file>.commit-lock` while
checking any fence epoch and replacing the checkpoint file. The service user must be able to
create and write this sidecar. Keep it in place while any writer is running: removing it can
allow writers to lock different files. For HA, all replicas must see the same sidecar and the
filesystem must enforce `flock` across their hosts. Without that, an old leader can overwrite a
newer checkpoint. A stalled writer holding the publication lock can delay a successor's commits.

Before upgrading an HA deployment with file checkpoints to this version, stop all replicas and
prevent automatic restarts, then upgrade all replicas before starting them. Older writers do not
take the publication lock, so a mixed-version handover can overwrite a newer checkpoint.

GCS checkpoint operations retry HTTP 408, 429 and 5xx responses and transient transport errors
with bounded, jittered backoff. A precondition conflict is handled separately and is not retried
as a transient failure.

## Repairing checkpoints in an HA pair

With any [active-passive coordinator](high-availability.md#coordinators), state
commands refuse by default, regardless of the store backend. An expired or missing lease does not prove that no replica can
write. Even an object store's conditional writes cannot stop a running leader from
replacing a successful repair on its next commit.

1. Stop the leader **and all standbys** that share the store. Stopping only the leader
   lets a standby take over. Prevent automatic restarts during the repair.
2. Use the deployment config and pass `--force` to `state show`, `state set` or
   `state delete` as needed. Inspect the result before restarting any replica.
3. Restart the replicas and verify that ingestion resumes from the intended checkpoint.

`--force` bypasses the lifetime state-file lock and the HA refusal. It does not bypass the
publication lock or object-store conditional writes. Use it only after confirming all replicas are stopped.

For the file backend, run `state set` and `state delete` as the same user as the service.
These commands replace the checkpoint file, so repairing it as root can leave a file the
service cannot read even when the directory is writable. If that happens, restore the
checkpoint file's ownership to the service user (uid `10001` in the container) and check
its read permissions. Run [`doctor`](../reference/cli.md#sf2loki-doctor) as the service user
to check the state file and directory before restarting. The check does not verify access to an
existing `.commit-lock` sidecar; check its write permissions separately.

## Azure Blob Storage

Create the blob container first. If you run sf2loki from a source checkout, install the `azure`
extra with `uv sync --locked --extra azure`.

```yaml
state:
  store: azure
  azure:
    account_url: https://<storage-account>.blob.core.windows.net
    container: checkpoints
    blob_name: sf2loki/state.json
```

By default the store uses Azure Identity's `DefaultAzureCredential`. On AKS, configure
Microsoft Entra Workload ID for the pod and grant its identity blob read and write access
in that container (for example, the **Storage Blob Data Contributor** role scoped to the
container). The Kubernetes Lease and the Azure data permissions are separate grants.

For a connection string, mount a read-only secret and set `state.azure.connection_string_file`
to its path instead of setting `account_url`. Leave the string out of YAML, environment values
and command lines. The endpoint must use HTTPS in either mode.

`doctor` checks read and write access by using a separate blob with the suffix
`.sf2loki-doctor-probe`. Allow access to that blob as well as the checkpoint blob. The probe
blob is kept and reused. Do not point another deployment's checkpoints at it.

## Kubernetes ConfigMap

Use `state.store: configmap` when running in Kubernetes and you want shared HA or restart-safe
checkpoints without provisioning a persistent volume or an external cloud bucket. If you run
sf2loki from a source checkout, install the `k8s` extra with `uv sync --locked --extra k8s`.

```yaml
state:
  store: configmap
  configmap:
    namespace: ${POD_NAMESPACE}   # defaults to "default"; injected via downward API in Helm
    name: sf2loki-checkpoints
    batch_interval: 750ms         # coalesce concurrent writes; 0s for immediate writes
    # kubeconfig: ~/.kube/config  # omit for in-cluster config; set for out-of-cluster CLI/dev
```

- **Storage format:** checkpoints are stored as one JSON document under `data["state.json"]`.
  The store preserves existing labels and annotations on updates, writes a `sf2loki.io/write-id`
  annotation to reconcile lost acknowledgements after transient API errors, and refuses to
  overwrite corrupt JSON or a ConfigMap containing unrelated keys or `binaryData`.
- **Write batching for multi-org scale:** the first pending commit opens a window of
  `batch_interval` (default `750ms`). Concurrent commits from other lanes or workers join the
  same ConfigMap write, and no caller returns success until Kubernetes acknowledges the durable
  update. Two concurrent commits to the same key are written in separate batches so each receives
  its own acknowledgement. The wait applies to solitary writes too; shorten `batch_interval` if
  catch-up is slow, or set `0s` for immediate writes (at the cost of higher API and etcd traffic).
  A longer interval leaves more delivered work awaiting a checkpoint, so a crash can replay that
  window (at-least-once).
- **Size limit:** ConfigMap checkpoints are capped at **900 KiB** (leaving headroom under the
  1 MiB Kubernetes object size limit for metadata and `managedFields`). Within a multi-caller
  batch, an entry that would exceed the cap fails its own caller without blocking sibling keys
  that fit. Move to `s3`, `gcs`, or `azure` if your org and stream count outgrows 900 KiB.
- **RBAC and `doctor`:** grant `create` (unscoped) and `get`/`update` scoped via `resourceNames`
  to the checkpoint ConfigMap name only - never `delete`, and never the release's config or env
  ConfigMap. The Helm chart renders this Role automatically when `config.state.store: configmap`
  is set. `sf2loki doctor` reads the configured ConfigMap and dry-runs both create and update
  permissions without modifying live checkpoints. It fails if `update` is denied, and warns
  when the ConfigMap exists but `create` is denied.

## Identifying the stuck key from `watermark_ts`

The `sf2loki_watermark_timestamp_seconds` gauge (`io_m7kni_exporter_collector_name`, `object` labels) tracks
SOQL-polling progress. Its labels map directly to checkpoint keys:

| `io_m7kni_exporter_collector_name` label | `object` label | Checkpoint key |
| --- | --- | --- |
| `eventlog_objects` | the SOQL-polled object name (e.g. `LoginEvent`) | `eventlog_objects:LoginEvent` |
| `eventlogfile` | the EventLogFile `EventType` (e.g. `ApiTotalUsage`) | `eventlogfile:ApiTotalUsage` |
| `apexlog` | `apexlog` | `apexlog` (fixed key) |

For Pub/Sub, use `sf2loki_last_replay_commit_timestamp_seconds`. Its `topic` label
maps to `pubsub:<topic path>` (e.g. `pubsub:/event/LoginEventStream`). This gauge
shows when the replay ID was last committed, not the timestamp of the event.

In a **multi-org** deployment, commits for every org add `org=<name>:` to the
keys above. Both gauges show that configured name as `org="<name>"`; their other
labels still map to the part of the key after the prefix. In a single-org
deployment, the keys are unprefixed and neither gauge carries an `org` label.
Only the first configured org falls back to the legacy unprefixed key on a load
miss. Run `sf2loki state show` (optionally with `--key 'org=<name>:*'`) to see the
exact key in the configured store.

## Backfill checkpoints

`sf2loki backfill` uses the configured backend but keeps its checkpoint document
separate from the daemon's. The file lock or conditional object write applies to the
whole document, not just to one checkpoint key.

| `state.store` | Backfill target |
| --- | --- |
| `file` | Sibling of `state.file.path`, named `<stem>-backfill<suffix>` (for example, `state-backfill.json`). |
| `s3` | Same bucket, with `-backfill` appended to `state.s3.key`. |
| `gcs` | Same bucket, with `-backfill` appended to `state.gcs.object_name`. |
| `azure` | Same container, with `-backfill` appended to `state.azure.blob_name`. |
| `configmap` | Same namespace, with `-backfill` appended to `state.configmap.name`. |

Backfill keys are shaped `backfill:{interval}:{event_type}` or
`backfill:org={name}:{interval}:{event_type}`. To inspect them with `sf2loki state show`,
use a separate config that points directly to the backfill target in the table.

File-backed deployments keep resuming from the existing sibling file. Earlier versions
wrote that local file even with `s3` or `gcs` configured. Remote deployments now need
read and write access to the suffixed object. Copy any retained backfill file to that
object before resuming if it does not already exist. Without that checkpoint, backfill
resumes from the supplied `--since` date and can push duplicate rows. Leave the daemon's
checkpoint document untouched.

## `set` vs `delete`, and the duplicate-window consequence

Both commands move a checkpoint past whatever bad/poison value is blocking progress;
they differ in where ingestion resumes from:

- **`state set KEY VALUE`** moves the checkpoint to an exact, known-good position (an
  ISO-8601 timestamp for SOQL-polled sources, a base64 `replay_id` for Pub/Sub). Use
  this when you know precisely which record is poisoning the poll/stream and want to
  resume immediately past it, with the smallest possible re-ingestion window.
- **`state delete KEY`** removes the checkpoint entirely. The affected source falls
  back to its configured preset/lookback window on its next poll/subscribe - a
  SOQL-polled object re-lists from `lookback` ago, an EventLogFile source
  re-lists its configured `lookback` window, and a Pub/Sub subscription falls back to
  `sources.pubsub.replay_preset` (`LATEST` or `CUSTOM` resumes from now; `EARLIEST`
  replays Salesforce's ~72h retention window).
  Use this when you don't know a good resume value and the checkpoint document is readable.

If the whole checkpoint document is corrupt, `state delete` cannot read it. Stop all writers
and restore a known-good copy. If none exists, and you do not use HA with file checkpoints,
back up and remove the checkpoint file or object, or the `state.json` entry in the dedicated
checkpoint ConfigMap. This resets every checkpoint: sources can replay data or leave gaps.
For HA with file checkpoints, do not reset the fencing epoch; follow the
[fencing recovery guidance](high-availability.md#fencing) before restarting.

Both commands can cause duplicates or data loss. sf2loki's ingestion is at-least-once, and Loki
dedupes exact-duplicate log lines within its per-stream out-of-order/reject window:

- `state set` to a timestamp/replay-id **earlier** than the true poison point
  re-ingests everything between the new value and the old (real) watermark — a bounded,
  predictable duplicate window you control by how far back you set it.
- `state set` past records that have not been ingested skips those records.
- For polling sources, `state delete` re-ingests the configured lookback window. Rows older
  than the lookback that have not yet been ingested are missed.
- For **Pub/Sub**, `state delete` depends on `sources.pubsub.replay_preset`: with
  `LATEST` or `CUSTOM` (the default), deleting the checkpoint drops the replay position
  so the subscription resumes from now - events between the last real commit and the
  delete are **not** re-ingested (an actual gap, not a duplicate). With `EARLIEST`, the
  subscription replays Salesforce's ~72h retention window instead. Backfill any gap via
  SOQL/EventLogFile for the topic and time window if it matters.

In all cases, prefer `state set` to a value you can justify over `state delete` when
you can identify one — it bounds the re-ingestion window instead of falling back to a
whole lookback period (or, for Pub/Sub, creating a real gap).

## See also

- [High Availability](high-availability.md) — why the state store must be shared
  between replicas in an active-passive pair, and how fencing interacts
  with checkpoint commits.
- [Kubernetes](kubernetes.md) - the HA Helm configuration that requires a shared backend.
- [Alerts](../observability/alerts.md) — the shipped alert pack; the signals that
  typically precede a `sf2loki state` intervention.
- [Configuration reference](../config-reference.md) — `StateConfig` / `FileStateConfig`
  / `S3StateConfig` / `GcsStateConfig` / `AzureStateConfig` / `ConfigMapStateConfig` field details.
