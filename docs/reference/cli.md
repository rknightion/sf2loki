---
kind: reference
reader: operator
---

# CLI Reference

The `sf2loki` executable has one top-level command that runs the daemon, plus subcommands for
setup, preflight, and operations. From a source checkout, use `uv run --locked python -m sf2loki`
in place of the installed executable. Pass `--config PATH` **before** the subcommand
(`sf2loki --config config.yaml <subcommand> ...`); only `deadletter list` and `deadletter replay`
also accept `--config` after the subcommand. Without `--config`, env vars and built-in defaults apply.

```console
$ sf2loki --help
```

## Global options

| Flag | Description |
|---|---|
| `--version` | Print the installed version and exit. |
| `--config PATH` | YAML config file (place before the subcommand). Env vars override file values; built-in defaults apply if omitted entirely. |
| `--check` | Validate config and wiring (secrets resolve, labels are legal, sources don't overlap) with no network calls, then exit. Only applies when no subcommand is given. |

## Exit codes

`--check`, `run` (no subcommand), and `backfill` all return **2** for the same class of failure —
a config or wiring problem (bad secrets, source overlap, org selection) — so scripts can check for
one code regardless of entrypoint. `doctor` also returns 2 if the config itself can't be
loaded/selected, but uses exit **1** for a live-preflight check FAIL on an otherwise-valid config.

| Code | Meaning |
|---|---|
| `0` | Success, a partial real backfill, or `--check`/`doctor` passed with no FAIL. |
| `1` | `doctor` found at least one FAIL. `backfill` failed, or its preview could not finish listing. `deadletter list` or `replay` could not complete, or `replay` had rows Loki permanently rejected. A `state` operation failed (state file locked, HA coordinator refusal without `--force`, write conflict, corrupt checkpoint document, or a store error). |
| `2` | Config, wiring or CLI-input error - bad secrets, invalid YAML, source overlap, bad org selection, invalid arguments (including `--json` without `--dry-run` on `backfill`), missing optional state-backend extra, unreadable/unwritable backfill state directory, or invalid stdin JSON / reserved `__fence_epoch__` key on `state import`. |

## `sf2loki` (run the daemon)

No subcommand starts the long-running ingestion service: load config, build sources/sink/state,
run until a shutdown signal.

```bash
sf2loki --config config.yaml
```

For live diagnostics without OTLP, read [the status endpoint](../troubleshooting.md#dashboards-are-dark-but-the-daemon-is-running)
on the daemon's existing probe listener.

## `sf2loki --check`

Validates configuration and wiring **offline** — secrets resolve, Loki labels are legal, sources
don't overlap — and never touches the network. Exits `0` (ok) or `2` (invalid).
It does not start the metrics or trace exporters. Use `doctor` to probe the configured
telemetry endpoints.

```bash
sf2loki --check --config config.yaml
```

## `sf2loki doctor`

Live end-to-end preflight: authenticates for real, checks the integration user's permissions,
probes Pub/Sub topic reachability, reports which configured EventLogFile types the org has
produced files for, checks ApexLog `TraceFlag` presence, transforms, labels, org limits, URL
userinfo hygiene, OTLP telemetry/traces, dead-letter spool and S3 archive (when configured), and
pushes a synthetic test line to Loki. The probe uses deployment labels
and `source=sf2loki-doctor`. With one org selected, it also uses that org's label defaults
(omitting an unknown `sf_org_id`). With `--all-orgs` on a named-org deployment, the line has no
per-org identity. The probe carries a sample metadata field when any checked org has an enabled
source or the config selects metadata fields.
Enabled sources can send built-in metadata, such as log level, even without explicit field
routing. The probe checks backend acceptance, not Salesforce field mapping.
If Loki returns HTTP 400 for a probe with structured metadata, `doctor` tries the same line once
without metadata. A bare line that succeeds in this case still produces a Loki FAIL.

The `permissions` check describes EventLogFile only when that source is enabled. When
SOQL-polled objects are enabled, it also probes the first configured object and any other
objects with explicit fields or a level field.

`doctor` prints a PASS/WARN/FAIL table and exits `1` if anything FAILed, `0` otherwise (WARNs are
fine). Invalid configuration or org selection exits `2`. Checks that need a failed dependency
report SKIP; one org's authentication failure does not stop the other orgs or the shared checks.
The [stage traces](../observability/traces.md) check is skipped unless trace export is enabled.

Run `doctor` as the service user with the same mounts. For file-backed state and file leases,
it uses scratch files to test the directories and checks that the service can open the
configured files that already exist. It opens state and lease files read-only, checks write
access to the `.commit-lock` publication lock sidecar in all modes, and checks read/write
access to the lifetime `.lock` sidecar only when running without an HA coordinator. Existing
state files and sidecars must be regular files. In both standalone and coordinated modes,
the state directory probe also tests an exclusive lock on a scratch file; it cannot verify
that locks work across hosts.
It does not change checkpoints, take the state locks, or renew the lease. Missing files are
normal on first boot.

| Flag | Description |
|---|---|
| `--json` | Emit machine-readable JSON instead of the table (for CI). Each row includes `org`, empty for shared rows. A selected-org run includes the alias on its Loki row when routing is enabled. |
| `--org NAME` | For a multi-org config, which org to check (default: the first configured org). |
| `--all-orgs` | Check all configured orgs in order. Cannot be combined with `--org`. On a top-level `salesforce` config, this behaves like the default. |

With `--all-orgs`, named-org rows use `org=<name>:<check>`. Config, telemetry, traces, state and
coordination are checked once per run. With no Loki route overrides, there is also one shared Loki
check. When any override is set, `--all-orgs` sends a synthetic probe for every configured org,
including those that inherit the deployment destination. There is no extra unlabelled Loki probe.
A selected-org run checks only that org's effective Loki route.

```bash
sf2loki --config config.yaml doctor --all-orgs
```

An explicit Pub/Sub topic can report `FAIL` even when Salesforce finds it. See
[Pub/Sub subscription permissions](../troubleshooting.md#pubsub-subscription-permissions)
for what to check, or [Troubleshooting](../troubleshooting.md) for other WARN/FAIL rows.

## `sf2loki backfill`

One-shot, resumable historical EventLogFile backfill into Loki. Uses the configured checkpoint
backend, but writes to a separate target: a `-backfill` sibling file (before the extension),
or an S3 key, GCS object name or Azure blob name ending in `-backfill`. See the
[backfill checkpoint runbook](../deployment/state.md#backfill-checkpoints) for upgrade guidance.

| Flag | Default | Description |
|---|---|---|
| `--since DATE` | *(required)* | Start of the backfill window, `YYYY-MM-DD` (UTC, inclusive). |
| `--until DATE` | now | End of the backfill window, `YYYY-MM-DD` (UTC, exclusive). |
| `--event-types LIST` | named types in config, or discovery if none | Comma-separated ELF EventType names (ASCII letters, digits and underscores), or `'*'` alone to discover types for the selected interval even if names are configured. |
| `--interval {Daily,Hourly}` | `Daily` | Which ELF interval to backfill (Daily is complete per Salesforce docs). |
| `--ingest-timestamps` | off | Push at ingest time instead of the selected row timestamp (preserved in structured metadata key `event_time`); skips the default `backfill="true"` label strategy. |
| `--concurrency N` | `2` | Maximum open EventLogFiles, including the file being pushed. Each spool rolls to disk after 8 MiB. |
| `--org NAME` | first configured org | For a multi-org config, which org to backfill. Ignored for single-org configs. |
| `--dry-run` | off | List the files remaining in the window without downloading, pushing or writing checkpoints. |
| `--json` | off | Emit the preview as one JSON object on stdout, with diagnostics on stderr. Requires `--dry-run`. |

Each lookahead file holds only its first parsed row. The active file streams into one batch,
plus at most one entry carried to the next batch. Batches follow `sink.loki.batch.max_entries`
and `max_bytes`; a single oversized entry goes to the sink on its own. If both limits are
non-positive, backfill sends one entry per batch.

Files are pushed oldest first. In the default label mode, timestamps are sorted within each
batch rather than across the file. Loki's out-of-order window must allow any regression between
batches. Use `--ingest-timestamps` for monotonically increasing timestamps instead. See
[EventLogFile timestamp selection](../sources/eventlogfile.md#how-it-works) for missing or
unparseable row timestamps.

```bash
sf2loki --config config.yaml backfill --since 2026-05-01 --until 2026-06-01 \
  --event-types Login,API --interval Daily
```

An invalid name or a wildcard mixed with any other entry exits with code `2` before making any
requests. Quote `'*'` so the shell passes it as a wildcard argument instead of expanding it to
filenames.

Backfilled streams carry `job=sf2loki`, `service_name=sf2loki`, the selected Salesforce
`environment` and `sf_org_id`, plus `source=eventlogfile` and the `event_type`. Multi-org
backfills also carry `org` with the selected org name and use its effective Loki route.
Single-org deployments can override
the identity defaults with `sink.loki.labels`. In multi-org deployments, keep `org`,
`environment` and `sf_org_id` per org rather than setting them in `sink.loki.labels`.
Event-time backfills add `backfill="true"`; `--ingest-timestamps` does not. If the org ID is
not configured, backfill resolves it through Salesforce userinfo (requires the `openid`
scope) and stops before pushing if the lookup fails.

Older backfills that lacked these identity labels remain in their original Loki streams.
Upgrading does not relabel those records or reset backfill checkpoints. If you deliberately
replay that history, new pushes use the new label set and can duplicate records across
streams.

A real run reports progress on stderr as each event type starts and each file finishes.
Check the summary on stdout even if the command exits with `0`. A listing or download error
stops that type, not the run. The summary marks the result as `partial`. A Salesforce
authentication failure at either stage reports `Salesforce authentication failed` on stderr
without the OAuth error details. Check stderr; for an authentication failure, check the
Salesforce credentials and permissions. Rerun the same window to resume from the saved
checkpoints. Failed event type discovery exits with `1`. Successful discovery with no types or
no remaining files exits with `0`.

`bytes_attempted` counts UTF-8 log line bytes before the sink applies line limits or retries.
`bytes_pushed` counts encoded request body bytes that Loki acknowledged, including any
successful parts of split batches. Retries can repeat an acknowledged part. The two counters
measure different data, so their difference does not tell you how many bytes were lost.

### Preview a historical window

Run a preview before backfilling more than a few days. Backfill bypasses the daemon's
[egress controls](../sources/cost-controls.md#historical-backfills), so split large windows into
smaller runs if needed.

```bash
sf2loki --config config.yaml backfill --dry-run --since 2026-05-01 --until 2026-05-08 \
  --event-types Login,API --interval Daily
```

Example output (the table also includes the earliest and latest file creation times):

```text
EventType    Files    Source CSV bytes    Blob GETs
Login           12              832640           12
API              6              491520            6
Total           18             1324160           18
```

The preview uses the selected org, interval and backfill checkpoint to count remaining files.
It reads the checkpoint without locking or changing it. If another backfill is running, the
estimate can be out of date by the time you act on it. The preview uses Salesforce listing calls
but never downloads a CSV or contacts Loki. Source CSV bytes come from Salesforce's
`LogFileLength`, not from Loki. JSON encoding, labels, structured metadata and row transforms
change the pushed volume. Backfill does not apply per-type sampling. The blob GET estimate
counts one per file, excluding retries, authentication and listing calls.

Add `--json` for automation. The `event_types` and `total` figures include `files`,
`source_csv_bytes`, `api_calls_if_run` and the earliest and latest `CreatedDate` values
(`null` if none). Retention and old-timestamp warnings go to stderr. If discovery or listing
cannot finish, the preview reports partial figures (`complete: false` in JSON) and exits `1`.
Do not use an incomplete result to approve a run. A full listing page at one `CreatedDate` can
block further progress; increase `sources.eventlogfile.page_size` and preview again.

## `sf2loki config example|reference|schema|helm-values`

Prints generated configuration documentation to stdout — no config file needed.

| `kind` | Output |
|---|---|
| `example` | Annotated example YAML (same content as [`config.example.yaml`](https://github.com/rknightion/sf2loki/blob/main/config.example.yaml)). |
| `reference` | Markdown reference of every key, type, default, and description (same content as [config-reference.md](../config-reference.md)). |
| `schema` | The config's JSON schema. |
| `helm-values` | The generated `config:` block of the Helm chart's `values.yaml`, between its BEGIN and END markers. Maintainers splice it in with `just gen`; operators rarely need it. |

```bash
sf2loki config example > config.yaml
```

## `sf2loki deadletter`

Use `deadletter list` to see local spool segments and `deadletter replay` to validate and send
pending segments to their original Loki destinations. Replay returns 1 if it cannot complete or
if Loki permanently rejects any rows. It never changes checkpoints. See the
[recovery runbook](../deployment/dead-letter.md) before replaying.

| Argument or flag | Applies to | Description |
|---|---|---|
| `files...` | `replay` | Pending segment files to replay. Default: all pending segments. |
| `--dry-run` | `replay` | Validate the selected segments and report the row count without sending. |
| `--config PATH` | `list`, `replay` | YAML config file (accepted here as well as before `deadletter`). |

## `sf2loki state`

Inspects, repairs and migrates checkpoints in the configured state store. See the
[state runbook](../deployment/state.md) for stuck-watermark recovery walkthroughs.

State subcommands refuse by default when the config selects an HA coordinator.
All five subcommands (`show`, `set`, `delete`, `export`, `import`) accept `--force`
to bypass that refusal and the file store's exclusive lock. Stop the leader
and all standbys before using it.

`state set` and `state delete` refuse the reserved `__fence_epoch__` key (exit `1`),
except `state set __fence_epoch__ <non-negative int> --force` on a file store for
[fence-epoch repair](../deployment/high-availability.md#recovering-a-file-lease-or-fence-epoch).

### `state show`

Pretty-prints checkpoints from the configured store. Nothing is redacted.

| Flag | Default | Description |
|---|---|---|
| `--key GLOB` | `*` | `fnmatch` glob to filter checkpoint keys. |
| `--force` | off | Bypass the exclusive state-file lock and the HA refusal. |

```bash
sf2loki --config config.yaml state show --key 'pubsub:*'
```

### `state set`

CAS-safe write of a single checkpoint key.

```bash
sf2loki --config config.yaml state set 'pubsub:/event/LoginEventStream' 'AAAAAAAAAAA='
```

The value shape depends on the key family; see
[checkpoint value shapes](../deployment/state.md#checkpoint-value-shapes).

### `state delete`

Removes a checkpoint key so its source restarts from its preset/lookback.

```bash
sf2loki --config config.yaml state delete 'pubsub:/event/LoginEventStream'
```

### `state export` and `state import`

Export writes a JSON checkpoint document to stdout (excluding `__fence_epoch__`). Import reads
that format from stdin and merges it into the configured store.

| Flag | Applies to | Description |
|---|---|---|
| `--force` | `export`, `import` | Bypass the exclusive state-file lock and the HA refusal. |
| `--if-empty` | `import` | Refuse if the target store already contains checkpoints. |

See the [offline migration procedure](../deployment/state.md#migrating-state-backends).
